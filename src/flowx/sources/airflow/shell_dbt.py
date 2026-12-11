"""dbt commands run from a shell task, such as a BashOperator running ``dbt run --select orders``.

A shell command maps to a Databricks dbt task only when it does nothing but run dbt: an optional ``cd``
into the project, then dbt commands joined by ``&&``. Anything else, such as a pipe, a redirect, a
command substitution, or a variable in an argument, is left to the general shell handling.
"""

from __future__ import annotations

import posixpath
import re
import shlex
from dataclasses import dataclass, field
from pathlib import Path

from flowx.sources.airflow.source_tree import source_files

# dbt subcommands a Databricks dbt task can run.
SUBCOMMANDS = frozenset(
    {
        "build",
        "clean",
        "clone",
        "compile",
        "debug",
        "deps",
        "docs",
        "list",
        "ls",
        "parse",
        "retry",
        "run",
        "run-operation",
        "seed",
        "show",
        "snapshot",
        "source",
        "test",
    }
)

# Options that choose a dbt profile. Databricks generates the profile from the task's warehouse, so they
# are dropped from the command and reported.
_PROFILE_OPTIONS = frozenset({"--profiles-dir", "--profile", "--target", "-t"})
_PROJECT_OPTION = "--project-dir"
_ATTACHED_TARGET = re.compile(r"[A-Za-z0-9_-]+")
# A command word naming the dbt executable through a variable, such as ``$DBT_PATH`` or ``${DBT_BIN}``.
_DBT_VARIABLE = re.compile(r"\$\{?[A-Za-z0-9_]*dbt[A-Za-z0-9_]*\}?", re.IGNORECASE)
_SEPARATORS = frozenset({"&&", ";"})
_PUNCTUATION = ";&|<>()"


@dataclass(slots=True, kw_only=True)
class ShellDbt:
    """What a dbt-only shell command runs.

    Attributes:
        commands: Each dbt command, starting with ``dbt``, without the profile options.
        project_dir: The project folder from ``cd``, ``--project-dir``, or the task's working directory,
            or None when the command does not say.
        executable: The dbt executable as the command names it, such as ``dbt`` or ``$DBT_PATH``.
        dropped_options: The profile options removed from the commands, as written.
    """

    commands: list[str]
    project_dir: str | None
    executable: str
    dropped_options: list[str] = field(default_factory=list)


def _is_dbt_executable(word: str) -> bool:
    return word == "dbt" or word.endswith("/dbt") or _DBT_VARIABLE.fullmatch(word) is not None


def _join(base: str | None, path: str) -> str:
    """Joins a path onto a base folder. A ``~`` path names the source machine's home folder, so it is kept as is."""
    if not base or posixpath.isabs(path) or path.startswith("~"):
        return path
    return posixpath.normpath(posixpath.join(base, path))


def _line_breaks_as_separators(command: str) -> str | None:
    """Rewrites the line breaks that end a command as ``;``, or returns None if one falls inside quotes.

    A line break after a backslash or right after ``&&`` continues the command, as in the shell. One inside a
    quoted argument is part of the argument, which a dbt task command cannot carry.
    """
    output: list[str] = []
    quote: str | None = None
    index = 0
    while index < len(command):
        character = command[index]
        if character == "\\" and quote != "'" and index + 1 < len(command):
            if command[index + 1] == "\n":
                output.append(" ")
            else:
                output.append(command[index : index + 2])
            index += 2
            continue
        if quote is None and character in "'\"":
            quote = character
        elif character == quote:
            quote = None
        elif character == "\n":
            if quote is not None:
                return None
            output.append(" " if "".join(output).rstrip().endswith("&&") else " ; ")
            index += 1
            continue
        output.append(character)
        index += 1
    return "".join(output)


def _segments(command: str) -> list[tuple[str | None, list[str]]] | None:
    """Splits a command into ``(separator before it, words)`` simple commands, or None if it does not parse."""
    text = _line_breaks_as_separators(command.strip())
    if text is None:
        return None
    lexer = shlex.shlex(text, posix=True, punctuation_chars=_PUNCTUATION)
    lexer.whitespace_split = True
    lexer.commenters = ""
    try:
        words = list(lexer)
    except ValueError:
        return None
    segments: list[tuple[str | None, list[str]]] = []
    separator: str | None = None
    current: list[str] = []
    for word in words:
        if word in _SEPARATORS:
            if not current:
                # A leading or repeated separator.
                return None
            segments.append((separator, current))
            current = []
            separator = word
        elif set(word) <= set(_PUNCTUATION) or word in ("{", "}") or word.startswith("#") or "`" in word:
            # A pipe, redirect, subshell, background job, comment, brace group, or command substitution.
            return None
        else:
            current.append(word)
    if not current:
        # An empty command or a trailing separator.
        return None
    segments.append((separator, current))
    return segments


def parse(command: str, working_directory: str | None = None) -> ShellDbt | None:
    """Returns what a dbt-only shell command runs, or None when the command does anything else.

    *working_directory* is the task's ``cwd``, which a relative ``cd`` or ``--project-dir`` starts from. A
    Jinja template in either is rendered per run, so the project or command it picks is not fixed.
    """
    if any("{{" in text or "{%" in text for text in (command, working_directory or "")):
        return None
    segments = _segments(command)
    if not segments:
        return None
    base_dir = working_directory
    project_dir: str | None = None
    executable: str | None = None
    commands: list[str] = []
    dropped: list[str] = []
    for separator, words in segments:
        if separator not in (None, "&&"):
            # After ``;`` the shell runs the next command even when this one fails; a dbt task stops.
            return None
        if words[0] == "cd" and not commands:
            if len(words) != 2 or "$" in words[1]:
                return None
            base_dir = _join(base_dir, words[1])
            continue
        if not _is_dbt_executable(words[0]) or len(words) < 2 or words[1] not in SUBCOMMANDS:
            return None
        if executable not in (None, words[0]):
            return None
        executable = words[0]
        command_dir = base_dir
        arguments: list[str] = []
        index = 1
        while index < len(words):
            word = words[index]
            name, has_value, value = word.partition("=")
            if word.startswith("-t") and not word.startswith("--") and len(word) > 2:
                # The short target option with its value attached, as in ``-tprod``. Anything with ``=``, such as
                # ``-threads=4``, is not a form dbt documents, so the command stays on the Bash path.
                if not _ATTACHED_TARGET.fullmatch(word[2:]):
                    return None
                name, has_value, value = "-t", "=", word[2:]
            if "$" in word:
                return None
            if name in _PROFILE_OPTIONS or name == _PROJECT_OPTION:
                if not has_value:
                    if index + 1 >= len(words):
                        return None
                    value = words[index + 1]
                    index += 1
                if "$" in value:
                    return None
                if name == _PROJECT_OPTION:
                    command_dir = _join(base_dir, value)
                else:
                    dropped.append(f"{name} {value}")
            else:
                arguments.append(word)
            index += 1
        if commands and command_dir != project_dir:
            # One dbt task runs every command in one project.
            return None
        project_dir = command_dir
        commands.append(shlex.join(["dbt", *arguments]))
    if executable is None:
        return None
    return ShellDbt(commands=commands, project_dir=project_dir, executable=executable, dropped_options=dropped)


def locate_project(project_dir: str, source_root: Path | None) -> Path | None:
    """Finds a dbt project where discover runs: at its source path, or by folder name under *source_root*.

    The source path is usually on the Airflow machine, so the project is looked for as the one folder under
    *source_root* with the same name that holds a ``dbt_project.yml``. Returns None when there is no such
    project, or more than one.
    """
    if (Path(project_dir) / "dbt_project.yml").is_file():
        return Path(project_dir)
    if source_root is None:
        return None
    name = Path(project_dir).name
    matches = [
        marker.parent
        for marker in source_files(source_root, "dbt_project.yml")
        if marker.parent.name == name and not ({"dbt_packages", "target"} & set(marker.relative_to(source_root).parts))
    ]
    return matches[0] if len(matches) == 1 else None
