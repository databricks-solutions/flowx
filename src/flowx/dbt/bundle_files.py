"""Files and packages a generated dbt task ships with: the dbt project copied into the bundle and dbt's pins."""

from __future__ import annotations

import re
from collections.abc import Iterator
from pathlib import Path

import yaml

from flowx.models.dab import DabNotebook

_EXCLUDED_DBT_PATH_PARTS = frozenset({".git", ".venv", "__pycache__", "logs", "target"})
# The dbt packages every generated dbt task installs.
DBT_PACKAGES = ("dbt-databricks==1.12.2", "dbt-core==1.11.12")
# Files at a dbt project's root that dbt reads.
_PROJECT_FILES = ("dbt_project.yml", "packages.yml", "dependencies.yml", "package-lock.yml", "selectors.yml")
# The files dbt reads from a resource folder.
_RESOURCE_SUFFIXES = frozenset({".sql", ".py", ".yml", ".yaml", ".md", ".csv"})
# The files that can call ``env_var()``: Jinja in SQL and YAML, and Python models.
_ENV_VAR_SUFFIXES = frozenset({".sql", ".py", ".yml", ".yaml"})
_ENV_VAR = re.compile(r"""env_var\(\s*['"]([^'"]+)['"]""")
# The dbt_project.yml settings that name the project's folders, with dbt's defaults.
_PROJECT_FOLDER_SETTINGS = {
    "model-paths": ["models"],
    "macro-paths": ["macros"],
    "seed-paths": ["seeds"],
    "snapshot-paths": ["snapshots"],
    "test-paths": ["tests"],
    "analysis-paths": ["analyses"],
    "docs-paths": [],
    "asset-paths": [],
}


def tree_files(
    source_root: Path,
    *,
    excluded_parts: frozenset[str] = frozenset(),
    suffixes: frozenset[str] | None = None,
) -> Iterator[Path]:
    """Yields the files beneath a local source directory that a bundle copies, without reading them.

    Hidden files and folders (``.env``, ``.git``, ...) and files under build, cache, and log folders are
    skipped, as are any under *excluded_parts*. With *suffixes*, only files with one of those suffixes are kept.
    """
    if not source_root.is_dir():
        return
    for source in sorted(source_root.rglob("*")):
        parts = set(source.relative_to(source_root).parts)
        if (
            source.is_file()
            and not source.is_symlink()
            and not ((_EXCLUDED_DBT_PATH_PARTS | excluded_parts) & parts)
            and not any(part.startswith(".") for part in parts)
            and (suffixes is None or source.suffix in suffixes)
        ):
            yield source


def tree_artifacts(
    source_root: Path,
    destination_root: str,
    *,
    excluded_parts: frozenset[str] = frozenset(),
    suffixes: frozenset[str] | None = None,
) -> list[DabNotebook]:
    """Returns bundle artifacts for the files :func:`tree_files` selects beneath a local source directory."""
    return [
        DabNotebook(
            relative_path=(Path(destination_root) / source.relative_to(source_root)).as_posix(),
            binary_content=source.read_bytes(),
        )
        for source in tree_files(source_root, excluded_parts=excluded_parts, suffixes=suffixes)
    ]


def _project_settings(project: Path) -> dict:
    try:
        settings = yaml.safe_load((project / "dbt_project.yml").read_text(encoding="utf-8")) or {}
    except (OSError, UnicodeDecodeError, yaml.YAMLError):
        return {}
    return settings if isinstance(settings, dict) else {}


def _project_folders(project: Path, *, include_packages: bool = False) -> list[str]:
    """Returns the folders a dbt project's ``dbt_project.yml`` names, or dbt's defaults for those it leaves out.

    With *include_packages*, the folder ``dbt deps`` installs packages into is included too.
    """
    settings = _project_settings(project)
    folders: list[str] = []
    for setting, default in _PROJECT_FOLDER_SETTINGS.items():
        value = settings.get(setting, default)
        for folder in value if isinstance(value, list) else default:
            if isinstance(folder, str) and folder not in folders:
                folders.append(folder)
    if include_packages:
        packages = settings.get("packages-install-path", "dbt_packages")
        folders.append(packages if isinstance(packages, str) else "dbt_packages")
    return folders


def project_file_paths(project: Path, *, include_packages: bool = False) -> list[Path]:
    """Returns the files of a dbt project that dbt reads, relative to the project, without reading them.

    That is ``dbt_project.yml``, the package and selector files, and the dbt resource files (SQL, Python, YAML,
    Markdown, and CSV) in the folders ``dbt_project.yml`` names, plus the installed packages folder with
    *include_packages*, for a runner that does not run ``dbt deps``. An asset folder keeps every file, since
    assets can be of any type. Anything else, such as ``profiles.yml``, a ``.env`` file, or a key file, is left
    out, and so is a folder that would lead outside the project. A setting that names the project root, such as
    ``model-paths: ["."]``, takes the resource files found under the root, without ``profiles.yml``, installed
    packages, or build output.
    """
    root = project.resolve()
    assets = {folder for folder in _project_settings(project).get("asset-paths") or [] if isinstance(folder, str)}
    paths = [Path(name) for name in _PROJECT_FILES if (project / name).is_file() and not (project / name).is_symlink()]
    for folder in _project_folders(project, include_packages=include_packages):
        source = (project / folder).resolve()
        if not source.is_relative_to(root):
            continue
        if source == root:
            excluded = frozenset({"profiles.yml"} | (set() if include_packages else {"dbt_packages"}))
            files = tree_files(project, excluded_parts=excluded, suffixes=_RESOURCE_SUFFIXES)
        else:
            files = tree_files(project / folder, suffixes=None if folder in assets else _RESOURCE_SUFFIXES)
        paths.extend(path.relative_to(project) for path in files)
    return list(dict.fromkeys(paths))


def project_artifacts(project: Path, destination_root: str, *, include_packages: bool = False) -> list[DabNotebook]:
    """Returns bundle artifacts for the files of a dbt project that dbt reads (see :func:`project_file_paths`)."""
    return [
        DabNotebook(relative_path=f"{destination_root}/{path.as_posix()}", binary_content=(project / path).read_bytes())
        for path in project_file_paths(project, include_packages=include_packages)
    ]


def environment_variables(project: Path) -> list[str]:
    """Returns the environment variables a dbt project reads with ``env_var()``, in the files dbt reads.

    Only SQL, Python, and YAML files can call ``env_var()``, so seeds, docs, and assets are never read.
    """
    names: list[str] = []
    for path in project_file_paths(project):
        if path.suffix not in _ENV_VAR_SUFFIXES:
            continue
        text = (project / path).read_text(encoding="utf-8", errors="ignore")
        for name in _ENV_VAR.findall(text):
            if name not in names:
                names.append(name)
    return names
