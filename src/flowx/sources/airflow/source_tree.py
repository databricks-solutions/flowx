"""Finding files in an Airflow source folder without reading flowx's own output inside it.

An output folder can sit inside the folder it migrates, and ``resolve-agentic prepare`` copies DAG files and
dbt projects into it. Its marker file keeps those copies from being read as more source.
"""

from __future__ import annotations

from fnmatch import fnmatch
from pathlib import Path

# The file that marks a flowx output folder.
OUTPUT_MARKER = ".flowx_output"


def mark_output_folder(output_dir: Path) -> None:
    """Marks *output_dir* as flowx output, so a source folder that holds it never reads it as source."""
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / OUTPUT_MARKER).touch()


def source_files(root: Path, pattern: str) -> list[Path]:
    """Returns the files under *root* whose names match *pattern*, sorted, skipping marked output folders."""
    found: list[Path] = []
    for directory, directory_names, file_names in root.walk():
        directory_names[:] = sorted(name for name in directory_names if not (directory / name / OUTPUT_MARKER).exists())
        found.extend(directory / name for name in file_names if fnmatch(name, pattern))
    return sorted(found)
