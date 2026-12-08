"""Public entry points: load DAGs into Pipeline IR, discover DAG files, detect hosts."""

from __future__ import annotations

import ast
import re
from pathlib import Path

from flowx.models.ir import (
    Pipeline,
    PlaceholderActivity,
    RunJobActivity,
)
from flowx.skipped_dags import UNNAMED_DAG_FINDINGS
from flowx.sources.airflow import audit as source_audit
from flowx.sources.airflow.loader.ast_utils import _expand_top_level_loops
from flowx.sources.airflow.loader.dag_discovery import (
    _failed_dag_declaration_pipeline,
    _failed_dag_generator_pipeline,
    _module_for_dag,
    _top_level_dag_declarations,
    dag_generator,
    might_contain_dags,
)
from flowx.sources.airflow.loader.lowering import _load_airflow_module
from flowx.sources.airflow.loader.reconcile import pause_unfinished_schedule
from flowx.sources.airflow.source_tree import source_files
from flowx.utils import to_lowercase_key

_HOST_PATTERN = re.compile(r"https://([A-Za-z0-9._-]*(?:azuredatabricks\.net|databricks\.com|cloud\.databricks\.com))")


def load_airflow_dag(dag_path: Path, *, dbt_mode: str = "static") -> Pipeline:
    """Parses the first Airflow DAG in a file into a flowx Pipeline IR."""
    pipelines = load_airflow_dags(dag_path, dbt_mode=dbt_mode)
    if not pipelines:
        raise ValueError(f"No Airflow DAG found in {dag_path}")
    return pipelines[0]


def load_airflow_dags(
    dag_path: Path,
    *,
    dbt_mode: str = "static",
    source_file: str | None = None,
    source_root: Path | None = None,
) -> list[Pipeline]:
    """Parses every independently declared Airflow DAG in a Python file.

    *source_root* is the folder discover was pointed at; project code the DAG imports is read from the
    DAG's folder up to it.
    """
    source = Path(dag_path).read_text(encoding="utf-8")
    module = _expand_top_level_loops(ast.parse(source))
    declarations = _top_level_dag_declarations(module)
    generator = dag_generator(module, declarations, include_globals=might_contain_dags(source))
    pipelines: list[Pipeline] = []
    for declaration in declarations:
        if declaration.unsupported_reason is not None:
            pipelines.append(
                _failed_dag_declaration_pipeline(
                    dag_path,
                    declaration,
                    source_file=source_file or dag_path.name,
                )
            )
            continue
        pipelines.append(
            _load_airflow_module(
                dag_path,
                source,
                _module_for_dag(module, declaration, declarations),
                dbt_mode=dbt_mode,
                target_dag_variable=declaration.target_dag_variable,
                other_dag_variables=frozenset(
                    other.variable for other in declarations if other is not declaration and other.variable
                ),
                source_file=source_file or dag_path.name,
                source_root=source_root,
            )
        )
    if generator is not None:
        pipelines.append(
            _failed_dag_generator_pipeline(
                dag_path,
                generator,
                source_file=source_file or dag_path.name,
                name=f"{Path(dag_path).stem}__generated_dags" if declarations else None,
            )
        )
    return pipelines


def load_pipelines(
    source_path: Path,
    pipeline: str | None = None,
    *,
    dbt_mode: str = "static",
    exclude_dags: set[str] | None = None,
) -> list[Pipeline]:
    """Loads every DAG under *source_path* into Pipeline IR.

    Args:
        source_path: A DAG ``.py`` file or a directory of them.
        pipeline: When set, keep only the pipeline whose name (dag_id) matches.
        dbt_mode: dbt-factory render mode -- ``"static"`` (default) or ``"pydabs"``.

    Returns:
        One :class:`~flowx.models.ir.Pipeline` per discovered DAG, filtered to
        *pipeline* when provided.
    """
    root = source_path if source_path.is_dir() else source_path.parent
    pipelines = [
        loaded
        for dag_path in discover_dags(source_path)
        for loaded in load_airflow_dags(
            dag_path,
            dbt_mode=dbt_mode,
            source_file=source_audit.source_label(dag_path, root),
            source_root=root,
        )
    ]
    if pipeline is not None:
        pipelines = [p for p in pipelines if p.name == pipeline]
    excluded = set(exclude_dags or ())
    for loaded in pipelines:
        if loaded.name in excluded:
            loaded.migration_status = "excluded"
            count = int(loaded.audit.get("audited_activity_count", 0))
            loaded.audit.update(
                {
                    "deterministic_count": 0,
                    "agentic_count": 0,
                    "failed_count": 0,
                    "excluded_count": count,
                }
            )
    if excluded:
        _replace_excluded_dag_references(pipelines, excluded)
    return pipelines


def _replace_excluded_dag_references(pipelines: list[Pipeline], excluded: set[str]) -> None:
    """Replaces included-to-excluded run-job references with explicit placeholders.

    Only a task that triggers a DAG by name counts, not one that runs an existing Databricks job by id. When an
    excluded file is a DAG generator, whose DAGs flowx cannot name, a trigger of any DAG that is not in this
    migration counts too, since it may target one of them.
    """
    excluded_by_key = {to_lowercase_key(name): name for name in excluded}
    generator_excluded = any(
        pipeline.migration_status == "excluded"
        and any(finding.get("code") in UNNAMED_DAG_FINDINGS for finding in pipeline.not_translatable)
        for pipeline in pipelines
    )
    included_keys = {
        to_lowercase_key(pipeline.name) for pipeline in pipelines if pipeline.migration_status != "excluded"
    }
    for pipeline in pipelines:
        if pipeline.migration_status == "excluded":
            continue
        for index, task in enumerate(pipeline.tasks):
            if not isinstance(task, RunJobActivity) or task.existing_job_id:
                continue
            if task.job_name in excluded_by_key:
                excluded_name = excluded_by_key[task.job_name]
                comment = f"Referenced Airflow DAG {excluded_name!r} was excluded from this migration."
            elif generator_excluded and task.job_name not in included_keys:
                excluded_name = task.job_name
                comment = (
                    f"Referenced Airflow DAG {excluded_name!r} is not in this migration and may be built by an "
                    "excluded DAG generator file."
                )
            else:
                continue
            placeholder = PlaceholderActivity(
                name=task.name,
                task_key=task.task_key,
                depends_on=task.depends_on,
                original_type="ExcludedDagReference",
                comment=comment,
                raw_definition={"excluded_dag": excluded_name},
            )
            pipeline.tasks[index] = placeholder
            entry = source_audit.finding(
                source_file=str(pipeline.audit.get("source_file", "")),
                code="excluded_dag_reference",
                severity="gap",
                message=f"Task {task.task_key!r} references excluded DAG {excluded_name!r}.",
                details={"task_key": task.task_key, "excluded_dag": excluded_name},
            )
            pipeline.not_translatable.append(entry)
            if pipeline.reconciliation_status != "failed":
                pipeline.reconciliation_status = "verified_with_gaps"
            pause_unfinished_schedule(pipeline)
            pipeline.audit["agentic_count"] = int(pipeline.audit.get("agentic_count", 0)) + 1
            pipeline.audit["deterministic_count"] = max(0, int(pipeline.audit.get("deterministic_count", 0)) - 1)


def discover_dags(source_path: Path) -> list[Path]:
    """Returns the DAG ``.py`` files under *source_path*.

    Accepts either a single ``.py`` file or a directory (scanned recursively).
    Discovery uses the same static declaration model as loading, including
    import aliases and qualified TaskFlow decorators. A file that builds its DAGs through dag-factory,
    gusty, or ``globals()`` is included so it is reported as a failed source rather than skipped; a ``globals()``
    write counts only in a file Airflow's safe-mode discovery would parse.
    """
    source_path = Path(source_path)
    candidates = [source_path] if source_path.is_file() else source_files(source_path, "*.py")
    dags: list[Path] = []
    for candidate in candidates:
        if candidate.suffix != ".py":
            continue
        try:
            source = candidate.read_text(encoding="utf-8")
            module = _expand_top_level_loops(ast.parse(source))
        except (OSError, SyntaxError):
            continue
        if (
            _top_level_dag_declarations(module)
            or dag_generator(module, include_globals=might_contain_dags(source)) is not None
        ):
            dags.append(candidate)
    return dags


def detect_hosts(source_path: Path) -> list[str]:
    """Returns Databricks workspace hosts referenced by the DAG files under *source_path*.

    Scans DAG source text for ``https://<workspace>.azuredatabricks.net`` /
    ``.databricks.com`` URLs (e.g. in a DatabricksNotebook/RunNow operator's host or a
    connection default). Returns a sorted, de-duplicated list; empty when none are found.
    """
    hosts: set[str] = set()
    for dag_path in discover_dags(source_path):
        try:
            text = dag_path.read_text(encoding="utf-8")
        except OSError:
            continue
        hosts.update(match.rstrip("/") for match in _HOST_PATTERN.findall(text))
    return sorted(hosts)
