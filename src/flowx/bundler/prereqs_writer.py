"""Generates a SETUP.md file listing steps required before a bundle can run."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any

from flowx.models.dab import DabNotebook, ParameterApproximation, SecretInstruction

# Regexes used to mine the generated artifacts for external dependencies.
# Kept as compiled patterns so :func:`build_prereqs` is cheap to call.
_SECRET_REFERENCE = re.compile(
    r"""dbutils\.secrets\.get\(\s*scope\s*=\s*["']([^"']+)["']\s*,\s*key\s*=\s*["']([^"']+)["']""",
)
_WORKSPACE_PATH_HEADER = re.compile(
    r"\*\*Source workspace path\*\*:\s*`([^`]+)`",
)
_NOT_IMPLEMENTED_STUB = re.compile(r"\braise\s+NotImplementedError\b")
_WIDGET_REFERENCE = re.compile(r"""dbutils\.widgets\.get\(\s*["']([^"']+)["']\s*\)""")


@dataclass(slots=True, kw_only=True)
class MissingNotebook:
    """A notebook that must be authored or imported before the bundle can run.

    Attributes:
        task_key: DAB task key that references the notebook.
        workspace_path: Original ADF/workspace path (empty if unknown).
        bundle_path: Relative path within the bundle where the stub lives.
        widget_names: Widget names the task passes via ``base_parameters``
            — useful for the author of the replacement notebook.
    """

    task_key: str
    workspace_path: str
    bundle_path: str
    widget_names: list[str] = field(default_factory=list)


@dataclass(slots=True, kw_only=True)
class CrossBundleReference:
    """A ``run_job_task`` pointing at a job defined in a different bundle.

    Attributes:
        task_key: DAB task key of the caller.
        target_pipeline: Name of the referenced pipeline/job.
    """

    task_key: str
    target_pipeline: str


@dataclass(slots=True, kw_only=True)
class EmptyParameter:
    """A task widget the notebook reads but the translator couldn't populate.

    Attributes:
        task_key: DAB task key.
        widget_name: Widget name with an empty default.
    """

    task_key: str
    widget_name: str


@dataclass(slots=True, kw_only=True)
class ManualParameter:
    """A base_parameter that the user must compute inside an existing notebook.

    Attributes:
        task_key: DAB task key.
        widget_name: The base_parameter name.
        notebook_path: Workspace path of the existing notebook.
        raw_expression: The original ADF expression (verbatim) so the user
            knows what runtime value they need to compute.
    """

    task_key: str
    widget_name: str
    notebook_path: str
    raw_expression: str


@dataclass(slots=True, kw_only=True)
class NetworkEndpoint:
    """A piece of network connectivity the bundle's notebooks expect.

    Attributes:
        kind: One of ``"jdbc"`` (database server), ``"http"`` (REST endpoint),
            or ``"storage"`` (object storage / UC volume).
        target: A short identifier for the endpoint — the JDBC scope name,
            the URL host, or the storage account.
        notes: Free-form guidance shown next to the endpoint in SETUP.md.
    """

    kind: str
    target: str
    notes: str = ""


@dataclass(slots=True, kw_only=True)
class Prereqs:
    """Collected external dependencies for one bundle."""

    secrets: dict[str, set[str]] = field(default_factory=dict)  # scope -> {keys}
    missing_notebooks: list[MissingNotebook] = field(default_factory=list)
    cross_bundle_refs: list[CrossBundleReference] = field(default_factory=list)
    empty_parameters: list[EmptyParameter] = field(default_factory=list)
    compute_notes: list[str] = field(default_factory=list)
    network_endpoints: list[NetworkEndpoint] = field(default_factory=list)
    manual_parameters: list[ManualParameter] = field(default_factory=list)
    parameter_approximations: list[ParameterApproximation] = field(default_factory=list)
    # VAREX3-003: variables mutated inside a ForEach inner-job that a sibling reads; each entry is the
    # SetupTask.config dict ({variable_name, parent_foreach, message}).
    manual_variable_rollups: list[dict[str, Any]] = field(default_factory=list)
    # C-28 (NB-ITER4-001): notebook activities whose ADF notebookPath is an unresolved runtime expression;
    # each entry is the SetupTask.config dict ({task_key, activity_name, expression, widget_name}).
    dynamic_notebook_dispatches: list[dict[str, Any]] = field(default_factory=list)
    # C-30 (NB-ITER4-003): library jar/whl paths unresolved to a literal/dab_ref; each entry is the
    # SetupTask config dict ({task_key, library_type, expression, missing}).
    unresolved_libraries: list[dict[str, Any]] = field(default_factory=list)
    # C-33 (VAREX4-001/CF4-003): SetVariable activities whose ADF expression couldn't be lowered; each
    # entry is the SetupTask config dict ({task_key, variable_name, expression}).
    manual_variable_inits: list[dict[str, Any]] = field(default_factory=list)
    # C-36 (SCHED4-001): scheduled jobs whose recurrence carried
    # hours/minutes/weekDays the cron emitter could not encode.
    manual_schedule_time_of_day: list[dict[str, Any]] = field(default_factory=list)
    # C-39 (LSC4-004): MSI / CredentialReference cluster substitutions.
    manual_credentials: list[dict[str, Any]] = field(default_factory=list)
    # C-43 (CF5-001 / CF5-002): condition_task operands blanked because they referenced a task in another
    # job ({task_key, field, original_ref}); a blanked operand is always-true, so the user must re-wire it.
    neutralized_conditions: list[dict[str, str]] = field(default_factory=list)
    hoisted_global_variables: dict[str, dict[str, Any]] = field(default_factory=dict)
    # dbt-factory PyDABs hooks; each entry is the SetupTask config dict ({hook_module, job_key,
    # manifest_path, note}). The user must `pip install databricks-dbt-factory` before deploy.
    pydabs_dbt_factories: list[dict[str, Any]] = field(default_factory=list)
    # Airflow jobs with catchup=True or a generated logical-date resolver; each entry is the SetupTask
    # config dict ({pipeline, catchup, date_resolver}). History is replayed via a native Databricks
    # backfill that overrides the resolver's trigger-instant parameters.
    airflow_backfills: list[dict[str, Any]] = field(default_factory=list)
    # Report entries dropped by _load_report because they were not a dict with 'name' and 'tasks'.
    # Each entry is a human-readable identifier (the pipeline name, or ``index N`` when unnamed) so a
    # skipped pipeline is surfaced rather than silently missing from the bundle.
    skipped_pipelines: list[str] = field(default_factory=list)
    # Bundle variables declared without a default (name -> description); `bundle validate` fails until
    # the user supplies each one.
    required_variables: dict[str, str] = field(default_factory=dict)
    # Job parameters emitted with a synthetic ``default: ""`` because the ADF pipeline parameter had no
    # default (it was supplied by the caller at ExecutePipeline/trigger time). Each entry is
    # ``{job, name}``; the operator must override these at run/deploy time or the run gets "".
    synthetic_default_parameters: list[dict[str, str]] = field(default_factory=list)

    task_value_warnings: list[dict[str, str]] = field(default_factory=list)

    def is_empty(self) -> bool:
        """Return ``True`` when nothing needs to happen before ``bundle run``."""
        return (
            not self.task_value_warnings
            and not self.secrets
            and not self.missing_notebooks
            and not self.cross_bundle_refs
            and not self.empty_parameters
            and not self.compute_notes
            and not self.network_endpoints
            and not self.manual_parameters
            and not self.parameter_approximations
            and not self.manual_variable_rollups
            and not self.dynamic_notebook_dispatches
            and not self.unresolved_libraries
            and not self.manual_variable_inits
            and not self.manual_schedule_time_of_day
            and not self.manual_credentials
            and not self.neutralized_conditions
            and not self.hoisted_global_variables
            and not self.pydabs_dbt_factories
            and not self.airflow_backfills
            and not self.skipped_pipelines
            and not self.required_variables
            and not self.synthetic_default_parameters
        )


def _walk_tasks(tasks: list[dict[str, Any]]):
    """Yields every task dict including nested ``for_each_task.task`` bodies."""
    for task in tasks:
        yield task
        for_each = task.get("for_each_task")
        if for_each and isinstance(for_each.get("task"), dict):
            yield from _walk_tasks([for_each["task"]])


def scan_notebooks_for_secrets(notebooks: list[DabNotebook]) -> dict[str, set[str]]:
    """Extracts all ``dbutils.secrets.get(scope=..., key=...)`` references.

    Args:
        notebooks: Generated notebooks in the bundle.

    Returns:
        Mapping of scope name to the set of keys referenced within that scope.
    """
    scopes: dict[str, set[str]] = {}
    for notebook in notebooks:
        for scope_name, key in _SECRET_REFERENCE.findall(notebook.content):
            scopes.setdefault(scope_name, set()).add(key)
    return scopes


def collect_missing_notebooks(
    notebooks: list[DabNotebook],
    tasks: list[dict[str, Any]],
) -> list[MissingNotebook]:
    """Identify notebook stubs the user must replace before running the bundle.

    Args:
        notebooks: Generated notebooks in the bundle.
        tasks: Top-level task dicts (used to correlate widgets and paths).

    Returns:
        List of :class:`MissingNotebook` entries sorted by task_key.
    """
    task_by_path: dict[str, dict[str, Any]] = {}
    for task in _walk_tasks(tasks):
        notebook_task = task.get("notebook_task") or {}
        path = notebook_task.get("notebook_path", "")
        if path:
            task_by_path[path] = task

    missing: list[MissingNotebook] = []
    for notebook in notebooks:
        if not _NOT_IMPLEMENTED_STUB.search(notebook.content):
            continue

        workspace_match = _WORKSPACE_PATH_HEADER.search(notebook.content)
        workspace_path = workspace_match.group(1) if workspace_match else ""

        bundle_relative_notebook_path = f"../src/{notebook.relative_path}"
        task = task_by_path.get(bundle_relative_notebook_path)
        task_key = task.get("task_key", notebook.relative_path) if task else notebook.relative_path
        base_parameters: dict[str, str] = {}
        if task and "notebook_task" in task:
            base_parameters = task["notebook_task"].get("base_parameters") or {}
        widget_names = sorted(base_parameters.keys())

        missing.append(
            MissingNotebook(
                task_key=task_key,
                workspace_path=workspace_path,
                bundle_path=f"src/{notebook.relative_path}",
                widget_names=widget_names,
            )
        )

    missing.sort(key=lambda n: n.task_key)
    return missing


def collect_cross_bundle_refs(tasks: list[dict[str, Any]], known_bundle_jobs: set[str]) -> list[CrossBundleReference]:
    """Finds ``run_job_task`` entries pointing outside this bundle.

    Args:
        tasks: Top-level task dicts.
        known_bundle_jobs: Resource keys of jobs defined in this bundle.

    Returns:
        List of :class:`CrossBundleReference` entries.
    """
    pattern = re.compile(r"\$\{resources\.jobs\.([^.]+)\.id\}")
    refs: list[CrossBundleReference] = []
    for task in _walk_tasks(tasks):
        run_job = task.get("run_job_task")
        if not run_job:
            continue
        job_id_reference = run_job.get("job_id", "")
        match = pattern.search(str(job_id_reference))
        if not match:
            continue
        target = match.group(1)
        if target in known_bundle_jobs:
            continue
        refs.append(CrossBundleReference(task_key=task.get("task_key", ""), target_pipeline=target))
    return refs


def collect_empty_parameters(tasks: list[dict[str, Any]]) -> list[EmptyParameter]:
    """Finds base_parameters whose values are empty strings.

    Args:
        tasks: All top-level task dicts in the bundle.

    Returns:
        One :class:`EmptyParameter` per empty widget, sorted for stability.
    """
    empty: list[EmptyParameter] = []
    for task in _walk_tasks(tasks):
        notebook_task = task.get("notebook_task") or {}
        for widget_name, value in (notebook_task.get("base_parameters") or {}).items():
            if isinstance(value, str) and value == "":
                empty.append(EmptyParameter(task_key=task.get("task_key", ""), widget_name=widget_name))
    empty.sort(key=lambda parameter: (parameter.task_key, parameter.widget_name))
    return empty


def collect_network_endpoints(notebooks: list[DabNotebook]) -> list[NetworkEndpoint]:
    """Scans generated notebook content for network-dependent endpoints.

    Args:
        notebooks: All generated notebooks in the bundle.

    Returns:
        Sorted, deduplicated list of :class:`NetworkEndpoint` records.
    """
    seen: set[tuple[str, str]] = set()
    endpoints: list[NetworkEndpoint] = []

    jdbc_scope_re = re.compile(
        r"""dbutils\.secrets\.get\(\s*scope\s*=\s*["']([^"']+)["']\s*,\s*key\s*=\s*["']jdbc-url["']""",
    )
    requests_re = re.compile(r"\brequests\.(?:get|post|put|patch|delete|request)\(")
    https_url_re = re.compile(r"https?://[A-Za-z0-9.\-]+(?::\d+)?/?")
    storage_url_re = re.compile(r"(?:abfss|wasbs)://[A-Za-z0-9_.\-@/]+")

    for notebook in notebooks:
        content = notebook.content
        for scope_name in jdbc_scope_re.findall(content):
            key = ("jdbc", scope_name)
            if key not in seen:
                seen.add(key)
                endpoints.append(
                    NetworkEndpoint(
                        kind="jdbc",
                        target=scope_name,
                        notes=(
                            "JDBC database read by the generated notebook. "
                            "Confirm the workspace has network reach to the database "
                            "(VNet peering, private endpoint, or firewall allowlist) "
                            "before running the job."
                        ),
                    )
                )

        if requests_re.search(content):
            for url in https_url_re.findall(content):
                # Trim placeholders like ``https://example.com/...`` that we
                # emit in fallback bodies — they are not real endpoints.
                if "example.com" in url:
                    continue
                key = ("http", url)
                if key not in seen:
                    seen.add(key)
                    endpoints.append(
                        NetworkEndpoint(
                            kind="http",
                            target=url,
                            notes="HTTP/S endpoint reached via `requests`. Verify outbound HTTPS is allowed.",
                        )
                    )

        for storage_url in storage_url_re.findall(content):
            key = ("storage", storage_url)
            if key not in seen:
                seen.add(key)
                endpoints.append(
                    NetworkEndpoint(
                        kind="storage",
                        target=storage_url,
                        notes="Cloud storage path. Best reached through a Unity Catalog external volume.",
                    )
                )

    endpoints.sort(key=lambda endpoint: (endpoint.kind, endpoint.target))
    return endpoints


def _string_fields(value: Any, path: str = ""):
    """Yields strings with their field paths, leaving the top-level for_each body to its own scan."""
    if isinstance(value, str):
        yield path, value
    elif isinstance(value, dict):
        for name, child in value.items():
            if name != "for_each_task" or path:
                yield from _string_fields(child, f"{path}.{name}" if path else name)
            elif isinstance(child, dict):
                yield from _string_fields(
                    {name: value for name, value in child.items() if name != "task"},
                    f"{path}.for_each_task".lstrip("."),
                )
    elif isinstance(value, list):
        for index, child in enumerate(value):
            yield from _string_fields(child, f"{path}[{index}]")


def _task_value_producer(
    producer: dict[str, Any], notebook_by_path: dict[str, DabNotebook], key: str
) -> tuple[str, str] | None:
    """Returns a producer's source path and required manual action when needed."""
    for task_type in ("notebook_task", "spark_python_task", "spark_jar_task", "run_job_task", "sql_task"):
        if task_type not in producer:
            continue
        configuration = producer[task_type]
        path = configuration.get(
            "notebook_path", configuration.get("python_file", configuration.get("file", {}).get("path", ""))
        )
        notebook = notebook_by_path.get(path)
        if task_type == "notebook_task" and notebook is not None and notebook.source_path is None:
            return None
        if notebook is not None and notebook.source_path:
            path = f"{notebook.source_path} (bundled as {path})"
        if task_type == "spark_jar_task":
            path = ", ".join(library["jar"] for library in producer.get("libraries", []) if "jar" in library)
        if task_type == "run_job_task":
            action = "Not supported; redesign needed. A parent job cannot read a child job's task values."
        elif task_type == "sql_task":
            action = "Not supported; redesign needed. SQL tasks cannot set task values."
        elif task_type == "spark_jar_task":
            action = "Not supported; redesign needed. Publish the result through shared storage and a Python task."
        else:
            action = f'Add `dbutils.jobs.taskValues.set(key="{key}", value=...)` to the producer code.'
        return path, action
    return None


def _collect_task_value_warnings(tasks: list[dict[str, Any]], notebooks: list[DabNotebook]) -> list[dict[str, str]]:
    """Finds references whose producer needs manual task value publishing."""
    notebook_by_path = {f"../src/{notebook.relative_path}": notebook for notebook in notebooks}
    producers = {task["task_key"]: task for task in _walk_tasks(tasks)}
    warnings = []
    for consumer in _walk_tasks(tasks):
        for field_path, value in _string_fields(consumer):
            for producer_key, key in re.findall(r"\{\{\s*tasks\.([\w-]+)\.values\.([\w-]+)\s*\}\}", value):
                details = _task_value_producer(producers.get(producer_key, {}), notebook_by_path, key)
                if details is None:
                    continue
                path, action = details
                warnings.append(
                    dict(
                        consumer=consumer["task_key"],
                        field=field_path,
                        producer=producer_key,
                        key=key,
                        path=path,
                        action=action,
                    )
                )
    return warnings


def build_prereqs(
    *,
    notebooks: list[DabNotebook],
    tasks: list[dict[str, Any]],
    known_bundle_jobs: set[str],
    cross_bundle_variables: dict[str, str] | None = None,
    compute_notes: list[str] | None = None,
    manual_parameters: list[ManualParameter] | None = None,
    parameter_approximations: list[ParameterApproximation] | None = None,
    manual_variable_rollups: list[dict[str, Any]] | None = None,
    secret_instructions: list[SecretInstruction] | None = None,
    dynamic_notebook_dispatches: list[dict[str, Any]] | None = None,
    unresolved_libraries: list[dict[str, Any]] | None = None,
    manual_variable_inits: list[dict[str, Any]] | None = None,
    manual_schedule_time_of_day: list[dict[str, Any]] | None = None,
    manual_credentials: list[dict[str, Any]] | None = None,
    neutralized_conditions: list[dict[str, str]] | None = None,
    hoisted_global_variables: dict[str, dict[str, Any]] | None = None,
    pydabs_dbt_factories: list[dict[str, Any]] | None = None,
    airflow_backfills: list[dict[str, Any]] | None = None,
    skipped_pipelines: list[str] | None = None,
    required_variables: dict[str, str] | None = None,
    synthetic_default_parameters: list[dict[str, str]] | None = None,
    task_groups: list[list[dict[str, Any]]] | None = None,
) -> Prereqs:
    """Assemble a :class:`Prereqs` from the bundle's generated artifacts.

    Args:
        notebooks: All generated notebooks (including inner-workflow notebooks).
        tasks: All task dicts in the bundle (including inner-workflow tasks).
        known_bundle_jobs: Resource keys for every job defined in this bundle.
        cross_bundle_variables: Map of bundle-variable name → target pipeline
            name for every ExecutePipeline reference the bundler translated
            as ``${var.<name>}``.  The user must supply a numeric job ID for
            each one before running.
        compute_notes: Free-form compute/configuration notes to surface.
        task_groups: Tasks grouped by job to resolve producer keys within their job.

    Returns:
        A :class:`Prereqs` aggregating everything the user must do before
        ``databricks bundle run``.
    """
    cross_bundle = [
        CrossBundleReference(task_key=variable_name, target_pipeline=target_pipeline)
        for variable_name, target_pipeline in sorted((cross_bundle_variables or {}).items())
    ]
    # Also fold in any residual ${resources.jobs.X.id} refs we see directly in
    # the tasks (in case upstream still emits them).
    cross_bundle.extend(collect_cross_bundle_refs(tasks, known_bundle_jobs))

    # LSC3-006: union notebook-scanned secrets with the workflow's typed SecretInstruction list so
    # SETUP.md Option A (scope/key checklist) and Option B (create_secrets.py) reference the same
    # (scope, key) set. De-dupe by scope; later additions don't overwrite earlier values.
    secrets = scan_notebooks_for_secrets(notebooks)
    for instruction in secret_instructions or []:
        secrets.setdefault(instruction.scope, set()).add(instruction.key)
    return Prereqs(
        task_value_warnings=[
            warning
            for group in (task_groups if task_groups is not None else [tasks])
            for warning in _collect_task_value_warnings(group, notebooks)
        ],
        secrets=secrets,
        missing_notebooks=collect_missing_notebooks(notebooks, tasks),
        cross_bundle_refs=cross_bundle,
        empty_parameters=collect_empty_parameters(tasks),
        compute_notes=list(compute_notes or []),
        network_endpoints=collect_network_endpoints(notebooks),
        manual_parameters=list(manual_parameters or []),
        parameter_approximations=list(parameter_approximations or []),
        manual_variable_rollups=list(manual_variable_rollups or []),
        dynamic_notebook_dispatches=list(dynamic_notebook_dispatches or []),
        unresolved_libraries=list(unresolved_libraries or []),
        manual_variable_inits=list(manual_variable_inits or []),
        manual_schedule_time_of_day=list(manual_schedule_time_of_day or []),
        manual_credentials=list(manual_credentials or []),
        neutralized_conditions=list(neutralized_conditions or []),
        hoisted_global_variables=dict(hoisted_global_variables or {}),
        pydabs_dbt_factories=list(pydabs_dbt_factories or []),
        airflow_backfills=list(airflow_backfills or []),
        skipped_pipelines=list(skipped_pipelines or []),
        required_variables=dict(required_variables or {}),
        synthetic_default_parameters=list(synthetic_default_parameters or []),
    )


def render_setup_md(prereqs: Prereqs, *, bundle_name: str) -> str:
    """Renders a :class:`Prereqs` into a human-readable ``SETUP.md``.

    Args:
        prereqs: Collected dependencies for this bundle.
        bundle_name: Bundle name (used in the header).

    Returns:
        Markdown source as a string.  Always begins with a header so the
        file is consistent even when nothing needs to happen.
    """
    lines: list[str] = [
        f"# Setup for bundle `{bundle_name}`",
        "",
    ]

    if prereqs.is_empty():
        lines.extend(
            [
                "This bundle has no external prerequisites. Deploy it and run the job:",
                "",
                "```bash",
                "databricks bundle validate",
                "databricks bundle deploy -t dev",
                "```",
                "",
            ]
        )
        return "\n".join(lines)

    lines.append(
        "Complete every step below before running the bundle. "
        "Deployment itself is **not** listed — it is the step that comes *after* everything here."
    )
    lines.append("")

    if prereqs.task_value_warnings:
        lines.extend(
            [
                "## Task values from user code — manual action required",
                "",
                "flowx does not generate these producers or publish their output keys. "
                "`dbutils.notebook.exit()` alone is not readable as a task value.",
                "",
                "| Consumer task | Field or parameter | Producer task | Key | Notebook or file path | "
                "Required action |",
                "|---|---|---|---|---|---|",
            ]
        )
        for warning in prereqs.task_value_warnings:
            cells = [f"`{warning[name]}`" for name in ("consumer", "field", "producer", "key", "path")]
            lines.append("| " + " | ".join([*cells, warning["action"]]) + " |")
        lines.append("")

    if prereqs.required_variables:
        lines.append("## Required bundle variables")
        lines.append("")
        lines.append(
            "These variables have no default. `databricks bundle validate` reports them as missing until you "
            "supply a value for the target workspace, either under `targets.<target>.variables` in "
            "`databricks.yml` or with `--var name=value`:"
        )
        lines.append("")
        lines.append("| Variable | What to set |")
        lines.append("|---|---|")
        for name, description in sorted(prereqs.required_variables.items()):
            lines.append(f"| `{name}` | {description} |")
        lines.append("")
        lines.append("```bash")
        lines.append(
            "databricks bundle validate -t dev "
            + " ".join(f"--var {name}=<value>" for name in sorted(prereqs.required_variables))
        )
        lines.append("```")
        lines.append("")

    if prereqs.secrets:
        lines.append("## Secret scopes and values")
        lines.append("")
        lines.append(
            "The generated notebooks read credentials via `dbutils.secrets.get(...)`. "
            "You have two equivalent ways to provision the scopes and keys:"
        )
        lines.append("")
        lines.append(
            "**Option A — run `src/setup/create_secrets.py`** in the target workspace. "
            "It creates every scope and populates each key with a `PLACEHOLDER` value "
            "that you then replace with a real credential."
        )
        lines.append("")
        lines.append("**Option B — use the CLI directly:**")
        lines.append("")
        lines.append("```bash")
        for scope_name in sorted(prereqs.secrets):
            lines.append(f"databricks secrets create-scope {scope_name}")
            for key in sorted(prereqs.secrets[scope_name]):
                lines.append(f"databricks secrets put-secret {scope_name} {key}")
        lines.append("```")
        lines.append("")
        lines.append(
            '`put-secret` opens an editor by default; pass `--json \'{"string_value": "…"}\'` '
            "for a non-interactive flow."
        )
        lines.append("")

    if prereqs.hoisted_global_variables:
        lines.append("## Factory global parameters (bundle variables)")
        lines.append("")
        lines.append(
            "These ADF factory global parameters were hoisted to DAB bundle variables "
            "(`global_parameter_resolution=bundle_variable`). Each is declared in `databricks.yml` "
            "with its factory value as the default, so a deploy with no overrides reproduces the "
            "original behaviour. Override per target in `databricks.yml` or at deploy time:"
        )
        lines.append("")
        lines.append("```bash")
        for name in sorted(prereqs.hoisted_global_variables):
            lines.append(f'databricks bundle deploy -t <target> --var "{name}=<value>"')
        lines.append("```")
        lines.append("")
        lines.append(
            "> **Security note:** the factory-value defaults are stored in plaintext in "
            "`databricks.yml`. For any sensitive value (tokens, connection strings, URLs with "
            "embedded SAS signatures), clear the default and supply it at deploy time via `--var`, "
            "a per-target override, or a secret scope instead of committing it to the bundle."
        )
        lines.append("")

    if prereqs.missing_notebooks:
        lines.append("## Notebooks to author")
        lines.append("")
        lines.append(
            "The following notebooks are stubs that raise `NotImplementedError`. "
            "flowx could not download the source (either no workspace path was "
            "supplied in ADF, or the path did not resolve against the "
            "authenticated workspace). Replace each stub with the real logic."
        )
        lines.append("")
        lines.append("| Task | Workspace path (ADF) | Stub in bundle | Widgets available |")
        lines.append("|---|---|---|---|")
        for missing_notebook in prereqs.missing_notebooks:
            source_cell = f"`{missing_notebook.workspace_path}`" if missing_notebook.workspace_path else "*(none)*"
            widgets_cell = (
                ", ".join(f"`{name}`" for name in missing_notebook.widget_names)
                if missing_notebook.widget_names
                else "*(none)*"
            )
            lines.append(
                f"| `{missing_notebook.task_key}` | {source_cell} | `{missing_notebook.bundle_path}` | {widgets_cell} |"
            )
        lines.append("")
        lines.append(
            "If the workspace path exists in a reachable Databricks workspace, you can "
            "have flowx re-ingest it by running `databricks workspace export` and "
            "placing the result at the indicated bundle path."
        )
        lines.append("")

    if prereqs.cross_bundle_refs:
        lines.append("## Cross-bundle job references")
        lines.append("")
        lines.append(
            "Each row below describes a `run_job_task` that invokes a job **not** "
            "defined in this bundle. flowx replaced each external resource reference "
            "with a declared bundle variable (`${var.<name>}`). Before validating, "
            "deploying, or running the bundle, populate the variable with the numeric "
            "job ID the target pipeline was deployed under — either set a `default:` "
            'in `databricks.yml` or pass `--var "<name>=<job_id>"` to the bundle command.'
        )
        lines.append("")
        lines.append("| Variable | Target pipeline |")
        lines.append("|---|---|")
        for ref in prereqs.cross_bundle_refs:
            lines.append(f"| `{ref.task_key}` | `{ref.target_pipeline}` |")
        lines.append("")

    if prereqs.empty_parameters:
        lines.append("## Unresolved task parameters")
        lines.append("")
        lines.append(
            "The translator left the base_parameters below with empty-string "
            "defaults — either the source ADF activity carried a value that "
            "couldn't be resolved, or it depended on pipeline state (variables, "
            "activity outputs) that doesn't cross the bundle boundary.  Review "
            "each entry and either set a real default in the job YAML or pass "
            "a value via `databricks bundle run ... --params '{<widget>:<value>}'`."
        )
        lines.append("")
        lines.append("| Task | Widget |")
        lines.append("|---|---|")
        for empty_parameter in prereqs.empty_parameters:
            lines.append(f"| `{empty_parameter.task_key}` | `{empty_parameter.widget_name}` |")
        lines.append("")

    if prereqs.synthetic_default_parameters:
        lines.append("## Job parameters without an ADF default")
        lines.append("")
        lines.append(
            "The job parameters below had no default in the source ADF pipeline — they were supplied "
            "by the caller at ExecutePipeline (or trigger) time. A DAB job parameter must declare a "
            '`default`, so flowx emitted `default: ""` to keep the bundle deploy-valid. **Override '
            "each one** at run time (`databricks bundle run <job> --params '{<param>:<value>}'`) or set "
            "a real default in the job YAML — a run that omits it receives an empty string rather than "
            "failing fast."
        )
        lines.append("")
        lines.append("| Job | Parameter |")
        lines.append("|---|---|")
        for parameter in prereqs.synthetic_default_parameters:
            lines.append(f"| `{parameter.get('job', '')}` | `{parameter.get('name', '')}` |")
        lines.append("")

    if prereqs.compute_notes:
        lines.append("## Compute configuration")
        lines.append("")
        for note in prereqs.compute_notes:
            lines.append(f"- {note}")
        lines.append("")

    if prereqs.manual_parameters:
        lines.append("## Existing-notebook parameter handling")
        lines.append("")
        lines.append(
            "The translator could not evaluate the following base_parameters into DAB-compatible "
            "values.  These come from ADF expressions that need runtime context (e.g. `utcnow()`, "
            "`activity().output...`) which DAB does not evaluate.  The tasks below already point "
            "at existing workspace notebooks, so flowx cannot inject the computation; **update "
            "the listed notebooks to compute each value in-line** (the original ADF expression is "
            "shown so you know what runtime value to produce)."
        )
        lines.append("")
        lines.append("| Task | Existing notebook | Widget | Original ADF expression |")
        lines.append("|---|---|---|---|")
        for manual_parameter in prereqs.manual_parameters:
            lines.append(
                f"| `{manual_parameter.task_key}` | `{manual_parameter.notebook_path}` "
                f"| `{manual_parameter.widget_name}` | `{manual_parameter.raw_expression}` |"
            )
        lines.append("")

    if prereqs.parameter_approximations:
        lines.append("## Parameter substitutions")
        lines.append("")
        lines.append(
            "flowx mapped the ADF expressions below to Databricks dynamic value "
            "references so they land directly in the bundle YAML. The substitutions are "
            "semantically *close* but not identical to the originals; review the listed "
            "caveats and decide whether each replacement is acceptable for your workload."
        )
        lines.append("")
        lines.append("| Task | Widget | Original ADF expression | Replacement | Caveat |")
        lines.append("|---|---|---|---|---|")
        for approximation in prereqs.parameter_approximations:
            lines.append(
                f"| `{approximation.task_key}` | `{approximation.widget_name}` "
                f"| `{approximation.raw_expression}` | `{approximation.replacement}` "
                f"| {approximation.note} |"
            )
        lines.append("")

    if prereqs.dynamic_notebook_dispatches:
        lines.append("## Dynamic notebook dispatch")
        lines.append("")
        lines.append(
            "The ADF activities below carried a runtime expression for "
            "`notebookPath`.  flowx emitted a dispatch-stub notebook for "
            "each one that reads the resolved path from the listed widget and "
            "calls `dbutils.notebook.run()`.  Supply the widget value at job "
            "runtime (via `--params`, a parent task value, or job parameter "
            "default) so the stub can dispatch to the correct notebook."
        )
        lines.append("")
        lines.append("| Task | Activity | Widget | Original ADF expression |")
        lines.append("|---|---|---|---|")
        for entry in prereqs.dynamic_notebook_dispatches:
            task_key = entry.get("task_key", "")
            activity_name = entry.get("activity_name", "")
            widget_name = entry.get("widget_name", "")
            expression = entry.get("expression", "")
            lines.append(
                f"| `{task_key}` | `{activity_name}` | `dbutils.widgets.get('{widget_name}')` | `{expression}` |"
            )
        lines.append("")

    if prereqs.unresolved_libraries:
        lines.append("## Unresolved libraries")
        lines.append("")
        lines.append(
            "The library descriptors below carried ADF expressions that "
            "couldn't be reduced to a real path or DAB reference.  Without "
            "resolution the cluster would try to install a file literally "
            "named like the expression and fail at job-run time.  Either "
            "populate the missing identifiers (see the `Missing` column) "
            "or replace the entry with a static path before deploying."
        )
        lines.append("")
        lines.append("| Task | Library type | Expression | Missing |")
        lines.append("|---|---|---|---|")
        for entry in prereqs.unresolved_libraries:
            task_key = entry.get("task_key", "")
            lib_type = entry.get("library_type", "")
            expression = entry.get("expression", "")
            missing = ", ".join(entry.get("missing") or []) or "*(unknown)*"
            lines.append(f"| `{task_key}` | `{lib_type}` | `{expression}` | {missing} |")
        lines.append("")

    if prereqs.manual_variable_inits:
        lines.append("## Manual variable initialisation")
        lines.append("")
        lines.append(
            "The ADF SetVariable activities below carried expressions the "
            "translator couldn't lower.  flowx blanked the variable's "
            "initial value to keep the bundle YAML valid.  Compute the real "
            "value yourself (e.g. via a parent task value or runtime widget) "
            "before downstream tasks read the variable."
        )
        lines.append("")
        lines.append("| Task | Variable | Original ADF expression |")
        lines.append("|---|---|---|")
        for entry in prereqs.manual_variable_inits:
            task_key = entry.get("task_key", "")
            variable_name = entry.get("variable_name", "")
            expression = entry.get("expression", "")
            lines.append(f"| `{task_key}` | `{variable_name}` | `{expression}` |")
        lines.append("")

    if prereqs.manual_schedule_time_of_day:
        lines.append("## Manual schedule time-of-day")
        lines.append("")
        lines.append(
            "The ADF triggers below declared a `schedule` block (hours / "
            "minutes / weekDays) the cron emitter couldn't fully encode.  "
            "Review the spec and add the desired time-of-day to the job's "
            "`schedule.quartz_cron_expression` manually."
        )
        lines.append("")
        lines.append("| Pipeline | Frequency | Interval | Time-of-day spec |")
        lines.append("|---|---|---|---|")
        for entry in prereqs.manual_schedule_time_of_day:
            pipeline = entry.get("pipeline", "")
            frequency = entry.get("frequency", "")
            interval = entry.get("interval", "")
            tod_spec = entry.get("time_of_day_note", "")
            lines.append(f"| `{pipeline}` | `{frequency}` | `{interval}` | `{tod_spec}` |")
        lines.append("")

    if prereqs.airflow_backfills:
        backfills = sorted(prereqs.airflow_backfills, key=lambda config: config.get("pipeline", ""))
        lines.append("## Backfill and Airflow logical dates")
        lines.append("")
        lines.append(
            "Replay history with a "
            "[native Databricks backfill](https://docs.databricks.com/aws/en/jobs/backfill-jobs). Airflow "
            "`catchup=True` has no DABs schedule setting, so a backfill is how missed intervals are run."
        )
        lines.append("")
        if any(entry.get("date_resolver") for entry in backfills):
            lines.append(
                "Jobs that read Airflow interval macros (`ds`, `ts`, `data_interval_start`, ...) compute them "
                "in the generated first task `__flowx_airflow_dates`, which reproduces Airflow's rendering "
                "from the run's trigger instant. For a data-interval timetable (Airflow 2 cron and "
                "`timedelta` schedules) the logical date is the previous schedule tick, not the fire time. "
                "These jobs declare three parameters:"
            )
            lines.append("")
            lines.append("| Parameter | Default | Role |")
            lines.append("|---|---|---|")
            lines.append(
                "| `__flowx_airflow_trigger_time` | `{{job.trigger.time.iso_datetime}}` | "
                "The fire instant the macros are derived from. |"
            )
            lines.append(
                "| `__flowx_airflow_trigger_type` | `{{job.trigger.type}}` | "
                "`one_time` and `run_job_task` runs keep the trigger instant as their logical date, "
                "as an Airflow manual run does. |"
            )
            lines.append(
                "| `__flowx_airflow_logical_date` | empty | "
                "An explicit logical date for an exact partition replay; it wins and is not shifted. |"
            )
            lines.append("")
            lines.append(
                "In a backfill, override `__flowx_airflow_trigger_time` with `{{backfill.iso_datetime}}` "
                "and set `__flowx_airflow_trigger_type` to `periodic`, so each replayed window is shifted "
                "exactly as its scheduled run would be. Setting the trigger type matters: a backfill run's "
                "own trigger type is not documented, and a manual value would skip the shift. Never "
                "override a derived date. To rerun one specific partition instead, set "
                "`__flowx_airflow_logical_date` to that logical date."
            )
            lines.append("")
        for entry in backfills:
            notes = [
                label
                for label, present in (
                    ("catchup=True", entry.get("catchup")),
                    ("resolves Airflow logical dates", entry.get("date_resolver")),
                )
                if present
            ]
            suffix = f" ({', '.join(notes)})" if notes else ""
            lines.append(f"- `{entry.get('pipeline', '')}`{suffix}")
        lines.append("")

    if prereqs.manual_credentials:
        lines.append("## Manual credential setup")
        lines.append("")
        lines.append(
            "The cluster compute backing the tasks below was authenticated in "
            "ADF via a managed identity / CredentialReference that has no "
            "direct Databricks equivalent.  flowx defaulted the bundle's "
            "default_cluster to `single_user_name: ${workspace.current_user.userName}` "
            "so deployment works for the deploying user, but production runs "
            "should swap that for a service principal."
        )
        lines.append("")
        lines.append("| Source | Linked service | ADF authentication | Suggested Databricks setup |")
        lines.append("|---|---|---|---|")
        for entry in prereqs.manual_credentials:
            source = entry.get("activity_name") or entry.get("source", "")
            linked_service = entry.get("linked_service", "")
            auth = entry.get("authentication", "")
            note = entry.get(
                "note",
                "Swap `single_user_name` to the SP application ID or set `run_as.service_principal_name` on the job.",
            )
            lines.append(f"| `{source}` | `{linked_service}` | `{auth}` | {note} |")
        lines.append("")

    if prereqs.neutralized_conditions:
        lines.append("## Conditions neutralized to always-true — manual re-wiring required")
        lines.append("")
        lines.append(
            "The IfCondition tasks below referenced a task value that lives only "
            "in another job (typically a parent-job init task hoisted out of a "
            "split-out ForEach inner job). Databricks task values cannot cross "
            "`run_job_task` boundaries, so flowx blanked the operand. A blanked "
            "operand makes the predicate `NOT_EQUAL('', '0')` **always true**, so the "
            "branch now runs unconditionally. Re-wire each condition below — either "
            "recompute the operand inside this job or pass it as a job parameter."
        )
        lines.append("")
        lines.append("| Condition task | Operand | Original reference |")
        lines.append("|---|---|---|")
        for entry in prereqs.neutralized_conditions:
            task_key = entry.get("task_key", "")
            field_name = entry.get("field", "")
            original = entry.get("original_ref", "")
            lines.append(f"| `{task_key}` | `{field_name}` | `{original}` |")
        lines.append("")

    if prereqs.manual_variable_rollups:
        lines.append("## Manual variable roll-ups")
        lines.append("")
        lines.append(
            "These variables are mutated inside a ForEach inner-job but read by a "
            "sibling task in the parent. Databricks task values cannot cross "
            "`run_job_task` boundaries, so the sibling reads the stale init value. "
            "Add a roll-up notebook task that copies the final value back to a "
            "parent-scope task value before the sibling task runs."
        )
        lines.append("")
        lines.append("| Variable | ForEach task | Workaround |")
        lines.append("|---|---|---|")
        for rollup in prereqs.manual_variable_rollups:
            var_name = rollup.get("variable_name", "")
            parent_key = rollup.get("parent_foreach", "")
            message = rollup.get("message", "")
            lines.append(f"| `{var_name}` | `{parent_key}` | {message} |")
        lines.append("")

    if prereqs.network_endpoints:
        lines.append("## Networking")
        lines.append("")
        lines.append(
            "The generated notebooks reach the following endpoints. Confirm the workspace's "
            "network profile permits each one before running the bundle. Private endpoints, "
            "VNet peering, or storage credentials may be required."
        )
        lines.append("")
        lines.append("| Type | Target | Notes |")
        lines.append("|---|---|---|")
        kind_label = {"jdbc": "Database (JDBC)", "http": "HTTP/S", "storage": "Cloud storage"}
        for endpoint in prereqs.network_endpoints:
            label = kind_label.get(endpoint.kind, endpoint.kind)
            lines.append(f"| {label} | `{endpoint.target}` | {endpoint.notes} |")
        lines.append("")

    if prereqs.pydabs_dbt_factories:
        lines.append("## dbt factory (PyDABs mode)")
        lines.append("")
        lines.append(
            "This bundle builds its dbt job(s) at deploy time via a PyDABs hook. `databricks.yml` "
            "already registers each hook under `python.resources`; complete the environment so "
            "`databricks bundle deploy` can run them:"
        )
        lines.append("")
        lines.append("1. Synchronize the generated Python project into the bundle's `python.venv_path`:")
        lines.append("   The generated `pyproject.toml` pins `databricks-dbt-factory`, PyDABs, and dbt.")
        lines.append("")
        lines.append("```bash")
        lines.append("uv sync")
        lines.append("```")
        lines.append("")
        lines.append("2. Ensure each dbt project's `manifest.json` exists (run `dbt parse`/`dbt compile`).")
        lines.append("")
        lines.append("| dbt job | Hook module | Manifest |")
        lines.append("|---|---|---|")
        for entry in prereqs.pydabs_dbt_factories:
            job_key = entry.get("job_key", "")
            module = entry.get("hook_module", "")
            manifest = entry.get("manifest_path", "")
            lines.append(f"| `{job_key}` | `{module}:load_resources` | `{manifest}` |")
        lines.append("")

    if prereqs.skipped_pipelines:
        lines.append("## Skipped pipelines")
        lines.append("")
        lines.append(
            "The translation report contained the following entries that flowx could not turn "
            "into a bundle (each was not a pipeline object with both `name` and `tasks`). They were "
            "skipped so the valid pipelines could still be generated. This usually signals a "
            "corrupt or truncated report — re-run `convert` for these pipelines and package again."
        )
        lines.append("")
        for skipped in prereqs.skipped_pipelines:
            # Backtick-wrap so pipeline names read cleanly and stay unambiguous in
            # Markdown even when they contain spaces or Markdown-special characters.
            lines.append(f"- `{skipped}`")
        lines.append("")

    return "\n".join(lines)
