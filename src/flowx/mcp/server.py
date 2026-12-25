"""MCP server exposing flowx as a single dispatcher tool, ``flowx(command, parameters)``.

Each command is a thin wrapper over ``python -m flowx.adapter`` (see :mod:`flowx.mcp.runner`);
keeping flowx to one tool stays under host tool-count caps such as Genie Code's 20-tool limit.
"""

from __future__ import annotations

import dataclasses
import json
import os
import shutil
import tempfile
from collections.abc import Callable
from pathlib import Path
from typing import Any

from mcp.server.fastmcp import FastMCP
from mcp.server.transport_security import TransportSecuritySettings

from flowx.agentic import (
    AGENTIC_SOURCE_REPRODUCIBILITY_EXIT_CODE,
    REVIEW_COUNTS_FILE,
    airflow_gap_findings,
    classify_airflow_gaps,
)
from flowx.mcp import runner
from flowx.skipped_dags import excluded_failed_pipelines, failed_airflow_pipelines


def _allowed_origins() -> list[str]:
    """Allowed browser/MCP origins from ``FLOWX_ALLOWED_ORIGINS`` (comma-separated, default ``*``)."""
    raw = os.environ.get("FLOWX_ALLOWED_ORIGINS", "*")
    return [origin.strip() for origin in raw.split(",") if origin.strip()]


def _transport_security() -> TransportSecuritySettings:
    """Builds transport-security settings with the SDK's DNS-rebinding check disabled.

    Returns:
        Settings that skip the Host/Origin allowlist check.

    Notes:
        Behind the Databricks Apps OAuth proxy the check misfires (403/421) and adds nothing on top
        of the proxy. Browser CORS is handled separately in :func:`build_http_app`. See the "MCP
        server design notes" in AGENTS.md.
    """
    return TransportSecuritySettings(enable_dns_rebinding_protection=False)


_INSTRUCTIONS = """\
flowx translates a source orchestrator's pipelines (Azure Data Factory or Apache Airflow) into
Databricks Lakeflow Jobs packaged as Declarative Automation Bundles (DABs). Everything is driven
through the single `flowx` tool: `flowx(command="<command>", parameters={...})`.

Every discover/convert/migrate call requires `source` ("adf" | "airflow") — there is no default.
ADF reads adf_volume_path | adf_workspace_path | adf_definitions | adf_source_path; Airflow reads
airflow_volume_path | airflow_workspace_path | airflow_definitions | airflow_source_path.

Typical flow (ADF shown; swap source + source-path for Airflow):
  flowx("inputs", {"phase": "discover", "source": "adf"})   # learn a phase's inputs
  flowx("discover", {"source": "adf", "adf_source_path": "...", "output_dir": "..."})
  flowx("enrich", {"output_dir": "...", "action": "prepare"})  # optional: read inventory.json to author insights
  flowx("enrich", {"output_dir": "...", "insights": {...}})   # optional: record agent-authored insights
  flowx("convert", {"source": "adf", "output_dir": "..."})
  flowx("inspect", {"report_path": "<output_dir>/.work/translation_report.json"})
  flowx("apply_answers", {"report_path": "...", "answers": ["id=value"], "output_dir": "..."})
  flowx("package", {"output_dir": "...", "catalog": "main", "schema": "default"})
  flowx("validate", {"output_dir": "...", "action": "prepare"})  # optional: review the bundle (flowx-validate)
To estimate current ADF spend (live Azure scan; needs the server's `azure` extra and Azure
credentials in its environment):
  flowx("profile", {"source": "adf", "output_dir": "...", "days": 30})
For a reviewed Airflow leaf gap, call `resolve_agentic` with action `prepare`, then `stage` with
provider-authored candidates, then `apply` with an explicit `accept_gap` allowlist. Hosted apply
must receive the same Airflow source input used for prepare because each hosted source copy is
temporary. Airflow `migrate` pauses before package with `status="needs_agentic_resolution"`; after
apply, call it again with `resume_agentic=true` to package the reviewed report. Structural gaps remain
explicit and require manual migration, deterministic support, or a future GraphPatch contract.
Or run it all at once:
  flowx("migrate", {"source": "airflow", "airflow_source_path": "...", "output_dir": "...",
                    "catalog": "...", "schema": "..."})

All phases share one output_dir. Provide source paths and output_dir as locations the server can
read/write (a local path, or a Unity Catalog Volume path when the host has volume access).
"""


def _phase_result(result: runner.AdapterResult, output_dir: Path, **extra: Any) -> dict[str, Any]:
    """Assemble a structured tool result from an adapter run plus artifacts."""
    payload: dict[str, Any] = {"ok": result.ok, "process": result.as_dict(), "output_dir": str(output_dir)}
    payload.update({k: v for k, v in extra.items() if v is not None})
    return payload


def _source_name(p: dict[str, Any]) -> str:
    """The migration source for a command; required as a string (no default).

    Raises ``KeyError`` when absent and ``ValueError`` when non-string; the dispatcher
    surfaces both as a clear error rather than coercing e.g. ``123`` to ``"123"``.
    """
    source = p["source"]
    if not isinstance(source, str):
        raise ValueError(f"'source' must be a string, got {type(source).__name__}")
    return source


def _resolve_source(p: dict[str, Any], path_key: str | None = None) -> tuple[str | None, Callable[[], None]]:
    """Resolve the migration source for a command into a local path the adapter can read.

    Source input modes, in priority order — a hosted app can't read the user's files directly, so
    it relies on the first three:

    1. ``<source>_volume_path`` — a UC Volume directory downloaded via the SDK Files API.
    2. ``<source>_workspace_path`` — a ``/Workspace`` directory downloaded via the SDK Workspace API.
       Both hosted path modes scale because the bytes bypass the agent.
    3. ``<source>_definitions`` — a small inline mapping materialized to a temporary source tree.
    4. ``<source>_source_path`` (e.g. ``airflow_source_path``) or the explicit ``path_key`` — a path
       the server itself can read. ``path_key`` is an *additional* key to try (e.g. ``source_dir``),
       not a replacement, so the source's natural key still resolves.
    """
    source = _source_name(p)
    volume_path = p.get(f"{source}_volume_path")
    if volume_path:
        src = runner.download_volume_dir(volume_path)
        return src, lambda: runner.cleanup_materialized(src)
    workspace_path = p.get(f"{source}_workspace_path")
    if workspace_path:
        src = runner.download_workspace_dir(workspace_path)
        return src, lambda: runner.cleanup_materialized(src)
    definitions = p.get(f"{source}_definitions")
    if definitions:
        if not isinstance(definitions, dict):
            raise ValueError(f"'{source}_definitions' must be a mapping of relative paths to content")
        src = (
            runner.materialize_adf_definitions(definitions)
            if source == "adf"
            else runner.materialize_airflow_definitions(definitions)
        )
        return src, lambda: runner.cleanup_materialized(src)
    candidate_keys = [f"{source}_source_path"]
    if path_key:
        candidate_keys.append(path_key)
    resolved = next((p[key] for key in candidate_keys if p.get(key)), None)
    return resolved, (lambda: None)


def _bundle_output(p: dict[str, Any], out: Path) -> dict[str, Any]:
    """Deliver the generated bundle to a location the user can reach.

    The server's ``output_dir`` is local/ephemeral, so the bundle is written to the target via the
    SDK (contents bypass the agent and it scales), in priority order:

    1. ``output_volume_path`` — upload to a UC Volume via the SDK Files API.
    2. ``output_workspace_path`` — upload to a ``/Workspace`` directory via the SDK Workspace API.
    3. neither — return the contents inline as ``bundle`` for the agent to persist (small bundles).
    """
    if p.get("output_volume_path"):
        return {"bundle_uploaded": runner.upload_tree_to_volume(out, p["output_volume_path"])}
    if p.get("output_workspace_path"):
        return {"bundle_uploaded": runner.upload_tree_to_workspace(out, p["output_workspace_path"])}
    return {"bundle": runner.read_tree(out)}


def _noop() -> None:
    """Cleanup placeholder used when there is no materialized source to remove."""


def _source_parameter_names(source: str) -> str:
    """Returns the accepted MCP source parameters for one migration source."""
    return " / ".join(
        (
            f"{source}_volume_path",
            f"{source}_workspace_path",
            f"{source}_definitions",
            f"{source}_source_path",
        )
    )


def _has_source_reference(parameters: dict[str, Any], source: str) -> bool:
    """Reports whether a request carries any source location or inline definition mapping."""
    return any(
        parameters.get(key)
        for key in (
            f"{source}_volume_path",
            f"{source}_workspace_path",
            f"{source}_definitions",
            f"{source}_source_path",
            "source_dir",
        )
    )


def _pending_options(inspect_result: dict[str, Any]) -> list[dict[str, Any]]:
    """Extract the per-pipeline configuration options still awaiting an answer.

    Reads the payload :func:`_cmd_inspect` returns (``{"questions": {"pipelines": [...]}}``)
    and keeps only pipelines that still have unanswered ``options`` — empty when nothing needs
    input, which is the signal for ``migrate`` to package without pausing.
    """
    questions = inspect_result.get("questions") or {}
    pipelines = questions.get("pipelines") or []
    return [pipeline for pipeline in pipelines if pipeline.get("options")]


# Command handlers: map a `parameters` dict to a structured result; required keys via p[...] so a
# missing one raises KeyError, which the dispatcher converts into a clear error.


def _excluded_dags(parameters: dict[str, Any]) -> list[str]:
    """Normalizes the MCP repeatable exclusion parameter."""
    value = parameters.get("exclude_dag") or parameters.get("exclude_dags") or []
    if isinstance(value, str):
        return [value]
    return [str(item) for item in value]


def _cmd_inputs(p: dict[str, Any]) -> dict[str, Any]:
    phase = p["phase"]
    args = ["inputs", phase]
    # package is source-independent; discover/convert prompts are source-specific (source required).
    if phase != "package":
        args += ["--source", _source_name(p)]
    result = runner.run_adapter(args)
    return {"ok": result.ok, "inputs": runner.parse_stdout_json(result), "process": result.as_dict()}


def _cmd_discover(p: dict[str, Any]) -> dict[str, Any]:
    output_dir = p.get("output_dir", "./flowx_output")
    source_name = _source_name(p)
    source, cleanup = _resolve_source(p)
    if not source:
        return {
            "ok": False,
            "error": f"Provide a source for '{source_name}' using one of: {_source_parameter_names(source_name)}.",
        }
    try:
        args = ["discover", "--source", source_name, "--source-path", source, "--output-dir", output_dir]
        if p.get("pipeline"):
            args += ["--pipeline", p["pipeline"]]
        for dag_id in _excluded_dags(p):
            args += ["--exclude-dag", dag_id]
        result = runner.run_adapter(args)
        out = Path(output_dir)
        return _phase_result(result, out, inventory=runner.summarize_inventory(out))
    finally:
        cleanup()


def _cmd_convert(p: dict[str, Any]) -> dict[str, Any]:
    output_dir = p.get("output_dir", "./flowx_output")
    source_name = _source_name(p)
    source, cleanup = _resolve_source(p)
    try:
        args = ["convert", "--source", source_name, "--output-dir", output_dir]
        if source:
            args += ["--source-path", source]
        if p.get("pipeline"):
            args += ["--pipeline", p["pipeline"]]
        for dag_id in _excluded_dags(p):
            args += ["--exclude-dag", dag_id]
        result = runner.run_adapter(args)
        out = Path(output_dir)
        return _phase_result(result, out, translation=runner.summarize_translation(out))
    finally:
        cleanup()


def _cmd_merge_agentic(p: dict[str, Any]) -> dict[str, Any]:
    source_name = _source_name(p)
    if source_name == "airflow":
        return {
            "ok": False,
            "error": "Airflow agentic merge is disabled; use the fingerprint-bound resolve_agentic workflow.",
        }
    args = [
        "convert",
        "--source",
        source_name,
        "--merge-agentic",
        "--report",
        p["report_path"],
        "--agentic-results",
        p["agentic_results_dir"],
    ]
    if p.get("output_path"):
        args += ["--output", p["output_path"]]
    result = runner.run_adapter(args)
    return {"ok": result.ok, "process": result.as_dict()}


def _cmd_resolve_agentic(p: dict[str, Any]) -> dict[str, Any]:
    """Run one Airflow gap-review action, rematerializing hosted source for prepare or apply."""
    source_name = _source_name(p)
    if source_name != "airflow":
        return {"ok": False, "error": "resolve_agentic is not enabled for ADF; ADF uses the legacy merge path."}
    action = p["action"]
    if action not in {"prepare", "stage", "apply"}:
        return {"ok": False, "error": "resolve_agentic action must be prepare, stage, or apply."}
    output_dir = Path(p.get("output_dir", "./flowx_output"))
    args: list[Any] = ["resolve-agentic", action, "--source", "airflow", "--output-dir", output_dir]
    cleanup = _noop
    try:
        if action == "prepare" or (action == "apply" and _has_source_reference(p, "airflow")):
            source_path, cleanup = _resolve_source(p, path_key="source_dir")
            if action == "prepare" and not source_path:
                return {
                    "ok": False,
                    "error": f"Provide one of: {_source_parameter_names('airflow')}.",
                }
            if source_path:
                args += ["--source-path", source_path]
        if p.get("report_path"):
            args += ["--report", p["report_path"]]
        if p.get("dbt_mode"):
            args += ["--dbt-mode", p["dbt_mode"]]
        if p.get("gap_id"):
            args += ["--gap-id", p["gap_id"]]
        accepted_gaps = p.get("accept_gap") or p.get("accept_gaps") or []
        if isinstance(accepted_gaps, str):
            accepted_gaps = [accepted_gaps]
        for gap_id in accepted_gaps:
            args += ["--accept-gap", gap_id]
        if p.get("accept_all"):
            args.append("--accept-all")
        if p.get("review_complete"):
            args.append("--review-complete")
        if p.get("review_manifest"):
            args += ["--review-manifest", p["review_manifest"]]
        if p.get("reset"):
            args.append("--reset")
        if p.get("replace"):
            args.append("--replace")

        raw_candidate_paths = p.get("candidate_paths") or []
        candidate_paths = [raw_candidate_paths] if isinstance(raw_candidate_paths, str) else list(raw_candidate_paths)
        inline_candidates = p.get("candidates") or []
        if isinstance(inline_candidates, dict):
            inline_candidates = [inline_candidates]
        with tempfile.TemporaryDirectory(prefix="flowx-agentic-candidates-") as temporary:
            for index, candidate in enumerate(inline_candidates):
                inline_path = Path(temporary) / f"candidate-{index}.json"
                inline_path.write_text(json.dumps(candidate, indent=2), encoding="utf-8")
                candidate_paths.append(str(inline_path))
            for candidate_path in candidate_paths:
                args += ["--candidate", candidate_path]
            result = runner.run_adapter(args)
        payload = runner.parse_stdout_json(result)
        extra: dict[str, Any] = {"result": payload}
        if action == "apply" and result.ok and isinstance(payload, dict):
            extra.update({key: int(payload[key]) for key in _REVIEW_COUNT_KEYS if isinstance(payload.get(key), int)})
        if action == "prepare" and result.ok:
            prepared_gaps = runner.read_json(output_dir / ".work" / "agentic" / "gaps.json")
            gaps = prepared_gaps
            if p.get("gap_id") and isinstance(prepared_gaps, list):
                gaps = [gap for gap in prepared_gaps if isinstance(gap, dict) and gap.get("gap_id") == p["gap_id"]]
            extra["gaps"] = gaps
            report = runner.read_json(Path(p["report_path"])) if p.get("report_path") else None
            if isinstance(prepared_gaps, list):
                extra.update(
                    classify_airflow_gaps(
                        report,
                        [gap for gap in prepared_gaps if isinstance(gap, dict)],
                    )
                )
        return {"ok": result.ok, "process": result.as_dict(), **extra}
    finally:
        cleanup()


# What a hosted agent needs to author insights: the cleansed inventory plus the activity details
# (the raw payloads) that live only in source_graphs.json. ADF discover writes both; Airflow writes no
# source_graphs.json, so it is sent only when present.
_ENRICH_AUTHORING_FILES = ("inventory.json", "source_graphs.json")


def _cmd_enrich(p: dict[str, Any]) -> dict[str, Any]:
    """Validate agent-authored insights, record them in agentic_insights.json and rebuild inventory.json.

    ``action`` is ``"apply"`` (the default) or ``"prepare"``. ``prepare`` hands the agent what it
    authors against -- ``metadata/inventory.json`` and, when discover wrote it, the activity details
    in ``metadata/source_graphs.json`` -- because a hosted agent cannot read the server's
    ``output_dir``. It reuses :func:`_bundle_output`, so the files come back inline under ``bundle``
    (size-bounded), or are uploaded to ``output_volume_path`` / ``output_workspace_path`` like a
    packaged bundle. When a file does not fit inline, ``ok`` is false and the error names it.

    ``apply`` accepts the insights either inline as ``insights`` (a JSON object) or via
    ``insights_path`` (a file the server can read); exactly one is required. Inline insights are
    staged to a temp file so the same ``enrich`` CLI contract runs on both paths. The returned
    ``ok`` reflects *validation* success -- ``result.violations`` lists every problem when it is
    False, and the inventory is left untouched on any failure.
    """
    output_dir = p.get("output_dir", "./flowx_output")
    action = p.get("action", "apply")
    if action not in {"prepare", "apply"}:
        return {"ok": False, "error": "enrich action must be prepare or apply."}
    insights = p.get("insights")
    insights_path = p.get("insights_path")
    if action == "prepare":
        if insights is not None or insights_path is not None:
            return {"ok": False, "error": "enrich prepare takes no insights; send them with action apply."}
        metadata_dir = Path(output_dir) / "metadata"
        inventory_path = metadata_dir / "inventory.json"
        if not inventory_path.is_file():
            return {"ok": False, "error": f"No inventory.json under {metadata_dir}; run discover first."}
        authoring_files = [metadata_dir / name for name in _ENRICH_AUTHORING_FILES]
        with tempfile.TemporaryDirectory(prefix="flowx-inventory-") as temporary:
            copied_sizes = {
                path.name: Path(shutil.copy(path, temporary)).stat().st_size
                for path in authoring_files
                if path.is_file()
            }
            delivered = _bundle_output(p, Path(temporary))
        left_out = [name for name in copied_sizes if "bundle" in delivered and name not in delivered["bundle"]["files"]]
        if left_out:
            sizes = " and ".join(f"{name} ({copied_sizes[name]} bytes)" for name in left_out)
            verb = "is" if len(left_out) == 1 else "are"
            return {
                "ok": False,
                "error": (
                    f"{sizes} {verb} too large to return inline, where the files share one "
                    f"{runner.INLINE_TREE_BYTES}-byte limit in total; "
                    "pass output_volume_path or output_workspace_path to have them uploaded there instead."
                ),
            }
        return {"ok": True, "output_dir": str(output_dir), **delivered}
    if (insights is None) == (insights_path is None):
        return {"ok": False, "error": "provide exactly one of 'insights' (inline object) or 'insights_path'."}

    def _run(path: str) -> dict[str, Any]:
        result = runner.run_adapter(["enrich", "--output-dir", output_dir, "--insights-path", path])
        payload = runner.parse_stdout_json(result)
        ok = bool(isinstance(payload, dict) and payload.get("ok"))
        return {"ok": ok, "result": payload, "process": result.as_dict()}

    if insights_path is not None:
        return _run(str(insights_path))
    # Some MCP clients send an object argument as its JSON text; read it as the object it spells.
    if isinstance(insights, str):
        try:
            insights = json.loads(insights)
        except ValueError as error:
            violation = f"insights is a string that is not valid JSON ({error}); send the insights as a JSON object"
            return {"ok": False, "result": {"ok": False, "violations": [violation]}, "process": None}
    with tempfile.TemporaryDirectory(prefix="flowx-insights-") as temporary:
        inline_path = Path(temporary) / "insights.json"
        inline_path.write_text(json.dumps(insights, indent=2), encoding="utf-8")
        return _run(str(inline_path))


_VALIDATE_PREPARE_FLAGS = {
    "pipeline": "--pipeline",
    "threshold": "--threshold",
    "max_iterations": "--max-iterations",
    "profile": "--profile",
    "report_path": "--report",
}
_VALIDATE_SWITCHES = {
    "dry_run": "--dry-run",
    "require_approval": "--require-approval",
    "reset": "--reset",
    "approve": "--approve",
}


def _cmd_validate(p: dict[str, Any]) -> dict[str, Any]:
    """Run one validate step; inline ``reviews`` / ``edits`` are staged to a temp file for the CLI."""
    action = p.get("action", "prepare")
    if action not in {"prepare", "record", "apply", "publish"}:
        return {"ok": False, "error": "validate action must be prepare, record, apply, or publish."}
    args: list[Any] = ["validate", action, "--output-dir", p.get("output_dir", "./flowx_output")]
    args += [item for key, flag in _VALIDATE_PREPARE_FLAGS.items() if p.get(key) is not None for item in (flag, p[key])]
    args += [flag for key, flag in _VALIDATE_SWITCHES.items() if p.get(key)]
    if p.get("bundle_validate") is False:
        args += ["--no-bundle-validate"]
    if p.get("results_table"):
        args += ["--results-table", p["results_table"]]
    if p.get("warehouse_id"):
        args += ["--warehouse-id", p["warehouse_id"]]
    inline_key, flag = {"record": ("reviews", "--reviews-path"), "apply": ("edits", "--edits-path")}.get(
        action, ("", "")
    )
    with tempfile.TemporaryDirectory(prefix="flowx-validate-") as temporary:
        if inline_key:
            payload = p.get(inline_key)
            if payload is None:
                return {"ok": False, "error": f"validate {action} requires {inline_key!r}."}
            inline_path = Path(temporary) / f"{inline_key}.json"
            inline_path.write_text(payload if isinstance(payload, str) else json.dumps(payload), encoding="utf-8")
            args += [flag, inline_path]
        result = runner.run_adapter(args)
    payload = runner.parse_stdout_json(result)
    ok = bool(isinstance(payload, dict) and payload.get("ok"))
    return {"ok": ok, "result": payload, "process": result.as_dict()}


def _cmd_inspect(p: dict[str, Any]) -> dict[str, Any]:
    args: list[Any] = ["inspect", p["report_path"]]
    for answer in p.get("answers") or []:
        args += ["--answer", answer]
    result = runner.run_adapter(args)
    return {"ok": result.ok, "questions": runner.parse_stdout_json(result), "process": result.as_dict()}


def _cmd_apply_answers(p: dict[str, Any]) -> dict[str, Any]:
    args: list[Any] = ["modify", p["report_path"]]
    for answer in p["answers"]:
        args += ["--answer", answer]
    if p.get("output_dir"):
        args += ["--output-dir", p["output_dir"]]
    if p.get("lookup_csv"):
        args += ["--lookup-csv", p["lookup_csv"]]
    result = runner.run_adapter(args)
    return {"ok": result.ok, "process": result.as_dict()}


def _cmd_materialize_lookup(p: dict[str, Any]) -> dict[str, Any]:
    result = runner.run_adapter(["materialize-lookup", p["source"], "--out", p["out"]])
    return {"ok": result.ok, "out": p["out"], "process": result.as_dict()}


def _cmd_workspace_paths(p: dict[str, Any]) -> dict[str, Any]:
    args: list[Any] = ["workspace-paths", p["report_path"], "--source", _source_name(p)]
    source, cleanup = _resolve_source(p, path_key="source_dir")
    try:
        if source:
            args += ["--source-dir", source]
        result = runner.run_adapter(args)
        return {"ok": result.ok, "result": runner.parse_stdout_json(result), "process": result.as_dict()}
    finally:
        cleanup()


# The review counts a package result carries up to migrate.
_REVIEW_COUNT_KEYS = ("accepted_count", "reviewed_count", "unreviewed_count", "unreviewable_count")


def _review_counts_path(out: Path) -> Path:
    return out / "metadata" / "agentic" / REVIEW_COUNTS_FILE


def _read_review_counts(out: Path) -> dict[str, int]:
    """Returns the Airflow gap review counts package wrote for the report it packaged, or none."""
    counts = runner.read_json(_review_counts_path(out))
    if not isinstance(counts, dict):
        return {}
    return {key: value for key, value in counts.items() if isinstance(key, str) and isinstance(value, int)}


def _without_pipelines(report: Any, names: list[str]) -> Any:
    """Returns a parsed report without the named pipelines, such as the DAGs package leaves out."""
    if not names or not isinstance(report, dict) or not isinstance(report.get("pipelines"), list):
        return report
    return {
        **report,
        "pipelines": [
            entry for entry in report["pipelines"] if not (isinstance(entry, dict) and entry.get("name") in names)
        ],
    }


def _package_status(
    result: runner.AdapterResult,
    report: Any,
    counts: dict[str, int],
    *,
    reviewed: bool,
    left_out_dags: list[str] | None = None,
) -> str:
    """Returns what a package run produced, from the gaps left in *report* and its review *counts*.

    ``completed`` has no gap left. ``completed_with_reviewed_gaps`` is a reviewed report whose every reviewable
    gap was accepted or declined, with placeholders left. ``packaged_with_unresolved_gaps`` kept unreviewed gaps
    with ``allow_unresolved_gaps``. ``packaged_without_failed_dags`` has no gap left but leaves out
    *left_out_dags*, the DAGs that failed reconciliation; their own gaps do not count, since they are not in the
    bundle, but a task that triggers one is an unreviewed gap.
    """
    if not result.ok:
        return "failed"
    left_out_dags = left_out_dags or []
    unreviewed = counts.get("unreviewed_count")
    if not airflow_gap_findings(_without_pipelines(report, left_out_dags)) and not unreviewed:
        return "packaged_without_failed_dags" if left_out_dags else "completed"
    if reviewed and not unreviewed:
        return "completed_with_reviewed_gaps"
    return "packaged_with_unresolved_gaps"


def _with_left_out_dags(package: dict[str, Any], left_out_dags: list[str]) -> dict[str, Any]:
    """Returns a package result that also names the failed DAGs migrate excluded before converting."""
    if not package["ok"] or not left_out_dags:
        return package
    status = "packaged_without_failed_dags" if package["status"] == "completed" else package["status"]
    return {**package, "left_out_dags": left_out_dags, "status": status}


def _cmd_package(p: dict[str, Any]) -> dict[str, Any]:
    output_dir = p.get("output_dir", "./flowx_output")
    args: list[Any] = [
        "package",
        "--output-dir",
        output_dir,
        "--catalog",
        p.get("catalog", "main"),
        "--schema",
        p.get("schema", "default"),
    ]
    if p.get("report_path"):
        args += ["--report", p["report_path"]]
    if p.get("bundle_name"):
        args += ["--bundle-name", p["bundle_name"]]
    if p.get("profile"):
        args += ["--profile", p["profile"]]
    if p.get("download_workspace_files") is False:
        args += ["--no-download-workspace-files"]
    if p.get("keep_intermediates"):
        args += ["--keep-intermediates"]
    if p.get("allow_unresolved_gaps"):
        args += ["--allow-unresolved-gaps"]
    if p.get("skip_failed_dags"):
        args += ["--skip-failed-dags"]
    out = Path(output_dir)
    default_report = out / ".work" / "translation_report.stamped.json"
    if not default_report.exists():
        default_report = out / ".work" / "translation_report.json"
    report_path = Path(p["report_path"]) if p.get("report_path") else default_report
    report = runner.read_json(report_path)
    _review_counts_path(out).unlink(missing_ok=True)
    left_out_dags = failed_airflow_pipelines(report) if p.get("skip_failed_dags") else []
    result = runner.run_adapter(args)
    counts = _read_review_counts(out)
    status = _package_status(
        result,
        report,
        counts,
        reviewed=report_path.name == "translation_report.agentic.json",
        left_out_dags=left_out_dags,
    )
    setup_md = runner.read_text(out / "SETUP.md") or runner.read_text(out / "setup" / "SETUP.md")
    extra = _bundle_output(p, out) if result.ok else {}
    return _phase_result(
        result,
        out,
        status=status,
        left_out_dags=left_out_dags if result.ok and left_out_dags else None,
        bundle_files=runner.list_tree(out),
        setup_md=setup_md,
        **counts,
        **extra,
    )


def _cmd_migrate(p: dict[str, Any]) -> dict[str, Any]:
    """Run discover→convert→package with configuration and Airflow agentic review gates.

    Because an MCP call can't prompt mid-flight, ``migrate`` is interactive by *handing the questions
    back to the agent*: after ``convert`` it returns the **full option schema** once
    (``status="needs_input"`` with ``pending_options`` -- every option annotated with a ``show_when``
    condition). The agent drives the whole chain locally (asking only the options whose ``show_when``
    is satisfied, performing any data lookups), then re-calls ``migrate`` a single time with the
    complete ``answers`` (``["option_id=value", ...]``), which applies them and packages
    (``status="completed"``). No per-follow-up round trip. Pass ``interactive=False`` to skip the
    configuration prompt and package with defaults.

    Airflow reports with reconciled gaps pause independently with
    ``status="needs_agentic_resolution"``. The result separates leaf envelopes supported by the v1
    contract from graph-structural and source-semantic gaps. After a reviewed ``resolve_agentic``
    apply, resupply the same hosted source input used for prepare, then call migrate with
    ``resume_agentic=True`` to package the validated agentic report.
    """
    output_dir = p.get("output_dir", "./flowx_output")
    source_name = _source_name(p)
    catalog = p.get("catalog", "main")
    schema = p.get("schema", "default")
    pipeline = p.get("pipeline")
    excluded_dags = _excluded_dags(p)
    skip_failed_dags = source_name == "airflow" and bool(p.get("skip_failed_dags"))
    left_out_dags: list[str] = []
    answers = p.get("answers") or []
    interactive = p.get("interactive", True)
    out = Path(output_dir)
    report_path = str(out / ".work" / "translation_report.json")
    steps: dict[str, Any] = {}

    if source_name == "airflow" and answers:
        return {
            "ok": False,
            "status": "failed",
            "error": "migrate answers are ADF configuration inputs; Airflow uses resolve_agentic review decisions.",
        }

    if p.get("resume_agentic"):
        if source_name != "airflow":
            return {
                "ok": False,
                "status": "failed",
                "error": "resume_agentic is only available for Airflow migrations.",
            }
        if "agentic_report_path" in p:
            return {
                "ok": False,
                "status": "failed",
                "error": (
                    "agentic_report_path is not accepted. Airflow resume always uses the fingerprint-bound "
                    "report at <output_dir>/.work/translation_report.agentic.json."
                ),
            }
        reviewed_report = out / ".work" / "translation_report.agentic.json"
        if not reviewed_report.is_file():
            return {
                "ok": False,
                "status": "failed",
                "error": f"Reviewed Airflow report not found: {reviewed_report}",
            }
        left_out_dags = excluded_failed_pipelines(runner.read_json(reviewed_report)) if skip_failed_dags else []
        package = _with_left_out_dags(_cmd_package({**p, "report_path": str(reviewed_report)}), left_out_dags)
        steps["package"] = package
        return {
            "ok": package["ok"],
            "status": package["status"],
            **{key: package[key] for key in (*_REVIEW_COUNT_KEYS, "left_out_dags") if key in package},
            "failed_phase": None if package["ok"] else "package",
            "report_path": str(reviewed_report),
            "steps": steps,
        }

    # Resume: with answers in hand and a prior report present, skip re-running discover/convert.
    resume = bool(answers) and (out / ".work" / "translation_report.json").is_file()

    source: str | None = None
    cleanup = _noop
    try:
        if not resume:
            source, cleanup = _resolve_source(p)
            if not source:
                return {
                    "ok": False,
                    "error": (
                        f"Provide a source for '{source_name}' using one of: {_source_parameter_names(source_name)}."
                    ),
                }
            run_excluded = list(excluded_dags)
            while True:
                discover_args = [
                    "discover",
                    "--source",
                    source_name,
                    "--source-path",
                    source,
                    "--output-dir",
                    output_dir,
                ]
                if pipeline:
                    discover_args += ["--pipeline", pipeline]
                for dag_id in run_excluded:
                    discover_args += ["--exclude-dag", dag_id]
                discover_res = runner.run_adapter(discover_args)
                steps["discover"] = _phase_result(discover_res, out, inventory=runner.summarize_inventory(out))
                if not discover_res.ok and not skip_failed_dags:
                    return {"ok": False, "status": "failed", "failed_phase": "discover", "steps": steps}

                convert_args = ["convert", "--source", source_name, "--output-dir", output_dir, "--source-path", source]
                if pipeline:
                    convert_args += ["--pipeline", pipeline]
                for dag_id in run_excluded:
                    convert_args += ["--exclude-dag", dag_id]
                Path(report_path).unlink(missing_ok=True)
                convert_res = runner.run_adapter(convert_args)
                steps["convert"] = _phase_result(convert_res, out, translation=runner.summarize_translation(out))
                if convert_res.ok and discover_res.ok:
                    break
                # Discover and convert exit 1 when a DAG failed reconciliation, even an excluded one. With
                # skip_failed_dags, the failed DAGs are excluded and the phases re-run once; the run then goes on
                # when the report just written has no included DAG that failed.
                converted = runner.read_json(Path(report_path)) if skip_failed_dags else None
                failed = failed_airflow_pipelines(converted)
                if converted is not None and failed and not left_out_dags:
                    left_out_dags = failed
                    run_excluded += failed
                    continue
                if converted is not None and not failed:
                    break
                failed_phase = "discover" if not discover_res.ok and convert_res.ok else "convert"
                return {"ok": False, "status": "failed", "failed_phase": failed_phase, "steps": steps}

        # Interactive gate: on the first (answerless) call, hand the full option schema to the agent.
        if source_name == "adf" and interactive and not answers:
            inspect_res = _cmd_inspect({"report_path": report_path})
            if not inspect_res["ok"]:
                steps["inspect"] = inspect_res
                return {"ok": False, "status": "failed", "failed_phase": "inspect", "steps": steps}
            options_schema = _pending_options(inspect_res)
            if options_schema:
                return {
                    "ok": True,
                    "status": "needs_input",
                    "pending_options": options_schema,
                    "report_path": report_path,
                    "output_dir": output_dir,
                    "steps": steps,
                    "message": (
                        "Configuration options are available. Each option carries a `show_when` "
                        "condition (a list of {option_id, in:[values]} clauses; empty = always). Ask "
                        "only the options whose `show_when` clauses are all satisfied by the answers "
                        "collected so far, validating each answer against its `choices`. When the user "
                        "has answered every applicable option, call migrate again with the full "
                        "`answers` list (['option_id=value', ...]) to apply and package in one shot. To "
                        "accept defaults and skip prompting, call migrate with interactive=false."
                    ),
                }

        # No (more) pending options: stamp the collected answers (if any) then package.
        if answers:
            apply_res = _cmd_apply_answers(
                {
                    "report_path": report_path,
                    "answers": answers,
                    "output_dir": output_dir,
                    "lookup_csv": p.get("lookup_csv"),
                }
            )
            steps["apply_answers"] = apply_res
            if not apply_res.get("ok"):
                return {"ok": False, "status": "failed", "failed_phase": "apply_answers", "steps": steps}

        if source_name == "airflow":
            report = _without_pipelines(runner.read_json(Path(report_path)), left_out_dags)
            gap_findings = airflow_gap_findings(report)
            if gap_findings:
                operator_gaps = [finding for finding in gap_findings if finding.get("code") == "operator_placeholder"]
                prepared_gaps: list[dict[str, Any]] = []
                prepare_unavailable: str | None = None
                if operator_gaps:
                    prepare_args: list[Any] = [
                        "resolve-agentic",
                        "prepare",
                        "--source",
                        "airflow",
                        "--output-dir",
                        output_dir,
                        "--source-path",
                        source,
                        "--report",
                        report_path,
                    ]
                    if p.get("dbt_mode"):
                        prepare_args += ["--dbt-mode", p["dbt_mode"]]
                    prepare_res = runner.run_adapter(prepare_args)
                    steps["prepare_agentic"] = {
                        "ok": prepare_res.ok,
                        "process": prepare_res.as_dict(),
                    }
                    if not prepare_res.ok:
                        if prepare_res.returncode != AGENTIC_SOURCE_REPRODUCIBILITY_EXIT_CODE:
                            return {
                                "ok": False,
                                "status": "failed",
                                "failed_phase": "prepare_agentic",
                                "steps": steps,
                            }
                        prepare_unavailable = prepare_res.stderr
                    else:
                        payload = runner.read_json(out / ".work" / "agentic" / "gaps.json")
                        if isinstance(payload, list):
                            prepared_gaps = [gap for gap in payload if isinstance(gap, dict)]
                state = classify_airflow_gaps(report, prepared_gaps, prepare_unavailable=prepare_unavailable)
                if prepare_unavailable:
                    unavailable_reason = prepare_unavailable.strip()
                    next_action = (
                        f"Automatic leaf-gap preparation is unavailable: {unavailable_reason} Rerun prepare after "
                        "correcting the reported source snapshot problem. The gaps remain linked failing "
                        "placeholders; to retain them intentionally, package the deterministic report separately with "
                        "allow_unresolved_gaps=true."
                    )
                elif state["eligible_gaps"]:
                    next_action = (
                        "Stage and review eligible leaf candidates with resolve_agentic, then apply them while "
                        "resupplying the same airflow_volume_path, airflow_workspace_path, airflow_definitions, or "
                        "airflow_source_path used for prepare. Call migrate again with resume_agentic=true. Structural "
                        "and source-semantic gaps remain linked failing placeholders unless they are migrated manually "
                        "or gain deterministic or GraphPatch support."
                    )
                elif prepared_gaps:
                    next_action = (
                        "No gap is eligible for leaf replacement. The structural gaps prepare listed can still be "
                        "reviewed: stage a deferred candidate for each with resolve_agentic and apply it, accepted or "
                        "declined, while resupplying the same airflow_volume_path, airflow_workspace_path, "
                        "airflow_definitions, or airflow_source_path used for prepare. Then call migrate again with "
                        "resume_agentic=true; the gaps stay linked failing placeholders until they are migrated "
                        "manually or gain deterministic or GraphPatch support. To package without review instead, "
                        f"call package separately with report_path={report_path!r} and output_dir={output_dir!r}, "
                        "allow_unresolved_gaps=true."
                    )
                else:
                    next_action = (
                        "No gap is eligible for the v1 leaf-resolution contract, so migrate cannot create a reviewed "
                        "agentic report to resume. To intentionally retain the linked failing placeholders, call "
                        f"package separately with report_path={report_path!r} and "
                        f"output_dir={output_dir!r}, allow_unresolved_gaps=true. Otherwise, "
                        "migrate the unsupported semantics manually or add deterministic or GraphPatch support."
                    )
                return {
                    "ok": True,
                    "status": "needs_agentic_resolution",
                    "report_path": report_path,
                    "output_dir": output_dir,
                    **state,
                    "steps": steps,
                    "next_action": next_action,
                    **({"left_out_dags": left_out_dags} if left_out_dags else {}),
                    **({"prepare_unavailable": prepare_unavailable} if prepare_unavailable else {}),
                }

        package_parameters = {key: value for key, value in p.items() if key != "report_path"}
        package = _with_left_out_dags(
            _cmd_package({**package_parameters, "output_dir": output_dir, "catalog": catalog, "schema": schema}),
            left_out_dags,
        )
        steps["package"] = package
        return {
            "ok": package["ok"],
            "status": package["status"],
            **{key: package[key] for key in (*_REVIEW_COUNT_KEYS, "left_out_dags") if key in package},
            "failed_phase": None if package["ok"] else "package",
            "steps": steps,
        }
    finally:
        cleanup()


_PROFILE_TIMEOUT_HINT = (
    "Narrow the scan with resource_group and/or factory_name or fewer days, "
    "or run it from a notebook with `python -m flowx.adapter profile ...`."
)


def _cmd_profile(p: dict[str, Any]) -> dict[str, Any]:
    output_dir = p.get("output_dir", "./flowx_output")
    args: list[Any] = ["profile", "--source", _source_name(p), "--output-dir", output_dir]
    for key in ("days", "subscription_id", "resource_group", "factory_name"):
        if p.get(key):
            args += [f"--{key.replace('_', '-')}", p[key]]
    result = runner.run_adapter(args)
    if result.returncode is None:
        result = dataclasses.replace(result, stderr=f"{result.stderr}\n{_PROFILE_TIMEOUT_HINT}")
    out = Path(output_dir)
    if not result.ok:
        return _phase_result(result, out)
    report_paths = [out / "metadata" / "tco" / name for name in ("cost_comparison.md", "cost_comparison.csv")]
    report_md, report_csv = [runner.read_text(path) for path in report_paths]
    missing = [str(path) for path, text in zip(report_paths, (report_md, report_csv)) if text is None]
    if missing:
        return {
            **_phase_result(result, out),
            "ok": False,
            "error": f"Profile exited 0 but did not write: {', '.join(missing)}",
        }
    return _phase_result(result, out, report_md=report_md, report_csv=report_csv)


def _cmd_record_results(p: dict[str, Any]) -> dict[str, Any]:
    args: list[Any] = ["record-results", "--output-dir", p["output_dir"], "--results-table", p["results_table"]]
    if p.get("warehouse_id"):
        args += ["--warehouse-id", p["warehouse_id"]]
    result = runner.run_adapter(args)
    return {"ok": result.ok, "process": result.as_dict()}


def _cmd_install_dashboard(p: dict[str, Any]) -> dict[str, Any]:
    args: list[Any] = ["install-dashboard", "--results-table", p["results_table"]]
    if p.get("warehouse_id"):
        args += ["--warehouse-id", p["warehouse_id"]]
    if p.get("dashboard_name"):
        args += ["--dashboard-name", p["dashboard_name"]]
    if p.get("parent_path"):
        args += ["--parent-path", p["parent_path"]]
    result = runner.run_adapter(args)
    return {"ok": result.ok, "result": runner.parse_stdout_json(result), "process": result.as_dict()}


_COMMANDS: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {
    "inputs": _cmd_inputs,
    "discover": _cmd_discover,
    "convert": _cmd_convert,
    "merge_agentic": _cmd_merge_agentic,
    "resolve_agentic": _cmd_resolve_agentic,
    "enrich": _cmd_enrich,
    "validate": _cmd_validate,
    "inspect": _cmd_inspect,
    "apply_answers": _cmd_apply_answers,
    "materialize_lookup": _cmd_materialize_lookup,
    "workspace_paths": _cmd_workspace_paths,
    "package": _cmd_package,
    "migrate": _cmd_migrate,
    "profile": _cmd_profile,
    "record_results": _cmd_record_results,
    "install_dashboard": _cmd_install_dashboard,
}


def build_server() -> FastMCP:
    """Construct and return the flowx :class:`FastMCP` server with the single dispatcher tool.

    ``stateless_http=True`` is required by Databricks Genie Code (no persistent ``Mcp-Session-Id``
    round-trip). ``streamable_http_path="/mcp"`` pins the transport to ``/mcp`` (Genie expects the
    server at ``<app-url>/mcp``). ``transport_security`` disables the SDK's DNS-rebinding Origin/Host
    check (see :func:`_transport_security`).
    """
    mcp = FastMCP(
        "flowx",
        instructions=_INSTRUCTIONS,
        stateless_http=True,
        streamable_http_path="/mcp",
        transport_security=_transport_security(),
    )

    # structured_output=False: suppress the auto-derived outputSchema (Genie Code rejects tools that
    # declare one); the dict is still returned as JSON text. See "MCP server design notes" in AGENTS.md.
    @mcp.tool(structured_output=False)
    def flowx(command: str, parameters: dict[str, Any] | None = None) -> dict[str, Any]:
        """Run an flowx source→Databricks migration command (source: Azure Data Factory or Apache Airflow).

        Call as ``flowx(command="<command>", parameters={...})``. Commands and their
        ``parameters`` keys (req = required; phases share ``output_dir``, default "./flowx_output").
        ``source`` ("adf" | "airflow") is **required** for discover/convert/migrate/inputs (and
        workspace_paths, profile); there is no default. It selects both the parser and which
        source-path key applies: ADF reads adf_volume_path | adf_workspace_path | adf_definitions |
        adf_source_path; Airflow reads airflow_volume_path | airflow_workspace_path | airflow_definitions |
        airflow_source_path. ``package`` is source-independent (it consumes the translation report).

        - "inputs": phase(req: "discover"|"convert"|"package"), source(req for discover/convert) —
          list a phase's input prompts.
        - "discover": source(req), one source-specific input key (req), output_dir,
          pipeline, exclude_dag | exclude_dags (Airflow, repeatable list) — parse and audit definitions.
        - "convert": source(req), one source-specific input key, output_dir, pipeline,
          exclude_dag | exclude_dags (Airflow, repeatable list).
        - "merge_agentic": source(req: "adf"), report_path(req), agentic_results_dir(req), output_path —
          merge ADF agent results. Airflow's legacy name-based merge is disabled; use resolve_agentic.
        - "resolve_agentic": source(req: "airflow"), action(req: prepare | stage | apply), output_dir,
          one Airflow source key (required for prepare and hosted apply), report_path, gap_id,
          candidates, replace, accept_gap | accept_gaps, accept_all, review_complete, review_manifest, reset —
          prepare, stage, and explicitly apply fingerprint-bound Airflow leaf-gap resolutions.
        - "enrich": action(prepare | apply, default apply). prepare: output_dir, output_volume_path,
          output_workspace_path — return metadata/inventory.json and, when present, metadata/source_graphs.json
          (the activity details) to author insights against; when one is too large to return inline, ok is
          false and you pass one of the upload paths. apply: output_dir(req), one of insights(inline object,
          or its JSON text) | insights_path(req) — validate the insights against inventory.json and record
          them; `ok` reflects validation and `result.violations` lists every problem. Set `authored_against`
          to the inventory's source_graphs_sha256 when it records one. The flowx-enrich skill covers the
          insights shape and what to do when enrich reports a leftover lock.
        - "validate": action(prepare | record | apply | publish, default prepare), output_dir. prepare:
          pipeline, threshold, max_iterations, dry_run, require_approval, reset, report_path,
          bundle_validate(bool, default true) — run static checks and return the objects to review with
          their source pipelines; `databricks bundle validate` is recorded as skipped when the server has
          no CLI. record: reviews(req, inline object or its JSON text) — stamp and score the reviews;
          `result.violations` lists problems. apply: edits(req, list of {path, content}), approve — fix
          bundle YAML in place. publish: results_table(req), warehouse_id. The flowx-validate skill covers
          the loop, the review shape, and the scoring.
        - "inspect": report_path(req) — return the full translation-option schema (every option with
          a `show_when` condition) for the agent to walk locally. See "Collecting options" below.
        - "apply_answers": report_path(req), answers(req, list of "ID=VALUE"), output_dir, lookup_csv.
        - "materialize_lookup": source(req: CSV path or literal CSV), out(req: destination JSON path).
        - "workspace_paths": source(req), report_path(req), one source-specific input key | source_dir.
        - "package": output_dir, output_volume_path, output_workspace_path, report_path,
          catalog(default "main"), schema(default "default"), bundle_name, profile,
          download_workspace_files(bool), keep_intermediates(bool), allow_unresolved_gaps(bool),
          skip_failed_dags(bool, Airflow). With skip_failed_dags, the bundle leaves out the DAGs that failed
          reconciliation, which the result lists in ``left_out_dags``; when that is all it leaves out, status is
          "packaged_without_failed_dags".
        - "migrate": source(req), one source-specific input key (req unless resuming), output_dir,
          output_volume_path, output_workspace_path, catalog, schema, pipeline,
          exclude_dag | exclude_dags (Airflow, repeatable list), skip_failed_dags(bool, Airflow, as for package),
          answers(ADF only, list of "ID=VALUE"), interactive(ADF only, bool, default true), lookup_csv,
          resume_agentic(bool) — runs discover→convert→package, returning the full
          option schema once (status "needs_input") when configuration is available. Airflow gaps pause
          with status "needs_agentic_resolution" before package; after reviewed apply, resume_agentic
          packages ``translation_report.agentic.json`` through the existing validation gate.
        - "profile": source(req: "adf"), output_dir, days(default 30), subscription_id, resource_group,
          factory_name (only with resource_group) — live Azure scan estimating current ADF spend; returns
          ``report_md`` and ``report_csv`` (metadata/tco/cost_comparison.md / .csv). Needs the server's
          ``azure`` extra (else exit 2 with an install hint in ``process.stderr``) and Azure credentials
          in its environment (AZURE_CLIENT_ID / AZURE_CLIENT_SECRET / AZURE_TENANT_ID). Use it for
          scoped scans (set resource_group and/or factory_name, keep days small); run
          subscription-wide scans from a notebook, since they can outlast an MCP call. On timeout it
          returns ok false, ``process.returncode`` null, no report, and a message in ``process.stderr``
          saying how to narrow the scan.
        - "record_results": output_dir(req), results_table(req: catalog.schema.table), warehouse_id.
        - "install_dashboard": results_table(req), warehouse_id, dashboard_name, parent_path.

        Providing the source (a hosted app can't read the user's workspace/volume files directly). Both
        sources support the same ordered modes:
        - ``<source>_volume_path``: a UC Volume directory read via the SDK Files API. **Preferred for
          large migrations** — the bytes never pass through the agent. The app service principal needs
          read access on the volume.
        - ``<source>_workspace_path``: a ``/Workspace`` directory read via the SDK Workspace API. The
          bytes also bypass the agent; the app service principal needs read access on the path.
        - ``<source>_definitions``: a small inline mapping. ADF accepts relative export paths → JSON;
          Airflow accepts relative ``.py`` paths → Python source. Inline payloads are capped (~5 MB);
          Airflow also limits file count and UTF-8 path length.
        - ``<source>_source_path`` / ``source_dir``: a path the server itself can read (local hosting or
          a mounted volume).

        Delivering the generated DAB (the server's output_dir is local/ephemeral, so "package"/"migrate"
        write it to the target via the SDK — the contents bypass the agent):
        - Set ``output_volume_path`` to upload the bundle to a UC Volume (SDK Files API), or
          ``output_workspace_path`` to upload it to a ``/Workspace`` directory (SDK Workspace API, files
          written verbatim). Either returns ``bundle_uploaded`` = {"output_volume_path" or
          "output_workspace_path", "files":[...], "count"}. **Preferred** — required for large bundles.
        - With neither set, they return ``bundle`` = {"files": {relpath: text, ...}, "truncated": [...]}
          inline for the agent to persist (small bundles only; capped).

        Collecting options (agent-driven chain):
        - The server returns the **full option schema** in one shot — it never runs a multi-step
          prompt loop itself. "inspect" (and "migrate" on its first, answerless call via
          ``status="needs_input"``) returns ``pending_options`` =
          ``[{"pipeline_name", "options":[{option_id, prompt, rationale, choices, free_text, default,
          show_when}, ...]}, ...]``, where ``show_when`` is a list of ``{option_id, in:[values]}``
          clauses (empty = always shown).
        - The **agent** drives the conversation locally: ask an option only when every ``show_when``
          clause is satisfied by the answers gathered so far (e.g. ``notify_slack_url`` shows once
          ``notify_destination=slack``); validate each answer against ``choices`` (``free_text`` options
          accept any value); perform any data action (e.g. run the lookup query when
          ``metadata_driven_lookup_tool=have``). No round trip per follow-up.
        - When every applicable option is answered, submit **once**: "migrate" re-called with the full
          ``answers`` (applies + packages), or standalone "apply_answers" → "package". The server still
          validates every answer at apply time. ``interactive=false`` on "migrate" skips prompting.

        Airflow gap review:
        - ``migrate`` never treats a reconciled Airflow report with gaps as complete. It returns
          ``status="needs_agentic_resolution"`` with ``eligible_gaps`` (v1 leaf envelopes),
          ``structural_gaps`` (future GraphPatch or task-policy work), and ``unsupported_gaps``
          (source-level semantics outside leaf replacement).
          If prepare is unavailable, gaps that look leaf-resolvable are returned as ``potential_leaf_gaps``
          rather than ``eligible_gaps``; nothing can be staged against them until prepare runs.
        - Run ``resolve_agentic`` stage/apply with reviewed candidates. A hosted apply must resupply
          the same Airflow source input used for prepare. Then call ``migrate`` with ``source="airflow"``,
          the same ``output_dir``, and ``resume_agentic=true``. The reviewed report is passed explicitly
          to package, where persisted evidence and reconciliation are validated before bundle files are
          written. A successful package that retains reviewed placeholders returns
          ``status="completed_with_reviewed_gaps"`` rather than claiming the migration is semantically complete.
          Apply, resume and package report ``accepted_count``, ``reviewed_count``, ``unreviewed_count``
          (gaps prepare listed, structural ones included, not yet accepted or declined) and
          ``unreviewable_count`` (placeholders prepare listed no gap for, such as a DAG-level callback).
          Resume or package needs ``allow_unresolved_gaps=true`` while ``unreviewed_count`` is above zero,
          including after a reset.
        - When no gap is eligible for leaf resolution, structural gaps prepare listed can still be closed
          with a deferred candidate or a decline and resumed. When prepare listed no gap at all, no agentic
          report exists to resume. To retain linked failing placeholders without review, call ``package``
          separately with the deterministic ``report_path`` returned by ``migrate`` and
          ``allow_unresolved_gaps=true``.
          A successful acknowledged package returns ``status="packaged_with_unresolved_gaps"``;
          otherwise migrate the gaps manually or add deterministic or GraphPatch support.

        Returns a dict ``{"ok": bool, ...}`` with per-command summaries (inventory / translation /
        bundle_files / questions / result) and a "process" block (stdout/stderr/returncode). An unknown
        command, missing required parameter, or an oversized inline payload returns
        ``{"ok": false, "error": ...}``.

        Args:
            command: The operation to run (see the list above).
            parameters: Operation-specific keyword arguments.
        """
        handler = _COMMANDS.get(command)
        if handler is None:
            return {"ok": False, "error": f"Unknown command {command!r}. Valid commands: {', '.join(_COMMANDS)}."}
        try:
            return handler(parameters or {})
        except KeyError as missing:
            return {"ok": False, "error": f"Missing required parameter {missing} for command {command!r}."}
        except ValueError as error:
            return {"ok": False, "error": str(error)}

    return mcp


def build_http_app() -> Any:
    """Builds the streamable-HTTP ASGI app for hosting (Databricks Apps / Genie Code).

    Returns:
        FastMCP's own streamable-HTTP app, serving ``/mcp`` plus ``/`` and ``/health`` routes, with
        CORS attached (origins from ``FLOWX_ALLOWED_ORIGINS``, default ``*``).

    Notes:
        Returns FastMCP's *own* app rather than mounting it inside another Starlette app: mounting
        drops the sub-app's lifespan, leaving the StreamableHTTP session manager uninitialized so
        every ``/mcp`` request 500s. See the "MCP server design notes" in AGENTS.md.
    """
    from starlette.middleware.cors import CORSMiddleware
    from starlette.responses import JSONResponse

    mcp = build_server()

    @mcp.custom_route("/", methods=["GET"])
    async def health(_request: Any) -> JSONResponse:
        return JSONResponse({"status": "ok", "service": "mcp-flowx"})

    @mcp.custom_route("/health", methods=["GET"])
    async def health_alias(_request: Any) -> JSONResponse:
        return JSONResponse({"status": "ok", "service": "mcp-flowx"})

    # FastMCP's own app — its lifespan starts the StreamableHTTP session manager.
    app = mcp.streamable_http_app()

    allow_origins = _allowed_origins()
    # Credentialed requests cannot use the "*" wildcard per the CORS spec.
    allow_credentials = allow_origins != ["*"]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=allow_origins,
        allow_credentials=allow_credentials,
        allow_methods=["*"],
        allow_headers=["*"],
        expose_headers=["Mcp-Session-Id"],
    )
    return app


def serve() -> None:
    """Entry point used by ``python -m flowx.mcp``.

    Defaults to stdio (local agents). With ``--http`` (or FLOWX_MCP_HTTP=1) it serves
    the streamable-HTTP app via uvicorn on ``--port`` / ``$DATABRICKS_APP_PORT`` / 8000.
    """
    import argparse

    parser = argparse.ArgumentParser(prog="python -m flowx.mcp", description="Run the flowx MCP server.")
    parser.add_argument("--http", action="store_true", help="Serve over streamable HTTP instead of stdio.")
    parser.add_argument("--host", default="0.0.0.0", help="Bind host for --http mode.")
    parser.add_argument(
        "--port",
        type=int,
        default=int(os.environ.get("DATABRICKS_APP_PORT", "8000")),
        help="Bind port for --http mode (defaults to $DATABRICKS_APP_PORT or 8000).",
    )
    args = parser.parse_args()

    if args.http or os.environ.get("FLOWX_MCP_HTTP") == "1":
        import uvicorn

        uvicorn.run(build_http_app(), host=args.host, port=args.port)
    else:
        build_server().run(transport="stdio")
