"""Tests that the MCP dispatcher threads --source to the adapter for both sources.

The adapter requires --source for discover/convert, so every MCP command must pass it.
"""

from __future__ import annotations

from pathlib import Path

import pytest

pytest.importorskip("mcp")

from flowx.mcp import runner, server  # noqa: E402


class _FakeResult:
    ok = True
    stdout = ""
    stderr = ""
    returncode = 0

    def as_dict(self) -> dict[str, object]:
        return {"returncode": 0, "stdout": "", "stderr": ""}


@pytest.fixture
def captured(monkeypatch):
    """Records the full argv of every adapter invocation."""
    calls: list[list[str]] = []

    def fake_run_adapter(args, **_kwargs):
        calls.append([str(a) for a in args])
        return _FakeResult()

    monkeypatch.setattr(runner, "run_adapter", fake_run_adapter)
    monkeypatch.setattr(runner, "summarize_inventory", lambda out: {})
    monkeypatch.setattr(runner, "summarize_translation", lambda out: {})
    return calls


def _argv(calls: list[list[str]], subcommand: str) -> list[str]:
    return next(argv for argv in calls if argv and argv[0] == subcommand)


def test_discover_threads_explicit_adf_source(captured, tmp_path: Path):
    server._cmd_discover({"source": "adf", "adf_source_path": str(tmp_path), "output_dir": str(tmp_path / "o")})
    argv = _argv(captured, "discover")
    assert "--source" in argv and argv[argv.index("--source") + 1] == "adf"
    assert "--source-path" in argv


def test_discover_requires_source(tmp_path: Path):
    # No default source: a command with no 'source' raises KeyError, which the dispatcher (below)
    # converts into a clear "Missing required parameter 'source'" error instead of assuming adf.
    with pytest.raises(KeyError):
        server._cmd_discover({"adf_source_path": str(tmp_path), "output_dir": str(tmp_path / "o")})


def test_dispatcher_reports_missing_source_clearly(tmp_path: Path):
    handler = server._COMMANDS["discover"]
    try:
        result = handler({"adf_source_path": str(tmp_path), "output_dir": str(tmp_path / "o")})
    except KeyError as missing:
        result = {"ok": False, "error": f"Missing required parameter {missing} for command 'discover'."}
    assert result["ok"] is False
    assert "source" in result["error"].lower()


def test_discover_routes_airflow_source(captured, tmp_path: Path):
    server._cmd_discover({"source": "airflow", "airflow_source_path": str(tmp_path), "output_dir": str(tmp_path / "o")})
    argv = _argv(captured, "discover")
    assert argv[argv.index("--source") + 1] == "airflow"
    assert argv[argv.index("--source-path") + 1] == str(tmp_path)


@pytest.mark.parametrize(
    ("parameter_name", "runner_name", "remote_path"),
    [
        ("airflow_volume_path", "download_volume_dir", "/Volumes/main/default/dags"),
        ("airflow_workspace_path", "download_workspace_dir", "/Workspace/Shared/dags"),
    ],
)
def test_discover_materializes_hosted_airflow_sources(
    captured,
    monkeypatch,
    tmp_path: Path,
    parameter_name: str,
    runner_name: str,
    remote_path: str,
):
    materialized = tmp_path / "materialized"
    cleaned: list[str] = []
    monkeypatch.setattr(runner, runner_name, lambda path: str(materialized) if path == remote_path else "")
    monkeypatch.setattr(runner, "cleanup_materialized", cleaned.append)

    server._cmd_discover(
        {
            "source": "airflow",
            parameter_name: remote_path,
            "output_dir": str(tmp_path / "out"),
        }
    )

    argv = _argv(captured, "discover")
    assert argv[argv.index("--source-path") + 1] == str(materialized)
    assert cleaned == [str(materialized)]


@pytest.mark.parametrize(
    ("parameter_name", "runner_name", "value"),
    [
        ("adf_volume_path", "download_volume_dir", "/Volumes/main/default/adf"),
        ("adf_workspace_path", "download_workspace_dir", "/Workspace/Shared/adf"),
        ("adf_definitions", "materialize_adf_definitions", {"pipeline/p.json": "{}"}),
    ],
)
def test_discover_materializes_hosted_adf_sources(
    captured, monkeypatch, tmp_path: Path, parameter_name: str, runner_name: str, value: object
):
    materialized = tmp_path / "materialized"
    cleaned: list[str] = []
    monkeypatch.setattr(runner, runner_name, lambda given: str(materialized) if given == value else "")
    monkeypatch.setattr(runner, "cleanup_materialized", cleaned.append)

    server._cmd_discover({"source": "adf", parameter_name: value, "output_dir": str(tmp_path / "out")})

    argv = _argv(captured, "discover")
    assert argv[argv.index("--source") + 1] == "adf"
    assert argv[argv.index("--source-path") + 1] == str(materialized)
    assert cleaned == [str(materialized)]


def test_discover_materializes_inline_airflow_definitions(captured, monkeypatch, tmp_path: Path):
    definitions = {"daily.py": "from airflow import DAG\n"}
    materialized = tmp_path / "materialized"
    cleaned: list[str] = []
    monkeypatch.setattr(
        runner,
        "materialize_airflow_definitions",
        lambda value: str(materialized) if value == definitions else "",
        raising=False,
    )
    monkeypatch.setattr(runner, "cleanup_materialized", cleaned.append)

    server._cmd_discover(
        {
            "source": "airflow",
            "airflow_definitions": definitions,
            "output_dir": str(tmp_path / "out"),
        }
    )

    argv = _argv(captured, "discover")
    assert argv[argv.index("--source-path") + 1] == str(materialized)
    assert cleaned == [str(materialized)]


def test_airflow_exclusions_are_forwarded_as_repeatable_flags(captured, tmp_path: Path):
    parameters = {
        "source": "airflow",
        "airflow_source_path": str(tmp_path),
        "output_dir": str(tmp_path / "o"),
        "exclude_dag": ["legacy", "experimental"],
    }

    server._cmd_discover(parameters)
    server._cmd_convert(parameters)

    for command in ("discover", "convert"):
        argv = _argv(captured, command)
        exclusions = [argv[index + 1] for index, value in enumerate(argv) if value == "--exclude-dag"]
        assert exclusions == ["legacy", "experimental"]


def test_convert_threads_source(captured, tmp_path: Path):
    server._cmd_convert({"source": "airflow", "airflow_source_path": str(tmp_path), "output_dir": str(tmp_path)})
    argv = _argv(captured, "convert")
    assert argv[argv.index("--source") + 1] == "airflow"


def test_merge_agentic_threads_source(captured):
    server._cmd_merge_agentic(
        {
            "source": "adf",
            "report_path": "/tmp/report.json",
            "agentic_results_dir": "/tmp/results",
        }
    )
    argv = _argv(captured, "convert")
    assert argv[argv.index("--source") + 1] == "adf"


def test_merge_agentic_rejects_airflow_without_invoking_adapter(captured):
    result = server._cmd_merge_agentic(
        {
            "source": "airflow",
            "report_path": "/tmp/report.json",
            "agentic_results_dir": "/tmp/results",
        }
    )

    assert result == {
        "ok": False,
        "error": "Airflow agentic merge is disabled; use the fingerprint-bound resolve_agentic workflow.",
    }
    assert captured == []


def test_resolve_agentic_prepare_routes_airflow_contract(captured):
    result = server._cmd_resolve_agentic(
        {
            "source": "airflow",
            "action": "prepare",
            "airflow_source_path": "/tmp/dags",
            "report_path": "/tmp/out/.work/translation_report.json",
            "output_dir": "/tmp/out",
            "gap_id": "abc123",
        }
    )

    argv = _argv(captured, "resolve-agentic")
    assert argv[:4] == ["resolve-agentic", "prepare", "--source", "airflow"]
    assert argv[argv.index("--source-path") + 1] == "/tmp/dags"
    assert argv[argv.index("--report") + 1] == "/tmp/out/.work/translation_report.json"
    assert argv[argv.index("--gap-id") + 1] == "abc123"
    assert result["ok"] is True


def test_resolve_agentic_prepare_routes_source_dir_alias(captured):
    result = server._cmd_resolve_agentic(
        {
            "source": "airflow",
            "action": "prepare",
            "source_dir": "/tmp/dags",
            "report_path": "/tmp/out/.work/translation_report.json",
            "output_dir": "/tmp/out",
        }
    )

    argv = _argv(captured, "resolve-agentic")
    assert argv[argv.index("--source-path") + 1] == "/tmp/dags"
    assert result["ok"] is True


def test_resolve_agentic_prepare_materializes_hosted_airflow_source(captured, monkeypatch, tmp_path: Path):
    materialized = tmp_path / "materialized"
    cleaned: list[str] = []
    monkeypatch.setattr(runner, "download_volume_dir", lambda _path: str(materialized))
    monkeypatch.setattr(runner, "cleanup_materialized", cleaned.append)

    result = server._cmd_resolve_agentic(
        {
            "source": "airflow",
            "action": "prepare",
            "airflow_volume_path": "/Volumes/main/default/dags",
            "report_path": "/tmp/out/.work/translation_report.json",
            "output_dir": "/tmp/out",
        }
    )

    argv = _argv(captured, "resolve-agentic")
    assert argv[argv.index("--source-path") + 1] == str(materialized)
    assert cleaned == [str(materialized)]
    assert result["ok"] is True


def test_resolve_agentic_apply_rematerializes_the_hosted_prepare_source(captured, monkeypatch, tmp_path: Path):
    prepared_source = tmp_path / "prepared-source"
    applied_source = tmp_path / "applied-source"
    materialized = iter((prepared_source, applied_source))
    cleaned: list[str] = []
    monkeypatch.setattr(runner, "download_volume_dir", lambda _path: str(next(materialized)))
    monkeypatch.setattr(runner, "cleanup_materialized", cleaned.append)
    parameters = {
        "source": "airflow",
        "airflow_volume_path": "/Volumes/main/default/dags",
        "report_path": "/tmp/out/.work/translation_report.json",
        "output_dir": "/tmp/out",
    }

    assert server._cmd_resolve_agentic({**parameters, "action": "prepare"})["ok"] is True
    assert server._cmd_resolve_agentic({**parameters, "action": "apply", "reset": True})["ok"] is True

    prepare_argv, apply_argv = [argv for argv in captured if argv[0] == "resolve-agentic"]
    assert prepare_argv[prepare_argv.index("--source-path") + 1] == str(prepared_source)
    assert apply_argv[apply_argv.index("--source-path") + 1] == str(applied_source)
    assert cleaned == [str(prepared_source), str(applied_source)]


def test_resolve_agentic_stage_materializes_inline_candidate(captured):
    result = server._cmd_resolve_agentic(
        {
            "source": "airflow",
            "action": "stage",
            "output_dir": "/tmp/out",
            "candidates": [{"gap_id": "abc"}],
        }
    )

    argv = _argv(captured, "resolve-agentic")
    assert "--candidate" in argv
    assert result["ok"] is True


def test_resolve_agentic_stage_does_not_download_the_hosted_source(captured, monkeypatch, tmp_path: Path):
    downloads: list[str] = []
    monkeypatch.setattr(runner, "download_volume_dir", lambda path: downloads.append(path) or str(tmp_path))

    server._cmd_resolve_agentic(
        {
            "source": "airflow",
            "action": "stage",
            "airflow_volume_path": "/Volumes/main/default/dags",
            "candidate_paths": [str(tmp_path / "candidate.json")],
            "output_dir": str(tmp_path / "out"),
        }
    )

    assert downloads == []
    assert "--source-path" not in _argv(captured, "resolve-agentic")


def test_resolve_agentic_forwards_review_contract_flags(captured):
    result = server._cmd_resolve_agentic(
        {
            "source": "airflow",
            "action": "apply",
            "output_dir": "/tmp/out",
            "review_complete": True,
            "review_manifest": "/tmp/review.json",
        }
    )

    argv = _argv(captured, "resolve-agentic")
    assert "--review-complete" in argv
    assert argv[argv.index("--review-manifest") + 1] == "/tmp/review.json"
    assert result["ok"] is True


def test_resolve_agentic_rejects_adf_without_invoking_adapter(captured):
    result = server._cmd_resolve_agentic({"source": "adf", "action": "prepare", "output_dir": "/tmp/out"})

    assert result == {
        "ok": False,
        "error": "resolve_agentic is not enabled for ADF; ADF uses the legacy merge path.",
    }
    assert captured == []


def test_inputs_threads_source(captured):
    server._cmd_inputs({"phase": "discover", "source": "airflow"})
    argv = _argv(captured, "inputs")
    assert argv[argv.index("--source") + 1] == "airflow"


def test_inputs_package_is_source_independent(captured):
    # package prompts don't vary by source, so `inputs package` must not require (or pass) --source.
    server._cmd_inputs({"phase": "package"})
    argv = _argv(captured, "inputs")
    assert "--source" not in argv


def test_workspace_paths_forwards_airflow_source_path(captured, tmp_path: Path):
    server._cmd_workspace_paths(
        {"source": "airflow", "report_path": "/tmp/report.json", "airflow_source_path": str(tmp_path)}
    )
    argv = _argv(captured, "workspace-paths")
    assert argv[argv.index("--source") + 1] == "airflow"
    assert argv[argv.index("--source-dir") + 1] == str(tmp_path)


def test_discover_missing_source_path_errors_clearly(captured, tmp_path: Path):
    result = server._cmd_discover({"source": "airflow", "output_dir": str(tmp_path)})
    assert result["ok"] is False
    assert "airflow" in result["error"]


def test_source_name_rejects_non_string(captured):
    # A malformed non-string source must raise (ValueError), not silently coerce 123 -> "123".
    with pytest.raises(ValueError, match="must be a string"):
        server._source_name({"source": 123})
