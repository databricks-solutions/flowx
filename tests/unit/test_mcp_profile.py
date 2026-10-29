"""Tests for the MCP profile commands: parameter handling, dispatch to the job runner, and the
real-subprocess setup check.

Skipped where the optional ``mcp`` dependency is absent.
"""

from __future__ import annotations

import asyncio
import inspect
import json
import os
import subprocess
import sys
import threading
from pathlib import Path

import pytest

pytest.importorskip("mcp")

from flowx.mcp import profile_jobs, runner, server  # noqa: E402

_INSTALL_HINT = "Install it with:  pip install 'azure-identity>=1.17'"


_AZURE_BLOCKER = """
import sys


class _BlockAzure:
    def find_spec(self, name, path=None, target=None):
        if name == "azure" or name.startswith("azure."):
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        return None


sys.meta_path.insert(0, _BlockAzure())
"""


class RecordingJobs:
    """Stands in for the server's JobRunner and records how the handlers call it."""

    def __init__(self) -> None:
        self.calls: list[tuple] = []

    def start(self, parameters, *, restart_job_id=None):
        self.calls.append(("start", parameters, restart_job_id))
        return {"ok": True}

    def status(self, job_id, *, wait_seconds=0):
        self.calls.append(("status", job_id, wait_seconds))
        return {"ok": True}

    def list_jobs(self):
        self.calls.append(("list",))
        return {"ok": True, "jobs": []}


@pytest.fixture
def recording_jobs(monkeypatch) -> RecordingJobs:
    fake = RecordingJobs()
    monkeypatch.setattr(server, "_PROFILE_JOBS", fake)
    return fake


def test_profile_commands_are_registered():
    assert {"profile", "profile_status"} <= set(server._COMMANDS)


def test_profile_passes_only_the_source_and_scope(recording_jobs):
    server._COMMANDS["profile"](
        {
            "source": "adf",
            "output_dir": "/ignored",
            "days": 30,
            "resource_group": "rg",
            "factory_name": "f",
            "subscription_id": "",
        }
    )
    assert recording_jobs.calls == [
        ("start", {"source": "adf", "days": 30, "resource_group": "rg", "factory_name": "f"}, None)
    ]


def test_profile_requires_source_unless_restarting(recording_jobs):
    with pytest.raises(KeyError):
        server._COMMANDS["profile"]({})
    server._COMMANDS["profile"]({"restart_job_id": "20261027T101500-aaaa"})
    assert recording_jobs.calls == [("start", {}, "20261027T101500-aaaa")]


@pytest.mark.parametrize("extra", [{"days": 7}, {"resource_group": "rg"}, {"subscription_id": "s"}, {"source": "adf"}])
def test_restart_with_a_scope_or_source_is_refused(recording_jobs, extra):
    with pytest.raises(ValueError, match="restart_job_id reruns the saved scope"):
        server._COMMANDS["profile"]({"restart_job_id": "20261027T101500-aaaa", **extra})
    assert recording_jobs.calls == []


def test_days_is_a_whole_number_however_it_is_sent(recording_jobs):
    server._COMMANDS["profile"]({"source": "adf", "days": "30"})
    server._COMMANDS["profile"]({"source": "adf", "days": 30})
    assert recording_jobs.calls[0] == recording_jobs.calls[1] == ("start", {"source": "adf", "days": 30}, None)


def test_days_that_is_not_a_whole_number_is_refused(recording_jobs):
    with pytest.raises(ValueError, match="days must be a whole number of days, got 'abc'"):
        server._COMMANDS["profile"]({"source": "adf", "days": "abc"})
    assert recording_jobs.calls == []


def test_profile_rejects_a_source_other_than_adf(recording_jobs):
    with pytest.raises(ValueError, match="only supported for source 'adf'"):
        server._COMMANDS["profile"]({"source": "airflow"})
    assert recording_jobs.calls == []


def test_profile_status_lists_jobs_without_a_job_id(recording_jobs):
    assert server._COMMANDS["profile_status"]({})["jobs"] == []
    assert recording_jobs.calls == [("list",)]


_ABSENT = object()


@pytest.mark.parametrize(
    ("given", "expected"),
    [("50", 50.0), (-5, 0.0), (10_000, 10_000.0), (_ABSENT, 0.0), (None, 0.0)],
)
def test_wait_seconds_is_coerced_and_validated(recording_jobs, given, expected):
    parameters = {"job_id": "20261027T101500-aaaa"}
    if given is not _ABSENT:
        parameters["wait_seconds"] = given
    server._COMMANDS["profile_status"](parameters)
    assert recording_jobs.calls == [("status", "20261027T101500-aaaa", expected)]


def test_wait_seconds_that_is_not_a_number_is_rejected(recording_jobs):
    with pytest.raises(ValueError, match="wait_seconds"):
        server._COMMANDS["profile_status"]({"job_id": "20261027T101500-aaaa", "wait_seconds": "soon"})
    assert recording_jobs.calls == []


def _call_flowx_tool(command: str, parameters: dict | None = None) -> dict:
    blocks = asyncio.run(server.build_server().call_tool("flowx", {"command": command, "parameters": parameters}))
    return json.loads(blocks[0].text)


def test_the_flowx_tool_is_async_and_runs_commands_off_the_event_loop(monkeypatch):
    mcp_server = server.build_server()
    registered = mcp_server._tool_manager.get_tool("flowx")
    assert registered is not None
    assert inspect.iscoroutinefunction(registered.fn)

    threads: dict[str, int] = {}

    def handler(_parameters):
        threads["handler"] = threading.get_ident()
        return {"ok": True}

    async def call():
        threads["loop"] = threading.get_ident()
        return await mcp_server.call_tool("flowx", {"command": "probe", "parameters": {}})

    monkeypatch.setitem(server._COMMANDS, "probe", handler)
    asyncio.run(call())
    assert threads["handler"] != threads["loop"]


def test_the_flowx_tool_reports_unknown_commands_and_missing_parameters_as_not_ok(monkeypatch):
    def needs_parameter(parameters):
        return {"ok": True, "value": parameters["required"]}

    monkeypatch.setitem(server._COMMANDS, "needs_parameter", needs_parameter)
    unknown = _call_flowx_tool("nonsense")
    assert unknown["ok"] is False
    assert "Unknown command" in unknown["error"]
    missing = _call_flowx_tool("needs_parameter", {})
    assert missing["ok"] is False
    assert "Missing required parameter" in missing["error"]


def test_the_flowx_tool_reports_value_errors_as_not_ok(recording_jobs):
    result = _call_flowx_tool("profile_status", {"job_id": "20261027T101500-aaaa", "wait_seconds": "soon"})
    assert result["ok"] is False
    assert "wait_seconds" in result["error"]


def test_instructions_describe_the_async_flow():
    assert "profile_status" in server._INSTRUCTIONS
    assert "wait_seconds" in server._INSTRUCTIONS


def test_profile_without_azure_installed_fails_the_setup_check(tmp_path: Path, monkeypatch):
    blocker = tmp_path / "blocker"
    blocker.mkdir()
    (blocker / "sitecustomize.py").write_text(_AZURE_BLOCKER)
    src = Path(__file__).parents[2] / "src"
    monkeypatch.setenv("PYTHONPATH", os.pathsep.join([str(blocker), str(src), os.environ.get("PYTHONPATH", "")]))
    store = profile_jobs.JobStore(profile_jobs.LocalFiles(tmp_path / "jobs"))
    monkeypatch.setattr(server, "_PROFILE_JOBS", profile_jobs.JobRunner(lambda: store))
    result = server._COMMANDS["profile"]({"source": "adf", "resource_group": "rg"})
    assert result["ok"] is False
    assert result["process"]["returncode"] == 2
    assert _INSTALL_HINT in result["process"]["stderr"]
    assert "Traceback" not in result["process"]["stderr"]
    assert store.list_records() == ([], [])


def test_run_adapter_returns_a_failure_on_timeout(monkeypatch):
    def fake_run(command, **kwargs):
        raise subprocess.TimeoutExpired(command, kwargs["timeout"], output=b"partial out", stderr=b"partial err")

    monkeypatch.setattr(subprocess, "run", fake_run)
    result = runner.run_adapter(["profile"], timeout=5)
    assert result.ok is False
    assert result.returncode is None
    assert result.stdout == "partial out"
    assert result.stderr == "partial err\nTimed out after 5 s (FLOWX_MCP_TIMEOUT)."
    assert result.as_dict()["returncode"] is None


def test_run_adapter_timeout_without_output(monkeypatch):
    def fake_run(command, **kwargs):
        raise subprocess.TimeoutExpired(command, kwargs["timeout"])

    monkeypatch.setattr(subprocess, "run", fake_run)
    result = runner.run_adapter(["inspect"], timeout=7)
    assert result.stdout == ""
    assert result.stderr == "Timed out after 7 s (FLOWX_MCP_TIMEOUT)."


def test_run_adapter_timeout_names_the_given_setting(monkeypatch):
    def fake_run(command, **kwargs):
        raise subprocess.TimeoutExpired(command, kwargs["timeout"])

    monkeypatch.setattr(subprocess, "run", fake_run)
    result = runner.run_adapter(["profile"], timeout=9, timeout_variable="FLOWX_PROFILE_TIMEOUT")
    assert result.stderr == "Timed out after 9 s (FLOWX_PROFILE_TIMEOUT)."


def test_importing_mcp_server_does_not_import_azure():
    probe = "import sys, flowx.mcp.server; print(any(m.split('.')[0] == 'azure' for m in sys.modules))"
    completed = subprocess.run([sys.executable, "-c", probe], capture_output=True, text=True, check=True)
    assert completed.stdout.strip() == "False"
