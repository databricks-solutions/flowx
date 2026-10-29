"""Tests for MCP background profile jobs: the job store (local and workspace) and the job lifecycle."""

from __future__ import annotations

import io
import json
import os
import socket
import subprocess
import sys
import threading
import time
from pathlib import Path

import pytest
from databricks.sdk.errors import NotFound
from databricks.sdk.service.workspace import ImportFormat, ObjectInfo, ObjectType

from flowx.mcp import profile_jobs, runner
from flowx.mcp.profile_jobs import JobRunner, JobStore, LocalFiles, WorkspaceFiles

_ROOT = "/Workspace/Users/sp-app-id/.flowx/profile_jobs"


class FakeWorkspaceApi:
    """In-memory stand-in for ``WorkspaceClient().workspace`` covering the calls ``WorkspaceFiles`` makes."""

    def __init__(self) -> None:
        self.files: dict[str, bytes] = {}
        self.folders: set[str] = set()
        self.uploads: list[tuple[str, object, object]] = []

    def mkdirs(self, path: str) -> None:
        parts = path.split("/")
        for end in range(2, len(parts) + 1):
            self.folders.add("/".join(parts[:end]))

    def upload(self, path, content, *, format=None, overwrite=False):
        self.uploads.append((path, format, overwrite))
        self.files[path] = content

    def download(self, path, *, format=None):
        if path not in self.files:
            raise NotFound(f"{path} does not exist")
        return io.BytesIO(self.files[path])

    def list(self, path, **_kwargs):
        if path not in self.folders:
            raise NotFound(f"{path} does not exist")
        folders = [
            ObjectInfo(path=f, object_type=ObjectType.DIRECTORY) for f in self.folders if f.rsplit("/", 1)[0] == path
        ]
        files = [ObjectInfo(path=f, object_type=ObjectType.FILE) for f in self.files if f.rsplit("/", 1)[0] == path]
        return folders + files

    def delete(self, path, *, recursive=None):
        if path not in self.folders and path not in self.files:
            raise NotFound(f"{path} does not exist")
        self.folders = {f for f in self.folders if f != path and not f.startswith(path + "/")}
        self.files = {f: data for f, data in self.files.items() if f != path and not f.startswith(path + "/")}


class FakeWorkspaceClient:
    def __init__(self) -> None:
        self.workspace = FakeWorkspaceApi()


@pytest.fixture(params=["local", "workspace"])
def store(request, tmp_path: Path) -> JobStore:
    if request.param == "local":
        return JobStore(LocalFiles(tmp_path / "jobs"))
    return JobStore(WorkspaceFiles(FakeWorkspaceClient(), _ROOT))


def _record(job_id: str, **fields) -> dict:
    return {"job_id": job_id, "status": "running", "parameters": {"source": "adf"}, **fields}


def test_new_job_ids_are_valid_and_sort_by_time():
    job_id = profile_jobs.new_job_id()
    assert profile_jobs.check_job_id(job_id) == job_id
    assert len(job_id) == len("20261027T101500-3f9a")


@pytest.mark.parametrize("bad", ["../../etc", "a/b", "", None, 42, "20261027T101500-3f9a/../x", "20261027T101500-XYZW"])
def test_job_ids_that_are_not_ours_are_refused(bad, store):
    with pytest.raises(ValueError, match="Invalid job_id"):
        profile_jobs.check_job_id(bad)
    with pytest.raises(ValueError, match="Invalid job_id"):
        store.load_record(bad)


def test_record_round_trip_and_missing_job(store):
    store.save_record(_record("20261027T101500-aaaa", scope={"factories": ["f"]}))
    assert store.load_record("20261027T101500-aaaa")["scope"] == {"factories": ["f"]}
    assert store.load_record("20261027T101500-bbbb") is None


def test_saving_a_record_again_replaces_it(store):
    store.save_record(_record("20261027T101500-aaaa"))
    store.save_record(_record("20261027T101500-aaaa", status="succeeded"))
    assert store.load_record("20261027T101500-aaaa")["status"] == "succeeded"


def test_list_is_newest_first_and_skips_unreadable_records(store):
    store.save_record(_record("20261027T101500-aaaa"))
    store.save_record(_record("20261027T111500-bbbb"))
    store._files.write_text("20261027T121500-cccc/job.json", "{not json")
    store._files.write_text("not-a-job/job.json", "{}")
    records, warnings = store.list_records()
    assert [record["job_id"] for record in records] == ["20261027T111500-bbbb", "20261027T101500-aaaa"]
    assert len(warnings) == 1
    assert "20261027T121500-cccc" in warnings[0]


def test_a_record_whose_job_id_does_not_match_its_folder_is_unreadable(store):
    store._files.write_text("20261027T101500-aaaa/job.json", '{"job_id": "20261027T999999-ffff"}')
    with pytest.raises(ValueError, match="unreadable"):
        store.load_record("20261027T101500-aaaa")


def test_reports_are_returned_only_when_both_exist(store):
    job_id = "20261027T101500-aaaa"
    store.save_record(_record(job_id))
    assert store.load_reports(job_id) is None
    store.save_reports(job_id, {"cost_comparison.md": "# md", "cost_comparison.csv": "a,b\n"})
    assert store.load_reports(job_id) == {"cost_comparison.md": "# md", "cost_comparison.csv": "a,b\n"}


def test_delete_job_removes_the_folder_and_tolerates_a_missing_one(store):
    store.save_record(_record("20261027T101500-aaaa"))
    store.delete_job("20261027T101500-aaaa")
    store.delete_job("20261027T101500-aaaa")
    assert store.load_record("20261027T101500-aaaa") is None
    assert store.list_records() == ([], [])


def test_workspace_files_are_uploaded_raw_under_the_root():
    client = FakeWorkspaceClient()
    JobStore(WorkspaceFiles(client, _ROOT)).save_record(_record("20261027T101500-aaaa"))
    assert client.workspace.uploads == [(f"{_ROOT}/20261027T101500-aaaa/job.json", ImportFormat.RAW, True)]
    assert f"{_ROOT}/20261027T101500-aaaa" in client.workspace.folders


def test_default_store_is_local_outside_a_databricks_app(monkeypatch, tmp_path: Path):
    monkeypatch.delenv("DATABRICKS_APP_NAME", raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path)
    assert profile_jobs.default_store().location == str(tmp_path / ".flowx" / "profile_jobs")


def test_default_store_uses_the_service_principal_home_in_a_databricks_app(monkeypatch):
    class Me:
        user_name = "sp-app-id"

    class Client(FakeWorkspaceClient):
        class current_user:
            @staticmethod
            def me():
                return Me()

    monkeypatch.setenv("DATABRICKS_APP_NAME", "mcp-flowx")
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", Client)
    assert profile_jobs.default_store().location == _ROOT


_SCOPE = {"subscriptions": 1, "factories": ["adf-prod"], "regions": ["westeurope"]}
_PARAMETERS = {"source": "adf", "resource_group": "rg", "days": 30}
_REPORTS = {"cost_comparison.md": "# ADF cost", "cost_comparison.csv": "level,factory\n"}


class FakeAdapter:
    """Stands in for ``runner.run_adapter``: answers ``--check`` with a scope; a scan writes the reports."""

    def __init__(self) -> None:
        self.calls: list[list[str]] = []
        self.timeouts: list[dict] = []
        self.check = runner.AdapterResult(command=[], returncode=0, stdout=json.dumps(_SCOPE), stderr="")
        self.scan_returncode: int | None = 0
        self.scan_stderr = ""
        self.reports_written = dict(_REPORTS)
        self.release = threading.Event()
        self.release.set()  # clear() to keep a scan running until set() again
        self.on_check = None

    def __call__(self, args, **kwargs):
        argv = [str(argument) for argument in args]
        self.calls.append(argv)
        self.timeouts.append(kwargs)
        if "--check" in argv:
            if self.on_check is not None:
                self.on_check()
            return self.check
        assert self.release.wait(5), "test never released the scan"
        tco = Path(argv[argv.index("--output-dir") + 1]) / "metadata" / "tco"
        tco.mkdir(parents=True, exist_ok=True)
        for name, text in self.reports_written.items():
            (tco / name).write_text(text)
        return runner.AdapterResult(command=argv, returncode=self.scan_returncode, stdout="", stderr=self.scan_stderr)


@pytest.fixture
def adapter(monkeypatch) -> FakeAdapter:
    fake = FakeAdapter()
    monkeypatch.setattr(runner, "run_adapter", fake)
    return fake


@pytest.fixture
def local_store(tmp_path: Path) -> JobStore:
    return JobStore(LocalFiles(tmp_path / "jobs"))


@pytest.fixture
def jobs(local_store) -> JobRunner:
    return JobRunner(lambda: local_store, instance_id="this-process")


def _finish(jobs: JobRunner, started: dict) -> None:
    jobs.wait_for(started["job_id"], timeout=5)


def test_start_checks_the_setup_then_scans_in_the_background(jobs, adapter, local_store):
    started = jobs.start(_PARAMETERS)
    assert started["ok"] is True
    assert started["status"] == "running"
    assert started["scope"] == _SCOPE
    assert "profile_status" in started["next"]
    _finish(jobs, started)
    check, scan = adapter.calls
    assert check == ["profile", "--source", "adf", "--days", "30", "--resource-group", "rg", "--check"]
    assert scan[:3] == ["profile", "--source", "adf"]
    assert scan[-4:] == ["--days", "30", "--resource-group", "rg"]
    assert adapter.timeouts[0]["timeout_variable"] == "FLOWX_PROFILE_CHECK_TIMEOUT"
    assert adapter.timeouts[1]["timeout_variable"] == "FLOWX_PROFILE_TIMEOUT"
    assert local_store.load_record(started["job_id"])["status"] == "succeeded"
    assert local_store.load_reports(started["job_id"]) == _REPORTS


def test_status_returns_the_report_and_acknowledges_the_job(jobs, adapter, local_store):
    adapter.scan_stderr = "warning: f: Cannot query pipeline runs\nsome log line\n"
    started = jobs.start(_PARAMETERS)
    _finish(jobs, started)
    status = jobs.status(started["job_id"])
    assert status["ok"] is True
    assert status["status"] == "succeeded"
    assert status["report_md"] == "# ADF cost"
    assert status["report_csv"] == "level,factory\n"
    assert status["warnings"] == ["f: Cannot query pipeline runs"]
    assert status["acknowledged"] is True
    assert local_store.load_record(started["job_id"])["acknowledged_at"]


def test_a_failed_scan_returns_the_process_and_is_acknowledged(jobs, adapter, local_store):
    adapter.scan_returncode = 1
    adapter.scan_stderr = "flowx profile failed: boom"
    started = jobs.start(_PARAMETERS)
    _finish(jobs, started)
    status = jobs.status(started["job_id"])
    assert status["status"] == "failed"
    assert status["process"]["returncode"] == 1
    assert "boom" in status["process"]["stderr"]
    assert "report_md" not in status
    assert local_store.load_record(started["job_id"])["acknowledged_at"]


def test_scan_timeout_names_the_profile_timeout(jobs, adapter):
    adapter.scan_returncode = None
    adapter.scan_stderr = "Timed out after 43200 s (FLOWX_PROFILE_TIMEOUT)."
    started = jobs.start(_PARAMETERS)
    _finish(jobs, started)
    status = jobs.status(started["job_id"])
    assert status["status"] == "failed"
    assert "FLOWX_PROFILE_TIMEOUT" in status["error"]
    assert "FLOWX_MCP_TIMEOUT" not in status["error"]


def test_exit_0_without_both_reports_fails(jobs, adapter):
    adapter.reports_written = {"cost_comparison.md": "# md"}
    started = jobs.start(_PARAMETERS)
    _finish(jobs, started)
    status = jobs.status(started["job_id"])
    assert status["status"] == "failed"
    assert "cost_comparison.csv" in status["error"]
    assert "report_md" not in status


def test_long_process_output_is_trimmed(jobs, adapter):
    adapter.scan_returncode = 1
    adapter.scan_stderr = "x" * 10_000 + "END"
    started = jobs.start(_PARAMETERS)
    _finish(jobs, started)
    stderr = jobs.status(started["job_id"])["process"]["stderr"]
    assert len(stderr) <= profile_jobs.OUTPUT_TAIL_CHARS
    assert stderr.endswith("END")


def test_reports_that_cannot_be_saved_are_still_returned_by_this_process(tmp_path, adapter):
    class NoReportsStore(JobStore):
        def save_reports(self, job_id, reports):
            raise OSError("quota exceeded")

    jobs = JobRunner(lambda: NoReportsStore(LocalFiles(tmp_path / "jobs")), instance_id="this-process")
    started = jobs.start(_PARAMETERS)
    _finish(jobs, started)
    status = jobs.status(started["job_id"])
    assert status["status"] == "failed"
    assert "could not be saved" in status["error"]
    assert status["report_md"] == "# ADF cost"


def test_a_failed_setup_check_starts_nothing_and_leaves_no_record(jobs, adapter, local_store):
    adapter.check = runner.AdapterResult(
        command=[], returncode=2, stdout="", stderr="Install it with:  pip install 'azure-identity>=1.17'"
    )
    result = jobs.start(_PARAMETERS)
    assert result["ok"] is False
    assert "azure-identity" in result["process"]["stderr"]
    assert len(adapter.calls) == 1
    assert local_store.list_records() == ([], [])
    again = jobs.start(_PARAMETERS)  # the slot was released, so it checks again instead of reporting a busy scan
    assert again["ok"] is False
    assert "process" in again
    assert len(adapter.calls) == 2


def test_a_store_that_cannot_be_written_starts_nothing(tmp_path, adapter):
    class ReadOnlyStore(JobStore):
        def save_record(self, record):
            raise PermissionError("cannot write /Workspace/Users/sp/.flowx")

    jobs = JobRunner(lambda: ReadOnlyStore(LocalFiles(tmp_path / "jobs")), instance_id="this-process")
    result = jobs.start(_PARAMETERS)
    assert result["ok"] is False
    assert "cannot write" in result["error"]
    assert str(tmp_path / "jobs") in result["error"]
    assert adapter.calls == []


def test_a_job_from_another_process_reads_as_interrupted(jobs, adapter, local_store):
    local_store.save_record(
        {"job_id": "20261027T101500-aaaa", "status": "running", "instance_id": "gone", "parameters": _PARAMETERS}
    )
    status = jobs.status("20261027T101500-aaaa")
    assert status["status"] == "interrupted"
    assert "restart_job_id" in status["hint"]
    assert status["acknowledged"] is True
    assert local_store.load_record("20261027T101500-aaaa")["acknowledged_at"]
    restarted = jobs.start({}, restart_job_id="20261027T101500-aaaa")
    _finish(jobs, restarted)
    assert restarted["ok"] is True


def _foreign_record(**fields) -> dict:
    return {
        "job_id": "20261027T101500-aaaa",
        "status": "running",
        "instance_id": "other-server",
        "parameters": _PARAMETERS,
        **fields,
    }


@pytest.fixture
def live_child():
    """A live process other than this one, standing in for a second local server."""
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        yield child
    finally:
        child.kill()
        child.wait()


def test_a_running_job_of_a_live_process_on_this_host_reads_as_running(jobs, adapter, local_store, live_child):
    local_store.save_record(_foreign_record(host=socket.gethostname(), pid=live_child.pid))
    assert jobs.status("20261027T101500-aaaa")["status"] == "running"
    with pytest.raises(ValueError, match="running; only failed or interrupted"):
        jobs.start({}, restart_job_id="20261027T101500-aaaa")
    assert adapter.calls == []


def test_a_running_job_with_this_processs_pid_but_another_instance_reads_as_interrupted(jobs, local_store):
    # After a container restart the new server often gets the old server's pid.
    local_store.save_record(_foreign_record(host=socket.gethostname(), pid=os.getpid()))
    assert jobs.status("20261027T101500-aaaa")["status"] == "interrupted"


def test_a_foreign_running_job_on_the_workspace_store_is_always_interrupted(adapter, live_child):
    workspace_store = JobStore(WorkspaceFiles(FakeWorkspaceClient(), _ROOT))
    workspace_jobs = JobRunner(lambda: workspace_store, instance_id="this-process")
    workspace_store.save_record(_foreign_record(host=socket.gethostname(), pid=live_child.pid))
    assert workspace_jobs.status("20261027T101500-aaaa")["status"] == "interrupted"


def test_a_running_job_recorded_on_another_host_reads_as_interrupted(jobs, local_store):
    local_store.save_record(_foreign_record(host="some-other-machine", pid=os.getpid()))
    assert jobs.status("20261027T101500-aaaa")["status"] == "interrupted"


def test_a_running_job_whose_process_is_dead_reads_as_interrupted(jobs, local_store):
    finished = subprocess.Popen([sys.executable, "-c", "pass"])
    finished.wait()
    local_store.save_record(_foreign_record(host=socket.gethostname(), pid=finished.pid))
    assert jobs.status("20261027T101500-aaaa")["status"] == "interrupted"


def test_a_failure_after_the_thread_started_does_not_abandon_the_job(jobs, adapter, local_store, monkeypatch):
    local_store.save_record(_foreign_record(instance_id="gone"))

    def fail_to_acknowledge(*_args):
        raise RuntimeError("boom")

    monkeypatch.setattr(jobs, "_acknowledge", fail_to_acknowledge)
    with pytest.raises(RuntimeError):
        jobs.start({}, restart_job_id="20261027T101500-aaaa")
    (new_job_id,) = [
        record["job_id"] for record in local_store.list_records()[0] if record["job_id"] != "20261027T101500-aaaa"
    ]
    jobs.wait_for(new_job_id, timeout=5)
    assert local_store.load_record(new_job_id)["status"] == "succeeded"


def test_restart_reuses_the_scope_and_acknowledges_the_old_job(jobs, adapter, local_store):
    local_store.save_record(
        {"job_id": "20261027T101500-aaaa", "status": "running", "instance_id": "gone", "parameters": _PARAMETERS}
    )
    restarted = jobs.start({"source": "adf", "days": 7}, restart_job_id="20261027T101500-aaaa")
    _finish(jobs, restarted)
    assert restarted["ok"] is True
    assert restarted["restarted_from"] == "20261027T101500-aaaa"
    assert restarted["parameters"] == _PARAMETERS
    assert local_store.load_record("20261027T101500-aaaa")["acknowledged_at"]


def test_only_failed_or_interrupted_jobs_can_be_restarted(jobs, adapter):
    started = jobs.start(_PARAMETERS)
    _finish(jobs, started)
    with pytest.raises(ValueError, match="succeeded"):
        jobs.start({}, restart_job_id=started["job_id"])
    with pytest.raises(ValueError, match="No profile job"):
        jobs.start({}, restart_job_id="20261027T101500-ffff")


def test_one_scan_at_a_time(jobs, adapter):
    adapter.release.clear()
    first = jobs.start(_PARAMETERS)
    again = jobs.start(dict(_PARAMETERS))
    other = jobs.start({"source": "adf", "resource_group": "other"})
    adapter.release.set()
    _finish(jobs, first)
    assert again["ok"] is True
    assert again["already_running"] is True
    assert again["job_id"] == first["job_id"]
    assert other["ok"] is False
    assert other["running_job"]["job_id"] == first["job_id"]


def test_same_scope_during_the_setup_check_reconnects(jobs, adapter):
    during_check: dict = {}
    adapter.on_check = lambda: during_check.setdefault("reply", jobs.start(dict(_PARAMETERS)))
    first = jobs.start(_PARAMETERS)
    _finish(jobs, first)
    assert during_check["reply"]["already_running"] is True
    assert during_check["reply"]["job_id"] == first["job_id"]
    assert sum("--check" in call for call in adapter.calls) == 1


def test_factory_name_needs_resource_group(jobs, adapter):
    with pytest.raises(ValueError, match="resource_group"):
        jobs.start({"source": "adf", "factory_name": "f"})
    assert adapter.calls == []


def test_wait_seconds_returns_as_soon_as_the_job_finishes(jobs, adapter):
    adapter.release.clear()
    started = jobs.start(_PARAMETERS)
    threading.Timer(0.2, adapter.release.set).start()
    began = time.monotonic()
    status = jobs.status(started["job_id"], wait_seconds=5)
    assert status["status"] == "succeeded"
    assert time.monotonic() - began < 4


def test_wait_seconds_is_capped(jobs, adapter, monkeypatch):
    monkeypatch.setattr(profile_jobs, "MAX_WAIT_SECONDS", 0.1)
    adapter.release.clear()
    started = jobs.start(_PARAMETERS)
    began = time.monotonic()
    assert jobs.status(started["job_id"], wait_seconds=100)["status"] == "running"
    assert time.monotonic() - began < 2
    adapter.release.set()
    _finish(jobs, started)


def test_wait_seconds_does_not_wait_on_another_process_job(jobs, local_store):
    local_store.save_record({"job_id": "20261027T101500-aaaa", "status": "running", "instance_id": "gone"})
    began = time.monotonic()
    assert jobs.status("20261027T101500-aaaa", wait_seconds=50)["status"] == "interrupted"
    assert time.monotonic() - began < 1


def test_wait_seconds_for_a_live_foreign_job_sleeps_up_to_the_cap_then_rereads(
    jobs, local_store, monkeypatch, live_child
):
    monkeypatch.setattr(profile_jobs, "MAX_WAIT_SECONDS", 0.2)
    local_store.save_record(_foreign_record(host=socket.gethostname(), pid=live_child.pid))
    threading.Timer(0.05, lambda: local_store.save_record(_foreign_record(status="failed", error="boom"))).start()
    began = time.monotonic()
    status = jobs.status("20261027T101500-aaaa", wait_seconds=100)
    elapsed = time.monotonic() - began
    assert 0.2 <= elapsed < 2
    assert status["status"] == "failed"


def test_a_job_that_is_still_running_elsewhere_stays_running_after_the_wait(jobs, local_store, monkeypatch, live_child):
    monkeypatch.setattr(profile_jobs, "MAX_WAIT_SECONDS", 0.2)
    local_store.save_record(_foreign_record(host=socket.gethostname(), pid=live_child.pid))
    began = time.monotonic()
    assert jobs.status("20261027T101500-aaaa", wait_seconds=100)["status"] == "running"
    assert 0.2 <= time.monotonic() - began < 2


def test_an_interrupted_job_reports_no_elapsed_time(jobs, local_store):
    local_store.save_record(_foreign_record(instance_id="gone", created_at="2026-10-27T10:15:00+00:00"))
    assert jobs.status("20261027T101500-aaaa")["elapsed_s"] is None


def test_the_store_is_built_once_when_threads_race_to_use_it(local_store):
    built: list[int] = []

    def slow_factory() -> JobStore:
        built.append(1)
        time.sleep(0.1)
        return local_store

    racing_jobs = JobRunner(slow_factory, instance_id="this-process")
    threads = [threading.Thread(target=racing_jobs.list_jobs) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert len(built) == 1


def test_unknown_and_invalid_job_ids(jobs):
    assert jobs.status("20261027T101500-ffff")["ok"] is False
    with pytest.raises(ValueError, match="Invalid job_id"):
        jobs.status("../x")


def test_list_puts_unacknowledged_first_then_the_recent_acknowledged(jobs, local_store):
    for minute in range(7):
        local_store.save_record(
            {
                "job_id": f"20261027T10{minute:02d}00-aaaa",
                "status": "succeeded",
                "acknowledged_at": f"2026-10-27T11:{minute:02d}:00+00:00",
            }
        )
    local_store.save_record({"job_id": "20261027T090000-bbbb", "status": "failed"})
    local_store.save_record({"job_id": "20261027T120000-cccc", "status": "running", "instance_id": "gone"})
    listed = jobs.list_jobs()
    assert listed["ok"] is True
    ids = [job["job_id"] for job in listed["jobs"]]
    assert ids[:2] == ["20261027T120000-cccc", "20261027T090000-bbbb"]
    assert ids[2:] == [f"20261027T10{minute:02d}00-aaaa" for minute in (6, 5, 4, 3, 2)]
    assert listed["jobs"][0]["status"] == "interrupted"
    assert all("report_md" not in job for job in listed["jobs"])


def test_list_tolerates_records_with_missing_fields(jobs, local_store):
    local_store.save_record({"job_id": "20261027T101500-aaaa"})
    listed = jobs.list_jobs()
    assert listed["ok"] is True
    assert listed["jobs"][0]["job_id"] == "20261027T101500-aaaa"
    assert jobs.status("20261027T101500-aaaa")["ok"] is True


def test_list_includes_jobs_of_this_process(jobs, adapter):
    adapter.release.clear()
    started = jobs.start(_PARAMETERS)
    assert [job["job_id"] for job in jobs.list_jobs()["jobs"]] == [started["job_id"]]
    adapter.release.set()
    _finish(jobs, started)


def test_a_crash_while_scanning_ends_the_job_and_frees_the_slot(jobs, adapter, monkeypatch):
    real_adapter = adapter

    def crashing(args, **kwargs):
        if "--check" in args:
            return real_adapter(args, **kwargs)
        raise OSError("no such interpreter")

    monkeypatch.setattr(runner, "run_adapter", crashing)
    started = jobs.start(_PARAMETERS)
    _finish(jobs, started)
    status = jobs.status(started["job_id"])
    assert status["status"] == "failed"
    assert "crashed" in status["error"]
    assert jobs.start(_PARAMETERS)["ok"] is True
    assert sum("--check" in call for call in adapter.calls) == 2


def test_an_exception_during_the_setup_check_propagates_and_leaves_nothing(jobs, adapter, local_store):
    adapter.on_check = lambda: (_ for _ in ()).throw(OSError("no such interpreter"))
    with pytest.raises(OSError):
        jobs.start(_PARAMETERS)
    assert local_store.list_records() == ([], [])
    adapter.on_check = None
    assert jobs.start(_PARAMETERS)["ok"] is True
    assert sum("--check" in call for call in adapter.calls) == 2


def test_restarting_a_record_without_parameters_is_refused_and_takes_no_slot(jobs, adapter, local_store):
    local_store.save_record({"job_id": "20261027T101500-aaaa", "status": "running", "instance_id": "gone"})
    with pytest.raises(ValueError, match="no saved source"):
        jobs.start({}, restart_job_id="20261027T101500-aaaa")
    assert adapter.calls == []
    assert jobs.start(_PARAMETERS)["ok"] is True


def test_a_temporary_folder_that_cannot_be_made_still_ends_the_job(jobs, adapter, monkeypatch):
    def fail(*args, **kwargs):
        raise OSError("disk full")

    real_mkdtemp = profile_jobs.tempfile.mkdtemp
    monkeypatch.setattr(profile_jobs.tempfile, "mkdtemp", fail)
    started = jobs.start(_PARAMETERS)
    _finish(jobs, started)
    status = jobs.status(started["job_id"])
    assert status["status"] == "failed"
    assert "disk full" in status["error"]
    monkeypatch.setattr(profile_jobs.tempfile, "mkdtemp", real_mkdtemp)
    assert jobs.start(_PARAMETERS)["ok"] is True
