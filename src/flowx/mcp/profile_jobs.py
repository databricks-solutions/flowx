"""Background profile scans for the MCP server.

A profile scan can run for hours, much longer than an MCP call can wait. So the ``profile`` command
checks the setup, starts the scan on a background thread, and returns a job id; ``profile_status``
reports on it later. Job records and reports are kept in a :class:`JobStore` that outlives the server
process: the app service principal's workspace home on a Databricks App (whose local disk is wiped on
every restart), ``~/.flowx/profile_jobs`` everywhere else. That lets a later agent session collect a
report that finished while nobody was waiting for it.
"""

from __future__ import annotations

import json
import os
import re
import secrets
import shutil
import socket
import tempfile
import threading
import time
import uuid
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Protocol

from flowx.mcp import runner

PROFILE_TIMEOUT = int(os.environ.get("FLOWX_PROFILE_TIMEOUT", "43200"))
CHECK_TIMEOUT = int(os.environ.get("FLOWX_PROFILE_CHECK_TIMEOUT", "120"))
MAX_WAIT_SECONDS = 50
RECENT_ACKNOWLEDGED = 5
OUTPUT_TAIL_CHARS = 4000
REPORT_NAMES = ("cost_comparison.md", "cost_comparison.csv")
SCOPE_KEYS = ("days", "subscription_id", "resource_group", "factory_name")

# A job still marked running but stamped with another id belongs to a server process that is gone.
INSTANCE_ID = uuid.uuid4().hex

_JOB_ID = re.compile(r"\d{8}T\d{6}-[0-9a-f]{4}")


def new_job_id() -> str:
    """A fresh job id: the UTC start time plus a short random suffix, so ids sort by time."""
    return f"{datetime.now(timezone.utc):%Y%m%dT%H%M%S}-{secrets.token_hex(2)}"


def check_job_id(job_id: object) -> str:
    """Return ``job_id`` if it looks like one :func:`new_job_id` made, else raise ``ValueError``.

    Job ids become folder names in the store, so anything else (a path, ``..``) is refused outright.
    """
    if not isinstance(job_id, str) or not _JOB_ID.fullmatch(job_id):
        raise ValueError(f"Invalid job_id {job_id!r}; use a job_id returned by the profile command.")
    return job_id


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


class StoreFiles(Protocol):
    """The few file operations a :class:`JobStore` needs, with paths relative to its root."""

    location: str

    def write_text(self, relative_path: str, text: str) -> None: ...

    def read_text(self, relative_path: str) -> str | None: ...

    def list_folders(self) -> list[str]: ...

    def delete_folder(self, name: str) -> None: ...


class LocalFiles:
    """Files under a local directory."""

    def __init__(self, root: Path) -> None:
        self._root = root
        self.location = str(root)

    def write_text(self, relative_path: str, text: str) -> None:
        path = self._root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        # Write then rename, so a status call reading at the same moment never sees half a file.
        temporary = path.with_name(path.name + ".tmp")
        temporary.write_text(text, encoding="utf-8")
        temporary.replace(path)

    def read_text(self, relative_path: str) -> str | None:
        try:
            return (self._root / relative_path).read_text(encoding="utf-8")
        except FileNotFoundError:
            return None

    def list_folders(self) -> list[str]:
        if not self._root.is_dir():
            return []
        return [path.name for path in self._root.iterdir() if path.is_dir()]

    def delete_folder(self, name: str) -> None:
        shutil.rmtree(self._root / name, ignore_errors=True)


class WorkspaceFiles:
    """Files under a ``/Workspace`` folder, through the Databricks SDK Workspace API.

    Files are uploaded with ``ImportFormat.RAW`` so they stay plain files rather than becoming notebooks.
    """

    def __init__(self, client: Any, root: str) -> None:
        self._client = client
        self._root = root.rstrip("/")
        self.location = self._root

    def write_text(self, relative_path: str, text: str) -> None:
        from databricks.sdk.service.workspace import ImportFormat

        path = f"{self._root}/{relative_path}"
        self._client.workspace.mkdirs(path.rsplit("/", 1)[0])
        self._client.workspace.upload(path, text.encode("utf-8"), format=ImportFormat.RAW, overwrite=True)

    def read_text(self, relative_path: str) -> str | None:
        from databricks.sdk.errors import NotFound

        try:
            return self._client.workspace.download(f"{self._root}/{relative_path}").read().decode("utf-8")
        except NotFound:
            return None

    def list_folders(self) -> list[str]:
        from databricks.sdk.errors import NotFound
        from databricks.sdk.service.workspace import ObjectType

        try:
            entries = list(self._client.workspace.list(self._root))
        except NotFound:
            return []
        return [(entry.path or "").rsplit("/", 1)[-1] for entry in entries if entry.object_type == ObjectType.DIRECTORY]

    def delete_folder(self, name: str) -> None:
        from databricks.sdk.errors import NotFound

        try:
            self._client.workspace.delete(f"{self._root}/{name}", recursive=True)
        except NotFound:
            pass


class JobStore:
    """Keeps each profile job in its own folder: ``<job_id>/job.json`` plus the two report files."""

    def __init__(self, files: StoreFiles) -> None:
        self._files = files

    @property
    def location(self) -> str:
        return self._files.location

    @property
    def is_local(self) -> bool:
        """Whether the store is on this machine's disk, so a job's recorded pid can be checked here."""
        return isinstance(self._files, LocalFiles)

    def save_record(self, record: dict[str, Any]) -> None:
        self._files.write_text(f"{check_job_id(record['job_id'])}/job.json", json.dumps(record, indent=2))

    def load_record(self, job_id: str) -> dict[str, Any] | None:
        """The job's record, or None if there is no such job. Raises ``ValueError`` if job.json is unreadable."""
        text = self._files.read_text(f"{check_job_id(job_id)}/job.json")
        if text is None:
            return None
        try:
            record = json.loads(text)
        except json.JSONDecodeError:
            record = None
        if not isinstance(record, dict) or record.get("job_id") != job_id:
            raise ValueError(f"Profile job {job_id}: job.json is unreadable, so the job was skipped.")
        return record

    def list_records(self) -> tuple[list[dict[str, Any]], list[str]]:
        """All job records, newest first, plus one warning per record that couldn't be read."""
        job_ids = sorted((name for name in self._files.list_folders() if _JOB_ID.fullmatch(name)), reverse=True)
        records: list[dict[str, Any]] = []
        warnings: list[str] = []
        for job_id in job_ids:
            try:
                record = self.load_record(job_id)
            except ValueError as error:
                warnings.append(str(error))
                continue
            if record is not None:
                records.append(record)
        return records, warnings

    def delete_job(self, job_id: str) -> None:
        self._files.delete_folder(check_job_id(job_id))

    def save_reports(self, job_id: str, reports: dict[str, str]) -> None:
        for name, text in reports.items():
            self._files.write_text(f"{check_job_id(job_id)}/{name}", text)

    def load_reports(self, job_id: str) -> dict[str, str] | None:
        """Both report files, or None unless both are there."""
        reports: dict[str, str] = {}
        for name in REPORT_NAMES:
            text = self._files.read_text(f"{check_job_id(job_id)}/{name}")
            if text is None:
                return None
            reports[name] = text
        return reports


def default_store() -> JobStore:
    """The job store for this server process.

    On a Databricks App it is the app service principal's own workspace home, which the principal can
    always write without any grants. Everywhere else it is ``~/.flowx/profile_jobs``.
    """
    if os.environ.get("DATABRICKS_APP_NAME"):
        from databricks.sdk import WorkspaceClient

        client = WorkspaceClient()
        user_name = client.current_user.me().user_name
        return JobStore(WorkspaceFiles(client, f"/Workspace/Users/{user_name}/.flowx/profile_jobs"))
    return JobStore(LocalFiles(Path.home() / ".flowx" / "profile_jobs"))


_NEXT_STEP = (
    "Call profile_status with this job_id and wait_seconds=50, repeating until the status is no longer running."
)
_INTERRUPTED_HINT = (
    "The server restarted while this scan was running, so the scan stopped. Ask the user whether to restart it: "
    "call profile with restart_job_id set to this job_id (same scope; the scan starts over)."
)
_TIMEOUT_ERROR = (
    "The scan ran past FLOWX_PROFILE_TIMEOUT and was stopped. Narrow it with resource_group and/or factory_name "
    "or fewer days, or raise FLOWX_PROFILE_TIMEOUT on the server."
)


def _process_alive(pid: object) -> bool:
    """Whether a process with this id exists on this machine; a missing or non-integer id counts as dead."""
    if not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False
    return True


def effective_status(record: dict[str, Any], instance_id: str, *, local: bool) -> str:
    """The job's status as callers see it: a job still marked running by a process that is gone is "interrupted".

    Local servers share one job folder under ``~/.flowx``, so with a ``local`` store a job stamped by another
    server process is only interrupted if that process (same host, recorded pid) is no longer alive. A restarted
    container usually reuses the old pid, so a foreign job recorded with this very pid is dead. On a hosted
    store only one server runs, so any foreign instance id means the job was interrupted.
    """
    status = str(record.get("status", "failed"))
    if status in ("starting", "running") and record.get("instance_id") != instance_id:
        pid = record.get("pid")
        if local and pid != os.getpid() and record.get("host") == socket.gethostname() and _process_alive(pid):
            return status
        return "interrupted"
    return status


def scope_flags(parameters: dict[str, Any]) -> list[str]:
    """The adapter flags for the scope keys present in ``parameters``."""
    flags: list[str] = []
    for key in SCOPE_KEYS:
        if parameters.get(key):
            flags += [f"--{key.replace('_', '-')}", str(parameters[key])]
    return flags


def _elapsed_seconds(started_at: object, finished_at: object) -> int | None:
    try:
        began = datetime.fromisoformat(str(started_at))
        ended = datetime.fromisoformat(str(finished_at)) if finished_at else datetime.now(timezone.utc)
    except ValueError:
        return None
    return int((ended - began).total_seconds())


def _summary(record: dict[str, Any], instance_id: str, *, local: bool) -> dict[str, Any]:
    """What callers see about a job, without its reports."""
    status = effective_status(record, instance_id, local=local)
    return {
        "job_id": record.get("job_id"),
        "status": status,
        "parameters": record.get("parameters", {}),
        "scope": record.get("scope"),
        "created_at": record.get("created_at"),
        "finished_at": record.get("finished_at"),
        "elapsed_s": None
        if status == "interrupted"
        else _elapsed_seconds(record.get("created_at"), record.get("finished_at")),
        "restarted_from": record.get("restarted_from"),
        "acknowledged": bool(record.get("acknowledged_at")),
    }


def _trimmed(process: dict[str, Any]) -> dict[str, Any]:
    """The process block with stdout/stderr cut to their last few thousand characters."""
    return {
        **process,
        "stdout": str(process.get("stdout", ""))[-OUTPUT_TAIL_CHARS:],
        "stderr": str(process.get("stderr", ""))[-OUTPUT_TAIL_CHARS:],
    }


def _store_error(error: Exception, location: str | None = None) -> dict[str, Any]:
    where = f" at {location}" if location else ""
    return {"ok": False, "error": f"Could not use the profile job store{where}: {type(error).__name__}: {error}"}


class JobRunner:
    """Starts profile scans on background threads and reports on them. One scan runs at a time per process.

    ``_records`` holds the latest record of every job this process started, so a status call is answered
    from memory even if writing to the store failed.
    """

    def __init__(
        self, store_factory: Callable[[], JobStore] = default_store, *, instance_id: str = INSTANCE_ID
    ) -> None:
        self._store_factory = store_factory
        self._store: JobStore | None = None
        self._instance_id = instance_id
        self._lock = threading.Lock()
        self._store_lock = threading.Lock()
        self._active_job_id: str | None = None
        self._records: dict[str, dict[str, Any]] = {}
        self._finished: dict[str, threading.Event] = {}
        self._threads: dict[str, threading.Thread] = {}
        self._unsaved_reports: dict[str, dict[str, str]] = {}

    def _get_store(self) -> JobStore:
        with self._store_lock:
            if self._store is None:
                self._store = self._store_factory()
            return self._store

    def _summarize(self, store: JobStore, record: dict[str, Any]) -> dict[str, Any]:
        return _summary(record, self._instance_id, local=store.is_local)

    def start(self, parameters: dict[str, Any], *, restart_job_id: str | None = None) -> dict[str, Any]:
        """Check the setup, then start the scan in the background and return its job id.

        The check (store writable, Azure deps and credentials, a scope with factories) runs before replying,
        so a "running" reply means the setup works. Starting the same scope while it runs reconnects to it.
        """
        try:
            store = self._get_store()
        except Exception as error:
            return _store_error(error)
        previous: dict[str, Any] | None = None
        if restart_job_id is not None:
            try:
                previous = self._restartable(store, restart_job_id)
            except ValueError:
                raise
            except Exception as error:
                return _store_error(error, store.location)
            parameters = dict(previous.get("parameters") or {})
            if not parameters.get("source"):
                raise ValueError(f"Profile job {restart_job_id} has no saved source, so it can't be restarted.")
        if parameters.get("factory_name") and not parameters.get("resource_group"):
            raise ValueError("factory_name needs resource_group.")

        with self._lock:
            active = self._records.get(self._active_job_id) if self._active_job_id else None
            if active is not None:
                if active.get("parameters") == parameters:
                    return {
                        "ok": True,
                        "already_running": True,
                        **self._summarize(store, active),
                        "next": _NEXT_STEP,
                    }
                return {
                    "ok": False,
                    "error": "Another profile scan is already running, and only one runs at a time. "
                    "Wait for it to finish (profile_status), then start this one.",
                    "running_job": self._summarize(store, active),
                }
            record: dict[str, Any] = {
                "job_id": new_job_id(),
                "parameters": parameters,
                "status": "starting",
                "instance_id": self._instance_id,
                "host": socket.gethostname(),
                "pid": os.getpid(),
                "scope": None,
                "created_at": utc_now(),
                "finished_at": None,
                "acknowledged_at": None,
                "error": None,
                "process": None,
                "restarted_from": restart_job_id,
            }
            try:
                store.save_record(record)
            except Exception as error:
                return _store_error(error, store.location)
            job_id = record["job_id"]
            self._records[job_id] = record
            self._active_job_id = job_id

        try:
            # Outside the lock: the check can take up to CHECK_TIMEOUT, and status calls must not wait on it.
            check = runner.run_adapter(
                ["profile", "--source", parameters["source"], *scope_flags(parameters), "--check"],
                timeout=CHECK_TIMEOUT,
                timeout_variable="FLOWX_PROFILE_CHECK_TIMEOUT",
            )
            scope = runner.parse_stdout_json(check) if check.ok else None
            if not isinstance(scope, dict):
                self._abandon(store, job_id)
                return {
                    "ok": False,
                    "error": "The setup check failed, so no scan was started; see process.stderr.",
                    "process": _trimmed(check.as_dict()),
                }
            record = {**record, "status": "running", "scope": scope}
            try:
                store.save_record(record)
            except Exception as error:
                self._abandon(store, job_id)
                return _store_error(error, store.location)

            thread = threading.Thread(
                target=self._run, args=(store, record), name=f"flowx-profile-{job_id}", daemon=True
            )
            with self._lock:
                self._records[job_id] = record
                self._finished[job_id] = threading.Event()
                self._threads[job_id] = thread
            thread.start()
        except Exception:
            self._abandon(store, job_id)
            raise
        if previous is not None:
            self._acknowledge(store, previous)
        return {"ok": True, **self._summarize(store, record), "next": _NEXT_STEP}

    def _restartable(self, store: JobStore, job_id: str) -> dict[str, Any]:
        record = self._records.get(check_job_id(job_id)) or store.load_record(job_id)
        if record is None:
            raise ValueError(f"No profile job {job_id}.")
        status = effective_status(record, self._instance_id, local=store.is_local)
        if status not in ("failed", "interrupted"):
            raise ValueError(f"Profile job {job_id} is {status}; only failed or interrupted jobs can be restarted.")
        return record

    def _abandon(self, store: JobStore, job_id: str) -> None:
        """Forget a job whose start failed, so it doesn't clutter the list."""
        with self._lock:
            self._records.pop(job_id, None)
            self._active_job_id = None
        try:
            store.delete_job(job_id)
        except Exception:
            pass  # a leftover "starting" record shows up as interrupted, which is still accurate

    def _run(self, store: JobStore, record: dict[str, Any]) -> None:
        job_id = record["job_id"]
        work: Path | None = None
        final = dict(record)
        try:
            work = Path(tempfile.mkdtemp(prefix="flowx-profile-"))
            final.update(self._scan(store, job_id, record["parameters"], work))
        except Exception as error:  # the job must still end, or it would read as running forever
            final.update(status="failed", error=f"The profile job crashed: {type(error).__name__}: {error}")
        finally:
            final["finished_at"] = utc_now()
            if work is not None:
                shutil.rmtree(work, ignore_errors=True)
            try:
                store.save_record(final)
            except Exception:
                pass  # _records below still answers status calls in this process
            with self._lock:
                self._records[job_id] = final
                self._active_job_id = None
            self._finished[job_id].set()

    def _scan(self, store: JobStore, job_id: str, parameters: dict[str, Any], work: Path) -> dict[str, Any]:
        """Run the scan and save its reports; returns the fields that finish the job record."""
        result = runner.run_adapter(
            ["profile", "--source", parameters["source"], "--output-dir", str(work), *scope_flags(parameters)],
            timeout=PROFILE_TIMEOUT,
            timeout_variable="FLOWX_PROFILE_TIMEOUT",
        )
        process = _trimmed(result.as_dict())
        if result.returncode is None:
            return {"status": "failed", "error": _TIMEOUT_ERROR, "process": process}
        if not result.ok:
            return {"status": "failed", "error": "The profile scan failed; see process.stderr.", "process": process}
        reports: dict[str, str] = {}
        for name in REPORT_NAMES:
            text = runner.read_text(work / "metadata" / "tco" / name)
            if text is not None:
                reports[name] = text
        missing = [name for name in REPORT_NAMES if name not in reports]
        if missing:
            return {
                "status": "failed",
                "error": f"Profile exited 0 but did not write: {', '.join(missing)}",
                "process": process,
            }
        warnings = [
            line.removeprefix("warning: ") for line in result.stderr.splitlines() if line.startswith("warning: ")
        ]
        try:
            store.save_reports(job_id, reports)
        except Exception as error:
            with self._lock:
                self._unsaved_reports[job_id] = reports
            return {
                "status": "failed",
                "error": f"The scan finished but the reports could not be saved to {store.location}: {error}",
                "process": process,
                "warnings": warnings,
            }
        return {"status": "succeeded", "process": process, "warnings": warnings}

    def status(self, job_id: str, *, wait_seconds: float = 0) -> dict[str, Any]:
        """The job's status; its report (or failure) once it has ended, which also marks it as seen.

        With ``wait_seconds`` (capped at MAX_WAIT_SECONDS) the call first waits for a job this process is
        running to end, so an agent polling in a loop makes few calls.
        """
        check_job_id(job_id)
        finished = self._finished.get(job_id)
        if finished is not None and wait_seconds > 0:
            finished.wait(min(wait_seconds, MAX_WAIT_SECONDS))
        try:
            store = self._get_store()
            record = self._records.get(job_id) or store.load_record(job_id)
            if finished is None and record is not None and wait_seconds > 0:
                # Another server process owns this job: nothing to wake on, so sleep once, then re-read.
                if self._summarize(store, record)["status"] in ("starting", "running"):
                    time.sleep(min(wait_seconds, MAX_WAIT_SECONDS))
                    record = store.load_record(job_id) or record
            if record is None:
                return {
                    "ok": False,
                    "error": f"No profile job {job_id}. Call profile_status without job_id to list jobs.",
                }
            return self._describe(store, record)
        except ValueError:
            raise
        except Exception as error:
            return _store_error(error)

    def _describe(self, store: JobStore, record: dict[str, Any]) -> dict[str, Any]:
        job_id = str(record["job_id"])
        response: dict[str, Any] = {"ok": True, **self._summarize(store, record)}
        status = response["status"]
        if status in ("starting", "running"):
            response["next"] = _NEXT_STEP
            return response
        if status == "interrupted":
            response["hint"] = _INTERRUPTED_HINT
            acknowledge_problem = self._acknowledge(store, record)
            if acknowledge_problem:
                response["warnings"] = [acknowledge_problem]
            response["acknowledged"] = True
            return response
        reports = self._unsaved_reports.get(job_id) or (store.load_reports(job_id) if status == "succeeded" else None)
        if status == "succeeded" and reports is None:
            return {
                **response,
                "ok": False,
                "error": f"Job {job_id} succeeded but its reports are missing from {store.location}.",
            }
        if reports:
            response["report_md"] = reports["cost_comparison.md"]
            response["report_csv"] = reports["cost_comparison.csv"]
        response["warnings"] = list(record.get("warnings") or [])
        if status == "failed":
            response["error"] = record.get("error")
            response["process"] = record.get("process")
        acknowledge_problem = self._acknowledge(store, record)
        if acknowledge_problem:
            response["warnings"].append(acknowledge_problem)
        response["acknowledged"] = True
        return response

    def _acknowledge(self, store: JobStore, record: dict[str, Any]) -> str | None:
        """Mark a job as seen; returns a warning instead of failing, since the caller already has the result."""
        if record.get("acknowledged_at"):
            return None
        acknowledged = {**record, "acknowledged_at": utc_now()}
        with self._lock:
            if acknowledged["job_id"] in self._records:
                self._records[acknowledged["job_id"]] = acknowledged
        try:
            store.save_record(acknowledged)
        except Exception as error:
            return f"Could not mark job {record['job_id']} as seen: {error}"
        return None

    def list_jobs(self) -> dict[str, Any]:
        """Every job no agent has collected yet (newest first), then the few most recently collected."""
        try:
            store = self._get_store()
            records, warnings = store.list_records()
        except Exception as error:
            return _store_error(error)
        by_id = {str(record["job_id"]): record for record in records}
        with self._lock:
            by_id.update(self._records)
        newest_first = sorted(by_id.values(), key=lambda record: str(record["job_id"]), reverse=True)
        waiting = [record for record in newest_first if not record.get("acknowledged_at")]
        seen = sorted(
            (record for record in newest_first if record.get("acknowledged_at")),
            key=lambda record: str(record["acknowledged_at"]),
            reverse=True,
        )[:RECENT_ACKNOWLEDGED]
        response: dict[str, Any] = {
            "ok": True,
            "jobs": [self._summarize(store, record) for record in waiting + seen],
        }
        if warnings:
            response["warnings"] = warnings
        return response

    def wait_for(self, job_id: str, timeout: float | None = None) -> None:
        """Block until the job's thread has ended (for tests)."""
        thread = self._threads.get(job_id)
        if thread is not None:
            thread.join(timeout)
