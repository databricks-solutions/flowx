"""Tests that generated notebooks publish the task values downstream tasks reference."""

from __future__ import annotations

import json
import sys
import types
from typing import Any
from unittest.mock import MagicMock

import pytest

from flowx.models.ir import CopyActivity, NotebookActivity, WebActivity
from flowx.preparer.activity_preparers import notebook as notebook_preparer
from flowx.preparer.code_generator import _rows_copied_snippet, generate_copy_notebook, generate_web_activity_notebook


def _base(name: str, task_key: str) -> dict[str, Any]:
    return {
        "name": name,
        "task_key": task_key,
        "description": None,
        "timeout_seconds": None,
        "max_retries": None,
        "min_retry_interval_millis": None,
        "depends_on": None,
        "cluster": None,
    }


class _FakeDbutils:
    def __init__(self, run_output: str = "") -> None:
        self.published: dict[str, Any] = {}
        self.widgets = MagicMock()
        self.widgets.get.side_effect = lambda name: {"notebook_path": "/Shared/x"}.get(name, "")
        self.widgets.getAll.return_value = {}
        self.notebook = MagicMock()
        self.notebook.run.return_value = run_output
        self.jobs = MagicMock()
        self.jobs.taskValues.set.side_effect = lambda key, value: self.published.__setitem__(key, value)
        self.secrets = MagicMock()


def _run(source: str, **namespace: Any) -> None:
    code = "\n".join(line for line in source.splitlines() if not line.startswith(("# MAGIC", "# COMMAND")))
    exec(compile(code, "<notebook>", "exec"), namespace)


def _web_published(monkeypatch: pytest.MonkeyPatch, response_json: Any) -> dict[str, Any]:
    response = MagicMock(status_code=200)
    response.json.return_value = response_json
    fake_requests = types.SimpleNamespace(request=lambda *a, **k: response, get=lambda *a, **k: response)
    monkeypatch.setitem(sys.modules, "requests", fake_requests)
    activity = WebActivity(**_base("Call", "call"), url="https://api.example.com", method="GET")
    dbutils = _FakeDbutils()
    _run(generate_web_activity_notebook(activity), dbutils=dbutils)
    return dbutils.published


class TestWebPublishesTaskValues:
    def test_emits_publish_calls(self):
        activity = WebActivity(**_base("Call", "call"), url="https://api.example.com", method="GET")
        content = generate_web_activity_notebook(activity)
        assert 'publish_task_value("result", json.dumps(result))' in content
        assert 'publish_task_value("statusCode", response.status_code)' in content
        assert "publish_task_value(key, value)" in content

    def test_publishes_top_level_keys_result_and_status_code(self, monkeypatch):
        published = _web_published(monkeypatch, {"id": 7, "items": [1, 2]})
        assert published["id"] == 7
        assert published["items"] == [1, 2]
        assert json.loads(published["result"]) == {"id": 7, "items": [1, 2]}
        assert published["statusCode"] == 200

    def test_list_response_publishes_result_only(self, monkeypatch):
        published = _web_published(monkeypatch, [1, 2])
        assert set(published) == {"result", "statusCode"}

    def test_reserved_keys_win_over_response_keys(self, monkeypatch):
        published = _web_published(monkeypatch, {"statusCode": "from-body", "result": "from-body"})
        assert published["statusCode"] == 200
        assert json.loads(published["result"]) == {"statusCode": "from-body", "result": "from-body"}

    def test_oversized_value_is_skipped(self, monkeypatch):
        published = _web_published(monkeypatch, {"big": "x" * 50000, "small": 1})
        assert "big" not in published
        assert "result" not in published
        assert published["small"] == 1


class TestDispatchStubPublishesTaskValues:
    @staticmethod
    def _published(run_output: str) -> dict[str, Any]:
        activity = NotebookActivity(
            **_base("Dispatch", "dispatch"),
            notebook_path="",
            notebook_path_unresolved=True,
            notebook_path_expression="@x",
            base_parameters={},
        )
        content = notebook_preparer._dispatch_stub_notebook(activity, "dispatch.py")
        dbutils = _FakeDbutils(run_output)
        _run(content, dbutils=dbutils)
        return dbutils.published

    def test_emits_publish_calls(self):
        activity = NotebookActivity(
            **_base("Dispatch", "dispatch"),
            notebook_path="",
            notebook_path_unresolved=True,
            notebook_path_expression="@x",
            base_parameters={},
        )
        content = notebook_preparer._dispatch_stub_notebook(activity, "dispatch.py")
        assert "run_output = dbutils.notebook.run(" in content
        assert "publish_task_value('runOutput', run_output)" in content

    def test_json_object_publishes_run_output_and_keys(self):
        published = self._published('{"rows": 3, "name": "a"}')
        assert published == {"runOutput": '{"rows": 3, "name": "a"}', "rows": 3, "name": "a"}

    def test_plain_text_publishes_run_output_only(self):
        assert self._published("done") == {"runOutput": "done"}

    def test_json_array_publishes_run_output_only(self):
        assert self._published("[1, 2]") == {"runOutput": "[1, 2]"}


class TestCopyPublishesRowsCopied:
    @staticmethod
    def _copy(source_type: str, sink_format: str | None = None, **properties: Any) -> CopyActivity:
        return CopyActivity(
            **_base("Copy", "copy_it"),
            source_type=source_type,
            sink_type="DeltaSink",
            sink_format=sink_format,
            source_properties=properties or {"path": "/mnt/raw"},
            sink_properties={"table": "main.bronze.t"},
        )

    @pytest.mark.parametrize("source_type", ["AzureSqlSource", "RestSource", "UnknownSource"])
    def test_delta_sink_reads_rows_from_delta_history(self, source_type):
        content = generate_copy_notebook(self._copy(source_type, sink_format="delta"))
        assert "DESCRIBE HISTORY {target_table} LIMIT 1" in content
        assert 'dbutils.jobs.taskValues.set(key="rowsCopied"' in content

    def test_auto_loader_sums_stream_progress(self):
        content = generate_copy_notebook(self._copy("DelimitedTextSource"))
        assert "query.awaitTermination()" in content
        assert 'sum(progress["numInputRows"] for progress in query.recentProgress)' in content
        assert 'dbutils.jobs.taskValues.set(key="rowsCopied", value=rows_copied)' in content

    def test_file_sink_publishes_nothing(self):
        content = generate_copy_notebook(self._copy("AzureSqlSource", sink_format="parquet", sqlReaderQuery="select 1"))
        assert "rowsCopied" not in content

    def test_snippet_publishes_numeric_row_count(self):
        dbutils = _FakeDbutils()
        spark = MagicMock()
        spark.sql.return_value.first.return_value = {"operationMetrics": {"numOutputRows": "42"}}
        _run(_rows_copied_snippet(self._copy("AzureSqlSource")), dbutils=dbutils, spark=spark, target_table="t")
        assert dbutils.published == {"rowsCopied": 42}

    def test_snippet_skips_when_history_has_no_row_metric(self):
        dbutils = _FakeDbutils()
        spark = MagicMock()
        spark.sql.return_value.first.return_value = {"operationMetrics": {}}
        _run(_rows_copied_snippet(self._copy("AzureSqlSource")), dbutils=dbutils, spark=spark, target_table="t")
        assert dbutils.published == {}
