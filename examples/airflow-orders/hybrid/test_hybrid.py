"""Exercises the bundle overlay and both validation paths without a workspace."""

import json
import runpy
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from prepare_hybrid import add_validation, build

HERE = Path(__file__).resolve().parent


def test_reviewed_parent_is_scoped_to_the_test_volume():
    resource = HERE.parent / "reviewed/resources/daily_orders.yml"
    job = yaml.safe_load(resource.read_text())["resources"]["jobs"]["daily_orders"]
    add_validation(job, "dev", "orders_hybrid_test")
    assert not {"schedule", "trigger", "triggers", "continuous"}.intersection(job)
    tasks = {task["task_key"]: task for task in job["tasks"]}
    assert tasks["choose_validation"]["depends_on"] == [{"task_key": "transform"}]
    for arm, outcome in (("validate_orders", "true"), ("skip_full_validation", "false")):
        assert tasks[arm]["depends_on"] == [{"task_key": "choose_validation", "outcome": outcome}]
    assert tasks["reconcile_delta"]["run_if"] == "NONE_FAILED"
    assert tasks["reconcile_delta"]["depends_on"] == [
        {"task_key": "validate_orders"},
        {"task_key": "skip_full_validation"},
    ]
    assert tasks["publish"]["depends_on"] == [{"task_key": "reconcile_delta"}]
    for child in ("ingest", "transform", "publish"):
        assert tasks[child]["run_job_task"]["job_parameters"] == {
            "root": "/Volumes/dev/orders_hybrid_test/batches",
            "business_date": "{{job.parameters.business_date}}",
        }


def test_rejects_unrelated_schema(tmp_path):
    with pytest.raises(ValueError, match="orders_hybrid"):
        build(HERE.parent / "reviewed", tmp_path / "demo", "dev", "default")


def run_notebook(name, **parameters):
    widgets = SimpleNamespace(get=parameters.__getitem__, text=lambda *args: None)
    runpy.run_path(str(HERE / name), init_globals={"dbutils": SimpleNamespace(widgets=widgets)})


@pytest.mark.parametrize("value", ["", "False", "0", "true"])
def test_bypass_requires_explicit_false(value):
    run_notebook("skip_full_validation.py", run_full_validation="false")
    with pytest.raises(ValueError):
        run_notebook("skip_full_validation.py", run_full_validation=value)


def test_row_check_catches_swapped_amounts_with_unchanged_total(tmp_path):
    day = "2026-12-01"
    rows = json.loads((HERE.parent / "fixtures" / day / "orders.json").read_text())[:2]
    for root in (tmp_path, tmp_path / "baseline"):
        (root / day).mkdir(parents=True)
        (root / day / "silver.json").write_text(json.dumps(rows))
    run_notebook("validate_orders.py", root=str(tmp_path), business_date=day)
    rows[0]["cents"], rows[1]["cents"] = rows[1]["cents"], rows[0]["cents"]
    (tmp_path / day / "silver.json").write_text(json.dumps(rows))
    with pytest.raises(ValueError, match="keys or amounts"):
        run_notebook("validate_orders.py", root=str(tmp_path), business_date=day)
