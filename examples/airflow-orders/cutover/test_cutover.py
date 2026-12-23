"""Exercise source drift, the one-shot schedule and the rollback checks without credentials."""

import json
from datetime import UTC, datetime, timedelta

import handoff
import pytest
from preflight import check_inventory

NOW = datetime(2026, 12, 31, 23, 59, tzinfo=UTC)
DAY = "2026-12-01"


def test_preflight_detects_drift_even_if_discovery_found_dags():
    deployed = [{"dag_id": "orders"}, {"dag_id": "daily_close"}]
    orders = {"name": "orders", "migration_status": "included", "ready_to_deploy": True, "transformations": []}
    inventory = {
        "source": "airflow",
        "pipelines": [orders, orders, {**orders, "name": "old", "ready_to_deploy": False}],
    }
    assert check_inventory(deployed, inventory) == {
        "missing_from_export": ["daily_close"],
        "absent_from_service": ["old"],
        "duplicate_ids": ["orders"],
        "needs_review": ["old"],
    }
    inventory["pipelines"] = [orders]
    assert not any(check_inventory(deployed[:1], inventory).values())
    orders["transformations"].append({"code": "dag_id_not_static"})
    assert check_inventory(deployed[:1], inventory)["needs_review"] == ["orders"]


def test_empty_inventory_cannot_establish_parity():
    with pytest.raises(ValueError):
        check_inventory([], {"source": "airflow", "pipelines": []})


@pytest.fixture
def parent():
    return {"parameters": [{"name": "business_date", "default": ""}]}


def test_one_shot_schedule_rolls_over_to_the_next_year_then_removes_the_date(parent):
    handoff.change("stage", parent, [DAY], NOW)
    assert parent["schedule"] == {
        "quartz_cron_expression": "0 1 0 1 1 ? 2027",
        "timezone_id": "UTC",
        "pause_status": "PAUSED",
    }
    assert parent["parameters"][0]["default"] == DAY
    handoff.change("enable", parent, [DAY], NOW)
    assert parent["schedule"]["pause_status"] == "UNPAUSED"
    handoff.change("pause", parent, [], NOW)
    assert parent["schedule"]["pause_status"] == "PAUSED"
    handoff.change("remove", parent, [DAY], NOW)
    assert "schedule" not in parent and parent["parameters"][0]["default"] == ""


@pytest.mark.parametrize("pending", [[], [DAY, "2026-12-02"]])
def test_requires_one_unpublished_date(parent, pending):
    with pytest.raises(ValueError):
        handoff.change("stage", parent, pending, NOW)


def test_refuse_late_or_duplicate_activation(parent):
    handoff.change("stage", parent, [DAY], NOW)
    for pending, now in [([], NOW), ([DAY], NOW + timedelta(minutes=3))]:
        with pytest.raises(ValueError):
            handoff.change("enable", parent, pending, now)
    assert parent["schedule"]["pause_status"] == "PAUSED"


def test_find_hole_before_latest_commit_and_reject_corrupt_gold(monkeypatch):
    gold = json.loads((handoff.FIXTURES / "2026-12-02/close.json").read_text())

    def read_cli(group, command, folder):
        if command == "cat":
            return gold
        files = ["orders.json", "close.json"]
        if folder.endswith("2026-12-02"):
            files.append("gold.json")
        return [{"name": name} for name in files]

    monkeypatch.setattr(handoff, "read_cli", read_cli)
    assert handoff.pending_dates("/example") == [DAY]
    gold["total_cents"] += 1
    with pytest.raises(ValueError, match="Conflicting"):
        handoff.pending_dates("/example")


@pytest.mark.parametrize("problem", ["queued child", "second trigger", "active schedule", "drift", "none"])
def test_stop_before_handoff_when_another_writer_can_run(monkeypatch, parent, problem):
    schema = "orders_hybrid_test"
    jobs = {key: {"id": key} for key in handoff.JOBS}
    if problem == "active schedule":
        parent["schedule"] = {"pause_status": "UNPAUSED"}

    def read_cli(group, command, key, *arguments):
        if group == "bundle":
            return {"resources": {"jobs": jobs}}
        if command == "list-runs":
            return [{"run_id": 1}] if arguments[0] == "publish_orders" and problem == "queued child" else []
        settings = {"name": f"[dev person] {schema}_{key}"}
        if key == "daily_orders":
            settings.update(parent)
            if problem == "drift":
                settings["schedule"] = {"pause_status": "PAUSED"}
        if key == "ingest_orders" and problem == "second trigger":
            settings["triggers"] = [{"pause_status": "UNPAUSED"}]
        return {"settings": settings}

    monkeypatch.setattr(handoff, "read_cli", read_cli)
    if problem == "none":
        handoff.check_deployment(schema, parent)
    else:
        with pytest.raises(ValueError):
            handoff.check_deployment(schema, parent)
