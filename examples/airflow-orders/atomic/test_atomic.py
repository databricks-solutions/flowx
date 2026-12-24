"""Check the business key and publication SQL offline. Delta conflict behavior needs a live workspace."""

import json
import re
from pathlib import Path
from types import SimpleNamespace

import duckdb
import pytest
import yaml
from prepare_atomic import build
from publication import DATES, location, payload, publish

ROOT = "/Volumes/main/orders_atomic_test/batches"
FIRST, SECOND = DATES


class LocalSession:
    """Adapt Spark parameter markers and result rows for the local DuckDB check."""

    def __init__(self):
        self.database = duckdb.connect()
        self.database.execute(
            """CREATE TABLE orders(business_date DATE, expected VARCHAR, payload VARCHAR,
               publisher VARCHAR, attempt VARCHAR, published_at TIMESTAMP)"""
        )
        self.database.execute(
            "INSERT INTO orders (business_date,expected) VALUES (?, 'original'), (?, 'neighbor')", [FIRST, SECOND]
        )

    def sql(self, statement, args):
        result = self.database.execute(re.sub(r":(\w+)", r"$\1", statement), args)
        fields = [description[0] for description in result.description]
        rows = [SimpleNamespace(**dict(zip(fields, row, strict=True))) for row in result.fetchall()]
        return SimpleNamespace(collect=lambda: rows)

    def snapshot(self):
        return self.database.execute("SELECT * FROM orders ORDER BY business_date").fetchall()


def test_commit_survives_lost_response_replay_and_conflict():
    session = LocalSession()
    publish(session, "orders", SECOND, "neighbor", "10", "11")
    neighbor = session.snapshot()[1]
    assert publish(session, "orders", FIRST, "original", "20", "21")["published_now"]
    original = session.snapshot()
    for run, attempt in (("20", "22"), ("30", "31")):
        assert publish(session, "orders", FIRST, "original", run, attempt) == {
            "business_date": FIRST,
            "publisher": "20",
            "published_now": False,
        }
    with pytest.raises(ValueError, match="Conflicting"):
        publish(session, "orders", FIRST, "changed", "40", "41")
    assert session.snapshot() == original
    assert original[1] == neighbor


def test_unknown_and_mismatched_batches_do_not_claim_a_date():
    session = LocalSession()
    original = session.snapshot()
    with pytest.raises(ValueError, match="manifest"):
        publish(session, "orders", "2026-12-03", "missing", "1", "2")
    with pytest.raises(ValueError, match="Conflicting"):
        publish(session, "orders", FIRST, "changed", "1", "2")
    assert session.snapshot() == original


def test_canonical_rows_distinguish_swapped_amounts(tmp_path):
    source = Path(__file__).resolve().parents[1] / "fixtures" / FIRST
    (tmp_path / "close.json").write_bytes((source / "close.json").read_bytes())
    silver = tmp_path / "silver.json"
    rows = json.loads((source / "orders.json").read_text())
    silver.write_text(json.dumps(rows))
    with pytest.raises(ValueError, match="duplicate"):
        payload(tmp_path, FIRST)
    rows = rows[:2]
    silver.write_text(json.dumps(rows))
    original = payload(tmp_path, FIRST)
    silver.write_text(json.dumps(rows[::-1]))
    assert payload(tmp_path, FIRST) == original
    rows[0]["cents"], rows[1]["cents"] = rows[1]["cents"], rows[0]["cents"]
    silver.write_text(json.dumps(rows))
    assert payload(tmp_path, FIRST) != original
    rows[0]["business_date"] = SECOND
    silver.write_text(json.dumps(rows))
    with pytest.raises(ValueError, match="mixed-date"):
        payload(tmp_path, FIRST)


@pytest.mark.parametrize("root", ["/Volumes/main/default/batches", ROOT + "/extra", "/tmp/demo"])
def test_reject_unrelated_roots(root):
    with pytest.raises(ValueError):
        location(root)


def test_only_the_two_queued_children_are_reused(tmp_path):
    generated = tmp_path / "generated"
    resources = generated / "resources"
    resources.mkdir(parents=True)
    for child in ("ingest_orders", "transform_orders"):
        (generated / "src" / child).mkdir(parents=True)
        job = {"max_concurrent_runs": 1, "queue": {"enabled": True}}
        (resources / f"{child}.yml").write_text(yaml.safe_dump({"resources": {"jobs": {child: job}}}))
    build(generated, tmp_path / "reviewed", ROOT)
    jobs = yaml.safe_load((tmp_path / "reviewed/resources/orders.yml").read_text())["resources"]["jobs"]
    assert set(jobs) == {"seed", "inspect_orders", "atomic_orders", "ingest_orders", "transform_orders"}
    parent = jobs["atomic_orders"]
    assert parent["max_concurrent_runs"] == 3
    assert all(job["queue"]["enabled"] for job in jobs.values())
    assert all(not {"schedule", "trigger", "triggers", "continuous"}.intersection(job) for job in jobs.values())
    for child in parent["tasks"][1:3]:
        assert child["run_job_task"]["job_parameters"]["root"] == ROOT + "/runs/{{job.run_id}}"
    assert parent["tasks"][-1]["max_retries"] == 2


def test_verifier_rejects_submission_drift_before_reading_workspace():
    from verify import check_receipts

    with pytest.raises(ValueError, match="second run"):
        check_receipts({"first": 1, "retry": 2})
    with pytest.raises(ValueError, match="intentional replay"):
        check_receipts({"first": 1, "retry": 1, "duplicate": 1})


def test_verifier_rejects_setup_failure(monkeypatch):
    import verify

    receipts = {"first": 1, "retry": 1, "duplicate": 2}
    monkeypatch.setattr(verify, "jobs", lambda *_: {"state": {"result_state": "FAILED"}})
    with pytest.raises(ValueError, match="Expected SUCCESS for first"):
        verify.check_receipts(receipts)
