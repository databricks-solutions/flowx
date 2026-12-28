"""Runs generated Python notebooks locally, supplying only the widget interface used by this example."""

import json
import runpy
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import yaml

RESOURCES = Path("reviewed/resources")
SHADOW = Path("shadow").resolve()
BASELINE = Path("baseline")
FIRST = "2026-12-01"
SECOND = "2026-12-02"


def job(name):
    return yaml.safe_load((RESOURCES / f"{name}.yml").read_text())["resources"]["jobs"][name]


def run_candidate(business_date):
    assert not {"trigger", "schedule", "continuous"} & job("daily_orders").keys()
    parameters = {"business_date": business_date, "root": str(SHADOW)}
    previous = []
    tasks = job("daily_orders")["tasks"]
    assert [step["task_key"] for step in tasks] == ["wait_for_batch", "ingest", "transform", "publish"]
    for step in tasks:
        assert step.get("depends_on", []) == previous
        previous = [{"task_key": step["task_key"]}]
        if step["task_key"] == "wait_for_batch":
            run_notebook(step["notebook_task"], parameters)
            continue
        child = step["run_job_task"]
        name = child["job_id"].removeprefix("${resources.jobs.").removesuffix(".id}")
        assert child["job_parameters"] == {key: "{{job.parameters." + key + "}}" for key in parameters}
        definition = job(name)
        assert {item["name"] for item in definition["parameters"]} == parameters.keys()
        assert not {"trigger", "schedule", "continuous"} & definition.keys()
        (task,) = definition["tasks"]
        notebook = task["notebook_task"]
        run_notebook(notebook, parameters)


def run_notebook(notebook, parameters):
    widgets = {}
    for key, value in notebook["base_parameters"].items():
        for parameter, replacement in parameters.items():
            value = value.replace("{{job.parameters." + parameter + "}}", replacement)
        widgets[key] = value
    utilities = SimpleNamespace(widgets=SimpleNamespace(get=widgets.__getitem__))
    runpy.run_path(str(RESOURCES / notebook["notebook_path"]), init_globals={"dbutils": utilities})


def read(path):
    return json.loads(path.read_text())


def require_failure(business_date, reason):
    try:
        run_candidate(business_date)
    except ValueError as error:
        if reason not in str(error):
            raise
    else:
        raise AssertionError(f"Expected {reason}")


def check_arrivals():
    batch = SHADOW / FIRST
    close = batch / "close.json"
    orders = batch / "orders.json"
    partial = '{"business_date":'
    for content in (None, partial):
        if content is None:
            close.unlink()
        else:
            close.write_text(content)
        with patch("time.monotonic", side_effect=[0, 3600]):
            try:
                run_candidate(FIRST)
            except TimeoutError as error:
                assert FIRST in str(error)
            else:
                raise AssertionError("A missing or incomplete close must not release the batch")
        assert not (batch / "bronze.json").exists()
    orders.unlink()

    def deliver(delay):
        assert delay == 60 and not (batch / "bronze.json").exists()
        if close.read_text() == partial:
            close.write_bytes((BASELINE / FIRST / "close.json").read_bytes())
        else:
            orders.write_bytes((BASELINE / FIRST / "orders.json").read_bytes())

    with patch("time.sleep", side_effect=deliver) as sleep:
        run_candidate(FIRST)
        assert sleep.call_count == 2
    print("PASS: missing close timed out, partial close retried, late orders released only their own date")


def main():
    inventory = read(Path("orders/metadata/inventory.json"))["pipelines"]
    assert len(inventory) == 3 and all(item["reconciliation_status"] == "verified" for item in inventory)
    first = SHADOW / FIRST
    second = SHADOW / SECOND
    run_candidate(SECOND)
    other_output = (second / "gold.json").read_bytes()
    wrong_date = dict(read(first / "close.json"), business_date=SECOND)
    (first / "close.json").write_text(json.dumps(wrong_date))
    require_failure(FIRST, "upstream close")
    assert not (first / "gold.json").exists()
    check_arrivals()
    original = (first / "gold.json").read_bytes()
    (first / "close.json").write_text(json.dumps(dict(read(first / "close.json"), total_cents=0)))
    require_failure(FIRST, "upstream close")
    assert (first / "gold.json").read_bytes() == original
    (first / "close.json").write_bytes((BASELINE / FIRST / "close.json").read_bytes())
    run_candidate(FIRST)
    assert (first / "gold.json").read_bytes() == original

    orders = read(first / "orders.json")
    (first / "orders.json").write_text(json.dumps(orders + [dict(orders[0], cents=1)]))
    require_failure(FIRST, "Conflicting duplicate")
    assert (first / "gold.json").read_bytes() == original
    (first / "orders.json").write_bytes((second / "orders.json").read_bytes())
    require_failure(FIRST, "requested date")
    (first / "orders.json").write_bytes((BASELINE / FIRST / "orders.json").read_bytes())
    run_candidate(FIRST)
    assert (second / "gold.json").read_bytes() == other_output
    for day in (FIRST, SECOND):
        for layer in ("bronze", "silver", "gold"):
            path = Path(day) / f"{layer}.json"
            assert read(SHADOW / path) == read(BASELINE / path), path
        actual = read(SHADOW / day / "gold.json")
        assert actual == read(BASELINE / day / "close.json")
        print(day, actual)
    print("PASS: source parity, backfill, wrong close, retries, conflicting duplicate and date isolation")


if __name__ == "__main__":
    main()
