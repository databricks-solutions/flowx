"""Runs generated Python notebooks locally, supplying only the widget interface used by this example."""

import json
import runpy
from pathlib import Path
from types import SimpleNamespace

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
    for step in job("daily_orders")["tasks"]:
        assert step.get("depends_on", []) == previous
        previous = [{"task_key": step["task_key"]}]
        child = step["run_job_task"]
        name = child["job_id"].removeprefix("${resources.jobs.").removesuffix(".id}")
        assert child["job_parameters"] == {key: "{{job.parameters." + key + "}}" for key in parameters}
        definition = job(name)
        assert {item["name"] for item in definition["parameters"]} == parameters.keys()
        assert not {"trigger", "schedule", "continuous"} & definition.keys()
        (task,) = definition["tasks"]
        notebook = task["notebook_task"]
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
    (first / "close.json").write_bytes((BASELINE / FIRST / "close.json").read_bytes())
    run_candidate(FIRST)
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
