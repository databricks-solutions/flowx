"""Check the disposable orders deployment and prepare a local schedule change for review."""

import argparse
import json
import re
import subprocess
from datetime import UTC, datetime, timedelta
from pathlib import Path

import yaml

FIXTURES = Path(__file__).resolve().parents[1] / "fixtures"
JOBS = {"daily_orders", "ingest_orders", "transform_orders", "publish_orders"}
PARENT = Path("resources/daily_orders.yml")
TRIGGERS = {"schedule", "trigger", "triggers", "continuous"}


def read_cli(*arguments):
    output_format = [] if arguments[:2] == ("fs", "cat") else ["-o", "json"]
    output = subprocess.run(["databricks", *arguments, *output_format], check=True, stdout=subprocess.PIPE, text=True)
    return json.loads(output.stdout)


def pending_dates(root):
    """Only a matching gold output counts as published in this two-date demonstration."""
    pending = []
    for close in sorted(FIXTURES.glob("*/close.json")):
        day = close.parent.name
        folder = f"dbfs:{root}/{day}"
        names = {item["name"] for item in read_cli("fs", "ls", folder)}
        if not {"orders.json", "close.json"} <= names:
            raise ValueError(f"Missing inputs for {day}")
        if "gold.json" not in names:
            pending.append(day)
        elif read_cli("fs", "cat", f"{folder}/gold.json") != json.loads(close.read_text()):
            raise ValueError(f"Conflicting publication for {day}. Reconcile it before replay.")
    return pending


def check_deployment(schema, parent):
    """Read back every job, including the children that could outlive a failed parent."""
    jobs = read_cli("bundle", "summary", "-t", "dev")["resources"]["jobs"]
    if set(jobs) != JOBS:
        raise ValueError("Expected only the four hybrid jobs")
    for key, resource in sorted(jobs.items()):
        job_id = str(resource["id"])
        settings = read_cli("jobs", "get", job_id)["settings"]
        if not settings["name"].endswith(f" {schema}_{key}"):
            raise ValueError(f"Unexpected development job for {key}")
        allowed = {"schedule"} if key == "daily_orders" else set()
        if (TRIGGERS - allowed).intersection(settings):
            raise ValueError(f"Unexpected automatic caller on {key}")
        if key == "daily_orders":
            if settings.get("schedule") != parent.get("schedule"):
                raise ValueError("Local and deployed schedules differ")
            if "schedule" in settings and settings["schedule"].get("pause_status") != "PAUSED":
                raise ValueError("Pause the Jobs schedule and deploy before handing off")
            if {p["name"]: p["default"] for p in settings["parameters"]} != {
                p["name"]: p["default"] for p in parent["parameters"]
            }:
                raise ValueError("Local and deployed parameters differ")
        if read_cli("jobs", "list-runs", "--job-id", job_id, "--active-only"):
            raise ValueError(f"Drain queued and active runs of {key} before handing off")


def change(action, parent, pending, now):
    business_date = next(item for item in parent["parameters"] if item["name"] == "business_date")
    if action == "stage":
        if "schedule" in parent or business_date["default"] or len(pending) != 1:
            raise ValueError("Stage from an on-demand job with exactly one unpublished date")
        business_date["default"] = pending[0]
        fire = now + timedelta(minutes=2)
        parent["schedule"] = {
            "quartz_cron_expression": f"{fire.second} {fire.minute} {fire.hour} {fire.day} {fire.month} ? {fire.year}",
            "timezone_id": "UTC",
            "pause_status": "PAUSED",
        }
    elif action == "enable":
        schedule = parent["schedule"]
        fire = datetime.strptime(schedule["quartz_cron_expression"], "%S %M %H %d %m ? %Y").replace(tzinfo=UTC)
        if schedule["timezone_id"] != "UTC" or not now + timedelta(seconds=30) < fire <= now + timedelta(minutes=4):
            raise ValueError("Expected a single UTC firing 30 seconds to four minutes ahead")
        if pending != [business_date["default"]] or schedule["pause_status"] != "PAUSED":
            raise ValueError("Expected a paused schedule for the only unpublished date")
        schedule["pause_status"] = "UNPAUSED"
    elif action == "pause":
        parent["schedule"]["pause_status"] = "PAUSED"
    elif action == "remove":
        del parent["schedule"]
        business_date["default"] = ""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("check", "stage", "enable", "pause", "remove"))
    parser.add_argument(
        "--caller-stopped", action="store_true", help="Confirm all external callers are stopped and drained"
    )
    arguments = parser.parse_args()
    bundle = yaml.safe_load(Path("databricks.yml").read_text())
    schema = bundle["bundle"]["name"]
    if not re.fullmatch(r"orders_hybrid_[a-z0-9]+", schema) or bundle["targets"] != {"dev": {"mode": "development"}}:
        raise ValueError("Run from a disposable hybrid development bundle")
    document = yaml.safe_load(PARENT.read_text())
    parent = document["resources"]["jobs"]["daily_orders"]
    root = parent["tasks"][0]["notebook_task"]["base_parameters"]["root"]
    if not re.fullmatch(rf"/Volumes/[a-z][a-z0-9_]*/{schema}/batches", root):
        raise ValueError("Expected the dedicated hybrid volume")
    pending = []
    if arguments.action != "pause":
        if not arguments.caller_stopped:
            parser.error("Stop and drain external callers before confirming --caller-stopped")
        check_deployment(schema, parent)
        pending = pending_dates(root)
        print(json.dumps({"unpublished": pending, "deployed_schedule": parent.get("schedule")}))
    if arguments.action != "check":
        change(arguments.action, parent, pending, datetime.now(UTC))
        PARENT.write_text(yaml.safe_dump(document, sort_keys=False))
        print(json.dumps({"local_schedule": parent.get("schedule"), "parameters": parent["parameters"]}))


if __name__ == "__main__":
    main()
