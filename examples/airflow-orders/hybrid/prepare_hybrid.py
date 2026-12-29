"""Creates a development-only copy of the reviewed orders bundle with validation and Delta tasks."""

import argparse
import re
import shutil
from pathlib import Path

import yaml

HERE = Path(__file__).resolve().parent


def build(reviewed: Path, destination: Path, catalog: str, schema: str):
    if not re.fullmatch(r"[a-z][a-z0-9_]*", catalog) or not re.fullmatch(r"orders_hybrid_[a-z0-9]+", schema):
        raise ValueError("Use a simple catalog name and a fresh orders_hybrid_<suffix> schema")
    destination.mkdir()
    shutil.copytree(reviewed / "src", destination / "src")
    resources = destination / "resources"
    resources.mkdir()
    settings = yaml.safe_load((reviewed / "databricks.yml").read_text())
    settings["bundle"]["name"] = schema
    settings["targets"] = {"dev": {"mode": "development"}}
    settings.get("variables", {}).pop("flowx_deployment_root", None)
    (destination / "databricks.yml").write_text(yaml.safe_dump(settings, sort_keys=False))
    for key in ("daily_orders", "ingest_orders", "transform_orders", "publish_orders"):
        filename = f"{key}.yml"
        definition = yaml.safe_load((reviewed / "resources" / filename).read_text())
        job = definition["resources"]["jobs"][key]
        forbidden = {"trigger", "triggers", "schedule", "continuous", "email_notifications", "webhook_notifications"}
        if forbidden.intersection(job):
            raise ValueError(f"Unexpected trigger or notification on {key}")
        job["name"] = f"{schema}_{key}"
        if key == "daily_orders":
            add_validation(job, catalog, schema)
        (resources / filename).write_text(yaml.safe_dump(definition, sort_keys=False))
    for name in ("validate_orders.py", "skip_full_validation.py", "reconcile_delta.py"):
        shutil.copyfile(HERE / name, destination / "src" / name)
    shutil.copyfile(HERE.parent / "sql/reconcile.sql", destination / "src/reconcile.sql")


def add_validation(job, catalog, schema):
    tasks = job["tasks"]
    if [task["task_key"] for task in tasks] != ["wait_for_batch", "ingest", "transform", "publish"]:
        raise ValueError("Expected the reviewed four-task orders parent")
    job["parameters"] = [
        {"name": "business_date", "default": ""},
        {"name": "run_full_validation", "default": "true"},
    ]
    root = f"/Volumes/{catalog}/{schema}/batches"
    for task in tasks:
        if "run_job_task" in task:
            task["run_job_task"]["job_parameters"]["root"] = root
        else:
            task["notebook_task"]["base_parameters"]["root"] = root
    checks = yaml.safe_load((HERE / "checks.yml").read_text())
    for task in checks:
        if "notebook_task" in task:
            task["notebook_task"]["base_parameters"] = {"root": root}
    tasks[-1]["depends_on"] = [{"task_key": "reconcile_delta"}]
    tasks[-1:-1] = checks


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("reviewed", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("catalog")
    parser.add_argument("schema")
    build(**vars(parser.parse_args()))
