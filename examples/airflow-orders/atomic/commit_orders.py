# Databricks notebook source
import json
import time

from publication import DATES, location, payload, publish

root, table = location(dbutils.widgets.get("root"))
day = dbutils.widgets.get("business_date")
run_id = dbutils.widgets.get("parent_run")
attempt_id = dbutils.widgets.get("task_run")
scenario = dbutils.widgets.get("scenario")
if not run_id.isdecimal() or not attempt_id.isdecimal():
    raise ValueError("Expected numeric run IDs")
candidate = payload(root / "runs" / run_id / day, day)

if scenario == "race":
    ready = root / "ready"
    ready.mkdir(exist_ok=True)
    (ready / run_id).write_text(day)
    deadline = time.monotonic() + 240
    while len(list(ready.iterdir())) < 3:
        if time.monotonic() >= deadline:
            raise TimeoutError("Expected three distinct parent runs at the publication step")
        time.sleep(2)

result = publish(spark, table, day, candidate, run_id, attempt_id)
if scenario == "race" and day == DATES[0] and result["published_now"]:
    raise RuntimeError("Injected failure after the Delta commit")
dbutils.notebook.exit(json.dumps(result))
