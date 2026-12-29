# Databricks notebook source
import json

from publication import DATES, location

root, _ = location(dbutils.widgets.get("root"))
day = dbutils.widgets.get("business_date")
run_id = dbutils.widgets.get("parent_run")
scenario = dbutils.widgets.get("scenario")
if day not in DATES or not run_id.isdecimal() or scenario not in {"race", "replay", "conflict"}:
    raise ValueError("Invalid drill parameters")
source = root / day
destination = root / "runs" / run_id / day
destination.mkdir(parents=True, exist_ok=True)
orders = json.loads((source / "orders.json").read_text())
if scenario == "conflict":
    if day != DATES[0]:
        raise ValueError("The conflicting replay needs the two-order date")
    for order in orders:
        order["cents"] = {"A": 750, "B": 1250}[order["order_id"]]
(destination / "orders.json").write_text(json.dumps(orders))
(destination / "close.json").write_bytes((source / "close.json").read_bytes())
