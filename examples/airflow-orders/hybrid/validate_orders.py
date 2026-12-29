# Databricks notebook source
import json
from collections import Counter
from datetime import date
from pathlib import Path

root = Path(dbutils.widgets.get("root"))
day = date.fromisoformat(dbutils.widgets.get("business_date")).isoformat()


def orders(directory):
    rows = json.loads((directory / day / "silver.json").read_text())
    if not rows or any(row["business_date"] != day for row in rows):
        raise ValueError(f"Missing or mixed-date orders for {day}")
    return Counter((row["order_id"], row["cents"]) for row in rows)


if orders(root / "baseline") != orders(root):
    raise ValueError(f"Order keys or amounts differ for {day}")
print(f"Matched order keys and cents for {day}")
