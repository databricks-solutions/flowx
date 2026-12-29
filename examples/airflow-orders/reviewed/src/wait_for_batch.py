# Databricks notebook source
import json
import time
from datetime import date
from pathlib import Path

root = Path(dbutils.widgets.get("root"))
business_date = dbutils.widgets.get("business_date")
if not root.is_absolute() or date.fromisoformat(business_date).isoformat() != business_date:
    raise ValueError("Expected an absolute batch root and ISO business date")

batch = root / business_date
deadline = time.monotonic() + 3600
while True:
    try:
        close = json.loads((batch / "close.json").read_text())
        if close.get("business_date") != business_date:
            raise ValueError("Wrong business date in upstream close")
        (batch / "orders.json").stat()
        break
    except (FileNotFoundError, json.JSONDecodeError) as error:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError(f"Orders or close record not ready for {business_date}") from error
        time.sleep(min(60, remaining))
