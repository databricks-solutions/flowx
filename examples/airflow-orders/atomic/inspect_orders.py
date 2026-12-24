# Databricks notebook source
import json

from publication import DATES, location

root, table = location(dbutils.widgets.get("root"))
rows = spark.sql(
    f"""SELECT CAST(business_date AS STRING) AS business_date, publisher, attempt,
               CAST(published_at AS STRING) AS published_at, payload, expected
        FROM {table} ORDER BY business_date"""
).collect()
if [row.business_date for row in rows] != list(DATES) or any(
    not row.publisher or row.payload != row.expected for row in rows
):
    raise ValueError("Missing or mismatched publication")
history = spark.sql(f"DESCRIBE HISTORY {table}").collect()
updates = [
    {"version": row.version, "rows": int(row.operationMetrics["numUpdatedRows"])}
    for row in history
    if row.operation == "UPDATE"
]
if sum(change["rows"] for change in updates) != len(DATES):
    raise ValueError("Expected one affected row per date across all updates")
dbutils.notebook.exit(json.dumps({"rows": [row.asDict() for row in rows], "updates": updates}))
