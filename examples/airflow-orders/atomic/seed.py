# Databricks notebook source
from publication import DATES, location, payload

root, table = location(dbutils.widgets.get("root"))
manifest = [(day, payload(root / "baseline" / day, day)) for day in DATES]
spark.createDataFrame(manifest, "day STRING, expected STRING").createOrReplaceTempView("orders_manifest")
spark.sql(
    f"""CREATE TABLE {table} USING DELTA AS
        SELECT CAST(day AS DATE) AS business_date, expected,
               CAST(NULL AS STRING) AS payload, CAST(NULL AS STRING) AS publisher,
               CAST(NULL AS STRING) AS attempt, CAST(NULL AS TIMESTAMP) AS published_at
        FROM orders_manifest"""
).collect()
