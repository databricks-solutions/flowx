# Databricks notebook source
import json
import re
from datetime import date
from pathlib import Path

root = Path(dbutils.widgets.get("root"))
day = date.fromisoformat(dbutils.widgets.get("business_date"))
location = re.fullmatch(r"/Volumes/([a-z][a-z0-9_]*)/(orders_hybrid_[a-z0-9]+)/batches", str(root))
if not location:
    raise ValueError("Expected a dedicated orders hybrid volume")
catalog, schema = location.groups()
namespace = f"{catalog}.{schema}"
baseline = json.loads((root / "baseline" / str(day) / "gold.json").read_text())
silver = json.loads((root / str(day) / "silver.json").read_text())
close = json.loads((root / str(day) / "close.json").read_text())
if not silver or any(row["business_date"] != str(day) for row in silver):
    raise ValueError(f"Expected nonempty silver for {day}")
shadow = {"business_date": str(day), "order_count": len(silver), "total_cents": sum(row["cents"] for row in silver)}
if shadow != close or baseline["business_date"] != str(day):
    raise ValueError(f"Wrong close or baseline date for {day}")

predicate = f"business_date = DATE '{day}'"
for name, row in (("baseline_daily", baseline), ("shadow_daily", shadow)):
    table = f"{namespace}.{name}"
    frame = spark.createDataFrame(
        [(day, row["order_count"], row["total_cents"])],
        "business_date DATE, order_count BIGINT, total_cents BIGINT",
    )
    frame.write.format("delta").mode("overwrite").option("replaceWhere", predicate).saveAsTable(table)
    spark.table(table).where(predicate).createOrReplaceTempView(name)

spark.createDataFrame([(day,)], "business_date DATE").createOrReplaceTempView("expected_dates")
differences = spark.sql(Path("reconcile.sql").read_text()).take(5)
if differences:
    raise ValueError(f"Daily reconciliation failed for {day}: {differences}")
snapshot = {}
for name in ("baseline_daily", "shadow_daily"):
    rows = spark.table(f"{namespace}.{name}").orderBy("business_date").take(3)
    if len(rows) > 2:
        raise ValueError("Unexpected rows outside the two-date demo")
    snapshot[name] = [row.asDict() for row in rows]
dbutils.notebook.exit(json.dumps(snapshot, default=str))
