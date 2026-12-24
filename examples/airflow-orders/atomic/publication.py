"""Shared contract for the two-date orders publication drill."""

import json
import re
from pathlib import Path

DATES = ("2026-12-01", "2026-12-02")


def location(root):
    match = re.fullmatch(r"/Volumes/([a-z][a-z0-9_]*)/(orders_atomic_[a-z0-9]+)/batches", root)
    if not match:
        raise ValueError("Expected a dedicated orders_atomic volume")
    catalog, schema = match.groups()
    return Path(root), f"{catalog}.{schema}.published_orders"


def payload(directory, day):
    """Compare the complete order set, including cases where totals alone would match."""
    if day not in DATES:
        raise ValueError("Unknown business date")
    orders = json.loads((directory / "silver.json").read_text())
    close = json.loads((directory / "close.json").read_text())
    amounts = {}
    for row in orders:
        key, cents = row["order_id"], row["cents"]
        if not isinstance(key, str) or not key or key in amounts or row["business_date"] != day:
            raise ValueError("Invalid, duplicate or mixed-date order")
        if type(cents) is not int or cents < 0:
            raise ValueError("Invalid cents")
        amounts[key] = cents
    totals = {"business_date": day, "order_count": len(amounts), "total_cents": sum(amounts.values())}
    if not amounts or totals != close:
        raise ValueError("Batch differs from the close")
    return json.dumps({**totals, "orders": amounts}, sort_keys=True, separators=(",", ":"))


def publish(spark, table, day, candidate, run_id, attempt_id):
    """Publish once per seeded date. A retry must agree with the entire committed payload."""
    parameters = {"day": day, "payload": candidate, "run": run_id, "attempt": attempt_id}
    spark.sql(
        f"""UPDATE {table}
            SET payload = :payload, publisher = :run, attempt = :attempt, published_at = CURRENT_TIMESTAMP
            WHERE business_date = CAST(:day AS DATE) AND publisher IS NULL AND expected = :payload""",
        args=parameters,
    ).collect()
    rows = spark.sql(
        f"""SELECT expected, payload, publisher, attempt FROM {table}
            WHERE business_date = CAST(:day AS DATE)""",
        args={"day": day},
    ).collect()
    if len(rows) != 1:
        raise ValueError("Expected exactly one manifest row for this date")
    result = rows[0]
    if candidate != result.expected or candidate != result.payload or not result.publisher:
        raise ValueError("Conflicting order payload for the requested date")
    return {"business_date": day, "publisher": result.publisher, "published_now": result.attempt == attempt_id}
