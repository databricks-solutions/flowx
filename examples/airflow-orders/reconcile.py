"""Checks the same multiset comparison used with scoped views in Databricks SQL."""

import json
from pathlib import Path

import duckdb


def main():
    comparison = Path(__file__).with_name("sql").joinpath("reconcile.sql").read_text()
    with duckdb.connect(":memory:") as connection:
        connection.execute("CREATE TABLE expected_dates (business_date DATE)")
        for day in sorted(Path(__file__).with_name("fixtures").glob("????-??-??")):
            connection.execute("INSERT INTO expected_dates VALUES (?)", [day.name])
        for source in ("baseline", "shadow"):
            connection.execute(
                f"CREATE TABLE {source}_daily (business_date DATE, order_count BIGINT, total_cents BIGINT)"
            )
            for path in Path(source).glob("*/gold.json"):
                row = json.loads(path.read_text())
                connection.execute(
                    f"INSERT INTO {source}_daily VALUES (?, ?, ?)",
                    [row["business_date"], row["order_count"], row["total_cents"]],
                )
        differences = connection.execute(comparison).fetchall()
        if differences:
            raise ValueError(differences)
        connection.execute("INSERT INTO shadow_daily SELECT * FROM shadow_daily WHERE business_date = '2026-12-01'")
        assert [row[0] for row in connection.execute(comparison).fetchall()] == ["unexpected_in_shadow"]
        connection.execute("DELETE FROM shadow_daily WHERE business_date = '2026-12-01'")
        assert [row[0] for row in connection.execute(comparison).fetchall()] == ["missing_in_shadow"]
        connection.execute("DELETE FROM baseline_daily WHERE business_date = '2026-12-01'")
        assert [row[0] for row in connection.execute(comparison).fetchall()] == ["invalid_baseline_count"]
        connection.execute("DELETE FROM expected_dates")
        assert {row[0] for row in connection.execute(comparison).fetchall()} == {
            "empty_manifest",
            "invalid_baseline_count",
        }
    print("PASS: bidirectional SQL, duplicate row, missing row and date absent on both sides")


if __name__ == "__main__":
    main()
