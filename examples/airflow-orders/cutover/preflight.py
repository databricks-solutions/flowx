"""Compare in-scope DAG IDs from a running Airflow service with a flowx discovery inventory."""

import argparse
import json
from collections import Counter
from pathlib import Path


def check_inventory(deployed, inventory):
    if not isinstance(deployed, list) or not deployed:
        raise ValueError("Supply a nonempty JSON array of deployed DAG records")
    if inventory.get("source") != "airflow":
        raise ValueError("Expected an Airflow discovery inventory")
    pipelines = inventory["pipelines"]
    expected = [row["dag_id"] for row in deployed]
    discovered = [row["name"] for row in pipelines]
    if any(not isinstance(name, str) or not name.strip() for name in expected + discovered):
        raise ValueError("Expected nonempty DAG IDs")
    return {
        "missing_from_export": sorted(set(expected) - set(discovered)),
        "absent_from_service": sorted(set(discovered) - set(expected)),
        "duplicate_ids": sorted(name for name, count in (Counter(expected) | Counter(discovered)).items() if count > 1),
        "needs_review": sorted(
            item["name"]
            for item in pipelines
            if item.get("migration_status") != "included"
            or item.get("ready_to_deploy") is not True
            or any(note["code"] == "dag_id_not_static" for note in item["transformations"])
        ),
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("deployed", type=Path)
    parser.add_argument("inventory", type=Path)
    arguments = parser.parse_args()
    findings = check_inventory(json.loads(arguments.deployed.read_text()), json.loads(arguments.inventory.read_text()))
    print(json.dumps(findings, indent=2))
    raise SystemExit(int(any(findings.values())))
