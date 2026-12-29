"""Runs the source DAGs with Airflow's local test executor in the isolated example directory."""

from pathlib import Path

from dags.orders import ingest_orders, publish_orders, transform_orders


def main():
    root = Path("baseline").resolve()
    for business_date in ["2026-12-02", "2026-12-01"]:
        for workflow in (ingest_orders, transform_orders, publish_orders):
            run = workflow.test(run_conf={"root": str(root), "business_date": business_date})
            if run.state != "success":
                raise RuntimeError(f"{workflow.dag_id} failed on {business_date}")


if __name__ == "__main__":
    main()
