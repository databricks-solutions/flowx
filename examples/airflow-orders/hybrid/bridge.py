"""Runs the deployed orders parent through Airflow's Databricks provider."""

import argparse
import os
from datetime import date

from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator
from airflow.sdk import DAG, Param

with DAG(
    dag_id="orders_bridge",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={
        "business_date": Param(type="string", format="date"),
        "run_full_validation": Param("true", enum=["true", "false"]),
    },
) as orders_bridge:
    run_orders = DatabricksRunNowOperator(
        task_id="run_orders",
        databricks_conn_id="orders_demo",
        job_id=int(os.environ["ORDERS_JOB_ID"]),
        job_parameters={
            "business_date": "{{ params.business_date }}",
            "run_full_validation": "{{ params.run_full_validation }}",
        },
        idempotency_token="orders-{{ run_id }}",
        wait_for_termination=True,
        deferrable=False,
        polling_period_seconds=10,
        retries=0,
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("business_date", type=date.fromisoformat)
    parser.add_argument("--validation", choices=("true", "false"), default="true")
    arguments = parser.parse_args()
    result = orders_bridge.test(
        run_conf={"business_date": str(arguments.business_date), "run_full_validation": arguments.validation}
    )
    print(f"Airflow {result.run_id} finished with {result.state}")
    if result.state != "success":
        raise SystemExit(1)
