"""Processes one closed UTC business date at a time using a shared filesystem."""

import json
from datetime import date
from pathlib import Path

from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG


def batch_directory(root, business_date):
    if not Path(root).is_absolute():
        raise ValueError("Expected an absolute path to an isolated batch root")
    if date.fromisoformat(business_date).isoformat() != business_date:
        raise ValueError("Expected an ISO business date")
    return Path(root) / business_date


def ingest(root, business_date, **_context):
    directory = batch_directory(root, business_date)
    rows = json.loads((directory / "orders.json").read_text())
    if not rows or any(row["business_date"] != business_date for row in rows):
        raise ValueError("Expected a nonempty batch for the requested date")
    (directory / "bronze.json").write_text(json.dumps(rows))


def transform(root, business_date):
    directory = batch_directory(root, business_date)
    orders = {}
    for row in json.loads((directory / "bronze.json").read_text()):
        order_id = row["order_id"]
        if not isinstance(order_id, str) or not order_id or type(row["cents"]) is not int or row["cents"] < 0:
            raise ValueError("Invalid order")
        if order_id in orders and orders[order_id] != row:
            raise ValueError("Conflicting duplicate order")
        orders[order_id] = row
    (directory / "silver.json").write_text(json.dumps([orders[key] for key in sorted(orders)]))


def publish(root, business_date):
    directory = batch_directory(root, business_date)
    rows = json.loads((directory / "silver.json").read_text())
    summary = {
        "business_date": business_date,
        "order_count": len(rows),
        "total_cents": sum(row["cents"] for row in rows),
    }
    if summary != json.loads((directory / "close.json").read_text()):
        raise ValueError("Batch differs from the upstream close")
    (directory / "gold.json").write_text(json.dumps(summary, sort_keys=True))


with DAG(
    dag_id="ingest_orders",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"root": "", "business_date": ""},
) as ingest_orders:
    read_orders = PythonOperator(
        task_id="read_orders",
        python_callable=ingest,
        op_kwargs={"root": "{{ params.root }}", "business_date": "{{ params.business_date }}"},
        retries=1,
    )

with DAG(
    dag_id="transform_orders",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"root": "", "business_date": ""},
) as transform_orders:
    clean_orders = PythonOperator(
        task_id="clean_orders",
        python_callable=transform,
        op_kwargs={"root": "{{ params.root }}", "business_date": "{{ params.business_date }}"},
    )

with DAG(
    dag_id="publish_orders",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    params={"root": "", "business_date": ""},
) as publish_orders:
    close_orders = PythonOperator(
        task_id="close_orders",
        python_callable=publish,
        op_kwargs={"root": "{{ params.root }}", "business_date": "{{ params.business_date }}"},
    )
