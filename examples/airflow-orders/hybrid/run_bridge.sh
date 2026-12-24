#!/usr/bin/env bash
set -euo pipefail

: "${ORDERS_JOB_ID:?Set the ID of the deployed daily_orders job}"
: "${AIRFLOW_CONN_ORDERS_DEMO:?Provide the orders_demo connection through the environment}"
example="$(cd "$(dirname "$0")" && pwd)"
runner="${UV_BIN:-$(command -v uv)}"
work="$(mktemp -d "${TMPDIR:-/tmp}/orders-bridge.XXXXXXXX")"
echo "Airflow test directory: $work"
cd "$work"
export AIRFLOW_HOME="$work/airflow"
export AIRFLOW_CONFIG="$AIRFLOW_HOME/airflow.cfg"
export AIRFLOW__CORE__DAGS_FOLDER="$example"
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$AIRFLOW_HOME/airflow.db"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__UNIT_TEST_MODE=True
export AIRFLOW__CORE__DAG_RUN_CONF_OVERRIDES_PARAMS=True
export PYTHONDONTWRITEBYTECODE=1
unset AIRFLOW__CORE__EXECUTOR
mkdir -p "$AIRFLOW_HOME"

run_orders_airflow() {
    "$runner" run --no-project --python 3.12 --with apache-airflow-core==3.1.5 \
        --with apache-airflow-providers-standard==1.10.1 \
        --with apache-airflow-providers-databricks==7.26.0 "$@"
}

run_orders_airflow airflow db migrate >"$work/migrate.log" 2>&1
run_orders_airflow python "$example/bridge.py" "$@"
