#!/usr/bin/env bash
set -euo pipefail

example="$(cd "$(dirname "$0")" && pwd)"
repository="$(cd "$example/../.." && pwd)"
runner="${UV_BIN:-$(command -v uv)}"
work="$(mktemp -d "${TMPDIR:-/tmp}/airflow-orders.XXXXXXXX")"
echo "Local artifacts: $work"
cd "$work"
export PYTHONDONTWRITEBYTECODE=1
unset PYTHONOPTIMIZE
export AIRFLOW_CONFIG="$work/airflow/airflow.cfg"
export AIRFLOW_HOME="$work/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$example/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="sqlite:///$work/airflow/airflow.db"
export AIRFLOW__CORE__UNIT_TEST_MODE=True
export AIRFLOW__CORE__DAG_RUN_CONF_OVERRIDES_PARAMS=True
mkdir -p "$AIRFLOW_HOME"
unset AIRFLOW__CORE__EXECUTOR

run_flowx() {
    "$runner" run --no-project --python 3.12 --with-editable "$repository" python -m flowx.adapter "$@"
}

run_airflow() {
    "$runner" run --no-project --python 3.12 --with apache-airflow-core==3.1.5 \
        --with apache-airflow-providers-standard==1.10.1 "$@"
}

for phase in discover convert; do
    run_flowx "$phase" --source airflow --airflow-source-path "$example/dags" --output-dir "$work/orders"
done
cp -R orders/.work evidence
run_flowx package --report "$work/orders/.work/translation_report.json" --output-dir "$work/orders"
cp -R orders reviewed
cp "$example/reviewed/resources/daily_orders.yml" reviewed/resources/
databricks bundle schema >schema.json
"$runner" run --no-project --python 3.12 --with check-jsonschema check-jsonschema \
    --schemafile schema.json reviewed/databricks.yml reviewed/resources/*.yml
cp -R "$example/fixtures" baseline
cp -R "$example/fixtures" shadow
run_airflow airflow db migrate >airflow.log 2>&1
run_airflow python "$example/baseline.py" >>airflow.log 2>&1 || { tail -30 airflow.log; exit 1; }
"$runner" run --no-project --python 3.12 --with pyyaml python "$example/compare.py"
"$runner" run --no-project --python 3.12 --with duckdb==1.4.3 python "$example/reconcile.py"
