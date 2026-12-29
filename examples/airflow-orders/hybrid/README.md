# Can I keep Airflow in charge while I migrate to Lakeflow Jobs?

Yes. Deploy the parent job on demand and call it with [DatabricksRunNowOperator](https://docs.databricks.com/aws/en/jobs/how-to/use-airflow-with-jobs). Resolve the business date once in Airflow, pass it explicitly and wait for the Jobs result. Leave native schedules off until the original caller is paused and active runs have drained.

This optional example extends the [three-DAG comparison](../README.md). The three generated child jobs are unchanged. [prepare_hybrid.py](prepare_hybrid.py) adds a validation branch and a mandatory Delta check to the reviewed parent and fixes its root to a dedicated test volume. [bridge.py](bridge.py) is a separate caller. It is deliberately outside the source DAG directory. The bridge uses a runtime job ID, an Airflow connection and an idempotency token, which require review if you later retire it.

```mermaid
flowchart TD
    A["Airflow DAG.test · run_orders"] --> B["daily_orders · wait for dated close"]
    B --> C["Run Job · ingest then transform"]
    C --> D{"run_full_validation"}
    D -->|true| E["Compare order IDs and cents"]
    D -->|false| F["Verify explicit bypass"]
    E --> G["NONE_FAILED · reconcile Delta"]
    F --> G
    G -->|No discrepancies| H["Run Job · publish"]
    G -->|Mismatch| I["Fail Jobs and the Airflow task"]
```

The [branch](checks.yml) accepts the strings `true` and `false`. An excluded alternative does not block a successful arm. A failed arm blocks the join, and [all excluded dependencies exclude the join](https://docs.databricks.com/aws/en/jobs/run-if). The optional row check catches swapped amounts even when daily totals match. The mandatory [Delta check](reconcile_delta.py) independently aggregates candidate silver, checks the close, writes two date-scoped audit tables with [replaceWhere](https://docs.databricks.com/aws/en/delta/selective-overwrite), and runs the [same reconciliation SQL](../sql/reconcile.sql) against those tables. A discrepancy leaves the audit rows available for inspection. Only a successful check releases the final JSON publisher.

To practice transferring ownership, use the [schedule and rollback drill](../cutover/README.md) after deployment. Select one drill per fresh development bundle so each starts with unpublished dates.

## Reproduce the development test

These commands use real serverless compute and a new managed volume. Use a personal development profile with permission to create a schema, volume, tables and jobs. Use a fresh, simple lowercase schema name and never reuse a production path. Start in the flowx checkout after completing [the local comparison](../run.sh). Set `LOCAL_RUN` to the temporary directory printed by that run, `CATALOG` to a simple lowercase development catalog name, and `DATABRICKS_CONFIG_PROFILE` to the intended CLI profile.

```bash
set -euo pipefail
: "${LOCAL_RUN:?}" "${CATALOG:?}" "${DATABRICKS_CONFIG_PROFILE:?}"
EXAMPLE="$PWD/examples/airflow-orders"
WORK="$(mktemp -d)"
SCHEMA="orders_hybrid_$(date +%s)"
ROOT="/Volumes/$CATALOG/$SCHEMA/batches"
cd "$WORK"
uv run --no-project --with pyyaml python "$EXAMPLE/hybrid/prepare_hybrid.py" "$LOCAL_RUN/reviewed" bundle "$CATALOG" "$SCHEMA"
cd bundle
databricks bundle validate --strict -t dev
databricks schemas create "$SCHEMA" "$CATALOG"
databricks volumes create "$CATALOG" "$SCHEMA" batches MANAGED
databricks fs cp -r "$EXAMPLE/fixtures" "dbfs:$ROOT"
databricks fs cp -r "$LOCAL_RUN/baseline" "dbfs:$ROOT/baseline"
databricks bundle deploy -t dev
ORDERS_JOB_ID="$(databricks bundle summary -t dev -o json | jq -er .resources.jobs.daily_orders.id)"
export ORDERS_JOB_ID
```

Provide the [Airflow connection](https://airflow.apache.org/docs/apache-airflow-providers-databricks/stable/connections/databricks.html) in `AIRFLOW_CONN_ORDERS_DEMO` through your secret manager. It must address the same workspace and have permission to run the parent. Keep credentials outside the bundle and logs. Use a short-lived OAuth credential for the local test. For the local checks alone, run `uv run --no-project --with pytest --with pyyaml python -m pytest examples/airflow-orders/hybrid/test_hybrid.py` outside the Airflow environment. For local testing, [run_bridge.sh](run_bridge.sh) creates an isolated Airflow 3.1.5 database and uses provider 7.26.0. Each invocation submits a real run. The test uses short manual run IDs. For other deployments choose a stable submission token of at most 64 characters, unique across intentional replays. Reusing the token after failure may return the original run.

```bash
bash "$EXAMPLE/hybrid/run_bridge.sh" 2026-12-02 --validation false
databricks fs cp -r "dbfs:$ROOT/2026-12-02" "$WORK/before"
jq '.total_cents = 1999' "$LOCAL_RUN/baseline/2026-12-01/gold.json" >"$WORK/drift.json"
databricks fs cp "$WORK/drift.json" "dbfs:$ROOT/baseline/2026-12-01/gold.json" --overwrite
if bash "$EXAMPLE/hybrid/run_bridge.sh" 2026-12-01 --validation true; then
    echo "Unexpected publication with an incorrect baseline" >&2
    exit 1
fi
databricks fs ls "dbfs:$ROOT/2026-12-01"
```

Confirm the row comparison succeeded and the reconciliation task returned both the missing 1,999-cent row and the unexpected 2,000-cent row. Verify Airflow failed, Jobs marked publish as upstream failed and no December 1 gold exists. An authentication or setup error is not evidence of this guard. Restore only the isolated copy and start a fresh DAG run.

```bash
databricks fs cp "$LOCAL_RUN/baseline/2026-12-01/gold.json" "dbfs:$ROOT/baseline/2026-12-01/gold.json" --overwrite
bash "$EXAMPLE/hybrid/run_bridge.sh" 2026-12-01 --validation true
for day in 2026-12-01 2026-12-02; do
    databricks fs cp -r "dbfs:$ROOT/$day" "$WORK/$day"
    diff -r "$LOCAL_RUN/baseline/$day" "$WORK/$day"
done
diff -r "$WORK/before" "$WORK/2026-12-02"
```

Check the reconciliation notebook output for matching Delta snapshots of both dates. This test uses exactly two dates and one writer. The two audit table writes are separate transactions. The example uses small synthetic JSON and driver-side comparisons. For production, compare keys in distributed SQL, isolate concurrent runs by batch ID, and protect the final publication with an [atomic write](../atomic/README.md).

## Cleanup and cutover

Save the run IDs, task results and diffs. Confirm the test bundle and the exact schema created above. From the same temporary bundle directory, remove only the demonstration resources.

```bash
databricks bundle summary -t dev
databricks bundle destroy -t dev
databricks tables delete "$CATALOG.$SCHEMA.shadow_daily"
databricks tables delete "$CATALOG.$SCHEMA.baseline_daily"
databricks volumes delete "$CATALOG.$SCHEMA.batches"
databricks schemas delete "$CATALOG.$SCHEMA"
```

In a real handoff, record the last published batch, pause the old scheduler, drain writers and enable one new trigger. Roll back by pausing the new caller and restarting from the first uncommitted date. Test the provider in the actual managed Airflow environment before cutover.
