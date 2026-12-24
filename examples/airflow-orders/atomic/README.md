# What if Airflow retries after Lakeflow Jobs has already published?

Reuse the same [idempotency token](https://docs.databricks.com/api/workspace/jobs/runnow) when retrying a single Jobs submission. Use a stable **business key** at the destination as well. A second DAG run, manual replay or backfill can submit the same data with a different token.

This exercise extends the [orders migration](../README.md) with a separate, disposable bundle. It tests the publication boundary downstream of Airflow using the Jobs API directly. It runs three parents concurrently, two for December 1 and one for December 2, and injects a failure after the winning December 1 commit. The comparison includes a replay that preserves the total while swapping the amounts on orders A and B.

## What is generated and what changes during review?

| Component | Responsibility |
| --- | --- |
| Generated ingest and transform | flowx converts the two Python tasks and preserves the single-run limit on each child. Explicit [queueing](https://docs.databricks.com/aws/en/jobs/configure-job#queue) lets overlapping submissions wait for capacity. |
| [Dev bundle builder](prepare_atomic.py) and [staging task](stage.py) | Copy the two children, create a parent with three slots, and isolate its scratch files by `{{job.run_id}}`. Both child calls pass the same business date and staging directory. |
| [Seed](seed.py) | Use the independent Airflow baseline to create exactly one pending row per expected date in a fresh managed Delta table. The publisher never inserts keys. |
| [Publisher](publication.py) and [retry test](commit_orders.py) | Compare normalized order IDs, amounts, count and date. One conditional Delta update stores the payload, parent ID, task attempt and timestamp together. Read the row back to distinguish an identical replay from conflicting content. |
| [Inspector](inspect_orders.py) and [verification](verify.py) | Compare both snapshots, check affected-row metrics in Delta history and verify task outcomes through the Jobs API. |

The original JSON publisher and the hybrid audit tables are omitted. In this variant the consumer reads only rows with a non-null publisher. A job can report failure after a valid commit. The committed record determines whether a retry should publish.

```mermaid
flowchart LR
    A["Dec 1 · first run"] --> S["Separate staging per run"]
    B["Dec 1 · second run"] --> S
    C["Dec 2 · backfill"] --> S
    S --> U["Conditional Delta UPDATE"]
    U --> D["Read back by business date"]
    D -->|Matches| E["Accept original publication"]
    D -->|Differs| F["Reject conflicting replay"]
```

## Run offline checks

From the flowx checkout, run the local comparison in [run.sh](../run.sh) and retain its printed directory as `LOCAL_RUN`. Use the flowx revision that emits explicit queue settings on on-demand children. Regenerate older output before running the drill.

```bash
EXAMPLE="$PWD/examples/airflow-orders"
uv run --no-project --python 3.12 --with duckdb==1.4.3 --with pyyaml --with pytest python -m pytest -q "$EXAMPLE/atomic"
```

DuckDB checks the conditional SQL and replay behavior on a single connection. The live exercise checks concurrent writers, retries and Delta history.

## Run the disposable exercise

This uses billable serverless compute. Set `DATABRICKS_CONFIG_PROFILE` to a personal development profile, `CATALOG` to a writable development catalog with a simple lowercase name and `LOCAL_RUN` to the directory above. Use Bash, uv, jq and the Databricks CLI. The example uses Standard compute to seed the table and performance-optimized compute for the interactive drill. Each publication task waits up to four minutes for all three parent runs to reach the test barrier. The barrier is only for the drill.

```bash
set -euo pipefail
: "${DATABRICKS_CONFIG_PROFILE:?}" "${CATALOG:?}" "${LOCAL_RUN:?}"
WORK="$(mktemp -d)"
SCHEMA="orders_atomic_$(date +%s)$RANDOM"
export SCHEMA
ROOT="/Volumes/$CATALOG/$SCHEMA/batches"
cd "$WORK"
uv run --no-project --python 3.12 --with pyyaml python "$EXAMPLE/atomic/prepare_atomic.py" "$LOCAL_RUN/orders" bundle "$ROOT"
cd bundle
databricks bundle validate --strict -t dev
databricks schemas create "$SCHEMA" "$CATALOG"
databricks volumes create "$CATALOG" "$SCHEMA" batches MANAGED
databricks fs cp -r "$EXAMPLE/fixtures" "dbfs:$ROOT"
databricks fs cp -r "$LOCAL_RUN/baseline" "dbfs:$ROOT/baseline"
databricks bundle deploy -t dev
bash "$EXAMPLE/atomic/run_drill.sh"
```

[run_drill.sh](run_drill.sh) creates a fresh sibling `receipts/` directory. Keep it private because raw Jobs responses can contain workspace paths and user identities. It expects a new schema and a single drill per deployment. If interrupted, check the recorded runs and the table before retrying. The verifier reads receipts and never submits jobs.

| Check | Expected observation |
| --- | --- |
| Repeated submission | `first.json` and `retry.json` share the same run ID. |
| Distinct duplicate and backfill | Three parent runs overlap. All six child calls succeed with separate per-parent roots. |
| Lost acknowledgement | The winning December 1 task fails immediately after commit. Its retry and the other writer both accept the same published row. |
| Intentional replay | A fresh run produces no change to the payload, publisher, task attempt or timestamp. |
| Same total, different orders | The conflicting run fails specifically on the order payload. A setup or permission error must fail verification. |
| Final state | The before and after snapshots match. Delta history records exactly two affected rows in total. No-op updates can create extra history entries. |

```bash
cd "$WORK/receipts"
uv run --no-project --python 3.12 python "$EXAMPLE/atomic/verify.py" > verified.json
jq '{runs, overlap_ms, children, after}' verified.json
```

## Cleanup

From the same shell, verify the schema and bundle names and wait for all active and queued runs to finish. Remove only the disposable resources created above. If setup failed, skip resources that were never created.

```bash
cd "$WORK/bundle"
databricks bundle summary -t dev
databricks bundle destroy -t dev
databricks tables delete "$CATALOG.$SCHEMA.published_orders"
databricks volumes delete "$CATALOG.$SCHEMA.batches"
databricks schemas delete "$CATALOG.$SCHEMA"
```

## Where does the guarantee end?

The single-table [UPDATE](https://docs.databricks.com/aws/en/sql/language-manual/delta-update) publishes a fixed, known batch only when the pending row and expected content match. Competing writers may hit [Delta write conflicts](https://docs.databricks.com/aws/en/optimizations/isolation/row-level-concurrency). Bounded task retries reevaluate the predicate. The example also retries a deterministic discrepancy to show it stays blocked. In production, classify deterministic conflicts separately from transient errors.

This proof depends on a trusted single initializer, one row per key, fixed input and controlled writers. The synthetic table holds tiny JSON payloads so the comparison is inspectable. For large workloads, validate immutable staged data with distributed comparisons and publish a pointer to that version. Include the source revision in the key for authorized corrections. External messages, multiple tables, concurrent changes to the manifest and exactly-once behavior across systems need separate controls.
