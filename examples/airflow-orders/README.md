# How do I migrate three Airflow DAGs without publishing the wrong day's orders?

Pass the business date to every task and verify a close record for that same date before publishing. In this reference, three Airflow DAGs become three Lakeflow Jobs. A fourth, hand-authored parent job sequences the children and passes an explicit date and isolated output root. All four jobs start on demand. A successful upstream run alone says nothing about which partition it processed.

## Run the comparison locally

From the Flowx checkout, run the following command with Bash, uv and the Databricks CLI on your path. The script uses Python 3.12 and installs isolated dependencies using uv. It creates a temporary Airflow metadata database and requests the CLI's local bundle schema. It makes no deployment and needs no cloud credentials.

```bash
bash examples/airflow-orders/run.sh
```

The first line names a fresh working directory. Retain it for review. The run leaves the input fixtures unchanged.

| Directory or file | What to inspect |
| --- | --- |
| `orders/metadata/inventory.json` | Three verified DAGs. Failures or gaps invalidate the automatic route for this example. |
| `evidence/translation_report.json` | Translation report captured before packaging prunes intermediate files. |
| `orders/resources/` and `orders/src/` | Original Flowx-generated jobs and notebooks. |
| `reviewed/resources/daily_orders.yml` | The additional parent job. Compare it with [the reviewed source](reviewed/resources/daily_orders.yml). |
| `airflow.log`, `baseline/`, `shadow/` | Local Airflow task runs and separate file trees for the source and candidate. Inspect these after a failed comparison. |

## What gets compared?

```mermaid
flowchart TD
    F["Frozen files per UTC date<br/>orders.json + close.json"]
    F --> A["Airflow 3.1.5 · DAG.test()"]
    F --> D["daily_orders · reviewed parent"]
    A --> A1["ingest_orders → transform_orders → publish_orders"]
    D --> J1["Run Job · ingest_orders"]
    J1 --> J2["Run Job · transform_orders"]
    J2 --> J3["Run Job · publish_orders"]
    A1 --> B["Baseline · bronze / silver / gold"]
    J3 --> S["Shadow · bronze / silver / gold"]
    B --> C{"Exact rows, counts, cents<br/>and expected dates agree?"}
    S --> C
    C -->|No| H["Stop · retain original owner"]
    C -->|Yes| R["Proceed to workspace validation"]
```

The [source](dags/orders.py) uses an external caller to run the DAGs in order. [baseline.py](baseline.py) performs that role locally. Flowx preserves each DAG boundary. The reviewed parent owns the cross-job order that the external caller previously supplied. Keep the children unscheduled and run only the parent during a replay.

| Stage | Required behavior | Failure boundary |
| --- | --- | --- |
| Ingest | Read one nonempty `orders.json` under an absolute root and ISO date. Every row must carry that date. | Reject a neighboring date before writing bronze. |
| Transform | Deduplicate exact repeats within the date, sort by order ID and keep integer cents. The same ID can appear on different dates. | Reject conflicting duplicates, empty IDs, negative or noninteger amounts. |
| Publish | Require `close.json` to match business date, distinct order count and total cents. | A stale close or wrong total must leave published gold untouched. |

The proof uses small JSON files and a single writer. A date is considered closed only after the upstream producer has finalized its files. These local writes have no transactional guarantee. For concurrent production writers, use governed staging tables, a stable batch ID, an atomic date-scoped Delta write and an outbox keyed by business date and batch ID for external notifications.

## Test protocol

Run December 2 first and then backfill December 1. Order A appears on both dates. Order B arrives twice in the December 1 file. The expected result is two orders and 2,000 cents on December 1, one order and 600 cents on December 2.

| Scenario | Required result |
| --- | --- |
| Original DAGs and generated notebooks | Identical bronze, silver and gold JSON on both dates, plus agreement with the supplied close records. |
| Wrong close date with matching totals, then wrong total with a matching date | A mismatched date blocks initial publication. A mismatched total leaves previously published gold unchanged. A corrected retry succeeds. |
| Duplicate delivery and replay | One copy of order B. Replaying December 1 preserves the exact gold bytes and leaves December 2 untouched. |
| Conflicting duplicate or mixed date | Fail before publication. Restore the frozen input and retry. |
| Matching but empty results | Both sides missing an expected date must fail. An extra duplicate or missing shadow row must also fail. |

[compare.py](compare.py) executes the generated Python files with a minimal local widget adapter and checks parent dependencies and parameter references. It understands only these example tasks. [reconcile.py](reconcile.py) runs [reconcile.sql](sql/reconcile.sql) with DuckDB. In a SQL warehouse, expose three views scoped to the same comparison window. Use `expected_dates(business_date)` from an independent, nonempty manifest and `baseline_daily` and `shadow_daily` with `business_date`, `order_count` and `total_cents`. Require zero discrepancy rows. Also compare order keys and amounts before aggregation. Equal totals can conceal swapped orders.

## What must happen before cutover?

1. **Workspace validation.** Review the generated files, isolate a development target and validate the reviewed bundle against it. Copy synthetic inputs to a dedicated writable Unity Catalog volume. Supply its absolute path as `root` and pass `business_date` explicitly. Keep paths free of quotes and backslashes because Flowx passes keyword arguments via JSON widgets. Never point the example at a production folder.
2. **Shadow runs.** Run the parent on the same two dates and replay the failures. Check the run identity, volume grants, child parameters, failed-task repair, retry budget and the absence of external side effects. Capture run IDs and output diffs. Validate the SQL in the target warehouse. Local schema checks cannot establish any of these.
3. **Hybrid phase.** Leave the old schedule in charge. After parity, let [DatabricksRunNowOperator](https://docs.databricks.com/aws/en/jobs/how-to/use-airflow-with-jobs) call the deployed parent, passing the business date and a dedicated root. Do not enable a second scheduler. Confirm provider compatibility and failure propagation in the actual Airflow environment.
4. **Handoff.** Record the last committed date, drain active runs and pause the original trigger. Enable the selected Jobs trigger only after verifying how it obtains a closed date. A [job completion](https://docs.databricks.com/aws/en/jobs/job-completion-triggers) event cannot correlate business dates. A [file arrival](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers) can arrive before a batch is closed. For a multi-date landing area, select pending dates from the manifest and reconcile missed arrivals.
5. **Rollback.** Pause the Jobs trigger, drain writes, reconcile published dates and resume Airflow from the first uncommitted batch. Test that a second attempt emits no duplicate notification. Retire shared Airflow infrastructure only after the remaining DAGs and the rollback window are accounted for.

## What belongs in the next test?

Keep the minimal path reproducible. Test [Airflow 3 assets and mapped task groups](https://github.com/park-peter/airflow-to-dabs/tree/v0.2.9/examples/dynamic-mapping), [Cosmos and dbt](https://github.com/park-peter/airflow-to-dabs/tree/v0.2.9/examples/dbt-cosmos) and [the S3 and branching example](https://github.com/park-peter/airflow-to-dabs/tree/v0.2.9/examples/customer-orders) as separate variants. For an unresolved leaf task, review the [Flowx gap workflow](../../skills/flowx-resolve-airflow-gaps/SKILL.md). A branch, trigger or dependency change needs explicit workflow design. Keep standalone skill output separate from the Flowx bundle and validate any changed behavior.
