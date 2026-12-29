# How do I migrate three Airflow DAGs without publishing the wrong day's orders?

Pass the business date to every task and verify a close record for that same date before publishing. In this reference, three Airflow DAGs become three Lakeflow Jobs. A fourth, hand-authored parent job waits for the requested batch, sequences the children and passes an explicit date and isolated output root. All four jobs start on demand. A successful upstream run alone says nothing about which partition it processed.

**For the Airflow handoff**, follow the [hybrid test](hybrid/README.md) after the local comparison. It uses a real Databricks provider call, both validation branches and a one-cent discrepancy to check whether a Delta failure stops publication and reaches Airflow.

**For scheduler cutover**, follow the [managed Airflow checklist and rollback drill](cutover/README.md). Compare deployed DAG IDs with the discovery inventory, stop external submissions, stage a single UTC schedule and recover the missing December 1 batch without rewriting December 2.

**For duplicate delivery**, use the [concurrent publication drill](atomic/README.md). Two runs for December 1 compete while December 2 runs alongside them. The winning task fails after committing. The test checks the retry, a separate replay and an equal-total conflict against Delta history.

## Run the comparison locally

From the flowx checkout, run the following command with Bash, uv and the Databricks CLI on your path. The script uses Python 3.12 and installs isolated dependencies using uv. It creates a temporary Airflow metadata database and requests the CLI's local bundle schema. It makes no deployment and needs no cloud credentials.

```bash
bash examples/airflow-orders/run.sh
```

The first line names a fresh working directory. Retain it for review. The run leaves the input fixtures unchanged.

| Directory or file | What to inspect |
| --- | --- |
| `orders/metadata/inventory.json` | Three verified DAGs. Failures or gaps invalidate the automatic route for this example. |
| `evidence/translation_report.json` | Translation report captured before packaging prunes intermediate files. |
| `orders/resources/` and `orders/src/` | Original flowx-generated jobs and notebooks. |
| `reviewed/resources/daily_orders.yml` and `reviewed/src/wait_for_batch.py` | The additional parent job and its [readiness check](reviewed/src/wait_for_batch.py). Compare it with [the reviewed source](reviewed/resources/daily_orders.yml). |
| `airflow.log`, `baseline/`, `shadow/` | Local Airflow task runs and separate file trees for the source and candidate. Inspect these after a failed comparison. |

## What gets compared?

```mermaid
flowchart TD
    F["Frozen files per UTC date<br/>orders.json + close.json"]
    F --> A["Airflow 3.1.5 · DAG.test()"]
    F --> D["daily_orders · reviewed parent"]
    A --> A1["ingest_orders → transform_orders → publish_orders"]
    D --> G{"Both files present and<br/>close date matches?"}
    G -->|Missing| W["Wait 60 seconds<br/>Fail after one hour per attempt"]
    W --> G
    G -->|Wrong date| X["Fail before ingest"]
    G -->|Ready| J1["Run Job · ingest_orders"]
    J1 --> J2["Run Job · transform_orders"]
    J2 --> J3["Run Job · publish_orders"]
    A1 --> B["Baseline · bronze / silver / gold"]
    J3 --> S["Shadow · bronze / silver / gold"]
    B --> C{"Exact rows, counts, cents<br/>and expected dates agree?"}
    S --> C
    C -->|No| H["Stop · retain original owner"]
    C -->|Yes| R["Proceed to workspace validation"]
```

The [source](dags/orders.py) uses an external caller to run the DAGs in order. [baseline.py](baseline.py) performs that role locally. flowx preserves each DAG boundary. The reviewed parent owns the cross-job order that the external caller previously supplied. Keep the children unscheduled and run only the parent during a replay.

The added wait makes a caller assumption explicit. Publish the order file first and the immutable close record last. The parent looks only in the requested date directory. A missing file or an incomplete JSON close record causes another check within the same one-hour deadline. A wrong close date or a permissions error fails immediately. The publish step checks the date, count and cents again. Polling occupies compute, and a Jobs retry can restart the one-hour clock. Use an external readiness signal or a short fail-and-repair policy for long waits.

For a 06:00 Airflow schedule followed by a dated S3 wildcard, resolve the logical date using the source timetable before passing it to the parent. This fixture uses one fixed filename per date. A [file arrival trigger](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers) watches a directory recursively and cannot express that wildcard or deadline. A [SQL condition](https://docs.databricks.com/aws/en/jobs/trigger-sql-conditions) decides whether an event starts a run. A query returning a single row containing zero still passes a row-existence check.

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
| Missing or incomplete close, then late orders | A neighboring close cannot release the batch. The local test advances the clock by an hour and verifies no bronze output. It then completes a partial close and delivers the orders on separate polls. |
| Original DAGs and generated notebooks | Identical bronze, silver and gold JSON on both dates, plus agreement with the supplied close records. |
| Wrong close date with matching totals, then wrong total with a matching date | A mismatched date blocks initial publication. A mismatched total leaves previously published gold unchanged. A corrected retry succeeds. |
| Duplicate delivery and replay | One copy of order B. Replaying December 1 preserves the exact gold bytes and leaves December 2 untouched. |
| Conflicting duplicate or mixed date | Fail before publication. Restore the frozen input and retry. |
| Matching but empty results | Both sides missing an expected date must fail. An extra duplicate or missing shadow row must also fail. |

[compare.py](compare.py) executes the generated Python files with a minimal local widget adapter and checks parent dependencies and parameter references. It understands only these example tasks. [reconcile.py](reconcile.py) runs [reconcile.sql](sql/reconcile.sql) with DuckDB. In a SQL warehouse, expose three views scoped to the same comparison window. Use `expected_dates(business_date)` from an independent, nonempty manifest and `baseline_daily` and `shadow_daily` with `business_date`, `order_count` and `total_cents`. Require zero discrepancy rows. Also compare order keys and amounts before aggregation. Equal totals can conceal swapped orders.

## How do I test a failed backfill in a development workspace?

Use a clean directory containing only `databricks.yml`, `resources/` and `src/` from `reviewed/`. Give the bundle and job display names a unique prefix. Preserve resource keys and their references. Use a new, isolated Unity Catalog volume and copy only the four files under `fixtures/`. Serverless runs incur compute charges.

1. Run `databricks bundle validate --strict -t dev` and inspect the resolved jobs. Check all four job names, the task keys and dependencies, the workspace path and the absence of active triggers. Deploy with `databricks bundle deploy -t dev` using the same development profile throughout.
2. Run `databricks bundle run -t dev daily_orders --params "root=$VOLUME_ROOT,business_date=2026-12-02"`. Use an absolute `/Volumes/...` path. Save the outputs and the parent and child run IDs.
3. In the isolated volume only, change the December 1 close record's date to December 2 while keeping its original count and cents. Run the parent for December 1. Wait for retries to finish. Require a wrong-date error in `wait_for_batch`, no child runs and no bronze, silver or gold files for December 1.
4. Restore the original close. Run `databricks jobs repair-run "$FAILED_RUN_ID" --rerun-all-failed-tasks`. Verify each child received December 1. Download the volume contents into a fresh directory and compare with the local Airflow `baseline/` using `diff -r`. Also compare December 2 to its pre-repair snapshot. Keep the run evidence outside the bundle directory.
5. Verify the deployment identity before running `databricks bundle destroy -t dev` from that temporary copy. Remove only the test volume and any empty schema created for the test.

## What must happen before cutover?

1. **Workspace validation.** Review the generated files, isolate a development target and validate the reviewed bundle against it. Copy synthetic inputs to a dedicated writable Unity Catalog volume. Supply its absolute path as `root` and pass `business_date` explicitly. Keep paths free of quotes and backslashes because flowx passes keyword arguments via JSON widgets. Never point the example at a production folder.
2. **Shadow runs.** Run the parent on the same two dates and replay the failures. Check the run identity, volume grants, child parameters, failed-task repair, retry budget and the absence of external side effects. Capture run IDs and output diffs. Validate the SQL in the target warehouse. Local schema checks cannot establish any of these.
3. **Hybrid phase.** Leave the old schedule in charge. After parity, let [DatabricksRunNowOperator](https://docs.databricks.com/aws/en/jobs/how-to/use-airflow-with-jobs) call the deployed parent, passing the business date and a dedicated root. Do not enable a second scheduler. Confirm provider compatibility and failure propagation in the actual Airflow environment.
4. **Handoff.** Stop the original trigger and external submissions, drain queued and active runs, then reconcile every expected date against committed output. Enable the selected Jobs trigger only after verifying how it obtains a closed date. A [job completion](https://docs.databricks.com/aws/en/jobs/job-completion-triggers) event cannot correlate business dates. A [file arrival](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers) can arrive before a batch is closed. For a multi-date landing area, select pending dates from the manifest and reconcile missed arrivals.
5. **Rollback.** Pause the Jobs trigger, drain writes, reconcile published dates and resume Airflow from the first uncommitted batch. Test that a second attempt emits no duplicate notification. Retire shared Airflow infrastructure only after the remaining DAGs and the rollback window are accounted for.

## What belongs in the next test?

Keep the minimal path reproducible. Test [Airflow 3 assets and mapped task groups](https://github.com/park-peter/airflow-to-dabs/tree/v0.2.9/examples/dynamic-mapping), [Cosmos and dbt](https://github.com/park-peter/airflow-to-dabs/tree/v0.2.9/examples/dbt-cosmos) and [the S3 and branching example](https://github.com/park-peter/airflow-to-dabs/tree/v0.2.9/examples/customer-orders) as separate variants. For an unresolved leaf task, review the [flowx gap workflow](../../skills/flowx-resolve-airflow-gaps/SKILL.md). A branch, trigger or dependency change needs explicit workflow design. Keep standalone skill output separate from the flowx bundle and validate any changed behavior.
