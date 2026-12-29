# Airflow Schedule and Trigger Mapping Reference

Maps Airflow scheduling mechanisms (cron expressions, presets, sensors) to Databricks Declarative Automation Bundles schedule and trigger configurations (formerly Databricks Asset Bundles; DABs).

---

## Cron Expression Conversion

Airflow uses **5-field Unix cron** (minute, hour, day-of-month, month, day-of-week).
DABs uses **6-field Quartz cron** (second, minute, hour, day-of-month, month, day-of-week).

### Key Differences

| Feature | Airflow (Unix cron) | DABs (Quartz cron) |
|---|---|---|
| Fields | 5: `MIN HOUR DOM MON DOW` | 6-7: `SEC MIN HOUR DOM MON DOW [YEAR]` |
| Seconds | Not supported | First field, usually `0` |
| Day-of-week | `0-7` (Sun=0 or 7) or `SUN-SAT` | `1-7` (Sun=1) or `SUN-SAT` |
| Mutual exclusion | Both DOM and DOW can be `*` | Use `?` for one when the other is set |
| Timezone | `start_date` timezone or `schedule_interval` | `timezone_id` field (IANA format) |

### Conversion Rule

Prepend `0` for seconds. Replace `*` in day-of-week with `?` when day-of-month is specified (and vice versa).

```
Airflow:  MIN HOUR DOM MON DOW
DABs:     0   MIN  HOUR DOM MON DOW
```

If both DOM and DOW are `*` in Airflow, set DOW to `?` in Quartz:
`* * * * *` -> `0 * * * * ?`

If DOW is numeric, shift by +1 for Quartz and normalize Sunday:
- Airflow `0` or `7` (Sunday) -> Quartz `1`
- Airflow `1-6` (Mon-Sat) -> Quartz `2-7`

Prefer named days (`MON`..`SUN`) to avoid off-by-one conversion bugs.

---

## Airflow Preset to Quartz Cron

| Airflow Preset | Airflow Cron | Quartz Cron | Description |
|---|---|---|---|
| `@once` | N/A | *(no schedule, manual trigger)* | Run once. Remove schedule, trigger manually. |
| `@continuous` | N/A | `continuous.pause_status: PAUSED` | Continuous execution mode; unpause at cutover. |
| `@hourly` | `0 * * * *` | `0 0 * * * ?` | Top of every hour |
| `@daily` / `@midnight` | `0 0 * * *` | `0 0 0 * * ?` | Midnight daily |
| `@weekly` | `0 0 * * 0` | `0 0 0 ? * 1` | Midnight Sunday |
| `@monthly` | `0 0 1 * *` | `0 0 0 1 * ?` | Midnight first day of month |
| `@yearly` / `@annually` | `0 0 1 1 *` | `0 0 0 1 1 ?` | Midnight Jan 1 |
| `None` | N/A | *(no schedule)* | Manual trigger only |

---

## Common Cron Conversions

| Description | Airflow | DABs Quartz |
|---|---|---|
| Every 15 minutes | `*/15 * * * *` | `0 */15 * * * ?` |
| Every 6 hours | `0 */6 * * *` | `0 0 */6 * * ?` |
| 8 AM daily | `0 8 * * *` | `0 0 8 * * ?` |
| 8 AM weekdays | `0 8 * * 1-5` | `0 0 8 ? * 2-6` |
| 6 PM last day of month | `0 18 28-31 * *` | `0 0 18 L * ?` |
| Every Monday 9 AM | `0 9 * * 1` | `0 0 9 ? * 2` |

> **Day-of-week note:** Airflow `1` = Monday, Quartz `2` = Monday. Also map Airflow `7` (Sunday) to Quartz `1`. Using named days avoids numeric ambiguity.

---

## DABs Schedule YAML

```yaml
schedule:
  quartz_cron_expression: "0 0 8 * * ?"
  timezone_id: "America/New_York"
  pause_status: PAUSED                     # unpause at cutover
```

Generated automatic triggers start `PAUSED`. Check the resolved target and the deployed job. An explicit [resource setting overrides a pause preset](https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes#presets). Pausing automatic triggers still permits manual and API calls. Keep on-demand jobs free of automatic triggers.

### Managed Airflow checklist

Compare a scoped list of live DAG IDs against the actual deployed revision and the conversion inventory. Investigate missing, extra or duplicate IDs, import failures, generated DAGs and unresolved dynamic names. Keep connection IDs and backend names only. Check source identity, outbound connectivity to the workspace, target run permissions, and access to every data store under the new run identity. Map credentials individually to supported Unity Catalog connections, storage credentials, or secrets as appropriate.

| Source | Collect and verify |
| --- | --- |
| [Amazon MWAA](https://docs.aws.amazon.com/mwaa/latest/userguide/working-dags.html) | S3 DAG prefix, requirements and plugin versions, startup script, execution role and network. [MWAA Serverless](https://docs.aws.amazon.com/mwaa/latest/mwaa-serverless-userguide/what-is-mwaa-serverless.html) workflow YAML needs a separate translation or original Python DAGs. |
| [Cloud Composer / Managed Service for Apache Airflow](https://docs.cloud.google.com/composer/docs/composer-3/manage-dags) | Confirm bucket sync, image version, PyPI packages, service account, network and any BigQuery or Dataproc dependencies. |
| [ADF Workflow Orchestration Manager](https://learn.microsoft.com/en-us/previous-versions/azure/data-factory/concepts-workflow-orchestration-manager) and [Fabric Apache Airflow jobs](https://learn.microsoft.com/en-us/fabric/data-factory/apache-airflow-jobs-concepts) | Identify the host, imported or Git-backed DAGs, packages, runtime, secret backend and available network path. Distinguish Airflow Python from ADF pipeline JSON. |
| [Astronomer Astro](https://www.astronomer.io/docs/astro/deploy-project-image) | Match the running image and DAG-only deploy to their revisions. Capture Runtime, Dockerfile, OS packages, Python requirements and plugins. |

### Publication checklist for retries and overlapping runs

- [Queueing](https://docs.databricks.com/aws/en/jobs/configure-job#queue) lets runs wait for capacity for up to 48 hours. Verify the resolved and deployed settings. It cannot detect duplicate business batches. A Jobs idempotency token identifies one submission. Two distinct tokens can still request the same date.
- Scope scratch output to the job run ID. Publish against a stable key such as the business date and source revision. Check all normalized business fields before collapsing duplicates. Reject conflicting rows or apply a documented source ordering rule. Compare order keys and amounts even when totals agree.
- For a closed, known set of batches, one option is to seed one pending Delta row per key before writers start. Use a [conditional UPDATE](https://docs.databricks.com/aws/en/sql/language-manual/delta-update) to publish the payload and owner together only while the row is pending. Read back after conflicts or lost acknowledgements. Accept an exact replay and block a conflicting one. Avoid assuming a primary key constraint enforces uniqueness. Treat corrections as a separate reviewed operation.
- Test two writers on the same batch and a simultaneous backfill of a different batch. Inject a failure immediately after commit. Verify the winner stays unchanged on replay and inspect affected rows in table history. Separate Delta writes and external notifications require their own reconciliation and deduplication.

### Transfer and roll back scheduling

1. Record the current owner, external callers, interval semantics, timezone, catchup, retries, notification routes and publication boundary. Test the installed provider against an isolated job with an explicit batch ID and a deliberate failure.
2. Keep the target paused. Freeze source submissions, including API clients, and drain active, queued, deferred and retrying tasks plus downstream jobs. Reconcile expected batches against durable publication records. A later success can hide an earlier missing batch.
3. Enable only the chosen parent trigger through its deployment configuration. Read back all schedules and verify the first committed result. Check missed events, overlaps and side effects explicitly.
4. For rollback, pause the new trigger first. Drain again and check the publication records. Resolve partial writes before retrying. Restore the previous owner from the first unpublished batch, skipping later committed dates. Check catchup before resuming the source. Retire a shared environment only after every remaining workflow has an owner and the rollback window closes.

### Timezone Mapping

The schedule's timezone is the timezone of the DAG's `start_date`, read from the DAG call or its resolved `default_args`. A naive `start_date` (no `tzinfo`), or no visible `start_date`, uses the deployment's `[core] default_timezone` from `airflow.cfg`, which is `utc` unless the site changed it; the DAG file cannot show that value. Ask for it. If it stays unknown, emit `timezone_id: "UTC"` and record in `MIGRATION_NOTES.md` that the timezone is assumed and must be checked against the Airflow deployment, because a wrong zone shifts every run by the offset. Map the result to an IANA timezone ID for DABs.

| `start_date` form | Timezone source |
|---|---|
| `pendulum.datetime(..., tz="America/New_York")` or an aware `datetime` | The `tz`/`tzinfo` value |
| Naive `datetime(...)` or `days_ago(...)` | `[core] default_timezone` (ask; `UTC` assumed and recorded when unknown) |
| Only in shared `default_args` that were not provided | Unknown: ask for the module and the deployment's `default_timezone`; record the assumption |

| Common Airflow Value | DABs `timezone_id` |
|---|---|
| `UTC` | `UTC` |
| `US/Eastern` | `America/New_York` |
| `US/Pacific` | `America/Los_Angeles` |
| `US/Central` | `America/Chicago` |
| `Europe/London` | `Europe/London` |
| `Asia/Tokyo` | `Asia/Tokyo` |

---

## Sensor to Trigger Mapping

Preserve the run boundary first. A scheduled DAG polls after it starts. Retain the wait and the deadline even if a file arrives late. Multiple independent triggers cannot express that sequence. Only consider an event redesign when the sensor gates all work, its output is unused and the owner accepts the different handling of existing data, timeouts and retries.

### File-Based Sensors -> `trigger.file_arrival`

| Airflow Sensor | Trigger Config |
|---|---|
| `S3KeySensor` | `trigger.file_arrival` with `url: s3://bucket/prefix/` |
| `GCSObjectExistenceSensor` | `trigger.file_arrival` with `url: gs://bucket/prefix/` |
| `FileSensor` | `trigger.file_arrival` with `url:` pointing to UC volume |

**Airflow:**

```python
wait_for_data = S3KeySensor(
    task_id="wait_for_data",
    bucket_name="landing-zone",
    bucket_key="data/{{ ds }}/*.parquet",
    wildcard_match=True,
    poke_interval=60,
    timeout=3600,
)
```

**Bundle job resource excerpt:**

```yaml
process_landing_job:
  queue:
    enabled: true
  trigger:
    file_arrival:
      url: s3://landing-zone/data/
      min_time_between_triggers_seconds: 60
      wait_after_last_change_seconds: 60
```

**Key differences:**

- Airflow sensors are task-level (block one task). DABs triggers are job-level (start the whole job).
- This example changes behavior. A [file arrival](https://docs.databricks.com/aws/en/jobs/file-arrival-triggers) watches a directory recursively. It cannot match a wildcard, an exact key or a logical date. Select dates from a closed-batch manifest and recheck the partition predicate before writing.
- Always set `queue.enabled: true` on a file-arrival job so an arrival detected while the job is at its concurrency limit waits instead of producing a skipped run.
- A file-arrival trigger is recursive: it watches new files in every subdirectory below `url`. Configure Auto Loader or any custom discovery code to scan the same root recursively, and preserve the original sensor's filename/glob filtering in the ingestion task. If the ingestion code lists only the top-level directory while the trigger watches descendants, nested arrivals can start runs that never process those files.
- Only new arrivals trigger a run. Files already present when the trigger is created do not bootstrap the job. Add a deployment action to `MIGRATION_NOTES.md`: run the job once manually to process existing files, normally with Auto Loader `cloudFiles.includeExistingFiles=true` and a durable checkpoint, then let the trigger handle later arrivals.
- Point `url` at a Unity Catalog external location or volume and enable managed file events when available. A trigger URL is a prefix rather than the original wildcard, so record any broadened trigger scope and enforce the original suffix/glob in ingestion.

---

### Table-Based Sensors -> `trigger.table_update`

The table below describes event redesigns. A [job completion](https://docs.databricks.com/aws/en/jobs/job-completion-triggers) or a table update does not identify the expected logical run. Check the upstream task state and date offset when those matter. For a data contract, verify the close record for the requested date, including during repairs.

A [SQL condition](https://docs.databricks.com/aws/en/jobs/trigger-sql-conditions) in `QUERY_RETURNS_ROWS` mode passes on any row. Use `SELECT 1 FROM orders HAVING COUNT(*) > 0` for a nonempty check. A bare `SELECT COUNT(*)` returns a row even at zero. A failed condition suppresses that event. Retain an in-run sensor for repeated attempts, custom predicates and deadlines.

| Airflow Sensor | Trigger Config |
|---|---|
| `ExternalTaskSensor` (if upstream writes to a table) | `trigger.table_update` monitoring the output table |
| `SqlSensor` (if checking table freshness/existence) | `trigger.table_update` with `condition: ANY_UPDATED` |

**Airflow:**

```python
wait_for_upstream = ExternalTaskSensor(
    task_id="wait_for_upstream",
    external_dag_id="upstream_etl",
    external_task_id="write_silver_table",
    timeout=3600,
)
```

**DABs:**

```yaml
trigger:
  table_update:
    condition: ANY_UPDATED
    table_names:
      - "main.silver.transactions"
    min_time_between_triggers_seconds: 300
    wait_after_last_change_seconds: 60
```

> **Continuous Lakeflow Connect pipelines** (streaming connectors like Kafka/RabbitMQ, or any connector
> documented continuous-only) are **not** driven by a `pipeline_task` hop. Run the pipeline standalone
> and have the downstream job depend on a job-level `trigger.table_update` on the pipeline's destination
> table — the same mechanism above. A **triggered** ingestion pipeline uses a `pipeline_task` instead.
> See `references/lakeflow-connect.md`.

---

### Dependency-Based Sensors -> `depends_on` or `run_job_task`

| Airflow Sensor | DABs Equivalent |
|---|---|
| `ExternalTaskSensor` (same job/bundle) | `depends_on` with `task_key` |
| `ExternalTaskSensor` (cross-job) | Upstream job triggers downstream via `run_job_task` |

---

### Time-Based Sensors -> Schedule Adjustment

| Airflow Sensor | DABs Equivalent |
|---|---|
| `TimeSensor` / `TimeDeltaSensor` at DAG start | Adjust `schedule.quartz_cron_expression` to the target time |
| `TimeSensor` / `TimeDeltaSensor` mid-pipeline | Flag in MIGRATION_NOTES.md -- no direct equivalent |
| `DayOfWeekSensor` | Adjust cron to run only on specified days |

---

## Airflow Timetable, Dataset, and Asset Scheduling

Airflow DAGs can use non-cron schedule APIs that are not 1:1 with a Quartz cron. In **Airflow 3**,
"Datasets" are renamed **Assets** (`airflow.sdk.Asset`); the scheduling mappings below apply to
both `Dataset(...)` (Airflow 2) and `Asset(...)` (Airflow 3). See `references/airflow3-migration.md`.

| Airflow Scheduling Pattern | DABs Mapping |
|---|---|
| `schedule=[Dataset(...)]` / `schedule=[Asset(...)]` (single) | `trigger.table_update` on the upstream Unity Catalog table — **only** when the asset resolves to a UC table (see resolution rule below); otherwise flag. |
| `schedule=[asset_a, asset_b]` (list — Airflow: ALL updated) | `trigger.table_update` on both tables with `condition: ALL_UPDATED`. |
| `schedule=(asset_a \| asset_b)` (OR) | `trigger.table_update` with `condition: ANY_UPDATED`. |
| `schedule=(asset_a & asset_b)` (AND) | `trigger.table_update` with `condition: ALL_UPDATED`. |
| `AssetOrTimeSchedule(timetable=..., assets=...)` / `DatasetOrTimeSchedule(...)` (time **and** asset) | **Flag and emit a manual job. Do not emit either arm automatically.** A single Lakeflow job takes either a `schedule` or a trigger, not both as a clean 1:1. Generate neither `schedule` nor `trigger` until the user chooses the time arm, the asset arm, or split jobs; record that required decision in `MIGRATION_NOTES.md`. |
| Custom `Timetable` subclass | Flag for manual review and map to `schedule` or `trigger` based on business intent. |
| `@continuous` | Use job-level `continuous` (not periodic trigger). |

**Asset → UC-table resolution rule.** An Airflow `Asset` URI is an arbitrary string (it may be an
S3 path, a file path, a custom scheme, or a bare name) — there is **no** official Airflow/Databricks
convention that encodes a Unity Catalog table in it. So the default is to **flag**, and an asset
maps to `trigger.table_update` only when the target table is stated unambiguously by one of:

1. **Explicit metadata (recommended):** `Asset("orders-raw", extra={"databricks_table": "<catalog>.<schema>.<table>"})`.
2. **A user-supplied URI→table mapping** given in the conversion prompt.
3. **A skill-local scheme with exact parsing:** the URI is `x-databricks-table:<catalog>.<schema>.<table>`.
   This is a convention of *this skill only* — document it as such in `MIGRATION_NOTES.md`; it is not
   an Airflow or Databricks standard.

Any other asset URI (`s3://…`, `file://…`, a bare string, or an ambiguous scheme) → **flag for
manual review** in `MIGRATION_NOTES.md`. Never guess a table from the URI.

If a dataset/asset or timetable schedule cannot be deterministically mapped, add a required action
item in `MIGRATION_NOTES.md`.

---

## Airflow `default_args` Mapping

Resolve `default_args` before mapping it. When the DAG imports it from a shared module (`from libs.airflow_defaults import default_args`) or builds it from another dict, read that module and apply every module-level edit in the DAG file in order (`default_args['retries'] = 3`, `default_args.update(...)`, `{**base, "retries": 3}`). Keys set in the DAG file are known even when the base module is missing; keys only in the base module are unknown. Ask for the module. Until it is available, list each unknown key that changes behavior as a required action in `MIGRATION_NOTES.md`; never map an unreadable `default_args` as empty.

Common `default_args` fields and their DABs equivalents:

| Airflow `default_args` | DABs Equivalent |
|---|---|
| `owner` | *(no direct mapping -- do not auto-map identity; document intended run identity in MIGRATION_NOTES.md)* |
| `retries` | `max_retries` on task |
| `retry_delay` | `min_retry_interval_millis` on task |
| `email` | Job `email_notifications.on_failure`; record a delta when Airflow used task-level or SLA delivery because a Databricks run can finish as succeeded-with-failures without sending `on_failure`. |
| `email_on_failure` | Job `email_notifications.on_failure`, subject to the task-vs-job delivery delta above. |
| `email_on_retry` | `False` is a no-op; active retry notifications have no Jobs event equivalent and must be noted in migration notes. Preserve any independently enabled failure notification. |
| `depends_on_past` | `False` is a no-op; `True` has no cross-run task dependency equivalent and must be noted in migration notes. `max_concurrent_runs: 1` prevents overlap but does not preserve prior-run success semantics. |
| `env` | An empty mapping is a no-op. Otherwise bind each value explicitly into the migrated task and move credentials or connection-derived values to Databricks secrets; never inline them. |
| `start_date` | *(not needed -- DABs jobs start when deployed)*; its timezone sets `timezone_id` (see Timezone Mapping) |
| `end_date` | *(no direct equivalent -- pause the schedule manually)* |
| `execution_timeout` | `timeout_seconds` on task. With `retries > 0`, also set `retry_on_timeout: true`: Airflow retries a timed-out task, Databricks does not by default. |
| `retry_exponential_backoff` / `max_retry_delay` | *(no equivalent -- Databricks retries at a fixed `min_retry_interval_millis`)*; record the timing change. |
| `pool` / `pool_slots` / `priority_weight` / `weight_rule` | *(no equivalent)*. When a pool caps load on an external system, flag it and record the cap; `max_concurrent_runs` limits whole runs, not tasks across jobs. |
| `on_failure_callback` | A notification (Slack, Teams, PagerDuty, email): `email_notifications.on_failure` or `webhook_notifications.on_failure` with a notification destination ID as a required variable. Any other side effect (audit row, ticket, cleanup): a task with `run_if: AT_LEAST_ONE_FAILED` depending on the tasks it covered. Read the callback's source to tell which. |
| `on_success_callback` | Notification: `email_notifications.on_success` / `webhook_notifications.on_success`. Side effect: a final task with `run_if: ALL_SUCCESS`. |
| `on_retry_callback` / `on_execute_callback` / `on_skipped_callback` | *(no equivalent per attempt; `webhook_notifications.on_start` covers run start only)*; flag. |
| `sla` | *(no direct equivalent -- use monitoring/alerts)* |
| `catchup` | Unset means `[scheduler] catchup_by_default`: `True` in Airflow 2, `False` in Airflow 3; ask when the version or setting is unknown. `catchup=True` → use native [Databricks backfill](https://docs.databricks.com/aws/en/jobs/backfill-jobs) to replay history (requires `{{ ds }}` mapped to a job parameter — see the execution-date section); `catchup=False` (the Airflow 3 default) → no backfill. Note the expectation in MIGRATION_NOTES.md. |

Related DAG-level settings:

| Airflow DAG setting | DABs Equivalent |
|---|---|
| `dagrun_timeout` | A static positive `timedelta` maps to Job `timeout_seconds`. Dynamic values require manual resolution. |
| `max_active_runs` | `max_concurrent_runs`. Unset means `[core] max_active_runs_per_dag` (16 by default), while Databricks defaults to 1: keep 1 with `queue.enabled: true` unless the DAG relied on overlapping runs, and record the change. |
| `max_active_tasks` / `concurrency` | *(no per-job task-parallelism limit)*. Flag when the value is below the DAG's widest parallel stage and the limit protects an external system. |
| `tags` | Job `tags`, one key per tag with an empty value (`navision: ""`); at most 25. |
| DAG-level callbacks (`on_failure_callback`, `on_success_callback`) | Job-level `email_notifications` / `webhook_notifications`, or a final task, per the `default_args` rows above. |
| `sla_miss_callback` | `None` is a no-op. An active arbitrary callback has no direct mapping; configure a Job `health.rules` `RUN_DURATION_SECONDS` threshold plus email/webhook notification when that preserves the intent, otherwise migrate the callback explicitly. |
| `max_consecutive_failed_dag_runs` | `0` is a no-op. A positive automatic-pause threshold has no Jobs equivalent and requires external monitoring/control; do not substitute `max_concurrent_runs`, which governs overlap rather than failure history. |

---

## `trigger_rule` → `run_if` Mapping

Lakeflow `run_if` takes exactly six values: `ALL_SUCCESS`, `ALL_DONE`, `NONE_FAILED`,
`AT_LEAST_ONE_SUCCESS`, `ALL_FAILED`, `AT_LEAST_ONE_FAILED`. Airflow has more trigger rules than
that, so some map exactly, some are approximations that must be recorded, and the rest have no
faithful mapping and must be flagged.

**Exact:**

| Airflow `trigger_rule` | `run_if` |
|---|---|
| `all_success` (default) | `ALL_SUCCESS` (omit — it is the default) |
| `all_done` | `ALL_DONE` |
| `all_failed` | `ALL_FAILED` |
| `one_success` | `AT_LEAST_ONE_SUCCESS` |
| `one_failed` | `AT_LEAST_ONE_FAILED` |

**Approximate — map, but record the behavioral delta in `MIGRATION_NOTES.md`:**

| Airflow `trigger_rule` | `run_if` | Delta to record |
|---|---|---|
| `none_failed` | `NONE_FAILED` | Confirm skip semantics for the specific fan-in. |
| `none_failed_min_one_success` | `NONE_FAILED` | With [all inputs excluded](https://docs.databricks.com/aws/en/jobs/run-if), the join is excluded. Check that skips translate to exclusions. Upstream failures and successful no-ops behave differently. `AT_LEAST_ONE_SUCCESS` is the wrong substitute — it allows the task to run while another upstream has failed. |
| `none_failed_or_skipped` (deprecated alias) | `NONE_FAILED` | Same as `none_failed_min_one_success`. |

**Flag — no faithful mapping; use a `condition_task` or surface for manual review:**

`always` / `dummy` (Airflow runs regardless of upstream state, *including upstreams that never ran*;
`ALL_DONE` still waits for upstreams to reach a terminal state), `none_skipped`, `all_skipped`,
`one_done`, and the setup/teardown-specific rules. `all_skipped` mapped to the default inverts to its
opposite condition — it would run only when upstreams *succeeded*.

> An unrecognized or dynamically-computed `trigger_rule` must be flagged, never defaulted. A default
> of `ALL_SUCCESS` is indistinguishable from a correctly-mapped `all_success`, which hides the loss.

---

## Execution date (`{{ ds }}` / `execution_date`) semantics and backfill

Airflow's `{{ ds }}`/`execution_date` has **no single Databricks equivalent** — its correct mapping
depends on what the DAG *means* by it, and the wrong choice silently processes the wrong data (most
dangerously under backfill). Decide the semantics per DAG before mapping, and **ask the user when it
is ambiguous** — do not default silently.

**Step 1 — classify the intent of each `{{ ds }}` use:**

- **Wall-clock / "today's data"** — the task just wants the date the run happens on, with no
  historical-replay meaning. Rare in scheduled ETL. → default the parameter to
  `{{job.start_time.iso_date}}` (actual execution start).
- **Logical interval / partition key** — `{{ ds }}` identifies *which* data window is being processed
  (a `WHERE date = '{{ ds }}'` filter, a partition path `.../{{ ds }}/...`, an incremental cursor).
  This is the common case and the one that must survive backfill. → default the parameter to
  **`{{job.trigger.time.iso_date}}`** (the scheduled trigger time), not `start_time` — `start_time`
  drifts with queue delay and retries.

  > Airflow 2 vs Databricks convention: an Airflow 2 scheduled run's `logical_date` is the **start of
  > the data interval** (typically one period *behind* the run's fire time), while Databricks
  > `{{job.trigger.time}}` and Airflow 3's `CronTriggerTimetable` `logical_date` are the **fire time**.
  > If the DAG's `{{ ds }}` relied on the Airflow 2 "process the previous interval" convention,
  > confirm the intended window with the user and offset in code if needed; flag when unsure.

> `{{job.trigger.time}}` is defined for **cron/scheduled** runs. If the DAG's schedule became an
> **event trigger** (`file_arrival`, `table_update`, `continuous`) — e.g. a cron+sensor collapsed to
> file arrival — there is no scheduled logical date: `{{job.trigger.time}}` is not a reliable source.
> [`{{job.trigger.file_arrival.location}}`](https://docs.databricks.com/aws/en/jobs/dynamic-value-references) identifies the monitored storage location. A single run can pick up files for several business dates. Derive the affected dates from actual file paths, records or a batch manifest using the source timezone. For a backfill, select the requested business date across ingestion runs and restrict the target write to that same date. Define what happens on empty input and test that a late file and a retry leave neighboring dates unchanged. If the partition rule is unknown, request it before generating a date-sensitive replacement.

**Step 2 — always make it a real job parameter (backfill resilience).** Whichever default you choose,
`{{ ds }}` must map to a named **job parameter** (e.g. `run_date`), never a hardcoded date or an
inline `{{job.start_time...}}` buried in a task. Native [Databricks backfill](https://docs.databricks.com/aws/en/jobs/backfill-jobs)
replays a job over a historical range by **overriding an existing date/time job parameter** per
replayed window with `{{backfill.iso_date}}` (the replayed run's scheduled trigger date, not Airflow's prior data-interval date). What makes a job
backfillable is that such a parameter **exists** to be overridden — a job that hardcodes the date or
computes it inline from `{{job.start_time...}}` gives backfill nothing to override, so history cannot
be replayed for the right window. (During a backfill the override wins regardless of the parameter's
default; the default only governs **normal** runs — which is why a logical/partition date should
default to `{{job.trigger.time.iso_date}}`, not `{{job.start_time.iso_date}}`, whose drift on delayed
or retried runs would process the wrong date.) So: expose `run_date`, default it to the Step-1 choice,
and record in `MIGRATION_NOTES.md` that a backfill should override `run_date` with `{{backfill.iso_date}}`. If the migration preserves an Airflow 2 previous-interval offset by keeping `run_date` empty and deriving it from a separate trigger/logical-instant parameter, the backfill must instead override that trigger/logical-instant parameter with `{{backfill.iso_date}}`; overriding `run_date` would bypass the offset and replay the wrong partition. (Backfills always run the whole job; **pipeline tasks are not parameterized**
and run as-is, so a pipeline-only workload can't carry a backfill date — flag it.)

## Jinja Template Variable Conversion

Airflow Jinja variables used in operators/SQL need conversion to DABs dynamic value references.

> Dynamic value references belong in PARAMETER values (`base_parameters`, `sql_task.parameters`, task `parameters` lists) — never inline in SQL files. SQL files use `:name` parameter markers whose values are supplied via `sql_task.parameters` (see `references/dab-schema-reference.md`).

| Airflow Jinja | DABs Equivalent | Notes |
|---|---|---|
| `{{ ds }}` | `{{job.parameters.run_date}}` | Define `run_date` as a job parameter (so backfill can override it). Default `{{job.trigger.time.iso_date}}` for a logical/partition date on a scheduled job (correct on normal runs); `{{job.start_time.iso_date}}` only for wall-clock "today" semantics or an event-triggered job. See the semantics + backfill section above. |
| `{{ ds_nodash }}` | *(compute in notebook)* | No direct equivalent. Derive from `run_date` in code. |
| `{{ execution_date }}` | `{{job.parameters.run_date}}` | Same as `ds`; classify wall-clock vs logical per the section above. |
| `{{ prev_ds }}` | *(compute in notebook)* | No direct equivalent. Calculate in code. |
| `{{ next_ds }}` | *(compute in notebook)* | No direct equivalent. Calculate in code. |
| `{{ params.x }}` | `{{job.parameters.x}}` | Define as job parameter |
| `{{ var.value.x }}` | `${var.x}` | Define as bundle variable |
| `{{ task_instance.xcom_pull(...) }}` | `{{tasks.<key>.values.<name>}}` | Use `dbutils.jobs.taskValues.set/get` |
| `{{ run_id }}` | `{{job.run_id}}` | Direct mapping |
| `{{ dag.dag_id }}` | `${bundle.name}` or hardcode | Bundle name is typically the DAG equivalent |
| `{{ macros.ds_add(ds, -1) }}` | *(compute in notebook)* | No macro support. Calculate in Python/SQL. |
