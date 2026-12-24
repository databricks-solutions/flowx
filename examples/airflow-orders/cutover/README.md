# How do I transfer a schedule from Airflow to Lakeflow Jobs and roll back?

Give one caller responsibility for each batch. Stop submissions, drain active work and compare the expected dates with what was published. Enable the new trigger only after resolving discrepancies. To reverse the transfer, pause Jobs first and repeat the same checks. A successful December 2 run does not prove December 1 was processed.

This drill uses the [hybrid parent](../hybrid/README.md) and two synthetic business dates. Airflow runs locally through `DAG.test()` and submits real serverless Jobs runs. A single native UTC schedule exercises the Jobs scheduler. The example has no running Airflow scheduler. Stopping local invocations is the source-side freeze. The managed-service steps below require separate verification on your service.

## Which files do I need from managed Airflow?

| Service | Source of truth | Check before moving the caller |
| --- | --- | --- |
| [Amazon MWAA](https://docs.aws.amazon.com/mwaa/latest/userguide/working-dags.html) | Deployed S3 DAG prefix, plugin ZIP, requirements and startup script versions | Check the execution role, VPC egress, installed provider and configured secrets backend. [MWAA Serverless](https://docs.aws.amazon.com/mwaa/latest/mwaa-serverless-userguide/what-is-mwaa-serverless.html) workflow YAML needs a separate review. flowx Airflow discovery expects Python DAGs. |
| [Cloud Composer / Managed Service for Apache Airflow](https://docs.cloud.google.com/composer/docs/composer-3/manage-dags) | Synced environment bucket, image, packages and any supporting Python modules | Verify worker sync, service account, private access and remaining BigQuery or Dataproc work. |
| [ADF Workflow Orchestration Manager](https://learn.microsoft.com/en-us/previous-versions/azure/data-factory/concepts-workflow-orchestration-manager) or [Microsoft Fabric Apache Airflow jobs](https://learn.microsoft.com/en-us/fabric/data-factory/apache-airflow-jobs-concepts) | Identify the service first. Export the imported or Git-backed DAG code and dependency settings. | Confirm runtime, secret backend and network support for that service. Microsoft directs new deployments to Fabric. Visual ADF pipeline JSON belongs to the ADF migration path. |
| [Astronomer Astro](https://www.astronomer.io/docs/astro/deploy-project-image) | Match the running image with the latest DAG-only deploy, Runtime, Dockerfile, packages, plugins and project files | Check environment and connection scopes, worker queues and private network routes. Inventory Cosmos separately if used. |

For each source, record connection IDs, versions and identity mappings without exporting credentials. Test the installed [Databricks provider](https://docs.databricks.com/aws/en/jobs/how-to/use-airflow-with-jobs) from a worker against an isolated job. Check both the caller's permission to submit the job and the job identity's access to data. Keep credentials in the configured secret backend. A storage credential, Unity Catalog connection and application secret serve different purposes.

### Check for missing DAGs before converting

Take a scoped, complete list of DAG IDs from the live service, after sync, and inspect import errors separately. Save a JSON array of objects with a `dag_id` field. Compare against the same scope in flowx. This example uses the three IDs in the original [orders source](../dags/orders.py). For an isolated local Airflow 3.1.5 environment pointed at that directory you can obtain these with `airflow dags list --local -o json | jq '[.[] | {dag_id}]'`. A local parse alone cannot detect a stale deployed revision.

From the repository root, set `LOCAL_RUN` to the directory printed by [run.sh](../run.sh). For a managed migration, substitute the actual service export and its discovery inventory.

```bash
EXAMPLE="$PWD/examples/airflow-orders"
uv run --no-project --python 3.12 python "$EXAMPLE/cutover/preflight.py" deployed.json "$LOCAL_RUN/orders/metadata/inventory.json"
uv run --no-project --python 3.12 --with pyyaml --with pytest python -m pytest -q "$EXAMPLE/cutover"
```

[preflight.py](preflight.py) exits with a failure for missing, extra, duplicate, excluded, unresolved or dynamically named DAGs. A clean result establishes ID agreement and static readiness only. Match deployed revisions and verify worker imports, task behavior, data access and time semantics separately.

## Rehearse a failed handoff on a disposable development bundle

Start with a fresh [hybrid deployment](../hybrid/README.md#reproduce-the-development-test). Stop after setting `ORDERS_JOB_ID` and the Airflow connection, before the first provider invocation. Keep the same shell variables and working directory. This uses billable compute. The scripts expect the four demo jobs, one dedicated volume and no other callers. [handoff.py](handoff.py) reads the workspace and edits only the local parent YAML. Review and deploy each change explicitly.

```bash
set -euo pipefail
cd "$WORK/bundle"
handoff_orders() {
    uv run --no-project --python 3.12 --with pyyaml python "$EXAMPLE/cutover/handoff.py" "$@"
}
deploy_orders() {
    databricks bundle validate --strict -t dev -o json | jq '.resources.jobs.daily_orders | {schedule, parameters}'
    databricks bundle deploy -t dev
    databricks jobs get "$ORDERS_JOB_ID" -o json | jq '.settings | {schedule, parameters}'
}
bash "$EXAMPLE/hybrid/run_bridge.sh" 2026-12-02 --validation true
databricks fs cp -r "dbfs:$ROOT/2026-12-02" "$WORK/before"
diff -r "$LOCAL_RUN/baseline/2026-12-02" "$WORK/before"
```

**Freeze the caller.** Wait for the bridge to exit. In a managed environment, pause the source DAG and freeze other submitters. Account for deferred tasks, queued runs, retries, downstream jobs and external writes. The flag `--caller-stopped` is your assertion that this step is complete. The script checks the four deployed Jobs and their active runs. These point-in-time reads cannot prevent another writer from starting.

**Stage the missing date.** Change the date on the December 1 close while preserving its count and amount. This should fail before ingest. The script uses a seven-field Quartz expression with a year so it fires once, about two minutes after staging. The pinned job default applies to every caller during this window. Never use it for recurring runs.

```bash
jq '.business_date = "2026-12-02"' "$EXAMPLE/fixtures/2026-12-01/close.json" >"$WORK/stale.json"
databricks fs cp "$WORK/stale.json" "dbfs:$ROOT/2026-12-01/close.json" --overwrite
handoff_orders stage --caller-stopped
deploy_orders
```

Confirm `PAUSED` and December 1 in both outputs. If the window is too short, use `handoff_orders remove --caller-stopped`, deploy, then stage and deploy again. An explicit [resource setting can override development-mode pausing](https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes#presets).

```bash
handoff_orders enable --caller-stopped
deploy_orders
```

Verify `UNPAUSED`. Check the run list until the parent shows a new `PERIODIC` run. Do not click **Run now**. Record its ID in `SCHEDULED_RUN_ID`. If the schedule fails to fire, pause it and investigate before attempting a replay.

```bash
databricks jobs list-runs --job-id "$ORDERS_JOB_ID" -o json | jq '[.[] | {run_id, trigger, state}]'
```

**Roll back.** Pause as soon as the scheduled run appears. The in-flight run continues. Wait until it is terminal. The check should reject any active schedule or undrained run. Inspect the readiness task output for the wrong business date, verify publication was blocked and confirm there is no December 1 gold file. Any other failure requires investigation.

```bash
handoff_orders pause
deploy_orders
databricks jobs get-run "$SCHEDULED_RUN_ID" -o json | jq '[.tasks[] | {task_key, run_id, state}]'
databricks fs ls "dbfs:$ROOT/2026-12-01"
```

Once the checks pass, remove the temporary trigger and default, restore the close and capture the one remaining date.

```bash
handoff_orders remove --caller-stopped
deploy_orders
databricks fs cp "$EXAMPLE/fixtures/2026-12-01/close.json" "dbfs:$ROOT/2026-12-01/close.json" --overwrite
handoff_orders check --caller-stopped >"$WORK/rollback.json"
day="$(jq -er 'select(.deployed_schedule == null and .unpublished == ["2026-12-01"]) | .unpublished[0]' "$WORK/rollback.json")"
bash "$EXAMPLE/hybrid/run_bridge.sh" "$day" --validation true
handoff_orders check --caller-stopped | jq -e '.unpublished == [] and .deployed_schedule == null'
for day in 2026-12-01 2026-12-02; do
    databricks fs cp -r "dbfs:$ROOT/$day" "$WORK/$day"
    diff -r "$LOCAL_RUN/baseline/$day" "$WORK/$day"
done
diff -r "$WORK/before" "$WORK/2026-12-02"
```

Save run IDs, deployed settings and comparison results. Follow [cleanup](../hybrid/README.md#cleanup-and-cutover) in the same bundle directory even if the test fails. Keep the source frozen until the new trigger is off and all writes have drained.

In production, use an independent expected-batch manifest and durable publication records. The demo treats a matching synthetic gold summary as committed and compares all files after replay. For multiple writers, test [atomic publication and competing backfills](../atomic/README.md) and deduplicate downstream effects by batch. Check source catchup, event backlog, retries and notifications before resuming it. Retire the original environment only after the rollback window closes and every other DAG has an owner.
