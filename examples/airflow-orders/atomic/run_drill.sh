#!/usr/bin/env bash
set -euo pipefail

: "${DATABRICKS_CONFIG_PROFILE:?Select a development workspace}"
: "${SCHEMA:?Supply the disposable orders_atomic schema}"
[[ "$SCHEMA" =~ ^orders_atomic_[a-z0-9]+$ ]] || exit 1
example="$(cd "$(dirname "$0")" && pwd)"
runner="${UV_BIN:-$(command -v uv)}"
receipts="$(dirname "$PWD")/receipts"
mkdir "$receipts"
databricks bundle summary -t dev -o json >"$receipts/summary.json"
cd "$receipts"
jq -e --arg prefix "$SCHEMA" '
  (.resources.jobs | keys) == ["atomic_orders","ingest_orders","inspect_orders","seed","transform_orders"]
  and (.resources.jobs | to_entries | all(. as $job | $job.value.name | endswith(" " + $prefix + "_" + $job.key)))
' summary.json >/dev/null
parent="$(jq -er .resources.jobs.atomic_orders.id summary.json)"
inspector="$(jq -er .resources.jobs.inspect_orders.id summary.json)"

submit_batch() {
    local request
    request="$(jq -cn --argjson job "$parent" --arg token "$SCHEMA-$1" --arg day "$2" --arg mode "$3" \
        '{job_id:$job,idempotency_token:$token,job_parameters:{business_date:$day,scenario:$mode}}')"
    databricks jobs run-now --no-wait --json "$request" -o json >"${4:-$1}.json"
}

wait_for_orders() {
    local run_id result
    run_id="$(jq -er .run_id "$1.json")"
    echo "Waiting for $1 run $run_id"
    for ((poll=0; poll<100; poll++)); do
        databricks jobs get-run "$run_id" -o json >"$1-run.json"
        result="$(jq -r '.state.result_state // empty' "$1-run.json")"
        if [[ -n "$result" ]]; then
            echo "$1 finished with $result"
            [[ "$result" == "${2:-SUCCESS}" ]]
            return
        fi
        sleep 10
    done
    echo "Timeout waiting for $run_id. Check active runs before cleanup." >&2
    return 1
}

databricks jobs run-now "$(jq -er .resources.jobs.seed.id summary.json)" --no-wait -o json >seed.json
wait_for_orders seed
submit_batch first 2026-12-01 race
submit_batch first 2026-12-01 race retry
jq -es '.[0].run_id == .[1].run_id' first.json retry.json >/dev/null
submit_batch duplicate 2026-12-01 race
submit_batch second 2026-12-02 race
for name in first duplicate second; do wait_for_orders "$name"; done

databricks jobs run-now "$inspector" --no-wait -o json >before.json
wait_for_orders before
submit_batch replay 2026-12-01 replay
submit_batch conflict 2026-12-01 conflict
wait_for_orders replay
wait_for_orders conflict FAILED
databricks jobs run-now "$inspector" --no-wait -o json >after.json
wait_for_orders after
"$runner" run --no-project --python 3.12 python "$example/verify.py" | tee evidence.json
