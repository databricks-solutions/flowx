#!/usr/bin/env bash
# Recreates the long-lived ADF factories listed in .github/adf-factories.json when the sandbox sweep removes them.
# Uses the ambient az login. Stops any running trigger and never starts one or runs a pipeline.
set -euo pipefail

config=${ADF_FACTORIES_CONFIG:-$(dirname "$0")/../adf-factories.json}
api=2018-06-01
types="integrationRuntime:integrationRuntimes linkedService:linkedservices dataset:datasets dataflow:dataflows pipeline:pipelines trigger:triggers"

log() { printf '==> %s\n' "$*"; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

subscription=$(az account show --query id -o tsv)
resource_group=$(jq -r .resource_group "$config")
location=$(jq -r .location "$config")
days=$(jq -r .lifetime_days "$config")
delete_after=$(date -u -v+"${days}"d +%F 2>/dev/null || date -u -d "+${days} days" +%F)
rg_url="https://management.azure.com/subscriptions/${subscription}/resourceGroups/${resource_group}"

tags() { jq -c --arg purpose "$1" --arg date "$delete_after" '.tags + {purpose: $purpose, deleteAfter: $date, removeAfter: $date}' "$config"; }

list() {
  local url="$1?api-version=${api}" page
  while [[ -n "$url" ]]; do
    page=$(az rest --method get --url "$url" -o json)
    jq -c '.value[]' <<<"$page"
    url=$(jq -r '.nextLink // empty' <<<"$page")
  done
}

stop_triggers() {
  local url=$1 name
  while IFS= read -r name; do
    az rest --method post --url "${url}/triggers/${name}/stop?api-version=${api}" -o none
    log "stopped trigger ${name}"
  done < <(list "${url}/triggers" | jq -r 'select(.properties.runtimeState != "Stopped") | .name')
}

healthy() {
  local spec=$1 url=$2 repo=$3 pair want
  az rest --method get --url "${url}?api-version=${api}" -o json 2>/dev/null |
    jq -e --argjson want "$repo" '.properties.repoConfiguration as $have | all($want | to_entries[]; $have[.key] == .value)' >/dev/null ||
    return 1
  for pair in $types; do
    want=$(jq -r --arg type "${pair%%:*}" '.counts[$type] // 0' <<<"$spec")
    [[ "$(list "${url}/${pair##*:}" | jq -s length)" == "$want" ]] || return 1
  done
  list "${url}/triggers" | jq -se 'all(.properties.runtimeState == "Stopped")' >/dev/null
}

clone() {
  local helper='!f() { echo username=x-access-token; echo "password=${ADF_REPOS_TOKEN:-}"; }; f'
  git -c credential.helper= -c credential.helper="$helper" clone --quiet --depth 1 --branch "$2" "https://github.com/$1.git" "$3"
}

deploy_type() {
  local url=$1 dir=$2 pending failed file name error
  pending=$(find "$dir" -maxdepth 1 -name '*.json' | sort)
  while [[ -n "$pending" ]]; do
    failed=''
    while IFS= read -r file; do
      name=$(jq -r .name "$file")
      if error=$(az rest --method put --url "${url}/${name}?api-version=${api}" --body "$(jq -c '{properties}' "$file")" -o none 2>&1); then
        log "deployed $(basename "$dir")/${name}"
      else
        failed+="${file}"$'\n'
      fi
    done <<<"$pending"
    failed=${failed%$'\n'}
    [[ "$failed" != "$pending" ]] || die "could not deploy $(echo "$failed" | wc -l | tr -d ' ') object(s) from ${dir}: ${error}"
    pending=$failed
  done
}

ensure_factory() {
  local spec=$1 name url repo checkout root pair
  name=$(jq -r .name <<<"$spec")
  url="${rg_url}/providers/Microsoft.DataFactory/factories/${name}"
  repo=$(jq -c '{type: "FactoryGitHubConfiguration", accountName: (.repo | split("/")[0]),
    repositoryName: (.repo | split("/")[1]), collaborationBranch: .collaboration_branch, rootFolder: .root}' <<<"$spec")
  if healthy "$spec" "$url" "$repo"; then
    log "${name} is healthy"
    return
  fi
  log "restoring ${name}"
  checkout=$(mktemp -d)
  trap "rm -rf '${checkout}'" EXIT
  clone "$(jq -r .repo <<<"$spec")" "$(jq -r .branch <<<"$spec")" "$checkout" || die "could not clone $(jq -r .repo <<<"$spec")"
  az rest --method put --url "${url}?api-version=${api}" -o none --body "$(jq -nc --arg location "$location" \
    --argjson tags "$(tags "$(jq -r .purpose <<<"$spec")")" --argjson repo "$repo" \
    '{location: $location, tags: $tags, identity: {type: "SystemAssigned"}, properties: {repoConfiguration: $repo}}')"
  stop_triggers "$url"
  root="${checkout}$(jq -r '.root | rtrimstr("/")' <<<"$spec")"
  for pair in $types; do
    [[ ! -d "${root}/${pair%%:*}" ]] || deploy_type "${url}/${pair##*:}" "${root}/${pair%%:*}"
  done
  stop_triggers "$url"
  healthy "$spec" "$url" "$repo" || die "${name} does not match ${config} or has a running trigger after deploy"
  log "${name} restored"
}

if [[ "$(az group exists --name "$resource_group")" != true ]]; then
  log "creating resource group ${resource_group}"
  az rest --method put --url "${rg_url}?api-version=2021-04-01" -o none \
    --body "$(jq -nc --arg location "$location" --argjson tags "$(tags "$(jq -r .tags.purpose "$config")")" '{location: $location, tags: $tags}')"
fi
status=0
while IFS= read -r spec; do (ensure_factory "$spec") || status=1; done < <(jq -c '.factories[]' "$config")
exit "$status"
