"""Offline checks for the script and workflow that restore the long-lived ADF factories."""

from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPOSITORY_ROOT = Path(__file__).parents[2]
SCRIPT = REPOSITORY_ROOT / ".github" / "scripts" / "ensure-adf-factories.sh"
CONFIG = REPOSITORY_ROOT / ".github" / "adf-factories.json"
WORKFLOW = REPOSITORY_ROOT / ".github" / "workflows" / "adf-factories.yml"
INTEGRATION_WORKFLOW = WORKFLOW.with_name("integration.yml")
OBJECT_TYPES = ("integrationRuntime", "linkedService", "dataset", "dataflow", "pipeline", "trigger")
AZ_STUB = """#!/usr/bin/env bash
set -euo pipefail
method='' url='' body=''
while (($#)); do
  case "$1" in
    --method) method=$2; shift 2 ;;
    --url) url=$2; shift 2 ;;
    --body) body=$2; shift 2 ;;
    *) shift ;;
  esac
done
path=${url#*/factories/}
path=${path%%\\?*}
echo "${method:-cli} ${url}" >> "$CALL_LOG"
if [[ "$method" == put ]]; then
  if [[ "$url" != */factories/* ]]; then exit 0; fi
  if [[ "$path" != */* ]]; then printf '%s' "$body" > "$STATE/factory-$path"; exit 0; fi
  name=${path##*/}
  collection=${path%/*}
  if grep -qx "$name" "$STATE/${collection//\\//_}.started" 2>/dev/null; then
    echo "cannot update a started trigger" >&2; exit 1
  fi
  if [[ " ${STUB_ALWAYS_FAIL:-} " == *" $name "* ]]; then echo "reference not found" >&2; exit 1; fi
  if [[ -n "${STUB_NEEDS:-}" && "$name" == "${STUB_NEEDS%%:*}" ]] && ! grep -q "/${STUB_NEEDS##*:}?" "$CALL_LOG"; then
    echo "referenced object not found" >&2; exit 1
  fi
  printf '%s\\n' "$name" >> "$STATE/${collection//\\//_}"
  exit 0
fi
if [[ "$method" == post && "$path" == */stop ]]; then
  trigger=${path%/stop}
  collection=${trigger%/*}
  started="$STATE/${collection//\\//_}.started"
  grep -vx "${trigger##*/}" "$started" > "$started.next" || true
  mv "$started.next" "$started"
  exit 0
fi
if [[ "$method" == get ]]; then
  if [[ "$path" != */* ]]; then
    [[ -f "$STATE/factory-$path" ]] || exit 3
    jq '{properties: {repoConfiguration: .properties.repoConfiguration}}' "$STATE/factory-$path"
  else
    file="$STATE/${path//\\//_}"
    names=$([[ -f "$file" ]] && sort -u "$file" || true)
    started=$([[ -f "$file.started" ]] && cat "$file.started" || true)
    jq -Rn --arg started "$started" '($started | split("\\n")) as $running
      | {value: [inputs | select(length > 0)
        | {name: ., properties: {runtimeState: (if IN($running[]; .) then "Started" else "Stopped" end)}}]}' <<<"$names"
  fi
  exit 0
fi
exit 92
"""
AZ_WRAPPER = """#!/usr/bin/env bash
set -euo pipefail
case "$*" in
  "account show --query id -o tsv") echo "00000000-0000-0000-0000-000000000001"; exit 0 ;;
  "group exists --name "*) echo "${STUB_GROUP_EXISTS:-false}"; exit 0 ;;
  rest\\ *) shift; exec "$(dirname "$0")/az-rest" "$@" ;;
esac
echo "unexpected az $*" >> "$CALL_LOG"
exit 93
"""
GIT_STUB = """#!/usr/bin/env bash
set -euo pipefail
echo "git $*" >> "$CALL_LOG"
helper=''
while [[ "$1" == -c ]]; do helper=${2#credential.helper=}; shift 2; done
[[ "$1" == clone ]] || exit 94
[[ -z "$helper" ]] || sh -c "${helper#!}" helper get > "$STATE/credential"
destination=${@: -1}
url=${@: -2:1}
repository=$(basename "$url" .git)
echo "clone $url" >> "$CALL_LOG"
[[ -d "$FIXTURES/$repository" ]] || { echo "Repository not found." >&2; exit 128; }
cp -R "$FIXTURES/$repository/." "$destination"
"""


@pytest.fixture
def harness(tmp_path: Path) -> dict[str, Path]:
    """Provide stub az and git commands that record every call and keep factory state on disk."""
    if shutil.which("jq") is None:
        pytest.skip("jq is required for the ensure-adf-factories tests")
    binaries = tmp_path / "bin"
    state = tmp_path / "state"
    fixtures = tmp_path / "fixtures"
    for directory in (binaries, state, fixtures):
        directory.mkdir()
    for name, text in (("az", AZ_WRAPPER), ("az-rest", AZ_STUB), ("git", GIT_STUB)):
        (binaries / name).write_text(text, encoding="utf-8")
        (binaries / name).chmod(0o755)
    _write_repository(
        fixtures / "fixture-repo",
        {
            "integrationRuntime": ["AutoResolveIntegrationRuntime"],
            "linkedService": ["ls_child", "ls_parent"],
            "dataset": ["ds_one"],
            "pipeline": ["pl_one", "pl_two"],
            "trigger": ["tr_one"],
        },
    )
    _write_repository(fixtures / "demo-repo", {"linkedService": ["ls_demo"], "pipeline": ["pl_demo"]})
    config = tmp_path / "config.json"
    config.write_text(
        json.dumps(
            {
                "resource_group": "test-rg",
                "location": "eastus",
                "lifetime_days": 30,
                "tags": {"owner": "owner@example.com", "createdBy": "fe-cloudtools", "purpose": "tests"},
                "factories": [
                    _factory(
                        "fixture-adf",
                        "fixture-repo",
                        {"integrationRuntime": 1, "linkedService": 2, "dataset": 1, "pipeline": 2, "trigger": 1},
                    ),
                    _factory("demo-adf", "demo-repo", {"linkedService": 1, "pipeline": 1}),
                ],
            }
        ),
        encoding="utf-8",
    )
    return {"bin": binaries, "state": state, "fixtures": fixtures, "config": config, "log": tmp_path / "calls"}


def test_missing_factories_are_created_with_identity_repo_and_tags(harness: dict[str, Path]) -> None:
    """A swept resource group comes back with both factories, each linked to its repository."""
    result = _run(harness)

    assert result.returncode == 0, result.stderr
    calls = _calls(harness)
    assert any(
        call.startswith("put ") and call.endswith("/resourceGroups/test-rg?api-version=2021-04-01") for call in calls
    )
    factory = json.loads((harness["state"] / "factory-fixture-adf").read_text(encoding="utf-8"))
    assert factory["identity"] == {"type": "SystemAssigned"}
    assert factory["properties"]["repoConfiguration"] == {
        "type": "FactoryGitHubConfiguration",
        "accountName": "owner",
        "repositoryName": "fixture-repo",
        "collaborationBranch": "dev",
        "rootFolder": "/",
    }
    assert factory["tags"]["owner"] == "owner@example.com"
    assert factory["tags"]["createdBy"] == "fe-cloudtools"
    assert factory["tags"]["purpose"] == "fixture"
    assert factory["tags"]["deleteAfter"] == factory["tags"]["removeAfter"]


def test_objects_deploy_in_dependency_order_and_nothing_runs(harness: dict[str, Path]) -> None:
    """Objects go in runtime, linked service, dataset, data flow, pipeline, trigger order, and no run is started."""
    _run(harness)

    object_puts = [call for call in _calls(harness) if call.startswith("put ") and "/factories/fixture-adf/" in call]
    collections = [call.split("/factories/fixture-adf/")[1].split("/")[0] for call in object_puts]
    order = ["integrationRuntimes", "linkedservices", "datasets", "dataflows", "pipelines", "triggers"]
    assert collections == sorted(collections, key=order.index)
    assert not [call for call in _calls(harness) if "createRun" in call or "/start" in call]


def test_healthy_factories_are_left_alone(harness: dict[str, Path]) -> None:
    """A second run against restored factories makes no writes and clones nothing."""
    _run(harness)
    harness["log"].unlink()

    result = _run(harness, STUB_GROUP_EXISTS="true")

    assert result.returncode == 0, result.stderr
    assert "fixture-adf is healthy" in result.stdout
    assert "demo-adf is healthy" in result.stdout
    assert not [call for call in _calls(harness) if call.startswith(("put ", "clone "))]


def test_started_triggers_are_stopped_before_update_and_verified(harness: dict[str, Path]) -> None:
    """A trigger someone started makes the factory unhealthy, and the restore stops it before redeploying it."""
    _run(harness)
    (harness["state"] / "fixture-adf_triggers.started").write_text("tr_one\n", encoding="utf-8")
    harness["log"].unlink()

    result = _run(harness, STUB_GROUP_EXISTS="true")

    assert result.returncode == 0, result.stderr
    assert "restoring fixture-adf" in result.stdout
    assert "stopped trigger tr_one" in result.stdout
    assert "demo-adf is healthy" in result.stdout
    calls = _calls(harness)
    stop = calls.index(next(call for call in calls if call.startswith("post ") and "/triggers/tr_one/stop" in call))
    update = calls.index(next(call for call in calls if call.startswith("put ") and "/triggers/tr_one?" in call))
    assert stop < update
    assert (harness["state"] / "fixture-adf_triggers.started").read_text(encoding="utf-8") == ""


def test_repository_token_never_appears_in_commands_or_clone_url(harness: dict[str, Path]) -> None:
    """The token reaches git only through the credential helper's environment, never its arguments or remote URL."""
    token = "ghp_secret-token-value"

    result = _run(harness, ADF_REPOS_TOKEN=token)

    assert result.returncode == 0, result.stderr
    assert token not in harness["log"].read_text(encoding="utf-8")
    assert token not in result.stdout + result.stderr
    assert "clone https://github.com/owner/fixture-repo.git" in _calls(harness)
    credential = (harness["state"] / "credential").read_text(encoding="utf-8")
    assert credential == f"username=x-access-token\npassword={token}\n"


def test_objects_that_reference_later_objects_are_retried(harness: dict[str, Path]) -> None:
    """A linked service that needs another one deployed first succeeds on the next pass."""
    result = _run(harness, STUB_NEEDS="ls_child:ls_parent")

    assert result.returncode == 0, result.stderr
    assert "deployed linkedService/ls_child" in result.stdout


def test_one_broken_factory_does_not_block_the_other(harness: dict[str, Path]) -> None:
    """A missing source repository fails the run, the other factory is still restored, and no checkout is left."""
    shutil.rmtree(harness["fixtures"] / "fixture-repo")
    temporary = harness["state"].parent / "tmp"
    temporary.mkdir()

    result = _run(harness, TMPDIR=str(temporary))

    assert result.returncode == 1
    assert "could not clone owner/fixture-repo" in result.stderr
    assert not (harness["state"] / "factory-fixture-adf").exists()
    assert "demo-adf restored" in result.stdout
    assert not list(temporary.iterdir())


def test_objects_that_never_deploy_fail_instead_of_looping(harness: dict[str, Path]) -> None:
    """An object that fails on every pass stops the factory with the Azure error."""
    result = _run(harness, STUB_ALWAYS_FAIL="pl_two")

    assert result.returncode == 1
    assert "reference not found" in result.stderr


def test_shipped_config_lists_every_object_type() -> None:
    """Each configured factory names its repo, branch, and an expected count for every object type."""
    config = json.loads(CONFIG.read_text(encoding="utf-8"))
    assert {"owner", "createdBy"} <= config["tags"].keys()
    for factory in config["factories"]:
        assert {"name", "purpose", "repo", "branch", "collaboration_branch", "root"} <= factory.keys()
        assert set(factory["counts"]) == set(OBJECT_TYPES)


def test_workflow_signs_in_with_oidc_and_runs_nightly() -> None:
    """The workflow runs on a schedule or by hand, signs in with OIDC only, and calls the script."""
    workflow = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))
    triggers = workflow[True]
    assert triggers["schedule"] and "workflow_dispatch" in triggers
    job = workflow["jobs"]["ensure"]
    assert job["permissions"] == {"contents": "read", "id-token": "write"}
    login = next(step for step in job["steps"] if step.get("uses", "").startswith("azure/login@"))
    assert set(login["with"]) == {"client-id", "tenant-id", "subscription-id"}
    assert "secret" not in WORKFLOW.read_text(encoding="utf-8").replace("secrets.ADF_REPOS_TOKEN", "")
    assert any(step.get("run") == ".github/scripts/ensure-adf-factories.sh" for step in job["steps"])
    assert os.access(SCRIPT, os.X_OK)


def test_script_changes_do_not_trigger_the_live_integration_suite() -> None:
    """Editing the factory script must not start the expensive live integration run."""
    triggers = yaml.safe_load(INTEGRATION_WORKFLOW.read_text(encoding="utf-8"))[True]
    for event in ("push", "pull_request"):
        assert "!.github/scripts/ensure-adf-factories.sh" in triggers[event]["paths"]


def _factory(name: str, repository: str, counts: dict[str, int]) -> dict:
    return {
        "name": name,
        "purpose": name.removesuffix("-adf"),
        "repo": f"owner/{repository}",
        "branch": "dev",
        "collaboration_branch": "dev",
        "root": "/",
        "counts": {object_type: counts.get(object_type, 0) for object_type in OBJECT_TYPES},
    }


def _write_repository(root: Path, objects: dict[str, list[str]]) -> None:
    for folder, names in objects.items():
        (root / folder).mkdir(parents=True)
        for name in names:
            (root / folder / f"{name}.json").write_text(json.dumps({"name": name, "properties": {}}), encoding="utf-8")


def _run(harness: dict[str, Path], **environment: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [str(SCRIPT)],
        capture_output=True,
        text=True,
        check=False,
        env={
            "PATH": f"{harness['bin']}{os.pathsep}{os.environ['PATH']}",
            "ADF_FACTORIES_CONFIG": str(harness["config"]),
            "STATE": str(harness["state"]),
            "FIXTURES": str(harness["fixtures"]),
            "CALL_LOG": str(harness["log"]),
            **environment,
        },
    )


def _calls(harness: dict[str, Path]) -> list[str]:
    return harness["log"].read_text(encoding="utf-8").splitlines() if harness["log"].exists() else []
