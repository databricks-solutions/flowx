"""Tests for the fingerprint-bound Airflow agentic resolution workflow."""

from __future__ import annotations

import hashlib
import json
import shutil
from pathlib import Path

import pytest

import flowx.agentic as agentic_contract
from flowx.adapter.__main__ import main as adapter_main
from flowx.agentic import AgenticContractError, _validate_candidate, summarize_persisted_agentic_resolutions
from flowx.bundler.dab_writer import main as package_main
from flowx.reporting.coverage import build_coverage_rows
from flowx.sources.airflow.convert import main as airflow_convert
from flowx.sources.airflow.loader import discover_dags, load_airflow_dag
from flowx.sources.airflow.source_tree import mark_output_folder


def _write_source(tmp_path: Path, *, two_tasks: bool = False) -> Path:
    source = tmp_path / "dag.py"
    second = (
        "    second = KubernetesPodOperator(task_id='second', image='python:3.12')\n    pod >> second\n"
        if two_tasks
        else ""
    )
    source.write_text(
        "from airflow import DAG\n"
        "with DAG(dag_id='agentic') as dag:\n"
        "    pod = KubernetesPodOperator(task_id='pod', image='python:3.11', retries=2)\n"
        f"{second}",
        encoding="utf-8",
    )
    return source


def _prepare(tmp_path: Path, *, two_tasks: bool = False) -> tuple[Path, Path, dict]:
    source = _write_source(tmp_path, two_tasks=two_tasks)
    output = tmp_path / "output"
    assert airflow_convert(["--source-dir", str(source), "--output-dir", str(output)]) == 0
    report = output / ".work" / "translation_report.json"
    original = report.read_bytes()

    assert (
        adapter_main(
            [
                "resolve-agentic",
                "prepare",
                "--source",
                "airflow",
                "--source-path",
                str(source),
                "--report",
                str(report),
                "--output-dir",
                str(output),
            ]
        )
        == 0
    )
    assert report.read_bytes() == original
    gaps = json.loads((output / ".work" / "agentic" / "gaps.json").read_text(encoding="utf-8"))
    return source, output, gaps


def _prepare_source(source: Path, output: Path) -> list[dict]:
    assert airflow_convert(["--source-dir", str(source), "--output-dir", str(output)]) == 0
    report = output / ".work" / "translation_report.json"
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "prepare",
                "--source",
                "airflow",
                "--source-path",
                str(source),
                "--report",
                str(report),
                "--output-dir",
                str(output),
            ]
        )
        == 0
    )
    return json.loads((output / ".work" / "agentic" / "gaps.json").read_text(encoding="utf-8"))


def _write_files(root: Path, files: dict[str, str]) -> None:
    for relative, content in files.items():
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(content, encoding="utf-8")


def _candidate(gap: dict, *, source: str = "print('Migrated from Airflow')\n", status: str = "resolved") -> dict:
    if not source.startswith("# Databricks notebook source\n"):
        source = "# Databricks notebook source\n" + source
    generated_file = {
        "path": "task.py",
        "language": "python",
        "content": source,
        "sha256": hashlib.sha256(source.encode("utf-8")).hexdigest(),
    }
    dispositions = [
        {
            "name": argument["name"],
            "disposition": "preserved_by_flowx" if argument["preserved_by_flowx"] else "consumed",
            "rationale": "Flowx preserves task policy." if argument["preserved_by_flowx"] else "Used by notebook code.",
        }
        for argument in gap["arguments"]
    ]
    candidate = {
        "contract_version": "1",
        "gap_id": gap["gap_id"],
        "status": status,
        "baseline_report_sha256": gap["baseline_report_sha256"],
        "source_sha256": gap["source_sha256"],
        "task_sha256": gap["task_sha256"],
        "graph_sha256": gap["graph_sha256"],
        "provider_sha256": gap["provider_sha256"],
        "request_sha256": gap["request_sha256"],
        "provider": agentic_contract._provider_identity(),
        "model": {"name": "test-model"},
        "argument_disposition": dispositions,
        "prerequisites": [],
        "warnings": [],
        "semantic_deltas": [],
    }
    if status == "resolved":
        candidate["replacement"] = {"kind": "notebook", "file": "task.py"}
        candidate["generated_files"] = [generated_file]
    else:
        candidate["reason"] = "More deployment information is required."
    return candidate


def _stage(output: Path, candidate: dict, *, name: str = "candidate.json", replace: bool = False) -> int:
    candidate_path = output / name
    candidate_path.write_text(json.dumps(candidate, indent=2), encoding="utf-8")
    args = [
        "resolve-agentic",
        "stage",
        "--source",
        "airflow",
        "--output-dir",
        str(output),
        "--candidate",
        str(candidate_path),
    ]
    if replace:
        args.append("--replace")
    return adapter_main(args)


def _review_manifest(output: Path) -> Path:
    index = json.loads((output / ".work" / "agentic" / "candidate_index.json").read_text(encoding="utf-8"))
    expected = [
        {"gap_id": gap_id, "sha256": entry["sha256"], "status": entry["status"]}
        for gap_id, entry in sorted(index.items())
    ]
    matches = []
    for path in (output / ".work" / "agentic" / "review_manifests").glob("*.json"):
        if json.loads(path.read_text(encoding="utf-8"))["candidates"] == expected:
            matches.append(path)
    assert len(matches) == 1
    return matches[0]


def _load_tasks(report: Path) -> dict[str, dict]:
    payload = json.loads(report.read_text(encoding="utf-8"))
    pipeline = payload["pipelines"][0] if "pipelines" in payload else payload
    return {task["task_key"]: task for task in pipeline["tasks"]}


def test_prepare_writes_versioned_fingerprint_bound_gap_without_changing_report(tmp_path: Path):
    source, output, gaps = _prepare(tmp_path)

    assert len(gaps) == 1
    gap = gaps[0]
    assert gap["contract_version"] == "1"
    assert gap["gap_id"]
    assert gap["pipeline_name"] == "agentic"
    assert gap["task_key"] == "pod"
    assert gap["operator"] == "KubernetesPodOperator"
    assert gap["source_sha256"] == hashlib.sha256(source.read_bytes()).hexdigest()
    assert gap["dag_capture_identity"] == "dag:dag.py:agentic"
    assert gap["finding_fingerprints"] == [gap["gap_id"]]
    assert gap["required_capability"] is None
    assert all(len(gap[field]) == 64 for field in ("task_sha256", "graph_sha256", "provider_sha256", "request_sha256"))
    request_payload = dict(gap)
    request_sha256 = request_payload.pop("request_sha256")
    assert request_sha256 == agentic_contract._sha256_bytes(agentic_contract._json_bytes(request_payload))
    assert {argument["name"] for argument in gap["arguments"]} == {"task_id", "image", "retries"}
    assert {argument["owner"] for argument in gap["arguments"]} == {"flowx", "provider"}
    image = next(argument for argument in gap["arguments"] if argument["name"] == "image")
    assert image["normalized_value"] == "python:3.11"
    assert (output / ".work" / "agentic" / "baseline.json").exists()
    assert (output / ".work" / "agentic" / "source" / "dag.py").read_bytes() == source.read_bytes()
    assert (output / ".work" / "agentic" / "provider" / "providers" / "flowx-gap-resolver" / "PROFILE.md").exists()


def test_prepare_snapshots_project_helpers_and_normalizes_source_paths(tmp_path: Path) -> None:
    source = tmp_path / "dags"
    _write_files(
        source,
        {
            "dag.py": (
                "from airflow import DAG\n"
                "from libs.operators import CopyOperator\n"
                "with DAG(dag_id='custom') as dag:\n"
                "    copy = CopyOperator(task_id='copy')\n"
            ),
            "libs/__init__.py": "",
            "libs/operators.py": "class CopyOperator:\n    pass\n",
        },
    )

    output = tmp_path / "output"
    gaps = _prepare_source(source / "dag.py", output)

    assert [gap["operator"] for gap in gaps] == ["CopyOperator"]
    manifest = json.loads((output / ".work" / "agentic" / "manifest.json").read_text(encoding="utf-8"))
    assert {item["path"] for item in manifest["source_files"]} == {
        "dag.py",
        "libs/__init__.py",
        "libs/operators.py",
    }
    assert (output / ".work" / "agentic" / "source" / "libs" / "operators.py").is_file()


def test_prepare_accepts_symlinked_source_path_and_normalizes_lexical_and_resolved_paths(tmp_path: Path) -> None:
    source = tmp_path / "project" / "dags"
    _write_files(
        source,
        {
            "dag.py": (
                "from airflow import DAG\n"
                "from libs.operators import CopyOperator\n"
                "with DAG(dag_id='custom') as dag:\n"
                "    copy = CopyOperator(task_id='copy')\n"
            ),
            "libs/__init__.py": "",
            "libs/operators.py": "class CopyOperator:\n    pass\n",
        },
    )
    linked_source = tmp_path / "linked-dags"
    linked_source.symlink_to(source, target_is_directory=True)
    output = tmp_path / "output"

    gaps = _prepare_source(linked_source, output)

    assert [gap["operator"] for gap in gaps] == ["CopyOperator"]
    manifest = json.loads((output / ".work" / "agentic" / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["source_path"] == str(linked_source.absolute())


def test_prepare_does_not_canonicalize_sibling_paths_that_share_the_source_prefix(tmp_path: Path) -> None:
    source = tmp_path / "dags"
    dbt_project = tmp_path / "dags_dbt" / "proj"
    _write_files(dbt_project, {"dbt_project.yml": "name: sibling\nprofile: sibling\n"})
    _write_files(
        source,
        {
            "dag.py": (
                "from airflow import DAG\n"
                "from airflow.operators.bash import BashOperator\n"
                "from libs.operators import CopyOperator\n"
                "with DAG(dag_id='prefix') as dag:\n"
                f"    dbt = BashOperator(task_id='dbt', bash_command={f'cd {dbt_project} && dbt run'!r})\n"
                "    copy = CopyOperator(task_id='copy')\n"
            ),
            "libs/__init__.py": "",
            "libs/operators.py": "class CopyOperator:\n    pass\n",
        },
    )

    gaps = _prepare_source(source, tmp_path / "output")

    assert [gap["operator"] for gap in gaps] == ["CopyOperator"]


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("under /x/dags where flowx ran", "under <AIRFLOW_SOURCE_ROOT> where flowx ran"),
        ("in '/x/dags'", "in '<AIRFLOW_SOURCE_ROOT>'"),
        ('in "/x/dags".', 'in "<AIRFLOW_SOURCE_ROOT>".'),
    ],
)
def test_source_path_canonicalization_accepts_prose_and_quote_boundaries(value: str, expected: str) -> None:
    assert agentic_contract._canonicalize_source_paths(value, Path("/x/dags")) == expected


def test_prepare_ignores_environment_trees_before_enforcing_snapshot_limits(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source = tmp_path / "dags"
    _write_files(
        source,
        {
            "dag.py": (
                "from airflow import DAG\n"
                "with DAG(dag_id='agentic') as dag:\n"
                "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12')\n"
            ),
            "venv/bin/python": "environment binary",
            "node_modules/package/index.js": "module source",
            "airflow-env/pyvenv.cfg": "home = /usr/bin\n",
            "airflow-env/lib/module.py": "environment module",
            "custom-conda/conda-meta/history": "created by conda",
            "custom-conda/lib/module.py": "environment module",
        },
    )
    monkeypatch.setattr(agentic_contract, "_MAX_SOURCE_SNAPSHOT_FILES", 1)
    output = tmp_path / "output"

    _prepare_source(source, output)

    manifest = json.loads((output / ".work" / "agentic" / "manifest.json").read_text(encoding="utf-8"))
    assert [item["path"] for item in manifest["source_files"]] == ["dag.py"]


@pytest.mark.parametrize("limit", ["files", "bytes"])
def test_large_tree_prepares_referenced_snapshot_and_rechecks_missing_scripts(tmp_path, monkeypatch, limit):
    source = tmp_path / "dags"
    _write_files(
        source,
        {
            "dag.py": (
                "from airflow import DAG\nfrom airflow.operators.bash import BashOperator\n"
                "from helpers import ProjectOperator\nwith DAG(dag_id='mixed'):\n"
                "    one = ProjectOperator(task_id='one')\n"
                "    two = BashOperator(task_id='two', bash_command='./missing.sh')\n"
            ),
            "helpers.py": "class ProjectOperator: pass\n",
            "data/one.dat": "x" * 1024,
            "data/two.dat": "y" * 1024,
        },
    )
    if limit == "files":
        monkeypatch.setattr(agentic_contract, "_MAX_SOURCE_SNAPSHOT_FILES", 2)
    else:
        monkeypatch.setattr(agentic_contract, "_MAX_SOURCE_SNAPSHOT_BYTES", 512)
    out = tmp_path / "out"
    gaps = _prepare_source(source / "dag.py", out)
    snapshot = out / ".work" / "agentic" / "source"
    assert (snapshot / "helpers.py").is_file() and not (snapshot / "data").exists()
    assert _stage(out, _candidate(gaps[0])) == 0
    agentic_contract.apply_airflow_resolutions(output_dir=out, accepted_gap_ids=[gaps[0]["gap_id"]])
    (source / "missing.sh").write_text("echo ready\n")
    with pytest.raises(AgenticContractError, match="source changed since prepare"):
        agentic_contract.apply_airflow_resolutions(output_dir=out, accepted_gap_ids=[gaps[0]["gap_id"]])


def test_prepare_snapshots_only_the_dag_and_what_translation_recorded(tmp_path: Path) -> None:
    source = _write_source(tmp_path)
    (tmp_path / ".env").write_text("TOKEN=secret\n", encoding="utf-8")
    (tmp_path / "deploy_key.pem").write_text("-----BEGIN KEY-----\n", encoding="utf-8")
    (tmp_path / "warehouse.dump").write_bytes(b"x" * 32)
    output = tmp_path / "output"

    _prepare_source(source, output)

    manifest = json.loads((output / ".work" / "agentic" / "manifest.json").read_text(encoding="utf-8"))
    assert [item["path"] for item in manifest["source_files"]] == ["dag.py"]
    assert manifest["omitted_source_files"] == []
    snapshot = output / ".work" / "agentic" / "source"
    assert sorted(path.name for path in snapshot.rglob("*") if path.is_file()) == ["dag.py"]


def test_prepare_copies_only_the_dbt_files_of_a_referenced_project(tmp_path: Path) -> None:
    source = tmp_path / "dags"
    _write_files(
        source,
        {
            "dag.py": (
                "from airflow import DAG\n"
                "from airflow.operators.bash import BashOperator\n"
                "from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n"
                "with DAG(dag_id='referenced') as dag:\n"
                "    dbt = BashOperator(task_id='dbt', bash_command='dbt run', cwd='/opt/airflow/dags/analytics')\n"
                "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12')\n"
            ),
            "analytics/dbt_project.yml": "name: analytics\n",
            "analytics/models/m.sql": "select 1\n",
            "analytics/.env": "DBT_PASSWORD=secret\n",
            "analytics/deploy_key.pem": "-----BEGIN KEY-----\n",
            "analytics/profiles.yml": "analytics: {}\n",
            "analytics/models/deploy_key.pem": "-----BEGIN KEY-----\n",
            "analytics/models/.env": "DBT_PASSWORD=secret\n",
        },
    )
    output = tmp_path / "output"

    _prepare_source(source, output)

    snapshot = output / ".work" / "agentic" / "source"
    copied = sorted(path.relative_to(snapshot).as_posix() for path in snapshot.rglob("*") if path.is_file())
    assert copied == ["analytics/dbt_project.yml", "analytics/models/m.sql", "dag.py"]


def test_prepare_hashes_oversized_files_in_a_referenced_project_without_copying_them(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = tmp_path / "dags"
    project = source / "analytics"
    _write_files(
        source,
        {
            "dag.py": (
                "from airflow import DAG\n"
                "from airflow.operators.bash import BashOperator\n"
                "from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n"
                "with DAG(dag_id='referenced') as dag:\n"
                "    dbt = BashOperator(task_id='dbt', bash_command='dbt run', cwd='/opt/airflow/dags/analytics')\n"
                "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12')\n"
            ),
            "analytics/dbt_project.yml": "name: analytics\n",
            "analytics/models/m.sql": "select 1\n",
        },
    )
    data_file = project / "seeds" / "warehouse.csv"
    data_file.parent.mkdir()
    data_file.write_bytes(b"x" * 32)
    monkeypatch.setattr(agentic_contract, "_MAX_SOURCE_SNAPSHOT_FILE_BYTES", 20)
    read_bytes = Path.read_bytes

    def refuse_oversized(path: Path) -> bytes:
        assert path.name != "warehouse.csv", "the oversized seed was read whole before the size check"
        return read_bytes(path)

    monkeypatch.setattr(Path, "read_bytes", refuse_oversized)
    output = tmp_path / "output"

    gaps = _prepare_source(source, output)

    manifest = json.loads((output / ".work" / "agentic" / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["omitted_source_files"] == [
        {"path": "analytics/seeds/warehouse.csv", "size_bytes": 32, "sha256": hashlib.sha256(b"x" * 32).hexdigest()}
    ]
    assert not (output / ".work" / "agentic" / "source" / "analytics" / "seeds" / "warehouse.csv").exists()

    assert _stage(output, _candidate(gaps[0])) == 0
    data_file.write_bytes(b"y" * 32)
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 1
    )
    assert "source changed since prepare; re-run prepare" in capsys.readouterr().err


def test_prepare_excludes_output_directory_nested_under_source(tmp_path: Path) -> None:
    source = tmp_path / "project"
    _write_files(
        source,
        {
            "dag.py": (
                "from airflow import DAG\n"
                "from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n"
                "with DAG(dag_id='nested_output') as dag:\n"
                "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12')\n"
            )
        },
    )
    output = source / "flowx_output"

    gaps = _prepare_source(source, output)

    manifest = json.loads((output / ".work" / "agentic" / "manifest.json").read_text(encoding="utf-8"))
    assert [item["path"] for item in manifest["source_files"]] == ["dag.py"]
    assert _stage(output, _candidate(gaps[0])) == 0
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )


def test_prepare_normalizes_missing_script_search_paths(tmp_path: Path) -> None:
    source = tmp_path / "dags"
    _write_files(
        source,
        {
            "dag.py": (
                "from airflow import DAG\n"
                "from airflow.operators.bash import BashOperator\n"
                "with DAG(dag_id='missing_script') as dag:\n"
                "    run = BashOperator(task_id='run', bash_command='./run.sh')\n"
            )
        },
    )

    gaps = _prepare_source(source, tmp_path / "output")

    assert [gap["operator"] for gap in gaps] == ["BashOperator"]


def test_prepare_keeps_excluded_references_structural_and_ignores_excluded_dag_gaps(tmp_path: Path) -> None:
    source = tmp_path / "dags"
    _write_files(
        source,
        {
            "caller.py": (
                "from airflow import DAG\n"
                "from airflow.operators.trigger_dagrun import TriggerDagRunOperator\n"
                "from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n"
                "with DAG(dag_id='caller') as dag:\n"
                "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12')\n"
                "    trigger = TriggerDagRunOperator(task_id='trigger', trigger_dag_id='target')\n"
                "    pod >> trigger\n"
            ),
            "target.py": (
                "from airflow import DAG\n"
                "from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n"
                "with DAG(dag_id='target') as dag:\n"
                "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12')\n"
            ),
        },
    )
    output = tmp_path / "output"
    assert (
        airflow_convert(
            [
                "--source-dir",
                str(source),
                "--output-dir",
                str(output),
                "--exclude-dag",
                "target",
            ]
        )
        == 0
    )
    report_path = output / ".work" / "translation_report.json"
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "prepare",
                "--source",
                "airflow",
                "--source-path",
                str(source),
                "--report",
                str(report_path),
                "--output-dir",
                str(output),
            ]
        )
        == 0
    )
    report = json.loads(report_path.read_text(encoding="utf-8"))
    gaps = json.loads((output / ".work" / "agentic" / "gaps.json").read_text(encoding="utf-8"))
    state = agentic_contract.classify_airflow_gaps(report, gaps)

    assert [(gap["pipeline_name"], gap["operator"]) for gap in gaps] == [("caller", "KubernetesPodOperator")]
    assert [finding["code"] for finding in agentic_contract.airflow_gap_findings(report)] == [
        "operator_placeholder",
        "excluded_dag_reference",
    ]
    assert [gap["gap_id"] for gap in state["eligible_gaps"]] == [gaps[0]["gap_id"]]
    assert [gap["code"] for gap in state["structural_gaps"]] == ["excluded_dag_reference"]
    assert state["structural_gaps"][0]["required_capability"] == "graph_patch"
    assert state["unsupported_gaps"] == []


def test_prepare_can_select_one_gap_for_the_caller_without_losing_workspace_gaps(tmp_path: Path) -> None:
    source, output, gaps = _prepare(tmp_path, two_tasks=True)
    report = output / ".work" / "translation_report.json"

    assert (
        adapter_main(
            [
                "resolve-agentic",
                "prepare",
                "--source",
                "airflow",
                "--source-path",
                str(source),
                "--report",
                str(report),
                "--output-dir",
                str(output),
                "--gap-id",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )
    prepared = json.loads((output / ".work" / "agentic" / "gaps.json").read_text(encoding="utf-8"))
    manifest = json.loads((output / ".work" / "agentic" / "manifest.json").read_text(encoding="utf-8"))
    assert {gap["gap_id"] for gap in prepared} == {gap["gap_id"] for gap in gaps}
    assert manifest["requested_gap_id"] == gaps[0]["gap_id"]


def test_prepare_redacts_sensitive_constructor_literals(tmp_path: Path) -> None:
    source = tmp_path / "secret.py"
    source.write_text(
        "from airflow import DAG\n"
        "with DAG(dag_id='secret') as dag:\n"
        "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12', api_token='do-not-copy')\n",
        encoding="utf-8",
    )

    gap = _prepare_source(source, tmp_path / "output")[0]

    serialized = json.dumps(gap)
    assert "do-not-copy" not in serialized
    assert "<redacted>" in serialized


def test_gap_fingerprints_use_each_placeholder_own_source_span(tmp_path: Path) -> None:
    source = tmp_path / "interleaved.py"
    source.write_text(
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        "from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n"
        "\n"
        "\n"
        "\n"
        "\n"
        "\n"
        "\n"
        "with DAG(dag_id='interleaved') as dag:\n"
        "    a_ok = BashOperator(task_id='a_ok', bash_command='echo a')\n"
        "    b_ok = BashOperator(task_id='b_ok', bash_command='echo b')\n"
        "    c_gap = KubernetesPodOperator(task_id='c_gap', image='python:3.12')\n"
        "    d_ok = BashOperator(task_id='d_ok', bash_command='echo d')\n"
        "    e_gap = KubernetesPodOperator(task_id='e_gap', image='python:3.12')\n",
        encoding="utf-8",
    )

    pipeline = load_airflow_dag(source)
    findings = {
        item["details"]["source_task_id"]: item
        for item in pipeline.not_translatable
        if item["code"] == "operator_placeholder"
    }

    assert {task_id: finding["line"] for task_id, finding in findings.items()} == {"c_gap": 13, "e_gap": 15}
    assert findings["c_gap"]["fingerprint"] != findings["e_gap"]["fingerprint"]


@pytest.mark.parametrize(
    ("source_text", "expected"),
    [
        (
            "from airflow import DAG\n"
            "with DAG(dag_id='collision') as dag:\n"
            "    first = KubernetesPodOperator(task_id='load.data', image='python:3.12')\n"
            "    second = KubernetesPodOperator(task_id='load_data', image='python:3.12')\n",
            [("load_data", "load.data", 3), ("load_data__2", "load_data", 4)],
        ),
        (
            "from airflow import DAG\n"
            "with DAG(dag_id='mapped') as dag:\n"
            "    pod = KubernetesPodOperator.partial(task_id='pod', image='python:3.12').expand(env=['a'])\n",
            [("pod_iteration", "pod", 3)],
        ),
        (
            "from airflow import DAG\n"
            "with DAG(dag_id='bare') as dag:\n"
            "    KubernetesPodOperator(task_id='bare_pod', image='python:3.12')\n",
            [("bare_pod", "bare_pod", 3)],
        ),
        (
            "from airflow import DAG\n"
            "def make(task_id):\n"
            "    return KubernetesPodOperator(task_id=task_id, image='python:3.12')\n"
            "with DAG(dag_id='helper') as dag:\n"
            "    pod = make('helper_pod')\n",
            [("helper_pod", "helper_pod", 5)],
        ),
        (
            "from airflow.decorators import dag, task\n"
            "@task.branch\n"
            "def choose():\n"
            "    return 'next'\n"
            "@dag(dag_id='taskflow')\n"
            "def workflow():\n"
            "    choose()\n"
            "workflow()\n",
            [("choose", "choose", 7)],
        ),
        (
            "from airflow.decorators import dag, task_group\n"
            "@task_group\n"
            "def grouped():\n"
            "    pass\n"
            "@dag(dag_id='task_group')\n"
            "def workflow():\n"
            "    grouped()\n"
            "workflow()\n",
            [("grouped_tg1", "grouped", 7)],
        ),
    ],
    ids=("collision-safe-keys", "classic-mapped-inner", "bare-operator", "helper-factory", "taskflow", "task-group"),
)
def test_placeholder_findings_bind_capture_identity_to_source(
    tmp_path: Path,
    source_text: str,
    expected: list[tuple[str, str, int]],
) -> None:
    source = tmp_path / "dag.py"
    source.write_text(source_text, encoding="utf-8")

    pipeline = load_airflow_dag(source)
    findings = [item for item in pipeline.not_translatable if item["code"] == "operator_placeholder"]

    assert [
        (item["details"]["task_key"], item["details"]["source_task_id"], item["line"]) for item in findings
    ] == expected
    assert all(item["details"]["capture_id"] for item in findings)


def test_source_expanded_placeholders_have_unique_gap_fingerprints(tmp_path: Path) -> None:
    source = tmp_path / "loop.py"
    source.write_text(
        "from airflow import DAG\n"
        "with DAG(dag_id='loop') as dag:\n"
        "    for index in range(2):\n"
        "        KubernetesPodOperator(task_id=f'pod_{index}', image='python:3.12')\n",
        encoding="utf-8",
    )

    pipeline = load_airflow_dag(source)
    findings = [item for item in pipeline.not_translatable if item["code"] == "operator_placeholder"]
    gaps = _prepare_source(source, tmp_path / "output")

    assert [item["details"]["source_task_id"] for item in findings] == ["pod_0", "pod_1"]
    assert len({item["fingerprint"] for item in findings}) == 2
    assert len({gap["gap_id"] for gap in gaps}) == 2


def test_gap_fingerprint_is_stable_when_an_unrelated_source_gap_changes_task_path(tmp_path: Path) -> None:
    source = tmp_path / "stable.py"
    source.write_text(
        "from airflow import DAG\n"
        "with DAG(dag_id='stable') as dag:\n"
        "    KubernetesPodOperator(task_id='pod', image='python:3.12')\n",
        encoding="utf-8",
    )
    original = next(
        item for item in load_airflow_dag(source).not_translatable if item["code"] == "operator_placeholder"
    )

    source.write_text(
        "from airflow import DAG\n"
        "with DAG(dag_id='stable', max_active_tasks=4) as dag:\n"
        "    KubernetesPodOperator(task_id='pod', image='python:3.12')\n",
        encoding="utf-8",
    )
    changed = next(item for item in load_airflow_dag(source).not_translatable if item["code"] == "operator_placeholder")

    assert original["details"]["task_path"] == ["tasks", 0]
    assert changed["details"]["task_path"] == ["tasks", 1]
    assert changed["fingerprint"] == original["fingerprint"]


def test_nested_and_top_level_task_key_collision_keeps_gap_identity_distinct(tmp_path: Path) -> None:
    source = tmp_path / "nested_collision.py"
    source.write_text(
        "from airflow import DAG\n"
        "with DAG(dag_id='nested_collision') as dag:\n"
        "    top = KubernetesPodOperator(task_id='pod_iteration', image='python:3.12')\n"
        "    mapped = KubernetesPodOperator.partial(task_id='pod', image='python:3.12').expand(env=['prod'])\n",
        encoding="utf-8",
    )

    pipeline = load_airflow_dag(source)
    findings = [item for item in pipeline.not_translatable if item["code"] == "operator_placeholder"]
    gaps = _prepare_source(source, tmp_path / "output")

    assert [item["details"]["source_task_id"] for item in findings] == ["pod_iteration", "pod"]
    assert len({item["fingerprint"] for item in findings}) == 2
    assert len({tuple(gap["task_path"]) for gap in gaps}) == 2
    assert {gap["capture_identity"] for gap in gaps} == {"top", "mapped"}


def test_gap_envelope_carries_bound_helper_arguments(tmp_path: Path) -> None:
    source = tmp_path / "helper.py"
    source.write_text(
        "from airflow import DAG\n"
        "def make(task_id, image):\n"
        "    return KubernetesPodOperator(task_id=task_id, image=image)\n"
        "with DAG(dag_id='helper') as dag:\n"
        "    pod = make('helper_pod', 'python:3.12')\n",
        encoding="utf-8",
    )

    gap = _prepare_source(source, tmp_path / "output")[0]
    arguments = {item["name"]: item for item in gap["arguments"]}

    assert arguments["task_id"]["source_expression"] == "'helper_pod'"
    assert arguments["image"]["source_expression"] == "'python:3.12'"


def test_gap_envelope_carries_statically_bound_operator_arguments(tmp_path: Path) -> None:
    source = tmp_path / "constants.py"
    source.write_text(
        "from airflow import DAG\n"
        "IMAGE = 'python:3.12'\n"
        "with DAG(dag_id='constants') as dag:\n"
        "    pod = KubernetesPodOperator(task_id='pod', image=IMAGE)\n",
        encoding="utf-8",
    )

    gap = _prepare_source(source, tmp_path / "output")[0]
    arguments = {item["name"]: item for item in gap["arguments"]}

    assert arguments["image"]["source_expression"] == "'python:3.12'"
    assert "image=IMAGE" in gap["raw_definition"]["source"]


def test_taskflow_gap_arguments_come_from_invocation_not_callable_body(tmp_path: Path) -> None:
    source = tmp_path / "taskflow.py"
    source.write_text(
        "from airflow.decorators import dag, task\n"
        "@task.branch\n"
        "def choose(value):\n"
        "    print(value)\n"
        "    return 'next'\n"
        "@dag(dag_id='taskflow')\n"
        "def workflow():\n"
        "    choose('selected')\n"
        "workflow()\n",
        encoding="utf-8",
    )

    gap = _prepare_source(source, tmp_path / "output")[0]

    assert gap["arguments"] == [
        {
            "name": "$arg0",
            "source_expression": "'selected'",
            "normalized_value": "selected",
            "owner": "provider",
            "preserved_by_flowx": False,
        }
    ]


@pytest.mark.parametrize(
    "operator_source",
    [
        (
            "from airflow import DAG\n"
            "from airflow.operators.python import BranchPythonOperator\n"
            "def choose():\n"
            "    return 'next'\n"
            "with DAG(dag_id='branch') as dag:\n"
            "    choose_path = BranchPythonOperator(task_id='choose_path', python_callable=choose)\n"
        ),
        (
            "from airflow.decorators import dag, task_group\n"
            "@task_group\n"
            "def grouped():\n"
            "    pass\n"
            "@dag(dag_id='grouped')\n"
            "def workflow():\n"
            "    grouped()\n"
            "workflow()\n"
        ),
        (
            "from airflow import DAG\n"
            "from airflow.operators.python import ShortCircuitOperator\n"
            "def proceed():\n"
            "    return True\n"
            "with DAG(dag_id='short_circuit') as dag:\n"
            "    gate = ShortCircuitOperator(task_id='gate', python_callable=proceed)\n"
        ),
        (
            "from airflow.decorators import dag, task\n"
            "@dag(dag_id='short_circuit_task')\n"
            "def workflow():\n"
            "    @task.short_circuit\n"
            "    def gate():\n"
            "        return True\n"
            "    gate()\n"
            "workflow()\n"
        ),
        (
            "from airflow import DAG\n"
            "from airflow.operators.subdag import SubDagOperator\n"
            "with DAG(dag_id='subdag') as dag:\n"
            "    nested = SubDagOperator(task_id='nested', subdag=None)\n"
        ),
        (
            "from airflow import DAG\n"
            "from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n"
            "with DAG(dag_id='trigger_rule') as dag:\n"
            "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12', trigger_rule='none_skipped')\n"
        ),
    ],
    ids=("branch", "task-group", "short-circuit", "short-circuit-task", "subdag", "trigger-rule"),
)
def test_structural_gap_rejects_leaf_replacement_but_accepts_deferred_candidate(
    tmp_path: Path, capsys, operator_source: str
) -> None:
    source = tmp_path / "structural.py"
    source.write_text(operator_source, encoding="utf-8")
    output = tmp_path / "output"
    gap = _prepare_source(source, output)[0]

    assert gap["allowed_replacement_kinds"] == []
    assert gap["required_capability"] == "graph_patch"
    assert _stage(output, _candidate(gap)) == 1
    assert "not allowed for this gap" in capsys.readouterr().err

    assert _stage(output, _candidate(gap, status="deferred")) == 0


@pytest.mark.parametrize(
    ("finding_codes", "expected"),
    [
        ({"unsupported_trigger_rule"}, "graph_patch"),
        ({"unrepresented_task_policy"}, "task_policy_patch"),
        ({"operator_placeholder"}, None),
    ],
)
def test_finding_capability_label_is_shared_with_mcp(finding_codes: set[str], expected: str | None) -> None:
    assert agentic_contract.airflow_finding_required_capability(finding_codes) == expected


def test_only_actually_preserved_policy_arguments_are_flowx_owned(tmp_path: Path) -> None:
    source = tmp_path / "policy.py"
    source.write_text(
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        "with DAG(dag_id='policy') as dag:\n"
        "    BashOperator(task_id='work', bash_command='echo hi', retries=2, pool='critical', trigger_rule='always')\n",
        encoding="utf-8",
    )

    gap = _prepare_source(source, tmp_path / "output")[0]
    arguments = {item["name"]: item["preserved_by_flowx"] for item in gap["arguments"]}

    assert arguments == {
        "task_id": True,
        "bash_command": False,
        "retries": True,
        "pool": False,
        "trigger_rule": False,
    }


def test_classic_mapped_placeholder_preserves_retry_policy_claimed_by_flowx(tmp_path: Path) -> None:
    source = tmp_path / "mapped_policy.py"
    source.write_text(
        "from airflow import DAG\n"
        "with DAG(dag_id='mapped_policy') as dag:\n"
        "    pod = KubernetesPodOperator.partial(task_id='pod', retries=2).expand(image=['a', 'b'])\n",
        encoding="utf-8",
    )

    pipeline = load_airflow_dag(source)
    inner = pipeline.tasks[0].inner_activities[0]
    gap = _prepare_source(source, tmp_path / "output")[0]
    arguments = {item["name"]: item for item in gap["arguments"]}

    assert inner.max_retries == 2
    assert arguments["retries"]["preserved_by_flowx"] is True


def test_unlowered_dynamic_retry_policy_is_not_claimed_as_preserved(tmp_path: Path) -> None:
    source = tmp_path / "dynamic_policy.py"
    source.write_text(
        "from airflow import DAG\n"
        "with DAG(dag_id='dynamic_policy') as dag:\n"
        "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12', retries=get_retries())\n",
        encoding="utf-8",
    )

    gap = _prepare_source(source, tmp_path / "output")[0]
    arguments = {item["name"]: item for item in gap["arguments"]}

    assert arguments["retries"]["preserved_by_flowx"] is False


def test_resolve_agentic_is_explicitly_airflow_only(tmp_path: Path, capsys):
    exit_code = adapter_main(
        [
            "resolve-agentic",
            "prepare",
            "--source",
            "adf",
            "--source-path",
            str(tmp_path),
            "--report",
            str(tmp_path / "report.json"),
            "--output-dir",
            str(tmp_path / "output"),
        ]
    )

    assert exit_code == 2
    assert "not enabled for ADF; ADF uses the legacy merge path" in capsys.readouterr().err


def test_stage_rejects_graph_identity_fields(tmp_path: Path, capsys):
    _, output, gaps = _prepare(tmp_path)
    candidate = _candidate(gaps[0])
    candidate["replacement"]["task_key"] = "HIJACKED"

    assert _stage(output, candidate) == 1
    assert "replacement contains unsupported fields" in capsys.readouterr().err
    assert not list((output / ".work" / "agentic" / "candidates").glob("*.json"))


@pytest.mark.parametrize(
    "source",
    [
        "import importlib\nimportlib.import_module('airflow')\n",
        "import importlib as imports\nimports.import_module('airflow.providers.cncf.kubernetes')\n",
        "from importlib import import_module\nimport_module('airflow')\n",
        "from importlib import import_module as load_module\nload_module('airflow.models')\n",
        "__import__('airflow')\n",
        "import builtins\nbuiltins.__import__('airflow.providers.amazon')\n",
        "from builtins import __import__ as load_module\nload_module('airflow')\n",
        "exec('import airflow')\n",
        "eval(\"__import__('airflow.providers.google')\")\n",
    ],
)
def test_stage_rejects_literal_dynamic_airflow_imports(tmp_path: Path, capsys, source: str) -> None:
    _, output, gaps = _prepare(tmp_path)

    assert _stage(output, _candidate(gaps[0], source=source)) == 1
    assert "must not import Airflow" in capsys.readouterr().err


def test_stage_rejects_airflow_import_but_allows_airflow_in_nonexecuted_text(tmp_path: Path, capsys) -> None:
    _, output, gaps = _prepare(tmp_path)
    bad = _candidate(gaps[0], source="# Airflow provenance\nfrom airflow import DAG\n")

    assert _stage(output, bad) == 1
    assert "must not import Airflow" in capsys.readouterr().err

    for source in (
        "# import airflow documents migration provenance\nprint('ok')\n",
        '"""The source DAG used import airflow."""\nprint(\'ok\')\n',
        "message = 'import airflow'\nprint(message)\n",
        "import importlib\nimportlib.import_module('airflowish')\n",
    ):
        assert _stage(output, _candidate(gaps[0], source=source), replace=True) == 0


@pytest.mark.parametrize(
    "key",
    [
        "task_key",
        "depends_on",
        "__flowx_op_args",
        "__FLOWX_custom",
        "",
        " ",
        "line\nbreak",
        "{{job.parameters.env}}",
    ],
)
def test_stage_rejects_unsafe_notebook_parameter_keys(tmp_path: Path, capsys, key: str) -> None:
    _, output, gaps = _prepare(tmp_path)
    candidate = _candidate(gaps[0])
    candidate["replacement"]["base_parameters"] = {key: "value"}

    assert _stage(output, candidate) == 1
    assert "notebook base_parameters key" in capsys.readouterr().err


def test_stage_accepts_safe_notebook_parameter_keys(tmp_path: Path) -> None:
    _, output, gaps = _prepare(tmp_path)
    candidate = _candidate(gaps[0])
    candidate["replacement"]["base_parameters"] = {
        "env": "dev",
        "input-path": "/Volumes/input",
        "config.env": "prod",
    }

    assert _stage(output, candidate) == 0


def test_stage_requires_complete_argument_disposition_and_ignored_rationale(tmp_path: Path, capsys):
    _, output, gaps = _prepare(tmp_path)
    missing = _candidate(gaps[0])
    missing["argument_disposition"].pop()

    assert _stage(output, missing) == 1
    assert "argument_disposition must cover every source argument" in capsys.readouterr().err

    ignored = _candidate(gaps[0])
    ignored["argument_disposition"][1] = {
        "name": ignored["argument_disposition"][1]["name"],
        "disposition": "ignored",
        "rationale": "",
    }
    assert _stage(output, ignored) == 1
    assert "ignored argument requires a rationale" in capsys.readouterr().err


def test_stage_rejects_unresolved_jinja_provider_drift_and_file_hash_mismatch(tmp_path: Path, capsys):
    _, output, gaps = _prepare(tmp_path)

    unresolved = _candidate(gaps[0], source="print('{{ ds }}')\n")
    assert _stage(output, unresolved) == 1
    assert "unresolved Airflow Jinja" in capsys.readouterr().err

    wrong_provider = _candidate(gaps[0])
    wrong_provider["provider"]["version"] = "0.1.0"
    assert _stage(output, wrong_provider) == 1
    assert "Candidate provider must match pinned airflow-to-dabs" in capsys.readouterr().err

    bad_hash = _candidate(gaps[0])
    bad_hash["generated_files"][0]["sha256"] = "0" * 64
    assert _stage(output, bad_hash) == 1
    assert "sha256 does not match" in capsys.readouterr().err


def test_stage_rejects_provider_context_modified_after_prepare(tmp_path: Path, capsys) -> None:
    _, output, gaps = _prepare(tmp_path)
    profile = output / ".work" / "agentic" / "provider" / "providers" / "flowx-gap-resolver" / "PROFILE.md"
    profile.write_text(profile.read_text(encoding="utf-8") + "\nmodified\n", encoding="utf-8")

    assert _stage(output, _candidate(gaps[0])) == 1
    assert "provider context was modified after prepare" in capsys.readouterr().err


@pytest.mark.parametrize("field", ["task_sha256", "graph_sha256", "provider_sha256", "request_sha256"])
def test_stage_rejects_stale_request_identity(tmp_path: Path, capsys, field: str) -> None:
    _, output, gaps = _prepare(tmp_path)
    candidate = _candidate(gaps[0])
    candidate[field] = "0" * 64

    assert _stage(output, candidate) == 1
    assert f"Candidate {field} does not match" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("field", "message"),
    [
        ("baseline_report_sha256", "does not match the prepared baseline"),
        ("source_sha256", "does not match its GapEnvelope"),
        ("gap_id", "does not match a prepared gap"),
    ],
)
def test_stage_rejects_stale_gap_source_and_report_identity(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    field: str,
    message: str,
) -> None:
    _, output, gaps = _prepare(tmp_path)
    candidate = _candidate(gaps[0])
    candidate[field] = "0" * 64

    assert _stage(output, candidate) == 1
    assert message in capsys.readouterr().err


def test_stage_limits_artifact_size_and_allows_needs_input_disposition(tmp_path: Path, capsys) -> None:
    _, output, gaps = _prepare(tmp_path)
    oversized = _candidate(gaps[0], source="x = '" + "a" * (1024 * 1024) + "'\n")

    assert _stage(output, oversized) == 1
    assert "exceeds the 1048576-byte contract limit" in capsys.readouterr().err

    unresolved = _candidate(gaps[0], status="needs_input")
    provider_argument = next(
        item for item in unresolved["argument_disposition"] if item["disposition"] != "preserved_by_flowx"
    )
    provider_argument["disposition"] = "needs_input"
    provider_argument["rationale"] = "The deployment-specific value must be supplied."
    assert _stage(output, unresolved) == 0


def test_stage_rejects_python_script_without_databricks_notebook_marker(tmp_path: Path, capsys) -> None:
    _, output, gaps = _prepare(tmp_path)
    candidate = _candidate(gaps[0], source="print('plain script')\n")
    content = "print('plain script')\n"
    candidate["generated_files"][0]["content"] = content
    candidate["generated_files"][0]["sha256"] = hashlib.sha256(content.encode("utf-8")).hexdigest()

    assert _stage(output, candidate) == 1
    assert "Databricks notebook source marker" in capsys.readouterr().err


def test_stage_rejects_duplicate_candidates_for_one_gap(tmp_path: Path, capsys) -> None:
    _, output, gaps = _prepare(tmp_path)
    first = tmp_path / "first.json"
    second = tmp_path / "second.json"
    first.write_text(json.dumps(_candidate(gaps[0], source="print('first')\n")), encoding="utf-8")
    second.write_text(json.dumps(_candidate(gaps[0], source="print('second')\n")), encoding="utf-8")

    exit_code = adapter_main(
        [
            "resolve-agentic",
            "stage",
            "--source",
            "airflow",
            "--output-dir",
            str(output),
            "--candidate",
            str(first),
            "--candidate",
            str(second),
        ]
    )

    assert exit_code == 1
    assert "duplicate candidate" in capsys.readouterr().err.lower()
    assert not list((output / ".work" / "agentic" / "candidates").iterdir())


def test_stage_requires_dynamic_references_in_task_parameters_not_source_files(tmp_path: Path, capsys) -> None:
    _, output, gaps = _prepare(tmp_path)
    source = "print('{{job.parameters.env}}')\n"
    candidate = _candidate(gaps[0], source=source)
    candidate["replacement"]["base_parameters"] = {"env": "{{job.parameters.env}}"}

    assert _stage(output, candidate) == 1
    assert "cannot contain Databricks dynamic references" in capsys.readouterr().err

    valid = _candidate(gaps[0], source="print(dbutils.widgets.get('env'))\n")
    valid["replacement"]["base_parameters"] = {"env": "{{job.parameters.env}}"}
    assert _stage(output, valid) == 0


def test_stage_does_not_misclassify_airflow_input_names_as_dynamic_references(tmp_path: Path, capsys) -> None:
    _, output, gaps = _prepare(tmp_path)
    candidate = _candidate(gaps[0])
    candidate["replacement"]["base_parameters"] = {"path": "{{ input_file }}"}

    assert _stage(output, candidate) == 1
    assert "unresolved Airflow Jinja" in capsys.readouterr().err


def test_pinned_provider_fixtures_satisfy_the_flowx_contract() -> None:
    root = (
        Path(__file__).parents[2]
        / "skills"
        / "flowx-resolve-airflow-gaps"
        / "references"
        / "airflow-to-dabs"
        / "providers"
        / "flowx-gap-resolver"
    )
    provider = json.loads((root / "provider.json").read_text(encoding="utf-8"))
    provider_identity = agentic_contract._provider_identity()

    assert provider["provider"] == {
        "name": provider_identity["name"],
        "repository": provider_identity["repository"],
    }
    for outcome in ("notebook", "sql", "spark-python", "needs-input", "deferred"):
        gap = json.loads((root / "fixtures" / f"gap-{outcome}.json").read_text(encoding="utf-8"))
        candidate = json.loads((root / "fixtures" / f"resolution-{outcome}.json").read_text(encoding="utf-8"))
        gap["knowledge_provider"] = provider_identity
        candidate["provider"] = provider_identity
        manifest = {"baseline_report_sha256": gap["baseline_report_sha256"]}

        resolution = _validate_candidate(candidate, gap_by_id={gap["gap_id"]: gap}, manifest=manifest)

        assert resolution.gap["gap_id"] == gap["gap_id"]


def test_apply_rebuilds_from_baseline_and_preserves_graph_policy(tmp_path: Path):
    _, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    baseline_report = output / ".work" / "agentic" / "baseline.json"
    baseline_bytes = baseline_report.read_bytes()
    baseline_task = _load_tasks(baseline_report)["pod"]

    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )

    applied_report = output / ".work" / "translation_report.agentic.json"
    applied = json.loads(applied_report.read_text(encoding="utf-8"))
    applied_task = _load_tasks(applied_report)["pod"]
    for field in ("name", "task_key", "depends_on", "max_retries", "timeout_seconds", "min_retry_interval_millis"):
        assert applied_task.get(field) == baseline_task.get(field)
    assert applied_task["type"] == "NotebookActivity"
    assert "Migrated from Airflow" in applied_task["generated_source"]
    assert applied["reconciliation_status"] == "verified_with_reviewed_resolutions"
    assert applied["audit"]["agentic_resolution"]["validation_status"] == "verified"
    assert baseline_report.read_bytes() == baseline_bytes
    assert (output / "metadata" / "agentic" / "accepted_resolutions.json").exists()


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("task_key", "HIJACKED"),
        ("depends_on", [{"task_key": "missing"}]),
        ("max_retries", 99),
    ],
)
def test_post_apply_proof_rejects_graph_or_policy_mutation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    field: str,
    value: object,
) -> None:
    _, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    original = agentic_contract._build_replacement

    def mutated_replacement(placeholder: dict, candidate: dict) -> dict:
        task = original(placeholder, candidate)
        task[field] = value
        return task

    monkeypatch.setattr(agentic_contract, "_build_replacement", mutated_replacement)

    exit_code = adapter_main(
        [
            "resolve-agentic",
            "apply",
            "--source",
            "airflow",
            "--output-dir",
            str(output),
            "--accept-gap",
            gaps[0]["gap_id"],
        ]
    )

    assert exit_code == 1
    assert "changed task identity, dependencies, or policy" in capsys.readouterr().err
    assert not (output / ".work" / "translation_report.agentic.json").exists()


def test_apply_supports_sql_leaf_payload(tmp_path: Path):
    _, output, gaps = _prepare(tmp_path)
    candidate = _candidate(gaps[0])
    sql = "SELECT 1 AS resolved\n"
    candidate["replacement"] = {"kind": "sql", "file": "task.sql", "parameters": {}}
    candidate["generated_files"] = [
        {
            "path": "task.sql",
            "language": "sql",
            "content": sql,
            "sha256": hashlib.sha256(sql.encode("utf-8")).hexdigest(),
        }
    ]
    assert _stage(output, candidate) == 0

    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )

    task = _load_tasks(output / ".work" / "translation_report.agentic.json")["pod"]
    assert task["type"] == "SqlActivity"
    assert task["sql"] == sql
    assert task["warehouse_ref"] == "${var.warehouse_id}"
    report = output / ".work" / "translation_report.agentic.json"
    assert (
        package_main(
            [
                "--report",
                str(report),
                "--output-dir",
                str(output),
                "--no-download-workspace-files",
            ]
        )
        == 0
    )
    resource = (output / "resources" / "agentic.yml").read_text(encoding="utf-8")
    assert "sql_task:" in resource
    assert "../src/sql/pod.sql" in resource
    assert (output / "src" / "sql" / "pod.sql").read_text(encoding="utf-8") == sql


def test_apply_supports_spark_python_leaf_payload(tmp_path: Path) -> None:
    _, output, gaps = _prepare(tmp_path)
    candidate = _candidate(gaps[0])
    source = "print('spark python')\n"
    candidate["replacement"] = {"kind": "spark_python", "file": "task.py", "parameters": ["--mode", "full"]}
    candidate["generated_files"] = [
        {
            "path": "task.py",
            "language": "python",
            "content": source,
            "sha256": hashlib.sha256(source.encode("utf-8")).hexdigest(),
        }
    ]
    assert _stage(output, candidate) == 0
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )

    report = output / ".work" / "translation_report.agentic.json"
    task = _load_tasks(report)["pod"]
    assert task["type"] == "SparkPythonActivity"
    assert task["generated_source"] == source
    assert task["parameters"] == ["--mode", "full"]
    assert (
        package_main(
            [
                "--report",
                str(report),
                "--output-dir",
                str(output),
                "--no-download-workspace-files",
                "--keep-intermediates",
            ]
        )
        == 0
    )
    resource = (output / "resources" / "agentic.yml").read_text(encoding="utf-8")
    assert "spark_python_task:" in resource
    assert "../src/scripts/pod.py" in resource
    assert (output / "src" / "scripts" / "pod.py").read_text(encoding="utf-8") == source


def test_nested_for_each_resolution_preserves_enclosing_control_flow(tmp_path: Path):
    fixture = Path(__file__).resolve().parents[1] / "resources" / "airflow" / "review_repros" / "a8_classic_mapping.py"
    source = tmp_path / "a8_classic_mapping.py"
    source.write_bytes(fixture.read_bytes())
    output = tmp_path / "output"
    assert airflow_convert(["--source-dir", str(source), "--output-dir", str(output)]) == 0
    report = output / ".work" / "translation_report.json"
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "prepare",
                "--source",
                "airflow",
                "--source-path",
                str(source),
                "--report",
                str(report),
                "--output-dir",
                str(output),
            ]
        )
        == 0
    )
    gaps = json.loads((output / ".work" / "agentic" / "gaps.json").read_text(encoding="utf-8"))
    assert len(gaps) == 1
    assert _stage(output, _candidate(gaps[0], source="print(dbutils.widgets.get('env'))\n")) == 0
    baseline = json.loads((output / ".work" / "agentic" / "baseline.json").read_text(encoding="utf-8"))
    baseline_outer = baseline["tasks"][0]

    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )

    applied = json.loads((output / ".work" / "translation_report.agentic.json").read_text(encoding="utf-8"))
    applied_outer = applied["tasks"][0]
    assert applied_outer["type"] == baseline_outer["type"] == "ForEachActivity"
    assert applied_outer["task_key"] == baseline_outer["task_key"]
    assert applied_outer["items_expression"] == baseline_outer["items_expression"]
    assert applied_outer["inner_activities"][0]["type"] == "NotebookActivity"


def test_apply_rejects_staged_candidate_tampering(tmp_path: Path, capsys):
    _, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    staged = output / ".work" / "agentic" / "candidates" / f"{gaps[0]['gap_id']}.json"
    payload = json.loads(staged.read_text(encoding="utf-8"))
    payload["replacement"]["kind"] = "sql"
    staged.write_text(json.dumps(payload), encoding="utf-8")

    exit_code = adapter_main(
        [
            "resolve-agentic",
            "apply",
            "--source",
            "airflow",
            "--output-dir",
            str(output),
            "--accept-gap",
            gaps[0]["gap_id"],
        ]
    )

    assert exit_code == 1
    assert "staged candidate was modified after validation" in capsys.readouterr().err
    assert not (output / ".work" / "translation_report.agentic.json").exists()


def test_apply_rejects_malformed_candidate_index(tmp_path: Path, capsys):
    _, output, gaps = _prepare(tmp_path)
    index = output / ".work" / "agentic" / "candidate_index.json"
    index.write_text(
        json.dumps({"../../outside": {"sha256": "0" * 64, "status": "resolved"}}),
        encoding="utf-8",
    )

    exit_code = adapter_main(
        [
            "resolve-agentic",
            "apply",
            "--source",
            "airflow",
            "--output-dir",
            str(output),
            "--accept-gap",
            gaps[0]["gap_id"],
        ]
    )

    assert exit_code == 1
    assert "Candidate index contains an unknown gap_id" in capsys.readouterr().err
    assert not (output / ".work" / "translation_report.agentic.json").exists()


def test_apply_rejects_live_source_changes(tmp_path: Path, capsys):
    source, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    source.write_text(source.read_text(encoding="utf-8") + "# changed\n", encoding="utf-8")

    exit_code = adapter_main(
        [
            "resolve-agentic",
            "apply",
            "--source",
            "airflow",
            "--output-dir",
            str(output),
            "--accept-gap",
            gaps[0]["gap_id"],
        ]
    )

    assert exit_code == 1
    assert "source changed since prepare; re-run prepare" in capsys.readouterr().err


def _prepare_dag_folder(tmp_path: Path) -> tuple[Path, Path, list[dict]]:
    source = tmp_path / "dags"
    _write_files(
        source,
        {
            "dag.py": (
                "from airflow import DAG\n"
                "from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n"
                "with DAG(dag_id='folder') as dag:\n"
                "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12')\n"
            )
        },
    )
    output = tmp_path / "output"
    return source, output, _prepare_source(source, output)


def _apply_first(output: Path, gaps: list[dict]) -> int:
    return adapter_main(
        [
            "resolve-agentic",
            "apply",
            "--source",
            "airflow",
            "--output-dir",
            str(output),
            "--accept-gap",
            gaps[0]["gap_id"],
        ]
    )


def test_apply_rejects_a_dag_file_added_after_prepare(tmp_path: Path, capsys) -> None:
    source, output, gaps = _prepare_dag_folder(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    (source / "new_dag.py").write_text(
        "from airflow import DAG\nwith DAG(dag_id='late') as dag:\n    pass\n", encoding="utf-8"
    )

    assert _apply_first(output, gaps) == 1
    assert "source changed since prepare; re-run prepare" in capsys.readouterr().err


def test_apply_ignores_an_unrelated_file_added_after_prepare(tmp_path: Path) -> None:
    source, output, gaps = _prepare_dag_folder(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    (source / "notes.md").write_text("added after prepare\n", encoding="utf-8")

    assert _apply_first(output, gaps) == 0


def test_apply_reports_missing_source_input_when_prepared_path_was_removed(tmp_path: Path, capsys) -> None:
    source, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    source.unlink()

    exit_code = adapter_main(
        [
            "resolve-agentic",
            "apply",
            "--source",
            "airflow",
            "--output-dir",
            str(output),
            "--accept-gap",
            gaps[0]["gap_id"],
        ]
    )

    assert exit_code == 1
    message = capsys.readouterr().err
    assert "source input is missing" in message
    assert "--source-path on the CLI" in message


def test_reduced_allowlist_restores_unaccepted_placeholder_and_reset_restores_all(tmp_path: Path):
    _, output, gaps = _prepare(tmp_path, two_tasks=True)
    for index, gap in enumerate(gaps):
        assert _stage(output, _candidate(gap), name=f"candidate-{index}.json") == 0

    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-all",
                "--review-manifest",
                str(_review_manifest(output)),
            ]
        )
        == 0
    )
    applied_report = output / ".work" / "translation_report.agentic.json"
    assert {task["type"] for task in _load_tasks(applied_report).values()} == {"NotebookActivity"}

    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )
    types = {task_key: task["type"] for task_key, task in _load_tasks(applied_report).items()}
    assert types[gaps[0]["task_key"]] == "NotebookActivity"
    assert types[gaps[1]["task_key"]] == "PlaceholderActivity"

    assert (
        adapter_main(["resolve-agentic", "apply", "--source", "airflow", "--output-dir", str(output), "--reset"]) == 0
    )
    assert {task["type"] for task in _load_tasks(applied_report).values()} == {"PlaceholderActivity"}


def test_accept_all_requires_an_exact_prior_review_manifest(tmp_path: Path, capsys) -> None:
    _, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0

    assert (
        adapter_main(["resolve-agentic", "apply", "--source", "airflow", "--output-dir", str(output), "--accept-all"])
        == 1
    )
    assert "require --review-manifest" in capsys.readouterr().err

    stale = _review_manifest(output)
    changed = _candidate(gaps[0], source="print('replacement')")
    assert _stage(output, changed) == 1
    assert "use --replace" in capsys.readouterr().err
    assert _stage(output, changed, replace=True) == 0

    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-all",
                "--review-manifest",
                str(stale),
            ]
        )
        == 1
    )
    assert "does not exactly match" in capsys.readouterr().err


def test_identical_stage_and_allowlist_replay_are_byte_idempotent(tmp_path: Path) -> None:
    _, output, gaps = _prepare(tmp_path)
    candidate = _candidate(gaps[0])
    assert _stage(output, candidate) == 0
    candidate_path = output / ".work" / "agentic" / "candidates" / f"{gaps[0]['gap_id']}.json"
    staged_bytes = candidate_path.read_bytes()

    assert _stage(output, candidate) == 0
    assert candidate_path.read_bytes() == staged_bytes

    args = [
        "resolve-agentic",
        "apply",
        "--source",
        "airflow",
        "--output-dir",
        str(output),
        "--accept-gap",
        gaps[0]["gap_id"],
    ]
    assert adapter_main(args) == 0
    report = output / ".work" / "translation_report.agentic.json"
    applied_bytes = report.read_bytes()

    assert adapter_main(args) == 0
    assert report.read_bytes() == applied_bytes


def test_review_complete_declines_exact_staged_set_and_leaves_unstaged_gaps_unreviewed(tmp_path: Path) -> None:
    _, output, gaps = _prepare(tmp_path, two_tasks=True)
    assert _stage(output, _candidate(gaps[0])) == 0

    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--review-complete",
                "--review-manifest",
                str(_review_manifest(output)),
            ]
        )
        == 0
    )

    report = output / ".work" / "translation_report.agentic.json"
    assert {task["type"] for task in _load_tasks(report).values()} == {"PlaceholderActivity"}
    evidence = output / "metadata" / "agentic"
    decisions = json.loads((evidence / "review_decisions.json").read_text(encoding="utf-8"))["decisions"]
    assert decisions == [
        {
            "gap_id": gaps[0]["gap_id"],
            "candidate_sha256": decisions[0]["candidate_sha256"],
            "decision": "declined",
        }
    ]
    outcomes = summarize_persisted_agentic_resolutions(evidence)["pipelines"]["agentic"]
    assert outcomes == {"resolved": 0, "needs_input": 0, "deferred": 0, "declined": 1, "unreviewed": 1}
    assert package_main(["--report", str(report), "--output-dir", str(output)]) == 1
    assert not (output / "databricks.yml").exists()
    assert package_main(["--report", str(report), "--output-dir", str(output), "--allow-unresolved-gaps"]) == 0


def test_package_accepts_a_review_that_declined_every_gap(tmp_path: Path) -> None:
    _, output, gaps = _prepare(tmp_path, two_tasks=True)
    for index, gap in enumerate(gaps):
        assert _stage(output, _candidate(gap), name=f"candidate_{index}.json") == 0
    review = [
        "resolve-agentic",
        "apply",
        "--source",
        "airflow",
        "--output-dir",
        str(output),
        "--review-complete",
        "--review-manifest",
        str(_review_manifest(output)),
    ]
    assert adapter_main(review) == 0

    report = output / ".work" / "translation_report.agentic.json"
    assert package_main(["--report", str(report), "--output-dir", str(output), "--keep-intermediates"]) == 0
    counts = json.loads((output / "metadata" / "agentic" / "review_counts.json").read_text(encoding="utf-8"))
    assert (counts["accepted_count"], counts["reviewed_count"], counts["unreviewed_count"]) == (0, 2, 0)


def test_package_refuses_a_review_that_left_a_gap_unreviewed(tmp_path: Path, capsys) -> None:
    _, output, gaps = _prepare(tmp_path, two_tasks=True)
    assert _stage(output, _candidate(gaps[0])) == 0
    accept = ["resolve-agentic", "apply", "--source", "airflow", "--output-dir", str(output)]
    assert adapter_main([*accept, "--accept-gap", gaps[0]["gap_id"]]) == 0

    report = output / ".work" / "translation_report.agentic.json"
    assert package_main(["--report", str(report), "--output-dir", str(output), "--keep-intermediates"]) == 1
    assert "allow_unresolved_gaps=true through MCP" in capsys.readouterr().err
    counts = json.loads((output / "metadata" / "agentic" / "review_counts.json").read_text(encoding="utf-8"))
    assert (counts["accepted_count"], counts["reviewed_count"], counts["unreviewed_count"]) == (1, 1, 1)


def _review_first_gap_and_package(tmp_path: Path, dag: str, *, status: str) -> dict:
    source = tmp_path / "dags"
    _write_files(source, {"dag.py": dag})
    output = tmp_path / "output"
    gaps = _prepare_source(source, output)
    assert _stage(output, _candidate(gaps[0], status=status)) == 0
    assert _apply_first(output, gaps) == 0
    report = output / ".work" / "translation_report.agentic.json"
    assert package_main(["--report", str(report), "--output-dir", str(output), "--keep-intermediates"]) == 0
    return json.loads((output / "metadata" / "agentic" / "review_counts.json").read_text(encoding="utf-8"))


def test_a_structural_gap_is_unreviewed_until_a_deferred_candidate_is_accepted(tmp_path: Path) -> None:
    dag = (
        "from airflow import DAG\n"
        "from airflow.operators.python import BranchPythonOperator\n"
        "def choose():\n"
        "    return 'next'\n"
        "with DAG(dag_id='structural') as dag:\n"
        "    choose_path = BranchPythonOperator(task_id='choose_path', python_callable=choose)\n"
    )

    counts = _review_first_gap_and_package(tmp_path, dag, status="deferred")

    assert (counts["reviewed_count"], counts["unreviewed_count"], counts["unreviewable_count"]) == (1, 0, 0)


def test_a_placeholder_with_no_gap_to_review_is_unreviewable(tmp_path: Path) -> None:
    dag = (
        "from airflow import DAG\n"
        "from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n"
        "def notify(context):\n"
        "    pass\n"
        "with DAG(dag_id='callback', on_failure_callback=notify) as dag:\n"
        "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12')\n"
    )

    counts = _review_first_gap_and_package(tmp_path, dag, status="resolved")

    assert (counts["reviewed_count"], counts["unreviewed_count"], counts["unreviewable_count"]) == (1, 0, 1)


def test_prepare_and_apply_accept_a_dbt_cwd_that_names_a_project_in_the_dag_folder_by_absolute_path(
    tmp_path: Path,
) -> None:
    source = tmp_path / "dags"
    project = source / "dbt_proj"
    _write_files(
        source,
        {
            "dbt_proj/dbt_project.yml": "name: proj\n",
            "dbt_proj/models/orders.sql": "select 1\n",
            "dag.py": (
                "from airflow import DAG\n"
                "from airflow.operators.bash import BashOperator\n"
                "from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator\n"
                "with DAG(dag_id='absolute_dbt') as dag:\n"
                f"    run = BashOperator(task_id='run', bash_command='dbt run', cwd={str(project)!r})\n"
                "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12')\n"
            ),
        },
    )
    output = tmp_path / "output"
    gaps = _prepare_source(source, output)

    assert _stage(output, _candidate(gaps[0])) == 0
    assert _apply_first(output, gaps) == 0


def test_apply_asks_for_a_new_prepare_when_the_workspace_copied_the_whole_folder(tmp_path: Path, capsys) -> None:
    _, output, gaps = _prepare_dag_folder(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    manifest_path = output / ".work" / "agentic" / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest.pop("referenced_snapshot")
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")

    assert _apply_first(output, gaps) == 1
    assert "re-run prepare" in capsys.readouterr().err


def test_snapshot_paths_stay_inside_the_source_when_a_reference_climbs_out_and_back(tmp_path: Path) -> None:
    source = tmp_path / "dags"
    _write_files(source, {"dag.py": "x = 1\n", "dbt_proj/dbt_project.yml": "name: proj\n"})

    files, _ = agentic_contract._source_snapshot(source, references={Path("../dags/dbt_proj")})

    assert [relative for relative, _ in files] == ["dbt_proj/dbt_project.yml"]


def test_package_replays_review_complete_evidence_before_bundle_writes(tmp_path: Path, capsys) -> None:
    _, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--review-complete",
                "--review-manifest",
                str(_review_manifest(output)),
            ]
        )
        == 0
    )
    decisions_path = output / "metadata" / "agentic" / "review_decisions.json"
    decisions = json.loads(decisions_path.read_text(encoding="utf-8"))
    decisions["decisions"][0]["candidate_sha256"] = "0" * 64
    decisions_path.write_text(json.dumps(decisions), encoding="utf-8")

    report = output / ".work" / "translation_report.agentic.json"
    assert package_main(["--report", str(report), "--output-dir", str(output)]) == 1
    assert "review decision hash does not match candidate" in capsys.readouterr().err
    assert not (output / "databricks.yml").exists()


def test_reset_uses_durable_baseline_after_source_change_and_work_pruning(tmp_path: Path) -> None:
    source, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )
    source.write_text(source.read_text(encoding="utf-8") + "# changed\n", encoding="utf-8")
    shutil.rmtree(output / ".work")

    assert (
        adapter_main(["resolve-agentic", "apply", "--source", "airflow", "--output-dir", str(output), "--reset"]) == 0
    )

    report = output / ".work" / "translation_report.agentic.json"
    assert _load_tasks(report)["pod"]["type"] == "PlaceholderActivity"
    assert (output / "metadata" / "agentic" / "source" / "dag.py").exists()


@pytest.mark.parametrize("status", ["needs_input", "deferred"])
def test_unresolved_outcome_is_terminal_and_keeps_the_linked_placeholder(tmp_path: Path, status: str):
    _, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0], status=status)) == 0

    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )

    report = output / ".work" / "translation_report.agentic.json"
    assert _load_tasks(report)["pod"]["type"] == "PlaceholderActivity"
    payload = json.loads(report.read_text(encoding="utf-8"))
    finding = next(item for item in payload["not_translatable"] if item["fingerprint"] == gaps[0]["gap_id"])
    assert finding["resolution"]["status"] == status


def test_package_accepts_only_flowx_verified_agentic_report(tmp_path: Path):
    _, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )

    report = output / ".work" / "translation_report.agentic.json"
    assert (
        package_main(
            [
                "--report",
                str(report),
                "--output-dir",
                str(output),
                "--no-download-workspace-files",
            ]
        )
        == 0
    )
    assert not (output / ".work").exists()
    assert (output / "metadata" / "agentic" / "accepted_resolutions.json").exists()


def test_package_replays_terminal_needs_input_evidence(tmp_path: Path):
    _, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0], status="needs_input")) == 0
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )
    report = output / ".work" / "translation_report.agentic.json"
    payload = json.loads(report.read_text(encoding="utf-8"))
    assert payload["reconciliation_status"] == "verified_with_gaps"
    accepted = output / "metadata" / "agentic" / "accepted_resolutions.json"
    accepted.write_text(json.dumps({"contract_version": "1", "candidates": []}), encoding="utf-8")
    bundle = tmp_path / "bundle"

    assert package_main(["--report", str(report), "--output-dir", str(bundle)]) == 1
    assert not (bundle / "databricks.yml").exists()


def test_package_rejects_agentic_report_tampering_before_bundle_writes(tmp_path: Path):
    _, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )
    report = output / ".work" / "translation_report.agentic.json"
    payload = json.loads(report.read_text(encoding="utf-8"))
    payload["tasks"][0]["task_key"] = "HIJACKED"
    report.write_text(json.dumps(payload), encoding="utf-8")
    bundle = tmp_path / "bundle"

    assert package_main(["--report", str(report), "--output-dir", str(bundle)]) == 1
    assert not (bundle / "databricks.yml").exists()


def test_reviewed_resolution_evidence_drives_honest_code_attached_coverage(tmp_path: Path) -> None:
    _, output, gaps = _prepare(tmp_path, two_tasks=True)
    assert _stage(output, _candidate(gaps[0]), name="resolved.json") == 0
    assert _stage(output, _candidate(gaps[1], status="needs_input"), name="needs-input.json") == 0
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
                "--accept-gap",
                gaps[1]["gap_id"],
            ]
        )
        == 0
    )
    metadata = output / "metadata"
    (metadata / "inventory.json").write_text(
        json.dumps(
            {
                "source": "airflow",
                "pipelines": [
                    {
                        "name": "agentic",
                        "activities": [],
                        "audited_activity_count": 2,
                        "deterministic_count": 0,
                        "agentic_count": 2,
                        "failed_count": 0,
                        "excluded_count": 0,
                        "reconciliation_status": "verified_with_gaps",
                        "migration_status": "included",
                        "findings": [],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    summary = summarize_persisted_agentic_resolutions(metadata / "agentic")
    row = build_coverage_rows(metadata)[0]

    assert summary == {
        "provider_version": agentic_contract._provider_identity()["version"],
        "pipelines": {"agentic": {"resolved": 1, "needs_input": 1, "deferred": 0, "declined": 0, "unreviewed": 0}},
    }
    assert row["coverage_pct"] == 100.0
    assert row["deterministic_coverage_pct"] == 0.0
    assert row["code_attached_coverage_pct"] == 50.0
    assert row["resolved_agentic_count"] == 1
    assert row["unresolved_agentic_count"] == 1
    assert row["agentic_provider_version"] == agentic_contract._provider_identity()["version"]
    assert row["reconciliation_status"] == "verified_with_reviewed_resolutions"


def test_reporting_keeps_non_resolver_source_gaps_unreviewed(tmp_path: Path) -> None:
    source = tmp_path / "mixed_gaps.py"
    source.write_text(
        "from airflow import DAG\n"
        "with DAG(dag_id='mixed_gaps') as dag:\n"
        "    pod = KubernetesPodOperator(task_id='pod', image='python:3.12')\n"
        "    for item in runtime_values:\n"
        "        KubernetesPodOperator(task_id=f'dynamic_{item}', image='python:3.12')\n",
        encoding="utf-8",
    )
    output = tmp_path / "output"
    gaps = _prepare_source(source, output)
    assert len(gaps) == 1
    assert _stage(output, _candidate(gaps[0])) == 0
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )
    baseline = json.loads((output / ".work" / "agentic" / "baseline.json").read_text(encoding="utf-8"))
    metadata = output / "metadata"
    (metadata / "inventory.json").write_text(
        json.dumps(
            {
                "source": "airflow",
                "pipelines": [
                    {
                        "name": "mixed_gaps",
                        "activities": [],
                        "audited_activity_count": baseline["audit"]["audited_activity_count"],
                        "deterministic_count": baseline["audit"]["deterministic_count"],
                        "agentic_count": baseline["audit"]["agentic_count"],
                        "failed_count": baseline["audit"]["failed_count"],
                        "excluded_count": 0,
                        "reconciliation_status": baseline["reconciliation_status"],
                        "migration_status": "included",
                        "findings": baseline["not_translatable"],
                    }
                ],
            }
        ),
        encoding="utf-8",
    )

    row = build_coverage_rows(metadata)[0]

    assert json.loads(row["agentic_resolution_outcomes"]) == {
        "resolved": 1,
        "needs_input": 0,
        "deferred": 0,
        "declined": 0,
        "unreviewed": 1,
    }
    assert row["resolved_agentic_count"] == 1
    assert row["unresolved_agentic_count"] == 1


def test_reporting_rejects_duplicate_hash_valid_agentic_evidence(tmp_path: Path) -> None:
    _, output, gaps = _prepare(tmp_path)
    assert _stage(output, _candidate(gaps[0])) == 0
    assert (
        adapter_main(
            [
                "resolve-agentic",
                "apply",
                "--source",
                "airflow",
                "--output-dir",
                str(output),
                "--accept-gap",
                gaps[0]["gap_id"],
            ]
        )
        == 0
    )
    evidence = output / "metadata" / "agentic"
    duplicated_gaps = [gaps[0], gaps[0]]
    gaps_bytes = (json.dumps(duplicated_gaps, sort_keys=True, separators=(",", ":")) + "\n").encode()
    (evidence / "gaps.json").write_bytes(gaps_bytes)
    manifest_path = evidence / "manifest.json"
    manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["gaps_sha256"] = hashlib.sha256(gaps_bytes).hexdigest()
    manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

    with pytest.raises(AgenticContractError, match="duplicate persisted gap_id"):
        summarize_persisted_agentic_resolutions(evidence)


@pytest.mark.parametrize("dag_ids", [("solo",), ("first", "second")], ids=("single-dag", "multi-dag"))
def test_report_records_its_source_root_and_reproduces_from_a_moved_copy(tmp_path: Path, dag_ids: tuple[str, ...]):
    source = tmp_path / "dags"
    for dag_id in dag_ids:
        _write_files(
            source,
            {
                f"{dag_id}.py": (
                    "from airflow import DAG\n"
                    "from airflow.operators.bash import BashOperator\n"
                    f"with DAG(dag_id={dag_id!r}) as dag:\n"
                    "    run = BashOperator(task_id='run', bash_command='bash ./run.sh')\n"
                )
            },
        )
    output = tmp_path / "output"
    airflow_convert(["--source-dir", str(source), "--output-dir", str(output)])
    report = json.loads((output / ".work" / "translation_report.json").read_text(encoding="utf-8"))

    assert report["airflow_source_root"] == str(source.absolute())
    assert ("pipelines" in report) is (len(dag_ids) > 1)
    moved = tmp_path / "moved"
    shutil.copytree(source, moved)
    rebuilt = agentic_contract._rebuild_airflow_report(moved, report, dbt_mode="static")
    assert agentic_contract._source_reports_match(report, rebuilt, baseline_source=source, rebuilt_source=moved)


@pytest.mark.parametrize(
    ("operator", "structural"),
    [
        ("BranchPythonOperator", True),
        ("@task.branch", True),
        ("@task_group", True),
        ("SubDagOperator", True),
        ("BranchOfficeOperator", False),
        ("GitBranchCheckoutOperator", False),
    ],
)
def test_structural_operators_are_matched_by_exact_name(operator: str, structural: bool) -> None:
    assert agentic_contract._operator_requires_graph_patch(operator) is structural


_DBT_AND_SSH_DAG = (
    "from airflow import DAG\n"
    "from airflow.operators.bash import BashOperator\n"
    "from airflow.providers.ssh.operators.ssh import SSHOperator\n"
    "with DAG(dag_id='dbt_and_ssh') as dag:\n"
    "    dbt = BashOperator(task_id='dbt', bash_command='dbt run', cwd='/opt/airflow/dags/analytics')\n"
    "    ssh = SSHOperator(task_id='ssh', ssh_conn_id='prod', command='ls')\n"
)


def test_apply_succeeds_for_a_dbt_dag_with_output_nested_in_the_source(tmp_path: Path) -> None:
    source = tmp_path / "dags"
    _write_files(
        source,
        {
            "dag.py": _DBT_AND_SSH_DAG,
            "analytics/dbt_project.yml": "name: analytics\n",
            "analytics/models/m.sql": "select 1\n",
        },
    )
    output = source / "flowx_output"
    gaps = _prepare_source(source, output)
    assert _stage(output, _candidate(gaps[0])) == 0

    accept = ["resolve-agentic", "apply", "--source", "airflow", "--output-dir", str(output)]
    assert adapter_main([*accept, "--accept-gap", gaps[0]["gap_id"]]) == 0


def test_prepare_skips_an_output_folder_inside_a_referenced_dbt_project(tmp_path: Path) -> None:
    source = tmp_path / "dags"
    _write_files(
        source,
        {
            "dag.py": _DBT_AND_SSH_DAG,
            "analytics/dbt_project.yml": "name: analytics\n",
            "analytics/models/m.sql": "select 1\n",
        },
    )
    output = source / "analytics" / "models" / "out"
    _write_files(output, {"generated.sql": "select 2\n"})

    _prepare_source(source, output)

    snapshot = output / ".work" / "agentic" / "source"
    copied = sorted(path.relative_to(snapshot).as_posix() for path in snapshot.rglob("*") if path.is_file())
    assert copied == ["analytics/dbt_project.yml", "analytics/models/m.sql", "dag.py"]


def test_discovery_skips_a_marked_output_folder(tmp_path: Path) -> None:
    _write_files(tmp_path, {"dag.py": _DBT_AND_SSH_DAG, "out/.work/agentic/source/dag.py": _DBT_AND_SSH_DAG})
    mark_output_folder(tmp_path / "out")

    assert [path.relative_to(tmp_path).as_posix() for path in discover_dags(tmp_path)] == ["dag.py"]
