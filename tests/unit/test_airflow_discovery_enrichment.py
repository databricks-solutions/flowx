"""Airflow inventory reconstruction from the persisted discovery graphs."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from flowx.discovery_insights import enrich_inventory, project_inventory
from flowx.discovery_serde import read_source_graphs
from flowx.reporting.coverage import build_coverage_rows
from flowx.sources.airflow.discover import main as discover_main


@pytest.mark.parametrize(
    ("body", "excluded", "status"),
    [
        ('task = BashOperator(task_id="run", bash_command="echo ready")', False, "verified"),
        ('task = UnknownOperator(task_id="run")', False, "verified_with_gaps"),
        (
            'tasks = [BashOperator(task_id=f"run_{index}", bash_command="echo ready") for index in range(2)]',
            False,
            "failed",
        ),
        ('task = BashOperator(task_id="run", bash_command="echo ready")', True, "verified"),
        ('task = UnknownOperator(task_id="run")', True, "verified_with_gaps"),
    ],
    ids=["verified", "placeholder", "failed", "excluded", "excluded-with-gap"],
)
def test_enrichment_preserves_airflow_reporting_from_saved_graphs(
    tmp_path: Path, body: str, excluded: bool, status: str
) -> None:
    source = tmp_path / "dag.py"
    source.write_text(
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        "with DAG(dag_id='workflow', schedule='@daily') as dag:\n"
        f"    {body}\n",
        encoding="utf-8",
    )
    output = tmp_path / "output"
    arguments = ["--source-dir", str(source), "--output-dir", str(output)]
    if excluded:
        arguments.extend(["--exclude-dag", "workflow"])
    assert discover_main(arguments) == (1 if status == "failed" else 0)
    metadata = output / "metadata"
    inventory_path = metadata / "inventory.json"
    baseline = json.loads(inventory_path.read_text(encoding="utf-8"))
    baseline_coverage = build_coverage_rows(metadata)
    graph_bytes = (metadata / "source_graphs.json").read_bytes()
    assert baseline["pipelines"][0]["reconciliation_status"] == status
    source.unlink()

    result = enrich_inventory(output, insights={"overview": "Review the source migration."})

    assert result["ok"], result
    enriched_bytes = inventory_path.read_bytes()
    enriched = json.loads(enriched_bytes)
    insights = enriched.pop("insights")
    assert enriched == baseline
    assert build_coverage_rows(metadata) == baseline_coverage
    assert (metadata / "source_graphs.json").read_bytes() == graph_bytes
    assert insights["source_graphs_sha256"] == baseline["source_graphs_sha256"]
    assert project_inventory(read_source_graphs(metadata / "source_graphs.json"), baseline) == baseline
    assert enrich_inventory(output, insights={"overview": "Review the source migration."}) == result
    assert inventory_path.read_bytes() == enriched_bytes


def test_saved_graph_reconstruction_ignores_edited_airflow_inventory_fields(tmp_path: Path) -> None:
    source = tmp_path / "dag.py"
    source.write_text(
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        "with DAG(dag_id='excluded', schedule=None) as dag:\n"
        "    task = BashOperator(task_id='run', bash_command='echo ready')\n",
        encoding="utf-8",
    )
    output = tmp_path / "output"
    assert discover_main(["--source-dir", str(source), "--output-dir", str(output), "--exclude-dag", "excluded"]) == 0
    metadata = output / "metadata"
    baseline = json.loads((metadata / "inventory.json").read_text(encoding="utf-8"))
    edited = json.loads(json.dumps(baseline))
    edited["pipelines"][0].update({"excluded_count": 0, "migration_status": "included", "coverage_pct": 100.0})
    edited["summary"].update({"excluded_count": 0, "coverage_pct": 100.0})

    reconstructed = project_inventory(read_source_graphs(metadata / "source_graphs.json"), edited)

    assert reconstructed == baseline


def test_reporting_metadata_is_covered_by_the_source_graph_digest(tmp_path: Path) -> None:
    source = tmp_path / "dag.py"
    source.write_text(
        "from airflow import DAG\nwith DAG(dag_id='workflow', schedule=None) as dag:\n    pass\n",
        encoding="utf-8",
    )
    output = tmp_path / "output"
    discover_main(["--source-dir", str(source), "--output-dir", str(output)])
    metadata = output / "metadata"
    inventory_bytes = (metadata / "inventory.json").read_bytes()
    graphs_path = metadata / "source_graphs.json"
    document = json.loads(graphs_path.read_text(encoding="utf-8"))
    document["graphs"][0]["properties"]["inventory_metadata"]["excluded_count"] = 99
    graphs_path.write_text(json.dumps(document), encoding="utf-8")

    result = enrich_inventory(output, insights={"overview": "Review the source migration."})

    assert result["ok"] is False
    assert "document_sha256" in " ".join(result["violations"])
    assert (metadata / "inventory.json").read_bytes() == inventory_bytes
    assert not (metadata / "agentic_insights.json").exists()


def test_hosted_enrichment_preserves_airflow_exclusions(tmp_path: Path) -> None:
    server = pytest.importorskip("flowx.mcp.server")
    source = tmp_path / "dag.py"
    source.write_text(
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        "with DAG(dag_id='workflow', schedule=None) as dag:\n"
        "    task = BashOperator(task_id='run', bash_command='echo ready')\n",
        encoding="utf-8",
    )
    output = tmp_path / "output"
    assert discover_main(["--source-dir", str(source), "--output-dir", str(output), "--exclude-dag", "workflow"]) == 0
    inventory_path = output / "metadata" / "inventory.json"
    baseline = json.loads(inventory_path.read_text(encoding="utf-8"))

    prepared = server._cmd_enrich({"output_dir": str(output), "action": "prepare"})

    assert prepared["ok"], prepared
    files = prepared["bundle"]["files"]
    document = json.loads(files["source_graphs.json"])
    assert document["document_sha256"] == baseline["source_graphs_sha256"]
    applied = server._cmd_enrich(
        {"output_dir": str(output), "action": "apply", "insights": {"overview": "Review the excluded DAG."}}
    )
    assert applied["ok"], applied
    enriched = json.loads(inventory_path.read_text(encoding="utf-8"))
    del enriched["insights"]
    assert enriched == baseline
