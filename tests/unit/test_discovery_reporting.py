"""Audited reporting projection shared by discovery and enrichment."""

from __future__ import annotations

from typing import Any

import pytest

from flowx.discovery_inventory import build_source_inventory
from flowx.discovery_reporting import (
    INVENTORY_METADATA_PROPERTY,
    project_inventory_reporting,
    summarize_inventory_reporting,
)
from flowx.models.discovery import SourceGraph


def _metadata(**overrides: Any) -> dict[str, Any]:
    return {
        "audited_activity_count": 8,
        "deterministic_count": 7,
        "agentic_count": 1,
        "failed_count": 0,
        "excluded_count": 0,
        "unsupported_count": 0,
        "reconciliation_status": "verified_with_gaps",
        "migration_status": "included",
        "ready_to_deploy": False,
        "findings": [],
        "transformations": [],
        **overrides,
    }


@pytest.mark.parametrize(("audited", "failed", "coverage", "deterministic"), [(8, 0, 100.0, 87.5), (9, 1, 88.9, 77.8)])
def test_reporting_uses_audited_candidates_not_emitted_nodes(
    audited: int, failed: int, coverage: float, deterministic: float
) -> None:
    metadata = _metadata(
        audited_activity_count=audited,
        failed_count=failed,
        reconciliation_status="failed" if failed else "verified_with_gaps",
    )
    graph = SourceGraph(name="audited", source="unit", properties={INVENTORY_METADATA_PROPERTY: metadata})

    inventory = build_source_inventory([graph], source="unit", source_dir="/source")

    assert inventory["summary"]["activity_count"] == audited
    assert inventory["summary"]["coverage_pct"] == coverage
    assert inventory["summary"]["deterministic_coverage_pct"] == deterministic
    assert inventory["pipelines"][0]["failed_count"] == failed
    assert inventory["summary"]["reconciliation_status"] == metadata["reconciliation_status"]


@pytest.mark.parametrize(
    ("name", "value"),
    [
        ("audited_activity_count", -1),
        ("failed_count", True),
        ("reconciliation_status", None),
        ("migration_status", ""),
        ("findings", "not a list"),
        ("transformations", ["not an object"]),
        ("ready_to_deploy", "true"),
    ],
)
def test_malformed_persisted_reporting_is_rejected(name: str, value: Any) -> None:
    with pytest.raises(ValueError, match=name):
        project_inventory_reporting(_metadata(**{name: value}))


@pytest.mark.parametrize("remove", [True, False])
def test_reporting_cannot_supply_unknown_fields_or_omit_required_ones(remove: bool) -> None:
    metadata = _metadata()
    if remove:
        del metadata["failed_count"]
    else:
        metadata["activities"] = []
    with pytest.raises(ValueError, match="field set"):
        project_inventory_reporting(metadata)


def test_audited_and_unaudited_graphs_cannot_silently_mix() -> None:
    audited = SourceGraph(name="audited", source="unit", properties={INVENTORY_METADATA_PROPERTY: _metadata()})
    unaudited = SourceGraph(name="unaudited", source="unit")
    with pytest.raises(ValueError, match="every graph"):
        build_source_inventory([audited, unaudited], source="unit", source_dir="/source")


def test_zero_candidates_and_exclusions_remain_visible() -> None:
    empty = _metadata(audited_activity_count=0, deterministic_count=0, agentic_count=0)
    assert project_inventory_reporting(empty)["coverage_pct"] == 0.0
    assert project_inventory_reporting(empty)["deterministic_coverage_pct"] == 0.0
    excluded = _metadata(
        deterministic_count=0,
        agentic_count=0,
        excluded_count=8,
        migration_status="excluded",
        reconciliation_status="verified",
    )

    summary = summarize_inventory_reporting([excluded])

    assert summary["activity_count"] == 8
    assert summary["coverage_pct"] == 0.0
    assert summary["deterministic_coverage_pct"] == 0.0
    assert summary["excluded_count"] == 8
    assert summary["reconciliation_status"] == "excluded"
