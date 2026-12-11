"""Captures Airflow's audit and readiness fields for persisted discovery reporting."""

from __future__ import annotations

from collections.abc import Iterable
from copy import deepcopy
from typing import Any

from flowx.models.ir import Pipeline


def is_ready_to_deploy(pipeline: Pipeline) -> bool:
    """Returns whether a DAG is included and has no unresolved migration gaps.

    Args:
        pipeline: Lowered DAG carrying its reconciliation status.

    Returns:
        Whether the DAG completed deterministic translation without gaps.
    """
    return pipeline.migration_status != "excluded" and pipeline.reconciliation_status in (None, "verified")


def pipeline_inventory_metadata(pipeline: Pipeline, strategies: Iterable[str]) -> dict[str, Any]:
    """Captures audited counts and findings independently of inventory rendering.

    Args:
        pipeline: Reconciled DAG, including any exclusion rewrites.
        strategies: Visible source-node classifications used when an audit count is absent.

    Returns:
        Reporting metadata to persist inside the source graph's content hash.
    """
    classifications = list(strategies)
    return {
        "audited_activity_count": int(pipeline.audit.get("audited_activity_count", len(classifications))),
        "deterministic_count": int(pipeline.audit.get("deterministic_count", classifications.count("deterministic"))),
        "agentic_count": int(pipeline.audit.get("agentic_count", classifications.count("agentic"))),
        "failed_count": int(pipeline.audit.get("failed_count", 0)),
        "excluded_count": int(pipeline.audit.get("excluded_count", 0)),
        "unsupported_count": classifications.count("unsupported"),
        "reconciliation_status": pipeline.reconciliation_status or "verified",
        "migration_status": pipeline.migration_status,
        "ready_to_deploy": is_ready_to_deploy(pipeline),
        "findings": deepcopy(pipeline.not_translatable),
        "transformations": deepcopy(pipeline.audit.get("transformations", [])),
    }
