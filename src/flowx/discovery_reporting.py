"""Projects audited migration reporting stored with a source graph."""

from __future__ import annotations

from typing import Any

INVENTORY_METADATA_PROPERTY = "inventory_metadata"

_COUNT_FIELDS = (
    "audited_activity_count",
    "deterministic_count",
    "agentic_count",
    "failed_count",
    "excluded_count",
    "unsupported_count",
)
_TEXT_FIELDS = ("reconciliation_status", "migration_status")
_LIST_FIELDS = ("findings", "transformations")
_REPORT_FIELDS = frozenset((*_COUNT_FIELDS, *_TEXT_FIELDS, *_LIST_FIELDS, "ready_to_deploy"))


def project_inventory_reporting(metadata: dict[str, Any]) -> dict[str, Any]:
    """Validates audited reporting metadata and adds its coverage percentages.

    Args:
        metadata: Source-owned reporting fields persisted in the hashed graph.

    Returns:
        The per-pipeline reporting fields with coverage over audited candidates.

    Raises:
        ValueError: Required fields are missing, unknown, or malformed.
    """
    if not isinstance(metadata, dict) or set(metadata) != _REPORT_FIELDS:
        raise ValueError("inventory_metadata must contain the complete audited reporting field set")
    for name in _COUNT_FIELDS:
        if type(metadata[name]) is not int or metadata[name] < 0:
            raise ValueError(f"inventory_metadata.{name} must be a non-negative integer")
    for name in _TEXT_FIELDS:
        if not isinstance(metadata[name], str) or not metadata[name]:
            raise ValueError(f"inventory_metadata.{name} must be a non-empty string")
    for name in _LIST_FIELDS:
        if not isinstance(metadata[name], list) or not all(isinstance(item, dict) for item in metadata[name]):
            raise ValueError(f"inventory_metadata.{name} must be a list of objects")
    if type(metadata["ready_to_deploy"]) is not bool:
        raise ValueError("inventory_metadata.ready_to_deploy must be a boolean")
    audited = metadata["audited_activity_count"]
    deterministic = metadata["deterministic_count"]
    translated = deterministic + metadata["agentic_count"]
    return {
        **metadata,
        "coverage_pct": round(100.0 * translated / audited, 1) if audited else 0.0,
        "deterministic_coverage_pct": round(100.0 * deterministic / audited, 1) if audited else 0.0,
    }


def summarize_inventory_reporting(entries: list[dict[str, Any]]) -> dict[str, Any]:
    """Aggregates the audited reporting fields without counting emitted target tasks.

    Args:
        entries: Validated per-pipeline reporting fields.

    Returns:
        Audited totals, coverage, readiness, and aggregate reconciliation status.
    """
    counts = {name: sum(entry[name] for entry in entries) for name in _COUNT_FIELDS}
    audited = counts["audited_activity_count"]
    deterministic = counts["deterministic_count"]
    statuses = {entry["reconciliation_status"] for entry in entries}
    status = (
        "failed"
        if "failed" in statuses
        else "verified_with_gaps"
        if "verified_with_gaps" in statuses
        else "excluded"
        if entries and all(entry["migration_status"] == "excluded" for entry in entries)
        else "verified"
    )
    return {
        **counts,
        "activity_count": audited,
        "coverage_pct": round(100.0 * (deterministic + counts["agentic_count"]) / audited, 1) if audited else 0.0,
        "deterministic_coverage_pct": round(100.0 * deterministic / audited, 1) if audited else 0.0,
        "ready_to_deploy_count": sum(entry["ready_to_deploy"] for entry in entries),
        "reconciliation_status": status,
    }
