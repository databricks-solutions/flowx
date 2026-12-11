"""Project discovery graphs into the ``inventory.json`` document.

Every source that maps onto :class:`~flowx.models.discovery.SourceGraph` gets the
same ``{source, source_dir, pipelines, summary}`` document from this one code
path, which the reporting layer and the MCP surface read back. It keeps the
historical ADF activity keys and adds standardised ones; see
:func:`build_source_inventory`.
"""

from __future__ import annotations

from typing import Any

from flowx.discovery_lineage import distinct_motif_matches, walk_nodes
from flowx.discovery_reporting import (
    INVENTORY_METADATA_PROPERTY,
    project_inventory_reporting,
    summarize_inventory_reporting,
)
from flowx.lineage_serde import lineage_to_dict
from flowx.models.discovery import SourceGraph, SourceNode
from flowx.models.lineage import MotifAnnotation

# Well-known property key under which a mapper records a node's Databricks-target
# translation strategy ("deterministic" / "agentic" / "unsupported"). Kept in the
# free-form properties seam because strategy is a target concern, not a shared
# source concept, so it earns no typed field on the discovery graph.
STRATEGY_PROPERTY = "strategy"
INVENTORY_VISIBLE_PROPERTY = "inventory_visible"

_DETERMINISTIC = "deterministic"
_AGENTIC = "agentic"
_UNSUPPORTED = "unsupported"


def build_source_inventory(
    graphs: list[SourceGraph],
    *,
    source: str,
    source_dir: str,
    include_empty_pipelines: bool = True,
    source_graphs_sha256: str | None = None,
) -> dict[str, Any]:
    """Project a list of source graphs into the ``inventory.json`` document.

    Args:
        graphs: The source workflows to inventory, already mapped onto the
            discovery graph contract.
        source: Source discriminator for the top-level ``source`` field
            (``SOURCE_ADF`` / ``SOURCE_AIRFLOW``).
        source_dir: Original source directory, echoed back for provenance.
        include_empty_pipelines: When ``False``, a graph that contributes no
            activities is left out of the ``pipelines`` list but still counted in
            ``summary.pipeline_count`` -- this reproduces ADF's long-standing
            behaviour of omitting zero-activity pipelines from the per-pipeline
            listing while still reporting them in the totals. Sources that list
            every workflow (Airflow) leave this ``True``.
        source_graphs_sha256: The ``document_sha256`` of the persisted
            ``source_graphs.json`` these graphs were written to, recorded as a
            top-level key so later phases can tell which saved graph the
            inventory describes. Omitted when ``None``.

    Each activity entry is built by :func:`_activity_entry`, with the strategy read
    from ``node.properties["strategy"]`` (:data:`STRATEGY_PROPERTY`). Container
    children are listed depth-first after their container. A node whose
    ``inventory_visible`` property is exactly ``False`` (for example an Airflow
    TaskGroup kept only for structure) is left out of the list and the counts,
    while its children are still listed. Only that node's own entry goes: other
    activities' ``depends_on`` and ``dependencies``, the ``lineage`` block and motif
    ``member_task_keys`` are written as the graph has them, so a hidden node they name
    would dangle. A mapper that hides a node must therefore not name it anywhere else
    in the graph, remapping such references itself (for example to the group's
    visible children); the builder does not drop them, since a silently dropped
    upstream reads as no upstream at all.

    A graph with derived lineage gives its pipeline entry a ``lineage`` block with
    its ``control_edges`` and ``data_edges``. Detected motifs are not in that block;
    they go in a separate ``motifs`` list, and their member activities stay listed:
    collapsing a motif is a convert decision, never a discover one. Exact-duplicate detections
    (same ``motif_id`` and same member set) collapse to one (see
    :func:`~flowx.discovery_lineage.distinct_motif_matches`); overlapping-but-distinct matches are all kept.

    A source with independent audit counts stores its complete reporting metadata in
    ``graph.properties["inventory_metadata"]``. Those counts, findings, exclusions and readiness
    fields are projected here too, so discovery and enrichment reconstruct the same inventory
    from the hashed graph without reading source files or trusting edited inventory fields.

    Returns:
        A JSON-friendly dict with ``source``, ``source_dir``, ``pipelines`` and
        ``summary`` keys, plus ``source_graphs_sha256`` when given.

    Raises:
        ValueError: A graph's ``source`` differs from *source*, as the
            ``source_graphs.json`` reader and writer also refuse.
    """
    foreign = sorted({graph.source for graph in graphs if graph.source != source})
    if foreign:
        raise ValueError(f"inventory for source {source!r} was given graphs from another source: {foreign}")
    reporting = [
        project_inventory_reporting(graph.properties[INVENTORY_METADATA_PROPERTY])
        if INVENTORY_METADATA_PROPERTY in graph.properties
        else None
        for graph in graphs
    ]
    audited_reporting = [entry for entry in reporting if entry is not None]
    if audited_reporting and len(audited_reporting) != len(graphs):
        raise ValueError("inventory_metadata must be present on every graph in an audited inventory")
    pipeline_entries: list[dict[str, Any]] = []
    deterministic = 0
    agentic = 0
    unsupported = 0

    for graph, report in zip(graphs, reporting, strict=True):
        flattened = [
            node for node in walk_nodes(graph.tasks) if node.properties.get(INVENTORY_VISIBLE_PROPERTY) is not False
        ]
        for node in flattened:
            strategy = _strategy(node)
            if strategy == _DETERMINISTIC:
                deterministic += 1
            elif strategy == _AGENTIC:
                agentic += 1
            else:
                unsupported += 1
        if flattened or include_empty_pipelines:
            entry: dict[str, Any] = {
                "name": graph.name,
                "activities": [_activity_entry(node) for node in flattened],
            }
            if graph.lineage is not None:
                lineage_block = lineage_to_dict(graph.lineage)
                del lineage_block["motifs"]
                entry["lineage"] = lineage_block
                if graph.lineage.motifs:
                    entry["motifs"] = distinct_motif_matches(
                        [_motif_entry(motif) for motif in graph.lineage.motifs],
                        motif_key=lambda motif_entry: (motif_entry["motif_id"], motif_entry["member_task_keys"]),
                    )
            if report is not None:
                entry.update(report)
            pipeline_entries.append(entry)

    total = deterministic + agentic + unsupported
    coverage_pct = round((deterministic + agentic) / total * 100, 1) if total else 0.0

    inventory: dict[str, Any] = {
        "source": source,
        "source_dir": source_dir,
        "pipelines": pipeline_entries,
        "summary": {
            "pipeline_count": len(graphs),
            "activity_count": total,
            "deterministic_count": deterministic,
            "agentic_count": agentic,
            "unsupported_count": unsupported,
            "coverage_pct": coverage_pct,
        },
    }
    if source_graphs_sha256 is not None:
        inventory["source_graphs_sha256"] = source_graphs_sha256
    if audited_reporting:
        inventory["summary"].update(summarize_inventory_reporting(audited_reporting))
    return inventory


def _strategy(node: SourceNode) -> str:
    """Return the node's strategy, treating a missing or unrecognised one as unsupported.

    The summary counts and the activity entry both use this, so they always agree.
    """
    strategy = node.properties.get(STRATEGY_PROPERTY)
    return strategy if strategy in (_DETERMINISTIC, _AGENTIC) else _UNSUPPORTED


def _activity_entry(node: SourceNode) -> dict[str, Any]:
    """Build one per-activity inventory entry from a node.

    The first three keys (plus ``depends_on`` when the node has dependencies)
    reproduce the historical ADF activity shape byte-for-byte; the rest are the
    additive standardised fields.

    ``depends_on`` lists each upstream by name as the source wrote it, as the
    historical shape did: the dependency's ``upstream_name`` when the mapper kept one,
    otherwise its ``upstream``. The name is never looked up by task key, because two
    names can share a key. It is kept so existing readers keep working; new
    readers should use ``dependencies``, whose ``upstream`` is the task key, so it
    joins with ``task_key``, and which also records each edge's conditions and
    whether it resolved.

    The entry does not carry the node's ``raw`` source payload. That payload is on
    every node in ``source_graphs.json`` (and in the verbatim ``<pipeline>.arm.json``
    for ADF), so repeating it here would only add tokens for an agent reading a big
    factory, and would stop the inventory being shared without the source code.
    """
    entry: dict[str, Any] = {
        "name": node.name if node.name is not None else node.task_key,
        "type": node.native_type,
        "strategy": _strategy(node),
    }
    upstream_names = [
        dependency.upstream if dependency.upstream_name is None else dependency.upstream_name
        for dependency in node.dependencies
    ]
    if upstream_names:
        entry["depends_on"] = upstream_names

    entry["task_key"] = node.task_key
    entry["dependencies"] = [
        {
            "upstream": dependency.upstream,
            "conditions": list(dependency.conditions),
            "resolved": dependency.resolved,
        }
        for dependency in node.dependencies
    ]
    return entry


def _motif_entry(motif: MotifAnnotation) -> dict[str, Any]:
    """Project one motif annotation into its additive inventory entry.

    Surfacing only: ``member_task_keys`` names the participating activities by the
    same task keys their activity entries carry (for ADF, the key convert gives each
    activity name), so a consumer can join a motif back to its members, and to
    convert's tasks before any motif is collapsed. The detector reports its confidence as
    human-readable rationale rather than a numeric score, so the annotation's
    ``notes`` are surfaced verbatim as ``confidence_notes``, the inventory's
    long-standing key.
    """
    return {
        "motif_id": motif.motif_id,
        "display_name": motif.display_name,
        "databricks_replacement": motif.databricks_replacement,
        "member_task_keys": list(motif.member_task_keys),
        "source_type_hint": motif.source_type_hint,
        "confidence_notes": list(motif.notes),
    }
