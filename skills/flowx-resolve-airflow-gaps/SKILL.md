---
name: flowx-resolve-airflow-gaps
description: Resolve source-reconciled Airflow leaf gaps through the fingerprint-bound flowx contract. Use after Airflow conversion emits PlaceholderActivity tasks and before packaging the reviewed report.
---

# Resolve Airflow Leaf Gaps

Use this workflow only for Airflow reports whose deterministic conversion succeeded with gaps. Flowx owns source parsing, task identity, dependencies, task policy, IR, and packaging. This skill reasons about one prepared gap at a time using the pinned migration knowledge from [`park-peter/airflow-to-dabs`](https://github.com/park-peter/airflow-to-dabs/tree/main/providers/flowx-gap-resolver). It must not parse the DAG independently or generate a second bundle.

Read [`references/contract-v1.md`](references/contract-v1.md) and the pinned [`airflow-to-dabs/providers/flowx-gap-resolver/PROFILE.md`](references/airflow-to-dabs/providers/flowx-gap-resolver/PROFILE.md) before authoring a resolution. The profile and every referenced knowledge file are vendored from the exact upstream tag and commit under `references/airflow-to-dabs/`. If required knowledge is unavailable, return `needs_input` or `deferred`; never infer missing operator semantics.

## 1. Prepare immutable gap envelopes

```bash
"$PY" -m flowx.adapter resolve-agentic prepare \
  --source airflow \
  --source-path <dag_file_or_directory> \
  --report <output_dir>/.work/translation_report.json \
  --output-dir <output_dir>
```

Preparation reparses the source, proves that it reproduces the deterministic report, and writes an immutable baseline, source snapshot, manifest, and `GapEnvelope v1` objects under `<output_dir>/.work/agentic/`. Each envelope hash-binds its allowed replacement kinds and any `required_capability` beyond the leaf contract. If the source or report no longer agrees, rerun convert first.

With MCP, call `flowx(command="resolve_agentic", parameters={"action": "prepare", "source": "airflow", "airflow_volume_path": ..., "report_path": ..., "output_dir": ...})`. The source may instead use `airflow_workspace_path`, `airflow_definitions`, or `airflow_source_path`.

## 2. Produce one candidate per gap

Read the prepared envelope rather than reopening or reparsing the DAG. Return one of:

- `resolved`: exactly one self-contained Python notebook or SQL payload.
- `needs_input`: a concrete question or prerequisite blocks a safe migration.
- `deferred`: the gap is outside the leaf-only contract and remains a linked failing placeholder.

`KubernetesPodOperator` commonly returns `needs_input` when the image, secrets, storage, networking, or compute assumptions cannot be preserved from the envelope alone. Do not present it as the default successful example.

Every source argument must appear exactly once in `argument_disposition` as `consumed`, `preserved_by_flowx`, `ignored`, or `needs_input`. Every disposition needs a rationale; an ignored argument must state the specific semantic loss. Never include task names, task keys, dependencies, retries, timeouts, clusters, schedules, or other graph/policy fields in the replacement.

Generated code must be self-contained, must not import Airflow through import statements or literal dynamic imports, and must contain no template expressions. Python notebooks must start with `# Databricks notebook source`. Put Databricks dynamic references in replacement parameters and read them through notebook widgets or SQL named parameters. Notebook parameter keys must avoid Flowx and Databricks task-schema namespaces. Comments, docstrings, and inert strings may mention Airflow for provenance; static validation is runtime hygiene, not a Python security sandbox.

## 3. Stage candidates

```bash
"$PY" -m flowx.adapter resolve-agentic stage \
  --source airflow \
  --output-dir <output_dir> \
  --candidate <candidate.json> [--candidate <candidate.json> ...]
```

Stage validates fingerprints, source/report hashes, the pinned provider version, argument disposition, generated-file hashes, Python imports, templates, and the constrained replacement schema. Tampering after staging is a hard failure. Identical content is idempotent; use `--replace` to replace different content for an already-staged gap. Stage returns an immutable, hash-addressed review-manifest path for the complete staged candidate set.

MCP accepts candidate objects inline with `action="stage"` and `candidates=[...]`.

## 4. Review and explicitly apply

Show the user each candidate's code, prerequisites, warnings, semantic deltas, ignored arguments, provider version, and model provenance. Apply only the fingerprints the user accepts:

```bash
"$PY" -m flowx.adapter resolve-agentic apply \
  --source airflow \
  --output-dir <output_dir> \
  --accept-gap <fingerprint> [--accept-gap <fingerprint> ...]
```

`--accept-all` is only for replaying candidates already staged in a prior step; never combine it with live candidate generation. It requires `--review-manifest <path>` and rejects the operation if the reviewed candidate IDs or hashes no longer exactly match the staged set. Apply always rebuilds from the immutable deterministic baseline, then proves task count, location, keys, dependencies, policy, and enclosing control flow are unchanged. It writes `.work/translation_report.agentic.json` and keeps accepted evidence under `metadata/agentic/` so package pruning does not destroy provenance.

To decline every staged candidate after reviewing that exact set, use:

```bash
"$PY" -m flowx.adapter resolve-agentic apply \
  --source airflow \
  --output-dir <output_dir> \
  --review-complete \
  --review-manifest <manifest-returned-by-stage>
```

This records the staged candidates as declined. Prepared gaps without a staged candidate remain unreviewed; the flag makes no claim about artifacts that did not exist.

Use a reduced `--accept-gap` allowlist to reject selected candidates while retaining others. Use `--reset` to discard all accepted resolutions and start over from the deterministic baseline. A normal apply after a source edit is a hard failure: rerun convert and prepare instead of applying stale results. Reset is the recovery path and restores the durable baseline even after source drift or normal `.work/` pruning.

With hosted MCP, every `action="apply"` call must resupply the same `airflow_volume_path`, `airflow_workspace_path`, `airflow_definitions`, or `airflow_source_path` used for prepare. The server removes each temporary hosted copy after the call, and apply verifies the resupplied source hashes before rebuilding from the immutable baseline.

Package the reviewed report explicitly:

```bash
"$PY" -m flowx.adapter package \
  --report <output_dir>/.work/translation_report.agentic.json \
  --output-dir <output_dir>
```

Package replays the kept baseline and accepted candidates before writing bundle files. Missing, modified, or inconsistent evidence fails preflight.

## How a migration ends

Package and resume report `accepted_count` and `reviewed_count`, plus:

- `unreviewed_count`: gaps in `gaps.json` not yet accepted or declined. That includes structural operators such as `BranchPythonOperator`, which no leaf candidate replaces but which review closes with a deferred candidate or a decline.
- `unreviewable_count`: placeholders with no gap in `gaps.json`, such as one for a DAG-level callback, which review cannot reach.

Through MCP, the status is one of:

- `completed`: no gap is left.
- `completed_with_reviewed_gaps`: a reviewed report in which every gap in `gaps.json` was accepted or declined, with placeholders left, such as declined, deferred, or unreviewable ones. It packages without a flag.
- `packaged_with_unresolved_gaps`: gaps were left unreviewed, which packaging accepts only with explicit acknowledgment: `allow_unresolved_gaps=true` through MCP, or `--allow-unresolved-gaps` on the CLI. This covers a partial review, a reset, and packaging the deterministic report without review.
- `packaged_without_failed_dags`: no gap is left, but `skip_failed_dags` left out the DAGs that failed reconciliation, which the result lists in `left_out_dags`. A task that triggers a left-out DAG becomes a placeholder that counts in `unreviewed_count`, so the status is then `packaged_with_unresolved_gaps`.

Prepare copies only what the deterministic report needs into its snapshot: the DAG files, the scripts, templates, and modules that translation recorded, the package `__init__.py` files of recorded modules, and, from a recorded dbt project, only the files dbt reads. Other files, such as `.env` files or keys next to the DAGs or inside a dbt project, are never copied. It compares the new copy with the source root recorded at conversion, so a different hosted temporary folder does not invalidate the report. If the snapshot still exceeds its limits, migrate reports why and lists the gaps that look leaf-resolvable under `potential_leaf_gaps`: do not stage a candidate until prepare returns a fingerprint-bound envelope.
