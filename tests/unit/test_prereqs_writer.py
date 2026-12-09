"""Unit tests for flowx.bundler.prereqs_writer."""

from __future__ import annotations

import pytest

from flowx.bundler.prereqs_writer import build_prereqs, render_setup_md
from flowx.models.dab import DabNotebook, SecretInstruction


class TestSecretsUnion:
    """Change fix-setup-md-secrets-union-with-secret-instructions (P1): LSC3-006."""

    def test_workflow_secrets_union_with_notebook_scanned_scopes(self):
        """SETUP.md secrets section must list both notebook-scanned and
        workflow.secrets sources without duplicating any (scope, key) pair."""
        notebooks = [
            DabNotebook(
                relative_path="notebooks/x.py",
                content=(
                    "# Databricks notebook source\n"
                    "auth_token = dbutils.secrets.get("
                    'scope="lakeh_a_pl_operational_sendMail", key="auth-credential")\n'
                ),
            )
        ]
        secret_instructions = [
            SecretInstruction(
                scope="lakeh_ls_keyvault",
                key="adapp-clientSecret",
                value_source="Azure Key Vault: lakeh-kv/adapp-clientSecret",
            ),
            # Same pair as the notebook scan -- must not be duplicated.
            SecretInstruction(
                scope="lakeh_a_pl_operational_sendMail",
                key="auth-credential",
                value_source="duplicate of notebook scan",
            ),
        ]
        prereqs = build_prereqs(
            notebooks=notebooks,
            tasks=[],
            known_bundle_jobs=set(),
            secret_instructions=secret_instructions,
        )
        # Both scopes present in the union, no duplicate keys.
        assert "lakeh_ls_keyvault" in prereqs.secrets
        assert "adapp-clientSecret" in prereqs.secrets["lakeh_ls_keyvault"]
        assert "lakeh_a_pl_operational_sendMail" in prereqs.secrets
        assert prereqs.secrets["lakeh_a_pl_operational_sendMail"] == {"auth-credential"}

    def test_setup_md_lists_unioned_secrets(self):
        """SETUP.md Option A renders every (scope, key) from the union."""
        notebooks = [
            DabNotebook(
                relative_path="notebooks/x.py",
                content=('auth_token = dbutils.secrets.get(scope="scope_from_notebook", key="key_from_notebook")\n'),
            )
        ]
        secret_instructions = [
            SecretInstruction(
                scope="scope_from_workflow",
                key="key_from_workflow",
                value_source="Azure Key Vault",
            ),
        ]
        prereqs = build_prereqs(
            notebooks=notebooks,
            tasks=[],
            known_bundle_jobs=set(),
            secret_instructions=secret_instructions,
        )
        md = render_setup_md(prereqs, bundle_name="test_bundle")
        # Both (scope, key) pairs must appear in the rendered SETUP.md.
        assert "scope_from_notebook" in md
        assert "key_from_notebook" in md
        assert "scope_from_workflow" in md
        assert "key_from_workflow" in md


class TestSkippedPipelines:
    """PR #6: skipped malformed report entries surface in SETUP.md instead of aborting package."""

    def test_setup_md_lists_skipped_pipelines(self):
        """SETUP.md documents every skipped pipeline so a dropped entry is not silent."""
        prereqs = build_prereqs(
            notebooks=[],
            tasks=[],
            known_bundle_jobs=set(),
            skipped_pipelines=["orphaned_pipeline", "index 3 (not a JSON object)"],
        )
        md = render_setup_md(prereqs, bundle_name="test_bundle")
        assert "Skipped pipelines" in md
        # Names are stored bare and backtick-wrapped by the renderer (no repr quotes).
        assert "- `orphaned_pipeline`" in md
        assert "- `index 3 (not a JSON object)`" in md
        assert "'orphaned_pipeline'" not in md

    def test_skipped_pipelines_make_prereqs_non_empty(self):
        """A report with only skipped entries must still render a non-empty SETUP.md."""
        prereqs = build_prereqs(
            notebooks=[],
            tasks=[],
            known_bundle_jobs=set(),
            skipped_pipelines=["index 0"],
        )
        assert not prereqs.is_empty()


@pytest.mark.parametrize(
    ("task_type", "configuration", "libraries", "expected_path", "expected_action"),
    [
        ("notebook_task", {"notebook_path": "/Shared/extract"}, [], "/Shared/extract", 'set(key="count"'),
        ("spark_python_task", {"python_file": "extract.py"}, [], "extract.py", 'set(key="count"'),
        (
            "spark_jar_task",
            {"main_class_name": "Extract"},
            [{"jar": "/Volumes/extract.jar"}],
            "/Volumes/extract.jar",
            "redesign needed",
        ),
        ("run_job_task", {"job_id": 123}, [], "", "A parent job cannot read a child job"),
        ("sql_task", {"query": {"query_id": "123"}}, [], "", "SQL tasks cannot set task values"),
        (
            "sql_task",
            {"file": {"path": "../src/query.sql"}},
            [],
            "../src/query.sql",
            "SQL tasks cannot set task values",
        ),
    ],
)
def test_task_value_warning(task_type, configuration, libraries, expected_path, expected_action):
    """Reports each reference to a producer whose output needs manual wiring."""
    tasks = [
        {"task_key": "extract", task_type: configuration, "libraries": libraries},
        {"task_key": "consume", "condition_task": {"left": "{{tasks.extract.values.count}}"}},
    ]
    prereqs = build_prereqs(notebooks=[], tasks=tasks, known_bundle_jobs=set())
    assert len(prereqs.task_value_warnings) == 1
    warning = prereqs.task_value_warnings[0]
    assert warning == dict(
        consumer="consume",
        field="condition_task.left",
        producer="extract",
        key="count",
        path=expected_path,
        action=warning["action"],
    )
    markdown = render_setup_md(prereqs, bundle_name="example")
    assert expected_action in markdown
    assert "no external prerequisites" not in markdown
    assert "dbutils.notebook.exit()" in markdown


@pytest.mark.parametrize("source_path", [None, "/Shared/extract"])
def test_generated_and_copied_notebook_task_values(source_path):
    """Distinguishes generated notebooks from unchanged workspace downloads."""
    notebook = DabNotebook(relative_path="notebooks/extract.py", source_path=source_path)
    tasks = [
        {"task_key": "extract", "notebook_task": {"notebook_path": "../src/notebooks/extract.py"}},
        {
            "task_key": "consume",
            "notebook_task": {
                "notebook_path": "/Shared/consume",
                "base_parameters": {"count": "prefix {{tasks.extract.values.count}} suffix"},
            },
        },
    ]
    prereqs = build_prereqs(notebooks=[notebook], tasks=tasks, known_bundle_jobs=set())
    assert bool(prereqs.task_value_warnings) == bool(source_path)
    markdown = render_setup_md(prereqs, bundle_name="example")
    assert ("## Task values from user code" in markdown) == bool(source_path)
    if source_path:
        assert source_path in markdown
        assert "notebook_task.base_parameters.count" in markdown
    else:
        assert "no external prerequisites" in markdown


def test_task_values_without_matching_producer():
    """Leaves missing producer handling to the dangling-reference check."""
    prereqs = build_prereqs(
        notebooks=[], tasks=[{"task_key": "consume", "value": "{{tasks.missing.values.key}}"}], known_bundle_jobs=set()
    )
    assert "## Task values from user code" not in render_setup_md(prereqs, bundle_name="example")


def test_task_value_producers_are_scoped_to_their_jobs():
    """Does not confuse a generated producer with another job's existing notebook."""
    first = [
        {"task_key": "extract", "notebook_task": {"notebook_path": "../src/notebooks/generated.py"}},
        {"task_key": "consume", "value": "{{tasks.extract.values.count}}"},
    ]
    second = [{"task_key": "extract", "notebook_task": {"notebook_path": "/Shared/other"}}]
    prereqs = build_prereqs(
        notebooks=[DabNotebook(relative_path="notebooks/generated.py")],
        tasks=first + second,
        task_groups=[first, second],
        known_bundle_jobs=set(),
    )
    assert not prereqs.task_value_warnings


def test_nested_task_value_fields():
    """Reports loop inputs and nested task parameters under their respective consumers."""
    tasks = [
        {"task_key": "extract", "notebook_task": {"notebook_path": "/Shared/extract"}},
        {
            "task_key": "loop",
            "for_each_task": {
                "inputs": "{{tasks.extract.values.items}}",
                "task": {"task_key": "body", "spark_python_task": {"parameters": ["{{tasks.extract.values.count}}"]}},
            },
        },
    ]
    prereqs = build_prereqs(notebooks=[], tasks=tasks, known_bundle_jobs=set())
    assert [(warning["consumer"], warning["field"]) for warning in prereqs.task_value_warnings] == [
        ("loop", "for_each_task.inputs"),
        ("body", "spark_python_task.parameters[0]"),
    ]


@pytest.mark.parametrize(
    ("task_type", "configuration", "expected_field"),
    [
        (
            "notebook_task",
            {"base_parameters": {"for_each_task": "{{tasks.extract.values.count}}"}},
            "notebook_task.base_parameters.for_each_task",
        ),
        (
            "run_job_task",
            {"job_parameters": {"for_each_task": {"task": "{{tasks.extract.values.count}}"}}},
            "run_job_task.job_parameters.for_each_task.task",
        ),
    ],
)
def test_task_value_fields_named_for_each_task(task_type, configuration, expected_field):
    """Reports task value references in parameters named for_each_task."""
    tasks = [
        {"task_key": "extract", "notebook_task": {"notebook_path": "/Shared/extract"}},
        {"task_key": "consume", task_type: configuration},
    ]
    prereqs = build_prereqs(notebooks=[], tasks=tasks, known_bundle_jobs=set())
    assert [(warning["consumer"], warning["field"]) for warning in prereqs.task_value_warnings] == [
        ("consume", expected_field),
    ]
