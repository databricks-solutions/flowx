"""Tests for the Databricks job settings an Airflow DAG's schedule carries over: timezone and pause state."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from flowx.bundler.dab_writer import pipeline_dict_to_ir, write_bundle
from flowx.ir_serde import pipeline_to_dict
from flowx.models.ir import Pipeline, PlaceholderActivity
from flowx.preparer.workflow_preparer import prepare_workflow
from flowx.sources.airflow.loader import load_airflow_dag


def _load(
    tmp_path: Path,
    dag_arguments: str,
    *,
    task: str = "BashOperator(task_id='t', bash_command='echo hi')",
    imports: str = "",
) -> Pipeline:
    dag_path = tmp_path / "dag.py"
    dag_path.write_text(
        imports + "import pendulum\n"
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        f"with DAG(dag_id='d', schedule_interval='0 1 * * *'{dag_arguments}) as dag:\n"
        f"    t = {task}\n",
        encoding="utf-8",
    )
    return load_airflow_dag(dag_path)


def _transformation(pipeline: Pipeline, code: str) -> dict | None:
    return next((item for item in pipeline.audit["transformations"] if item["code"] == code), None)


def test_schedule_without_a_timezone_discloses_the_utc_default(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, "")

    assert pipeline.schedule["timezone_id"] == "UTC"
    disclosure = _transformation(pipeline, "schedule_timezone_defaulted")
    assert disclosure is not None
    assert "default_timezone" in disclosure["message"]


def test_dag_start_date_timezone_is_not_disclosed(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, ", start_date=pendulum.datetime(2024, 1, 1, tz='Europe/Madrid')")

    assert pipeline.schedule["timezone_id"] == "Europe/Madrid"
    assert _transformation(pipeline, "schedule_timezone_defaulted") is None


def test_default_args_start_date_sets_the_schedule_timezone(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, ", default_args={'start_date': pendulum.datetime(2024, 1, 1, tz='America/New_York')}")

    assert pipeline.schedule["timezone_id"] == "America/New_York"
    assert _transformation(pipeline, "schedule_timezone_defaulted") is None


@pytest.mark.parametrize(
    "start_date",
    [
        "pendulum.datetime(2024, 1, 1)",
        "datetime.datetime(2024, 1, 1, tzinfo=datetime.timezone.utc)",
        "datetime.datetime(2024, 1, 1, tzinfo=pendulum.UTC)",
        "datetime.datetime(2024, 1, 1, tzinfo=ZoneInfo('UTC'))",
    ],
)
def test_utc_start_date_is_not_disclosed_as_defaulted(tmp_path: Path, start_date: str) -> None:
    pipeline = _load(tmp_path, f", start_date={start_date}", imports="import datetime\nfrom zoneinfo import ZoneInfo\n")

    assert pipeline.schedule["timezone_id"] == "UTC"
    assert _transformation(pipeline, "schedule_timezone_defaulted") is None


def test_manual_dag_with_a_start_date_has_no_schedule(tmp_path: Path) -> None:
    dag_path = tmp_path / "dag.py"
    dag_path.write_text(
        "from datetime import datetime\n"
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        "with DAG('manual', start_date=datetime(2024, 1, 1), schedule=None, catchup=False) as dag:\n"
        "    BashOperator(task_id='hi', bash_command='echo hi')\n",
        encoding="utf-8",
    )

    pipeline = load_airflow_dag(dag_path)

    assert pipeline.schedule is None
    assert pipeline.reconciliation_status == "verified"


def test_verified_job_waits_for_cutover(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, ", start_date=pendulum.datetime(2024, 1, 1, tz='UTC')")

    assert pipeline.reconciliation_status == "verified"
    assert pipeline.schedule["pause_status"] == "PAUSED"
    assert _transformation(pipeline, "schedule_paused_until_migration_completes") is not None
    assert _job(tmp_path, pipeline)["schedule"]["pause_status"] == "PAUSED"
    setup = (tmp_path / "bundle" / "SETUP.md").read_text()
    assert "Plan the Airflow cutover" in setup
    assert "flowx_deployment_root" in setup
    config = yaml.safe_load((tmp_path / "bundle" / "databricks.yml").read_text())
    assert config["variables"]["flowx_deployment_root"]["default"] == (
        "/Workspace/Users/${workspace.current_user.userName}/.bundle"
    )
    assert "workspace" not in config["targets"]["dev"]
    for target in ("staging", "prod"):
        assert config["targets"][target]["workspace"]["root_path"] == (
            "${var.flowx_deployment_root}/${bundle.name}/${bundle.target}"
        )
    assert "first unpublished batch" in setup


@pytest.mark.parametrize(
    ("schedule", "field"),
    [
        ({"kind": "schedule", "quartz_cron_expression": "0 0 1 * * ?", "timezone_id": "UTC"}, "schedule"),
        ({"kind": "periodic", "interval": 2, "unit": "DAYS"}, "trigger"),
        ({"kind": "file_arrival", "url": "/Volumes/main/raw/incoming/"}, "trigger"),
        ({"kind": "table_update", "table_names": ["main.raw.orders"], "condition": "ANY_UPDATED"}, "trigger"),
        ({"kind": "continuous"}, "continuous"),
    ],
)
def test_repackaging_an_active_airflow_report_starts_paused(tmp_path: Path, schedule: dict, field: str) -> None:
    pipeline = _load(tmp_path, "")
    pipeline.schedule = {**schedule, "pause_status": "UNPAUSED"}
    job = _job(tmp_path, pipeline)
    assert job[field]["pause_status"] == "PAUSED"
    assert pipeline.schedule["pause_status"] == "UNPAUSED"


def test_job_with_a_placeholder_task_is_scheduled_paused(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, "", task="BashOperator(task_id='t', bash_command='echo hi', cwd='/opt/work')")

    assert pipeline.reconciliation_status == "verified_with_gaps"
    assert pipeline.schedule["pause_status"] == "PAUSED"
    assert _transformation(pipeline, "schedule_paused_until_migration_completes") is not None


def test_job_with_a_dag_setting_gap_is_scheduled_paused(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, ", default_args=SHARED_DEFAULTS")

    assert pipeline.schedule["pause_status"] == "PAUSED"


@pytest.mark.parametrize(
    "dag_id",
    [
        "os.path.basename(__file__).replace('.py', '')",
        "os.path.splitext(os.path.basename(__file__))[0]",
        "Path(__file__).stem",
    ],
)
def test_dag_id_built_from_the_file_name_names_the_job(tmp_path: Path, dag_id: str) -> None:
    dag_path = tmp_path / "udp_dim_aircraft.py"
    dag_path.write_text(
        "import os\n"
        "from pathlib import Path\n"
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        f"DAG_ID = {dag_id}\n"
        "with DAG(dag_id=DAG_ID) as dag:\n"
        "    t = BashOperator(task_id='t', bash_command='echo hi')\n",
        encoding="utf-8",
    )

    pipeline = load_airflow_dag(dag_path)

    assert pipeline.name == "udp_dim_aircraft"
    assert pipeline.tags["dag_id"] == "udp_dim_aircraft"
    assert _transformation(pipeline, "dag_id_not_static") is None


def test_unresolvable_dag_id_is_disclosed(tmp_path: Path) -> None:
    dag_path = tmp_path / "job.py"
    dag_path.write_text(
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        "from settings import PREFIX\n"
        "with DAG(dag_id=f'{PREFIX}_load') as dag:\n"
        "    t = BashOperator(task_id='t', bash_command='echo hi')\n",
        encoding="utf-8",
    )

    pipeline = load_airflow_dag(dag_path)

    assert pipeline.tags["dag_id"] == "job"
    disclosure = _transformation(pipeline, "dag_id_not_static")
    assert disclosure is not None
    assert disclosure["expression"] == "f'{PREFIX}_load'"


def test_max_active_runs_sets_the_job_concurrency(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, ", max_active_runs=3, start_date=pendulum.datetime(2024, 1, 1, tz='UTC')")

    assert pipeline.max_concurrent_runs == 3
    assert pipeline.reconciliation_status == "verified"
    assert _transformation(pipeline, "max_concurrent_runs_defaulted") is None


def test_max_active_runs_above_the_job_limit_is_capped(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, ", max_active_runs=5000, start_date=pendulum.datetime(2024, 1, 1, tz='UTC')")

    assert pipeline.max_concurrent_runs == 1000
    assert pipeline.reconciliation_status == "verified"
    mapped = next(
        item
        for item in pipeline.audit["transformations"]
        if item["code"] == "dag_setting_mapped" and item["setting"] == "max_active_runs"
    )
    assert "5000" in mapped["message"]


def test_dynamic_max_active_runs_is_a_gap(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, ", max_active_runs=RUNS")

    assert pipeline.max_concurrent_runs is None
    assert any(item["details"].get("name") == "max_active_runs" for item in pipeline.not_translatable)


def test_unset_max_active_runs_on_a_scheduled_dag_is_disclosed(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, "")

    assert pipeline.max_concurrent_runs is None
    disclosure = _transformation(pipeline, "max_concurrent_runs_defaulted")
    assert disclosure is not None
    assert "16 by default" in disclosure["message"]


def test_max_concurrent_runs_reaches_the_bundle(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, ", max_active_runs=2, start_date=pendulum.datetime(2024, 1, 1, tz='UTC')")
    rehydrated, _ = pipeline_dict_to_ir(pipeline_to_dict(pipeline))
    out = tmp_path / "bundle"

    write_bundle(prepare_workflow(rehydrated), out, catalog="main", schema="a")

    job = next(iter(yaml.safe_load(next((out / "resources").glob("*.yml")).read_text())["resources"]["jobs"].values()))
    assert job["max_concurrent_runs"] == 2


def test_path_built_from_dunder_file_is_not_substituted_into_a_task(tmp_path: Path) -> None:
    dag_path = tmp_path / "job.py"
    dag_path.write_text(
        "import os\n"
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        "BASE = os.path.dirname(os.path.abspath(__file__))\n"
        "with DAG(dag_id='d') as dag:\n"
        "    t = BashOperator(task_id='t', bash_command=f'python3 {BASE}/scripts/load.py')\n",
        encoding="utf-8",
    )

    task = next(task for task in load_airflow_dag(dag_path).tasks if task.task_key == "t")

    assert isinstance(task, PlaceholderActivity)
    assert str(tmp_path) not in (getattr(task, "generated_source", "") or "")


def test_scheduled_job_queues_runs_like_airflow(tmp_path: Path) -> None:
    pipeline = _load(tmp_path, ", max_active_runs=1, start_date=pendulum.datetime(2024, 1, 1, tz='UTC')")
    rehydrated, _ = pipeline_dict_to_ir(pipeline_to_dict(pipeline))
    out = tmp_path / "bundle"

    write_bundle(prepare_workflow(rehydrated), out, catalog="main", schema="a")

    job = next(iter(yaml.safe_load(next((out / "resources").glob("*.yml")).read_text())["resources"]["jobs"].values()))
    assert job["queue"] == {"enabled": True}


def _job(tmp_path: Path, pipeline: Pipeline) -> dict:
    rehydrated, _ = pipeline_dict_to_ir(pipeline_to_dict(pipeline))
    out = tmp_path / "bundle"
    write_bundle(prepare_workflow(rehydrated), out, catalog="main", schema="a")
    return next(iter(yaml.safe_load(next((out / "resources").glob("*.yml")).read_text())["resources"]["jobs"].values()))


@pytest.mark.parametrize(
    "schedule",
    [
        "timedelta(hours=2)",
        "None",
    ],
)
def test_queueing_covers_scheduled_and_on_demand_jobs(tmp_path: Path, schedule: str) -> None:
    dag_path = tmp_path / "dag.py"
    dag_path.write_text(
        "from datetime import timedelta\n"
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        f"with DAG(dag_id='d', schedule={schedule}) as dag:\n"
        "    t = BashOperator(task_id='t', bash_command='echo hi')\n",
        encoding="utf-8",
    )

    job = _job(tmp_path, load_airflow_dag(dag_path))

    assert job["queue"] == {"enabled": True}
    if schedule == "None":
        assert not {"trigger", "schedule", "continuous"}.intersection(job)


def test_file_arrival_trigger_queues_runs(tmp_path: Path) -> None:
    dag_path = tmp_path / "dag.py"
    dag_path.write_text(
        "from airflow import DAG\n"
        "from airflow.operators.bash import BashOperator\n"
        "from airflow.providers.amazon.aws.sensors.s3 import S3KeySensor\n"
        "with DAG(dag_id='d', schedule=None) as dag:\n"
        "    wait = S3KeySensor(task_id='wait', bucket_key='s3://bucket/landing/')\n"
        "    t = BashOperator(task_id='t', bash_command='echo hi')\n"
        "    wait >> t\n",
        encoding="utf-8",
    )
    pipeline = load_airflow_dag(dag_path)

    assert pipeline.schedule["kind"] == "file_arrival"
    assert _job(tmp_path, pipeline)["queue"] == {"enabled": True}


@pytest.mark.parametrize("operator", ["DatabricksRunNowOperator", "DatabricksRunNowDeferrableOperator"])
def test_run_now_keeps_named_parameters_through_packaging(tmp_path: Path, operator: str) -> None:
    pipeline = _load(
        tmp_path,
        ", params={'business_date': '', 'run_full_validation': 'true'}",
        imports=f"from airflow.providers.databricks.operators.databricks import {operator}\n",
        task=(
            f"{operator}(task_id='run_orders', job_id=1234, wait_for_termination=True, "
            "job_parameters={'business_date': '{{ params.business_date }}', "
            "'run_full_validation': '{{ params.run_full_validation }}'})"
        ),
    )
    job = _job(tmp_path, pipeline)
    bundle = yaml.safe_load((tmp_path / "bundle" / "databricks.yml").read_text())
    assert "sync" not in bundle
    (task,) = job["tasks"]
    assert task["run_job_task"] == {
        "job_id": "1234",
        "job_parameters": {
            "business_date": "{{job.parameters.business_date}}",
            "run_full_validation": "{{job.parameters.run_full_validation}}",
        },
    }


@pytest.mark.parametrize(
    "arguments",
    [
        "job_id=lookup_id()",
        "job_id=1234, job_parameters=load_parameters()",
        "job_id=1234, job_parameters={'day': choose()}",
        "job_id=1234, job_parameters={'config': {'nested': 1}}",
        "job_id=1234, job_parameters={'a': 'b'}, notebook_params={'c': 'd'}",
        "job_id=1234, python_params=['date', '2026-12-01']",
        "job_id=1234, jar_params=['a']",
        "job_id=1234, wait_for_termination=False",
        "job_id=1234, idempotency_token='batch-1'",
    ],
)
def test_run_now_preserves_unrepresented_calls_for_review(tmp_path: Path, arguments: str) -> None:
    pipeline = _load(
        tmp_path,
        "",
        imports="from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator\n",
        task=f"DatabricksRunNowOperator(task_id='run_orders', {arguments})",
    )
    (task,) = pipeline.tasks
    assert isinstance(task, PlaceholderActivity)
    assert arguments in task.raw_definition["source"]
    assert pipeline.schedule["pause_status"] == "PAUSED"


@pytest.mark.parametrize("forwarding", ["", ", forward_dag_params=True", ", forward_dag_params=False"])
def test_run_now_requires_review_for_implicit_dag_parameter_forwarding(tmp_path: Path, forwarding: str) -> None:
    pipeline = _load(
        tmp_path,
        ", params={'business_date': '2026-12-01'}",
        imports="from airflow.providers.databricks.operators.databricks import DatabricksRunNowOperator\n",
        task=f"DatabricksRunNowOperator(task_id='orders', job_id=1234{forwarding})",
    )
    (task,) = pipeline.tasks
    if forwarding.endswith("False"):
        assert _job(tmp_path, pipeline)["tasks"][0]["run_job_task"] == {"job_id": "1234"}
    else:
        assert isinstance(task, PlaceholderActivity)
        assert "forwarding" in task.comment
