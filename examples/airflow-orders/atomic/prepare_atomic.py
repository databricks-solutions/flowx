"""Build an isolated dev bundle with two generated children and a reviewed Delta publisher."""

import argparse
import shutil
from pathlib import Path

import yaml
from publication import location

HERE = Path(__file__).resolve().parent


def notebook(name, root, **parameters):
    return {
        "task_key": name,
        "notebook_task": {
            "notebook_path": f"../src/{name}.py",
            "base_parameters": {"root": root, **parameters},
        },
    }


def build(generated, destination, root):
    directory, _ = location(root)
    schema = directory.parent.name
    destination.mkdir()
    resources = destination / "resources"
    resources.mkdir()
    source = destination / "src"
    source.mkdir()
    settings = {
        "bundle": {"name": schema},
        "include": ["resources/*.yml"],
        "sync": {"include": ["src/**"]},
        "targets": {"dev": {"mode": "development"}},
    }
    (destination / "databricks.yml").write_text(yaml.safe_dump(settings, sort_keys=False))
    for name in ("publication", "seed", "stage", "commit_orders", "inspect_orders"):
        shutil.copyfile(HERE / f"{name}.py", source / f"{name}.py")
    jobs = {
        "seed": {"tasks": [notebook("seed", root)]},
        "inspect_orders": {"tasks": [notebook("inspect_orders", root)]},
    }
    tasks = [notebook("stage", root, parent_run="{{job.run_id}}")]
    for child in ("ingest_orders", "transform_orders"):
        resource = yaml.safe_load((generated / "resources" / f"{child}.yml").read_text())
        job = resource["resources"]["jobs"][child]
        if job.get("queue") != {"enabled": True} or job.get("max_concurrent_runs") != 1:
            raise ValueError(f"Expected a serialized, queued child job for {child}")
        if {
            "schedule",
            "trigger",
            "triggers",
            "continuous",
            "email_notifications",
            "webhook_notifications",
        } & job.keys():
            raise ValueError(f"Unexpected trigger or notification on {child}")
        jobs[child] = job
        shutil.copytree(generated / "src" / child, source / child)
        tasks.append(
            {
                "task_key": child,
                "depends_on": [{"task_key": tasks[-1]["task_key"]}],
                "run_job_task": {
                    "job_id": "${resources.jobs." + child + ".id}",
                    "job_parameters": {
                        "root": root + "/runs/{{job.run_id}}",
                        "business_date": "{{job.parameters.business_date}}",
                    },
                },
            }
        )
    commit = notebook("commit_orders", root, parent_run="{{job.run_id}}", task_run="{{task.run_id}}")
    commit.update(depends_on=[{"task_key": "transform_orders"}], max_retries=2, min_retry_interval_millis=5000)
    jobs["atomic_orders"] = {
        "max_concurrent_runs": 3,
        "parameters": [{"name": "business_date", "default": ""}, {"name": "scenario", "default": "replay"}],
        "tasks": [*tasks, commit],
    }
    for key, job in jobs.items():
        job["name"] = f"{schema}_{key}"
        job["performance_target"] = "STANDARD" if key == "seed" else "PERFORMANCE_OPTIMIZED"
        job["queue"] = {"enabled": True}
        job.setdefault("max_concurrent_runs", 1)
        job["timeout_seconds"] = 900
    (resources / "orders.yml").write_text(yaml.safe_dump({"resources": {"jobs": jobs}}, sort_keys=False))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("generated", type=Path)
    parser.add_argument("destination", type=Path)
    parser.add_argument("root")
    build(**vars(parser.parse_args()))
