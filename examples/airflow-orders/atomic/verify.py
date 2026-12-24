"""Verify the eight run receipts in the current directory against the Jobs API."""

import json
import subprocess
from pathlib import Path

from publication import DATES


def jobs(command, run_id):
    result = subprocess.run(
        ["databricks", "jobs", command, str(run_id), "-o", "json"], check=True, stdout=subprocess.PIPE, text=True
    )
    return json.loads(result.stdout)


def require(condition, message):
    if not condition:
        raise ValueError(message)


def check_receipts(receipts):
    require(receipts["first"] == receipts["retry"], "The retried submission created a second run")
    require(len(set(receipts.values())) == len(receipts) - 1, "An intentional replay reused a previous submission")
    runs = {name: jobs("get-run", run_id) for name, run_id in receipts.items() if name != "retry"}
    for name, run in runs.items():
        expected = "FAILED" if name == "conflict" else "SUCCESS"
        require(run["state"].get("result_state") == expected, f"Expected {expected} for {name}")
    parents = ("first", "duplicate", "second", "replay", "conflict")
    require(len({runs[key]["job_id"] for key in parents}) == 1, "Expected one parent job")
    require(runs["before"]["job_id"] == runs["after"]["job_id"], "Inspection jobs differ")
    start = max(runs[key]["start_time"] for key in parents[:3])
    end = min(runs[key]["end_time"] for key in parents[:3])
    require(start < end, "Expected three overlapping parent runs")
    require(
        max(runs[key]["end_time"] for key in parents[:3]) <= runs["before"]["start_time"],
        "The initial inspection predates the completed race",
    )
    for key in ("replay", "conflict"):
        require(
            runs["before"]["end_time"]
            <= runs[key]["start_time"]
            < runs[key]["end_time"]
            <= runs["after"]["start_time"],
            f"Expected the inspections to bracket {key}",
        )
    children = []
    for name in parents:
        tasks = [task for task in runs[name]["tasks"] if "run_job_task" in task]
        require(len(tasks) == 2, f"Expected two child jobs for {name}")
        for task in tasks:
            child_id = jobs("get-run-output", task["run_id"])["run_job_output"]["run_id"]
            child = jobs("get-run", child_id)
            parameters = {item["name"]: item.get("value", item.get("default")) for item in child["job_parameters"]}
            require(child["state"]["result_state"] == "SUCCESS", f"Child {child_id} did not succeed")
            require(parameters["root"].endswith(f"/runs/{receipts[name]}"), "Unexpected staging directory")
            require(
                parameters["business_date"] == (DATES[1] if name == "second" else DATES[0]), "Unexpected child date"
            )
            children.append(
                {
                    "parent": name,
                    "task": task["task_key"],
                    "run_id": child_id,
                    "queue_ms": child.get("queue_duration", 0),
                }
            )
    snapshots = []
    for name in ("before", "after"):
        (task,) = runs[name]["tasks"]
        output = jobs("get-run-output", task["run_id"])
        snapshots.append(json.loads(output["notebook_output"]["result"]))
    earlier, later = snapshots
    require(earlier["rows"] == later["rows"], "Replay changed a publication or its original commit identity")
    require([row["business_date"] for row in later["rows"]] == list(DATES), "Unexpected publication dates")
    for snapshot in snapshots:
        require(sum(item["rows"] for item in snapshot["updates"]) == 2, "Expected exactly two affected rows")
    first, second = later["rows"]
    require(first["publisher"] in {str(receipts["first"]), str(receipts["duplicate"])}, "Unknown first publisher")
    require(second["publisher"] == str(receipts["second"]), "Wrong second publisher")
    require(json.loads(first["payload"])["orders"] == {"A": 1250, "B": 750}, "Incorrect first batch")
    require(json.loads(second["payload"])["orders"] == {"A": 600}, "Incorrect second batch")
    attempts = {}
    for name in parents:
        attempts[name] = []
        for task in runs[name]["tasks"]:
            if task["task_key"] != "commit_orders":
                continue
            output = jobs("get-run-output", task["run_id"])
            receipt = {"task_run": task["run_id"], "result": task["state"]["result_state"]}
            if receipt["result"] == "SUCCESS":
                receipt.update(json.loads(output["notebook_output"]["result"]))
            else:
                receipt["error"] = output.get("error", "").partition("\n")[0][:500]
            attempts[name].append(receipt)
    for name in parents[:-1]:
        successes = [item for item in attempts[name] if item["result"] == "SUCCESS"]
        expected = second if name == "second" else first
        require(len(successes) == 1 and successes[0]["publisher"] == expected["publisher"], f"Wrong winner for {name}")
        if name != "second":
            require(successes[0]["published_now"] is False, f"Repeated write on {name}")
    winner = "first" if str(receipts["first"]) == first["publisher"] else "duplicate"
    require(
        any(
            str(item["task_run"]) == first["attempt"]
            and "Injected failure after the Delta commit" in item.get("error", "")
            for item in attempts[winner]
        ),
        "The winning write did not exercise the lost acknowledgement",
    )
    require(
        any("Conflicting order payload" in item.get("error", "") for item in attempts["conflict"]),
        "The conflicting replay failed for another reason",
    )
    return {
        "children": children,
        "runs": receipts,
        "overlap_ms": end - start,
        "attempts": attempts,
        "before": earlier,
        "after": later,
    }


if __name__ == "__main__":
    names = ("first", "retry", "duplicate", "second", "before", "replay", "conflict", "after")
    submissions = {name: json.loads(Path(f"{name}.json").read_text())["run_id"] for name in names}
    print(json.dumps(check_receipts(submissions), indent=2))
