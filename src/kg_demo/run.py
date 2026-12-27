"""Run a Dagster job, then report its runs to the Pipeline Status section of OpenMetadata."""

import subprocess
import sys
from typing import Any

import dagster as dg

from kg_demo.catalog import OpenMetadata
from kg_demo.definitions import defs

DAGSTER_URL = "http://localhost:3000"
RECENT_RUNS = 20
STATUS = {"SUCCESS": "Successful", "FAILURE": "Failed", "CANCELED": "Failed", "SKIPPED": "Skipped"}


def job_tasks(job: dg.JobDefinition) -> list[dict[str, Any]]:
    """The steps of the job, each with the steps that follow it."""
    followers: dict[str, set[str]] = {node.name: set() for node in job.nodes}
    for step in followers:
        inputs = job.dependency_structure.input_to_upstream_outputs_for_node(step)
        for outputs in inputs.values():
            for output in outputs:
                followers[output.node_name].add(step)
    return [{"name": step, "downstreamTasks": sorted(after)} for step, after in followers.items()]


def execution(status: str, start: float | None, end: float | None) -> dict[str, Any]:
    """Status and times as OpenMetadata expects them. Dagster counts in seconds."""
    times = {"startTime": start, "endTime": end}
    return {
        "executionStatus": STATUS.get(status, "Pending"),
        **{key: int(time * 1000) for key, time in times.items() if time},
    }


def publish_runs(name: str) -> None:
    """The job and its recent runs. A run is identified by its start time, so reruns replace it."""
    job = defs.resolve_job_def(name)
    tasks = job_tasks(job)
    om = OpenMetadata()
    om.call(
        "PUT",
        "services/pipelineServices",
        {
            "name": "dagster",
            "displayName": "Dagster",
            "serviceType": "Dagster",
            "connection": {"config": {"type": "Dagster", "host": DAGSTER_URL}},
        },
    )
    pipeline = om.call(
        "PUT",
        "pipelines",
        {
            "name": name,
            "service": "dagster",
            "description": job.description,
            "sourceUrl": f"{DAGSTER_URL}/locations/kg_demo.definitions/jobs/{name}",
            "tasks": tasks,
        },
    )

    # OpenMetadata refuses steps that the job no longer has.
    known = {task["name"] for task in tasks}
    with dg.DagsterInstance.get() as instance:
        for record in instance.get_run_records(dg.RunsFilter(job_name=name), limit=RECENT_RUNS):
            run = record.dagster_run
            if not record.start_time:
                continue
            steps = [
                {
                    "name": step.step_key,
                    **execution(
                        step.status.value if step.status else "", step.start_time, step.end_time
                    ),
                }
                for step in instance.get_run_step_stats(run.run_id)
                if step.step_key in known
            ]
            om.call(
                "PUT",
                f"pipelines/{pipeline['fullyQualifiedName']}/status",
                {
                    "timestamp": int(record.start_time * 1000),
                    "executionId": run.run_id,
                    **execution(run.status.value, record.start_time, record.end_time),
                    "taskStatus": steps,
                },
            )


if __name__ == "__main__":
    job_name = sys.argv[1]
    command = ["dagster", "job", "execute", "-m", "kg_demo.definitions", "-j", job_name]
    exit_code = subprocess.run(command).returncode
    publish_runs(job_name)  # Also after a failure, which is when the status matters most.
    sys.exit(exit_code)
