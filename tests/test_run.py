from kg_demo.definitions import defs
from kg_demo.run import execution, job_tasks


def test_a_failed_run_is_reported_as_failed_in_milliseconds() -> None:
    assert execution("FAILURE", 1.5, 2.5) == {
        "executionStatus": "Failed",
        "startTime": 1500,
        "endTime": 2500,
    }


def test_an_unfinished_run_is_pending_without_an_end_time() -> None:
    assert execution("STARTED", 1.5, None) == {"executionStatus": "Pending", "startTime": 1500}


def followers(job: str) -> dict[str, list[str]]:
    tasks = job_tasks(defs.resolve_job_def(job))
    return {task["name"]: task["downstreamTasks"] for task in tasks}


def test_tasks_follow_the_order_of_the_pipeline() -> None:
    steps = followers("kg_demo_job")
    assert steps["bronze_tables"] == ["dbt_models"]
    assert "rdf__data" in steps["dbt_models"]


def test_the_other_team_has_its_own_job() -> None:
    assert followers("team_job") == {
        "team__tables": ["openmetadata__dashboards"],
        "openmetadata__dashboards": [],
    }
    assert "team__tables" not in followers("kg_demo_job")
