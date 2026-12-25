from kg_demo.run import execution, job_tasks


def test_a_failed_run_is_reported_as_failed_in_milliseconds() -> None:
    assert execution("FAILURE", 1.5, 2.5) == {
        "executionStatus": "Failed",
        "startTime": 1500,
        "endTime": 2500,
    }


def test_an_unfinished_run_is_pending_without_an_end_time() -> None:
    assert execution("STARTED", 1.5, None) == {"executionStatus": "Pending", "startTime": 1500}


def test_tasks_follow_the_order_of_the_pipeline() -> None:
    followers = {task["name"]: task["downstreamTasks"] for task in job_tasks()}
    assert followers["bronze_tables"] == ["dbt_models"]
    assert "rdf__data" in followers["dbt_models"]
