import re
from typing import Any

import pytest
import yaml

from kg_demo.settings import ROOT
from kg_demo.superset import ASSETS, REPORT_SCHEMAS
from kg_demo.team import QUERIES, SCHEMA


def load(folder: str) -> list[dict[str, Any]]:
    return [
        yaml.safe_load(file.read_text(encoding="utf-8"))
        for file in (ASSETS / folder).rglob("*.yaml")
    ]


DATASETS = {dataset["uuid"]: dataset for dataset in load("datasets")}
CHARTS = {chart["uuid"]: chart for chart in load("charts")}


def columns_used(params: dict[str, Any]) -> set[str]:
    metrics = [*params.get("metrics", []), *([params["metric"]] if "metric" in params else [])]
    in_sql = {
        word for metric in metrics for word in re.findall(r"\b[a-z_]+\b", metric["sqlExpression"])
    }
    return {
        *in_sql,
        *params.get("groupby", []),
        *params.get("all_columns", []),
        *([params["x_axis"]] if "x_axis" in params else []),
        *(f["subject"] for f in params["adhoc_filters"]),
    }


@pytest.mark.parametrize("chart", CHARTS.values(), ids=lambda chart: chart["slice_name"])
def test_charts_use_existing_columns(chart: dict[str, Any]) -> None:
    columns = {c["column_name"] for c in DATASETS[chart["dataset_uuid"]]["columns"]}
    assert columns_used(chart["params"]) <= columns


def test_datasets_have_the_columns_of_their_query_or_view() -> None:
    expected = {}
    for query in QUERIES:
        select = query.read_text(encoding="utf-8").split("SELECT")[1].split("WHERE")[0]
        # In "(... AS ?area)" only the new name counts.
        expected[query.stem] = re.findall(r"\?(\w+)", re.sub(r"\(.*?AS (\?\w+)\)", r"\1", select))
    reports = yaml.safe_load((ROOT / "dbt/models/reports/reports.yml").read_text(encoding="utf-8"))
    for model in reports["models"]:
        expected[model["name"]] = [column["name"] for column in model["columns"]]
    for dataset in DATASETS.values():
        if dataset["schema"] != "ops":
            columns = [c["column_name"] for c in dataset["columns"]]
            assert sorted(columns) == sorted(expected[dataset["table_name"]])


def test_each_dashboard_reads_one_database() -> None:
    """The other team never reads our warehouse, and our dashboard never reads theirs."""
    schemas = {}
    for dashboard in load("dashboards"):
        uuids = [
            part["meta"]["uuid"]
            for part in dashboard["position"].values()
            if isinstance(part, dict) and part["type"] == "CHART"
        ]
        schemas[dashboard["slug"]] = {
            DATASETS[CHARTS[uuid]["dataset_uuid"]]["schema"] for uuid in uuids
        }
    assert schemas == {"buildings": {SCHEMA}, "data-quality": set(REPORT_SCHEMAS)}


def test_the_files_contain_no_passwords() -> None:
    for database in load("databases"):
        assert ":XXXXXXXXXX@" in database["sqlalchemy_uri"]
