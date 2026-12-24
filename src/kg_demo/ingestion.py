"""Source Postgres -> warehouse schema "bronze", using dlt."""

from collections.abc import Iterator
from typing import Any

import dagster as dg
import dlt
from dagster_dlt import DagsterDltResource, DagsterDltTranslator, dlt_assets
from dagster_dlt.translator import DltResourceTranslatorData
from dlt.sources.sql_database import sql_database

from kg_demo.settings import ROOT, db_url

TABLES = ["sites", "buildings", "storeys", "spaces", "materials", "elements"]

source_tables = [
    dg.AssetSpec(["operational", table], group_name="ingestion", kinds={"postgres"})
    for table in TABLES
]


class BronzeTranslator(DagsterDltTranslator):
    def get_asset_spec(self, data: DltResourceTranslatorData) -> dg.AssetSpec:
        table = data.resource.name
        # The key matches the dbt source "bronze", which joins the dlt and dbt lineage.
        return (
            super()
            .get_asset_spec(data)
            .replace_attributes(
                key=dg.AssetKey(["bronze", table]),
                deps=[dg.AssetKey(["operational", table])],
            )
        )


@dlt_assets(
    dlt_source=sql_database(
        db_url("SOURCE"),
        schema="operational",
        table_names=TABLES,
        # Read the table structure when the asset runs, so the code loads without a database.
        defer_table_reflect=True,
    ),
    dlt_pipeline=dlt.pipeline(
        pipeline_name="kg_demo",
        pipelines_dir=str(ROOT / "output" / "dlt"),
        destination=dlt.destinations.postgres(db_url("WAREHOUSE")),
        dataset_name="bronze",
    ),
    group_name="ingestion",
    dagster_dlt_translator=BronzeTranslator(),
)
def bronze_tables(context: dg.AssetExecutionContext, dlt: DagsterDltResource) -> Iterator[Any]:
    # "replace" reloads every table in full, so a rerun never duplicates rows.
    yield from dlt.run(context=context, write_disposition="replace")
