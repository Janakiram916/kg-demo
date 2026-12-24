"""The Dagster code location: all assets and the job that runs them end to end."""

import dagster as dg
from dagster_dbt import DbtCliResource
from dagster_dlt import DagsterDltResource

from kg_demo.catalog import (
    openmetadata_databases,
    openmetadata_dbt,
    openmetadata_shacl_results,
)
from kg_demo.ingestion import bronze_tables, source_tables
from kg_demo.publish import graphdb_data, graphdb_ontology, graphdb_quality
from kg_demo.quality import shacl_quality
from kg_demo.semantic import rdf_data
from kg_demo.transformation import dbt_models, dbt_project

defs = dg.Definitions(
    assets=[
        *source_tables,
        bronze_tables,
        dbt_models,
        rdf_data,
        shacl_quality,
        graphdb_ontology,
        graphdb_data,
        graphdb_quality,
        openmetadata_databases,
        openmetadata_dbt,
        openmetadata_shacl_results,
    ],
    jobs=[
        dg.define_asset_job(
            "kg_demo_job",
            selection=dg.AssetSelection.all(),
            executor_def=dg.in_process_executor,
        )
    ],
    resources={"dlt": DagsterDltResource(), "dbt": DbtCliResource(project_dir=dbt_project)},
)
