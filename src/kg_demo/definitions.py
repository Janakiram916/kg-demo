"""The Dagster code location: all assets and the two jobs that run them."""

import dagster as dg
from dagster_dbt import DbtCliResource
from dagster_dlt import DagsterDltResource

from kg_demo.catalog import (
    openmetadata_contract,
    openmetadata_contract_results,
    openmetadata_dashboards,
    openmetadata_databases,
    openmetadata_dbt,
    openmetadata_graph_loads,
    openmetadata_ontology,
    openmetadata_profiles,
    openmetadata_sample_data,
    openmetadata_shacl_results,
)
from kg_demo.ingestion import bronze_tables, source_tables
from kg_demo.notifications import notifications
from kg_demo.publish import graphdb_data, graphdb_ontology
from kg_demo.semantic import rdf_data
from kg_demo.team import team_tables
from kg_demo.transformation import dbt_models, dbt_project
from kg_demo.validation import validation_report

OTHER_TEAM = dg.AssetSelection.groups("team")

defs = dg.Definitions(
    assets=[
        *source_tables,
        bronze_tables,
        dbt_models,
        rdf_data,
        validation_report,
        notifications,
        graphdb_ontology,
        graphdb_data,
        openmetadata_databases,
        openmetadata_dbt,
        openmetadata_profiles,
        openmetadata_contract,
        openmetadata_contract_results,
        openmetadata_graph_loads,
        openmetadata_ontology,
        openmetadata_sample_data,
        openmetadata_shacl_results,
        team_tables,
        openmetadata_dashboards,
    ],
    jobs=[
        dg.define_asset_job(
            "kg_demo_job",
            description="Source database to knowledge graph and catalog.",
            selection=dg.AssetSelection.all() - OTHER_TEAM,
            executor_def=dg.in_process_executor,
        ),
        dg.define_asset_job(
            "team_job",
            description="Knowledge graph to the database and dashboard of another team.",
            selection=OTHER_TEAM,
            executor_def=dg.in_process_executor,
        ),
    ],
    resources={"dlt": DagsterDltResource(), "dbt": DbtCliResource(project_dir=dbt_project)},
)
