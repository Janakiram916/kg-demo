"""Bronze -> silver -> gold, using dbt. dbt tests appear in Dagster as asset checks."""

import json
import shutil
from collections.abc import Iterator, Mapping
from typing import Any

import dagster as dg
from dagster_dbt import DagsterDbtTranslator, DbtCliResource, DbtProject, dbt_assets

from kg_demo.contract import compile_rules, load_contract
from kg_demo.settings import ROOT

dbt_project = DbtProject(project_dir=ROOT / "dbt", profiles_dir=ROOT / "dbt")
# The files OpenMetadata reads. dbt writes each invocation to its own folder, so collect them here.
ARTIFACTS_DIR = ROOT / "output" / "dbt"


class TransformationTranslator(DagsterDbtTranslator):
    def get_group_name(self, dbt_resource_props: Mapping[str, Any]) -> str:
        return "transformation"


@dbt_assets(manifest=dbt_project.manifest_path, dagster_dbt_translator=TransformationTranslator())
def dbt_models(context: dg.AssetExecutionContext, dbt: DbtCliResource) -> Iterator[Any]:
    # The rules mark every row in bronze. Silver publishes the good rows and sets the others aside.
    rules = json.dumps({"contract_rules": compile_rules(load_contract())})
    build = dbt.cli(["build", "--vars", rules], context=context)
    yield from build.stream()
    docs = dbt.cli(["docs", "generate", "--vars", rules]).wait()

    ARTIFACTS_DIR.mkdir(parents=True, exist_ok=True)
    for invocation, name in [
        (build, "manifest.json"),
        (build, "run_results.json"),
        (docs, "catalog.json"),
    ]:
        shutil.copy(invocation.target_path / name, ARTIFACTS_DIR / name)
