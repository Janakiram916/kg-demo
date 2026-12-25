"""Publish metadata, profiles, contract, ontology, rejected rows and test results."""

import base64
import os
import subprocess
import sys
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import dagster as dg
import requests
from rdflib import BNode, Graph, Literal

from kg_demo.contract import CONTRACT_FILE
from kg_demo.ingestion import TABLES
from kg_demo.semantic import BOT, DATA_FILE, DEMO, ENTITY_TYPES, ONTOLOGY_FILES
from kg_demo.settings import ROOT, connect
from kg_demo.transformation import ARTIFACTS_DIR
from kg_demo.validation import REPORT_FILE, REPORT_KEY, GraphCheck, check_graph, gold_ids

TEST_DEFINITION = "shaclConformance"
SAMPLE_ROWS = 50
GLOSSARY = "BuildingOntology"


class OpenMetadata:
    def __init__(self) -> None:
        self.api = f"http://127.0.0.1:{os.environ['OPENMETADATA_PORT']}/api"
        password = os.environ["OPENMETADATA_ADMIN_PASSWORD"].encode()
        login = {
            "email": os.environ["OPENMETADATA_ADMIN_EMAIL"],
            "password": base64.b64encode(password).decode(),
        }
        self.session = requests.Session()
        self.token = self.call("POST", "users/login", login)["accessToken"]
        self.session.headers["Authorization"] = f"Bearer {self.token}"

    def call(self, method: str, path: str, body: Any = None, **kwargs: Any) -> Any:
        url = f"{self.api}/v1/{path}"
        response = self.session.request(method, url, json=body, timeout=60, **kwargs)
        if not response.ok:
            raise RuntimeError(
                f"OpenMetadata {method} {path}: {response.status_code} {response.text}"
            )
        return response.json() if response.content else None

    def table_id(self, fqn: str) -> str:
        return self.call("GET", f"tables/name/{quote(fqn)}")["id"]

    def run(self, workflow: str, config: str) -> None:
        """Run a workflow (ingest or profile) with a configuration from openmetadata/."""
        env = {
            **os.environ,
            "OM_API": self.api,
            "OM_TOKEN": self.token,
            # Absolute, because OpenMetadata resolves relative paths against its own package.
            "DBT_ARTIFACTS": ARTIFACTS_DIR.as_posix(),
            "PYTHONUTF8": "1",
        }
        cli = Path(sys.executable).with_name("metadata")
        log_file = ROOT / "output" / "openmetadata" / f"{config}.log"
        log_file.parent.mkdir(parents=True, exist_ok=True)
        command = [str(cli), workflow, "-c", str(ROOT / "openmetadata" / f"{config}.yaml")]
        with log_file.open("wb") as log:
            result = subprocess.run(command, cwd=ROOT, env=env, stdout=log, stderr=log)
        if result.returncode != 0:
            raise RuntimeError(f"OpenMetadata {workflow} failed, see {log_file}")


def warehouse_table(name: str) -> str:
    return f"warehouse_postgres.{os.environ['WAREHOUSE_DB_NAME']}.{name}"


def shacl_test_result(check: GraphCheck, reported_at: datetime) -> dict[str, Any]:
    """The OpenMetadata result for one check. Any failing entity marks the test as failed."""
    failed = len(check.failed)
    message = (
        f"{check.shape.severity}: {failed} of {check.entities} entities fail "
        f"'{check.shape.title}' ({check.conformance_pct}% conform)"
    )
    if failed:
        message += ". Examples: " + ", ".join(check.failed[:5])
    return {
        "timestamp": int(reported_at.timestamp() * 1000),
        "testCaseStatus": "Failed" if failed else "Success",
        "result": message,
        "testResultValue": [
            {"name": "conformancePct", "value": str(check.conformance_pct)},
            {"name": "violationCount", "value": str(failed)},
        ],
        "passedRows": max(check.entities - failed, 0),
        "failedRows": failed,
        "passedRowsPercentage": check.conformance_pct,
        "failedRowsPercentage": round(100 - check.conformance_pct, 1),
    }


@dg.asset(
    key=["openmetadata", "databases"],
    deps=[["silver", "rejected_rows"], *(["gold", f"bot_{t}"] for t in ENTITY_TYPES)],
    group_name="catalog",
    kinds={"openmetadata"},
)
def openmetadata_databases() -> None:
    """Schemas, tables and columns of the warehouse."""
    om = OpenMetadata()
    om.run("ingest", "warehouse_postgres")

    # The UI shows two levels by default, but bronze to gold takes three.
    settings = om.call("GET", "system/settings/lineageSettings")
    settings["config_value"]["upstreamDepth"] = 3
    om.call("PUT", "system/settings", settings)


@dg.asset(
    key=["openmetadata", "dbt"],
    deps=[openmetadata_databases, *(["gold", f"bot_{t}"] for t in ENTITY_TYPES)],
    group_name="catalog",
    kinds={"openmetadata", "dbt"},
)
def openmetadata_dbt() -> None:
    """dbt descriptions, lineage and test results."""
    OpenMetadata().run("ingest", "dbt")


@dg.asset(
    key=["openmetadata", "profiles"],
    deps=[openmetadata_databases],
    group_name="catalog",
    kinds={"openmetadata"},
)
def openmetadata_profiles() -> None:
    """Row counts and column statistics of every warehouse table, in the Data Observability tab."""
    # The profiler reads the row count from Postgres statistics, which are -1 until this runs.
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        cur.execute("analyze")
    conn.close()
    OpenMetadata().run("profile", "warehouse_profiler")


@dg.asset(
    key=["openmetadata", "contract"],
    deps=[openmetadata_databases],
    group_name="catalog",
    kinds={"openmetadata"},
)
def openmetadata_contract() -> None:
    """The ODCS data contract, attached to every silver table that it describes."""
    om = OpenMetadata()
    for table in TABLES:
        om.call(
            "PUT",
            "dataContracts/odcs/yaml",
            params={
                "entityId": om.table_id(warehouse_table(f"silver.{table}")),
                "entityType": "table",
                "objectName": table,
                "mode": "replace",
                # The rules run in dbt. Test cases in OpenMetadata would never get a result.
                "createTestCases": "false",
            },
            data=CONTRACT_FILE.read_bytes(),
            headers={"Content-Type": "application/yaml"},
        )


def english_ontology() -> Graph:
    """BOT and the demo extension, in English only: OpenMetadata keeps one label per term."""
    graph = Graph()
    for file in ONTOLOGY_FILES:
        for s, p, o in Graph().parse(file):
            other_language = isinstance(o, Literal) and o.language not in (None, "en")
            if str(s).startswith((BOT, DEMO)) and not other_language and not isinstance(o, BNode):
                graph.add((s, p, o))
    return graph


@dg.asset(
    key=["openmetadata", "ontology"],
    deps=[openmetadata_databases],
    group_name="catalog",
    kinds={"openmetadata", "rdf"},
)
def openmetadata_ontology() -> dg.MaterializeResult:
    """The ontology as a glossary, with each gold table linked to the class it describes."""
    om = OpenMetadata()
    glossary = om.call(
        "PUT",
        "glossaries",
        {
            "name": GLOSSARY,
            "displayName": "Building ontology",
            "description": "Classes of the Building Topology Ontology (BOT) and the demo "
            "extension. A copy: the ontology itself is in GraphDB.",
        },
    )
    om.call(
        "PUT",
        f"glossaries/name/{GLOSSARY}/importRdf",
        params={"format": "turtle", "dryRun": "false"},
        data=english_ontology().serialize(format="turtle", encoding="utf-8"),
        headers={"Content-Type": "text/turtle"},
    )
    found = om.call("GET", "glossaryTerms", params={"glossary": glossary["id"], "limit": 100})
    terms = {term["name"]: term["id"] for term in found["data"]}
    for entity_type in ENTITY_TYPES:
        table_id = om.table_id(warehouse_table(f"gold.bot_{entity_type}"))
        om.call(
            "PUT",
            f"glossaryTerms/{terms[entity_type.title()]}/assets/add",
            # Without dryRun, OpenMetadata reports success but saves nothing.
            {"assets": [{"id": table_id, "type": "table"}], "dryRun": False},
        )
    return dg.MaterializeResult(metadata={"terms": len(terms)})


@dg.asset(
    key=["openmetadata", "rejected_rows"],
    deps=[openmetadata_databases, ["silver", "rejected_rows"]],
    group_name="catalog",
    kinds={"openmetadata", "postgres"},
)
def openmetadata_rejected_rows() -> dg.MaterializeResult:
    """Examples of the rejected rows, as sample data of silver.rejected_rows."""
    columns = ["table_name", "id", "rejection_reasons", "record"]
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        # Rows from every table and with every combination of reasons come first.
        cur.execute(
            "select table_name, id::text, array_to_string(rejection_reasons, '; '), record::text"
            " from silver.rejected_rows order by row_number() over"
            " (partition by table_name, rejection_reasons order by id), table_name, id limit %s",
            (SAMPLE_ROWS,),
        )
        rows = [list(row) for row in cur.fetchall()]
        cur.execute(
            "select table_name || ': ' || reason, count(*) from silver.rejected_rows,"
            " unnest(rejection_reasons) as reason group by 1 order by 1"
        )
        reasons = dict(cur.fetchall())
    conn.close()

    om = OpenMetadata()
    table_id = om.table_id(warehouse_table("silver.rejected_rows"))
    om.call("PUT", f"tables/{table_id}/sampleData", {"columns": columns, "rows": rows})
    return dg.MaterializeResult(metadata=reasons)


@dg.asset(
    key=["openmetadata", "shacl_results"],
    deps=[openmetadata_databases, REPORT_KEY],
    group_name="catalog",
    kinds={"openmetadata", "shacl"},
)
def openmetadata_shacl_results() -> dg.MaterializeResult:
    """One data quality test per check on the generated graph, on the gold table of its class."""
    checks = check_graph(Graph().parse(DATA_FILE), Graph().parse(REPORT_FILE), gold_ids())
    # OpenMetadata refuses a second result with the same time, so a rerun needs a new one.
    reported_at = datetime.now(UTC)

    om = OpenMetadata()
    om.call(
        "PUT",
        "dataQuality/testDefinitions",
        {
            "name": TEST_DEFINITION,
            "displayName": "SHACL conformance",
            "description": "Share of entities that conform to a SHACL shape. "
            "Validated on the RDF graph by the demo pipeline, outside OpenMetadata.",
            "entityType": "TABLE",
            "testPlatforms": ["Other"],
            "parameterDefinition": [
                {"name": "shape", "dataType": "STRING", "required": True},
                {"name": "severity", "dataType": "STRING", "required": True},
            ],
        },
    )
    for check in checks:
        shape = check.shape
        table = warehouse_table(f"gold.bot_{shape.entity_type}")
        test_case = om.call(
            "PUT",
            "dataQuality/testCases",
            {
                "name": shape.shape,
                "displayName": f"Graph: {shape.title}",
                "description": f"Check {shape.shape} on the generated graph "
                f"(severity {shape.severity}). A failure points to the graph generation.",
                "testDefinition": TEST_DEFINITION,
                "entityLink": f"<#E::table::{table}>",
                "parameterValues": [
                    {"name": "shape", "value": shape.shape},
                    {"name": "severity", "value": shape.severity},
                ],
            },
        )
        om.call(
            "POST",
            f"dataQuality/testCases/testCaseResults/{quote(test_case['fullyQualifiedName'])}",
            shacl_test_result(check, reported_at),
        )
    status = Counter("failed" if check.failed else "passed" for check in checks)
    return dg.MaterializeResult(metadata={"test_cases": len(checks), **status})
