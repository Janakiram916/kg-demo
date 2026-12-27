"""Publish metadata, profiles, contract, ontology, sample data and test results."""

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

from kg_demo.contract import CONTRACT_FILE, Rule, compile_rules, load_contract
from kg_demo.ingestion import TABLES
from kg_demo.publish import GRAPHS
from kg_demo.semantic import BOT, DATA_FILE, DEMO, ENTITY_TYPES, ONTOLOGY_FILES
from kg_demo.settings import ROOT, connect
from kg_demo.transformation import ARTIFACTS_DIR
from kg_demo.validation import REPORT_FILE, REPORT_KEY, GraphCheck, check_graph, gold_ids

SHACL_TEST = "shaclConformance"
CONTRACT_TEST = "dataContractRule"
GRAPH_TEST = "graphLoad"
DEFINITION = "testDefinition"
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

    def define_test(self, name: str, display_name: str, description: str, *parameters: str) -> None:
        """A kind of test that this pipeline runs itself, outside OpenMetadata."""
        self.call(
            "PUT",
            "dataQuality/testDefinitions",
            {
                "name": name,
                "displayName": display_name,
                "description": f"{description} Checked by the demo pipeline, outside OpenMetadata.",
                "entityType": "TABLE",
                "testPlatforms": ["Other"],
                "parameterDefinition": [
                    {"name": p, "dataType": "STRING", "required": True} for p in parameters
                ],
            },
        )

    def publish_test(
        self,
        table: str,
        definition: str,
        name: str,
        description: str,
        result: dict[str, Any],
        parameters: dict[str, str],
        display_name: str | None = None,
    ) -> str:
        """Create or update a test on a table, add its result, and return the id of the test."""
        test_case = self.call(
            "PUT",
            "dataQuality/testCases",
            {
                "name": name,
                "displayName": display_name,
                "description": description,
                "testDefinition": definition,
                "entityLink": f"<#E::table::{table}>",
                "parameterValues": [{"name": k, "value": v} for k, v in parameters.items()],
            },
        )
        fqn = quote(test_case["fullyQualifiedName"])
        self.call("POST", f"dataQuality/testCases/testCaseResults/{fqn}", result)
        return test_case["id"]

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


def check_result(total: int, failed: int, message: str, reported_at: datetime) -> dict[str, Any]:
    """The OpenMetadata result of one test. Any failing row or entity marks it as failed."""
    failed_pct = round(100 * failed / max(total, 1), 1)
    return {
        "timestamp": int(reported_at.timestamp() * 1000),
        "testCaseStatus": "Failed" if failed else "Success",
        "result": message,
        "testResultValue": [{"name": "failed", "value": str(failed)}],
        "passedRows": max(total - failed, 0),
        "failedRows": failed,
        "passedRowsPercentage": round(100 - failed_pct, 1),
        "failedRowsPercentage": failed_pct,
    }


def shacl_test_result(check: GraphCheck, reported_at: datetime) -> dict[str, Any]:
    failed = len(check.failed)
    message = (
        f"{check.shape.severity}: {failed} of {check.entities} entities fail "
        f"'{check.shape.title}' ({check.conformance_pct}% conform)"
    )
    if failed:
        message += ". Examples: " + ", ".join(check.failed[:5])
    return check_result(check.entities, failed, message, reported_at)


def as_text(value: Any) -> str:
    if isinstance(value, list):
        return "; ".join(value)
    return "" if value is None else str(value)


def contract_message(total: int, failed: int, table: str) -> str:
    if not failed:
        return f"None of the {total} {table}."
    held_back = "It is" if failed == 1 else "They are"
    return f"{failed} of {total} {table}. {held_back} not published in gold."


def failed_rows_query(table: str, rule: Rule) -> str:
    problem = rule["problem"].replace("'", "''")
    return f"select * from silver.{table} where '{problem}' = any(rejection_reasons) order by id"


@dg.asset(
    key=["openmetadata", "databases"],
    deps=[
        ["silver", "rejected_rows"],
        ["ops", "notifications"],
        ["reports", "row_counts"],
        ["reports", "rejection_reasons"],
        *(["gold", f"bot_{t}"] for t in ENTITY_TYPES),
        *(["graphdb", name] for name in GRAPHS),
    ],
    group_name="catalog",
    kinds={"openmetadata"},
)
def openmetadata_databases() -> None:
    """Schemas, tables and columns of the warehouse."""
    OpenMetadata().run("ingest", "warehouse_postgres")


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
                # openmetadata_contract_results creates them, with a result.
                "createTestCases": "false",
            },
            data=CONTRACT_FILE.read_bytes(),
            headers={"Content-Type": "application/yaml"},
        )


CONTRACT_RESULTS_KEY = dg.AssetKey(["openmetadata", "contract_results"])


@dg.asset(
    key=CONTRACT_RESULTS_KEY,
    deps=[openmetadata_databases],
    check_specs=[dg.AssetCheckSpec("source_meets_contract", asset=CONTRACT_RESULTS_KEY)],
    group_name="catalog",
    kinds={"openmetadata", "postgres"},
)
def openmetadata_contract_results() -> dg.MaterializeResult:
    """One data quality test per contract rule, on its silver table, with the rows that break it."""
    reported_at = datetime.now(UTC)
    om = OpenMetadata()
    om.define_test(
        CONTRACT_TEST,
        "Data contract rule",
        "Counts the rows that break one rule of the data contract.",
        "problem",
    )
    broken: dict[str, int] = {}
    published = set()
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        for table, rules in compile_rules(load_contract()).items():
            cur.execute(f"select count(*) from silver.{table}")
            ((total,),) = cur.fetchall()
            for rule in rules:
                problem = rule["problem"]
                query = failed_rows_query(table, rule)
                cur.execute(query)
                columns = [column.name for column in cur.description or []]
                rows = [[as_text(value) for value in row] for row in cur.fetchall()]
                description = (
                    "The data contract does not allow this. *Sample Data* shows every row with"
                    " this problem, and *SQL Query* how to get them. Correct them in the source"
                    " system: the next run checks them again."
                )
                if "parent" in rule:
                    description += (
                        f" Correct the row in {rule['parent']} first: the rows that refer to it"
                        " then pass by themselves on the next run."
                    )
                message = contract_message(total, len(rows), table)
                test_id = om.publish_test(
                    warehouse_table(f"silver.{table}"),
                    CONTRACT_TEST,
                    problem,
                    description,
                    check_result(total, len(rows), message, reported_at),
                    {"problem": problem},
                )
                published.add(test_id)
                path = f"dataQuality/testCases/{test_id}"
                # The body is stored as it is, so as JSON the query would keep its quotes.
                json_type = {"Content-Type": "application/json"}
                om.call("PUT", f"{path}/inspectionQuery", data=query, headers=json_type)
                if rows:
                    broken[problem] = len(rows)
                    sample = {"columns": columns, "rows": rows}
                    om.call("PUT", f"{path}/failedRowsSample", sample)
                else:
                    om.call("DELETE", f"{path}/failedRowsSample")
    conn.close()

    # A rule that is no longer in the contract must not keep its last result.
    found = om.call("GET", "dataQuality/testCases", params={"limit": 1000, "fields": DEFINITION})
    for test_case in found["data"]:
        if test_case[DEFINITION]["name"] == CONTRACT_TEST and test_case["id"] not in published:
            om.call("DELETE", f"dataQuality/testCases/{test_case['id']}?hardDelete=true")
    return dg.MaterializeResult(
        metadata={"rules": len(published), "broken_rules": len(broken)},
        check_results=[
            dg.AssetCheckResult(
                check_name="source_meets_contract",
                passed=not broken,
                severity=dg.AssetCheckSeverity.WARN,
                metadata=broken,
            )
        ],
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


# The rows that OpenMetadata shows for each table. Of the rejected rows, those from every table and
# with every combination of reasons come first. Long JSON is cut: Postgres has all of it.
SAMPLES = {
    "silver.rejected_rows": """
        select table_name, id, rejection_reasons, record::text as record
        from silver.rejected_rows
        order by
            row_number() over (partition by table_name, rejection_reasons order by id),
            table_name, id
    """,
    "ops.notifications": """
        select id, table_name, problem, failed_count, status, created_at, sent_at, error,
            case when length(failed_rows::text) > 100 then left(failed_rows::text, 100) || ' ...'
                else failed_rows::text end as failed_rows
        from ops.notifications order by id desc
    """,
    "ops.graph_loads": "select * from ops.graph_loads order by loaded_at desc, graph",
}


@dg.asset(
    key=["openmetadata", "sample_data"],
    deps=[openmetadata_databases],
    group_name="catalog",
    kinds={"openmetadata", "postgres"},
)
def openmetadata_sample_data() -> dg.MaterializeResult:
    """Sample rows of the rejected rows, the notifications and the graph loads."""
    om = OpenMetadata()
    metadata = {}
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        for table, query in SAMPLES.items():
            cur.execute(f"{query} limit {SAMPLE_ROWS}")
            columns = [column.name for column in cur.description or []]
            rows = [[as_text(value) for value in row] for row in cur.fetchall()]
            sample = {"columns": columns, "rows": rows}
            om.call("PUT", f"tables/{om.table_id(warehouse_table(table))}/sampleData", sample)
            metadata[table] = len(rows)
    conn.close()
    return dg.MaterializeResult(metadata=metadata)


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
    om.define_test(
        SHACL_TEST,
        "SHACL conformance",
        "Share of entities in the RDF graph that conform to a SHACL shape.",
        "shape",
        "severity",
    )
    for check in checks:
        shape = check.shape
        om.publish_test(
            warehouse_table(f"gold.bot_{shape.entity_type}"),
            SHACL_TEST,
            shape.shape,
            f"Check {shape.shape} on the generated graph "
            f"(severity {shape.severity}). A failure points to the graph generation.",
            shacl_test_result(check, reported_at),
            {"shape": shape.shape, "severity": shape.severity},
            display_name=f"Graph: {shape.title}",
        )
    status = Counter("failed" if check.failed else "passed" for check in checks)
    return dg.MaterializeResult(metadata={"test_cases": len(checks), **status})


def graph_load_result(
    status: str, expected: int, stored: int, reported_at: datetime
) -> dict[str, Any]:
    message = f"{stored:,} of {expected:,} triples are in GraphDB."
    failed = abs(expected - stored) if status == "failed" else 0
    return check_result(expected, failed, message, reported_at)


@dg.asset(
    key=["openmetadata", "graph_loads"],
    deps=[openmetadata_databases],
    group_name="catalog",
    kinds={"openmetadata", "postgres"},
)
def openmetadata_graph_loads() -> None:
    """One data quality test per named graph, on ops.graph_loads, for its last load."""
    om = OpenMetadata()
    om.define_test(
        GRAPH_TEST, "Graph load", "Compares the triples in GraphDB with those generated."
    )
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        cur.execute(
            "select distinct on (graph) graph, status, expected_triples, stored_triples"
            " from ops.graph_loads order by graph, loaded_at desc"
        )
        loads = cur.fetchall()
    conn.close()
    for graph, status, expected, stored in loads:
        om.publish_test(
            warehouse_table("ops.graph_loads"),
            GRAPH_TEST,
            f"{graph.title()} graph not loaded completely",
            "GraphDB must hold exactly the triples that the pipeline generated. *Sample Data* of"
            " this table lists the last loads.",
            graph_load_result(status, expected, stored, datetime.now(UTC)),
            {},
        )


# The gold tables behind each table of the other team. The data goes through GraphDB, so
# OpenMetadata cannot find this by itself.
TEAM_SOURCES = {
    "spaces": ["site", "building", "storey", "space"],
    "elements": ["site", "building", "storey", "space", "element"],
    "zone_contents": ["site", "building", "storey", "space", "element"],
}


@dg.asset(
    key=["openmetadata", "dashboards"],
    deps=[["team", "tables"]],
    group_name="team",
    kinds={"openmetadata", "superset"},
)
def openmetadata_dashboards() -> None:
    """The tables of the other team and the Superset dashboards, with their lineage."""
    om = OpenMetadata()
    om.run("ingest", "team_postgres")
    for table, sources in TEAM_SOURCES.items():
        target = om.table_id(f"team_postgres.{os.environ['TEAM_DB_NAME']}.graph.{table}")
        for source in sources:
            edge = {
                "fromEntity": {
                    "id": om.table_id(warehouse_table(f"gold.bot_{source}")),
                    "type": "table",
                },
                "toEntity": {"id": target, "type": "table"},
                "lineageDetails": {"source": "Manual", "description": "Through GraphDB"},
            }
            om.call("PUT", "lineage", {"edge": edge})
    om.run("ingest", "superset")
