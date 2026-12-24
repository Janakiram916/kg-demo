"""Publish metadata, lineage, dbt results and SHACL results to OpenMetadata."""

import base64
import os
import subprocess
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Any
from urllib.parse import quote

import dagster as dg
import requests

from kg_demo.ingestion import TABLES
from kg_demo.quality import SCORE_KEY
from kg_demo.semantic import ENTITY_TYPES
from kg_demo.settings import ROOT, connect
from kg_demo.transformation import ARTIFACTS_DIR

TEST_DEFINITION = "shaclConformance"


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

    def call(self, method: str, path: str, body: Any = None) -> Any:
        response = self.session.request(method, f"{self.api}/v1/{path}", json=body, timeout=60)
        if not response.ok:
            raise RuntimeError(
                f"OpenMetadata {method} {path}: {response.status_code} {response.text}"
            )
        return response.json() if response.content else None

    def table_id(self, fqn: str) -> str:
        return self.call("GET", f"tables/name/{quote(fqn)}")["id"]

    def ingest(self, *configs: str) -> None:
        """Run ingestion workflows from openmetadata/ side by side, each in its own process."""
        env = {
            **os.environ,
            "OM_API": self.api,
            "OM_TOKEN": self.token,
            # Absolute, because OpenMetadata resolves relative paths against its own package.
            "DBT_ARTIFACTS": ARTIFACTS_DIR.as_posix(),
            "PYTHONUTF8": "1",
        }
        cli = Path(sys.executable).with_name("metadata")
        log_dir = ROOT / "output" / "openmetadata"
        log_dir.mkdir(parents=True, exist_ok=True)

        processes = {}
        for config in configs:
            with (log_dir / f"{config}.log").open("wb") as log:
                command = [str(cli), "ingest", "-c", str(ROOT / "openmetadata" / f"{config}.yaml")]
                processes[config] = subprocess.Popen(
                    command, cwd=ROOT, env=env, stdout=log, stderr=subprocess.STDOUT
                )
        failed = [config for config, process in processes.items() if process.wait() != 0]
        if failed:
            raise RuntimeError(f"Ingestion failed for {failed}, see the logs in {log_dir}")


@dataclass(frozen=True)
class Conformance:
    """One row of quality.shacl_summary."""

    entity_type: str
    shape: str
    severity: str
    title: str
    entities: int
    failed_entities: int
    conformance_pct: float


def shacl_test_result(row: Conformance, validated_at: datetime) -> dict[str, Any]:
    """The OpenMetadata result for one shape. Any failing entity marks the test as failed."""
    passed = row.entities - row.failed_entities
    return {
        "timestamp": int(validated_at.timestamp() * 1000),
        "testCaseStatus": "Failed" if row.failed_entities else "Success",
        "result": f"{row.severity}: {row.failed_entities} of {row.entities} entities fail "
        f"'{row.title}' ({row.conformance_pct}% conform)",
        "testResultValue": [
            {"name": "conformancePct", "value": str(row.conformance_pct)},
            {"name": "violationCount", "value": str(row.failed_entities)},
        ],
        "passedRows": passed,
        "failedRows": row.failed_entities,
        "passedRowsPercentage": row.conformance_pct,
        "failedRowsPercentage": round(100 - row.conformance_pct, 1),
    }


@dg.asset(
    key=["openmetadata", "databases"],
    deps=[SCORE_KEY],
    group_name="catalog",
    kinds={"openmetadata"},
)
def openmetadata_databases() -> None:
    """Schemas, tables and columns of both databases, plus the lineage of the dlt load."""
    om = OpenMetadata()
    om.ingest("source_postgres", "warehouse_postgres")
    source, warehouse = os.environ["SOURCE_DB_NAME"], os.environ["WAREHOUSE_DB_NAME"]
    for table in TABLES:
        # dbt does not know about the dlt load, so this hop has to be added here.
        upstream = om.table_id(f"source_postgres.{source}.operational.{table}")
        downstream = om.table_id(f"warehouse_postgres.{warehouse}.bronze.{table}")
        edge = {
            "fromEntity": {"id": upstream, "type": "table"},
            "toEntity": {"id": downstream, "type": "table"},
            "lineageDetails": {"source": "Manual", "description": "Full refresh with dlt"},
        }
        om.call("PUT", "lineage", {"edge": edge})

    # The UI shows two levels by default, but source to gold takes four.
    settings = om.call("GET", "system/settings/lineageSettings")
    settings["config_value"]["upstreamDepth"] = 4
    om.call("PUT", "system/settings", settings)


@dg.asset(
    key=["openmetadata", "dbt"],
    deps=[openmetadata_databases, *(["gold", f"bot_{t}"] for t in ENTITY_TYPES)],
    group_name="catalog",
    kinds={"openmetadata", "dbt"},
)
def openmetadata_dbt() -> None:
    """dbt descriptions, lineage and test results."""
    OpenMetadata().ingest("dbt")


@dg.asset(
    key=["openmetadata", "shacl_results"],
    deps=[openmetadata_databases, SCORE_KEY],
    group_name="catalog",
    kinds={"openmetadata", "shacl"},
)
def openmetadata_shacl_results() -> dg.MaterializeResult:
    """One data quality test per SHACL shape, on the gold table of its class."""
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        cur.execute(
            "select entity_type, shape, severity, title, entities, failed_entities,"
            " conformance_pct::float from quality.shacl_summary order by entity_type, shape"
        )
        rows = [Conformance(*row) for row in cur.fetchall()]
        cur.execute("select max(validated_at) from quality.entity_quality_score")
        (validated_at,) = cur.fetchone() or (None,)
    conn.close()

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
    for row in rows:
        table = f"warehouse_postgres.{os.environ['WAREHOUSE_DB_NAME']}.gold.bot_{row.entity_type}"
        test_case = om.call(
            "PUT",
            "dataQuality/testCases",
            {
                "name": row.shape,
                "displayName": f"SHACL: {row.title}",
                "description": f"SHACL shape {row.shape} in shapes/bot_shapes.ttl "
                f"(severity {row.severity}).",
                "testDefinition": TEST_DEFINITION,
                "entityLink": f"<#E::table::{table}>",
                "parameterValues": [
                    {"name": "shape", "value": row.shape},
                    {"name": "severity", "value": row.severity},
                ],
            },
        )
        om.call(
            "POST",
            f"dataQuality/testCases/testCaseResults/{quote(test_case['fullyQualifiedName'])}",
            shacl_test_result(row, validated_at),
        )
    status = Counter("failed" if row.failed_entities else "passed" for row in rows)
    return dg.MaterializeResult(metadata={"test_cases": len(rows), **status})
