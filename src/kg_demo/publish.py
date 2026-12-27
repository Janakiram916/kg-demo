"""Publish the ontology and data graphs to GraphDB."""

import os
from typing import Any

import dagster as dg
import requests
from rdflib import Graph, Literal

from kg_demo.semantic import DATA_FILE, ONTOLOGY_FILES
from kg_demo.settings import ROOT, connect

GRAPH_BASE = "https://example.org/demo/graph/"
# The files in each named graph.
GRAPHS = {"ontology": ONTOLOGY_FILES, "data": [DATA_FILE]}
CONFIG_FILE = ROOT / "graphdb" / "repo-config.ttl"
CONFIG_REPOSITORY = "bot-demo"

DDL = """
create schema if not exists ops;
create table if not exists ops.graph_loads (
    run_id text,
    graph text,
    status text not null,
    expected_triples integer not null,
    stored_triples integer,
    size_bytes integer not null,
    error text,
    loaded_at timestamptz not null default now(),
    primary key (run_id, graph)
);
comment on table ops.graph_loads is 'Every load of a named graph into GraphDB, good or failed.';
comment on column ops.graph_loads.run_id is 'Dagster run.';
comment on column ops.graph_loads.graph is 'Named graph: ontology or data.';
comment on column ops.graph_loads.status is 'success: GraphDB holds all triples. Otherwise failed.';
comment on column ops.graph_loads.expected_triples is 'Triples that the pipeline generated.';
comment on column ops.graph_loads.stored_triples is 'Triples in GraphDB after the load.';
comment on column ops.graph_loads.size_bytes is 'Size of the graph as Turtle.';
comment on column ops.graph_loads.error is 'Why the load failed.';
"""


class GraphDB:
    def __init__(self, repository: str | None = None) -> None:
        self.server = f"http://127.0.0.1:{os.environ['GRAPHDB_PORT']}"
        self.repository = repository or os.environ["GRAPHDB_REPOSITORY"]
        self.endpoint = f"{self.server}/repositories/{self.repository}"

    def _call(self, method: str, url: str, **kwargs: Any) -> requests.Response:
        response = requests.request(method, url, timeout=120, **kwargs)
        if not response.ok:
            raise RuntimeError(f"GraphDB {method} {url}: {response.status_code} {response.text}")
        return response

    def ensure_repository(self) -> None:
        existing = self._call("GET", f"{self.server}/rest/repositories").json()
        if self.repository in {r["id"] for r in existing}:
            return
        config = CONFIG_FILE.read_text(encoding="utf-8")
        config = config.replace(f'"{CONFIG_REPOSITORY}"', f'"{self.repository}"')
        self._call("POST", f"{self.server}/rest/repositories", files={"config": config})

    def delete_repository(self) -> None:
        self._call("DELETE", f"{self.server}/rest/repositories/{self.repository}")

    def query(self, sparql: str) -> tuple[list[str], list[dict[str, Any]]]:
        """Return the column names and the rows of a SELECT query. Numbers become Python numbers."""
        result = self._call(
            "POST",
            self.endpoint,
            data={"query": sparql},
            headers={"Accept": "application/sparql-results+json"},
        ).json()
        rows = [
            {k: Literal(v["value"], datatype=v.get("datatype")).toPython() for k, v in b.items()}
            for b in result["results"]["bindings"]
        ]
        return result["head"]["vars"], rows

    def replace_graph(self, name: str, graph: Graph) -> int:
        """Replace a named graph (Graph Store Protocol PUT) and return its new triple count."""
        iri = GRAPH_BASE + name
        self._call(
            "PUT",
            f"{self.endpoint}/rdf-graphs/service",
            params={"graph": iri},
            data=turtle(graph),
            headers={"Content-Type": "text/turtle; charset=utf-8"},
        )
        return self.count_triples(name)

    def count_triples(self, name: str) -> int:
        iri = GRAPH_BASE + name
        _, rows = self.query(f"select (count(*) as ?n) {{ graph <{iri}> {{ ?s ?p ?o }} }}")
        return rows[0]["n"]


def turtle(graph: Graph) -> bytes:
    return graph.serialize(format="turtle", encoding="utf-8")


def read_graph(name: str) -> Graph:
    """What a named graph should hold."""
    graph = Graph()
    for file in GRAPHS[name]:
        graph.parse(file)
    return graph


def record_load(
    run_id: str, name: str, graph: Graph, stored: int | None, error: str | None
) -> None:
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        cur.execute(DDL)
        cur.execute(
            "insert into ops.graph_loads (run_id, graph, status, expected_triples, stored_triples,"
            " size_bytes, error) values (%s, %s, %s, %s, %s, %s, %s)"
            # Only when Dagster retries a step within the same run.
            " on conflict (run_id, graph) do update set status = excluded.status,"
            " stored_triples = excluded.stored_triples, error = excluded.error, loaded_at = now()",
            (
                run_id,
                name,
                "failed" if error else "success",
                len(graph),
                stored,
                len(turtle(graph)),
                error,
            ),
        )
    conn.close()


def load_graph(run_id: str, name: str) -> dg.MaterializeResult:
    """Load a named graph into GraphDB, and record the outcome in ops.graph_loads."""
    graph = read_graph(name)
    try:
        graphdb = GraphDB()
        graphdb.ensure_repository()
        stored = graphdb.replace_graph(name, graph)
    except Exception as e:
        record_load(run_id, name, graph, None, str(e))
        raise
    error = None if stored == len(graph) else "GraphDB does not hold exactly the expected triples"
    record_load(run_id, name, graph, stored, error)
    return dg.MaterializeResult(metadata={"named_graph": GRAPH_BASE + name, "triples": stored})


@dg.asset(key=["graphdb", "ontology"], group_name="publish", kinds={"graphdb"})
def graphdb_ontology(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """BOT and the demo extension, as a named graph."""
    return load_graph(context.run_id, "ontology")


@dg.asset(key=["graphdb", "data"], deps=[["rdf", "data"]], group_name="publish", kinds={"graphdb"})
def graphdb_data(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """All instance data that meets the contract, as a named graph."""
    return load_graph(context.run_id, "data")
