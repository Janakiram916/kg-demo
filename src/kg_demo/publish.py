"""Publish the ontology, data and quality graphs to GraphDB."""

import os
from typing import Any

import dagster as dg
import requests
from rdflib import Graph

from kg_demo.quality import ONTOLOGY_FILES, QUALITY_FILE, SCORE_KEY
from kg_demo.semantic import DATA_FILE
from kg_demo.settings import ROOT

GRAPH_BASE = "https://example.org/demo/graph/"
CONFIG_FILE = ROOT / "graphdb" / "repo-config.ttl"
CONFIG_REPOSITORY = "bot-demo"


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

    def query(self, sparql: str) -> tuple[list[str], list[dict[str, str]]]:
        """Return the column names and the rows of a SELECT query."""
        result = self._call(
            "POST",
            self.endpoint,
            data={"query": sparql},
            headers={"Accept": "application/sparql-results+json"},
        ).json()
        rows = [{k: v["value"] for k, v in b.items()} for b in result["results"]["bindings"]]
        return result["head"]["vars"], rows

    def replace_graph(self, name: str, graph: Graph) -> int:
        """Replace a named graph (Graph Store Protocol PUT) and return its triple count."""
        iri = GRAPH_BASE + name
        self._call(
            "PUT",
            f"{self.endpoint}/rdf-graphs/service",
            params={"graph": iri},
            data=graph.serialize(format="turtle", encoding="utf-8"),
            headers={"Content-Type": "text/turtle; charset=utf-8"},
        )
        _, rows = self.query(f"select (count(*) as ?n) {{ graph <{iri}> {{ ?s ?p ?o }} }}")
        stored = int(rows[0]["n"])
        if stored != len(graph):
            raise RuntimeError(f"{iri} holds {stored} triples, expected {len(graph)}")
        return stored


def _publish(name: str, files: list[Any]) -> dg.MaterializeResult:
    graph = Graph()
    for file in files:
        graph.parse(file)
    graphdb = GraphDB()
    graphdb.ensure_repository()
    return dg.MaterializeResult(
        metadata={"named_graph": GRAPH_BASE + name, "triples": graphdb.replace_graph(name, graph)}
    )


@dg.asset(key=["graphdb", "ontology"], group_name="publish", kinds={"graphdb"})
def graphdb_ontology() -> dg.MaterializeResult:
    """BOT and the demo extension, as a named graph."""
    return _publish("ontology", ONTOLOGY_FILES)


@dg.asset(key=["graphdb", "data"], deps=[["rdf", "data"]], group_name="publish", kinds={"graphdb"})
def graphdb_data() -> dg.MaterializeResult:
    """All instance data, including incomplete entities, as a named graph."""
    return _publish("data", [DATA_FILE])


@dg.asset(key=["graphdb", "quality"], deps=[SCORE_KEY], group_name="publish", kinds={"graphdb"})
def graphdb_quality() -> dg.MaterializeResult:
    """Quality scores per entity, as a named graph."""
    return _publish("quality", [QUALITY_FILE])
