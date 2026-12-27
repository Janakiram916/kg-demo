from collections.abc import Iterator

import pytest
from rdflib import Graph

from kg_demo.publish import GraphDB, load_graph
from kg_demo.settings import connect

TWO_SPACES = """
@prefix bot: <https://w3id.org/bot#> .
@prefix space: <https://example.org/demo/data/space/> .
space:1 a bot:Space . space:2 a bot:Space .
"""
ONE_SPACE = TWO_SPACES.replace(" space:2 a bot:Space .", "")


@pytest.fixture
def graphdb() -> Iterator[GraphDB]:
    """A temporary repository, so the test never touches the demo's own data."""
    db = GraphDB("kg-demo-test")
    db.ensure_repository()
    yield db
    db.delete_repository()


@pytest.mark.integration
def test_upload_replaces_the_named_graph(graphdb: GraphDB) -> None:
    graphdb.ensure_repository()  # Creating it again is harmless.
    two, one = Graph().parse(data=TWO_SPACES), Graph().parse(data=ONE_SPACE)

    assert graphdb.replace_graph("data", two) == 2
    assert graphdb.replace_graph("data", two) == 2
    assert graphdb.replace_graph("ontology", two) == 2
    # Entities that disappear from the source disappear from the graph, and only from that graph.
    assert graphdb.replace_graph("data", one) == 1
    _, rows = graphdb.query("select ?g (count(*) as ?n) { graph ?g { ?s ?p ?o } } group by ?g")
    assert {(r["g"].rsplit("/", 1)[-1], r["n"]) for r in rows} == {("data", "1"), ("ontology", "2")}


def last_load() -> tuple[str, int | None, str | None]:
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        cur.execute("select status, stored_triples, error from ops.graph_loads")
        (row,) = cur.fetchall()
    conn.close()
    return row


@pytest.mark.integration
def test_an_incomplete_load_is_recorded_as_failed(
    empty_warehouse: None, graphdb: GraphDB, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GRAPHDB_REPOSITORY", graphdb.repository)
    load_graph("run", "ontology")
    status, stored, error = last_load()
    assert (status, error) == ("success", None)

    monkeypatch.setattr(GraphDB, "count_triples", lambda self, name: 1)
    load_graph("run", "ontology")  # The same run again replaces its record.
    status, stored, error = last_load()
    assert (status, stored) == ("failed", 1)
    assert error


@pytest.mark.integration
def test_a_load_without_graphdb_is_recorded_and_fails(
    empty_warehouse: None, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("GRAPHDB_PORT", "1")
    with pytest.raises(OSError):
        load_graph("run", "ontology")
    status, stored, error = last_load()
    assert (status, stored) == ("failed", None)
    assert error
