from collections.abc import Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest
from psycopg2.extensions import connection
from rdflib import Graph

from kg_demo.catalog import TEAM_SOURCES
from kg_demo.settings import connect
from kg_demo.team import QUERIES, replace_tables

# GraphDB infers bot:containsZone. Here it is written out, for two storeys with one space each.
SMALL_GRAPH = """
@prefix bot: <https://w3id.org/bot#> .
@prefix demo: <https://example.org/demo#> .
@prefix : <https://example.org/demo/data/> .
:site a bot:Site ; demo:hasId "1" ; demo:name "Site" ; bot:hasBuilding :building ;
    bot:containsZone :building, :storey, :empty, :space .
:building a bot:Building ; demo:hasId "2" ; demo:name "House" ; bot:hasStorey :storey, :empty ;
    bot:containsZone :storey, :empty, :space .
:storey a bot:Storey ; demo:hasId "3" ; demo:name "Level 0" ; bot:hasSpace :space ;
    bot:containsZone :space .
:empty a bot:Storey ; demo:hasId "4" ; demo:name "Level 1" .
:space a bot:Space ; demo:hasId "5" ; demo:name "Room" ; demo:area 12.5 ;
    bot:containsElement :wall, :door .
:wall demo:hasId "6" ; demo:name "Wall" ; demo:elementType "wall" ; demo:material "brick" .
:door demo:hasId "7" ; demo:name "Door" ; demo:elementType "door" ; demo:material "wood" .
"""


def small_graph_rows(name: str) -> list[dict[str, Any]]:
    (file,) = [query for query in QUERIES if query.stem == name]
    result = Graph().parse(data=SMALL_GRAPH).query(file.read_text(encoding="utf-8"))
    return [{str(k): v.toPython() for k, v in row.asdict().items()} for row in result]  # type: ignore[union-attr]


def test_every_table_has_lineage() -> None:
    assert {query.stem for query in QUERIES} == set(TEAM_SOURCES)


def test_spaces_and_elements_know_their_zones() -> None:
    zones = {"storey_name": "Level 0", "building_name": "House", "site_name": "Site"}
    (space,) = small_graph_rows("spaces")
    assert space == {"id": "5", "name": "Room", "area": Decimal("12.5"), **zones}
    elements = small_graph_rows("elements")
    assert {e["id"] for e in elements} == {"6", "7"}
    assert all(zones.items() <= e.items() for e in elements)


def test_zones_contain_everything_below_them() -> None:
    zones = {
        z["id"]: (z["spaces"], z["area"], z["elements"]) for z in small_graph_rows("zone_contents")
    }
    full = (1, Decimal("12.5"), 2)
    assert zones == {"1": full, "2": full, "3": full, "4": (0, 0, 0)}


class FakeGraphDB:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self.rows = rows

    def query(self, sparql: str) -> tuple[list[str], list[dict[str, Any]]]:
        return ["id", "area"], self.rows


@pytest.fixture
def team_db(empty_warehouse: None) -> Iterator[connection]:
    conn = connect("WAREHOUSE")
    yield conn
    conn.close()


@pytest.mark.integration
def test_a_failed_pull_keeps_the_old_tables(team_db: connection, tmp_path: Path) -> None:
    query = tmp_path / "spaces.rq"
    query.write_text("# Every space\nSELECT ...", encoding="utf-8")

    def pull(rows: list[dict[str, Any]]) -> None:
        replace_tables(team_db, FakeGraphDB(rows), [query])  # type: ignore[arg-type]

    def stored() -> list[tuple[Any, ...]]:
        with team_db, team_db.cursor() as cur:
            cur.execute("select id, area from graph.spaces order by id")
            return cur.fetchall()

    pull([{"id": "1", "area": Decimal("9.5")}, {"id": "2"}])
    pull([{"id": "1", "area": Decimal("10.5")}])  # A space that is gone in GraphDB is gone here.
    assert stored() == [("1", Decimal("10.5"))]

    with pytest.raises(RuntimeError, match="found nothing"):
        pull([])
    assert stored() == [("1", Decimal("10.5"))]
