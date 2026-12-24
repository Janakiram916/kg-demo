"""Run the real RML mappings against a tiny gold schema in a temporary database."""

import os
from collections.abc import Iterator

import pytest
from rdflib import RDF, XSD, Graph, Literal, Namespace

from kg_demo.semantic import BOT, DEMO, materialize
from kg_demo.settings import connect, db_url

DATA = Namespace("https://example.org/demo/data/")
DATABASE = "kg_demo_test"
TINY_GOLD = """
create schema gold;
create table gold.bot_site as select 1 as id, 'Site A' as name;
create table gold.bot_building as select 1 as id, 1 as site_id, null::text as name;
create table gold.bot_storey as
    select 3 as id, 1 as building_id, 'Level 0' as name, 0.00::numeric(6, 2) as elevation;
create table gold.bot_space (id int, storey_id int, name text, area numeric(8, 2));
insert into gold.bot_space values (1, 3, 'Office', 12.50), (2, null, 'Orphan', null);
create table gold.bot_element as
    select 1 as id, 1 as space_id, 'Wall 1' as name, 'wall' as element_type,
           null::text as material_name;
"""


@pytest.fixture
def graph(monkeypatch: pytest.MonkeyPatch) -> Iterator[Graph]:
    admin = connect("WAREHOUSE")
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"drop database if exists {DATABASE}")
        cur.execute(f"create database {DATABASE}")
    monkeypatch.setitem(os.environ, "WAREHOUSE_DB_NAME", DATABASE)
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        cur.execute(TINY_GOLD)
    conn.close()
    yield materialize(db_url("WAREHOUSE"))
    with admin.cursor() as cur:
        cur.execute(f"drop database {DATABASE} with (force)")
    admin.close()


@pytest.mark.integration
def test_mappings_produce_exactly_the_expected_triples(graph: Graph) -> None:
    site, building, storey = DATA["site/1"], DATA["building/1"], DATA["storey/3"]
    space, orphan, element = DATA["space/1"], DATA["space/2"], DATA["element/1"]
    assert set(graph) == {
        (site, RDF.type, BOT.Site),
        (site, DEMO.name, Literal("Site A")),
        (site, BOT.hasBuilding, building),
        (building, RDF.type, BOT.Building),
        (building, BOT.hasStorey, storey),
        (storey, RDF.type, BOT.Storey),
        (storey, DEMO.name, Literal("Level 0")),
        (storey, DEMO.elevation, Literal("0.00", datatype=XSD.decimal)),
        (storey, BOT.hasSpace, space),
        (space, RDF.type, BOT.Space),
        (space, DEMO.name, Literal("Office")),
        (space, DEMO.area, Literal("12.50", datatype=XSD.decimal)),
        (space, BOT.containsElement, element),
        # The orphan is published, but nothing links to it.
        (orphan, RDF.type, BOT.Space),
        (orphan, DEMO.name, Literal("Orphan")),
        (element, RDF.type, BOT.Element),
        (element, DEMO.name, Literal("Wall 1")),
        (element, DEMO.elementType, Literal("wall")),
    }
