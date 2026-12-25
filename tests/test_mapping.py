"""Run the real RML mappings against a tiny gold schema in a temporary database."""

import os
from collections.abc import Iterator
from uuid import UUID

import pytest
from rdflib import RDF, XSD, Graph, Literal, Namespace

from kg_demo.semantic import BOT, DEMO, materialize
from kg_demo.settings import connect, db_url

DATA = Namespace("https://example.org/demo/data/")
DATABASE = "kg_demo_test"
SITE, BUILDING, STOREY, SPACE, ELEMENT = (str(UUID(int=n)) for n in range(1, 6))
TINY_GOLD = f"""
create schema gold;
create table gold.bot_site as select '{SITE}'::uuid as id, 'Site A' as name;
create table gold.bot_building as
    select '{BUILDING}'::uuid as id, '{SITE}'::uuid as site_id, 'House' as name;
create table gold.bot_storey as
    select '{STOREY}'::uuid as id, '{BUILDING}'::uuid as building_id, 'Level 0' as name,
           0.00::numeric(6, 2) as elevation;
create table gold.bot_space as
    select '{SPACE}'::uuid as id, '{STOREY}'::uuid as storey_id, 'Office' as name,
           12.50::numeric(8, 2) as area;
create table gold.bot_element as
    select '{ELEMENT}'::uuid as id, '{SPACE}'::uuid as space_id, 'Wall 1' as name,
           'wall' as element_type, 'Brick' as material_name;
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
    site, building = DATA[f"site/{SITE}"], DATA[f"building/{BUILDING}"]
    storey, space = DATA[f"storey/{STOREY}"], DATA[f"space/{SPACE}"]
    element = DATA[f"element/{ELEMENT}"]
    assert set(graph) == {
        (site, RDF.type, BOT.Site),
        (site, DEMO.hasId, Literal(SITE)),
        (site, DEMO.name, Literal("Site A")),
        (site, BOT.hasBuilding, building),
        (building, RDF.type, BOT.Building),
        (building, DEMO.hasId, Literal(BUILDING)),
        (building, DEMO.name, Literal("House")),
        (building, BOT.hasStorey, storey),
        (storey, RDF.type, BOT.Storey),
        (storey, DEMO.hasId, Literal(STOREY)),
        (storey, DEMO.name, Literal("Level 0")),
        (storey, DEMO.elevation, Literal("0.00", datatype=XSD.decimal)),
        (storey, BOT.hasSpace, space),
        (space, RDF.type, BOT.Space),
        (space, DEMO.hasId, Literal(SPACE)),
        (space, DEMO.name, Literal("Office")),
        (space, DEMO.area, Literal("12.50", datatype=XSD.decimal)),
        (space, BOT.containsElement, element),
        (element, RDF.type, BOT.Element),
        (element, DEMO.hasId, Literal(ELEMENT)),
        (element, DEMO.name, Literal("Wall 1")),
        (element, DEMO.elementType, Literal("wall")),
        (element, DEMO.material, Literal("Brick")),
    }
