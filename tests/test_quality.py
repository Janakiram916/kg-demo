"""Each case breaks one thing in a small valid building and names the shape that must notice."""

from decimal import Decimal

import pytest
from rdflib import Graph

from kg_demo.quality import SHAPES, SHAPES_GRAPH, read_report, score_entities, validate

PREFIXES = """
@prefix bot: <https://w3id.org/bot#> .
@prefix demo: <https://example.org/demo#> .
@prefix d: <https://example.org/demo/data/> .
@prefix site: <https://example.org/demo/data/site/> .
@prefix building: <https://example.org/demo/data/building/> .
@prefix storey: <https://example.org/demo/data/storey/> .
@prefix space: <https://example.org/demo/data/space/> .
@prefix element: <https://example.org/demo/data/element/> .
"""
VALID = """
site:1 a bot:Site ; demo:name "S" ; bot:hasBuilding building:1 .
building:1 a bot:Building ; demo:name "B" ; bot:hasStorey storey:1 .
storey:1 a bot:Storey ; demo:name "L0" ; demo:elevation 0.0 ; bot:hasSpace space:1, space:2 .
space:1 a bot:Space ; demo:name "Office" ; demo:area 10.5 ; bot:containsElement element:1 .
space:2 a bot:Space ; demo:name "Kitchen" ; demo:area 8.0 .
element:1 a bot:Element ; demo:elementType "wall" ; demo:material "Brick" .
"""

# shape, text to replace, replacement, entities that must fail
CASES = [
    ("SiteName", 'demo:name "S" ; ', "", {"site/1"}),
    ("BuildingInSite", " ; bot:hasBuilding building:1", "", {"building/1"}),
    ("BuildingName", 'demo:name "B" ; ', "", {"building/1"}),
    ("StoreyInBuilding", " ; bot:hasStorey storey:1", "", {"storey/1"}),
    ("StoreyElevationDatatype", "demo:elevation 0.0", 'demo:elevation "low"', {"storey/1"}),
    ("StoreyName", 'demo:name "L0" ; ', "", {"storey/1"}),
    ("StoreyElevation", "demo:elevation 0.0 ; ", "", {"storey/1"}),
    ("SpaceInStorey", "space:1, space:2", "space:1", {"space/2"}),
    ("SpaceAreaPositive", "demo:area 8.0", "demo:area -8.0", {"space/2"}),
    ("SpaceArea", " ; demo:area 8.0", "", {"space/2"}),
    ("SpaceNameUnique", '"Kitchen"', '"Office"', {"space/1", "space/2"}),
    ("ElementInSpace", " ; bot:containsElement element:1", "", {"element/1"}),
    ("ElementType", 'demo:elementType "wall"', 'demo:elementType "wal"', {"element/1"}),
    ("ElementMaterial", ' ; demo:material "Brick"', "", {"element/1"}),
]


def failures(turtle: str) -> set[tuple[str, str]]:
    report = validate(Graph().parse(data=PREFIXES + turtle), SHAPES_GRAPH)
    return {(r.shape, f"{r.entity_type}/{r.entity_id}") for r in read_report(report)}


def test_valid_building_has_no_results() -> None:
    assert failures(VALID) == set()


def test_every_shape_has_a_case() -> None:
    assert {case[0] for case in CASES} == {s.shape for s in SHAPES}


@pytest.mark.parametrize(("shape", "old", "new", "entities"), CASES, ids=[c[0] for c in CASES])
def test_shape_detects_its_issue(shape: str, old: str, new: str, entities: set[str]) -> None:
    assert VALID.count(old) == 1
    assert failures(VALID.replace(old, new)) == {(shape, entity) for entity in entities}


def test_space_in_two_storeys_is_a_violation() -> None:
    second = 'building:1 bot:hasStorey storey:2 . storey:2 a bot:Storey ; demo:name "L1" ;'
    second += " demo:elevation 3.0 ; bot:hasSpace space:1 ."
    assert failures(VALID + second) == {("SpaceInStorey", "space/1")}


def test_scores_follow_the_documented_formula() -> None:
    # An orphan space (3 of 8) and an element without material (1 of 7).
    turtle = VALID.replace("space:1, space:2", "space:1").replace(' ; demo:material "Brick"', "")
    data = Graph().parse(data=PREFIXES + turtle)
    results = read_report(validate(data, SHAPES_GRAPH))
    scores = {(s.entity_type, s.entity_id): s for s in score_entities(data, SHAPES, results)}

    assert scores["space", 2].quality_score == Decimal("0.625")
    assert scores["element", 1].quality_score == Decimal("0.8571")
    assert scores["space", 1].quality_score == 1
    assert scores["space", 1].aggregate_quality_score is None
    # Storey 8 + space 8 + element 7 = 23, of which 1 failed. The building adds its own 4.
    assert scores["storey", 1].quality_score == 1
    assert scores["storey", 1].aggregate_quality_score == Decimal("0.9565")
    assert scores["building", 1].aggregate_quality_score == Decimal("0.9630")
