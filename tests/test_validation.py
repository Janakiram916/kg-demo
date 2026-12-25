"""Each case breaks one thing in a small valid building and names the shape that must notice."""

import pytest
from rdflib import Graph

from kg_demo.validation import SHAPES, SHAPES_GRAPH, check_graph, failed_entities, validate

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
site:1 a bot:Site ; demo:hasId "1" ; demo:name "S" ; bot:hasBuilding building:1 .
building:1 a bot:Building ; demo:hasId "1" ; demo:name "B" ; bot:hasStorey storey:1 .
storey:1 a bot:Storey ; demo:hasId "1" ; demo:name "L0" ; demo:elevation 0.0 ;
    bot:hasSpace space:1, space:2 .
space:1 a bot:Space ; demo:hasId "1" ; demo:name "Office" ; demo:area 10.5 ;
    bot:containsElement element:1 .
space:2 a bot:Space ; demo:hasId "2" ; demo:name "Kitchen" ; demo:area 8.0 .
element:1 a bot:Element ; demo:hasId "1" ; demo:elementType "wall" ; demo:material "Brick" .
"""
GOLD = {"site": {"1"}, "building": {"1"}, "storey": {"1"}, "space": {"1", "2"}, "element": {"1"}}

# shape, text to replace, replacement, entities that must fail
CASES = [
    ("HasId", 'demo:hasId "2" ; ', "", {"space/2"}),
    ("SiteName", 'demo:name "S" ; ', "", {"site/1"}),
    ("BuildingInSite", " ; bot:hasBuilding building:1", "", {"building/1"}),
    ("BuildingName", 'demo:name "B" ; ', "", {"building/1"}),
    ("StoreyInBuilding", " ; bot:hasStorey storey:1", "", {"storey/1"}),
    ("StoreyElevationDatatype", "demo:elevation 0.0", 'demo:elevation "low"', {"storey/1"}),
    ("StoreyName", 'demo:name "L0" ; ', "", {"storey/1"}),
    ("StoreyElevation", "demo:elevation 0.0 ;", "", {"storey/1"}),
    ("SpaceInStorey", "space:1, space:2", "space:1", {"space/2"}),
    ("SpaceAreaPositive", "demo:area 8.0", "demo:area -8.0", {"space/2"}),
    ("SpaceArea", " ; demo:area 8.0", "", {"space/2"}),
    ("SpaceNameUnique", '"Kitchen"', '"Office"', {"space/1", "space/2"}),
    ("ElementInSpace", " ;\n    bot:containsElement element:1", "", {"element/1"}),
    ("ElementType", 'demo:elementType "wall"', 'demo:elementType "wal"', {"element/1"}),
    ("ElementMaterial", ' ; demo:material "Brick"', "", {"element/1"}),
]


def failures(turtle: str) -> set[tuple[str, str]]:
    report = validate(Graph().parse(data=PREFIXES + turtle), SHAPES_GRAPH)
    return {
        (shape, iri.removeprefix("https://example.org/demo/data/"))
        for (_, shape), entities in failed_entities(report).items()
        for iri in entities
    }


def test_valid_building_has_no_results() -> None:
    assert failures(VALID) == set()


def test_every_shape_has_a_case() -> None:
    assert {case[0] for case in CASES} == {s.shape for s in SHAPES}


@pytest.mark.parametrize(("shape", "old", "new", "entities"), CASES, ids=[c[0] for c in CASES])
def test_shape_detects_its_issue(shape: str, old: str, new: str, entities: set[str]) -> None:
    assert VALID.count(old) == 1
    assert failures(VALID.replace(old, new)) == {(shape, entity) for entity in entities}


def test_space_in_two_storeys_is_a_violation() -> None:
    second = 'building:1 bot:hasStorey storey:2 . storey:2 a bot:Storey ; demo:hasId "2" ;'
    second += ' demo:name "L1" ; demo:elevation 3.0 ; bot:hasSpace space:1 .'
    assert failures(VALID + second) == {("SpaceInStorey", "space/1")}


def test_id_must_match_the_iri() -> None:
    assert failures(VALID.replace('demo:hasId "2"', 'demo:hasId "3"')) == {("HasId", "space/2")}


def failed_checks(turtle: str) -> dict[tuple[str, str], int]:
    data = Graph().parse(data=PREFIXES + turtle)
    checks = check_graph(data, validate(data, SHAPES_GRAPH), GOLD)
    return {(c.shape.entity_type, c.shape.shape): len(c.failed) for c in checks if c.failed}


def test_complete_graph_passes_every_check() -> None:
    assert failed_checks(VALID) == {}


def test_entities_that_were_never_generated_are_noticed() -> None:
    """An empty graph conforms to every shape, so only the comparison with gold can fail."""
    assert failed_checks("") == {(t, "MatchesGold"): len(ids) for t, ids in GOLD.items()}
