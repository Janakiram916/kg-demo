from datetime import UTC, datetime

from rdflib import RDFS, Literal

from kg_demo.catalog import (
    contract_message,
    english_ontology,
    failed_rows_query,
    graph_load_result,
    shacl_test_result,
)
from kg_demo.semantic import BOT
from kg_demo.validation import GraphCheck, Shape

REPORTED_AT = datetime(2026, 1, 1, tzinfo=UTC)
SHAPE = Shape("SpaceArea", "space", "Warning", "Space has an area")


def test_failing_entities_fail_the_test_case_and_are_named() -> None:
    failed = [f"https://example.org/demo/data/space/{n}" for n in range(8)]
    result = shacl_test_result(GraphCheck(SHAPE, 200, failed), REPORTED_AT)
    assert result["testCaseStatus"] == "Failed"
    assert (result["passedRows"], result["failedRows"]) == (192, 8)
    assert result["result"] == (
        "Warning: 8 of 200 entities fail 'Space has an area' (96.0% conform). Examples: "
        + ", ".join(failed[:5])
    )
    assert result["timestamp"] == 1767225600000


def test_full_conformance_passes() -> None:
    result = shacl_test_result(GraphCheck(SHAPE, 200, []), REPORTED_AT)
    assert result["testCaseStatus"] == "Success"
    assert result["passedRowsPercentage"] == 100.0


def test_ontology_for_the_glossary_is_in_english_only() -> None:
    labels = list(english_ontology().objects(BOT.Space, RDFS.label))
    assert labels == [Literal("Space", lang="en")]


def test_contract_message_says_how_many_rows_are_held_back() -> None:
    assert contract_message(200, 8, "spaces") == "8 of 200 spaces. They are not published in gold."
    assert contract_message(4, 1, "buildings") == "1 of 4 buildings. It is not published in gold."
    assert contract_message(200, 0, "spaces") == "None of the 200 spaces."


def test_failed_rows_query_escapes_the_problem() -> None:
    query = failed_rows_query("spaces", {"problem": "Space without owner's name", "condition": ""})
    assert "where 'Space without owner''s name' = any(rejection_reasons)" in query


def test_a_graph_with_missing_or_extra_triples_fails() -> None:
    complete = graph_load_result("success", 4443, 4443, REPORTED_AT)
    assert complete["testCaseStatus"] == "Success"
    assert complete["result"] == "4,443 of 4,443 triples are in GraphDB."
    for stored in (4440, 4446):
        result = graph_load_result("failed", 4443, stored, REPORTED_AT)
        assert result["testCaseStatus"] == "Failed"
