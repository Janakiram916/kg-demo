from datetime import UTC, datetime

from rdflib import RDFS, Literal

from kg_demo.catalog import english_ontology, shacl_test_result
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
