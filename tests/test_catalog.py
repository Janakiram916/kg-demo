from datetime import UTC, datetime

from kg_demo.catalog import Conformance, shacl_test_result

VALIDATED_AT = datetime(2026, 1, 1, tzinfo=UTC)


def test_failing_entities_fail_the_test_case() -> None:
    row = Conformance("space", "SpaceArea", "Warning", "Space has an area", 200, 8, 96.0)
    result = shacl_test_result(row, VALIDATED_AT)
    assert result["testCaseStatus"] == "Failed"
    assert (result["passedRows"], result["failedRows"]) == (192, 8)
    assert result["result"] == (
        "Warning: 8 of 200 entities fail 'Space has an area' (96.0% conform)"
    )
    assert result["timestamp"] == 1767225600000


def test_full_conformance_passes() -> None:
    row = Conformance("site", "SiteName", "Warning", "Site has a name", 2, 0, 100.0)
    assert shacl_test_result(row, VALIDATED_AT)["testCaseStatus"] == "Success"
