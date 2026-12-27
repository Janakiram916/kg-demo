from copy import deepcopy
from typing import Any

import pytest
from metadata.generated.schema.entity.datacontract.odcs.odcsDataContract import ODCSDataContract

from kg_demo.contract import compile_rules, load_contract
from kg_demo.ingestion import TABLES
from kg_demo.settings import connect

CONTRACT = load_contract()


def column(contract: dict[str, Any], table: str, name: str) -> dict[str, Any]:
    properties = next(t for t in contract["schema"] if t["name"] == table)["properties"]
    return next(p for p in properties if p["name"] == name)


def test_contract_is_valid_odcs_and_covers_every_table() -> None:
    ODCSDataContract.model_validate(CONTRACT)
    assert [t["name"] for t in CONTRACT["schema"]] == TABLES


def test_every_problem_has_its_own_text_within_a_table() -> None:
    for table, rules in compile_rules(CONTRACT).items():
        assert len({rule["problem"] for rule in rules}) == len(rules), table


@pytest.mark.parametrize(
    "change",
    [
        {"logicalTypeOptions": {"maximum": 100}},
        {"quality": [{"metric": "nullValues", "mustBeLessThan": 5}]},
        {"classification": "public"},
    ],
)
def test_unsupported_rules_raise_an_error(change: dict[str, Any]) -> None:
    contract = deepcopy(CONTRACT)
    column(contract, "spaces", "area").update(change)
    with pytest.raises(ValueError, match="spaces.area"):
        compile_rules(contract)


# table, column values as SQL, reasons. "parent" is a good parent row, "rejected" a bad one,
# and "gone" does not exist.
ELEMENT = "id, 'E' as name, parent as space_id, parent as material_id"
CASES = [
    ("sites", "id, null::text as name", ["Site without name"]),
    ("buildings", "id, 'B' as name, gone as site_id", ["Building with a missing or rejected site"]),
    ("buildings", "id, 'B' as name, rejected as site_id",
     ["Building with a missing or rejected site"]),
    ("storeys", "id, 'S' as name, parent as building_id, null::numeric as elevation",
     ["Storey without elevation"]),
    ("spaces", "id, 'R' as name, null::uuid as storey_id, -1.0 as area",
     ["Space without storey", "Space with area of 0 or less"]),
    ("spaces", "id, 'R' as name, parent as storey_id, 0.0 as area",
     ["Space with area of 0 or less"]),
    ("elements", f"{ELEMENT}, 'wal' as element_type",
     ["Element with unknown type"]),
    ("elements", f"{ELEMENT}, 'wall' as element_type",
     []),
]  # fmt: skip


def reasons(table: str, rows: str) -> list[list[str]]:
    """Apply the rules of one table to a query, the way the dbt macro does."""
    cases = ", ".join(
        f"case when {r['condition'].replace('PARENT', 'parents')} then '{r['problem']}' end"
        for r in compile_rules(CONTRACT)[table]
    )
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        cur.execute(
            "with ids as (select gen_random_uuid() as id, gen_random_uuid() as parent,"
            " gen_random_uuid() as gone, gen_random_uuid() as rejected),"
            " parents as (select parent as id, array[]::text[] as rejection_reasons from ids"
            " union all select rejected, array['Building without name'] from ids),"
            f" r as ({rows}) select array_remove(array[{cases}]::text[], null) from r"
        )
        result = [row[0] for row in cur.fetchall()]
    conn.close()
    return result


@pytest.mark.integration
@pytest.mark.parametrize(("table", "columns", "expected"), CASES)
def test_each_rule_finds_its_rows(table: str, columns: str, expected: list[str]) -> None:
    (found,) = reasons(table, f"select {columns} from ids")
    assert found == expected


@pytest.mark.integration
def test_every_row_that_shares_a_label_is_rejected() -> None:
    rows = "select gen_random_uuid() as id, label as name, parent as storey_id, 5.0 as area"
    found = reasons("spaces", f"{rows} from ids, unnest(array['A', 'A', 'B']) as label")
    assert sorted(found) == [[], *[["Duplicate space name in a storey"]] * 2]
