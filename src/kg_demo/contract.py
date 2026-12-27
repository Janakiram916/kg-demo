"""Turn the ODCS data contract into the SQL rules that mark each row in silver.

Only the parts of ODCS that the contract uses are supported. Anything else raises an error, so that
a rule in the contract is never silently ignored.
"""

from collections.abc import Iterator
from typing import Any

import yaml

from kg_demo.settings import ROOT

CONTRACT_FILE = ROOT / "contracts" / "building_data.odcs.yaml"

# Parts that describe a table or column without restricting its rows. Silver casts the types.
DESCRIPTIVE = {
    "name",
    "businessName",
    "description",
    "physicalName",
    "logicalType",
    "physicalType",
    "primaryKey",
}
RULE_INFO = {"id", "name", "description", "dimension"}

# "problem" says what is wrong with a bad row, for example "Space without area", and "condition" is
# the SQL that a bad row "r" meets. Relationships also have the "parent" table, whose silver version
# replaces PARENT in the condition.
Rule = dict[str, str]


def load_contract() -> dict[str, Any]:
    return yaml.safe_load(CONTRACT_FILE.read_text(encoding="utf-8"))


def compile_rules(contract: dict[str, Any]) -> dict[str, list[Rule]]:
    """The rules per table, for the dbt macro contract_violations."""
    return {table["name"]: list(_table_rules(table)) for table in contract["schema"]}


def _table_rules(table: dict[str, Any]) -> Iterator[Rule]:
    _only(table, DESCRIPTIVE | {"properties", "quality"}, table["name"])
    for column in table["properties"]:
        where = f"{table['name']}.{column['name']}"
        yield from _column_rules(column, table["businessName"], where)
    for check in table.get("quality", []):
        where = f"{table['name']}.{check.get('id')}"
        yield _unique(check["name"], _arguments(check, "duplicateValues", "properties", where))


def _column_rules(column: dict[str, Any], entity: str, where: str) -> Iterator[Rule]:
    rules = {"required", "unique", "logicalTypeOptions", "relationships", "quality"}
    _only(column, DESCRIPTIVE | rules, where)
    name = column["name"]
    label = column.get("businessName", name)
    if column.get("required"):
        yield {"problem": f"{entity} without {label}", "condition": f"r.{name} is null"}
    if column.get("unique"):
        yield _unique(f"Duplicate {entity.lower()} {label}", [name])
    options = column.get("logicalTypeOptions", {})
    _only(options, {"exclusiveMinimum"}, where)
    if "exclusiveMinimum" in options:
        minimum = options["exclusiveMinimum"]
        yield {
            "problem": f"{entity} with {label} of {minimum} or less",
            "condition": f"r.{name} <= {float(minimum)}",
        }
    for check in column.get("quality", []):
        values = _arguments(check, "invalidValues", "validValues", where)
        quoted = ", ".join("'" + str(value).replace("'", "''") + "'" for value in values)
        yield {
            "problem": f"{entity} with unknown {label}",
            "condition": f"r.{name} not in ({quoted})",
        }
    for relationship in column.get("relationships", []):
        _only(relationship, {"type", "to"}, where)
        parent, key = relationship["to"].split(".")
        yield {
            "problem": f"{entity} with a missing or rejected {label}",
            "condition": f"r.{name} is not null"
            f" and not exists (select 1 from PARENT as p where p.{key} = r.{name}"
            " and cardinality(p.rejection_reasons) = 0)",
            "parent": parent,
        }


def _unique(problem: str, columns: list[str]) -> Rule:
    partition = ", ".join(f"r.{column}" for column in columns)
    present = " and ".join(f"r.{column} is not null" for column in columns)
    return {
        "problem": problem,
        "condition": f"{present} and count(*) over (partition by {partition}) > 1",
    }


def _arguments(check: dict[str, Any], metric: str, argument: str, where: str) -> list[str]:
    """The arguments of a library check, which must not allow any exceptions (mustBe: 0)."""
    _only(check, RULE_INFO | {"metric", "arguments", "mustBe"}, where)
    if check.get("metric") != metric or check.get("mustBe") != 0:
        raise ValueError(f"{where}: only {metric} with mustBe 0 is supported here")
    _only(check["arguments"], {argument}, where)
    return check["arguments"][argument]


def _only(part: dict[str, Any], supported: set[str], where: str) -> None:
    if unknown := part.keys() - supported:
        raise ValueError(f"{where}: unsupported in the contract: {', '.join(sorted(unknown))}")
