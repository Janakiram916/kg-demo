"""Turn the ODCS data contract into the SQL rules that mark each row in bronze.

Only the parts of ODCS that the contract uses are supported. Anything else raises an error, so that
a rule in the contract is never silently ignored.
"""

from collections.abc import Iterator
from typing import Any

import yaml

from kg_demo.settings import ROOT

CONTRACT_FILE = ROOT / "contracts" / "building_data.odcs.yaml"

# Parts that describe a table or column without restricting its rows. Bronze casts the types.
DESCRIPTIVE = {"name", "description", "physicalName", "logicalType", "physicalType", "primaryKey"}
RULE_INFO = {"id", "description", "dimension"}

# "reason", the SQL "condition" that a bad row "r" meets and, for relationships, the "parent" table,
# whose checked version replaces PARENT in the condition.
Rule = dict[str, str]


def load_contract() -> dict[str, Any]:
    return yaml.safe_load(CONTRACT_FILE.read_text(encoding="utf-8"))


def compile_rules(contract: dict[str, Any]) -> dict[str, list[Rule]]:
    """The rules per table, for the dbt macro contract_violations."""
    return {table["name"]: list(_table_rules(table)) for table in contract["schema"]}


def _table_rules(table: dict[str, Any]) -> Iterator[Rule]:
    _only(table, DESCRIPTIVE | {"properties", "quality"}, table["name"])
    for column in table["properties"]:
        yield from _column_rules(column, f"{table['name']}.{column['name']}")
    for check in table.get("quality", []):
        where = f"{table['name']}.{check.get('id')}"
        arguments = _arguments(check, "duplicateValues", "properties", where)
        yield _unique(arguments)


def _column_rules(column: dict[str, Any], where: str) -> Iterator[Rule]:
    rules = {"required", "unique", "logicalTypeOptions", "relationships", "quality"}
    _only(column, DESCRIPTIVE | rules, where)
    name = column["name"]
    if column.get("required"):
        yield {"reason": f"{name} is missing", "condition": f"r.{name} is null"}
    if column.get("unique"):
        yield _unique([name])
    options = column.get("logicalTypeOptions", {})
    _only(options, {"exclusiveMinimum"}, where)
    if "exclusiveMinimum" in options:
        minimum = options["exclusiveMinimum"]
        yield {
            "reason": f"{name} is not above {minimum}",
            "condition": f"r.{name} <= {float(minimum)}",
        }
    for check in column.get("quality", []):
        values = _arguments(check, "invalidValues", "validValues", where)
        quoted = ", ".join("'" + str(value).replace("'", "''") + "'" for value in values)
        yield {
            "reason": f"{name} is not one of {', '.join(map(str, values))}",
            "condition": f"r.{name} not in ({quoted})",
        }
    for relationship in column.get("relationships", []):
        _only(relationship, {"type", "to"}, where)
        parent, key = relationship["to"].split(".")
        yield {
            "reason": f"{name} refers to a missing or rejected row in {parent}",
            "condition": f"r.{name} is not null"
            f" and not exists (select 1 from PARENT as p where p.{key} = r.{name}"
            " and cardinality(p.rejection_reasons) = 0)",
            "parent": parent,
        }


def _unique(columns: list[str]) -> Rule:
    partition = ", ".join(f"r.{column}" for column in columns)
    present = " and ".join(f"r.{column} is not null" for column in columns)
    return {
        "reason": f"{' and '.join(columns)} {'is' if len(columns) == 1 else 'are'} not unique",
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
