"""Create the synthetic operational database, including deliberate quality issues.

The data is deterministic: the same code always produces the same rows.
"""

import random
from dataclasses import dataclass, field
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from psycopg2.extras import execute_values

from kg_demo.settings import connect

DDL = """
drop schema if exists operational cascade;
create schema operational;
create table operational.sites (
    id text primary key, name text, city text);
create table operational.buildings (
    id text primary key, site_id text not null references operational.sites, name text);
create table operational.storeys (
    id text primary key, building_id text not null references operational.buildings,
    name text, elevation numeric(6, 2));
create table operational.spaces (
    id text primary key, storey_id text references operational.storeys,
    name text, area numeric(8, 2));
create table operational.materials (
    id text primary key, name text not null);
create table operational.elements (
    id text primary key, space_id text not null references operational.spaces,
    name text, element_type text, material_id text references operational.materials);
"""

SITES = [("Lindenhof Quarter", "Musterstadt"), ("Harbour Yard", "Beispielhafen")]
BUILDINGS = ["Maple House", "Birch House", "Pier House", "Anchor House"]
STOREYS_PER_BUILDING = 5
SPACES_PER_STOREY = 10
ELEMENT_COUNT = 1500
ROOMS = ["Living Room", "Bedroom", "Kitchen", "Bathroom", "Hallway", "Office", "Storage"]
MATERIALS = ["Concrete", "Timber", "Brick", "Steel", "Glass", "Gypsum", "Aluminium", "PVC"]
MATERIALS_BY_TYPE = {
    "wall": ["Concrete", "Timber", "Brick", "Gypsum"],
    "slab": ["Concrete", "Timber"],
    "window": ["Glass", "Aluminium", "PVC"],
    "door": ["Timber", "Steel"],
}
INVALID_TYPES = ["wal", "unknown", "misc", "n/a"]

# Most element issues sit in these storeys, so that some storeys lose visibly more elements.
WEAK_STOREYS = {7, 14}

DATA_IRI = "https://example.org/demo/data/"

Row = dict[str, Any]


@dataclass
class SeedData:
    tables: dict[str, list[Row]]
    # Issue name -> ids of the rows it was injected into.
    issues: dict[str, set[int]] = field(default_factory=dict)


def build() -> SeedData:
    rng = random.Random(42)
    sites = [{"id": i, "name": n, "city": c} for i, (n, c) in enumerate(SITES, 1)]
    buildings: list[Row] = [
        {"id": i, "site_id": (i + 1) // 2, "name": name} for i, name in enumerate(BUILDINGS, 1)
    ]
    storeys: list[Row] = [
        {
            "id": (b["id"] - 1) * STOREYS_PER_BUILDING + level + 1,
            "building_id": b["id"],
            "name": f"Level {level}",
            "elevation": level * 3.1,
        }
        for b in buildings
        for level in range(STOREYS_PER_BUILDING)
    ]
    spaces: list[Row] = [
        {
            "id": (s["id"] - 1) * SPACES_PER_STOREY + n,
            "storey_id": s["id"],
            "name": f"{rng.choice(ROOMS)} {n:02d}",
            "area": round(rng.uniform(6, 45), 2),
        }
        for s in storeys
        for n in range(1, SPACES_PER_STOREY + 1)
    ]
    materials = [{"id": i, "name": name} for i, name in enumerate(MATERIALS, 1)]
    material_ids = {m["name"]: m["id"] for m in materials}
    elements: list[Row] = []
    for i in range(1, ELEMENT_COUNT + 1):
        kind = rng.choices(list(MATERIALS_BY_TYPE), weights=[5, 2, 2, 2])[0]
        elements.append(
            {
                "id": i,
                "space_id": (i - 1) % len(spaces) + 1,
                "name": f"{kind.title()} {i:04d}",
                "element_type": kind,
                "material_id": material_ids[rng.choice(MATERIALS_BY_TYPE[kind])],
            }
        )

    data = SeedData(
        {
            "sites": sites,
            "buildings": buildings,
            "storeys": storeys,
            "spaces": spaces,
            "materials": materials,
            "elements": elements,
        }
    )
    _inject_issues(data, rng)
    return data


def _inject_issues(data: SeedData, rng: random.Random) -> None:
    def blank(issue: str, rows: list[Row], column: str) -> None:
        for row in rows:
            row[column] = None
        data.issues[issue] = {row["id"] for row in rows}

    blank("building_without_name", [data.tables["buildings"][2]], "name")
    blank("storey_without_elevation", rng.sample(data.tables["storeys"], 3), "elevation")

    # Space issues never overlap, and orphans stay out of the weak storeys.
    spaces = data.tables["spaces"]
    orphans = rng.sample([s for s in spaces if s["storey_id"] not in WEAK_STOREYS], 6)
    # Neighbouring pairs in one storey (ids 2k-1 and 2k) that will share a label.
    pairs = [
        (a, b)
        for a, b in zip(spaces[::2], spaces[1::2], strict=True)
        if a not in orphans and b not in orphans
    ]
    duplicates = rng.sample(pairs, 4)
    for original, copy in duplicates:
        copy["name"] = original["name"]
    data.issues["duplicate_space_label"] = {s["id"] for pair in duplicates for s in pair}
    used = {s["id"] for s in orphans} | data.issues["duplicate_space_label"]
    bad_areas = rng.sample([s for s in spaces if s["id"] not in used], 14)
    blank("space_without_storey", orphans, "storey_id")
    blank("space_without_area", bad_areas[:8], "area")
    for space in bad_areas[8:]:
        space["area"] = -space["area"]
    data.issues["space_with_negative_area"] = {s["id"] for s in bad_areas[8:]}

    # Each affected element has exactly one issue.
    storey_of = {s["id"]: s["storey_id"] for s in spaces}
    elements = data.tables["elements"]
    weak = [e for e in elements if storey_of[e["space_id"]] in WEAK_STOREYS]
    scattered = rng.sample([e for e in elements if e not in weak], 95)
    invalid = weak[::2] + scattered[:27]
    for element in invalid:
        element["element_type"] = rng.choice(INVALID_TYPES)
    data.issues["invalid_element_type"] = {e["id"] for e in invalid}
    blank("element_without_material", weak[1::2] + scattered[27:], "material_id")


def entity_uuid(entity_type: str, number: int) -> str:
    """The same entity gets the same UUID, written without dashes, on every run."""
    return uuid5(NAMESPACE_URL, f"{DATA_IRI}{entity_type}/{number}").hex


def with_uuids(table: str, row: Row) -> Row:
    """Replace the row number in "id" and in every "<type>_id" with a UUID."""
    types = {"id": table.removesuffix("s")}
    types |= {column: column.removesuffix("_id") for column in row if column.endswith("_id")}
    return {
        column: entity_uuid(types[column], value)
        if column in types and value is not None
        else value
        for column, value in row.items()
    }


def main() -> None:
    data = build()
    with connect("SOURCE") as conn, conn.cursor() as cur:
        cur.execute(DDL)
        for table, rows in data.tables.items():
            columns = list(rows[0])
            execute_values(
                cur,
                f"insert into operational.{table} ({', '.join(columns)}) values %s",
                [tuple(with_uuids(table, row).values()) for row in rows],
            )
    conn.close()
    print("Rows:  ", {table: len(rows) for table, rows in data.tables.items()})
    print("Issues:", {issue: len(ids) for issue, ids in data.issues.items()})


if __name__ == "__main__":
    main()
