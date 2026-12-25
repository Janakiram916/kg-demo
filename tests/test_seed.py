from kg_demo.seed import WEAK_STOREYS, build, with_uuids


def test_seed_is_deterministic() -> None:
    assert build() == build()


def test_issue_share_is_within_10_to_20_percent() -> None:
    data = build()
    by_table = {
        "storeys": ["storey_without_elevation"],
        "spaces": [
            "space_without_storey",
            "space_without_area",
            "space_with_negative_area",
            "duplicate_space_label",
        ],
        "elements": ["invalid_element_type", "element_without_material"],
    }
    for table, issues in by_table.items():
        affected = set().union(*(data.issues[i] for i in issues))
        assert 0.10 <= len(affected) / len(data.tables[table]) <= 0.20, table


def test_duplicate_labels_share_a_storey_and_nothing_else_does() -> None:
    data = build()
    seen: dict[tuple[int, str], list[int]] = {}
    for s in data.tables["spaces"]:
        if s["storey_id"] is not None:
            seen.setdefault((s["storey_id"], s["name"]), []).append(s["id"])
    duplicated = {i for ids in seen.values() if len(ids) > 1 for i in ids}
    assert duplicated == data.issues["duplicate_space_label"]


def test_weak_storeys_exist() -> None:
    assert {s["id"] for s in build().tables["storeys"]} >= WEAK_STOREYS


def test_uuids_are_unique_and_references_still_resolve() -> None:
    tables = {t: [with_uuids(t, row) for row in rows] for t, rows in build().tables.items()}
    ids = {t: {row["id"] for row in rows} for t, rows in tables.items()}
    assert sum(map(len, ids.values())) == len(set().union(*ids.values()))
    for table, rows in tables.items():
        assert len(ids[table]) == len(rows)
        for row in rows:
            for column, value in row.items():
                if column.endswith("_id") and value is not None:
                    assert value in ids[column.removesuffix("_id") + "s"]


def test_uuids_never_change() -> None:
    row = with_uuids("spaces", {"id": 7, "storey_id": None, "name": "Office"})
    assert row == {
        "id": "cc4ad9a8-99e3-5c06-a083-f23f64350c6e",
        "storey_id": None,
        "name": "Office",
    }
