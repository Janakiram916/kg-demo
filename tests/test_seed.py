from kg_demo.seed import WEAK_STOREYS, build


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
