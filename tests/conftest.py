import os
from collections.abc import Iterator

import pytest

from kg_demo.settings import connect

DATABASE = "kg_demo_test"


@pytest.fixture
def empty_warehouse(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """A temporary database, so the tests never touch the demo's own data."""
    admin = connect("WAREHOUSE")
    admin.autocommit = True
    with admin.cursor() as cur:
        cur.execute(f"drop database if exists {DATABASE} with (force)")
        cur.execute(f"create database {DATABASE}")
    monkeypatch.setitem(os.environ, "WAREHOUSE_DB_NAME", DATABASE)
    yield
    with admin.cursor() as cur:
        cur.execute(f"drop database {DATABASE} with (force)")
    admin.close()
