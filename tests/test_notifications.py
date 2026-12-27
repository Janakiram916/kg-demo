from collections.abc import Iterator
from typing import Any

import pytest
import requests
from psycopg2.extensions import connection

from kg_demo.notifications import message, record_changes, send_unsent
from kg_demo.settings import connect

REJECTED = """
create schema silver;
create table silver.rejected_rows (
    table_name text, id text, rejection_reasons text[], record jsonb);
insert into silver.rejected_rows values
    ('spaces', '1', array['Space without area', 'Space without storey'], '{"id": "1"}'),
    ('spaces', '2', array['Space without area'], '{"id": "2"}');
"""


@pytest.fixture
def conn(empty_warehouse: None) -> Iterator[connection]:
    conn = connect("WAREHOUSE")
    with conn, conn.cursor() as cur:
        cur.execute(REJECTED)
    yield conn
    conn.close()


@pytest.fixture
def received(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """The messages that were sent. No receiver is needed."""
    messages: list[Any] = []

    def post(url: str, json: Any, timeout: int) -> requests.Response:
        if url == "down":
            raise requests.ConnectionError
        messages.append(json)
        response = requests.Response()
        response.status_code = 200
        return response

    monkeypatch.setattr(requests, "post", post)
    return messages


def execute(conn: connection, sql: str) -> list[tuple[Any, ...]]:
    with conn, conn.cursor() as cur:
        cur.execute(sql)
        return cur.fetchall() if cur.description else []


def test_message_says_the_problem_and_when_it_is_solved() -> None:
    assert (
        message("spaces", "Space without area", 8) == "Space without area: 8 rows in silver.spaces"
    )
    assert (
        message("spaces", "Space without area", 1) == "Space without area: 1 row in silver.spaces"
    )
    assert (
        message("spaces", "Space without area", 0) == "Solved: Space without area (silver.spaces)"
    )


@pytest.mark.integration
def test_only_changes_are_recorded_and_sent(conn: connection, received: list[Any]) -> None:
    assert record_changes(conn) == 2
    assert send_unsent(conn, "up") == {"sent": 2, "failed": 0}
    assert received[0]["failed_rows"] == [{"id": "1"}, {"id": "2"}]

    # Nothing changed.
    assert record_changes(conn) == 0
    assert send_unsent(conn, "up") == {"sent": 0, "failed": 0}

    # Row 1 is corrected: one problem has fewer rows, and the other is solved.
    execute(conn, "delete from silver.rejected_rows where id = '1'")
    assert record_changes(conn) == 2
    send_unsent(conn, "up")
    assert [m["failed_count"] for m in received[2:]] == [1, 0]
    assert record_changes(conn) == 0


@pytest.mark.integration
def test_a_message_that_was_not_sent_is_sent_later(conn: connection, received: list[Any]) -> None:
    record_changes(conn)
    assert send_unsent(conn, "down") == {"sent": 0, "failed": 2}
    query = "select distinct status, error, sent_at is null from ops.notifications"
    assert execute(conn, query) == [("failed", "ConnectionError", True)]

    assert record_changes(conn) == 0
    assert send_unsent(conn, "up") == {"sent": 2, "failed": 0}
    assert execute(conn, query) == [("sent", None, False)]
