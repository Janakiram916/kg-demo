"""Record which rows break the data contract in ops.notifications, and send a message about them.

A problem gets a new notification only when its failed rows change, also when none are left.
"""

import os
from typing import Any

import dagster as dg
import requests
from psycopg2.extensions import connection

from kg_demo.settings import connect

DDL = """
create schema if not exists ops;
create table if not exists ops.notifications (
    id bigint generated always as identity primary key,
    table_name text not null,
    problem text not null,
    failed_count integer not null,
    failed_rows jsonb not null,
    status text not null default 'pending',
    created_at timestamptz not null default now(),
    sent_at timestamptz,
    error text
);
comment on table ops.notifications is
    'What was reported about rejected rows, and when. A new row only when the failed rows change.';
comment on column ops.notifications.table_name is 'Silver table with the failed rows.';
comment on column ops.notifications.problem is 'The problem, as in rejection_reasons.';
comment on column ops.notifications.failed_count is 'Number of failed rows. 0: problem solved.';
comment on column ops.notifications.failed_rows is 'All failed rows, as JSON.';
comment on column ops.notifications.status is 'pending, sent or failed. The next run retries.';
comment on column ops.notifications.sent_at is 'When the receiver accepted the message.';
comment on column ops.notifications.error is 'Why sending failed.';
"""

LATEST = """
    select distinct on (table_name, problem) * from ops.notifications
    order by table_name, problem, id desc
"""

RECORD_CHANGES = f"""
with failed as (
    select table_name, problem, count(*) as failed_count,
        jsonb_agg(record order by id) as failed_rows
    from silver.rejected_rows, unnest(rejection_reasons) as problem
    group by table_name, problem
),
latest as ({LATEST})
insert into ops.notifications (table_name, problem, failed_count, failed_rows)
select table_name, problem, coalesce(failed.failed_count, 0), coalesce(failed.failed_rows, '[]')
from failed full join latest using (table_name, problem)
where coalesce(failed.failed_rows, '[]') <> coalesce(latest.failed_rows, '[]')
order by table_name, problem
"""


def message(table: str, problem: str, failed_count: int) -> str:
    if not failed_count:
        return f"Solved: {problem} (silver.{table})"
    return f"{problem}: {failed_count} {'row' if failed_count == 1 else 'rows'} in silver.{table}"


def record_changes(conn: connection) -> int:
    """Add a notification for every problem whose failed rows changed, and return how many."""
    with conn, conn.cursor() as cur:
        cur.execute(DDL)
        cur.execute(RECORD_CHANGES)
        return cur.rowcount


def send_unsent(conn: connection, url: str) -> dict[str, int]:
    """Send the latest notification of every problem, unless it was sent before."""
    with conn, conn.cursor() as cur:
        cur.execute(
            "select id, table_name, problem, failed_count, failed_rows"
            f" from ({LATEST}) as latest where sent_at is null order by id"
        )
        unsent = cur.fetchall()
    result = {"sent": 0, "failed": 0}
    for notification_id, table, problem, failed_count, failed_rows in unsent:
        body: dict[str, Any] = {
            "text": message(table, problem, failed_count),
            "table": f"silver.{table}",
            "problem": problem,
            "failed_count": failed_count,
            "failed_rows": failed_rows,
        }
        status, error = "sent", None
        try:
            requests.post(url, json=body, timeout=10).raise_for_status()
        except requests.RequestException as e:
            # Without str(e), which holds the address: for Slack or Teams that is a secret.
            status, error = "failed", type(e).__name__
        # One transaction per message, so that a crash never forgets what was already sent.
        with conn, conn.cursor() as cur:
            cur.execute(
                "update ops.notifications set status = %s, error = %s,"
                " sent_at = case when %s = 'sent' then clock_timestamp() end where id = %s",
                (status, error, status, notification_id),
            )
        result[status] += 1
    return result


KEY = dg.AssetKey(["ops", "notifications"])


@dg.asset(
    key=KEY,
    deps=[["silver", "rejected_rows"]],
    check_specs=[dg.AssetCheckSpec("all_notifications_sent", asset=KEY)],
    group_name="publish",
    kinds={"postgres"},
)
def notifications() -> dg.MaterializeResult:
    """Messages about rejected rows, kept in ops.notifications. Read them: make notifications."""
    conn = connect("WAREHOUSE")
    new = record_changes(conn)
    result = send_unsent(conn, os.environ["NOTIFICATION_URL"])
    conn.close()
    return dg.MaterializeResult(
        metadata={"new": new, **result},
        check_results=[
            dg.AssetCheckResult(
                check_name="all_notifications_sent",
                passed=not result["failed"],
                severity=dg.AssetCheckSeverity.WARN,
            )
        ],
    )
