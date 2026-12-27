"""The other team: it knows only GraphDB, and copies what it needs to its own database."""

from decimal import Decimal
from pathlib import Path
from typing import Any

import dagster as dg
from psycopg2 import sql
from psycopg2.extensions import connection
from psycopg2.extras import execute_values

from kg_demo.publish import GraphDB
from kg_demo.settings import ROOT, connect

# The result of each query becomes the table with the same name.
QUERIES = sorted((ROOT / "queries" / "team").glob("*.rq"))
SCHEMA = "graph"
TYPES = {int: "bigint", Decimal: "numeric"}


def column_type(values: list[Any]) -> str:
    types = {type(value) for value in values if value is not None}
    return TYPES.get(types.pop(), "text") if len(types) == 1 else "text"


def replace_tables(conn: connection, graphdb: GraphDB, queries: list[Path]) -> dict[str, int]:
    """Replace all tables in one transaction. If anything fails, the old data stays."""
    counts = {}
    with conn, conn.cursor() as cur:
        cur.execute(sql.SQL("create schema if not exists {}").format(sql.Identifier(SCHEMA)))
        for file in queries:
            sparql = file.read_text(encoding="utf-8")
            names, rows = graphdb.query(sparql)
            if not rows:
                raise RuntimeError(f"{file.name} found nothing in GraphDB. Run make demo first.")
            values = [[row.get(name) for name in names] for row in rows]
            table = sql.Identifier(SCHEMA, file.stem)
            columns = [
                sql.SQL("{} {}").format(sql.Identifier(name), sql.SQL(column_type(list(column))))
                for name, column in zip(names, zip(*values, strict=True), strict=True)
            ]
            cur.execute(sql.SQL("drop table if exists {}").format(table))
            cur.execute(
                sql.SQL("create table {} ({}, primary key (id))").format(
                    table, sql.SQL(", ").join(columns)
                )
            )
            description = sparql.splitlines()[0].lstrip("# ")
            cur.execute(sql.SQL("comment on table {} is %s").format(table), (description,))
            execute_values(cur, sql.SQL("insert into {} values %s").format(table), values)
            counts[file.stem] = len(rows)
    return counts


@dg.asset(key=["team", "tables"], group_name="team", kinds={"graphdb", "postgres"})
def team_tables() -> dg.MaterializeResult:
    """Spaces, elements and zones from the knowledge graph, in the team's own database."""
    conn = connect("TEAM")
    try:
        counts = replace_tables(conn, GraphDB(), QUERIES)
    finally:
        conn.close()
    return dg.MaterializeResult(metadata=counts)
