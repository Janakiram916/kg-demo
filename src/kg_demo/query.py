"""Run one of the SPARQL queries in queries/ and print the result as a table."""

import sys

from kg_demo.publish import GraphDB
from kg_demo.settings import ROOT

QUERIES = ROOT / "queries"
MAX_ROWS = 25


def shorten(value: str) -> str:
    return value.removeprefix("https://example.org/demo/data/").replace(
        "https://w3id.org/bot#", "bot:"
    )


def main() -> None:
    names = sorted(file.stem for file in QUERIES.glob("*.rq"))
    name = sys.argv[1] if len(sys.argv) > 1 else ""
    if name not in names:
        sys.exit("Usage: make query Q=<name>\nQueries: " + ", ".join(names))
    sparql = (QUERIES / f"{name}.rq").read_text(encoding="utf-8")
    columns, rows = GraphDB().query(sparql)

    print(sparql.splitlines()[0].lstrip("# "), "\n")
    table = [columns] + [
        [shorten(str(row.get(c, "-"))) for c in columns] for row in rows[:MAX_ROWS]
    ]
    widths = [max(len(line[i]) for line in table) for i in range(len(columns))]
    table.insert(1, ["-" * width for width in widths])
    for line in table:
        print("  ".join(cell.ljust(width) for cell, width in zip(line, widths, strict=True)))
    more = f", showing the first {MAX_ROWS}" if len(rows) > MAX_ROWS else ""
    print(f"\n{len(rows)} rows{more}")


if __name__ == "__main__":
    main()
