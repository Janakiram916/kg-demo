# CLAUDE.md

Local demo: synthetic building data goes from Postgres through dlt, dbt, RML and SHACL into GraphDB and
OpenMetadata, run by Dagster. `README.md` covers usage, the injected issues and the score formula.
`PLAN.md` is the original plan, kept as history; where it differs, the code is right.

**Key message, which every change must preserve:** the data is not complete, but it is available, and
its quality is transparent.

## Rules

- Never drop, fix or filter incomplete rows. SHACL and dbt describe the gaps; only technical errors may
  fail the pipeline.
- Reruns must be idempotent. Only `quality.shacl_results` and `quality.entity_quality_score` keep history,
  one set of rows per `run_id`.
- Only synthetic data: no real company names, internal URLs or secrets. The repository is public.
- Keep it minimal: the simplest code that shows each step clearly.

## Commands

`make up` (about 6 minutes on a fresh setup, plus image downloads), `make demo` (2 to 3 minutes),
`make ui`, `make query Q=<name>`, `make test`, `make clean` (deletes the demo's volumes).

- `make test` needs the services from `make up`. For quick checks without Docker:
  `make parse lint format types` and `uv run pytest -m "not integration"`.
- Makefile recipes must stay plain commands that work in both PowerShell and Git Bash.

## Where things are

| Step | Code | Definitions |
|---|---|---|
| Source data and injected issues | `src/kg_demo/seed.py` | |
| Ingestion (dlt) | `ingestion.py` | |
| Bronze, silver, gold (dbt) | `transformation.py` | `dbt/models/` |
| RDF (morph-kgc) | `semantic.py` | `mappings/`, `ontology/` |
| SHACL, results, scores | `quality.py` | `shapes/bot_shapes.ttl` |
| GraphDB | `publish.py`, `query.py` | `graphdb/`, `queries/` |
| OpenMetadata | `catalog.py` | `openmetadata/` |
| Dagster job | `definitions.py` | |

Changing one step often affects others:

- **New gold column:** dbt silver and gold models plus their YAML, the RML mapping, `ontology/demo.ttl`,
  and the fixture in `tests/test_mapping.py`.
- **New SHACL shape:** a named property shape with `sh:name`, `sh:severity` and `sh:message`, and a case in
  `tests/test_quality.py`. Dagster checks, scores and OpenMetadata tests pick it up automatically, and
  existing scores change because the class's total weight grows.
- **Seed change:** update the counts in the README. Storeys 7 and 14 are weak on purpose, so that
  `storeys_below_threshold` returns something.

## Pitfalls already solved

- **Only Windows is supported.** `uv.lock` resolves for Windows only.
- Use `127.0.0.1`, not `localhost`, for Postgres: `localhost` costs 2 seconds per connection.
- GraphDB stays on 10.8: from version 11 on, even the Free edition needs a licence file.
- The GraphDB port is 7201, because 7200 is often taken by another instance. Leave that one alone.
- The OpenMetadata server and `openmetadata-ingestion` versions must match (2.1.2).
- `sqlglotc` is excluded in `pyproject.toml`: it has no Windows wheel for the sqlglot version that
  OpenMetadata pins.
- OpenMetadata resolves relative paths against its own package, so dbt artifact paths are absolute.
- Keep `defer_table_reflect=True` in `ingestion.py`. Without it, dlt connects to the source database on
  import, and the Dagster code only loads when that database is running and seeded.
- `dagster asset materialize --select` fails: OpenMetadata pins an older antlr4 than Dagster's selection
  parser needs. Use `make demo`, or select assets by key in Python.
- Start Dagster through `make` or `uv run`; otherwise it cannot find `dbt`.
- `.venv` stores absolute paths. After moving the folder, delete it and run `uv sync`.
- rdflib treats `"x"` and `"x"^^xsd:string` as different, although RDF does not. Compare plain literals.
