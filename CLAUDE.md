# CLAUDE.md

Local demo: synthetic building data goes from Postgres through dlt, dbt, RML and SHACL into GraphDB and
OpenMetadata, run by Dagster. `README.md` covers usage, the injected issues and the data contract.
`PLAN.md` is the original plan, kept as history; where it differs, the code is right.

**Key message, which every change must preserve:** only data that meets the contract is published;
everything held back is kept, with the reason.

## Rules

- `contracts/building_data.odcs.yaml` (ODCS) is the only place that decides which rows are published. Do not
  add filters or data rules in dbt models.
- Bronze has two tables per entity: the ingested one (dlt, never changed) and `*_checked` (dbt), which holds
  all rows, typed, cleaned and marked with `rejection_reasons`. Only silver filters.
- Never lose or fix a row: it is in silver or in `silver.rejected_rows`. A child of a rejected parent is
  rejected too.
- Bad source data never fails a dbt test or the pipeline. SHACL checks the graph generation, not the source
  data; its failures are shown in OpenMetadata and do not stop the pipeline either.
- Reruns must be idempotent. No table keeps history.
- Only synthetic data: no real company names, internal URLs or secrets. The repository is public.
- Keep it minimal: the simplest code that shows each step clearly.

## Commands

`make up` (about 6 minutes on a fresh setup, plus image downloads), `make demo` (3 to 4 minutes),
`make ui`, `make query Q=<name>`, `make test`, `make clean` (deletes the demo's volumes).

- `make test` needs the services from `make up`. For quick checks without Docker:
  `make parse lint format types` and `uv run pytest -m "not integration"`.
- Makefile recipes must stay plain commands that work in both PowerShell and Git Bash.

## Where things are

| Step | Code | Definitions |
|---|---|---|
| Source data and injected issues | `src/kg_demo/seed.py` | |
| Ingestion (dlt) | `ingestion.py` | |
| Data contract | `contract.py` | `contracts/` |
| Bronze, silver, gold (dbt) | `transformation.py` | `dbt/models/`, `dbt/macros/contract_violations.sql` |
| RDF (morph-kgc) | `semantic.py` | `mappings/`, `ontology/` |
| SHACL and comparison with gold | `validation.py` | `shapes/bot_shapes.ttl` |
| GraphDB | `publish.py`, `query.py` | `graphdb/`, `queries/` |
| OpenMetadata | `catalog.py` | `openmetadata/` |
| Dagster job | `definitions.py` | |
| Run the job and report runs to OpenMetadata | `run.py` | |

Changing one step often affects others:

- **New gold column:** the contract, dbt silver and gold models plus their YAML, the RML mapping,
  `ontology/demo.ttl`, and the fixture in `tests/test_mapping.py`.
- **New contract rule:** if `contract.py` does not support it, add it there and in `tests/test_contract.py`.
  Update the counts in the README. If a rule is relaxed, relax the matching SHACL shape too.
- **New SHACL shape:** a named property shape with `sh:name`, `sh:severity` and `sh:message`, and a case in
  `tests/test_validation.py`. OpenMetadata tests pick it up automatically.
- **Seed change:** update the counts in the README, and the UUID in `queries/element_path.rq` if needed.

## Pitfalls already solved

- **Only Windows is supported.** `uv.lock` resolves for Windows only.
- Ids are UUIDs without dashes, stored as `text`. Do not cast them to `uuid`: Postgres then adds the dashes.
- Use `127.0.0.1`, not `localhost`, for Postgres: `localhost` costs 2 seconds per connection.
- GraphDB stays on 10.8: from version 11 on, even the Free edition needs a licence file.
- The GraphDB port is 7201, because 7200 is often taken by another instance. Leave that one alone.
- The OpenMetadata server and `openmetadata-ingestion` versions must match (2.1.2).
- dbt gets the contract rules through `--vars`, so `dbt build` only works through Dagster. `dbt parse` works
  without them, because each `_checked` model names its parents in a `depends_on` comment.
- The OpenMetadata profiler takes row counts from Postgres statistics, so `ANALYZE` must run before it.
  Without it, small tables show -1 rows.
- The OpenMetadata Dagster connector is not used: it needs the Dagster UI running and stores every step as a
  separate run. `run.py` reads the run history directly, after the job, so that failed runs are reported too.
- OpenMetadata keeps one label per glossary term and picks any language, so `catalog.py` sends English only.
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
