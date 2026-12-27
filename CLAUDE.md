# CLAUDE.md

Local demo: synthetic building data goes from Postgres through dlt, dbt, RML and SHACL into GraphDB and
OpenMetadata, run by Dagster. Superset shows it in two dashboards. `README.md` covers usage, the injected issues and the data contract.
`PLAN.md` is the original plan, kept as history; where it differs, the code is right.

**Key message, which every change must preserve:** only data that meets the contract is published;
everything held back is kept, with the reason.

## Rules

- `contracts/building_data.odcs.yaml` (ODCS) is the only place that decides which rows are published. Do not
  add filters or data rules in dbt models.
- One task per layer. Bronze: the ingested tables (dlt, never changed). Silver: all rows, typed, cleaned and
  marked with `rejection_reasons`. Gold: only the rows without reasons. Only gold filters.
- Never lose or fix a row: every row is in silver, and the view `silver.rejected_rows` lists the bad ones. A
  child of a rejected parent is rejected too.
- Bad source data gives a warning in Dagster (`source_meets_contract`) and failed tests in OpenMetadata, and never
  stops the pipeline. The gold tests are errors: they fail only if the filter is broken. SHACL checks the graph
  generation, not the source data; its failures do not stop the pipeline either.
- One text per problem, for example *Space without area*. `contract.py` builds it from the business names in the
  contract, and it is the rejection reason, the test name and the message text. Test names say the problem.
- The tests per contract rule come from `openmetadata_contract_results` in `catalog.py`, with all failed rows. Do
  not write them in dbt: OpenMetadata shows dbt warnings as "Got 101 results, configured to warn if != 0".
- Give every dbt test on a model a `name` and a `description`: OpenMetadata shows both.
- Reruns must be idempotent. Only `ops.graph_loads` (one row per graph and run) and `ops.notifications` (one row per
  change of the failed rows of a problem) keep history.
- `mappings/bot_storey.rml.ttl` contains a deliberate mistake (elevation as text), so that SHACL finds something.
  Do not fix it. `tests/test_mapping.py` expects it.
- **The other team knows only GraphDB.** `team.py`, `queries/team/` and the dashboard *Buildings* never read our
  warehouse. Only *Data quality (internal)* does, through `dashboard_reader`, which sees just `reports` and `ops`.
- Only synthetic data: no real company names, internal URLs or secrets. The repository is public.
- Keep it minimal: the simplest code that shows each step clearly.

## Commands

`make up` (about 6 minutes on a fresh setup, plus image downloads), `make demo` (about 6 minutes),
`make team` (about 2 minutes), `make ui`, `make query Q=<name>`, `make notifications`, `make export-dashboards`, `make test`, `make clean` (deletes the demo's volumes).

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
| Messages about rejected rows | `notifications.py` | `notifications/` (local receiver) |
| The other team's copy of the graph | `team.py` | `queries/team/` |
| Dashboards | `superset.py` | `superset/`, `dbt/models/reports/` |
| Dagster jobs (`kg_demo_job`, `team_job`) | `definitions.py` | |
| Run a job and report runs to OpenMetadata | `run.py` | |

Changing one step often affects others:

- **New gold column:** the contract, dbt silver and gold models plus their YAML, the RML mapping,
  `ontology/demo.ttl`, and the fixture in `tests/test_mapping.py`.
- **New contract rule:** if `contract.py` does not support it, add it there and in `tests/test_contract.py`.
  Update the counts in the README. If a rule is relaxed, relax the matching SHACL shape too.
- **New SHACL shape:** a named property shape with `sh:name`, `sh:severity` and `sh:message`, and a case in
  `tests/test_validation.py`. OpenMetadata tests pick it up automatically.
- **New column in a team query or report view:** the dataset in `superset/assets/datasets/`. A new team query also
  needs an entry in `TEAM_SOURCES` in `catalog.py`, for the lineage.
- **Dashboard change:** in Superset, then `make export-dashboards`. `make up` replaces what was not exported.
- **Seed change:** update the counts in the README, and the UUID in `queries/element_path.rq` if needed.

## Pitfalls already solved

- **Only Windows is supported.** `uv.lock` resolves for Windows only.
- Ids are UUIDs without dashes, stored as `text`. Do not cast them to `uuid`: Postgres then adds the dashes.
- Use `127.0.0.1`, not `localhost`, for Postgres: `localhost` costs 2 seconds per connection.
- GraphDB stays on 10.8: from version 11 on, even the Free edition needs a licence file.
- The GraphDB port is 7201, because 7200 is often taken by another instance. Leave that one alone.
- The OpenMetadata server and `openmetadata-ingestion` versions must match (2.1.2).
- dbt gets the contract rules through `--vars`, so `dbt build` only works through Dagster. `dbt parse` works
  without them, because each silver model names its parents in a `depends_on` comment.
- The OpenMetadata profiler takes row counts from Postgres statistics, so `ANALYZE` must run before it.
  Without it, small tables show -1 rows.
- The OpenMetadata Dagster connector is not used: it needs the Dagster UI running and stores every step as a
  separate run. `run.py` reads the run history directly, after the job, so that failed runs are reported too.
- OpenMetadata has no warning status, so 11 tests on four silver tables are red on every run. That is intended.
- OpenMetadata keeps one label per glossary term and picks any language, so `catalog.py` sends English only.
- `sqlglotc` is excluded in `pyproject.toml`: it has no Windows wheel for the sqlglot version that
  OpenMetadata pins.
- Superset ignores `label_colors` for the two series of *Share of published and rejected rows*; it works for the
  building names.
- No shell scripts for the containers: git gives them Windows line ends, and then they do not start.
- OpenMetadata resolves relative paths against its own package, so dbt artifact paths are absolute.
- Keep `defer_table_reflect=True` in `ingestion.py`. Without it, dlt connects to the source database on
  import, and the Dagster code only loads when that database is running and seeded.
- `dagster asset materialize --select` fails: OpenMetadata pins an older antlr4 than Dagster's selection
  parser needs. Use `make demo`, or select assets by key in Python.
- Start Dagster through `make` or `uv run`; otherwise it cannot find `dbt`.
- `.venv` stores absolute paths. After moving the folder, delete it and run `uv sync`.
- rdflib treats `"x"` and `"x"^^xsd:string` as different, although RDF does not. Compare plain literals.
