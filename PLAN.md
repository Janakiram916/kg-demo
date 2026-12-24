# Plan: Postgres → Knowledge Graph demo (`kg-demo`)

## Context

Build a small, fully local demo that takes synthetic building data from an operational Postgres through dlt, dbt, RML and SHACL into GraphDB and OpenMetadata, orchestrated by Dagster. Its message: **"the data is not complete, but it is available, and its quality is transparent."** SHACL describes quality; it never blocks publishing.

Your decisions, which override the original spec:
- **Windows 11 only.** No macOS support or verification.
- **New git repo `kg-demo`.** I run `git init`, but commit only if you ask.

On approval, the first action is to copy this plan to `kg-demo/PLAN.md`. Work then goes phase by phase, stopping for your go-ahead after each one.

## What I found that shapes the design

| Finding | Consequence |
|---|---|
| GraphDB's default port 7200 can already be taken on a developer machine | The demo uses **7201** and sets no fixed container names. |
| GraphDB 11+ needs an emailed licence file, even for Free; the 10.8 docs say Free needs none | Pin **10.8.14**, not 12.0.0. Otherwise `make up` would need a manual step. |
| All Python packages resolve together on Windows/Python 3.12 (dry run) | One uv environment. OpenMetadata holds SQLAlchemy at 2.0.x. Resolving does not prove it *runs*; see Risks. |
| BOT says `bot:hasElement` should be inferred, not stated | Assert **`bot:containsElement`**. |
| Docker has about 11 GB; ports 3000, 5433, 5434 and 8585 are free | Enough for the lean stack. |

## Pinned versions (checked 2026-12-24)

| Component | Version |
|---|---|
| Python | 3.12 |
| dagster, dagster-webserver / dagster-dbt, dagster-dlt | 1.13.35 / 0.29.35 |
| dbt-core / dbt-postgres | 1.12.8 / 1.11.0 |
| dlt `[postgres,sql-database]` | 1.34.0 |
| morph-kgc / rdflib / pyshacl | 2.11.0 / 7.6.0 / 0.40.2 |
| openmetadata-ingestion `[postgres,dbt]` | 2.1.2.0 (matches server 2.1.2) |
| pytest / ruff / mypy | 9.2.0 / 0.17.8 / 2.5.0 |
| `postgres` (source, warehouse) | 17.12-alpine |
| `ontotext/graphdb` | 10.8.14 |
| `openmetadata/server`, `openmetadata/postgresql` | 2.1.2 |
| Elasticsearch (from the official OpenMetadata compose) | 9.3.0 |
| BOT ontology (vendored, CC BY, attributed) | 0.3.2 |

`uv.lock` pins everything transitive.

## Architecture

```
source PG :5433 ─dlt→ warehouse PG :5434 bronze ─dbt→ silver ─dbt→ gold.bot_*
   gold ─morph-kgc→ output/data.ttl ─pySHACL→ quality.shacl_results
                          │                 ├→ quality.entity_quality_score → output/quality.ttl
                          │                 └→ OpenMetadata test results
                          └────────→ GraphDB :7201 (ontology, data, quality graphs)
Dagster :3000 orchestrates · OpenMetadata :8585 catalogs
```

- **Compose:** two Postgres, GraphDB, and OpenMetadata's server, migration job, Postgres and Elasticsearch. The Airflow ingestion container is left out because Dagster runs ingestion, so the pipeline client is disabled. OpenMetadata's Postgres and Elasticsearch publish no host ports.
- **Python runs locally** through uv. Settings come from `.env`, created from `.env.example` if missing.
- **Makefile recipes are single commands** with no shell-specific syntax, so they work from PowerShell and Git Bash.

| Target | Action |
|---|---|
| `up` / `down` | `uv sync` and start services, waiting for health / stop them |
| `seed` | Rebuild the source schema |
| `demo` | Seed, `dbt parse`, then run `kg_demo_job` |
| `ui` (added) | Start `dagster dev`, sharing run history with `demo` |
| `query Q=<name>` | Run `queries/<name>.rq` |
| `test` | ruff, mypy and pytest |
| `clean` | Remove this project's volumes and generated files only |

## Folder layout

```
kg-demo/
  PLAN.md README.md Makefile docker-compose.yml pyproject.toml uv.lock .env.example
  src/kg_demo/   settings.py seed.py ingestion.py transformation.py semantic.py
                 quality.py publish.py catalog.py definitions.py query.py
  dbt/           models/{bronze,silver,gold}  macros/generate_schema_name.sql  profiles.yml
  ontology/      bot.ttl demo.ttl
  mappings/      bot_{site,building,storey,space,element}.rml.ttl
  shapes/        bot_shapes.ttl
  graphdb/       repo-config.ttl
  openmetadata/  source_postgres.yaml warehouse_postgres.yaml dbt.yaml
  queries/       *.rq
  tests/
```

The six asset groups map to modules: ingestion, transformation, semantic, quality, publish, catalog.

## Data model

**Source schema `operational`:** `sites` → `buildings` → `storeys` → `spaces` → `elements` → `materials`, each with an `id`, a parent foreign key where relevant, and nullable business columns.

**Gold tables** (`id` is the stable IRI key):

| Table | Columns |
|---|---|
| `bot_site` | id, name |
| `bot_building` | id, site_id, name |
| `bot_storey` | id, building_id, name, elevation |
| `bot_space` | id, storey_id, name, area |
| `bot_element` | id, space_id, name, element_type, material_name |

- dlt writes tables to `bronze`; dbt adds `stg_*` views beside them.
- Silver casts, trims, and removes duplicates **by primary key only**. Duplicate *labels* stay, because they are a quality issue to show.
- No incomplete row is dropped. dbt tests on injected gaps use `severity: warn`; key tests stay `error`.

**Injected issues** (fixed seed; about 10–20% of storey, space and element rows):

| Issue | Caught by shape |
|---|---|
| Building without name | `BuildingName` |
| Storey without elevation | `StoreyElevation` |
| Space without area | `SpaceArea` |
| Space with negative area | `SpaceAreaPositive` |
| Space with no storey (orphan) | `SpaceInStorey` |
| Duplicate space label in a storey | `SpaceNameUnique` |
| Element without material | `ElementMaterial` |
| Invalid element type | `ElementType` |

With only 4 buildings, one unnamed building is 25% of that table. Element issues are concentrated in two "poorly documented" storeys, plus a light scatter elsewhere. Without that clustering, averages would hide the problem and the "storeys below 0.8" query would return nothing.

## BOT mapping

| Gold table | Class | Link from parent | Literals |
|---|---|---|---|
| `bot_site` | `bot:Site` | – | `demo:name` |
| `bot_building` | `bot:Building` | `bot:hasBuilding` | `demo:name` |
| `bot_storey` | `bot:Storey` | `bot:hasStorey` | `demo:name`, `demo:elevation` |
| `bot_space` | `bot:Space` | `bot:hasSpace` | `demo:name`, `demo:area` |
| `bot_element` | `bot:Element` | `bot:containsElement` | `demo:name`, `demo:elementType`, `demo:material` |

- IRIs: `https://example.org/demo/data/{type}/{id}`. Each mapping file also emits its parent link; a NULL parent simply yields no triple.
- `demo:material` is a literal, since materials are not a gold table.
- `containsElement` simplifies reality, as a wall often borders two spaces. In the demo each element is recorded in one space.
- morph-kgc reads gold **directly from the warehouse**: the mapping stays declarative and needs no glue code.
- `demo.ttl` has the terms you listed plus **`demo:aggregateQualityScore`**, which keeps a storey's or building's roll-up separate from its own score.

## SHACL shapes

14 named property shapes, each with `sh:name`, `sh:message` and an explicit severity:

| Class | Violation (weight 3) | Warning (weight 1) |
|---|---|---|
| Site | – | `SiteName` |
| Building | `BuildingInSite` | `BuildingName` |
| Storey | `StoreyInBuilding`, `StoreyElevationDatatype` | `StoreyName`, `StoreyElevation` |
| Space | `SpaceInStorey`, `SpaceAreaPositive` (decimal, > 0) | `SpaceArea`, `SpaceNameUnique` (SPARQL constraint) |
| Element | `ElementInSpace`, `ElementType` (`sh:in`: wall, slab, window, door) | `ElementMaterial` |

"In parent" shapes require exactly one parent of the right class, using an inverse path. Validation runs on asserted data with the ontology supplied for class checks and no inference, so inferred types cannot mask a gap.

## Quality outputs

**Score** = 1 − (sum of failed weights ÷ sum of applicable weights). All shapes for a class are applicable, and each counts once per entity.
- Orphan space: 1 − 3/8 = **0.625**
- Element without material: 1 − 1/7 ≈ **0.857**

**Roll-up** (storey, building): the same formula, pooled over the entity and everything beneath it. Orphans cannot roll up; the README says so.

**Postgres:** `quality.shacl_results` (your columns) and `quality.entity_quality_score`, both keyed by `run_id` using delete-then-insert. Each new run is kept as history, so "no duplicates" holds within a run. The `quality.shacl_summary` view shows the latest run.

**Dagster:** one non-blocking WARN asset check per shape. Only technical errors fail the job.

**OpenMetadata:** a `shaclConformance` test definition and one test case per shape on its gold table. Each run pushes status, conformance %, violation count and a message.

## GraphDB

- The repository `bot-demo` is created over REST if missing, with ruleset **`rdfsplus-optimized`**: it gives subproperty and transitive inference (site contains space) without the cost of OWL RL. It does not evaluate BOT's property chains, so queries spell out the full path.
- Each run **replaces** the three named graphs (`…/graph/ontology`, `/data`, `/quality`) by HTTP PUT. The full SHACL report stays a file, `output/validation_report.ttl`.
- Seven queries: `spaces_per_storey`, `elements_without_material`, `buildings_by_quality`, `storeys_below_threshold`, `element_path`, `orphan_spaces`, `lowest_quality_entities`.

## OpenMetadata

Dagster runs the ingestion framework with the YAML configs: source and warehouse Postgres, then dbt (descriptions, lineage, test results), then SHACL results. dbt cannot see the dlt hop, so a small API call adds source → bronze lineage. Gold model descriptions name their BOT class. Login uses the default local admin to fetch a token at run time, so no token is stored.

## Phases and verification

Each phase ends with evidence shown to you, then a stop.

| # | Build | Verification |
|---|---|---|
| 1 | Repo, `PLAN.md`, compose, Makefile, seed; **early check that `metadata` CLI and morph-kgc run on Windows** | Services healthy; row counts; issue counts; second seed is identical |
| 2 | dlt and dbt in Dagster | Bronze/silver/gold counts match; dbt has expected warnings and no errors |
| 3 | Ontology and RML | Triples per class equal gold row counts |
| 4 | SHACL, results, scores | Every injected issue is caught, with counts matching the seed; score distribution; two weak storeys below 0.8 |
| 5 | GraphDB and queries | All queries return sensible rows; second upload gives the same triple counts |
| 6 | OpenMetadata | API checks and screenshots of tables, lineage and Data Quality tab |
| 7 | Remaining tests, README, final run | `make clean`, `make up`, `make demo`, `make demo` again, `make test` |

**Tests**, written with the phase they cover: RML output for a tiny fixture; one case per injected issue; the score formula and roll-up; GraphDB upload twice, in a temporary test repository. Independent checks (ruff, mypy, unit, integration) run in parallel.

**README:** what it shows, Mermaid diagram, prerequisites, quickstart, URLs and logins, 5-minute demo script, issue list, troubleshooting.

## Risks

| Risk | Handling |
|---|---|
| `openmetadata-ingestion` may not run natively on Windows | Tested in phase 1. Fallback: run the same YAML in the matching `openmetadata/ingestion:2.1.2` image from Dagster. |
| Runtime compatibility of dbt 1.12 artifacts with dagster-dbt and OpenMetadata is unproven | Checked in phase 2, before anything depends on it. If it fails, step dbt back one minor version and tell you. |
| OpenMetadata is slow or heavy to start | Heaps capped at 1 GB. If it still causes trouble, I propose a separate `make up-catalog`. |

## Acceptance

Your original criteria stand, with "clean machine" meaning Windows 11 with Docker Desktop, uv and make. No real company data, names, internal URLs or secrets appear in the repo.
