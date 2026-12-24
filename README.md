# From Postgres to a knowledge graph, with transparent data quality

A small, fully local demo. It takes synthetic building data from an operational Postgres database and
publishes it as a knowledge graph based on the [Building Topology Ontology](https://w3id.org/bot) (BOT).

> **The data is not complete, but it is available, and its quality is transparent.**

The source contains deliberate mistakes. They are never filtered out and never stop the pipeline.
Instead, SHACL describes them, and the results show up everywhere the data does: in Postgres, in the
graph, in Dagster and in the OpenMetadata catalog.

All names and values are made up.

```mermaid
flowchart LR
    src[(Source Postgres)] -->|dlt| bronze
    subgraph wh [Warehouse Postgres]
        bronze -->|dbt| silver -->|dbt| gold
        quality[quality results and scores]
    end
    gold -->|RML, morph-kgc| rdf[RDF: BOT + demo extension]
    rdf -->|pySHACL| quality
    rdf --> graphdb[(GraphDB)]
    quality -->|scores as triples| graphdb
    wh -->|metadata, dbt and SHACL results| om[OpenMetadata]
    src -->|metadata| om
```

Dagster runs all of it as one job, `kg_demo_job`.

## Prerequisites

- Windows 11 (the only platform this was built and tested on)
- Docker Desktop with at least 8 GB of memory; the services use about 5 GB
- [uv](https://docs.astral.sh/uv/) and GNU Make (`choco install make`)

## Quickstart

```
make up
make demo
make ui
```

The first `make up` takes about 6 minutes plus the image downloads, mostly to set up OpenMetadata.
`make demo` takes 2 to 3 minutes. `make ui` keeps running until you press Ctrl+C.

| What | URL | Login |
|---|---|---|
| Dagster | http://localhost:3000 | none |
| GraphDB Workbench (choose repository `bot-demo`) | http://localhost:7201 | none |
| OpenMetadata | http://localhost:8585 | `admin@open-metadata.org` / `admin` |
| Source and warehouse Postgres | `127.0.0.1:5433` and `127.0.0.1:5434` | `demo` / `demo` |

| Command | What it does |
|---|---|
| `make up` / `make down` | Start / stop the services; stopping keeps the data |
| `make seed` | Rebuild the source data only |
| `make demo` | Seed the source and run the whole pipeline |
| `make ui` | Open Dagster, including the history of `make demo` runs |
| `make query Q=<name>` | Run a query from `queries/`; without a name it lists them |
| `make test` | Lint, format, type checks and tests (needs `make up`) |
| `make clean` | Delete this demo's containers, volumes and generated files |

## Five-minute demo

1. **The pipeline (Dagster, 1 min).** Open *Lineage* and follow the groups from `ingestion` to
   `publish` and `catalog`; click a group to see its assets. In the catalog, open `quality/shacl_results` → *Checks*: 8 of 14 checks are warnings,
   yet the run succeeded. *Bad data is reported, not blocked.*

   ![Dagster lineage of the six asset groups](docs/images/dagster-lineage.png)

   ![SHACL shapes as non-blocking checks in Dagster](docs/images/dagster-checks.png)

2. **Incomplete but available (1 min).** Run `make query Q=orphan_spaces`. These six spaces belong to
   no storey, but they are in the graph with their names, areas and elements, and with a score.
3. **Quality as data (1 min).** Run `make query Q=storeys_below_threshold`. Two storeys stand out.
   Then run `make query Q=buildings_by_quality`: the building without a name has the worst score of
   its own, but another building ranks last because of what is inside it.
4. **The graph (1 min).** In GraphDB, choose `bot-demo` and open
   *Explore → Visual graph* with `https://example.org/demo/data/building/1`. Run
   `make query Q=element_path` for the full path from site to element.

   ![Maple House with its site, storeys and spaces in GraphDB](docs/images/graphdb-visual-graph.png)

5. **The catalog (1 min).** In OpenMetadata, search for `bot_space`. *Data Observability → Data
   Quality* lists the SHACL results. *Lineage* on `bot_element` goes back to the source tables.

   ![SHACL results in OpenMetadata's Data Quality tab](docs/images/openmetadata-data-quality.png)

   ![Lineage from the source tables to gold.bot_element](docs/images/openmetadata-lineage.png)

## Injected issues

The seed is fixed, so these numbers are the same on every run.

| Issue | Entities | SHACL shape | Severity | dbt test that warns (silver) |
|---|---|---|---|---|
| Building without a name | 1 | `BuildingName` | Warning | `not_null_buildings_name` |
| Storey without an elevation | 3 | `StoreyElevation` | Warning | `not_null_storeys_elevation` |
| Space without an area | 8 | `SpaceArea` | Warning | `not_null_spaces_area` |
| Space with a negative area | 6 | `SpaceAreaPositive` | Violation | `space_area_is_positive` |
| Space without a storey (orphan) | 6 | `SpaceInStorey` | Violation | `not_null_spaces_storey_id` |
| Duplicate space label in a storey | 8 | `SpaceNameUnique` | Warning | `space_name_is_unique_in_storey` ¹ |
| Element without a material | 143 | `ElementMaterial` | Warning | `not_null_elements_material_id` |
| Invalid element type | 102 | `ElementType` | Violation | `accepted_values_elements_element_type…` ¹ |

¹ dbt counts the 4 duplicated labels and the 4 distinct invalid values, not the affected rows.

Most element issues are in storeys 7 and 14, so that some storeys are visibly worse than others.

Where to see them:

- **Postgres:** `quality.shacl_summary` (latest run) and `quality.shacl_results` (every run)
- **GraphDB:** `demo:qualityScore` and `demo:aggregateQualityScore` on the entities
- **Dagster:** asset checks on `quality/shacl_results` and on the silver tables
- **OpenMetadata:** the Data Quality tab of each `gold.bot_*` table

## Quality score

```
score = 1 − (weight of failed shapes ÷ weight of all shapes for the entity's class)
```

A Violation (structural problem) weighs 3, a Warning (completeness gap) weighs 1. A shape counts once
per entity. An orphan space fails 3 of 8 points and scores 0.625; an element without a material fails
1 of 7 and scores 0.857.

Storeys and buildings also get an **aggregate score**: the same formula over the entity and everything
inside it, taken together. Orphan spaces have no storey, so they do not count towards any aggregate.

## Design choices

- **`bot:containsElement`, not `bot:hasElement`.** BOT intends `hasElement` to be inferred from more
  specific properties. As a simplification, each element belongs to one space, although a real wall
  often borders two.
- **morph-kgc reads the gold tables directly**, so the mappings in `mappings/` are the complete
  description of how rows become triples.
- **SHACL runs without inference.** Otherwise inferred types could hide a missing link.
- **GraphDB ruleset `rdfsplus-optimized`.** It infers `bot:containsZone` from BOT's subproperties and
  transitivity (a site contains its spaces) without the cost of full OWL reasoning.
- **Reruns are idempotent.** Tables and named graphs are replaced, not appended. The exception is
  deliberate: `quality.shacl_results` and `quality.entity_quality_score` keep one set of rows per run.
- **GraphDB 10.8.** From version 11 on, even the Free edition needs a licence file.

## Troubleshooting

| Problem | Solution |
|---|---|
| A port is already in use | Change it in `.env`, then run `make up` again. Port 3000 is Dagster's: stop the other program. |
| `make up` times out or OpenMetadata is unhealthy | Check Docker's memory limit, then `docker compose logs om-migrate openmetadata`. Running `make up` again is safe. |
| `The dbt executable 'dbt' was not found on PATH` | Start Dagster with `make ui`, not directly. |
| Every database connection takes 2 seconds | Use `127.0.0.1` instead of `localhost` in `.env`. Windows tries IPv6 first. |
| An OpenMetadata step fails | Read the log in `output/openmetadata/`. |
| OpenMetadata shows a SHACL *Warning* as *Failed* | Expected: it has no warning status. The result message starts with the severity. |

## Licence and credits

The code is available under the [MIT licence](LICENSE).

`ontology/bot.ttl` is the Building Topology Ontology 0.3.2 by the W3C Linked Building Data Community
Group, included unchanged under a Creative Commons Attribution licence.
