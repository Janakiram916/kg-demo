# From Postgres to a knowledge graph, filtered by a data contract

A small, fully local demo. It takes synthetic building data from an operational Postgres database and
publishes it as a knowledge graph based on the [Building Topology Ontology](https://w3id.org/bot) (BOT).

> **Only data that meets the contract is published. Everything held back is kept, with the reason.**

The source contains deliberate mistakes. A data contract in the
[Open Data Contract Standard](https://bitol-io.github.io/open-data-contract-standard/latest/) (ODCS)
says what good data looks like. Each layer has one task: bronze holds the data as ingested, silver marks
every row with the rules it breaks, and gold holds only the rows that break none. Those continue to the
graph. SHACL then checks that the graph was generated correctly. Finally, another team builds a dashboard from
the graph alone.

All names and values are made up.

```mermaid
flowchart LR
    src[(Source Postgres)] -->|dlt| bronze
    contract[/ODCS data contract/] -->|rules| silver
    subgraph wh [Warehouse Postgres]
        bronze[bronze: as ingested] -->|dbt| silver[silver: all rows, with reasons]
        silver -->|good rows| gold
        silver -.->|view of the other rows| rejected[silver.rejected_rows]
    end
    gold -->|RML, morph-kgc| rdf[RDF: BOT + demo extension]
    rdf --> graphdb[(GraphDB)]
    rdf -->|pySHACL| report[validation report]
    report -->|failures| om[OpenMetadata]
    graphdb -->|status, triples, size| ops[ops: graph_loads, notifications]
    rejected -.->|changes| ops
    ops --> om
    ops -->|messages| receiver[Local receiver]
    contract --> om
    onto[/Ontology/] -->|glossary| om
    wh -->|metadata, dbt results, rejected rows| om
    subgraph team [Another team]
        teamdb[(Its own Postgres)] --> buildings[Superset: Buildings]
    end
    graphdb -->|SPARQL| teamdb
    wh -->|reports, ops| quality[Superset: Data quality, internal]
```

Dagster runs our pipeline as the job `kg_demo_job` (`make demo`), and the copy of the other team as `team_job`
(`make team`). Both commands then report the run to OpenMetadata.

## Prerequisites

- Windows 11 (the only platform this was built and tested on)
- Docker Desktop with at least 8 GB of memory; the services use about 6 GB
- [uv](https://docs.astral.sh/uv/) and GNU Make (`choco install make`)

## Quickstart

```
make up
make demo
make team
make ui
```

The first `make up` takes about 6 minutes plus the image downloads, mostly to set up OpenMetadata.
`make demo` takes about 6 minutes, `make team` about 2. `make ui` keeps running until you press Ctrl+C.

| What | URL | Login |
|---|---|---|
| Dagster | http://localhost:3000 | none |
| GraphDB Workbench (choose repository `bot-demo`) | http://localhost:7201 | none |
| OpenMetadata | http://localhost:8585 | `admin@open-metadata.org` / `admin` |
| Superset | http://localhost:8088 | `admin` / `admin` |
| Source and warehouse Postgres | `127.0.0.1:5433` and `127.0.0.1:5434` | `demo` / `demo` |
| Postgres of the other team | `127.0.0.1:5435` | `team` / `team` |

| Command | What it does |
|---|---|
| `make up` / `make down` | Start / stop the services; stopping keeps the data |
| `make seed` | Rebuild the source data only |
| `make demo` | Seed the source and run the whole pipeline |
| `make team` | Copy the graph to the database of the other team, for its dashboard |
| `make ui` | Open Dagster, including the history of both jobs |
| `make query Q=<name>` | Run a query from `queries/`; without a name it lists them |
| `make notifications` | Print the messages that the pipeline sent about rejected rows |
| `make export-dashboards` | Save changes made in Superset to `superset/assets/` |
| `make test` | Lint, format, type checks and tests (needs `make up`) |
| `make clean` | Delete this demo's containers, volumes and generated files |

## Six-minute demo

1. **The contract (1 min).** Open `contracts/building_data.odcs.yaml`. It is the only place where the
   rules are defined; the dbt filter is generated from it.
2. **The pipeline (Dagster, 1 min).** Open *Lineage* and follow the groups from `ingestion` to
   `publish` and `catalog`. The bad rows give one warning, on `contract_results`, and the run continues: *bad
   data is held back, and does not break the run.*

   ![Dagster lineage of the asset groups](docs/images/dagster-lineage.png)

3. **What was held back (1 min).** In OpenMetadata, search for `rejected_rows` and open *Sample Data*. Every
   row has its reasons. The complete list is in Postgres, in the view `silver.rejected_rows`.

   ![Rejected rows with their reasons in OpenMetadata](docs/images/openmetadata-rejected-rows.png)
4. **The graph (1 min).** In GraphDB, choose `bot-demo` and open *Explore → Visual graph* with
   `https://example.org/demo/data/building/102dc33458cf5e2ca6f42c06c815ac3a`. Run
   `make query Q=element_path` for the full path from site to element.

   ![Maple House with its site, storeys and spaces in GraphDB](docs/images/graphdb-visual-graph.png)

5. **The catalog (1 min).** In OpenMetadata, open `silver.spaces` and its *Contract* tab. Then open
   `gold.bot_storey`: *Data Observability* lists the checks on the generated graph, one of which finds a
   mistake in the mapping, and the row count and column statistics. *Lineage* on `bot_element` goes back to the
   bronze tables.

   *Govern → Ontology Explorer* shows the ontology classes as a glossary, and each `gold.bot_*` table is
   tagged with its class. The *Pipeline Status* section of the home page shows the Dagster runs.

   ![The data contract on silver.spaces in OpenMetadata](docs/images/openmetadata-contract.png)

   ![Lineage from the bronze tables to gold.bot_element](docs/images/openmetadata-lineage.png)

6. **The dashboards (1 min).** In Superset, open *Buildings*. The team behind it knows only GraphDB, so every
   number comes from the graph. *Data quality (internal)* shows our side: what was held back, and why.

## The data contract

The seed is fixed, so these numbers are the same on every run.

| Injected issue | Rows | Rule in the contract |
|---|---|---|
| Building without a name | 1 | `required` |
| Storey without an elevation | 3 | `required` |
| Space without an area | 8 | `required` |
| Space with a negative area | 6 | `exclusiveMinimum: 0` |
| Space without a storey (orphan) | 6 | `required` |
| Duplicate space label in a storey | 8 | `duplicateValues` on `storey_id, name` |
| Element without a material | 143 | `required` |
| Invalid element type | 102 | `invalidValues` with `validValues` |

A row also needs a parent that meets the contract (`relationships`). One building without a name
therefore holds back everything inside it, and the published graph is always fully connected:

| | Source | Published | Rejected |
|---|---|---|---|
| Sites | 2 | 2 | 0 |
| Buildings | 4 | 3 | 1 |
| Storeys | 20 | 12 | 8 |
| Spaces | 200 | 99 | 101 |
| Elements | 1,500 | 645 | 855 |

**Silver holds the bad rows too.** For clean data, read gold.

OpenMetadata gets one test per contract rule on the silver tables. Its name says the problem, for example
*Space without area*: *8 of 200 spaces. They are not published in gold.* The same text is in
`rejection_reasons`. It is built from the business names in the contract.

| Layer | Test | If it fails |
|---|---|---|
| Silver | One per contract rule | A warning in Dagster, *Failed* in OpenMetadata. The run continues. With this source, 11 of the 34 rules are broken on every run. |
| Gold | `all_good_<entities>_and_no_others` | The filter is broken. The run stops. |

![One test per contract rule on silver.spaces in OpenMetadata](docs/images/openmetadata-contract-rules.png)

To change what is published, change the contract and run `make demo` again. `src/kg_demo/contract.py`
supports only the ODCS rules in the table above, and stops with an error on any other rule.

## Correcting the rejected rows

- **By problem:** open a failed test in OpenMetadata. *Sample Data* holds all rows with this problem, and
  *SQL Query* the query to get them. Its incident can be assigned to a person.
- **All together:** query the view `silver.rejected_rows` in the warehouse.

Correct the rows in the source system, never in the warehouse. The next run checks them again and publishes
the good ones. Leave *with a missing or rejected ...* for last: most of those rows pass by themselves once
their parent is corrected. Of the 965 rejected rows, 277 have a problem of their own.

### Notifications

Every run compares the rejected rows with the last notification about each problem. If the rows changed, or
the problem is solved, the pipeline adds a row to `ops.notifications` and sends a message:

| Column | Content |
|---|---|
| `table_name`, `problem`, `failed_count` | For example `spaces`, *Space without area*, 8 |
| `failed_rows` | All rows with this problem, as JSON; also part of the message |
| `created_at`, `sent_at` | When the change was found, and when the receiver accepted the message |
| `status`, `error` | `sent`, or `failed` with the reason. The next run tries again. |

So the first run sends 11 messages, and later runs none until the source changes. The messages go to a small
local receiver, and `make notifications` prints them. To send them elsewhere, change `NOTIFICATION_URL` in
`.env`, and the message in `src/kg_demo/notifications.py` if the receiver needs another format.

## Checks on the graph

Gold holds only compliant rows, so a failing SHACL shape points to the **graph generation**, for example a
wrong mapping. SHACL cannot notice an entity that was never generated, so the check `MatchesGold` also
compares the entities in the graph with the rows in gold.

Failures do not stop the pipeline. They appear in OpenMetadata, on the `gold.bot_*` table, with examples
of the entities that fail, and in Dagster as the check `graph_conforms`.

**The demo contains one mapping mistake on purpose.** `mappings/bot_storey.rml.ttl` writes the elevation as
text instead of a decimal number. The data in gold is correct, so only SHACL notices it: the test *Graph: Storey
elevation is a decimal* on `gold.bot_storey` fails for all 12 storeys. To see it pass, change `xsd:string` to
`xsd:decimal` in that mapping and run `make demo` again.

![The mapping mistake, found by SHACL and shown in OpenMetadata](docs/images/openmetadata-data-quality.png)

### Status of the graph load

`ops.graph_loads` gets one row per graph and run: status, expected and stored triples, size as Turtle, time and
error. In OpenMetadata, *Sample Data* of this table lists the last loads, and one test per graph fails if the last
load was not complete. If GraphDB cannot be reached, the run fails before the catalog steps: the error is in the
table in Postgres, and *Pipeline Status* in OpenMetadata shows the failed run.

![The last graph loads in OpenMetadata](docs/images/openmetadata-graph-loads.png)

## Dashboards

Two dashboards in [Apache Superset](https://superset.apache.org/) show two kinds of reader:

| Dashboard | For | Reads |
|---|---|---|
| *Buildings* | Another team | Its own Postgres, filled from GraphDB |
| *Data quality (internal)* | The data team | `reports` and `ops` in the warehouse, with a user that can read nothing else |

![The dashboard of the other team](docs/images/superset-buildings.png)

**For the other team, the knowledge graph is the product.** It never touches our warehouse. `make team` runs each
query in `queries/team/` and stores the result as the table with the same name:

| Table | One row per |
|---|---|
| `spaces` | Space, with its area and the names of its storey, building and site |
| `elements` | Element, with its type, material and the same names |
| `zone_contents` | Site, building or storey, with everything inside it at any level. GraphDB infers this. |

All tables are replaced together. If GraphDB cannot be reached or a query finds nothing, the job fails and the old
data stays. In OpenMetadata, the lineage of *Buildings* goes back through these tables to gold.

*Birch House, Level 1* has 9 spaces but no elements: all 72 of them break a rule. *Data quality* explains such
gaps.

![Our own dashboard about data quality](docs/images/superset-data-quality.png)

**To change a dashboard,** edit it in Superset and run `make export-dashboards`, which writes it to
`superset/assets/`. `make up` loads these files again and **replaces unsaved changes** to these two dashboards.
Your own dashboards are not touched.

**Why no Trino?** Trino joins several databases in one query. Here each dashboard reads one database, and Trino
would not replace the copy from GraphDB, because it does not come with a SPARQL connector. It becomes useful when
one dashboard has to join, for example, this team's tables with those of another team.

## Design choices

- **`bot:containsElement`, not `bot:hasElement`.** BOT intends `hasElement` to be inferred from more
  specific properties. As a simplification, each element belongs to one space, although a real wall
  often borders two.
- **morph-kgc reads the gold tables directly**, so the mappings in `mappings/` are the complete
  description of how rows become triples.
- **UUIDs come from the source** and never change. They are written without dashes and stored as `text`,
  because the Postgres type `uuid` always adds the dashes. `demo:hasId` holds the UUID, which is also the
  last part of the entity's IRI.
- **Both rows of a duplicate label are rejected**, because the data does not say which one is right.
- **SHACL runs without inference.** Otherwise inferred types could hide a missing link.
- **GraphDB ruleset `rdfsplus-optimized`.** It infers `bot:containsZone` from BOT's subproperties and
  transitivity (a site contains its spaces) without the cost of full OWL reasoning.
- **Reruns are idempotent.** Tables and named graphs are replaced, not appended. Only the two tables in `ops`
  keep history.
- **GraphDB 10.8.** From version 11 on, even the Free edition needs a licence file.

## The ontology and the runs in OpenMetadata

GraphDB holds the ontology. OpenMetadata gets a copy of its classes as the glossary *Building ontology*, in
English only, because it keeps one label per term. Links between classes such as `bot:hasStorey` are not
part of the copy.

`make demo` and `make team` report the last 20 runs of their job, also when a run fails. Runs started in the
Dagster UI appear after the next of these commands.

## Troubleshooting

| Problem | Solution |
|---|---|
| A port is already in use | Change it in `.env`, then run `make up` again. Port 3000 is Dagster's: stop the other program. |
| `make up` times out or OpenMetadata is unhealthy | Check Docker's memory limit, then `docker compose logs om-migrate openmetadata`. Running `make up` again is safe. |
| `The dbt executable 'dbt' was not found on PATH` | Start Dagster with `make ui`, not directly. |
| Every database connection takes 2 seconds | Use `127.0.0.1` instead of `localhost` in `.env`. Windows tries IPv6 first. |
| `make up` says `required variable ... is missing` | Your `.env` is older than `.env.example`. Copy the missing lines. |
| *Buildings* shows errors instead of charts | Run `make team`, after `make demo`. |
| An OpenMetadata step fails | Read the log in `output/openmetadata/`. |
| OpenMetadata shows a *Warning* as *Failed* | Expected: it has no warning status. See the table of tests above. |
| `No contract rules for ...` when running dbt | dbt gets the rules from Dagster. Use `make demo` instead of `dbt build`. |

## Licence and credits

The code is available under the [MIT licence](LICENSE).

`ontology/bot.ttl` is the Building Topology Ontology 0.3.2 by the W3C Linked Building Data Community
Group, included unchanged under a Creative Commons Attribution licence.
