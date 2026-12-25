"""Gold tables -> RDF, using the RML mappings in mappings/ and morph-kgc."""

import dagster as dg
import morph_kgc
from rdflib import RDF, Graph, Namespace

from kg_demo.settings import ROOT, db_url

BOT = Namespace("https://w3id.org/bot#")
DEMO = Namespace("https://example.org/demo#")
ENTITY_TYPES = ["site", "building", "storey", "space", "element"]
ONTOLOGY_FILES = [ROOT / "ontology" / "bot.ttl", ROOT / "ontology" / "demo.ttl"]
DATA_FILE = ROOT / "output" / "data.ttl"


def materialize(warehouse_url: str) -> Graph:
    """Run all RML mappings against the gold tables of the given database."""
    config = f"""
[CONFIGURATION]
number_of_processes: 1
logging_level: WARNING

[gold]
mappings: {(ROOT / "mappings").as_posix()}
db_url: {warehouse_url}
"""
    graph = morph_kgc.materialize(config)
    graph.bind("bot", BOT)
    graph.bind("demo", DEMO)
    return graph


@dg.asset(
    key=["rdf", "data"],
    deps=[["gold", f"bot_{entity_type}"] for entity_type in ENTITY_TYPES],
    group_name="semantic",
    kinds={"rdf"},
)
def rdf_data(context: dg.AssetExecutionContext) -> dg.MaterializeResult:
    """Instance data as RDF, described with BOT and the demo extension."""
    graph = materialize(db_url("WAREHOUSE"))
    DATA_FILE.parent.mkdir(exist_ok=True)
    graph.serialize(DATA_FILE, format="turtle", encoding="utf-8")

    counts = {
        f"bot:{t.title()}": len(set(graph.subjects(RDF.type, BOT[t.title()]))) for t in ENTITY_TYPES
    }
    context.log.info(f"{len(graph)} triples; entities per class: {counts}")
    return dg.MaterializeResult(metadata={"triples": len(graph), **counts})
