"""Check the generated RDF with SHACL and compare it with the gold tables.

The data contract has already filtered the rows, so a failure here points to a problem in the graph
generation. Failures are reported in Dagster and OpenMetadata, but never stop the pipeline.
"""

from collections import defaultdict
from dataclasses import dataclass
from typing import Any

import dagster as dg
from pyshacl import validate as run_shacl
from rdflib import RDF, SH, Graph

from kg_demo.semantic import BOT, DATA_FILE, ENTITY_TYPES, ONTOLOGY_FILES
from kg_demo.settings import ROOT, connect

SHAPES_FILE = ROOT / "shapes" / "bot_shapes.ttl"
REPORT_FILE = ROOT / "output" / "validation_report.ttl"
REPORT_KEY = dg.AssetKey(["rdf", "validation_report"])


@dataclass(frozen=True)
class Shape:
    shape: str
    entity_type: str
    severity: str
    title: str


@dataclass(frozen=True)
class GraphCheck:
    """The outcome of one check on all entities of one type."""

    shape: Shape
    entities: int
    failed: list[str]

    @property
    def conformance_pct(self) -> float:
        if not self.failed:
            return 100.0
        return round(100 * max(self.entities - len(self.failed), 0) / max(self.entities, 1), 1)


def local_name(node: Any) -> str:
    return str(node).rsplit("#", 1)[-1]


def split_iri(entity: Any) -> tuple[str, str]:
    """https://example.org/demo/data/space/<uuid> -> ("space", "<uuid>")"""
    entity_type, entity_id = str(entity).rsplit("/", 2)[-2:]
    return entity_type, entity_id


def load_shapes(shapes: Graph) -> list[Shape]:
    return sorted(
        (
            Shape(
                shape=local_name(prop),
                entity_type=local_name(shapes.value(node_shape, SH.targetClass)).lower(),
                severity=local_name(shapes.value(prop, SH.severity)),
                title=str(shapes.value(prop, SH.name)),
            )
            for node_shape, prop in shapes.subject_objects(SH.property)
        ),
        key=lambda s: (ENTITY_TYPES.index(s.entity_type), s.shape),
    )


def validate(data: Graph, shapes: Graph) -> Graph:
    """Return the SHACL report. Without inference, inferred types cannot hide a gap."""
    ontology = Graph()
    for file in ONTOLOGY_FILES:
        ontology.parse(file)
    _, report, text = run_shacl(data, shacl_graph=shapes, ont_graph=ontology, inference="none")
    if not isinstance(report, Graph):
        raise RuntimeError(f"SHACL validation could not run: {text}")
    return report


def failed_entities(report: Graph) -> dict[tuple[str, str], set[str]]:
    """The entities that fail, per entity type and shape."""
    failed: defaultdict[tuple[str, str], set[str]] = defaultdict(set)
    for result in report.subjects(RDF.type, SH.ValidationResult):
        focus = report.value(result, SH.focusNode)
        shape = local_name(report.value(result, SH.sourceShape))
        failed[split_iri(focus)[0], shape].add(str(focus))
    return failed


def gold_ids() -> dict[str, set[str]]:
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        ids = {}
        for entity_type in ENTITY_TYPES:
            cur.execute(f"select id::text from gold.bot_{entity_type}")
            ids[entity_type] = {entity_id for (entity_id,) in cur.fetchall()}
    conn.close()
    return ids


def check_graph(data: Graph, report: Graph, gold: dict[str, set[str]]) -> list[GraphCheck]:
    """One check per shape, plus one per class that compares the entities with the gold rows.

    SHACL alone cannot notice that an entity was never generated: an empty graph conforms.
    """
    in_graph = {
        entity_type: {str(e) for e in data.subjects(RDF.type, BOT[entity_type.title()])}
        for entity_type in ENTITY_TYPES
    }
    failed = failed_entities(report)
    checks = [
        GraphCheck(
            s, len(in_graph[s.entity_type]), sorted(failed.get((s.entity_type, s.shape), []))
        )
        for s in SHAPES
    ]
    for entity_type in ENTITY_TYPES:
        expected = {f"https://example.org/demo/data/{entity_type}/{i}" for i in gold[entity_type]}
        shape = Shape("MatchesGold", entity_type, "Violation", "Graph has exactly the gold rows")
        different = sorted(expected ^ in_graph[entity_type])
        checks.append(GraphCheck(shape, len(expected), different))
    return checks


SHAPES_GRAPH = Graph().parse(SHAPES_FILE)
SHAPES = load_shapes(SHAPES_GRAPH)


@dg.asset(
    key=REPORT_KEY,
    deps=[["rdf", "data"]],
    check_specs=[dg.AssetCheckSpec("graph_conforms", asset=REPORT_KEY)],
    group_name="semantic",
    kinds={"shacl", "rdf"},
)
def validation_report() -> dg.MaterializeResult:
    """The SHACL report on the generated graph, as RDF."""
    data = Graph().parse(DATA_FILE)
    report = validate(data, SHAPES_GRAPH)
    report.serialize(REPORT_FILE, format="turtle", encoding="utf-8")

    checks = check_graph(data, report, gold_ids())
    failures = {f"{c.shape.entity_type}/{c.shape.shape}": len(c.failed) for c in checks if c.failed}
    return dg.MaterializeResult(
        metadata={"checks": len(checks), "failed_checks": len(failures)},
        check_results=[
            dg.AssetCheckResult(
                check_name="graph_conforms",
                passed=not failures,
                severity=dg.AssetCheckSeverity.WARN,
                metadata=failures,
            )
        ],
    )
