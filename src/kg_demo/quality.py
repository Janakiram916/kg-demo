"""Validate the RDF with SHACL and turn the report into results and quality scores.

Validation describes the data. It never fails the pipeline because data does not conform.
"""

from collections import Counter, defaultdict
from dataclasses import astuple, dataclass, fields
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import dagster as dg
from psycopg2.extras import execute_values
from pyshacl import validate as run_shacl
from rdflib import RDF, SH, XSD, Graph, Literal, URIRef
from rdflib.term import Node

from kg_demo.semantic import BOT, DATA_FILE, DEMO, ENTITY_TYPES
from kg_demo.settings import ROOT, connect

SHAPES_FILE = ROOT / "shapes" / "bot_shapes.ttl"
ONTOLOGY_FILES = [ROOT / "ontology" / "bot.ttl", ROOT / "ontology" / "demo.ttl"]
REPORT_FILE = ROOT / "output" / "validation_report.ttl"
QUALITY_FILE = ROOT / "output" / "quality.ttl"

# A structural problem costs three times as much as a completeness gap.
WEIGHTS = {"Violation": 3, "Warning": 1}
CONTAINMENT = [BOT.hasBuilding, BOT.hasStorey, BOT.hasSpace, BOT.containsElement]
AGGREGATED_TYPES = {"building", "storey"}

DDL = """
create schema if not exists quality;

create table if not exists quality.shacl_shapes (
    shape text primary key, entity_type text not null, severity text not null, title text not null);

create table if not exists quality.shacl_results (
    run_id text not null, validated_at timestamptz not null, shape text not null,
    severity text not null, focus_node text not null, entity_type text not null,
    entity_id integer not null, result_path text not null, message text not null, value text);

create table if not exists quality.entity_quality_score (
    run_id text not null, validated_at timestamptz not null, entity text not null,
    entity_type text not null, entity_id integer not null,
    quality_score numeric(5, 4) not null, aggregate_quality_score numeric(5, 4),
    primary key (run_id, entity));

create or replace view quality.shacl_summary as
with latest as (
    select run_id from quality.entity_quality_score order by validated_at desc limit 1
), entities as (
    select entity_type, count(*) as total
    from quality.entity_quality_score join latest using (run_id) group by entity_type
), failures as (
    select shape, count(distinct focus_node) as failed
    from quality.shacl_results join latest using (run_id) group by shape
)
select s.entity_type, s.shape, s.severity, s.title, e.total as entities,
       coalesce(f.failed, 0) as failed_entities,
       round(100.0 * (e.total - coalesce(f.failed, 0)) / e.total, 1) as conformance_pct
from quality.shacl_shapes s
join entities e using (entity_type)
left join failures f using (shape);
"""


@dataclass(frozen=True)
class Shape:
    shape: str
    entity_type: str
    severity: str
    title: str


@dataclass(frozen=True)
class Result:
    shape: str
    severity: str
    focus_node: str
    entity_type: str
    entity_id: int
    result_path: str
    message: str
    value: str | None


@dataclass(frozen=True)
class Score:
    entity: str
    entity_type: str
    entity_id: int
    quality_score: Decimal
    aggregate_quality_score: Decimal | None


def local_name(node: Any) -> str:
    return str(node).rsplit("#", 1)[-1]


def split_iri(entity: Any) -> tuple[str, int]:
    """https://example.org/demo/data/space/7 -> ("space", 7)"""
    entity_type, entity_id = str(entity).rsplit("/", 2)[-2:]
    return entity_type, int(entity_id)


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


def read_report(report: Graph) -> list[Result]:
    def path(node: Node | None) -> str:
        inverse = report.value(node, SH.inversePath)
        return f"^{local_name(inverse)}" if inverse else local_name(node)

    results = []
    for node in report.subjects(RDF.type, SH.ValidationResult):
        focus, value = report.value(node, SH.focusNode), report.value(node, SH.value)
        entity_type, entity_id = split_iri(focus)
        results.append(
            Result(
                shape=local_name(report.value(node, SH.sourceShape)),
                severity=local_name(report.value(node, SH.resultSeverity)),
                focus_node=str(focus),
                entity_type=entity_type,
                entity_id=entity_id,
                result_path=path(report.value(node, SH.resultPath)),
                message=str(report.value(node, SH.resultMessage)),
                value=None if value is None else str(value),
            )
        )
    return sorted(results, key=lambda r: (r.shape, r.entity_id, r.value or ""))


def score_entities(data: Graph, shapes: list[Shape], results: list[Result]) -> list[Score]:
    """score = 1 - (weight of failed shapes / weight of all shapes for the entity's class).

    A shape counts once per entity, however many results it has. The aggregate score of a storey
    or building applies the same formula to the entity and everything inside it, taken together.
    """
    weight = {s.shape: WEIGHTS[s.severity] for s in shapes}
    applicable: Counter[str] = Counter()
    for s in shapes:
        applicable[s.entity_type] += weight[s.shape]

    failed_shapes: defaultdict[str, set[str]] = defaultdict(set)
    for r in results:
        failed_shapes[r.focus_node].add(r.shape)

    def own(entity: Node) -> tuple[int, int]:
        failed = sum(weight[s] for s in failed_shapes[str(entity)])
        return failed, applicable[split_iri(entity)[0]]

    def pooled(entity: Node) -> tuple[int, int]:
        failed, total = own(entity)
        for predicate in CONTAINMENT:
            for child in data.objects(entity, predicate):
                child_failed, child_total = pooled(child)
                failed, total = failed + child_failed, total + child_total
        return failed, total

    def score(failed_and_total: tuple[int, int]) -> Decimal:
        failed, total = failed_and_total
        return round(1 - Decimal(failed) / total, 4)

    scores = []
    for entity_type in ENTITY_TYPES:
        for entity in data.subjects(RDF.type, BOT[entity_type.title()]):
            aggregate = score(pooled(entity)) if entity_type in AGGREGATED_TYPES else None
            scores.append(Score(str(entity), *split_iri(entity), score(own(entity)), aggregate))
    return sorted(scores, key=lambda s: (ENTITY_TYPES.index(s.entity_type), s.entity_id))


def quality_graph(scores: list[Score], validated_at: datetime) -> Graph:
    graph = Graph()
    graph.bind("demo", DEMO)
    timestamp = Literal(validated_at.isoformat(), datatype=XSD.dateTime)
    for s in scores:
        entity = URIRef(s.entity)
        graph.add((entity, DEMO.qualityScore, Literal(s.quality_score)))
        graph.add((entity, DEMO.validatedAt, timestamp))
        if s.aggregate_quality_score is not None:
            graph.add((entity, DEMO.aggregateQualityScore, Literal(s.aggregate_quality_score)))
    return graph


def save(
    run_id: str,
    validated_at: datetime,
    shapes: list[Shape],
    results: list[Result],
    scores: list[Score],
) -> None:
    """Store one run in a single transaction. Saving the same run again replaces it."""
    with connect("WAREHOUSE") as conn, conn.cursor() as cur:
        cur.execute(DDL)
        cur.execute("delete from quality.shacl_shapes")
        execute_values(
            cur, "insert into quality.shacl_shapes values %s", [astuple(s) for s in shapes]
        )
        tables: list[tuple[str, type, list[Any]]] = [
            ("shacl_results", Result, results),
            ("entity_quality_score", Score, scores),
        ]
        for table, row_type, rows in tables:
            columns = ", ".join(["run_id", "validated_at", *(f.name for f in fields(row_type))])
            cur.execute(f"delete from quality.{table} where run_id = %s", (run_id,))
            execute_values(
                cur,
                f"insert into quality.{table} ({columns}) values %s",
                [(run_id, validated_at, *astuple(row)) for row in rows],
            )
    conn.close()


SHAPES_GRAPH = Graph().parse(SHAPES_FILE)
SHAPES = load_shapes(SHAPES_GRAPH)
RESULTS_KEY = dg.AssetKey(["quality", "shacl_results"])
SCORE_KEY = dg.AssetKey(["quality", "entity_quality_score"])


@dg.multi_asset(
    specs=[
        dg.AssetSpec(
            RESULTS_KEY,
            deps=[["rdf", "data"]],
            description="One row per SHACL result, kept for every run.",
            kinds={"shacl", "postgres"},
        ),
        dg.AssetSpec(
            SCORE_KEY,
            deps=[RESULTS_KEY],
            description="Quality score per entity, rolled up to storeys and buildings.",
            kinds={"postgres", "rdf"},
        ),
    ],
    check_specs=[
        dg.AssetCheckSpec(s.shape, asset=RESULTS_KEY, description=f"{s.title} ({s.severity})")
        for s in SHAPES
    ],
    group_name="quality",
)
def shacl_quality(context: dg.AssetExecutionContext) -> Any:
    validated_at = datetime.now(UTC).replace(microsecond=0)
    data = Graph().parse(DATA_FILE)
    report = validate(data, SHAPES_GRAPH)
    results = read_report(report)
    scores = score_entities(data, SHAPES, results)

    report.serialize(REPORT_FILE, format="turtle", encoding="utf-8")
    quality_graph(scores, validated_at).serialize(QUALITY_FILE, format="turtle", encoding="utf-8")
    save(context.run_id, validated_at, SHAPES, results, scores)

    entities = Counter(s.entity_type for s in scores)
    failed = Counter(shape for shape, _ in {(r.shape, r.focus_node) for r in results})
    yield dg.MaterializeResult(
        asset_key=RESULTS_KEY,
        metadata={"results": len(results), "entities": len(scores)},
        check_results=[
            dg.AssetCheckResult(
                check_name=s.shape,
                passed=failed[s.shape] == 0,
                severity=dg.AssetCheckSeverity.WARN,
                metadata={
                    "shacl_severity": s.severity,
                    "failed_entities": failed[s.shape],
                    "conformance_pct": round(
                        100 * (1 - failed[s.shape] / entities[s.entity_type]), 1
                    )
                    if entities[s.entity_type]
                    else 100.0,
                },
            )
            for s in SHAPES
        ],
    )
    average = sum((s.quality_score for s in scores), Decimal(0)) / max(len(scores), 1)
    yield dg.MaterializeResult(
        asset_key=SCORE_KEY, metadata={"average_quality_score": float(round(average, 4))}
    )
