"""The entity graph: ``GET /graph/?ticker=`` serves one company's nodes
(the company, its segments, product lines, regions and KPI series, and the
counterparties and activities its documents name), every name each goes
by, and the edges between them, each with what shows it and, for a
relation read from a document, the quotes that state it
(``derived.graph_*``, filings/graph/, docs/entity-graph.md)."""

from __future__ import annotations

from datetime import date
from typing import List, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from api.sources import source_link
from filings.db import AsyncFilingsDatabase

router = APIRouter(prefix="/graph", tags=["graph"])

filings_db: Optional[AsyncFilingsDatabase] = None


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    global filings_db
    filings_db = db


class NodeName(BaseModel):
    name: str
    #: registrant, former_name, company, statements, kpis, filed_label or
    #: short_name.
    source: str
    valid_from: Optional[str] = None
    valid_to: Optional[str] = None


class Node(BaseModel):
    #: Ids are hashed from what the node is, so they hold across refreshes.
    id: str
    #: The company whose graph holds the node: the requested one, or the
    #: onboarded company another edge names.
    company_id: int
    #: company, segment, product, region, reconciling, metric, entity (a
    #: counterparty no company of the pipeline is) or activity.
    kind: str
    name: str
    axis: str
    member: str
    #: A metric's KPI key, unit and category.
    metric: Optional[str] = None
    unit: Optional[str] = None
    category: Optional[str] = None
    is_reporting_segment: bool
    #: The company's Standard Industrial Classification, from EDGAR.
    sic: Optional[str] = None
    sic_description: Optional[str] = None
    first_year: Optional[int] = None
    last_year: Optional[int] = None
    #: filings, statements, kpis or mentions: what the node is read from.
    source: str
    #: An entity node's entity (``cik:50863``, ``huawei``), an activity
    #: node's key; "" for the others.
    ref: str = ""
    names: List[NodeName]


class Evidence(BaseModel):
    """A sentence or list that states a relation."""

    source_url: str
    #: The URL with a text fragment that scrolls to the quote.
    source_link: str
    document_type: str
    published_date: str
    fiscal_year: Optional[int] = None
    quote: str
    #: rule:peer-group, or llm:<model>:<prompt version>.
    method: str


class Edge(BaseModel):
    id: str
    #: The company whose graph holds the edge: the requested one, or
    #: another that names it (``incoming``).
    company_id: int
    subject: str
    #: has_segment, has_product, operates_in, has_reconciling_item, part_of,
    #: measures, competes_with, benchmarks_against or engaged_in.
    predicate: str
    object: str
    first_year: Optional[int] = None
    last_year: Optional[int] = None
    source: str
    #: What shows the edge, in words.
    basis: str
    evidence: List[Evidence] = []


class Graph(BaseModel):
    ticker: str
    company_id: int
    nodes: List[Node]
    edges: List[Edge]


def _day(value: Optional[date]) -> Optional[str]:
    return value.isoformat() if value is not None else None


@router.get("/", response_model=Graph)
async def get_graph(
    ticker: str = Query(..., description="Company ticker symbol"),
    kinds: Optional[str] = Query(
        None, description="Comma-separated node kinds to serve, e.g. company,segment"
    ),
    incoming: bool = Query(
        False, description="Also the edges of other companies that name this one"
    ),
) -> Graph:
    """The company's graph. With ``kinds``, only those nodes and the edges
    between them; an edge that names another onboarded company brings that
    company's node."""
    if not filings_db:
        raise HTTPException(status_code=500, detail="Database not available")
    company = await filings_db.companies.get_company_by_ticker(ticker)
    if not company:
        raise HTTPException(status_code=404, detail=f"Company {ticker} not found")
    graph = await filings_db.graph.get_graph(company.id, incoming=incoming)
    wanted = {k.strip() for k in kinds.split(",") if k.strip()} if kinds else None
    names: dict[tuple[int, int], list[NodeName]] = {}
    for r in graph["names"]:
        names.setdefault((r["company_id"], r["node_id"]), []).append(
            NodeName(
                name=r["name"],
                source=r["source"],
                valid_from=_day(r["valid_from"]),
                valid_to=_day(r["valid_to"]),
            )
        )
    nodes = [
        Node(
            **{**r, "id": str(r["id"])},
            names=names.get((r["company_id"], r["id"]), []),
        )
        for r in [*graph["nodes"], *graph["linked_nodes"]]
        if wanted is None or r["kind"] in wanted
    ]
    served = {int(n.id) for n in nodes}
    evidence: dict[int, list[Evidence]] = {}
    for r in graph["evidence"]:
        evidence.setdefault(r["edge_id"], []).append(
            Evidence(
                source_url=r["source_url"],
                source_link=source_link(r["source_url"], r["quote"]),
                document_type=r["document_type"],
                published_date=r["published_date"].isoformat(),
                fiscal_year=r["fiscal_year"],
                quote=r["quote"],
                method=r["method"],
            )
        )
    edges = [
        Edge(
            id=str(r["id"]),
            company_id=r["company_id"],
            subject=str(r["subject_id"]),
            predicate=r["predicate"],
            object=str(r["object_id"]),
            first_year=r["first_year"],
            last_year=r["last_year"],
            source=r["source"],
            basis=r["basis"],
            evidence=evidence.get(r["id"], []),
        )
        for r in graph["edges"]
        if r["subject_id"] in served and r["object_id"] in served
    ]
    return Graph(ticker=ticker.upper(), company_id=company.id, nodes=nodes, edges=edges)
