"""The entity graph: ``GET /graph/?ticker=`` serves one company's nodes
(the company, its segments, product lines, regions and KPI series), every
name each goes by, and the edges between them, each with what shows it
(``derived.graph_*``, filings/graph/, docs/entity-graph.md)."""

from __future__ import annotations

from datetime import date
from typing import List, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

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
    #: company, segment, product, region, reconciling or metric.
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
    #: filings, statements or kpis: what the node is read from.
    source: str
    names: List[NodeName]


class Edge(BaseModel):
    id: str
    subject: str
    #: has_segment, has_product, operates_in, has_reconciling_item, part_of
    #: or measures.
    predicate: str
    object: str
    first_year: Optional[int] = None
    last_year: Optional[int] = None
    source: str
    #: What shows the edge, in words.
    basis: str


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
) -> Graph:
    """The company's graph. With ``kinds``, only those nodes and the edges
    between them."""
    if not filings_db:
        raise HTTPException(status_code=500, detail="Database not available")
    company = await filings_db.companies.get_company_by_ticker(ticker)
    if not company:
        raise HTTPException(status_code=404, detail=f"Company {ticker} not found")
    graph = await filings_db.graph.get_graph(company.id)
    wanted = {k.strip() for k in kinds.split(",") if k.strip()} if kinds else None
    names: dict[int, list[NodeName]] = {}
    for r in graph["names"]:
        names.setdefault(r["node_id"], []).append(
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
            names=names.get(r["id"], []),
        )
        for r in graph["nodes"]
        if wanted is None or r["kind"] in wanted
    ]
    served = {int(n.id) for n in nodes}
    edges = [
        Edge(
            id=str(r["id"]),
            subject=str(r["subject_id"]),
            predicate=r["predicate"],
            object=str(r["object_id"]),
            first_year=r["first_year"],
            last_year=r["last_year"],
            source=r["source"],
            basis=r["basis"],
        )
        for r in graph["edges"]
        if r["subject_id"] in served and r["object_id"] in served
    ]
    return Graph(ticker=ticker.upper(), company_id=company.id, nodes=nodes, edges=edges)
