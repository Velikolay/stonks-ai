"""Review of the relationship mentions the entity graph's readers proposed:
list them, accept, reject or reopen them, and rebuild the company's graph
from its decisions.

The mentions are ``raw.relationship_mentions``, never edited; a decision is
a row of ``review.relationship_decisions`` marked ``reader``, with the
reason for a rejection (:mod:`filings.graph.mentions_store`). A peer group
the rule read is accepted by the rule, and a reader's decision replaces
it. Applying refreshes the company's graph, so the edges follow the
decisions.
"""

from __future__ import annotations

import logging
from typing import List, Literal, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from api.sources import source_link
from filings.db import AsyncFilingsDatabase
from filings.graph.mentions import PREDICATES
from filings.graph.mentions_store import REASONS
from filings.refresh import refresh_companies

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/admin/graph-review", tags=["admin"])

filings_db: Optional[AsyncFilingsDatabase] = None


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    global filings_db
    filings_db = db


class ReviewMention(BaseModel):
    id: int
    #: What makes the mention the same mention across runs.
    mention_key: str
    #: competes_with, benchmarks_against or engaged_in.
    predicate: str
    #: The company's segment the mention is about; "" for the company.
    subject: str
    #: The name as printed, or an activity's key.
    object: str
    ticker: str
    #: The market the two compete in, where the reader gave one.
    detail: str
    source_url: str
    source_link: str
    document_type: str
    published_date: str
    fiscal_year: Optional[int]
    quote: str
    method: str
    status: str
    #: "reader" or the rule that decided; None while proposed.
    decided_by: Optional[str] = None
    reason: str = ""


class Decision(BaseModel):
    ids: List[int]
    #: "proposed" reopens a mention by removing its decision.
    status: Literal["accepted", "rejected", "proposed"]
    #: Why a mention is rejected: one of ``mentions_store.REASONS``, or blank.
    reason: str = ""


class DecisionResult(BaseModel):
    updated: int


class ApplyResult(BaseModel):
    rows: dict[str, int]


async def _company_id(ticker: str) -> int:
    if filings_db is None:
        raise HTTPException(status_code=500, detail="Database not available")
    company = await filings_db.companies.get_company_by_ticker(ticker.upper())
    if company is None:
        raise HTTPException(status_code=404, detail=f"Company {ticker} not found")
    return int(company.id)


@router.get("/", response_model=List[ReviewMention])
async def list_mentions(
    ticker: str = Query(..., description="Company ticker symbol"),
    status: Literal["proposed", "accepted", "rejected", "all"] = Query(
        "proposed", description="A decision status, or all of them"
    ),
    predicate: Optional[str] = Query(None, description="One predicate"),
) -> List[ReviewMention]:
    company_id = await _company_id(ticker)
    assert filings_db is not None
    if predicate and predicate not in PREDICATES:
        raise HTTPException(
            status_code=422, detail=f"predicate must be one of {', '.join(PREDICATES)}"
        )
    rows = await filings_db.relationship_review.mentions(
        company_id, None if status == "all" else status, predicate
    )
    return [
        ReviewMention(
            **{
                **r,
                "published_date": r["published_date"].isoformat(),
                "source_link": source_link(r["source_url"], r["quote"]),
            }
        )
        for r in rows
    ]


@router.post("/decide", response_model=DecisionResult)
async def decide(
    decision: Decision, ticker: str = Query(..., description="Company ticker symbol")
) -> DecisionResult:
    company_id = await _company_id(ticker)
    assert filings_db is not None
    if decision.reason and decision.reason not in REASONS:
        raise HTTPException(
            status_code=422, detail=f"reason must be one of {', '.join(REASONS)}"
        )
    updated = await filings_db.relationship_review.decide(
        company_id,
        decision.ids,
        decision.status,
        decided_by="reader",
        reason=decision.reason if decision.status == "rejected" else "",
    )
    return DecisionResult(updated=updated)


@router.post("/apply", response_model=ApplyResult)
async def apply(
    ticker: str = Query(..., description="Company ticker symbol"),
) -> ApplyResult:
    """Rebuild the company's graph from its decided mentions."""
    company_id = await _company_id(ticker)
    assert filings_db is not None
    report = await refresh_companies(
        [company_id], database_url=filings_db.database_url, stages=["graph"], jobs=1
    )
    if report.failures:
        # The graph tables keep the rows they had: the decisions are not shown.
        raise HTTPException(
            status_code=500,
            detail="; ".join(str(failure) for failure in report.failures),
        )
    return ApplyResult(rows={r.stage: r.rows for r in report.results})
