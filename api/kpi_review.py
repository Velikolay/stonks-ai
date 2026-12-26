"""Review of KPI facts the model proposed: list them, accept or reject them,
and apply the decisions to the KPI tables.

The facts are ``raw.kpi_prose_facts``, never edited; a decision is a row of
``review.kpi_fact_decisions`` marked ``reader``, with the reason for a
rejection (:mod:`filings.kpis.facts_store`). Applying refreshes the
company's KPI stages so accepted facts show. Data issues are reported
through :mod:`api.issues`.
"""

from __future__ import annotations

import logging
from typing import Any, List, Literal, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from api.sources import source_link
from filings.db import AsyncFilingsDatabase
from filings.kpis.facts_store import REASONS
from filings.refresh import refresh_companies

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/admin/kpi-review", tags=["admin"])

filings_db: Optional[AsyncFilingsDatabase] = None


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    global filings_db
    filings_db = db


class ReviewFact(BaseModel):
    id: int
    #: What makes the fact the same fact across runs; an issue's source_ref.
    fact_key: str
    kpi: str
    axis: str = ""
    member: str = ""
    label: Optional[str]
    unit: Optional[str]
    category: Optional[str] = None
    aggregation: Optional[str] = None
    #: The KPI page's section and place in it, as ``GET /kpis`` gives them.
    group: Optional[str] = None
    display_order: Optional[int] = None
    kind: str
    fiscal_year: int
    fiscal_quarter: Optional[int]
    period_months: Optional[int]
    value: Optional[float]
    low: Optional[float]
    high: Optional[float]
    issued_date: str
    document_type: Optional[str]
    source_url: str
    source_link: str
    quote: str
    status: str
    #: "reader" or the rule that decided; None while proposed.
    decided_by: Optional[str] = None
    reason: Optional[str] = None
    decided_at: Optional[str] = None
    method: Optional[str]


class Decision(BaseModel):
    ids: List[int]
    #: "proposed" reopens a fact by removing its decision.
    status: Literal["accepted", "rejected", "proposed"]
    #: Why a fact is rejected: one of ``facts_store.REASONS``, or blank.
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


def _float(value: Any) -> Optional[float]:
    return None if value is None else float(value)


@router.get("/", response_model=List[ReviewFact])
async def list_facts(
    ticker: str = Query(..., description="Company ticker symbol"),
    status: Literal["proposed", "accepted", "rejected", "all"] = Query(
        "proposed", description="A decision status, or all of them"
    ),
    kind: Optional[str] = Query(None, description="actual or guidance"),
    kpi: Optional[str] = Query(None),
) -> List[ReviewFact]:
    company_id = await _company_id(ticker)
    assert filings_db is not None
    rows = await filings_db.kpi_review.facts(
        company_id, None if status == "all" else status, kind, kpi
    )
    return [
        ReviewFact(
            **{
                **r,
                "group": r.get("kpi_group"),
                "axis": r.get("axis") or "",
                "member": r.get("member") or "",
                "value": _float(r["value"]),
                "low": _float(r["low"]),
                "high": _float(r["high"]),
                "issued_date": r["issued_date"].isoformat(),
                "decided_at": (
                    r["decided_at"].isoformat() if r.get("decided_at") else None
                ),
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
    updated = await filings_db.kpi_review.decide(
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
    """Rebuild the company's KPI tables from its decided facts."""
    company_id = await _company_id(ticker)
    assert filings_db is not None
    # The app's own database, not whatever DATABASE_URL the process holds.
    # One company: one connection, not a pool sized for four.
    report = await refresh_companies(
        [company_id], database_url=filings_db.database_url, stages=["kpi"], jobs=1
    )
    # The ratios follow the KPIs and run in the same refresh, but are written
    # apart: their failure leaves the KPI tables rebuilt and the decisions
    # shown, so only a KPI (or loading) failure fails the request.
    failed = [f for f in report.failures if f.group in ("financials", "kpi")]
    if failed:
        # The KPI tables keep the rows they had: the decisions are not shown.
        raise HTTPException(
            status_code=500,
            detail="; ".join(str(failure) for failure in failed),
        )
    for failure in report.failures:
        logger.error("KPI apply for %s: %s", ticker, failure)
    return ApplyResult(rows={r.stage: r.rows for r in report.results})
