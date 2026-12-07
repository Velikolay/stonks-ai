"""KPI endpoints: operating KPIs, non-GAAP measures and guidance.

``GET /kpis`` returns one series per KPI and cut in the shape ``/financials``
uses, and every value carries its source: the document's URL, the text that
prints the value, and ``source_link``, the URL with a text fragment that
scrolls a browser to that text. A calculated value's quote spells out the
arithmetic with each component's URL.
"""

from __future__ import annotations

import logging
import re
from datetime import date
from decimal import Decimal
from typing import Any, Dict, List, Optional
from urllib.parse import quote

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from filings.db import AsyncFilingsDatabase

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/kpis", tags=["kpis"])

filings_db: Optional[AsyncFilingsDatabase] = None

#: ``half_yearly`` holds the KPIs a company publishes twice a year; they have
#: no quarterly rows.
GRANULARITIES = ("quarterly", "half_yearly", "yearly")

#: Words of a quote put in a text fragment; enough to be unique on a page.
_FRAGMENT_WORDS = 12


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    global filings_db
    filings_db = db


def source_link(url: str, source_quote: str) -> str:
    """``url`` with a text fragment for the start of the quoted text.

    A table quote is "row label | column header | printed value": the row
    label is the text to find. A calculated quote (it starts with "=") names
    its components' URLs itself, so the link is the plain URL. Browsers
    without text-fragment support, and PDFs, ignore the fragment.
    """
    if not source_quote or source_quote.startswith("=") or "#" in url:
        return url
    text = source_quote.split(" | ")[0].strip()
    if re.fullmatch(r"[a-z][\w-]*:\w+", text):
        # A tagged fact ("us-gaap:RevenueRemainingPerformanceObligation"):
        # the link is the filing's index, which prints no such text.
        return url
    words = re.findall(r"\S+", text)[:_FRAGMENT_WORDS]
    if not words:
        return url
    # A text fragment must percent-encode "-", "," and "&" as well; ``quote``
    # leaves "-" alone.
    encoded = quote(" ".join(words), safe="").replace("-", "%2D")
    return f"{url}#:~:text={encoded}"


#: A cell of an XBRL document: its row label is the concept.
#: A tagged fact or a filed line: the concept, maybe qualified ("less
#: noncontrolling interests"), then " | ".
_CONCEPT_CELL = re.compile(r"^[a-z][a-z0-9-]*:[A-Za-z0-9_]+(?: [^|]+)? \| ")


def source_kind(source_type: str, source_quote: str) -> str:
    """Where a value came from, read off the quote the pipeline writes for it:
    arithmetic for a calculated value, "row label | column header | printed
    value" for a table cell (the concept as row label for a tagged fact),
    the verbatim sentence for a figure read from prose."""
    if source_type == "calculated":
        return "calculated"
    if _CONCEPT_CELL.match(source_quote):
        return "xbrl"
    return "table" if " | " in source_quote else "prose"


class KpiValue(BaseModel):
    value: float
    period_end: Optional[str]
    fiscal_year: int
    fiscal_quarter: Optional[int] = None
    #: 1 or 2 on a half-yearly value: the first or second half of the year.
    fiscal_half: Optional[int] = None
    source_type: str
    #: xbrl, table, prose or calculated: the layer to look at first when the
    #: value is wrong.
    source_kind: str
    source_url: str
    source_quote: str
    source_link: str


class KpiSeries(BaseModel):
    kpi: str
    label: str
    category: str
    unit: str
    #: flow, stock, rate or average: a flow sums over periods, the rest do not.
    aggregation: Optional[str] = None
    axis: str
    member: str
    values: List[KpiValue]


class GuidanceIssue(BaseModel):
    kpi: str
    label: str
    unit: str
    axis: str
    member: str
    fiscal_year: int
    fiscal_quarter: Optional[int]
    issued_date: str
    low: Optional[float]
    high: Optional[float]
    point: Optional[float]
    actual: Optional[float]
    is_latest: bool
    #: "table" for a forecast column a table printed, "extracted" for a
    #: figure read from prose.
    source: Optional[str]
    source_url: str
    source_quote: str
    source_link: str
    #: The KPI's catalog category and aggregation, so a KPI with guidance
    #: and no reported values can be drawn in its section.
    category: Optional[str] = None
    aggregation: Optional[str] = None


def _float(value: Optional[Decimal]) -> Optional[float]:
    return float(value) if value is not None else None


def _iso(day: Optional[date]) -> Optional[str]:
    return day.isoformat() if day else None


async def _company_id(ticker: str) -> int:
    if not filings_db:
        raise HTTPException(status_code=500, detail="Database not available")
    company = await filings_db.companies.get_company_by_ticker(ticker)
    if not company:
        raise HTTPException(status_code=404, detail=f"Company {ticker} not found")
    return company.id


@router.get("/", response_model=List[KpiSeries])
async def get_kpis(
    ticker: str = Query(..., description="Company ticker symbol"),
    granularity: str = Query(..., description="quarterly, half_yearly or yearly"),
    kpi: Optional[str] = Query(None, description="One KPI key"),
    fiscal_year_start: Optional[int] = Query(None),
    fiscal_year_end: Optional[int] = Query(None),
    include_anchors: bool = Query(
        False, description="Also return the GAAP anchors (revenue, net income)"
    ),
) -> List[KpiSeries]:
    if granularity not in GRANULARITIES:
        raise HTTPException(
            status_code=400, detail=f"granularity must be one of {GRANULARITIES}"
        )
    company_id = await _company_id(ticker)
    assert filings_db is not None
    rows = await filings_db.kpis.get_kpis(
        company_id,
        granularity,
        kpi=kpi,
        fiscal_year_start=fiscal_year_start,
        fiscal_year_end=fiscal_year_end,
        include_anchors=include_anchors,
    )
    series: Dict[tuple, Dict[str, Any]] = {}
    for r in rows:
        key = (r["kpi"], r["axis"], r["member"])
        group = series.setdefault(
            key,
            {
                "kpi": r["kpi"],
                "label": r["label"],
                "category": r["category"],
                "unit": r["unit"],
                "aggregation": r.get("aggregation"),
                "axis": r["axis"],
                "member": r["member"],
                "values": [],
            },
        )
        group["values"].append(
            KpiValue(
                value=float(r["value"]),
                period_end=_iso(r["period_end"]),
                fiscal_year=r["fiscal_year"],
                fiscal_quarter=r.get("fiscal_quarter"),
                fiscal_half=r.get("fiscal_half"),
                source_type=r["source_type"],
                source_kind=source_kind(r["source_type"], r["source_quote"]),
                source_url=r["source_url"],
                source_quote=r["source_quote"],
                source_link=source_link(r["source_url"], r["source_quote"]),
            )
        )
    return [KpiSeries(**group) for group in series.values()]


class StockSplit(BaseModel):
    effective_date: str
    #: new_shares for old_shares: 7 for 1, or 1 for 10 in a reverse split.
    new_shares: int
    old_shares: int
    #: The fiscal period the split falls in; per-share figures from it on
    #: are on the new share count, those before it as first printed.
    fiscal_year: Optional[int]
    fiscal_quarter: Optional[int]
    source_url: str
    source_quote: str
    source_link: str


@router.get("/splits", response_model=List[StockSplit])
async def get_splits(
    ticker: str = Query(..., description="Company ticker symbol"),
) -> List[StockSplit]:
    """The company's stock splits, for marking per-share charts."""
    company_id = await _company_id(ticker)
    assert filings_db is not None
    return [
        StockSplit(
            effective_date=r["effective_date"].isoformat(),
            new_shares=r["new_shares"],
            old_shares=r["old_shares"],
            fiscal_year=r["fiscal_year"],
            fiscal_quarter=r["fiscal_quarter"],
            source_url=r["source_url"],
            source_quote=r["quote"],
            source_link=source_link(r["source_url"], r["quote"]),
        )
        for r in await filings_db.kpis.get_splits(company_id)
    ]


@router.get("/guidance", response_model=List[GuidanceIssue])
async def get_guidance(
    ticker: str = Query(..., description="Company ticker symbol"),
    kpi: Optional[str] = Query(None, description="One KPI key"),
) -> List[GuidanceIssue]:
    company_id = await _company_id(ticker)
    assert filings_db is not None
    rows = await filings_db.kpis.get_guidance(company_id, kpi=kpi)
    return [
        GuidanceIssue(
            kpi=r["kpi"],
            label=r["label"],
            unit=r["unit"],
            axis=r["axis"],
            member=r["member"],
            fiscal_year=r["fiscal_year"],
            fiscal_quarter=r["fiscal_quarter"],
            issued_date=r["issued_date"].isoformat(),
            low=_float(r["low"]),
            high=_float(r["high"]),
            point=_float(r["point"]),
            actual=_float(r["actual"]),
            is_latest=r["is_latest"],
            source=r.get("source"),
            source_url=r["source_url"],
            source_quote=r["source_quote"],
            source_link=source_link(r["source_url"], r["source_quote"]),
            category=r.get("category"),
            aggregation=r.get("aggregation"),
        )
        for r in rows
    ]
