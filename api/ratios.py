"""Ratio endpoints: the catalog and the period ratios (docs/ratios.md,
section 9).

``GET /ratios/catalog`` lists every ratio the refresh computes, so the UI
holds no list of its own. ``GET /ratios/periods`` returns one series per
ratio on the fiscal keys ``/kpis`` and ``/financials`` use; with
``components=true`` each value carries the two figures it divides and every
input row it was computed from, with that row's source, so a reader can
follow any ratio to the documents. The daily market ratios come with phase
5.
"""

from __future__ import annotations

import logging
from datetime import date
from decimal import Decimal
from typing import Any, Dict, List, Literal, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from api.sources import source_link
from filings.db import AsyncFilingsDatabase
from filings.ratios.catalog import (
    EXPRESSIONS,
    INPUTS,
    RATIO_LIST,
    RATIOS,
    Ratio,
    ratio_inputs_of,
)
from filings.ratios.formulas import GRANULARITIES, references

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/ratios", tags=["ratios"])

filings_db: Optional[AsyncFilingsDatabase] = None

#: A CAGR reads the year five years before the first one asked for.
_YEARS_BACK = 5

#: The kind of layer an input's source is, as ``source_link`` reads it: a
#: statement line links to its filing, a calculated figure names its parts.
_LINK_KIND = {"statement": "xbrl", "calculated": "calculated"}


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    global filings_db
    filings_db = db


class RatioDefinition(BaseModel):
    key: str
    label: str
    category: str
    #: ``period``: per fiscal period from fundamentals; ``market`` ratios
    #: (a price over a base) come with phase 5.
    family: str
    #: percent (45.3 is 45.3%), multiple, days, currency (an amount in the
    #: company's reporting currency), or per_share (an amount per share in
    #: it, on today's share count).
    unit: str
    granularities: List[str]
    formula: str
    inputs: List[str]
    display_order: int
    description: str


class RatioInput(BaseModel):
    """One input row a value was computed from."""

    input: str
    label: str
    granularity: str
    fiscal_year: int
    fiscal_quarter: int
    period_end: Optional[str]
    #: On the basis asked for; null where the row has none there.
    value: Optional[float]
    currency: Optional[str]
    #: statement, kpi or calculated, on the basis asked for.
    source: Optional[str]
    source_url: Optional[str]
    source_quote: Optional[str]
    source_link: Optional[str]
    #: The row stands in for a figure the company does not print: shares
    #: outstanding read from the weighted average count.
    approximate: bool = False


class RatioValue(BaseModel):
    fiscal_year: int
    #: 1-4 for a quarter or a trailing twelve months (its last quarter), 0
    #: for a year.
    fiscal_quarter: int
    period_end: Optional[str]
    #: On the basis asked for: as the statement tables show the inputs
    #: (restated), or as first printed (original).
    value: float
    #: From the inputs as first printed; null where one was printed only as
    #: a later filing's comparative.
    original_value: Optional[float]
    #: The currency of an amount (free cash flow) or of one per share, else
    #: null.
    currency: Optional[str] = None
    #: An input it reads stands in for a figure the company does not print
    #: (shares outstanding from the weighted average count).
    approximate: bool = False
    #: With ``components=true``: the two figures divided, on the basis
    #: asked for (a growth rate's are the span and the span a year before;
    #: an amount has no denominator), and the input rows read.
    numerator: Optional[float] = None
    denominator: Optional[float] = None
    inputs: Optional[List[RatioInput]] = None


class RatioSeries(BaseModel):
    ratio: str
    label: str
    category: str
    unit: str
    granularity: str
    basis: str
    values: List[RatioValue]


def _float(value: Optional[Decimal]) -> Optional[float]:
    return float(value) if value is not None else None


def _iso(day: Optional[date]) -> Optional[str]:
    return day.isoformat() if day else None


def _definition(ratio: Ratio, order: int) -> RatioDefinition:
    return RatioDefinition(
        key=ratio.key,
        label=ratio.label,
        category=ratio.category,
        family=ratio.family,
        unit=ratio.unit,
        granularities=list(ratio.granularities),
        formula=ratio.formula,
        inputs=list(ratio_inputs_of(ratio)),
        display_order=order,
        description=ratio.description,
    )


@router.get("/catalog", response_model=List[RatioDefinition])
async def get_catalog() -> List[RatioDefinition]:
    return [_definition(r, n) for n, r in enumerate(RATIO_LIST, start=1)]


async def _company_id(ticker: str) -> int:
    if not filings_db:
        raise HTTPException(status_code=500, detail="Database not available")
    company = await filings_db.companies.get_company_by_ticker(ticker)
    if not company:
        raise HTTPException(status_code=404, detail=f"Company {ticker} not found")
    return company.id


def _asked(ratios: Optional[str], granularity: str) -> list[Ratio]:
    """The ratios asked for, in catalog order: every one the granularity
    has when none is named."""
    if not ratios:
        return [r for r in RATIO_LIST if granularity in r.granularities]
    keys = [k.strip() for k in ratios.split(",") if k.strip()]
    unknown = [k for k in keys if k not in RATIOS]
    if unknown:
        raise HTTPException(
            status_code=422, detail=f"Unknown ratio(s): {', '.join(unknown)}"
        )
    wrong = [k for k in keys if granularity not in RATIOS[k].granularities]
    if wrong:
        raise HTTPException(
            status_code=422,
            detail=f"Not computed {granularity}: "
            + ", ".join(f"{k} ({', '.join(RATIOS[k].granularities)})" for k in wrong),
        )
    return [r for r in RATIO_LIST if r.key in set(keys)]


def _input(row: Dict[str, Any], original: bool) -> RatioInput:
    value = row["original_value"] if original else row["value"]
    source = row["original_source"] if original else row["source"]
    url, quote = row["source_url"], row["source_quote"]
    return RatioInput(
        input=row["input"],
        label=INPUTS[row["input"]].label,
        granularity=row["granularity"],
        fiscal_year=row["fiscal_year"],
        fiscal_quarter=row["fiscal_quarter"],
        period_end=_iso(row["period_end"]),
        value=_float(value),
        currency=row["currency"],
        source=source,
        source_url=url,
        source_quote=quote,
        source_link=(
            source_link(url, quote or "", _LINK_KIND.get(source or "")) if url else None
        ),
        approximate=bool(row.get("approximate")),
    )


@router.get("/periods", response_model=List[RatioSeries])
async def get_period_ratios(
    ticker: str = Query(..., description="Company ticker symbol"),
    granularity: Literal["quarterly", "ttm", "yearly"] = Query(
        ..., description="quarterly, ttm (trailing twelve months) or yearly"
    ),
    ratios: Optional[str] = Query(
        None, description="Comma-separated ratio keys; every one by default"
    ),
    fiscal_year_start: Optional[int] = Query(None),
    fiscal_year_end: Optional[int] = Query(None),
    basis: Literal["restated", "original"] = Query(
        "restated",
        description="restated: the inputs as the statement tables show them; "
        "original: as first printed",
    ),
    components: bool = Query(
        False, description="Each value's numerator, denominator and inputs"
    ),
) -> List[RatioSeries]:
    assert granularity in GRANULARITIES
    asked = _asked(ratios, granularity)
    company_id = await _company_id(ticker)
    assert filings_db is not None
    rows = await filings_db.ratios.get_period_ratios(
        company_id,
        granularity,
        [r.key for r in asked],
        fiscal_year_start=fiscal_year_start,
        fiscal_year_end=fiscal_year_end,
    )
    original = basis == "original"
    inputs: Dict[tuple, Dict[str, Any]] = {}
    if components and rows:
        keys = sorted({i for r in asked for i in ratio_inputs_of(r)})
        found = await filings_db.ratios.get_inputs(
            company_id,
            keys,
            fiscal_year_start=(
                fiscal_year_start - _YEARS_BACK
                if fiscal_year_start is not None
                else None
            ),
            fiscal_year_end=fiscal_year_end,
        )
        inputs = {
            (r["input"], r["granularity"], r["fiscal_year"], r["fiscal_quarter"]): r
            for r in found
        }
    series: Dict[str, RatioSeries] = {
        r.key: RatioSeries(
            ratio=r.key,
            label=r.label,
            category=r.category,
            unit=r.unit,
            granularity=granularity,
            basis=basis,
            values=[],
        )
        for r in asked
    }
    for row in rows:
        value = row["original_value"] if original else row["value"]
        if value is None:
            continue
        point = RatioValue(
            fiscal_year=row["fiscal_year"],
            fiscal_quarter=row["fiscal_quarter"],
            period_end=_iso(row["period_end"]),
            value=value,
            original_value=row["original_value"],
            currency=row["currency"],
            approximate=bool(row.get("approximate")),
        )
        if components:
            prefix = "original_" if original else ""
            point.numerator = _float(row[f"{prefix}numerator"])
            point.denominator = _float(row[f"{prefix}denominator"])
            period = (granularity, row["fiscal_year"], row["fiscal_quarter"])
            point.inputs = [
                _input(inputs[ref], original)
                for ref in references(
                    RATIOS[row["ratio"]].expression, period, EXPRESSIONS
                )
                if ref in inputs
            ]
        series[row["ratio"]].values.append(point)
    return [s for s in series.values() if s.values]
