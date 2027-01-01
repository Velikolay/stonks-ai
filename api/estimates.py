"""Analyst consensus endpoints (docs/estimates.md, section 13).

``GET /estimates/`` gives a listing's consensus as it stood on a day (the
last day stored, by default): for each fiscal quarter and year not yet
reported that day, its latest snapshot, with the range, the analysts, the
day it stood from and where it was read. ``GET /estimates/history`` gives
how one period's consensus moved, snapshot by snapshot, up to the day its
results came out and after, and a quarter's actual. ``GET
/estimates/surprises`` gives each quarter's final consensus against the
provider's actual, and which of the company's EPS series that actual
follows (``basis``). Per-share figures are on today's share count.
A ticker with no estimates of its own (GOOG) is served its company's first
listing that has some; ``ticker`` says which, ``requested`` what was
asked.

``GET /admin/estimates/status`` (:data:`admin_router`) gives every priced
listing's series as the last run left it, for watching the schedule.
"""

from __future__ import annotations

from datetime import date, datetime
from decimal import Decimal
from typing import Any, Dict, List, Literal, Mapping, Optional, Union

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from filings.db import AsyncFilingsDatabase
from filings.db.estimates import OK, Listed
from filings.market.estimates.site_archive import SITES
from filings.market.prices.ingest import resolve_listings
from filings.models.estimates import (
    EPS_GROWTH_LONG_TERM,
    METRICS,
    PERIODS,
    STALE_DAYS,
)

router = APIRouter(prefix="/estimates", tags=["estimates"])
admin_router = APIRouter(prefix="/admin/estimates", tags=["admin"])

filings_db: Optional[AsyncFilingsDatabase] = None

#: A priced listing no run has asked yet.
MISSING = "missing"

Metric = Literal["eps", "revenue", "eps_growth_long_term"]


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    global filings_db
    filings_db = db


def _database() -> AsyncFilingsDatabase:
    if not filings_db:
        raise HTTPException(status_code=500, detail="Database not available")
    return filings_db


class Estimate(BaseModel):
    metric: str
    #: quarter, year, or long_term (a growth rate over the years ahead).
    period: str
    #: The fiscal quarter (1-4) or year (0); none for a long-term rate.
    fiscal_year: Optional[int]
    fiscal_quarter: Optional[int]
    #: The period's end by the company's calendar, and the provider's date
    #: for it (a month end).
    period_end: Optional[str]
    provider_period_end: Optional[str]
    #: On today's share count where per share; a rate as a fraction (0.12).
    mean: float
    low: Optional[float]
    high: Optional[float]
    analysts: Optional[int]
    #: The provider's figure for the period a year before.
    year_ago: Optional[float]
    currency: Optional[str]
    #: The first and last day the consensus stood at these figures.
    as_of: str
    seen_through: str
    #: provider (the live response), trend (the provider's record of an
    #: earlier day's mean), history or archive.
    origin: str
    source: str
    #: What the provider's per-share figures were multiplied by.
    split_factor: float
    #: The day the period's results came out, where they have.
    reported_on: Optional[str]
    source_url: Optional[str] = None
    quote: Optional[str] = None


class Consensus(BaseModel):
    ticker: str
    requested: str
    company_id: int
    #: The day the consensus stood on.
    as_of: Optional[str]
    next_earnings: Optional[str]
    #: Whether the provider's next earnings date is its own estimate.
    next_earnings_estimated: Optional[bool]
    estimates: List[Estimate]


class History(BaseModel):
    ticker: str
    requested: str
    company_id: int
    metric: str
    fiscal_year: Optional[int]
    fiscal_quarter: Optional[int]
    period_end: Optional[str]
    reported_on: Optional[str]
    snapshots: List[Estimate]
    #: A quarter's final consensus and actual, as ``/estimates/surprises``
    #: gives them.
    surprise: Optional[Surprise] = None


class Surprise(BaseModel):
    fiscal_year: int
    fiscal_quarter: int
    #: The quarter's end by the company's calendar.
    period_end: Optional[str]
    reported_on: Optional[str]
    metric: str
    #: The provider's final consensus and its actual, the street's figure,
    #: on today's share count.
    estimate: Optional[float]
    actual: Optional[float]
    surprise: Optional[float]
    #: The surprise over the consensus, as a fraction (0.06).
    surprise_pct: Optional[float]
    currency: Optional[str]
    #: provider (a live response) or history (the provider's record).
    origin: str
    source: str
    split_factor: float
    #: The company's own diluted EPS for the quarter, as first printed, on
    #: today's share count: GAAP and non-GAAP.
    eps_diluted: Optional[float]
    non_gaap_eps_diluted: Optional[float]
    #: Which of the two the actual follows: gaap, adjusted or unknown;
    #: none where the company prints neither in the actual's currency.
    basis: Optional[str]
    #: The day the provider's figures were read.
    as_of: str


class Surprises(BaseModel):
    ticker: str
    requested: str
    company_id: int
    quarters: List[Surprise]


History.model_rebuild()


def _iso(value: Optional[Union[date, datetime]]) -> Optional[str]:
    return value.isoformat() if value is not None else None


def _float(value: Optional[Decimal]) -> Optional[float]:
    return float(value) if value is not None else None


def _estimate(row: Mapping[str, Any]) -> Estimate:
    return Estimate(
        metric=row["metric"],
        period=row["period"],
        fiscal_year=row["fiscal_year"],
        fiscal_quarter=row["fiscal_quarter"],
        period_end=_iso(row["period_end"]),
        provider_period_end=_iso(row["provider_period_end"]),
        mean=float(row["mean"]),
        low=_float(row["low"]),
        high=_float(row["high"]),
        analysts=row["analysts"],
        year_ago=_float(row["year_ago"]),
        currency=row["currency"],
        as_of=row["as_of"].isoformat(),
        seen_through=row["seen_through"].isoformat(),
        origin=row["origin"],
        source=row["source"],
        split_factor=row["split_factor"],
        reported_on=_iso(row["reported_on"]),
        source_url=row["source_url"],
        quote=row["quote"],
    )


def _surprise(row: Mapping[str, Any]) -> Surprise:
    return Surprise(
        fiscal_year=row["fiscal_year"],
        fiscal_quarter=row["fiscal_quarter"],
        period_end=_iso(row["period_end"]),
        reported_on=_iso(row["reported_on"]),
        metric=row["metric"],
        estimate=_float(row["estimate"]),
        actual=_float(row["actual"]),
        surprise=_float(row["surprise"]),
        surprise_pct=row["surprise_pct"],
        currency=row["currency"],
        origin=row["origin"],
        source=row["source"],
        split_factor=row["split_factor"],
        eps_diluted=_float(row["eps_diluted"]),
        non_gaap_eps_diluted=_float(row["non_gaap_eps_diluted"]),
        basis=row["basis"],
        as_of=row["as_of"].isoformat(),
    )


def _order(estimate: Estimate) -> tuple:
    return (
        METRICS.index(estimate.metric) if estimate.metric in METRICS else 99,
        PERIODS.index(estimate.period) if estimate.period in PERIODS else 99,
        estimate.fiscal_year or 0,
        estimate.fiscal_quarter or 0,
    )


async def _listing(ticker: str) -> Listed:
    listing = await _database().estimates.listing_of(ticker)
    if listing is None:
        raise HTTPException(status_code=404, detail=f"No estimates for {ticker}")
    return listing


@router.get("/", response_model=Consensus)
async def get_consensus(
    ticker: str = Query(..., description="Ticker symbol, e.g. AAPL"),
    as_of: Optional[date] = Query(
        None,
        description=(
            "The day to read the consensus as of; the last day stored by " "default"
        ),
    ),
) -> Consensus:
    """Each fiscal quarter and year not yet reported on the day, at its
    latest snapshot seen within the last 120 days, and the long-term
    growth rate where the provider gives one."""
    estimates = _database().estimates
    listing = await _listing(ticker)
    series = [
        s
        for s in await estimates.all_series()
        if s.ticker_id == listing.ticker_id and s.source not in SITES
    ]
    day = as_of or max(
        (s.last_as_of for s in series if s.last_as_of is not None), default=None
    )
    rows = await estimates.consensus(listing.ticker_id, day) if day else []
    latest = max(series, key=lambda s: s.last_as_of or date.min, default=None)
    return Consensus(
        ticker=listing.ticker,
        requested=ticker,
        company_id=listing.company_id,
        as_of=_iso(day),
        next_earnings=_iso(latest.next_earnings) if latest else None,
        next_earnings_estimated=latest.next_earnings_estimated if latest else None,
        estimates=sorted((_estimate(r) for r in rows), key=_order),
    )


@router.get("/history", response_model=History)
async def get_history(
    ticker: str = Query(..., description="Ticker symbol, e.g. AAPL"),
    metric: Metric = Query("eps"),
    fiscal_year: Optional[int] = Query(None, description="The period's fiscal year"),
    fiscal_quarter: Optional[int] = Query(
        None, ge=0, le=4, description="1-4 for a quarter, 0 for the year"
    ),
) -> History:
    """Every snapshot of one period's consensus, by day. A long-term
    growth rate takes no fiscal year or quarter; every other metric needs
    both."""
    long_term = metric == EPS_GROWTH_LONG_TERM
    if long_term and (fiscal_year is not None or fiscal_quarter is not None):
        raise HTTPException(
            status_code=400, detail=f"{metric} has no fiscal year or quarter"
        )
    if not long_term and (fiscal_year is None or fiscal_quarter is None):
        raise HTTPException(
            status_code=400, detail=f"{metric} needs fiscal_year and fiscal_quarter"
        )
    listing = await _listing(ticker)
    estimates = _database().estimates
    rows = await estimates.history(
        listing.ticker_id, metric, fiscal_year, fiscal_quarter
    )
    snapshots = [_estimate(r) for r in rows]
    last = rows[-1] if rows else None
    surprise = None
    if fiscal_quarter and fiscal_year is not None:
        found = [
            r
            for r in await estimates.surprises(
                listing.ticker_id, fiscal_year, fiscal_quarter
            )
            if r["metric"] == metric
        ]
        surprise = _surprise(found[0]) if found else None
    return History(
        ticker=listing.ticker,
        requested=ticker,
        company_id=listing.company_id,
        metric=metric,
        fiscal_year=fiscal_year,
        fiscal_quarter=fiscal_quarter,
        period_end=_iso(last["period_end"]) if last else None,
        reported_on=_iso(last["reported_on"]) if last else None,
        snapshots=snapshots,
        surprise=surprise,
    )


@router.get("/surprises", response_model=Surprises)
async def get_surprises(
    ticker: str = Query(..., description="Ticker symbol, e.g. AAPL"),
) -> Surprises:
    """Every quarter the provider reports an EPS actual or a final
    consensus for, oldest first."""
    listing = await _listing(ticker)
    rows = await _database().estimates.surprises(listing.ticker_id)
    return Surprises(
        ticker=listing.ticker,
        requested=ticker,
        company_id=listing.company_id,
        quarters=[_surprise(r) for r in rows],
    )


class SeriesStatus(BaseModel):
    ticker: str
    company_id: int
    #: ``ok``, ``failed``, or ``missing`` where never asked.
    status: str
    source: Optional[str] = None
    symbol: Optional[str] = None
    first_as_of: Optional[str] = None
    last_as_of: Optional[str] = None
    #: Days ``last_as_of`` is behind the newest of every provider series;
    #: none for another site's archived pages, which no daily run asks.
    behind_days: Optional[int] = None
    next_earnings: Optional[str] = None
    #: When a fetch last changed a row.
    fetched_at: Optional[str] = None
    #: When the listing was last asked of its provider.
    checked_at: Optional[str] = None
    error: Optional[str] = None


class DueListing(BaseModel):
    """A listing the agent tier should read public pages for
    (``make estimates-due``, docs/estimates.md section 11)."""

    company_id: int
    ticker: str
    #: Why, ``; `` between: never read, read before the last results, read
    #: over 100 days ago, provider failing for 3 days.
    reasons: str
    #: The fiscal years the provider names on its last day, and those the
    #: pages add past them.
    provider_years: Optional[str] = None
    far_years: Optional[str] = None
    has_long_term_rate: bool = False
    last_read: Optional[str] = None
    last_release: Optional[str] = None


class EstimatesStatus(BaseModel):
    #: The last time any listing was asked: when a run last went.
    checked_at: Optional[str]
    #: Listings by status.
    counts: Dict[str, int]
    #: Days a snapshot is read after the last day it was seen.
    stale_days: int
    series: List[SeriesStatus]
    #: The listings the agent tier should read pages for.
    due: List[DueListing] = []


@admin_router.get("/status", response_model=EstimatesStatus)
async def get_status() -> EstimatesStatus:
    """Every priced listing's estimates as the last run left them: how
    fresh they are, the error of a run that failed, and the listings the
    agent tier should read pages for."""
    database = _database()
    listings, _ = await resolve_listings(database.prices)
    stored = await database.estimates.all_series()
    newest = max(
        (s.last_as_of for s in stored if s.last_as_of and s.source not in SITES),
        default=None,
    )
    by_ticker: Dict[int, list] = {}
    for state in stored:
        by_ticker.setdefault(state.ticker_id, []).append(state)
    series = []
    for listing in listings:
        states = by_ticker.get(listing.ticker_id)
        if not states:
            series.append(
                SeriesStatus(
                    ticker=listing.ticker,
                    company_id=listing.company_id,
                    status=MISSING,
                )
            )
            continue
        for state in states:
            series.append(
                SeriesStatus(
                    ticker=listing.ticker,
                    company_id=listing.company_id,
                    status=state.status,
                    source=state.source,
                    symbol=state.symbol,
                    first_as_of=_iso(state.first_as_of),
                    last_as_of=_iso(state.last_as_of),
                    behind_days=(
                        (newest - state.last_as_of).days
                        if newest and state.last_as_of and state.source not in SITES
                        else None
                    ),
                    next_earnings=_iso(state.next_earnings),
                    fetched_at=_iso(state.fetched_at),
                    checked_at=_iso(state.checked_at),
                    error=state.error,
                )
            )
    counts: Dict[str, int] = {OK: 0}
    for row in series:
        counts[row.status] = counts.get(row.status, 0) + 1
    checked = [s.checked_at for s in stored if s.source not in SITES]
    due = [
        DueListing(
            company_id=r["company_id"],
            ticker=r["ticker"],
            reasons=r["reasons"],
            provider_years=r["provider_years"],
            far_years=r["far_years"],
            has_long_term_rate=bool(r["has_long_term_rate"]),
            last_read=_iso(r["last_read"]),
            last_release=_iso(r["last_release"]),
        )
        for r in await database.estimates.due()
    ]
    return EstimatesStatus(
        checked_at=_iso(max(checked)) if checked else None,
        counts=counts,
        stale_days=STALE_DAYS,
        series=series,
        due=due,
    )
