"""Daily prices for charts (docs/market-data.md, section 11).

``GET /prices`` gives a listing's bars over a preset range or any dates,
rolled up so a chart gets at most ``max_points``, on one of three bases:
split-adjusted (the default, on today's share count), total return (with
every dividend since reinvested) or as traded. ``GET /prices/latest``
gives the last close of several tickers. A ticker with no bars of its own
(GOOGM) is served its company's first listing that has some; ``ticker``
says which, ``requested`` what was asked.

The fiscal link: ``GET /prices/periods`` gives the prices of each closed
fiscal quarter or year, on the keys ``/kpis`` and ``/financials`` use, and
``GET /prices/events`` the dates a price chart marks: splits, dividends,
earnings releases and periodic filings, each in its fiscal quarter.

Every response carries an ``ETag``, and a repeat request that sends it
back gets a 304: ``/prices`` and ``/latest`` tag the listing's bars,
actions and factors, which they check before reading a bar; ``/periods``
and ``/events``, which the company's filings move too, tag what they serve.

``GET /admin/prices/status`` (:data:`admin_router`) gives every priced
listing's series as the last run left it, for watching the schedule.
"""

from __future__ import annotations

import hashlib
import json
import math
from datetime import date, datetime
from decimal import Decimal
from typing import Callable, Dict, List, Literal, Optional, Sequence, Union

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import BaseModel

from filings.db import AsyncFilingsDatabase
from filings.db.prices import OK, FilingEvent, PeriodPrice, PricedListing
from filings.fiscal_periods import ANNUAL_FORMS
from filings.market.prices import periods as fiscal
from filings.market.prices import sampling
from filings.market.prices.ingest import resolve_listings
from filings.models.prices import SPLIT, PriceAction

router = APIRouter(prefix="/prices", tags=["prices"])
admin_router = APIRouter(prefix="/admin/prices", tags=["admin"])

filings_db: Optional[AsyncFilingsDatabase] = None


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    global filings_db
    filings_db = db


#: How long a client may reuse a response without asking again.
MAX_AGE = 60
#: Significant digits an adjusted price keeps: the providers' own precision
#: is about seven, and a price as traded keeps every decimal it has.
SIGNIFICANT = 8
#: Tickers one ``/prices/latest`` request may ask for.
MAX_TICKERS = 100

Range = Literal["1w", "1m", "3m", "6m", "ytd", "1y", "5y", "all"]
Interval = Literal["auto", "1d", "1w", "1mo", "3mo", "1y"]
Adjustment = Literal["split", "total", "none"]
Fields = Literal["ohlcv", "close"]
Granularity = Literal["quarterly", "yearly"]
#: What ``/prices/events`` marks, in the order one day's events come in.
EVENT_KINDS = ("earnings", "filing", "split", "dividend")

_COLUMNS = {
    "ohlcv": ["date", "open", "high", "low", "close", "volume"],
    "close": ["date", "close"],
}


class PriceSeries(BaseModel):
    ticker: str
    requested: str
    company_id: int
    exchange: str
    currency: Optional[str]
    source: str
    #: The preset, or none where ``start`` or ``end`` replaced it.
    range: Optional[str]
    start: str
    end: str
    interval: str
    adjustment: str
    #: The close before ``start`` on the same basis: what the change over
    #: the window is measured from. None from the first bar on.
    previous_close: Optional[float]
    #: The last day whose bar is final; a bar after it is provisional.
    final_through: Optional[str]
    columns: List[str]
    #: One row per bar, in ``columns`` order, dated by its last trading day.
    bars: List[List[Union[str, float, int]]]


class LatestPrice(BaseModel):
    ticker: str
    requested: str
    company_id: int
    currency: Optional[str]
    date: str
    close: float
    previous_date: Optional[str]
    #: On the last bar's share count, so a split between them is no change.
    previous_close: Optional[float]
    change: Optional[float]
    change_percent: Optional[float]
    provisional: bool


class PeriodRow(BaseModel):
    fiscal_year: int
    #: None for a year.
    fiscal_quarter: Optional[int]
    period_start: str
    period_end: str
    #: The period's last trading day, whose close ``close`` is.
    close_date: str
    close: float
    average_close: float
    high: float
    low: float
    volume: int
    trading_days: int


class PeriodPrices(BaseModel):
    ticker: str
    requested: str
    company_id: int
    currency: Optional[str]
    granularity: str
    adjustment: str
    periods: List[PeriodRow]


class PriceEvent(BaseModel):
    date: str
    kind: str
    #: The fiscal period the event belongs to: the quarter a release or a
    #: 10-Q reports on (an annual report's year alone, with no quarter),
    #: the quarter an ex-date falls in.
    fiscal_year: Optional[int]
    fiscal_quarter: Optional[int]
    label: str
    form_type: Optional[str] = None
    new_shares: Optional[float] = None
    old_shares: Optional[float] = None
    #: A dividend per share as paid, in the listing's currency.
    amount: Optional[float] = None
    url: Optional[str] = None


class PriceEvents(BaseModel):
    ticker: str
    requested: str
    company_id: int
    currency: Optional[str]
    start: Optional[str]
    end: Optional[str]
    events: List[PriceEvent]


def _database() -> AsyncFilingsDatabase:
    if not filings_db:
        raise HTTPException(status_code=500, detail="Database not available")
    return filings_db


def price(value: float) -> float:
    """``value`` to :data:`SIGNIFICANT` digits, and at least two decimals."""
    if value == 0 or not math.isfinite(value):
        return value
    digits = math.floor(math.log10(abs(value))) + 1
    return round(value, max(2, SIGNIFICANT - digits))


def _etag(*parts: object) -> str:
    return '"' + hashlib.sha1("|".join(map(str, parts)).encode()).hexdigest() + '"'


def _not_modified(request: Request, etag: str) -> bool:
    header = request.headers.get("if-none-match")
    if not header:
        return False
    tags = [tag.strip() for tag in header.split(",")]
    return "*" in tags or any(tag.removeprefix("W/") == etag for tag in tags)


def _cached(response: Response, etag: str) -> None:
    response.headers["ETag"] = etag
    response.headers["Cache-Control"] = f"max-age={MAX_AGE}"


def _not_modified_response(etag: str) -> Response:
    response = Response(status_code=304)
    _cached(response, etag)
    return response


async def _listings(names: Sequence[str]) -> dict[str, PricedListing]:
    return await _database().prices.listings(names)


async def _listing(ticker: str) -> tuple[str, PricedListing]:
    requested = ticker.strip().upper()
    listing = (await _listings([requested])).get(requested)
    if listing is None:
        raise HTTPException(status_code=404, detail=f"No prices for {ticker}")
    return requested, listing


def _content_tag(model: BaseModel) -> str:
    body = json.dumps(model.model_dump(mode="json"), sort_keys=True)
    return _etag(body)


def _served(
    request: Request, response: Response, model: BaseModel
) -> Union[BaseModel, Response]:
    etag = _content_tag(model)
    if _not_modified(request, etag):
        return _not_modified_response(etag)
    _cached(response, etag)
    return model


@router.get("/", response_model=PriceSeries)
async def get_prices(
    request: Request,
    response: Response,
    ticker: str = Query(..., description="Ticker symbol, e.g. AAPL"),
    period: Range = Query("1y", alias="range", description="A preset window"),
    start: Optional[date] = Query(None, description="First day; replaces range"),
    end: Optional[date] = Query(None, description="Last day; replaces range"),
    interval: Interval = Query("auto", description="Bar length"),
    max_points: int = Query(sampling.MAX_POINTS, ge=50, le=5000),
    adjustment: Adjustment = Query("split", description="Price basis"),
    fields: Fields = Query("ohlcv", description="All of a bar, or its close"),
) -> Union[PriceSeries, Response]:
    """A listing's bars over a window, sampled for a chart."""
    requested, listing = await _listing(ticker)
    try:
        first, last = sampling.window(
            period, listing.first_bar_date, listing.last_bar_date, start, end
        )
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc)) from exc
    chosen = (
        sampling.interval_for(first, last, max_points)
        if interval == sampling.AUTO
        else interval
    )
    etag = _etag(listing.version, requested, first, last, chosen, adjustment, fields)
    if _not_modified(request, etag):
        return _not_modified_response(etag)

    prices = _database().prices
    bars = await prices.bars(
        listing.ticker_id, first, last, sampling.UNIT_OF[chosen], adjustment
    )
    previous = await prices.previous_close(listing.ticker_id, first, adjustment)
    if fields == "close":
        rows: List[List[Union[str, float, int]]] = [
            [b.day.isoformat(), price(b.close)] for b in bars
        ]
    else:
        rows = [
            [
                b.day.isoformat(),
                price(b.open),
                price(b.high),
                price(b.low),
                price(b.close),
                b.volume,
            ]
            for b in bars
        ]
    _cached(response, etag)
    return PriceSeries(
        ticker=listing.ticker,
        requested=requested,
        company_id=listing.company_id,
        exchange=listing.exchange,
        currency=listing.currency,
        source=listing.source,
        range=None if start is not None or end is not None else period,
        start=first.isoformat(),
        end=last.isoformat(),
        interval=chosen,
        adjustment=adjustment,
        previous_close=None if previous is None else price(previous),
        final_through=(
            listing.final_through.isoformat() if listing.final_through else None
        ),
        columns=_COLUMNS[fields],
        bars=rows,
    )


@router.get("/latest", response_model=List[LatestPrice])
async def get_latest(
    request: Request,
    response: Response,
    tickers: str = Query(..., description="Comma-separated tickers, e.g. AAPL,MSFT"),
) -> Union[List[LatestPrice], Response]:
    """Each ticker's last close and its change from the close before. A
    ticker with no prices is left out."""
    names = list(
        dict.fromkeys(t.strip().upper() for t in tickers.split(",") if t.strip())
    )
    if not names:
        raise HTTPException(status_code=422, detail="tickers names no ticker")
    if len(names) > MAX_TICKERS:
        raise HTTPException(
            status_code=422, detail=f"at most {MAX_TICKERS} tickers at once"
        )
    listings = await _listings(names)
    etag = _etag(*(f"{n}:{listings[n].version}" for n in names if n in listings))
    if _not_modified(request, etag):
        return _not_modified_response(etag)

    closes = await _database().prices.latest(
        [listing.ticker_id for listing in listings.values()]
    )
    out = []
    for name in names:
        listing = listings.get(name)
        last = closes.get(listing.ticker_id) if listing else None
        if listing is None or last is None:
            continue
        before = last.previous_close
        change = None if before is None else last.close - before
        out.append(
            LatestPrice(
                ticker=listing.ticker,
                requested=name,
                company_id=listing.company_id,
                currency=listing.currency,
                date=last.day.isoformat(),
                close=price(last.close),
                previous_date=(
                    last.previous_day.isoformat() if last.previous_day else None
                ),
                previous_close=None if before is None else price(before),
                change=None if change is None else price(change),
                change_percent=(
                    None
                    if change is None or not before
                    else round(change / before * 100, 4)
                ),
                provisional=listing.final_through is None
                or last.day > listing.final_through,
            )
        )
    _cached(response, etag)
    return out


def _period_row(row: PeriodPrice, adjustment: str, yearly: bool) -> PeriodRow:
    factor = {"none": 1.0, "split": row.split_factor, "total": row.total_factor}[
        adjustment
    ]
    # Volume is on today's share count on either adjusted basis.
    count = 1.0 if adjustment == "none" else row.split_factor
    return PeriodRow(
        fiscal_year=row.fiscal_year,
        fiscal_quarter=None if yearly else row.fiscal_quarter,
        period_start=row.period_start.isoformat(),
        period_end=row.period_end.isoformat(),
        close_date=row.close_date.isoformat(),
        close=price(float(row.close) * factor),
        average_close=price(row.average_close * factor),
        high=price(row.high * factor),
        low=price(row.low * factor),
        volume=round(row.volume / count),
        trading_days=row.trading_days,
    )


@router.get("/periods", response_model=PeriodPrices)
async def get_periods(
    request: Request,
    response: Response,
    ticker: str = Query(..., description="Ticker symbol, e.g. AAPL"),
    granularity: Granularity = Query("quarterly", description="Quarters or years"),
    adjustment: Adjustment = Query("split", description="Price basis"),
) -> Union[PeriodPrices, Response]:
    """A listing's prices per closed fiscal quarter or year: the close on
    the period's last trading day, and its average close, high, low and
    volume. As traded (``none``), the average, high, low and volume are on
    the share count of the period's last day."""
    requested, listing = await _listing(ticker)
    yearly = granularity == "yearly"
    rows = await _database().prices.periods(listing.ticker_id, yearly)
    model = PeriodPrices(
        ticker=listing.ticker,
        requested=requested,
        company_id=listing.company_id,
        currency=listing.currency,
        granularity=granularity,
        adjustment=adjustment,
        periods=[_period_row(r, adjustment, yearly) for r in rows],
    )
    return _served(request, response, model)  # type: ignore[return-value]


def _shares(value: Optional[Decimal]) -> str:
    """A ratio or an amount without its trailing zeros: 4, 0.82, 100."""
    return "" if value is None else format(value.normalize(), "f")


def _kinds(text: Optional[str]) -> list[str]:
    if text is None:
        return list(EVENT_KINDS)
    kinds = [k.strip().lower() for k in text.split(",") if k.strip()]
    unknown = [k for k in kinds if k not in EVENT_KINDS]
    if unknown or not kinds:
        raise HTTPException(
            status_code=422,
            detail=f"kinds must name some of {', '.join(EVENT_KINDS)}",
        )
    return kinds


def _filing_event(filing: FilingEvent) -> PriceEvent:
    # An annual report reports on the year, so it has no quarter.
    annual = filing.form_type in ANNUAL_FORMS
    quarter = None if annual else filing.fiscal_quarter
    period = (
        f"FY{filing.fiscal_year}"
        if quarter is None
        else (f"Q{quarter} FY{filing.fiscal_year}")
    )
    return PriceEvent(
        date=filing.filing_date.isoformat(),
        kind="filing",
        fiscal_year=filing.fiscal_year,
        fiscal_quarter=quarter,
        label=f"{filing.form_type} {period}",
        form_type=filing.form_type,
        url=filing.url,
    )


def _action_event(
    action: PriceAction,
    currency: Optional[str],
    placed: Callable[[date], tuple[Optional[int], Optional[int]]],
) -> PriceEvent:
    year, quarter = placed(action.ex_date)
    if action.kind == SPLIT:
        return PriceEvent(
            date=action.ex_date.isoformat(),
            kind=action.kind,
            fiscal_year=year,
            fiscal_quarter=quarter,
            label=f"{_shares(action.new_shares)}-for-{_shares(action.old_shares)} split",
            new_shares=float(action.new_shares or 0),
            old_shares=float(action.old_shares or 0),
        )
    return PriceEvent(
        date=action.ex_date.isoformat(),
        kind=action.kind,
        fiscal_year=year,
        fiscal_quarter=quarter,
        label=f"Dividend {_shares(action.amount)} {currency or ''}".strip(),
        amount=float(action.amount or 0),
    )


@router.get("/events", response_model=PriceEvents)
async def get_events(
    request: Request,
    response: Response,
    ticker: str = Query(..., description="Ticker symbol, e.g. AAPL"),
    start: Optional[date] = Query(None, description="First day"),
    end: Optional[date] = Query(None, description="Last day"),
    kinds: Optional[str] = Query(
        None, description="Comma-separated: earnings, filing, split, dividend"
    ),
) -> Union[PriceEvents, Response]:
    """The dates a price chart marks, by day: earnings releases (the first
    EDGAR 8-K or 6-K after a quarter's end whose tables print the quarter's
    figures: :mod:`filings.core.releases`), the 10-Ks, 10-Qs and 20-Fs
    filed, and the listing's splits and dividends."""
    if start is not None and end is not None and start > end:
        raise HTTPException(status_code=422, detail=f"start {start} is after end {end}")
    wanted = _kinds(kinds)
    requested, listing = await _listing(ticker)
    prices = _database().prices
    calendar = await prices.calendar(listing.company_id)
    quarters = [
        p
        for p in (fiscal.fiscal_periods(calendar) if calendar else [])
        if p.fiscal_quarter != fiscal.YEAR
    ]

    def placed(day: date) -> tuple[Optional[int], Optional[int]]:
        quarter = fiscal.quarter_of(day, quarters)
        return (
            (quarter.fiscal_year, quarter.fiscal_quarter) if quarter else (None, None)
        )

    events: list[PriceEvent] = []
    if "earnings" in wanted:
        published = await prices.release_documents(listing.company_id)
        printed = await prices.release_prints(listing.company_id)
        for (year, quarter), (day, url) in fiscal.releases(
            quarters, published, printed
        ).items():
            events.append(
                PriceEvent(
                    date=day.isoformat(),
                    kind="earnings",
                    fiscal_year=year,
                    fiscal_quarter=quarter,
                    label=f"Q{quarter} FY{year} results",
                    url=url,
                )
            )
    if "filing" in wanted:
        events.extend(
            _filing_event(f) for f in await prices.filings(listing.company_id)
        )
    if "split" in wanted or "dividend" in wanted:
        for action in await prices.actions(listing.ticker_id):
            if action.kind in wanted:
                events.append(_action_event(action, listing.currency, placed))
    first, last = (start.isoformat() if start else None), (
        end.isoformat() if end else None
    )
    kept = sorted(
        (
            e
            for e in events
            if (first is None or e.date >= first) and (last is None or e.date <= last)
        ),
        key=lambda e: (e.date, EVENT_KINDS.index(e.kind)),
    )
    model = PriceEvents(
        ticker=listing.ticker,
        requested=requested,
        company_id=listing.company_id,
        currency=listing.currency,
        start=first,
        end=last,
        events=kept,
    )
    return _served(request, response, model)  # type: ignore[return-value]


#: A priced listing ``raw.price_series`` has no row for: never fetched.
MISSING = "missing"


class SeriesStatus(BaseModel):
    ticker: str
    company_id: int
    exchange: str
    #: ``ok``, ``failed``, ``conflict``, or ``missing`` where never fetched.
    status: str
    source: Optional[str] = None
    symbol: Optional[str] = None
    currency: Optional[str] = None
    first_bar_date: Optional[str] = None
    last_bar_date: Optional[str] = None
    final_through: Optional[str] = None
    #: Days ``final_through`` is behind the newest of the exchange's series.
    behind_days: Optional[int] = None
    #: When a fetch last changed what a reader sees.
    fetched_at: Optional[str] = None
    #: When the listing was last asked of its provider.
    checked_at: Optional[str] = None
    error: Optional[str] = None


class ExchangeStatus(BaseModel):
    exchange: str
    listings: int
    #: The newest final day of the exchange's series.
    final_through: Optional[str]


class PricesStatus(BaseModel):
    #: The last time any listing was asked: when a run last went.
    checked_at: Optional[str]
    #: Listings by status.
    counts: Dict[str, int]
    exchanges: List[ExchangeStatus]
    #: Priced tickers the store cannot price (price-listings.csv, core.tickers).
    problems: List[str]
    series: List[SeriesStatus]


def _iso(value: Optional[Union[date, datetime]]) -> Optional[str]:
    return value.isoformat() if value is not None else None


@admin_router.get("/status", response_model=PricesStatus)
async def get_status() -> PricesStatus:
    """Every priced listing's series as the last run left it: how fresh it
    is, and the error of a run that failed or was refused."""
    prices = _database().prices
    listings, problems = await resolve_listings(prices, report_unstored=True)
    stored = await prices.all_series()
    states = {x.ticker_id: stored.get(x.ticker_id) for x in listings}
    newest: Dict[str, Optional[date]] = {x.exchange: None for x in listings}
    for listing in listings:
        state = states[listing.ticker_id]
        if state is not None and state.final_through is not None:
            best = newest[listing.exchange]
            if best is None or state.final_through > best:
                newest[listing.exchange] = state.final_through

    series = []
    for listing in listings:
        state = states[listing.ticker_id]
        row = SeriesStatus(
            ticker=listing.ticker,
            company_id=listing.company_id,
            exchange=listing.exchange,
            status=state.status if state is not None else MISSING,
        )
        if state is not None:
            top = newest[listing.exchange]
            row = row.model_copy(
                update=dict(
                    source=state.source,
                    symbol=state.symbol,
                    currency=state.currency,
                    first_bar_date=_iso(state.first_bar_date),
                    last_bar_date=_iso(state.last_bar_date),
                    final_through=_iso(state.final_through),
                    behind_days=(
                        (top - state.final_through).days
                        if top and state.final_through
                        else None
                    ),
                    fetched_at=_iso(state.fetched_at),
                    checked_at=_iso(state.checked_at),
                    error=state.error,
                )
            )
        series.append(row)

    counts: Dict[str, int] = {OK: 0}
    for row in series:
        counts[row.status] = counts.get(row.status, 0) + 1
    checked = [s.checked_at for s in states.values() if s is not None]
    return PricesStatus(
        checked_at=_iso(max(checked)) if checked else None,
        counts=counts,
        exchanges=[
            ExchangeStatus(
                exchange=exchange,
                listings=sum(x.exchange == exchange for x in listings),
                final_through=_iso(newest[exchange]),
            )
            for exchange in sorted(newest)
        ],
        problems=list(problems),
        series=series,
    )
