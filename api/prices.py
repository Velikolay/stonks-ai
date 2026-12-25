"""Daily prices for charts (docs/market-data.md, section 11).

``GET /prices`` gives a listing's bars over a preset range or any dates,
rolled up so a chart gets at most ``max_points``, on one of three bases:
split-adjusted (the default, on today's share count), total return (with
every dividend since reinvested) or as traded. ``GET /prices/latest``
gives the last close of several tickers. A ticker with no bars of its own
(GOOGM) is served its company's first listing that has some; ``ticker``
says which, ``requested`` what was asked.

Every response carries an ``ETag`` that changes with the listing's bars,
actions and factors, and a repeat request that sends it back gets a 304.
"""

from __future__ import annotations

import hashlib
import math
from datetime import date
from typing import List, Literal, Optional, Sequence, Union

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import BaseModel

from filings.db import AsyncFilingsDatabase
from filings.db.prices import PricedListing
from filings.market.prices import sampling

router = APIRouter(prefix="/prices", tags=["prices"])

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
    requested = ticker.strip().upper()
    listing = (await _listings([requested])).get(requested)
    if listing is None:
        raise HTTPException(status_code=404, detail=f"No prices for {ticker}")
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
