"""Ratio endpoints: the catalog, the period ratios and the daily market
ratios (docs/ratios.md, section 9).

``GET /ratios/catalog`` lists every ratio the refresh computes, so the UI
holds no list of its own. ``GET /ratios/periods`` returns one series per
ratio on the fiscal keys ``/kpis`` and ``/financials`` use, a market ratio
at each period's close; with ``components=true`` each value carries the two
figures it divides and every input row it was computed from, with that
row's source, so a reader can follow any ratio to the documents.

``GET /ratios/`` returns a listing's market ratios by day, sampled as
``/prices`` samples its bars, each day's close over the base in effect
that day (``derived.valuation_bases``): as known that day by default, or
with every period as the statement tables show it now, and the runs of
bars with no value, each with its reason: a figure the ratio needs above
zero at or below it (a trailing loss under a P/E), or no figures to divide
(before the first base, no consensus seen within 120 days). ``GET
/ratios/latest`` gives several tickers' market ratios on their last bar
and their trailing twelve months' period ratios, for a header or a
watchlist.
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import re
from datetime import date
from decimal import Decimal
from typing import Any, Dict, List, Literal, Optional, Sequence, Union

from fastapi import APIRouter, HTTPException, Query, Request, Response
from pydantic import BaseModel

from api.sources import source_link
from filings.db import AsyncFilingsDatabase
from filings.db.prices import PricedListing
from filings.db.ratios import BASE_COLUMNS
from filings.market.prices import sampling
from filings.ratios.catalog import (
    DAILY_FIGURES,
    EXPRESSIONS,
    INPUTS,
    MARKET_RATIOS,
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
#: A price has no document, and no link.
_LINK_KIND = {"statement": "xbrl", "calculated": "calculated"}

#: How long a client may reuse a daily response without asking again, as
#: ``/prices``.
MAX_AGE = 60
#: Market ratios one ``GET /ratios/`` request may ask for.
MAX_RATIOS = 10
#: Tickers one ``/ratios/latest`` request may ask for, as ``/prices/latest``.
MAX_TICKERS = 100
#: Significant digits a ratio keeps: a close's own precision is about seven,
#: and a base's figures are filed to four to six.
SIGNIFICANT = 6

Range = Literal["1w", "1m", "3m", "6m", "ytd", "1y", "5y", "all"]
Interval = Literal["auto", "1d", "1w", "1mo", "3mo", "1y"]
Basis = Literal["as_known", "restated"]
#: Why a run of bars has no value (``RatioGap.reason``).
GapReason = Literal["not_positive", "no_figure"]
#: The suffix of the column that says whether a bar's figures are at or
#: below zero, beside each ratio's own.
_BELOW = "__at_or_below_zero"
#: Moves the daily response's tag where its shape changed, so a client
#: holding a response without gaps, or without each base's approximate
#: ratios, asks again.
DAILY_SHAPE = 3
#: A base's field in words, where a ratio reads it from a stand-in
#: (``approximate_figures``).
_FIELD_WORDS = {
    **DAILY_FIGURES,
    "shares": "shares outstanding",
    "dividends_ttm": "trailing dividends",
    "net_income_ttm": "trailing net income",
    "repurchases_ttm": "trailing share repurchases",
    "total_debt": "total debt",
    "cash_and_investments": "cash and short-term investments",
    "noncontrolling_interest": "noncontrolling interests",
}


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    global filings_db
    filings_db = db


class RatioDefinition(BaseModel):
    key: str
    label: str
    category: str
    #: ``period``: per fiscal period from fundamentals; ``market``: a price
    #: over a base, by day from ``/ratios/`` and at each period's close from
    #: ``/ratios/periods``.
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
    #: currency (an amount in ``currency``), per_share (one per share, in
    #: ``currency``), shares, count or percent (the consensus' expected EPS
    #: growth, which PEG divides by), so a reader formats it without
    #: guessing from its size.
    unit: str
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
    #: outstanding read from the weighted average count, Walmart's
    #: intangible assets from its indefinite-lived alone.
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
    #: (shares outstanding from the weighted average count, Walmart's
    #: intangible assets from its indefinite-lived alone).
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
        unit=INPUTS[row["input"]].unit,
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


class RatioBase(BaseModel):
    """A day inside the window on which a new base took effect."""

    effective_date: str
    #: The fiscal quarter whose figures it reads (4 after a 10-K).
    fiscal_year: int
    fiscal_quarter: int
    #: A ratio asked for reads a figure of this base that stands in for one
    #: the company does not print.
    approximate: bool
    #: The ratios asked for that do, and those figures in words ("shares
    #: outstanding" from the weighted average count, "tangible book equity"
    #: less Walmart's indefinite-lived intangibles alone).
    approximate_ratios: List[str] = []
    approximate_figures: List[str] = []


class RatioGap(BaseModel):
    """A run of bars on which a ratio has no value, and why."""

    #: The run's first and last bar, as ``rows`` dates them.
    start: str
    end: str
    #: ``not_positive``: a figure the ratio needs above zero is at or below
    #: it (a trailing loss under a P/E, a deficit under P/B), so the ratio
    #: means nothing there. ``no_figure``: the day has nothing to divide
    #: (before the first base, no consensus seen within 120 days, a figure
    #: the base lacks).
    reason: GapReason
    #: For ``not_positive``, the figures the ratio needs above zero, in
    #: words ("trailing EPS").
    figures: Optional[str] = None


class RatioStats(BaseModel):
    min: Optional[float]
    max: Optional[float]
    mean: Optional[float]
    median: Optional[float]
    #: The first and third quartiles: the middle half of the window's days,
    #: the band a valuation chart shades.
    p25: Optional[float] = None
    p75: Optional[float] = None
    #: The share of the window's days, in percent, on which the ratio was
    #: no higher than its last value.
    percentile: Optional[float]


class DailyRatios(BaseModel):
    ticker: str
    requested: str
    company_id: int
    #: The bases', the company's reporting currency, which each close is
    #: converted into by the USD rates of its day where the listing trades
    #: in another (TSMC's ADS, in TWD per common share).
    currency: Optional[str]
    basis: str
    #: The preset, or none where ``start`` or ``end`` replaced it.
    range: Optional[str]
    start: str
    end: str
    interval: str
    columns: List[str]
    #: One row per bar, in ``columns`` order, dated by its last trading day,
    #: as ``/prices`` dates a bar. A null is a day with no base yet, or one
    #: whose denominator is not positive.
    rows: List[List[Union[str, float, None]]]
    bases: List[RatioBase]
    stats: Optional[Dict[str, RatioStats]] = None
    #: Each ratio's runs of bars with no value, oldest first; a ratio with
    #: a value on every bar is left out.
    gaps: Dict[str, List[RatioGap]] = {}


class LatestPeriodRatio(BaseModel):
    fiscal_year: int
    fiscal_quarter: int
    period_end: Optional[str]
    value: float
    currency: Optional[str] = None
    approximate: bool = False


class LatestRatios(BaseModel):
    ticker: str
    requested: str
    company_id: int
    currency: Optional[str]
    basis: str
    #: The last bar's day, whose close the market ratios divide.
    date: str
    #: The base's fiscal quarter, none where no base is in effect.
    fiscal_year: Optional[int]
    fiscal_quarter: Optional[int]
    #: A market ratio given reads a figure of the base that stands in for
    #: one the company does not print; which ones, and those figures in
    #: words, as a daily base gives them.
    approximate: bool
    approximate_ratios: List[str] = []
    approximate_figures: List[str] = []
    #: Each market ratio on the last bar; null where the base gives none.
    market: Dict[str, Optional[float]]
    #: Each trailing-twelve-month period ratio at its latest quarter.
    ttm: Dict[str, LatestPeriodRatio]


def _database() -> AsyncFilingsDatabase:
    if not filings_db:
        raise HTTPException(status_code=500, detail="Database not available")
    return filings_db


def significant(value: float) -> float:
    """``value`` to :data:`SIGNIFICANT` digits: a market cap to the
    million, a yield to the millionth of a point."""
    if value == 0 or not math.isfinite(value):
        return value
    digits = math.floor(math.log10(abs(value))) + 1
    return float(round(value, SIGNIFICANT - digits))


def rounded(value: Optional[float]) -> Optional[float]:
    return None if value is None else significant(value)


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


def gaps_of(
    asked: Sequence[Ratio], rows: Sequence[Sequence[Any]]
) -> Dict[str, List[RatioGap]]:
    """Each ratio's runs of bars with no value, from rows of the day, each
    ratio's value in ``asked`` order, and then the below-zero flag of each
    ratio that has one, in the same order. A run breaks where its reason
    changes, so a loss beside the days before the first base is two runs."""
    flagged = [r.key for r in asked if r.daily_below_zero is not None]
    width = 1 + len(asked)
    out: Dict[str, List[RatioGap]] = {}
    for n, ratio in enumerate(asked):
        flag = width + flagged.index(ratio.key) if ratio.key in flagged else None
        runs: List[RatioGap] = []
        open_run = False
        for row in rows:
            if row[1 + n] is not None:
                open_run = False
                continue
            below = flag is not None and bool(row[flag])
            reason: GapReason = "not_positive" if below else "no_figure"
            day = row[0].isoformat()
            if open_run and runs[-1].reason == reason:
                runs[-1].end = day
            else:
                runs.append(
                    RatioGap(
                        start=day,
                        end=day,
                        reason=reason,
                        figures=ratio.daily_figures if below else None,
                    )
                )
            open_run = True
        if runs:
            out[ratio.key] = runs
    return out


def _keys(text: Optional[str]) -> list[str]:
    return list(dict.fromkeys(k.strip() for k in (text or "").split(",") if k.strip()))


def _market(keys: Sequence[str]) -> list[Ratio]:
    """The market ratios named, in catalog order; a key that is no ratio,
    or no market ratio, is refused."""
    unknown = [k for k in keys if k not in RATIOS]
    if unknown:
        raise HTTPException(
            status_code=422, detail=f"Unknown ratio(s): {', '.join(unknown)}"
        )
    period = [k for k in keys if RATIOS[k].daily is None]
    if period:
        raise HTTPException(
            status_code=422,
            detail="Not a market ratio, served by /ratios/periods: "
            + ", ".join(period),
        )
    return [r for r in MARKET_RATIOS if r.key in set(keys)]


async def _listings(names: Sequence[str]) -> dict[str, PricedListing]:
    return await _database().prices.listings(names)


def daily_reads(ratio: Ratio) -> frozenset[str]:
    """The base's fields a market ratio's daily value reads."""
    names = {
        w.lower() for w in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", ratio.daily or "")
    }
    return frozenset(names & set(BASE_COLUMNS))


def approximate_of(
    asked: Sequence[Ratio], fields: Optional[Sequence[str]]
) -> tuple[list[str], list[str]]:
    """The ratios of ``asked`` that read one of a base's ``fields`` read
    from a stand-in, and those fields in words, in the catalog's order."""
    standing_in = [f for f in BASE_COLUMNS if f in set(fields or ())]
    ratios = [r.key for r in asked if daily_reads(r) & set(standing_in)]
    read = set().union(*(daily_reads(r) for r in asked)) if asked else set()
    figures = [
        _FIELD_WORDS.get(f, f.replace("_", " ")) for f in standing_in if f in read
    ]
    return ratios, figures


def _digest(rows: Sequence[Dict[str, Any]]) -> str:
    """A digest of a listing's bases, which a refresh moves without
    touching its bars."""
    body = "\n".join("|".join(str(v) for v in row.values()) for row in rows)
    return hashlib.sha1(body.encode()).hexdigest()


@router.get("/", response_model=DailyRatios)
async def get_daily_ratios(
    request: Request,
    response: Response,
    ticker: str = Query(..., description="Ticker symbol, e.g. AAPL"),
    ratios: str = Query(
        ..., description=f"Comma-separated market ratio keys, up to {MAX_RATIOS}"
    ),
    period: Range = Query("1y", alias="range", description="A preset window"),
    start: Optional[date] = Query(None, description="First day; replaces range"),
    end: Optional[date] = Query(None, description="Last day; replaces range"),
    interval: Interval = Query("auto", description="Bar length"),
    max_points: int = Query(sampling.MAX_POINTS, ge=50, le=5000),
    basis: Basis = Query(
        "as_known",
        description="as_known: the figures known each day; restated: every "
        "period as the statement tables show it now",
    ),
    stats: bool = Query(
        False,
        description=("Each ratio's range, mean, median, quartiles and last percentile"),
    ),
) -> Union[DailyRatios, Response]:
    """A listing's market ratios by day over a window, sampled for a chart."""
    keys = _keys(ratios)
    if not keys:
        raise HTTPException(status_code=422, detail="ratios names no ratio")
    if len(keys) > MAX_RATIOS:
        raise HTTPException(
            status_code=422, detail=f"at most {MAX_RATIOS} ratios at once"
        )
    asked = _market(keys)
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
    database = _database().ratios
    bases = await database.bases(listing.ticker_id, basis)
    # The consensus moves the forward ratios without a new bar or base.
    forward = await database.forward_bases(listing.ticker_id)
    currency = next(
        (b["currency"] for b in reversed(bases) if b.get("currency")),
        listing.currency,
    )
    # A close in another currency than the bases', or an estimate in
    # another than the listing's, is converted by the rates of its day,
    # which can move without a new bar.
    currencies = (
        {b.get("currency") for b in bases}
        | {f.get(c) for f in forward for c in ("eps_currency", "revenue_currency")}
        | {listing.currency}
    )
    rates = (
        await database.rates_version([c for c in currencies if c], first, last)
        if any(c and c != listing.currency for c in currencies)
        else ""
    )
    etag = _etag(
        listing.version,
        listing.ordinary_per_unit,
        _digest(bases),
        _digest(forward),
        rates,
        requested,
        ",".join(r.key for r in asked),
        first,
        last,
        chosen,
        basis,
        stats,
        DAILY_SHAPE,
    )
    if _not_modified(request, etag):
        return _not_modified_response(etag)

    expressions = [(r.key, r.daily or "") for r in asked]
    # Beside each value, whether its figures were at or below zero, which
    # says why a bar has none.
    flags = [
        (f"{r.key}{_BELOW}", sql)
        for r in asked
        if (sql := r.daily_below_zero) is not None
    ]
    rows = await database.daily(
        listing.ticker_id,
        basis,
        first,
        last,
        sampling.UNIT_OF[chosen],
        expressions + flags,
    )
    width = 1 + len(asked)
    figures = (
        await database.daily_stats(listing.ticker_id, basis, first, last, expressions)
        if stats
        else None
    )
    _cached(response, etag)
    return DailyRatios(
        ticker=listing.ticker,
        requested=requested,
        company_id=listing.company_id,
        currency=currency,
        basis=basis,
        range=None if start is not None or end is not None else period,
        start=first.isoformat(),
        end=last.isoformat(),
        interval=chosen,
        columns=["date", *(r.key for r in asked)],
        rows=[
            [row[0].isoformat(), *(rounded(v) for v in row[1:width])] for row in rows
        ],
        bases=[_base(b, asked) for b in bases if first <= b["effective_date"] <= last],
        stats=(
            None
            if figures is None
            else {
                key: RatioStats(**{name: rounded(v) for name, v in values.items()})
                for key, values in figures.items()
            }
        ),
        gaps=gaps_of(asked, rows),
    )


def _base(row: Dict[str, Any], asked: Sequence[Ratio]) -> RatioBase:
    ratios, figures = approximate_of(asked, row.get("approximate_fields"))
    return RatioBase(
        effective_date=row["effective_date"].isoformat(),
        fiscal_year=row["fiscal_year"],
        fiscal_quarter=row["fiscal_quarter"],
        approximate=bool(ratios),
        approximate_ratios=ratios,
        approximate_figures=figures,
    )


@router.get("/latest", response_model=List[LatestRatios])
async def get_latest_ratios(
    request: Request,
    response: Response,
    tickers: str = Query(..., description="Comma-separated tickers, e.g. AAPL,MSFT"),
    ratios: Optional[str] = Query(
        None,
        description="Comma-separated keys of market ratios and of ratios "
        "computed for the trailing twelve months; every one by default",
    ),
    basis: Basis = Query("as_known", description="The market ratios' basis"),
) -> Union[List[LatestRatios], Response]:
    """Each ticker's market ratios on its last bar, and its period ratios
    over the trailing twelve months at their latest quarter. A ticker with
    no prices is left out."""
    names = _keys(tickers.upper())
    if not names:
        raise HTTPException(status_code=422, detail="tickers names no ticker")
    if len(names) > MAX_TICKERS:
        raise HTTPException(
            status_code=422, detail=f"at most {MAX_TICKERS} tickers at once"
        )
    keys = _keys(ratios)
    unknown = [k for k in keys if k not in RATIOS]
    if unknown:
        raise HTTPException(
            status_code=422, detail=f"Unknown ratio(s): {', '.join(unknown)}"
        )
    wrong = [
        k
        for k in keys
        if RATIOS[k].daily is None and "ttm" not in RATIOS[k].granularities
    ]
    if wrong:
        raise HTTPException(
            status_code=422,
            detail="Neither a market ratio nor computed ttm: " + ", ".join(wrong),
        )
    wanted = set(keys)
    market = [r for r in MARKET_RATIOS if not wanted or r.key in wanted]
    ttm = [
        r
        for r in RATIO_LIST
        if r.daily is None
        and "ttm" in r.granularities
        and (not wanted or r.key in wanted)
    ]
    listings = await _listings(names)
    database = _database().ratios
    last = await database.latest(
        [listing.ticker_id for listing in listings.values()],
        basis,
        [(r.key, r.daily or "") for r in market],
    )
    period = await database.latest_period_ratios(
        sorted({listing.company_id for listing in listings.values()}),
        "ttm",
        [r.key for r in ttm],
    )
    by_company: Dict[int, Dict[str, LatestPeriodRatio]] = {}
    for row in period:
        by_company.setdefault(row["company_id"], {})[row["ratio"]] = LatestPeriodRatio(
            fiscal_year=row["fiscal_year"],
            fiscal_quarter=row["fiscal_quarter"],
            period_end=_iso(row["period_end"]),
            value=significant(float(row["value"])),
            currency=row["currency"],
            approximate=bool(row["approximate"]),
        )
    out = []
    for name in names:
        listing = listings.get(name)
        bar = last.get(listing.ticker_id) if listing else None
        if listing is None or bar is None:
            continue
        standing_in, figures = approximate_of(market, bar.get("approximate_fields"))
        out.append(
            LatestRatios(
                ticker=listing.ticker,
                requested=name,
                company_id=listing.company_id,
                currency=bar.get("currency") or listing.currency,
                basis=basis,
                date=bar["trade_date"].isoformat(),
                fiscal_year=bar["fiscal_year"],
                fiscal_quarter=bar["fiscal_quarter"],
                approximate=bool(standing_in),
                approximate_ratios=standing_in,
                approximate_figures=figures,
                market={r.key: rounded(bar.get(r.key)) for r in market},
                ttm=by_company.get(listing.company_id, {}),
            )
        )
    # Tagged by content: a refresh moves the period ratios, and a new bar
    # the market ones.
    etag = _etag(
        json.dumps([item.model_dump(mode="json") for item in out], sort_keys=True)
    )
    if _not_modified(request, etag):
        return _not_modified_response(etag)
    _cached(response, etag)
    return out
