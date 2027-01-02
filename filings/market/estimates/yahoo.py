"""Analyst consensus from Yahoo's quoteSummary endpoint.

``/v10/finance/quoteSummary/<symbol>?modules=earningsTrend,...&crumb=``
answers a listing's consensus in one request of about 17 KB. It wants a
session: a cookie, which ``fc.yahoo.com`` sets while answering 404, and a
crumb from ``/v1/test/getcrumb`` read with that cookie. The crumb is
fetched once per thread (each thread of a :class:`~..http.Client` keeps
its own session) and again on a 401 or 403. No key is needed, no limit is
published, and its terms allow personal use only (docs/estimates.md).

What it serves (checked 2026-12-26), and what this adapter reads:

- ``earningsTrend.trend``: four periods, ``0q`` and ``+1q`` (quarters),
  ``0y`` and ``+1y`` (fiscal years), each dated by a month end: Apple's
  quarter ending 2026-12-26 is "2026-12-31". Each gives an EPS and a
  revenue estimate (mean, low, high, analysts, the year-ago figure, a
  currency of its own: TSM's EPS is in USD per ADR, its revenue in TWD),
  and ``epsTrend``, the EPS mean 7, 30, 60 and 90 days ago. A ``+5y``
  period, the long-term growth rate the page used to show, would be read
  as a fraction; Yahoo no longer sends it.
- ``earningsHistory`` and ``earnings.earningsChart``: the last four
  quarters' reported EPS, on the street's basis, the consensus each was set
  against, and the day each was reported.
- ``calendarEvents``: the next earnings date, and whether it is estimated.

Its quarterly record (:meth:`YahooEstimates.record`), a POST to
``/v1/finance/visualization`` with the same crumb, lists every quarter a
listing reported, from 1993 for Apple: the EPS consensus and the actual,
on the street's basis, dated by the day the results came out and nothing
else (no period end, no currency). Its figures are rounded to cents on
the share count of the day it is read (Apple's 2000 quarters read 0.01),
and it stopped taking new quarters in mid 2025 (checked 2026-12-27).

The other modules asked for (``financialData``, ``defaultKeyStatistics``,
``recommendationTrend``, ``price``: price targets, ratings, Yahoo's own
forward EPS and PEG, the exchange) are kept in the payload only.

Its periods roll late: Costco's ``0q`` still named the quarter it reported
on 2026-12-10, at the final consensus. They are kept as served and placed
when read (phase 2). Its trend for such a period is no consensus of the
day, though: Costco's "7 days ago" (2026-12-19) read 4.91733 where the
quarter had closed at 4.94293 nine days before. So a trend point dated on
or after its period's reported day is left out: a quarter's, and a fiscal
year's, which is its fourth quarter's (Broadcom's ``0y`` still named fiscal
2026 after it reported the year on 2026-12-09, and its "7 days ago",
2026-12-19, read 19.7541 where 19.39576 had stood through 2026-11-26).
"""

from __future__ import annotations

import json
import math
import threading
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Callable, Optional, Sequence, TypeVar
from urllib.parse import quote, urlencode
from zoneinfo import ZoneInfo

from filings.models.estimates import (
    EPS,
    EPS_GROWTH_LONG_TERM,
    LONG_TERM,
    QUARTER,
    REVENUE,
    YEAR,
    Actual,
    Consensus,
    Estimate,
    Metric,
    Period,
    Record,
    Report,
    TrendPoint,
)

from ..http import Client, NotFound, Unauthorized
from .provider import CrumbRefused, ProviderError, UnknownSymbol

NAME = "yahoo"
HOSTS = ("query1", "query2")
MODULES = ",".join(
    (
        "earningsTrend",
        "earningsHistory",
        "earnings",
        "calendarEvents",
        "financialData",
        "defaultKeyStatistics",
        "recommendationTrend",
        "price",
    )
)
COOKIE_URL = "https://fc.yahoo.com"
CRUMB_URLS = tuple(f"https://{h}.finance.yahoo.com/v1/test/getcrumb" for h in HOSTS)

#: The day a response stands for is the date where the US markets are.
NEW_YORK = ZoneInfo("America/New_York")

#: Yahoo's period labels and the span each names.
SPANS: dict[str, Period] = {"0q": QUARTER, "+1q": QUARTER, "0y": YEAR, "+1y": YEAR}
LONG_TERM_LABEL = "+5y"
#: ``epsTrend`` keys and how many days before ``as_of`` each stands for.
TREND_DAYS = (("7daysAgo", 7), ("30daysAgo", 30), ("60daysAgo", 60), ("90daysAgo", 90))

RECORD_URLS = tuple(
    f"https://{h}.finance.yahoo.com/v1/finance/visualization" for h in HOSTS
)
#: The batch quote: a listing's headline figures (Yahoo's forward EPS and
#: P/E, shares, market cap, volume, first trade day), many at once.
QUOTE_URLS = tuple(f"https://{h}.finance.yahoo.com/v7/finance/quote" for h in HOSTS)
#: Listings a batch quote asks for at once.
QUOTE_BATCH = 100
#: Modules of the quoteSummary beside :data:`MODULES` the capture asks for
#: (docs/estimates.md, section 18): every night, the price's summary; once
#: a month per listing, the dated rating and price target changes, the
#: profile and the quote type; once a night, the S&P 500's own trend.
SUMMARY_DETAIL = "summaryDetail"
MONTHLY_MODULES = ("upgradeDowngradeHistory", "assetProfile", "quoteType")
INDEX_TREND = "indexTrend"

_T = TypeVar("_T")

#: The record's columns read; without them it answers the surprise alone.
RECORD_FIELDS = (
    "startdatetime",
    "eventtype",
    "dateisestimate",
    "epsestimate",
    "epsactual",
    "epssurprisepct",
)
#: Rows a request asks for, and the most requests one record takes.
RECORD_PAGE = 100
RECORD_PAGES = 10
#: The record's event type for a quarter's results; others (a meeting, a
#: date announced) carry no figures.
EARNINGS_EVENT = "2"


def summary_urls(symbol: str) -> list[str]:
    """The quoteSummary request on each host, without its parameters."""
    return [
        f"https://{host}.finance.yahoo.com/v10/finance/quoteSummary/"
        f"{quote(symbol, safe='')}"
        for host in HOSTS
    ]


def number(entry: Any) -> Optional[Decimal]:
    """A ``{"raw": ..., "fmt": ...}`` field as the digits Yahoo sent: 2.91853
    stays 2.91853, 156576228620 stays whole. An empty field is None."""
    value = entry.get("raw") if isinstance(entry, dict) else entry
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    if isinstance(value, float) and not math.isfinite(value):
        return None
    return Decimal(value) if isinstance(value, int) else Decimal(repr(value))


def _count(entry: Any) -> Optional[int]:
    value = number(entry)
    return None if value is None else int(value)


def day_of(entry: Any) -> Optional[date]:
    """A date field: "2026-12-31", or ``{"raw": epoch, "fmt": "2026-12-31"}``
    (the ``fmt``, else the epoch's day in New York)."""
    text = entry.get("fmt") if isinstance(entry, dict) else entry
    if isinstance(text, str):
        try:
            return date.fromisoformat(text[:10])
        except ValueError:
            pass
    stamp = entry.get("raw") if isinstance(entry, dict) else None
    if isinstance(stamp, (int, float)) and not isinstance(stamp, bool):
        return datetime.fromtimestamp(stamp, NEW_YORK).date()
    return None


def _estimate(
    metric: Metric,
    period: Period,
    end: date,
    fields: Any,
    year_ago_key: str,
    currency_key: str,
) -> Optional[Estimate]:
    fields = fields if isinstance(fields, dict) else {}
    mean = number(fields.get("avg"))
    analysts = _count(fields.get("numberOfAnalysts"))
    if mean is None or analysts == 0:
        return None  # no consensus for the period
    return Estimate(
        metric=metric,
        period=period,
        period_end=end,
        mean=mean,
        low=number(fields.get("low")),
        high=number(fields.get("high")),
        analysts=analysts,
        year_ago=number(fields.get(year_ago_key)),
        currency=fields.get(currency_key) or None,
    )


def _trend(
    trend: list, as_of: date
) -> tuple[tuple[Estimate, ...], tuple[TrendPoint, ...]]:
    estimates: dict[tuple, Estimate] = {}
    points: dict[tuple, TrendPoint] = {}
    for entry in trend:
        if not isinstance(entry, dict):
            continue
        label = entry.get("period")
        if label == LONG_TERM_LABEL:
            growth = number(entry.get("growth"))
            if growth is not None:
                rate = Estimate(EPS_GROWTH_LONG_TERM, LONG_TERM, None, growth)
                estimates.setdefault(rate.group, rate)
            continue
        span = SPANS.get(str(label))
        end = day_of(entry.get("endDate"))
        if span is None or end is None:
            continue
        eps = _estimate(
            EPS,
            span,
            end,
            entry.get("earningsEstimate"),
            "yearAgoEps",
            "earningsCurrency",
        )
        revenue = _estimate(
            REVENUE,
            span,
            end,
            entry.get("revenueEstimate"),
            "yearAgoRevenue",
            "revenueCurrency",
        )
        for estimate in (eps, revenue):
            if estimate is not None:
                estimates.setdefault(estimate.group, estimate)
        eps_trend = entry.get("epsTrend") or {}
        currency = eps_trend.get("epsTrendCurrency") or (eps and eps.currency) or None
        for key, days in TREND_DAYS:
            mean = number(eps_trend.get(key))
            if mean is not None:
                point = TrendPoint(
                    EPS, span, end, as_of - timedelta(days=days), mean, currency
                )
                points.setdefault((point.group, point.day), point)
    return tuple(estimates.values()), tuple(points.values())


def _actuals(result: dict) -> tuple[Actual, ...]:
    history = (result.get("earningsHistory") or {}).get("history") or []
    chart = ((result.get("earnings") or {}).get("earningsChart") or {}).get(
        "quarterly"
    ) or []
    by_end: dict[date, dict[str, Any]] = {}
    for q in chart:
        end = day_of(q.get("periodEndDate")) if isinstance(q, dict) else None
        if end is not None:
            by_end[end] = {
                "reported_on": day_of(q.get("reportedDate")),
                "actual": number(q.get("actual")),
                "estimate": number(q.get("estimate")),
                "currency": None,
            }
    for h in history:
        end = day_of(h.get("quarter")) if isinstance(h, dict) else None
        if end is None:
            continue
        row = by_end.setdefault(
            end, {"reported_on": None, "actual": None, "estimate": None}
        )
        # The history's figures are the fuller ones (four decimals of the
        # consensus where the chart rounds to cents). A zero is a figure.
        for field, key in (("actual", "epsActual"), ("estimate", "epsEstimate")):
            value = number(h.get(key))
            if value is not None:
                row[field] = value
        row["currency"] = h.get("currency") or None
    return tuple(
        Actual(EPS, end, r["reported_on"], r["actual"], r["estimate"], r["currency"])
        for end, r in sorted(by_end.items())
        if r["actual"] is not None or r["estimate"] is not None
    )


def _next_earnings(result: dict) -> tuple[Optional[date], Optional[bool]]:
    earnings = (result.get("calendarEvents") or {}).get("earnings") or {}
    days = [d for d in map(day_of, earnings.get("earningsDate") or []) if d]
    estimated = earnings.get("isEarningsDateEstimate")
    return (min(days) if days else None), (
        estimated if isinstance(estimated, bool) else None
    )


def symbol_for(ticker: str) -> str:
    """Yahoo's symbol for a ticker: share classes with a dash, BRK-B for
    BRK.B."""
    return ticker.strip().upper().replace(".", "-")


def canonical(body: Any) -> bytes:
    """A response as stored: JSON with sorted keys and no spaces."""
    return json.dumps(body, sort_keys=True, separators=(",", ":")).encode()


def parse(body: Any, symbol: str, as_of: date, url: str) -> Consensus:
    """A quoteSummary response as a :class:`Consensus`."""
    summary = (body or {}).get("quoteSummary") or {}
    results = summary.get("result") or []
    if summary.get("error") or not results:
        description = (summary.get("error") or {}).get("description") or "no result"
        raise ProviderError(f"{symbol}: {description}")
    result = results[0] or {}
    trend = (result.get("earningsTrend") or {}).get("trend") or []
    estimates, points = _trend(trend, as_of)
    actuals = _actuals(result)
    # A year's results come out with its fourth quarter's, whose actual
    # Yahoo dates by the same month end, so one lookup serves both spans.
    reported = {a.period_end: a.reported_on for a in actuals if a.reported_on}
    points = tuple(
        p
        for p in points
        if p.period_end not in reported or p.day < reported[p.period_end]
    )
    next_earnings, estimated = _next_earnings(result)
    return Consensus(
        symbol=symbol,
        as_of=as_of,
        estimates=estimates,
        trend=points,
        actuals=actuals,
        next_earnings=next_earnings,
        next_earnings_estimated=estimated,
        payload=canonical(body),
        url=url,
    )


def record_query(symbol: str, offset: int) -> dict[str, Any]:
    """The record's request for one page of ``symbol``'s quarters."""
    return {
        "size": RECORD_PAGE,
        "offset": offset,
        "sortField": "startdatetime",
        "sortType": "DESC",
        "entityIdType": "earnings",
        "includeFields": list(RECORD_FIELDS),
        "query": {"operator": "eq", "operands": ["ticker", symbol]},
    }


def _record_rows(page: Any) -> tuple[Optional[int], list[dict[str, Any]]]:
    """A page's total and its rows, each by column id."""
    results = ((page or {}).get("finance") or {}).get("result") or []
    if not results:
        return None, []
    result = results[0] or {}
    total = result.get("total")
    rows: list[dict[str, Any]] = []
    for document in result.get("documents") or []:
        columns = [c.get("id") for c in document.get("columns") or []]
        for values in document.get("rows") or []:
            rows.append(dict(zip(columns, values)))
    return (total if isinstance(total, int) else None), rows


def _reported_day(stamp: Any) -> Optional[date]:
    if not isinstance(stamp, str):
        return None
    try:
        moment = datetime.fromisoformat(stamp.replace("Z", "+00:00"))
    except ValueError:
        return None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    return moment.astimezone(NEW_YORK).date()


def parse_record(
    pages: list[Any],
    symbol: str,
    as_of: date,
    url: str,
    currency: Optional[str] = None,
) -> Record:
    """The record's pages as a :class:`Record`: one report per day, the
    first listed; an event that is not a quarter's results, a date Yahoo
    only expects, and a row with neither figure are left out. ``currency``
    is the listing's EPS currency, which the record does not name."""
    reports: dict[date, Report] = {}
    for page in pages:
        for row in _record_rows(page)[1]:
            event = row.get("eventtype")
            if event is not None and str(event) != EARNINGS_EVENT:
                continue
            if row.get("dateisestimate") is True:
                continue
            day = _reported_day(row.get("startdatetime"))
            actual, estimate = number(row.get("epsactual")), number(
                row.get("epsestimate")
            )
            if day is None or (actual is None and estimate is None):
                continue
            reports.setdefault(day, Report(EPS, day, actual, estimate, currency))
    return Record(
        symbol=symbol,
        as_of=as_of,
        reports=tuple(sorted(reports.values(), key=lambda r: r.reported_on)),
        payload=canonical({"pages": pages}),
        url=url,
    )


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class YahooEstimates:
    """:class:`~.provider.EstimatesProvider` over Yahoo's quoteSummary."""

    name = NAME

    def __init__(
        self,
        client: Optional[Client] = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self.client = client or Client()
        self.clock = clock
        # The crumb goes with the cookie of the client's session, which is
        # one per thread; so is the crumb.
        self._local = threading.local()

    def symbol_for(self, ticker: str) -> str:
        return symbol_for(ticker)

    def crumb(self, renew: bool = False) -> str:
        """This thread's crumb, fetched with a fresh cookie when it has none
        or ``renew`` asks."""
        crumb = getattr(self._local, "crumb", None)
        if crumb and not renew:
            return str(crumb)
        self.client.visit(COOKIE_URL)
        try:
            text = self.client.get_text(CRUMB_URLS).strip()
        except Unauthorized as exc:
            raise CrumbRefused(
                f"Yahoo refused a crumb ({exc}): the cookie from {COOKIE_URL} "
                "was not set, a consent page in some regions"
            ) from exc
        if not text or len(text) > 64 or any(c.isspace() or c in "<{" for c in text):
            raise CrumbRefused(f"Yahoo gave no crumb: {text[:80]!r}")
        self._local.crumb = text
        return text

    def today(self) -> date:
        """The day in New York now: the day a response stands for."""
        return self.clock().astimezone(NEW_YORK).date()

    def _with_crumb(self, fetch: Callable[[str], _T], symbol: str, what: str) -> _T:
        """``fetch(crumb)``, asked once more with a new crumb on a 401 or 403.

        Raises:
            UnknownSymbol: Yahoo answered 404.
            ProviderError: Refused with a new crumb too.
        """
        for attempt in (0, 1):
            try:
                return fetch(self.crumb(renew=attempt > 0))
            except NotFound as exc:
                raise UnknownSymbol(symbol) from exc
            except Unauthorized as exc:
                if attempt:
                    raise ProviderError(
                        f"{symbol}: {what}refused with a new crumb too ({exc})"
                    ) from exc
        raise AssertionError("unreachable")  # pragma: no cover

    def summary(self, symbol: str, modules: str = MODULES) -> tuple[Any, str]:
        """The quoteSummary response for ``symbol`` with ``modules``, as
        received, and its URL without the crumb."""
        urls = summary_urls(symbol)
        body = self._with_crumb(
            lambda crumb: self.client.get_json(
                urls, {"modules": modules, "crumb": crumb}
            ),
            symbol,
            "",
        )
        return body, f"{urls[0]}?{urlencode({'modules': modules})}"

    def consensus(self, symbol: str) -> Consensus:
        body, url = self.summary(symbol)
        return parse(body, symbol, self.today(), url)

    def batch_quote(self, symbols: Sequence[str]) -> tuple[Any, str]:
        """The batch quote of ``symbols`` (at most :data:`QUOTE_BATCH` are
        sensible), as received, and its URL without the crumb. A symbol
        Yahoo does not know is left out of the answer, not refused."""
        listed = ",".join(symbols)
        body = self._with_crumb(
            lambda crumb: self.client.get_json(
                QUOTE_URLS, {"symbols": listed, "crumb": crumb}
            ),
            listed,
            "batch quote ",
        )
        error = ((body or {}).get("quoteResponse") or {}).get("error")
        if error:
            raise ProviderError(f"batch quote: {error}")
        return body, f"{QUOTE_URLS[0]}?{urlencode({'symbols': listed})}"

    def record_pages(self, symbol: str) -> list[Any]:
        """Every page of the quarterly record of ``symbol``, as received,
        newest first in pages of :data:`RECORD_PAGE`."""
        pages: list[Any] = []
        offset = 0
        for _ in range(RECORD_PAGES):
            query = record_query(symbol, offset)
            page = self._with_crumb(
                lambda crumb: self.client.post_json(
                    RECORD_URLS,
                    query,
                    {"lang": "en-US", "region": "US", "crumb": crumb},
                ),
                symbol,
                "record ",
            )
            error = ((page or {}).get("finance") or {}).get("error")
            if error:
                raise ProviderError(f"{symbol}: record: {error}")
            total, rows = _record_rows(page)
            pages.append(page)
            offset += len(rows)
            if not rows or total is None or offset >= total:
                break
        return pages

    def record(self, symbol: str, currency: Optional[str] = None) -> Record:
        """Every quarter the record lists for ``symbol``."""
        pages = self.record_pages(symbol)
        return parse_record(pages, symbol, self.today(), RECORD_URLS[0], currency)
