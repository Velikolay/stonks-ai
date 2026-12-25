"""Daily bars from Yahoo's chart endpoint, as traded.

``/v8/finance/chart/<symbol>?period1=&period2=&interval=1d&events=div,splits``
answers a listing's whole history in one request (Apple's 11,600 days
since 1980 in about 1.3 MB). No key is needed, no limit is published, and
its terms allow personal use only (docs/market-data.md).

What it serves, and what this adapter does with it:

- Prices, volume and dividends are adjusted for every split after their
  day, though not for dividends (Apple's close of 2020-08-28 comes as
  124.8075; it traded at 499.23). Each is put back on its own day's share
  count with the splits of the same response, and with the splits a
  company's ``price-splits.csv`` knows Yahoo applied without listing
  (ASML's 77-for-100 consolidation of November 2012).
- The adjusted prices are rounded to six decimals and sent as 32-bit
  floats. Un-adjusting multiplies both errors by the split factor, so a
  price keeps the decimals that survive them (:func:`decimals`): on all 21
  listings every close since US decimalization then lands on a whole cent,
  or on a half cent where one traded (SoFi's 5.925).
- A bar whose session has not ended, or whose close Yahoo has not
  published, is not final: the half-day session of 2026-12-24 still read a
  null close a day later.
"""

from __future__ import annotations

import math
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Any, Callable, Optional, Sequence
from urllib.parse import quote
from zoneinfo import ZoneInfo

from filings.models.prices import DIVIDEND, SPLIT, PriceAction, PriceBar

from ..http import Client, NotFound
from .adjust import later_split_factors, with_unlisted
from .provider import History, ProviderError, UnknownSymbol

NAME = "yahoo"
HOSTS = ("query1", "query2")

#: ``period1`` of a whole history: 1900-01-01. Zero would stop at 1970.
EARLIEST = -2_208_988_800

#: How long after the session's end its bar is final: the closing auction's
#: print and the day's volume settle in the minutes after the bell.
SETTLE = timedelta(minutes=30)

#: Yahoo rounds its adjusted prices to six decimals (half of 1e-6) and sends
#: them as 32-bit floats (2^-24 of the value).
_ROUNDED = 5e-7
_FLOAT32 = 2.0**-24
#: ``raw.price_bars`` stores six decimals.
MAX_DECIMALS = 6


def _stamp(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())


def chart_url(
    symbol: str,
    start: Optional[date],
    end: date,
    host: str = HOSTS[0],
    events: bool = True,
) -> str:
    """The chart request for daily bars from ``start`` through ``end``."""
    period1 = EARLIEST if start is None else _stamp(start)
    # period2 is exclusive: the end date's bar needs the next midnight.
    period2 = _stamp(end) + 86_400
    url = (
        f"https://{host}.finance.yahoo.com/v8/finance/chart/{quote(symbol, safe='')}"
        f"?period1={period1}&period2={period2}&interval=1d"
    )
    return url + "&events=div%2Csplits" if events else url


def decimals(value: float, factor: Decimal) -> int:
    """The decimals of ``value`` times ``factor`` that Yahoo's precision
    supports: its error, ``factor`` times the six-decimal rounding and the
    32-bit float, must stay under half the last digit kept."""
    error = float(factor) * (_ROUNDED + abs(value) * _FLOAT32)
    return max(0, min(MAX_DECIMALS, math.floor(-math.log10(2 * error))))


def _scaled(value: float, factor: Decimal, places: int) -> Decimal:
    return (Decimal(repr(value)) * factor).quantize(Decimal(1).scaleb(-places))


def _number(value: float) -> Decimal:
    """A split's share count as given (4.0 is 4, 1998.0 is 1998)."""
    number = Decimal(repr(value))
    return number.quantize(Decimal(1)) if number == number.to_integral() else number


def _day(stamp: int, zone: ZoneInfo) -> date:
    return datetime.fromtimestamp(stamp, zone).date()


def _listed_splits(events: dict, zone: ZoneInfo) -> list[PriceAction]:
    splits = [
        PriceAction(
            ex_date=_day(int(s["date"]), zone),
            kind=SPLIT,
            new_shares=_number(s["numerator"]),
            old_shares=_number(s["denominator"]),
        )
        for s in (events.get("splits") or {}).values()
        if s.get("numerator") and s.get("denominator")
    ]
    return sorted(splits, key=lambda s: s.ex_date)


def _dividends(
    events: dict, zone: ZoneInfo, splits: Sequence[PriceAction]
) -> list[PriceAction]:
    # Two dividends of one day (a special beside the regular) are one action.
    by_day: dict[date, float] = {}
    for d in (events.get("dividends") or {}).values():
        if d.get("amount"):
            day = _day(int(d["date"]), zone)
            by_day[day] = by_day.get(day, 0.0) + float(d["amount"])
    raw = sorted(by_day.items())
    factors = later_split_factors([day for day, _ in raw], splits)
    return [
        PriceAction(
            ex_date=day,
            kind=DIVIDEND,
            amount=_scaled(amount, factor, decimals(amount, factor)),
        )
        for (day, amount), factor in zip(raw, factors)
    ]


def _final_through(
    days: Sequence[date], meta: dict, zone: ZoneInfo, now: datetime
) -> Optional[date]:
    """The last of ``days`` (complete bars, ascending) that is final."""
    if not days:
        return None
    last = days[-1]
    before = days[-2] if len(days) > 1 else None
    regular = (meta.get("currentTradingPeriod") or {}).get("regular") or {}
    start, end = regular.get("start"), regular.get("end")
    if start is None or end is None:
        return last if last < now.astimezone(zone).date() else before
    session_day = _day(int(start), zone)
    if last < session_day:
        return last
    closed = now.timestamp() >= int(end) + SETTLE.total_seconds() and int(
        meta.get("regularMarketTime") or 0
    ) >= int(end)
    return last if last == session_day and closed else before


def parse(
    body: Any,
    symbol: str,
    start: Optional[date],
    end: date,
    unlisted: Sequence[PriceAction] = (),
    now: Optional[datetime] = None,
) -> History:
    """A chart response as a :class:`History` on the days' own share counts."""
    chart = (body or {}).get("chart") or {}
    results = chart.get("result") or []
    if chart.get("error") or not results:
        description = (chart.get("error") or {}).get("description") or "no result"
        raise ProviderError(f"{symbol}: {description}")
    result = results[0]
    meta = result.get("meta") or {}
    if meta.get("dataGranularity") != "1d":
        raise ProviderError(
            f"{symbol}: bars of {meta.get('dataGranularity')!r}, not daily"
        )
    if not meta.get("exchangeTimezoneName"):
        raise ProviderError(f"{symbol}: no exchange time zone")
    zone = ZoneInfo(meta["exchangeTimezoneName"])
    events = result.get("events") or {}
    listed = _listed_splits(events, zone)
    splits, _ = with_unlisted(listed, unlisted)

    quotes = ((result.get("indicators") or {}).get("quote") or [{}])[0] or {}
    columns = {
        k: quotes.get(k) or [] for k in ("open", "high", "low", "close", "volume")
    }
    adjusted_column = (
        ((result.get("indicators") or {}).get("adjclose") or [{}])[0] or {}
    ).get("adjclose") or []
    rows: dict[date, tuple[float, float, float, float, int]] = {}
    adjusted: dict[date, float] = {}
    for i, stamp in enumerate(result.get("timestamp") or []):
        o, h, low, c, v = (
            columns[k][i] if i < len(columns[k]) else None
            for k in ("open", "high", "low", "close", "volume")
        )
        if o is None or h is None or low is None or c is None:
            continue  # no trade printed, or a close not yet published
        day = _day(int(stamp), zone)
        rows[day] = (o, h, low, c, int(v or 0))
        if i < len(adjusted_column) and adjusted_column[i] is not None:
            adjusted[day] = float(adjusted_column[i])
    days = sorted(rows)

    bars = []
    for day, factor in zip(days, later_split_factors(days, splits)):
        o, h, low, c, v = rows[day]
        # One precision per bar, from its highest price, so rounding keeps
        # the low and high around the open and close.
        places = decimals(max(o, h, low, c), factor)
        bars.append(
            PriceBar(
                day=day,
                open=_scaled(o, factor, places),
                high=_scaled(h, factor, places),
                low=_scaled(low, factor, places),
                close=_scaled(c, factor, places),
                volume=int((Decimal(v) / factor).to_integral_value()),
            )
        )

    final = _final_through(days, meta, zone, now or datetime.now(timezone.utc))

    def in_window(day: date) -> bool:
        return (start is None or day >= start) and day <= end

    window = tuple(b for b in bars if in_window(b.day))
    if final is not None and final > end:
        final = window[-1].day if window else None
    actions = tuple(
        a
        for a in sorted(
            listed + _dividends(events, zone, splits),
            key=lambda a: (a.ex_date, a.kind),
        )
        if in_window(a.ex_date)
    )
    return History(
        symbol=symbol,
        currency=meta.get("currency"),
        bars=window,
        actions=actions,
        final_through=final,
        adjusted_closes={b.day: adjusted[b.day] for b in window if b.day in adjusted},
    )


def _utc_now() -> datetime:
    return datetime.now(timezone.utc)


class YahooChart:
    """:class:`~.provider.PriceProvider` over Yahoo's chart endpoint."""

    name = NAME

    def __init__(
        self,
        client: Optional[Client] = None,
        clock: Callable[[], datetime] = _utc_now,
    ) -> None:
        self.client = client or Client()
        self.clock = clock

    def symbol_for(self, ticker: str) -> str:
        # Yahoo writes share classes with a dash: BRK-B for BRK.B.
        return ticker.strip().upper().replace(".", "-")

    def history(
        self,
        symbol: str,
        start: Optional[date],
        end: date,
        unlisted: Sequence[PriceAction] = (),
    ) -> History:
        urls = [chart_url(symbol, start, end, host) for host in HOSTS]
        try:
            body = self.client.get_json(urls)
        except NotFound as exc:
            raise UnknownSymbol(symbol) from exc
        return parse(body, symbol, start, end, unlisted, self.clock())
