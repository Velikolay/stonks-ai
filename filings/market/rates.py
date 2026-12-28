"""Download USD exchange rates: a daily series per currency, and the rate
of each statement period end from it.

One source per currency, so the daily rates the ratios convert prices by
and the period-end rates the API converts statements by never disagree:

- the ECB's reference rates, through Frankfurter, for every currency the
  ECB publishes (the euro from 1999), in one request for a span;
- the Federal Reserve's H.10 history for a currency the ECB does not
  publish (the Taiwan dollar, from 2000): one page per currency, noon
  buying rates in New York, published weekly. The days after its last
  week take Yahoo's daily close, and H.10's rate replaces each once it is
  published;
- Yahoo's daily close otherwise.

A weekend or holiday has no row: a reader takes the latest rate on or
before its day, within ``LOOKBACK_DAYS``.
"""

import logging
import re
from datetime import date, datetime, timedelta, timezone, tzinfo
from decimal import Decimal
from typing import Dict, Iterable, List, Optional, Tuple
from zoneinfo import ZoneInfo

import requests

from filings.exchange_rates import LOOKBACK_DAYS

from .http import session as new_session

logger = logging.getLogger(__name__)

#: One stored rate: currency, the rate's own date, units per one US dollar.
RateRow = Tuple[str, date, Decimal]


FRANKFURTER = "https://api.frankfurter.app"

#: The H.10 history page of each currency read from it, and whether the
#: page quotes the currency per US dollar (else US dollars per unit, as
#: for the euro and the pound).
H10_PAGES: Dict[str, Tuple[str, bool]] = {"TWD": ("ta", True)}
H10_URL = "https://www.federalreserve.gov/releases/h10/hist/dat00_{page}.htm"
#: A row of an H.10 history page: the day, then the rate or ``ND`` (no data).
_H10_ROW = re.compile(
    r"<th[^>]*>\s*([0-9]{1,2}-[A-Z]{3}-[0-9]{2})\s*</th>\s*"
    r"<td[^>]*>\s*([0-9.]+|ND)\s*</td>"
)


#: The scale of ``core.usd_exchange_rates.units_per_usd``.
_RATE_PLACES = Decimal("0.00000001")
#: The first day each source prints: a stored series that is daily from
#: there (or from the first day asked, if later) is only topped up.
ECB_FIRST_DAY = date(1999, 1, 4)
H10_FIRST_DAY = date(2000, 1, 3)


class _UnsupportedCurrency(Exception):
    """Frankfurter does not publish this currency."""


def _frankfurter_series(
    session: requests.Session, currency: str, start: date, end: date
) -> List[RateRow]:
    """Download the ECB rates from ``start`` through ``end``, per US dollar.

    Raises:
        _UnsupportedCurrency: The series does not publish this currency.
    """
    url = (
        f"{FRANKFURTER}/{start.isoformat()}..{end.isoformat()}"
        f"?from=USD&to={currency}"
    )
    response = session.get(url, timeout=60)
    if response.status_code in (404, 422):
        raise _UnsupportedCurrency(currency)
    response.raise_for_status()
    rows: List[RateRow] = []
    for raw_date, rates in sorted((response.json().get("rates") or {}).items()):
        value = (rates or {}).get(currency)
        day = date.fromisoformat(raw_date)
        if value in (None, 0) or not start <= day <= end:
            continue
        rows.append((currency, day, Decimal(str(value))))
    return rows


def h10_rows(currency: str, page: str, per_usd: bool) -> List[RateRow]:
    """The rates an H.10 history page prints, per US dollar."""
    rows: List[RateRow] = []
    for raw_date, raw_value in _H10_ROW.findall(page):
        if raw_value == "ND" or Decimal(raw_value) == 0:
            continue
        day = datetime.strptime(raw_date.title(), "%d-%b-%y").date()
        value = Decimal(raw_value)
        if not per_usd:
            value = (Decimal(1) / value).quantize(_RATE_PLACES)
        rows.append((currency, day, value))
    return rows


def _h10_series(
    session: requests.Session, currency: str, start: date, end: date
) -> List[RateRow]:
    """Download the H.10 rates from ``start`` through ``end``."""
    page, per_usd = H10_PAGES[currency]
    response = session.get(H10_URL.format(page=page), timeout=60)
    response.raise_for_status()
    rows = h10_rows(currency, response.text, per_usd)
    if not rows:
        # A page that reads as no rates is a source that failed (its layout
        # changed), not a span H.10 has not published: falling to Yahoo for
        # the whole span would replace the stored H.10 rates.
        raise requests.RequestException(
            f"H.10 page {H10_URL.format(page=page)} holds no {currency} rates"
        )
    return [row for row in rows if start <= row[1] <= end]


def _yahoo_window(
    session: requests.Session, currency: str, start: date, end: date, host: str
) -> List[RateRow]:
    """Download daily closes from ``start`` through ``end``."""
    period_start = int(
        datetime(start.year, start.month, start.day, tzinfo=timezone.utc).timestamp()
    )
    # period2 is exclusive, so the end date's bar needs the following midnight.
    period_end = (
        int(datetime(end.year, end.month, end.day, tzinfo=timezone.utc).timestamp())
        + 86400
    )
    nonce = int(datetime.now(timezone.utc).timestamp() * 1000)
    url = (
        f"https://{host}.finance.yahoo.com/v8/finance/chart/"
        f"{currency}=X?period1={period_start}&period2={period_end}"
        f"&interval=1d&cb={nonce}"
    )
    response = session.get(url, timeout=60)
    response.raise_for_status()
    result = (response.json().get("chart") or {}).get("result") or [None]
    chart = result[0] or {}
    timestamps = chart.get("timestamp") or []
    quotes = (chart.get("indicators") or {}).get("quote") or [{}]
    closes = (quotes[0] or {}).get("close") or []
    # A bar is stamped at its day's midnight in the exchange's zone (23:00
    # UTC the day before in British summer time), and the day still trading
    # at its latest print: a Monday's on Sunday evening. So a bar is dated
    # there, and the exchange's own day, the rate so far, is left out.
    zone = _exchange_zone((chart.get("meta") or {}).get("exchangeTimezoneName"))
    today = datetime.now(zone).date()
    rows: List[RateRow] = []
    for timestamp, close in zip(timestamps, closes):
        if close in (None, 0):
            continue
        rate_date = datetime.fromtimestamp(timestamp, zone).date()
        if rate_date < start or rate_date > end or rate_date >= today:
            continue
        rows.append((currency, rate_date, Decimal(str(close))))
    return rows


def _exchange_zone(name: object) -> tzinfo:
    """The chart's exchange time zone (Europe/London for Yahoo's currency
    pairs), else UTC."""
    if not isinstance(name, str) or not name:
        return timezone.utc
    try:
        return ZoneInfo(name)
    except (KeyError, ValueError):
        return timezone.utc


def _yahoo_series(
    session: requests.Session, currency: str, start: date, end: date
) -> List[RateRow]:
    """Download Yahoo's daily closes from ``start`` through ``end``, at
    most yesterday's: today's bar is the market's rate so far, and on a
    weekend a partial bar of the week to come.

    A host that answers with no closes is asked of the other, as one that
    fails is.

    Raises:
        requests.RequestException: Both hosts failed.
    """
    end = min(end, date.today() - timedelta(days=1))
    if start > end:
        return []
    failure: Optional[requests.RequestException] = None
    answered = False
    for host in ("query1", "query2"):
        try:
            rows = _yahoo_window(session, currency, start, end, host)
        except requests.RequestException as exc:
            logger.warning(
                "Close rates failed for %s from %s to %s on %s",
                currency,
                start,
                end,
                host,
            )
            failure = exc
            continue
        if rows:
            return rows
        answered = True
    if answered or failure is None:
        return []
    raise failure


def daily_rates(
    currency: str,
    start: date,
    end: date,
    session: Optional[requests.Session] = None,
) -> List[RateRow]:
    """Download the currency's daily rates from ``start`` through ``end``
    (at most today), per US dollar, from its one source (module docstring).

    Returns one row per day the source prints, in date order. Where the
    days after H.10's last week cannot be read, H.10's rows alone.

    Raises:
        requests.RequestException: The currency's source failed.
    """
    return _stored_scale(_daily_rows(currency, start, end, session))


def _daily_rows(
    currency: str, start: date, end: date, session: Optional[requests.Session]
) -> List[RateRow]:
    end = min(end, date.today())
    if start > end:
        return []
    http = session or new_session()
    if currency not in H10_PAGES:
        try:
            return _frankfurter_series(http, currency, start, end)
        except _UnsupportedCurrency:
            return _yahoo_series(http, currency, start, end)
    rows = _h10_series(http, currency, start, end)
    last = max((row[1] for row in rows), default=start - timedelta(days=1))
    if last < end:
        try:
            rows += _yahoo_series(http, currency, last + timedelta(days=1), end)
        except requests.RequestException:
            logger.warning("No %s rates after H.10's last day, %s", currency, last)
    return sorted(rows, key=lambda row: row[1])


def _stored_scale(rows: List[RateRow]) -> List[RateRow]:
    """Rates at the stored column's scale, so a download compares equal to
    the row it stored (Yahoo's closes are floats of 15 digits)."""
    return [(c, day, value.quantize(_RATE_PLACES)) for c, day, value in rows]


def download_rates(
    currency: str,
    period_ends: Iterable[date],
    session: Optional[requests.Session] = None,
) -> List[RateRow]:
    """Download the rate for each period end, from the currency's daily
    series (:func:`daily_rates`).

    Args:
        currency: ISO currency code.
        period_ends: Statement period ends that need a rate. Dates after today
            are skipped.
        session: HTTP session to reuse.

    Returns:
        One observation per rate date: the latest on or before each period
        end, within ``LOOKBACK_DAYS``. A weekend shares the previous business
        day's row. Empty when the source fails, which is logged.
    """
    dates = sorted({day for day in period_ends if day <= date.today()})
    if not dates:
        return []
    try:
        series = daily_rates(
            currency, dates[0] - timedelta(days=LOOKBACK_DAYS), dates[-1], session
        )
    except requests.RequestException:
        logger.exception("%s rates failed", currency)
        return []
    by_date: Dict[date, RateRow] = {}
    at = 0
    for day in dates:
        while at < len(series) and series[at][1] <= day:
            at += 1
        if at and (day - series[at - 1][1]).days <= LOOKBACK_DAYS:
            by_date[series[at - 1][1]] = series[at - 1]
        else:
            logger.warning("No %s rate for %s", currency, day.isoformat())
    return [by_date[rate_date] for rate_date in sorted(by_date)]
