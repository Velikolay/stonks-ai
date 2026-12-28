"""Store the USD rates a company's statements and its priced listings need."""

import asyncio
import logging
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from typing import Dict, Iterable, Mapping, Optional, Set

from filings.db import AsyncFilingsDatabase
from filings.fx import reporting_currency

from .rates import ECB_FIRST_DAY, H10_FIRST_DAY, H10_PAGES, daily_rates, download_rates

logger = logging.getLogger(__name__)


async def store_foreign_rates(
    database: AsyncFilingsDatabase, company_ids: Iterable[int]
) -> int:
    """Store a USD rate for each period end of the foreign issuers among
    ``company_ids``, and return how many rows were written.

    A company that reports in US dollars is skipped. An existing rate for a
    date is updated.
    """
    ids = sorted(set(company_ids))
    if not ids:
        return 0
    counts = await database.exchange_rates.unit_counts(ids)
    ends = await database.exchange_rates.period_ends(ids)
    dates_by_currency: dict[str, set[date]] = {}
    for company_id, units in counts.items():
        code = reporting_currency(units)
        if code is None:
            continue
        dates_by_currency.setdefault(code, set()).update(ends.get(company_id, []))
    rows = []
    for currency in sorted(dates_by_currency):
        dates = sorted(dates_by_currency[currency])
        logger.info("Loading %s rates for %s period ends", currency, len(dates))
        rows.extend(await asyncio.to_thread(download_rates, currency, dates))
    if not rows:
        return 0
    stored = await database.exchange_rates.upsert(rows)
    logger.info("Stored %s exchange rates", stored)
    return stored


#: A stored series that is daily is topped up from this many days before
#: its last row: H.10 publishes a week late, and Yahoo's closes of the
#: days after its last week are replaced by H.10's once it does.
TOP_UP_DAYS = 30
#: A series is daily where it holds a rate on this share of the weekdays
#: from its source's first day (or the first day asked) to its last row.
DAILY_SHARE = 0.9


@dataclass(frozen=True)
class ListingRates:
    """What :func:`store_listing_rates` did."""

    #: The companies some of whose listings' rates were written or changed.
    changed: Set[int]
    #: The currencies whose source failed.
    failed: Set[str]


def _weekdays(start: date, end: date) -> int:
    days = (end - start).days + 1
    weeks, rest = divmod(max(days, 0), 7)
    extra = sum(1 for i in range(rest) if (start + timedelta(days=i)).weekday() < 5)
    return weeks * 5 + extra


def top_up_from(
    currency: str, stored: Mapping[date, Decimal], start: date
) -> Optional[date]:
    """The day to download from where the stored series is already daily
    from ``start`` (or its source's first day, if later): ``TOP_UP_DAYS``
    before its last row. None where it is not, so the whole span is
    downloaded: the period-end rates ``make ingest`` stores alone are not."""
    if not stored:
        return None
    first = max(start, H10_FIRST_DAY if currency in H10_PAGES else ECB_FIRST_DAY)
    last = max(stored)
    if last < first:
        return None
    held = sum(1 for day in stored if first <= day <= last and day.weekday() < 5)
    if held < DAILY_SHARE * _weekdays(first, last):
        return None
    return last - timedelta(days=TOP_UP_DAYS)


async def store_daily_rates(
    database: AsyncFilingsDatabase,
    spans: Mapping[str, date],
    today: Optional[date] = None,
) -> tuple[Set[str], Set[str]]:
    """Store each currency's daily rates from its span's first day
    (``spans``) to today, writing only the rows that are new or moved.
    Returns the currencies written and those whose source failed."""
    end = today or date.today()
    written: Set[str] = set()
    failed: Set[str] = set()
    for currency in sorted(spans):
        start = spans[currency]
        stored = {
            day: value
            for day, value in (
                await database.exchange_rates.series([currency], start, end)
            ).get(currency, [])
        }
        since = top_up_from(currency, stored, start) or start
        try:
            rows = await asyncio.to_thread(daily_rates, currency, since, end)
        except Exception:  # noqa: BLE001 - one currency's source, reported
            logger.exception("Daily %s rates failed", currency)
            failed.add(currency)
            continue
        new = [row for row in rows if stored.get(row[1]) != row[2]]
        logger.info(
            "%s: %s daily rates read from %s, %s new or moved",
            currency,
            len(rows),
            since,
            len(new),
        )
        if new:
            await database.exchange_rates.upsert(new)
            written.add(currency)
    return written, failed


async def store_listing_rates(
    database: AsyncFilingsDatabase,
    listings: Mapping[int, int],
    today: Optional[date] = None,
) -> ListingRates:
    """Store the daily USD rates the ratios convert the priced listings
    by (``listings``: ticker id to company id): a listing whose currency
    is not its company's reporting currency needs both, from its first
    bar on (docs/ratios.md, section 5). A listing never fetched needs
    none yet."""
    company_ids = sorted(set(listings.values()))
    counts = await database.exchange_rates.unit_counts(company_ids)
    series = await database.prices.all_series()
    spans: Dict[str, date] = {}
    users: Dict[str, Set[int]] = {}
    for ticker_id, company_id in listings.items():
        state = series.get(ticker_id)
        if state is None or state.first_bar_date is None:
            continue
        reporting = reporting_currency(counts.get(company_id, {})) or "USD"
        listed = (state.currency or "USD").upper()
        if reporting == listed:
            continue
        for currency in {reporting, listed} - {"USD"}:
            spans[currency] = min(
                spans.get(currency, state.first_bar_date), state.first_bar_date
            )
            users.setdefault(currency, set()).add(company_id)
    written, failed = await store_daily_rates(database, spans, today)
    return ListingRates(
        changed={c for currency in written for c in users[currency]},
        failed=failed,
    )
