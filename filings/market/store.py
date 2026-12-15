"""Store the USD rates a company's statements need."""

import asyncio
import logging
from datetime import date
from typing import Iterable

from filings.db import AsyncFilingsDatabase
from filings.fx import reporting_currency

from .rates import download_rates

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
