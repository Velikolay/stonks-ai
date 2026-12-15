"""``make ingest`` stores a rate for each period end of a foreign filer only."""

import asyncio
from datetime import date
from decimal import Decimal

from filings.market import store


class _Rates:
    def __init__(self):
        self.upserted = []

    async def unit_counts(self, ids):
        return {1: {"usd": 900}, 19: {"twd": 800, "usd": 40}}

    async def period_ends(self, ids):
        return {1: [date(2024, 9, 28)], 19: [date(2024, 12, 31), date(2025, 3, 31)]}

    async def upsert(self, rows):
        self.upserted.extend(rows)
        return len(rows)


class _Database:
    def __init__(self):
        self.exchange_rates = _Rates()


def test_only_a_foreign_filers_period_ends_get_rates(monkeypatch):
    asked = []

    def download(currency, dates):
        asked.append((currency, dates))
        return [(currency, day, Decimal("32.79")) for day in dates]

    monkeypatch.setattr(store, "download_rates", download)
    database = _Database()
    assert asyncio.run(store.store_foreign_rates(database, [19, 1, 19])) == 2
    assert asked == [("TWD", [date(2024, 12, 31), date(2025, 3, 31)])]
    assert [row[1] for row in database.exchange_rates.upserted] == [
        date(2024, 12, 31),
        date(2025, 3, 31),
    ]


def test_no_company_downloads_nothing(monkeypatch):
    monkeypatch.setattr(store, "download_rates", lambda *a: 1 / 0)
    assert asyncio.run(store.store_foreign_rates(_Database(), [])) == 0
