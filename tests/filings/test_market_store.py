"""``make ingest`` stores a rate for each period end of a foreign filer only."""

import asyncio
from datetime import date
from decimal import Decimal

from filings.market import store
from filings.scripts import ingest

UNITS = {
    1: {"usd": 900},  # a US filer
    19: {"twd": 800, "usd": 40},  # TSMC
    25: {"twd": 300},  # another Taiwan dollar filer
    30: {"eur": 500},
}
ENDS = {
    1: [date(2024, 9, 28)],
    19: [date(2024, 12, 31), date(2025, 3, 31)],
    25: [date(2025, 3, 31), date(2025, 6, 30)],
    30: [date(2024, 12, 31)],
}


class _Rates:
    def __init__(self):
        self.asked = []
        self.upserted = []

    async def unit_counts(self, ids):
        self.asked.append(list(ids))
        return {i: UNITS[i] for i in ids if i in UNITS}

    async def period_ends(self, ids):
        return {i: ENDS[i] for i in ids if i in ENDS}

    async def upsert(self, rows):
        self.upserted.extend(rows)
        return len(rows)


class _Database:
    def __init__(self):
        self.exchange_rates = _Rates()


def _downloads(monkeypatch):
    asked = []

    def download(currency, dates):
        asked.append((currency, dates))
        return [(currency, day, Decimal("32.79")) for day in dates]

    monkeypatch.setattr(store, "download_rates", download)
    return asked


def test_only_the_asked_foreign_filers_get_rates(monkeypatch):
    asked = _downloads(monkeypatch)
    database = _Database()
    assert asyncio.run(store.store_foreign_rates(database, [19, 1, 19])) == 2
    assert database.exchange_rates.asked == [[1, 19]]
    assert asked == [("TWD", [date(2024, 12, 31), date(2025, 3, 31)])]


def test_filers_of_one_currency_share_one_download(monkeypatch):
    asked = _downloads(monkeypatch)
    asyncio.run(store.store_foreign_rates(_Database(), [30, 25, 19]))
    assert asked == [
        ("EUR", [date(2024, 12, 31)]),
        ("TWD", [date(2024, 12, 31), date(2025, 3, 31), date(2025, 6, 30)]),
    ]


def test_no_company_downloads_nothing(monkeypatch):
    monkeypatch.setattr(store, "download_rates", lambda *a: 1 / 0)
    assert asyncio.run(store.store_foreign_rates(_Database(), [])) == 0


def test_a_failing_rate_source_is_reported_and_never_stops_the_run(monkeypatch):
    def broken(currency, dates):
        raise ValueError("an odd Frankfurter body")

    monkeypatch.setattr(store, "download_rates", broken)
    assert asyncio.run(ingest._store_rates_or_report(_Database(), {19})) == 1
