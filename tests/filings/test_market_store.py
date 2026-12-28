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


# --- The daily rates of the priced listings (``make prices-ingest``) -------

from datetime import timedelta  # noqa: E402

from filings.db.prices import SeriesState  # noqa: E402


def _state(ticker_id, currency, first):
    return SeriesState(
        ticker_id, "yahoo", "X", currency, first, None, None, None, None, "ok", None
    )


class _Prices:
    def __init__(self, series):
        self._series = series

    async def all_series(self):
        return self._series


class _StoredRates(_Rates):
    def __init__(self, stored=None):
        super().__init__()
        self.stored = stored or {}

    async def series(self, currencies, start, end):
        return {
            c: sorted((d, v) for d, v in self.stored.get(c, {}).items())
            for c in currencies
            if c in self.stored
        }


class _PricedDatabase:
    def __init__(self, series, stored=None):
        self.exchange_rates = _StoredRates(stored)
        self.prices = _Prices(series)


def _weekdays(start, end):
    day, out = start, []
    while day <= end:
        if day.weekday() < 5:
            out.append(day)
        day += timedelta(days=1)
    return out


def test_a_listing_in_another_currency_gets_daily_rates_from_its_first_bar(
    monkeypatch,
):
    """TSMC's ADS in dollars beside statements in TWD, Apple's shares in
    dollars beside its own: only TWD is downloaded, from TSMC's first bar
    (its source, H.10, starts in 2000), and only rows that are new or moved
    are written."""
    asked = []

    def download(currency, start, end):
        asked.append((currency, start, end))
        return [
            (currency, date(2024, 12, 30), Decimal("32.75000000")),
            (currency, date(2024, 12, 31), Decimal("32.79000000")),
        ]

    monkeypatch.setattr(store, "daily_rates", download)
    database = _PricedDatabase(
        {
            1: _state(1, "USD", date(1980, 12, 12)),
            2: _state(2, "USD", date(1997, 10, 9)),
            3: _state(3, None, None),
        },
        stored={"TWD": {date(2024, 12, 31): Decimal("32.79")}},
    )
    done = asyncio.run(
        store.store_listing_rates(
            database, {1: 1, 2: 19, 3: 30}, today=date(2025, 1, 2)
        )
    )
    assert asked == [("TWD", date(1997, 10, 9), date(2025, 1, 2))]
    assert database.exchange_rates.upserted == [
        ("TWD", date(2024, 12, 30), Decimal("32.75000000"))
    ]
    assert done == store.ListingRates(changed={19}, failed=set())


def test_a_daily_series_is_topped_up_and_period_ends_alone_are_not():
    start = date(2000, 1, 3)
    daily = {day: Decimal(30) for day in _weekdays(start, date(2024, 12, 31))}
    assert store.top_up_from("TWD", daily, date(1997, 10, 9)) == date(2024, 12, 1)
    ends = {date(y, 12, 31): Decimal(30) for y in range(2015, 2025)}
    assert store.top_up_from("TWD", ends, date(1997, 10, 9)) is None
    assert store.top_up_from("TWD", {}, start) is None


def test_a_failing_source_is_reported_and_the_others_are_stored(monkeypatch):
    def download(currency, start, end):
        if currency == "TWD":
            raise ValueError("H.10 answered with no table")
        return [(currency, date(2024, 12, 31), Decimal("0.96000000"))]

    monkeypatch.setattr(store, "daily_rates", download)
    database = _PricedDatabase(
        {2: _state(2, "USD", date(1997, 10, 9)), 4: _state(4, "USD", date(1995, 3, 15))}
    )
    done = asyncio.run(
        store.store_listing_rates(database, {2: 19, 4: 30}, today=date(2025, 1, 2))
    )
    assert done == store.ListingRates(changed={30}, failed={"TWD"})
