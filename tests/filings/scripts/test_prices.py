"""The ``make prices-ingest`` command: its summary and exit codes."""

from __future__ import annotations

import asyncio
import contextlib
from datetime import date
from types import SimpleNamespace

import pytest

from filings.market.prices.ingest import Listing, Outcome, Probe
from filings.refresh.pipeline import RefreshFailure, RefreshReport
from filings.scripts import prices

AAPL = Listing(1, 1, "AAPL", "Nasdaq")
NVDA = Listing(8, 8, "NVDA", "Nasdaq")
GOOG = Listing(3, 2, "GOOG", "Nasdaq")
GOOGL = Listing(2, 2, "GOOGL", "Nasdaq")


def test_the_summary_lists_each_listing_and_the_totals():
    text = prices.summary(
        [
            Outcome(
                AAPL,
                "ok",
                full=True,
                inserted=11_601,
                first=date(1980, 12, 12),
                last=date(2026, 12, 23),
            ),
            Outcome(NVDA, "conflict", message="1 stored closes would move"),
        ]
    )
    lines = text.splitlines()
    assert lines[2].split()[:7] == [
        "AAPL",
        "1",
        "ok",
        "whole",
        "11601",
        "0",
        "1980-12-12",
    ]
    assert lines[3].endswith("1 stored closes would move")
    assert lines[-1] == "2 listings, 11601 bars written, 1 failed or in conflict"


def test_without_a_database_the_command_exits_2(monkeypatch):
    monkeypatch.setattr(prices, "load_dotenv", lambda: None)
    monkeypatch.delenv("DATABASE_URL", raising=False)
    assert prices.main([]) == 2


def test_company_ids_must_be_numbers(monkeypatch):
    monkeypatch.setattr(prices, "load_dotenv", lambda: None)
    monkeypatch.setenv("DATABASE_URL", "postgresql://nowhere/none")
    assert prices.main(["--companies", "apple"]) == 2


def test_an_unknown_provider_exits_2(monkeypatch):
    monkeypatch.setattr(prices, "load_dotenv", lambda: None)
    monkeypatch.setenv("DATABASE_URL", "postgresql://nowhere/none")
    assert prices.main(["--provider", "stooq"]) == 2


def test_only_the_companies_whose_prices_changed_are_refreshed(monkeypatch, capsys):
    calls = []

    async def refresh(companies, database_url, *, stages, jobs, follow=True):
        calls.append((companies, database_url, stages, jobs, follow))
        return RefreshReport(failures=[RefreshFailure(8, "prices", None, "boom")])

    monkeypatch.setattr(prices, "refresh_companies", refresh)
    outcomes = [
        Outcome(AAPL, "ok"),
        Outcome(NVDA, "ok", inserted=1, changed=True),
        Outcome(GOOG, "ok", changed=True),
        Outcome(GOOGL, "ok", actions=1, changed=True),
    ]
    report = asyncio.run(prices.refresh_changed(outcomes, "postgresql://db", jobs=3))
    # Without a store to tell what the ratios read, they follow every one.
    assert calls == [([2, 8], "postgresql://db", ["prices"], 3, True)]
    assert not report.ok
    assert capsys.readouterr().out.strip() == "prices refreshed for 1 of 2 companies"


class _Reads:
    """A store whose ratio reads move for the companies in ``moved``."""

    def __init__(self, moved):
        self.moved = set(moved)
        self.calls = 0

    async def ratio_reads(self, company_ids):
        self.calls += 1
        return {c: f"{c}-{self.calls if c in self.moved else 0}" for c in company_ids}


def test_the_ratios_run_only_where_the_prices_they_read_moved(monkeypatch, capsys):
    """A new bar inside an open fiscal period moves nothing the ratios
    read: the daily ratios take it in the query. Apple's run closed a
    quarter (a new period price); NVIDIA's added a day."""
    calls = []

    async def refresh(companies, database_url, *, stages, jobs, follow=True):
        calls.append((companies, stages, follow))
        return RefreshReport()

    monkeypatch.setattr(prices, "refresh_companies", refresh)
    outcomes = [
        Outcome(AAPL, "ok", inserted=1, changed=True),
        Outcome(NVDA, "ok", inserted=1, changed=True),
    ]
    store = _Reads(moved=[1])
    report = asyncio.run(prices.refresh_changed(outcomes, "db", 2, store))
    assert report.ok
    assert calls == [([1, 8], ["prices"], False), ([1], ["ratios"], True)]
    assert capsys.readouterr().out.splitlines()[-1] == (
        "ratios refreshed for 1 of 1 companies whose prices they read moved"
    )


def test_a_company_whose_rates_or_units_moved_gets_its_ratios_alone(monkeypatch):
    """TSMC's prices did not change, but the run stored the TWD rate of a
    closed quarter's last day: its ratios run where their hash moved, and
    its prices group does not."""
    calls = []

    async def refresh(companies, database_url, *, stages, jobs, follow=True):
        calls.append((companies, stages))
        return RefreshReport()

    monkeypatch.setattr(prices, "refresh_companies", refresh)
    outcomes = [Outcome(AAPL, "ok"), Outcome(NVDA, "ok", changed=True)]
    report = asyncio.run(
        prices.refresh_changed(outcomes, "db", 2, _Reads([19]), others={19, 20})
    )
    assert report.ok
    assert calls == [([8], ["prices"]), ([19], ["ratios"])]


def test_the_hash_before_the_run_wrote_its_actions_decides(monkeypatch):
    """A provider's correction of a dividend's amount moves only the raw
    action, which the run had stored before the prices refresh: the hash
    taken before the run is the one compared."""
    calls = []

    async def refresh(companies, database_url, *, stages, jobs, follow=True):
        calls.append((companies, stages))
        return RefreshReport()

    monkeypatch.setattr(prices, "refresh_companies", refresh)
    outcomes = [Outcome(AAPL, "ok", actions=1, changed=True)]
    # The store already holds the corrected action: its hash no longer moves.
    report = asyncio.run(
        prices.refresh_changed(outcomes, "db", 2, _Reads([]), before={1: "old"})
    )
    assert report.ok
    assert calls == [([1], ["prices"]), ([1], ["ratios"])]


def test_a_company_whose_prices_failed_gets_no_ratios(monkeypatch):
    calls = []

    async def refresh(companies, database_url, *, stages, jobs, follow=True):
        calls.append((companies, stages))
        if stages == ["prices"]:
            return RefreshReport(failures=[RefreshFailure(1, "prices", None, "boom")])
        return RefreshReport()

    monkeypatch.setattr(prices, "refresh_companies", refresh)
    outcomes = [Outcome(AAPL, "ok", changed=True), Outcome(NVDA, "ok", changed=True)]
    report = asyncio.run(prices.refresh_changed(outcomes, "db", 2, _Reads([1, 8])))
    assert not report.ok
    assert calls == [([1, 8], ["prices"]), ([8], ["ratios"])]


def test_nothing_changed_refreshes_nothing(monkeypatch):
    async def refresh(*args, **kwargs):
        raise AssertionError("no company changed")

    monkeypatch.setattr(prices, "refresh_companies", refresh)
    report = asyncio.run(prices.refresh_changed([Outcome(AAPL, "ok")], "db"))
    assert report.ok


def test_probe_and_full_do_not_go_together(monkeypatch):
    monkeypatch.setattr(prices, "load_dotenv", lambda: None)
    monkeypatch.setenv("DATABASE_URL", "postgresql://nowhere/none")
    assert prices.main(["--probe", "--full"]) == 2


def test_each_probe_says_what_it_found_and_what_it_left():
    friday, thursday = date(2026, 12, 24), date(2026, 12, 23)
    text = prices.probe_lines(
        [
            Probe("Nasdaq", AAPL, thursday, thursday, (NVDA, GOOG)),
            Probe("NYSE", GOOGL, thursday, friday, (NVDA,)),
            Probe("Other", NVDA, thursday, None, ()),
        ]
    )
    assert text.splitlines() == [
        "probe Nasdaq: AAPL has no final day after 2026-12-23; 2 listings not asked",
        "probe NYSE: GOOGL is final through 2026-12-24, stored 2026-12-23; "
        "its 1 other listings asked",
        "probe Other: NVDA failed; its 0 other listings asked anyway",
    ]


class _HeldElsewhere:
    """A database whose prices lock another run holds."""

    def __init__(self, url):
        self.closed = False

        @contextlib.asynccontextmanager
        async def run_lock():
            yield False

        self.prices = SimpleNamespace(run_lock=run_lock)

    async def initialize(self):
        pass

    async def aclose(self):
        self.closed = True


@pytest.mark.parametrize("probe, code", [(True, 0), (False, 1)])
def test_a_run_that_finds_another_going_stops(monkeypatch, probe, code):
    monkeypatch.setattr(prices, "AsyncFilingsDatabase", _HeldElsewhere)
    exit_code = asyncio.run(
        prices.ingest(
            database_url="postgresql://db",
            tickers=[],
            companies=[],
            full=False,
            force=False,
            jobs=1,
            provider_name="yahoo",
            probe=probe,
        )
    )
    assert exit_code == code


@pytest.mark.parametrize(
    "probe, changed, asked",
    [(True, False, False), (True, True, True), (False, False, True)],
)
def test_a_quiet_probe_asks_no_rate_source(monkeypatch, probe, changed, asked):
    """The schedule probes every half hour: a probe that stored no bar
    leaves the daily rates to the next run that stores one."""
    rates_asked = []

    async def resolve(store, *, tickers, companies):
        return [AAPL], []

    async def probe_listings(store, source, listings, *, force, jobs):
        return [Outcome(AAPL, "ok", changed=changed)], []

    async def update_listings(store, source, listings, *, full, force, jobs):
        return [Outcome(AAPL, "ok", changed=changed)]

    async def units(database, listings):
        return set()

    async def store_rates(database, listings):
        rates_asked.append(listings)
        return prices.ListingRates(changed=set(), failed=set())

    async def refresh(outcomes, database_url, jobs, store, *, before, others):
        return RefreshReport()

    async def ratio_reads(company_ids):
        return {}

    monkeypatch.setattr(prices, "resolve_listings", resolve)
    monkeypatch.setattr(prices, "probe_listings", probe_listings)
    monkeypatch.setattr(prices, "update_listings", update_listings)
    monkeypatch.setattr(prices, "_store_listing_units", units)
    monkeypatch.setattr(prices, "store_listing_rates", store_rates)
    monkeypatch.setattr(prices, "refresh_changed", refresh)
    monkeypatch.setattr(prices, "probe_lines", lambda probes: "")
    database = SimpleNamespace(prices=SimpleNamespace(ratio_reads=ratio_reads))
    code = asyncio.run(
        prices._ingest(
            database,
            None,
            database_url="db",
            tickers=[],
            companies=[],
            full=False,
            force=False,
            jobs=1,
            probe=probe,
        )
    )
    assert code == 0
    assert bool(rates_asked) is asked
