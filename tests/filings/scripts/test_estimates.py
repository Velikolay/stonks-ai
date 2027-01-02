"""The ``make estimates-*`` commands: the summary, the exit codes, and a
backup file that is not one."""

from __future__ import annotations

import asyncio
import contextlib
import gzip
import json
from dataclasses import replace
from datetime import date
from decimal import Decimal
from types import SimpleNamespace

import pytest

from filings.market.estimates.ingest import Outcome
from filings.market.prices.ingest import Listing
from filings.models.estimates import StoredRow
from filings.refresh.pipeline import RefreshFailure, RefreshReport
from filings.scripts import estimates

AAPL = Listing(1, 1, "AAPL", "Nasdaq")
TSM = Listing(19, 19, "TSM", "NYSE")


def test_the_summary_lists_each_listing_and_the_totals():
    text = estimates.summary(
        [
            Outcome(
                AAPL,
                "ok",
                as_of=date(2026, 12, 26),
                served=8,
                inserted=19,
                next_earnings=date(2027, 1, 28),
                changed=True,
            ),
            Outcome(TSM, "failed", message="RuntimeError: down"),
        ]
    )
    lines = text.splitlines()
    assert lines[2].split()[:10] == [
        "AAPL",
        "1",
        "ok",
        "2026-12-26",
        "8",
        "19",
        "0",
        "0",
        "0",
        "2027-01-28",
    ]
    assert lines[3].endswith("RuntimeError: down")
    assert lines[-1] == "2 listings, 19 snapshots written, 1 failed"


def _main(monkeypatch, argv, url="postgresql://nowhere/none"):
    monkeypatch.setattr(estimates, "load_dotenv", lambda: None)
    if url is None:
        monkeypatch.delenv("DATABASE_URL", raising=False)
    else:
        monkeypatch.setenv("DATABASE_URL", url)
    return estimates.main(argv)


def test_without_a_database_the_command_exits_2(monkeypatch):
    assert _main(monkeypatch, ["ingest"], url=None) == 2


def test_wrong_arguments_exit_2(monkeypatch):
    assert _main(monkeypatch, ["ingest", "--companies", "apple"]) == 2
    assert _main(monkeypatch, ["ingest", "--provider", "zacks"]) == 2
    with pytest.raises(SystemExit):
        _main(monkeypatch, [])


def test_a_file_that_is_no_backup_is_refused(monkeypatch, tmp_path):
    other = tmp_path / "other.jsonl.gz"
    with gzip.open(other, "wt") as out:
        out.write(json.dumps({"format": "something else"}) + "\n")
    assert _main(monkeypatch, ["restore", str(other)]) == 2

    cut = tmp_path / "cut.jsonl.gz"
    with gzip.open(cut, "wt") as out:
        header = {
            "format": estimates.FORMAT,
            "version": estimates.VERSION,
            "rows": {
                "estimate_series": 1,
                "estimate_snapshots": 0,
                "estimate_actuals": 0,
                "estimate_payloads": 0,
            },
        }
        out.write(json.dumps(header) + "\n")
    with pytest.raises(estimates.EstimatesError, match="incomplete"):
        estimates.read_backup(cut)


class _HeldElsewhere:
    """A database whose estimates lock another run holds."""

    def __init__(self, url):
        @contextlib.asynccontextmanager
        async def run_lock(wait=0.0):
            yield False

        self.estimates = SimpleNamespace(run_lock=run_lock)

    async def initialize(self):
        pass

    async def aclose(self):
        pass


def test_an_ingest_that_finds_another_going_stops_quietly(monkeypatch):
    monkeypatch.setattr(estimates, "AsyncFilingsDatabase", _HeldElsewhere)
    code = asyncio.run(
        estimates.ingest(
            database_url="db", tickers=[], companies=[], jobs=1, provider_name=None
        )
    )
    assert code == 0


def test_only_the_companies_whose_estimates_changed_are_refreshed(monkeypatch, capsys):
    calls = []

    async def refresh(companies, database_url, *, stages, jobs, follow):
        calls.append((companies, database_url, stages, jobs, follow))
        return RefreshReport(failures=[RefreshFailure(19, "estimates", None, "boom")])

    monkeypatch.setattr(estimates, "refresh_companies", refresh)
    outcomes = [
        Outcome(TSM, "ok", inserted=3, changed=True),
        Outcome(AAPL, "ok", extended=12, changed=True),
        Outcome(Listing(5, 5, "TSLA", "Nasdaq"), "ok"),
        Outcome(Listing(7, 7, "NFLX", "Nasdaq"), "failed", message="down"),
    ]
    report = asyncio.run(estimates.refresh_changed(outcomes, "postgresql://db", jobs=3))
    # Without a store to say which ratios moved, they follow every company.
    assert calls == [([1, 19], "postgresql://db", ["estimates"], 3, True)]
    assert not report.ok
    assert capsys.readouterr().out.strip() == "estimates refreshed for 1 of 2 companies"


class _Restoring:
    """A database whose estimates lock is free and whose load gains every
    row of the backup."""

    def __init__(self, url):
        @contextlib.asynccontextmanager
        async def run_lock():
            yield True

        async def load(tables):
            return {name: len(rows) for name, rows in tables.items()}

        reads = iter(({1: "a", 19: "a"}, {1: "b", 19: "b"}))

        async def ratio_reads(companies):
            return next(reads)

        self.estimates = SimpleNamespace(
            run_lock=run_lock, load=load, ratio_reads=ratio_reads
        )

    async def initialize(self):
        pass

    async def aclose(self):
        pass


def test_a_restore_refreshes_every_company_the_backup_names(monkeypatch, capsys):
    tables = {
        "estimate_series": [{"company_id": 19}, {"company_id": 1}],
        "estimate_snapshots": [{"company_id": 1}, {"company_id": 19}],
        "estimate_actuals": [],
        "estimate_payloads": [{"company_id": 1}],
    }
    calls = []

    async def refresh(companies, database_url, *, stages, jobs, follow=True):
        calls.append((companies, stages))
        return RefreshReport(failures=[RefreshFailure(19, "estimates", None, "boom")])

    monkeypatch.setattr(estimates, "AsyncFilingsDatabase", _Restoring)
    monkeypatch.setattr(estimates, "read_backup", lambda src: tables)
    monkeypatch.setattr(estimates, "refresh_companies", refresh)
    code = asyncio.run(estimates.restore(database_url="db", src=None))
    # The ratios run where the forward bases moved, but where the
    # estimates failed.
    assert calls == [([1, 19], ["estimates"]), ([1], ["ratios"])]
    assert code == 1
    out = capsys.readouterr().out.splitlines()
    assert out[0].startswith("restored 2 of 2 estimate_series")
    assert out[1] == "estimates refreshed for 1 of 2 companies"
    assert out[2] == (
        "ratios refreshed for 1 of 1 companies whose forward bases they read moved"
    )


def test_the_ratios_run_only_where_the_forward_bases_they_read_moved(monkeypatch):
    calls = []

    async def refresh(companies, database_url, *, stages, jobs, follow=True):
        calls.append((companies, stages, follow))
        return RefreshReport()

    class Store:
        def __init__(self):
            self.reads = iter(({1: "a", 19: "x"}, {1: "a", 19: "y"}))

        async def ratio_reads(self, companies):
            return next(self.reads)

    monkeypatch.setattr(estimates, "refresh_companies", refresh)
    outcomes = [
        Outcome(TSM, "ok", inserted=3, changed=True),
        Outcome(AAPL, "ok", extended=12, changed=True),
    ]
    report = asyncio.run(
        estimates.refresh_changed(outcomes, "db", jobs=2, store=Store())
    )
    assert report.ok
    # Apple's new consensus is in effect after its last close: no ratio
    # input reads it. TSMC's backfilled one moves a closed period's.
    assert calls == [([1, 19], ["estimates"], False), ([19], ["ratios"], True)]


def test_nothing_changed_refreshes_nothing(monkeypatch):
    async def refresh(*args, **kwargs):
        raise AssertionError("no company changed")

    monkeypatch.setattr(estimates, "refresh_companies", refresh)
    report = asyncio.run(estimates.refresh_changed([Outcome(AAPL, "ok")], "db"))
    assert report.ok


def test_a_backfill_failure_is_kept_to_its_listing():
    class Down:
        name = "yahoo"

        def symbol_for(self, ticker):
            return ticker

        def record(self, symbol, currency=None):
            raise RuntimeError("the record is down")

    class Store:
        async def snapshots(self, ticker_id, source):
            return []

    (outcome,) = asyncio.run(
        estimates._backfill(Store(), Down(), None, AAPL, None, None)
    )
    assert outcome.status == "failed"
    assert outcome.message == "RuntimeError: the record is down"
    text = estimates.backfill_summary([outcome])
    assert text.splitlines()[2].split()[:4] == ["AAPL", "1", "yahoo", "failed"]


def test_other_sites_are_read_after_the_provider_each_failure_kept_to_its_site():
    class Record:
        name = "yahoo"

        def symbol_for(self, ticker):
            return ticker

        def record(self, symbol, currency=None):
            raise RuntimeError("the record is down")

    class Site:
        origin = recalled_origin = "other_site"
        per_week = 2

        def __init__(self, name, fails=False):
            self.name = name
            self.fails = fails

        def captures(self, symbol):
            if self.fails:
                raise RuntimeError("the archive is down")
            return []

        def day_of(self, capture):
            raise AssertionError("nothing is listed")

    live = [
        StoredRow(
            1,
            "provider",
            ("eps", "year", date(2026, 9, 30)),
            date(2026, 12, 26),
            date(2026, 12, 26),
            (Decimal("8.8"), None, None, 30, None, "USD"),
        )
    ]

    class Store:
        async def snapshots(self, ticker_id, source):
            return live if source == "yahoo" else []

        async def payload_days(self, ticker_id, source, kind):
            return []

    outcomes = asyncio.run(
        estimates._backfill(
            Store(),
            Record(),
            None,
            AAPL,
            None,
            None,
            sites=[Site("stockanalysis"), Site("marketwatch", fails=True)],
        )
    )
    assert [(o.source, o.status) for o in outcomes] == [
        ("yahoo", "failed"),
        ("stockanalysis", "ok"),
        ("marketwatch", "failed"),
    ]
    assert outcomes[2].message == "RuntimeError: the archive is down"

    live[:] = [replace(live[0], values=(*live[0].values[:5], "EUR"))]
    refused = asyncio.run(
        estimates._backfill(
            Store(), Record(), None, AAPL, None, None, sites=[Site("stockanalysis")]
        )
    )[1]
    assert refused.status == "ok"
    assert refused.message == (
        "not read: its consensus is in EUR, the other sites' pages in USD"
    )


def test_a_saved_listing_is_read_by_a_backfill_alone(monkeypatch, tmp_path):
    asked = {}

    async def ingest(**kwargs):
        asked.update(kwargs)
        return 0

    monkeypatch.setattr(estimates, "ingest", ingest)
    path = tmp_path / "listings.json"
    path.write_text(json.dumps({"stockanalysis": {"AAPL": [["20260626071724", "x"]]}}))
    argv = ["ingest", "--backfill", "--listings", str(path)]
    assert _main(monkeypatch, argv) == 0
    assert asked["saved"] == {"stockanalysis": {"aapl": [["20260626071724", "x"]]}}
    assert _main(monkeypatch, ["ingest", "--listings", str(path)]) == 2
    path.write_text(json.dumps({"zacks": {}}))
    assert _main(monkeypatch, argv) == 2
    assert _main(monkeypatch, ["ingest"]) == 0
    assert asked["saved"] is None


def test_with_a_saved_listing_only_the_other_sites_are_read(monkeypatch):
    @contextlib.asynccontextmanager
    async def run_lock(wait=0.0):
        yield True

    class Database:
        def __init__(self, url):
            self.estimates = SimpleNamespace(run_lock=run_lock)
            self.prices = None

        async def initialize(self):
            pass

        async def aclose(self):
            pass

    async def resolve(prices, tickers, companies):
        return [AAPL], []

    async def update(store, source, listings, blobs, jobs):
        return [Outcome(AAPL, "ok")]

    async def refreshed(*args, **kwargs):
        return RefreshReport()

    def refused(*args, **kwargs):
        raise AssertionError("neither the provider's archive nor its record is read")

    read = []

    async def other_sites(store, source, sites, listing, payloads, weeks=None):
        read.append((listing.ticker, [s.listed for s in sites]))
        return []

    monkeypatch.setattr(estimates, "AsyncFilingsDatabase", Database)
    monkeypatch.setattr(estimates, "resolve_listings", resolve)
    monkeypatch.setattr(estimates, "update_listings", update)
    monkeypatch.setattr(estimates, "refresh_changed", refreshed)
    monkeypatch.setattr(estimates, "refresh_estimates", refreshed)
    monkeypatch.setattr(estimates, "estimates_archive", refused)
    monkeypatch.setattr(estimates, "_backfill", refused)
    monkeypatch.setattr(estimates, "former_symbols", refused)
    monkeypatch.setattr(estimates, "_other_sites", other_sites)
    saved = {"stockanalysis": {"aapl": [["20260626071724", "x"]]}}
    code = asyncio.run(
        estimates.ingest(
            database_url="db",
            tickers=["AAPL"],
            companies=[],
            jobs=1,
            provider_name=None,
            payloads=object(),
            backfill=True,
            saved=saved,
        )
    )
    assert code == 0
    assert read == [("AAPL", [saved["stockanalysis"], {}, {}])]


def test_a_backfill_is_asked_for_by_flag(monkeypatch):
    asked = {}

    async def ingest(**kwargs):
        asked.update(kwargs)
        return 0

    monkeypatch.setattr(estimates, "ingest", ingest)
    assert (
        _main(
            monkeypatch, ["ingest", "--tickers", "AAPL", "--backfill", "--weeks", "3"]
        )
        == 0
    )
    assert asked["backfill"] is True and asked["weeks"] == 3
    assert _main(monkeypatch, ["ingest"]) == 0
    assert asked["backfill"] is False and asked["weeks"] is None
