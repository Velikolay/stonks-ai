"""The ``make estimates-*`` commands: the summary, the exit codes, and a
backup file that is not one."""

from __future__ import annotations

import asyncio
import contextlib
import gzip
import json
from datetime import date
from types import SimpleNamespace

import pytest

from filings.market.estimates.ingest import Outcome
from filings.market.prices.ingest import Listing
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
        async def run_lock():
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
