"""The ``make prices-ingest`` command: its summary and exit codes."""

from __future__ import annotations

import asyncio
from datetime import date

from filings.market.prices.ingest import Listing, Outcome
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

    async def refresh(companies, database_url, *, stages, jobs):
        calls.append((companies, database_url, stages, jobs))
        return RefreshReport(failures=[RefreshFailure(8, "prices", None, "boom")])

    monkeypatch.setattr(prices, "refresh_companies", refresh)
    outcomes = [
        Outcome(AAPL, "ok"),
        Outcome(NVDA, "ok", inserted=1, changed=True),
        Outcome(GOOG, "ok", changed=True),
        Outcome(GOOGL, "ok", actions=1, changed=True),
    ]
    report = asyncio.run(prices.refresh_changed(outcomes, "postgresql://db", jobs=3))
    assert calls == [([2, 8], "postgresql://db", ["prices"], 3)]
    assert not report.ok
    assert capsys.readouterr().out.strip() == "prices refreshed for 1 of 2 companies"


def test_nothing_changed_refreshes_nothing(monkeypatch):
    async def refresh(*args, **kwargs):
        raise AssertionError("no company changed")

    monkeypatch.setattr(prices, "refresh_companies", refresh)
    report = asyncio.run(prices.refresh_changed([Outcome(AAPL, "ok")], "db"))
    assert report.ok
