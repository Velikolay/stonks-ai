"""The estimates store against the migrated test database: an observation
written in one transaction, a second run that writes nothing, a ticker
that cannot be deleted from under its estimates, and a backup that loads
back, merging."""

from __future__ import annotations

import json
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from filings.db.companies import TickerInUse
from filings.db.estimates import FAILED, OK
from filings.market.estimates.ingest import update_listing
from filings.market.estimates.yahoo import parse
from filings.market.prices.ingest import Listing
from filings.models.estimates import Consensus
from filings.scripts import estimates as script

FIXTURES = Path(__file__).parents[1] / "market" / "fixtures"
DAY = date(2026, 12, 26)


def _consensus(ticker: str = "AAPL", as_of: date = DAY) -> Consensus:
    body = json.loads(
        (FIXTURES / f"yahoo_estimates_{ticker.lower()}.json").read_bytes()
    )
    return parse(body, ticker, as_of, f"https://example/{ticker}")


class _Provider:
    name = "yahoo"

    def __init__(self, consensus: Consensus) -> None:
        self.answer = consensus

    def symbol_for(self, ticker: str) -> str:
        return ticker

    def consensus(self, symbol: str) -> Consensus:
        return self.answer


class _Blobs:
    def put(self, data: bytes) -> str:
        return "ab" * 32


@pytest.fixture
def listing(test_engine) -> Listing:
    with test_engine.begin() as conn:
        conn.execute(text("TRUNCATE core.companies RESTART IDENTITY CASCADE"))
        company = conn.execute(
            text("INSERT INTO core.companies (name) VALUES ('Apple Inc.') RETURNING id")
        ).scalar_one()
        ticker = conn.execute(
            text(
                "INSERT INTO core.tickers (ticker, exchange, status, company_id) "
                "VALUES ('AAPL', 'Nasdaq', 'active', :company) RETURNING id"
            ),
            {"company": company},
        ).scalar_one()
    return Listing(ticker, company, "AAPL", "Nasdaq")


def _count(engine, table: str) -> int:
    with engine.connect() as conn:
        return conn.execute(text(f"SELECT count(*) FROM raw.{table}")).scalar_one()


async def test_an_observation_is_stored_and_a_second_run_writes_nothing(
    db, listing, test_engine
):
    provider = _Provider(_consensus())
    first = await update_listing(db.estimates, provider, listing, _Blobs())
    assert first.status == OK and first.changed
    snapshots = _count(test_engine, "estimate_snapshots")
    assert snapshots == first.inserted > 8
    assert _count(test_engine, "estimate_actuals") == 4
    assert _count(test_engine, "estimate_payloads") == 1

    series = await db.estimates.series(listing.ticker_id, "yahoo")
    assert series is not None
    assert (series.status, series.symbol, series.next_earnings) == (
        OK,
        "AAPL",
        date(2027, 1, 28),
    )
    assert series.last_as_of == DAY
    assert series.first_as_of == DAY - timedelta(days=90)
    fetched = series.fetched_at

    again = await update_listing(db.estimates, provider, listing, _Blobs())
    assert not again.changed
    assert _count(test_engine, "estimate_snapshots") == snapshots
    series = await db.estimates.series(listing.ticker_id, "yahoo")
    assert series is not None and series.fetched_at == fetched

    provider.answer = _consensus(as_of=DAY + timedelta(days=1))
    later = await update_listing(db.estimates, provider, listing, _Blobs())
    assert later.extended >= 8 and later.inserted == 0
    assert _count(test_engine, "estimate_payloads") == 2
    with test_engine.connect() as conn:
        seen = (
            conn.execute(
                text(
                    "SELECT DISTINCT seen_through FROM raw.estimate_snapshots "
                    "WHERE origin = 'provider'"
                )
            )
            .scalars()
            .all()
        )
    assert seen == [DAY + timedelta(days=1)]


async def test_the_stored_values_read_back_as_the_provider_sent_them(db, listing):
    await update_listing(db.estimates, _Provider(_consensus()), listing, _Blobs())
    rows = await db.estimates.snapshots(listing.ticker_id, "yahoo")
    fy27 = [
        r
        for r in rows
        if r.group == ("eps", "year", date(2027, 9, 30)) and r.origin == "provider"
    ]
    assert [str(r.values[0]) for r in fy27] == ["9.43394"]
    assert fy27[0].values[3:] == (40, Decimal("8.98"), "USD")
    revenue = [r for r in rows if r.group == ("revenue", "quarter", date(2026, 12, 31))]
    assert [str(r.values[0]) for r in revenue] == ["156576228620"]


async def test_a_failure_keeps_the_rows_stored(db, listing, test_engine):
    await update_listing(db.estimates, _Provider(_consensus()), listing, _Blobs())
    rows = _count(test_engine, "estimate_snapshots")
    await db.estimates.mark(
        listing.ticker_id, source="yahoo", symbol="AAPL", status=FAILED, error="down"
    )
    series = await db.estimates.series(listing.ticker_id, "yahoo")
    assert series is not None and (series.status, series.error) == (FAILED, "down")
    assert _count(test_engine, "estimate_snapshots") == rows


async def test_a_ticker_with_estimates_is_not_deleted(db, listing, test_engine):
    await update_listing(db.estimates, _Provider(_consensus()), listing, _Blobs())
    with pytest.raises(IntegrityError):
        with test_engine.begin() as conn:
            conn.execute(text("DELETE FROM core.tickers"))
    with pytest.raises(TickerInUse, match="estimates"):
        await db.companies.delete_ticker(
            company_id=listing.company_id, ticker_id=listing.ticker_id
        )
    assert _count(test_engine, "estimate_series") == 1


async def test_one_run_at_a_time(db):
    async with db.estimates.run_lock() as held:
        assert held
        async with db.estimates.run_lock() as again:
            assert not again


async def test_a_backup_loads_back_and_a_second_load_merges(
    db, listing, test_engine, tmp_path, test_db_url
):
    await update_listing(db.estimates, _Provider(_consensus()), listing, _Blobs())
    before = await db.estimates.dump()
    assert await script.backup(database_url=test_db_url, dest=tmp_path) == 0
    (path,) = tmp_path.glob("estimates-*.jsonl.gz")

    with test_engine.begin() as conn:
        conn.execute(text("TRUNCATE raw.estimate_series CASCADE"))
    assert await script.restore(database_url=test_db_url, src=path) == 0
    after = await db.estimates.dump()
    assert after == before

    # The same rows again gain nothing; a later sighting stored meanwhile
    # keeps its later seen_through.
    provider = _Provider(_consensus(as_of=DAY + timedelta(days=1)))
    await update_listing(db.estimates, provider, listing, _Blobs())
    gained = await db.estimates.load(script.read_backup(path))
    assert gained["estimate_snapshots"] == 0 and gained["estimate_series"] == 0
    series = await db.estimates.series(listing.ticker_id, "yahoo")
    assert series is not None and series.last_as_of == DAY + timedelta(days=1)


async def test_a_backup_naming_a_listing_not_stored_loads_nothing(
    db, listing, test_engine, tmp_path, test_db_url
):
    await update_listing(db.estimates, _Provider(_consensus()), listing, _Blobs())
    assert await script.backup(database_url=test_db_url, dest=tmp_path) == 0
    (path,) = tmp_path.glob("estimates-*.jsonl.gz")
    with test_engine.begin() as conn:
        conn.execute(text("TRUNCATE core.companies RESTART IDENTITY CASCADE"))
    assert await script.restore(database_url=test_db_url, src=path) == 1
    assert _count(test_engine, "estimate_snapshots") == 0


async def test_a_backup_of_no_tables_writes_nothing(
    db, tmp_path, test_db_url, monkeypatch
):
    async def missing(self) -> bool:
        return False

    monkeypatch.setattr(type(db.estimates), "exists", missing)
    assert await script.backup(database_url=test_db_url, dest=tmp_path) == 0
    assert list(tmp_path.iterdir()) == []
