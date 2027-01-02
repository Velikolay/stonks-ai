"""The estimates store against the migrated test database: an observation
written in one transaction, a second run that writes nothing, a ticker
that cannot be deleted from under its estimates, and a backup that loads
back, merging."""

from __future__ import annotations

import json
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import asyncpg
import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from filings.core import db as refresh_db
from filings.core.schemas import TABLES
from filings.db.companies import TickerInUse
from filings.db.estimates import FAILED, OK
from filings.market.estimates import capture, universe
from filings.market.estimates.ingest import (
    Backfill,
    backfill_archive,
    backfill_record,
    reread_archive,
    update_listing,
)
from filings.market.estimates.yahoo import canonical, parse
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


async def test_a_backup_reads_every_table_on_one_snapshot(
    db, listing, test_engine, monkeypatch
):
    # An ingest that stores a listing's first series while the backup reads:
    # its snapshots without the series row would make the file unloadable.
    from filings.db import estimates as store

    qualified = store.qualified

    def ingest_between_reads(name: str) -> str:
        if name == "estimate_snapshots":
            with test_engine.begin() as conn:
                conn.execute(
                    text(
                        "INSERT INTO raw.estimate_series (ticker_id, source, "
                        "symbol, status) VALUES (:t, 'yahoo', 'AAPL', 'ok')"
                    ),
                    {"t": listing.ticker_id},
                )
                conn.execute(
                    text(
                        "INSERT INTO raw.estimate_snapshots (ticker_id, source, "
                        "origin, metric, period, period_end, as_of, seen_through, "
                        "mean) VALUES (:t, 'yahoo', 'provider', 'eps', 'quarter', "
                        "'2026-12-31', '2026-12-26', '2026-12-26', 2.9)"
                    ),
                    {"t": listing.ticker_id},
                )
        return qualified(name)

    monkeypatch.setattr(store, "qualified", ingest_between_reads)
    tables = await db.estimates.dump()
    assert tables["estimate_series"] == [] and tables["estimate_snapshots"] == []
    assert _count(test_engine, "estimate_snapshots") == 1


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


# --- Placed on the calendar (phase 2) ------------------------------------------

#: Apple's fiscal 2025 and 2026, as its filings declare them.
APPLE_FILINGS = (
    ("10-K", date(2025, 10, 31), date(2025, 9, 27), 2025, 4),
    ("10-Q", date(2026, 1, 30), date(2025, 12, 27), 2026, 1),
    ("10-Q", date(2026, 5, 1), date(2026, 3, 28), 2026, 2),
    ("10-Q", date(2026, 7, 31), date(2026, 6, 27), 2026, 3),
    ("10-K", date(2026, 10, 30), date(2026, 9, 26), 2026, 4),
)


def _file(test_engine, company: int) -> None:
    with test_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO core.filing_entities (id, registry, number, status, "
                "company_id) VALUES (1, 'SEC', '320193', 'active', :c)"
            ),
            {"c": company},
        )
        for i, (form, filed, end, year, quarter) in enumerate(APPLE_FILINGS, 1):
            conn.execute(
                text(
                    "INSERT INTO core.filings (id, company_id, filing_entity_id, "
                    "registry, number, form_type, filing_date, fiscal_period_end, "
                    "fiscal_year, fiscal_quarter) VALUES (:id, :c, 1, 'SEC', "
                    ":number, :form, :filed, :end, :year, :quarter)"
                ),
                {
                    "id": i,
                    "c": company,
                    "number": f"0000320193-{i}",
                    "form": form,
                    "filed": filed,
                    "end": end,
                    "year": year,
                    "quarter": quarter,
                },
            )


async def test_the_refresh_places_the_consensus_and_the_api_reads_it(
    db, listing, test_engine, test_db_url
):
    _file(test_engine, listing.company_id)
    await update_listing(db.estimates, _Provider(_consensus()), listing, _Blobs())
    report = await script.refresh_changed(
        [script.Outcome(listing, OK, changed=True)], test_db_url, jobs=1
    )
    assert report.ok

    found = await db.estimates.listing_of("aapl")
    assert found is not None and found.ticker_id == listing.ticker_id
    assert await db.estimates.listing_of("MSFT") is None

    current = await db.estimates.consensus(listing.ticker_id, DAY)
    keyed = {(r["metric"], r["fiscal_year"], r["fiscal_quarter"]): r for r in current}
    assert set(keyed) == {
        (metric, year, quarter)
        for metric in ("eps", "revenue")
        for year, quarter in ((2027, 1), (2027, 2), (2027, 0), (2028, 0))
    }
    year = keyed[("eps", 2027, 0)]
    assert year["mean"] == Decimal("9.43394") and year["analysts"] == 40
    assert year["period_end"] == date(2027, 9, 26)
    assert year["provider_period_end"] == date(2027, 9, 30)
    assert year["origin"] == "provider" and year["reported_on"] is None

    # A day before the first run reads the EPS trend alone; 121 days after
    # the last one, nothing.
    earlier = await db.estimates.consensus(listing.ticker_id, DAY - timedelta(30))
    assert {r["origin"] for r in earlier} == {"trend"}
    assert {r["metric"] for r in earlier} == {"eps"}
    assert await db.estimates.consensus(listing.ticker_id, DAY + timedelta(121)) == []
    assert await db.estimates.consensus(listing.ticker_id, DAY + timedelta(120))

    history = await db.estimates.history(listing.ticker_id, "eps", 2027, 0)
    assert [r["origin"] for r in history] == ["trend"] * 4 + ["provider"]
    assert history[-1]["mean"] == Decimal("9.43394")
    assert [r["as_of"] for r in history] == sorted(r["as_of"] for r in history)


async def test_another_sites_page_is_read_only_where_no_provider_figure_is(
    db, listing, test_engine, test_db_url
):
    from filings.market.estimates.site_archive import MARKETWATCH, SiteArchive

    from ..market.test_estimates_site_archive import MW_URL, FakeClient, _trends

    _file(test_engine, listing.company_id)
    await update_listing(db.estimates, _Provider(_consensus()), listing, _Blobs())
    live = await db.estimates.snapshots(listing.ticker_id, "yahoo")
    site = SiteArchive(MARKETWATCH, FakeClient({"20261118080329": _trends()}, MW_URL))
    outcome = Backfill(listing, source=MARKETWATCH)
    await backfill_archive(
        db.estimates, site, listing, "AAPL", _Blobs(), outcome, live=live
    )
    assert outcome.read == 1 and outcome.snapshots == 4
    report = await script.refresh_changed(
        [script.Outcome(listing, OK, changed=True)], test_db_url, jobs=1
    )
    assert report.ok
    # Its own series, which no daily run asks.
    series = await db.estimates.series(listing.ticker_id, MARKETWATCH)
    assert series is not None and series.first_as_of == date(2026, 8, 18)

    def year(rows, fiscal_year):
        (found,) = [
            r
            for r in rows
            if r["metric"] == "eps"
            and (r["fiscal_year"], r["fiscal_quarter"]) == (fiscal_year, 0)
        ]
        return found

    # On October 20 the provider's trend of September 27 is known: it
    # stands, though the site's of October 18 is later.
    october = await db.estimates.consensus(listing.ticker_id, date(2026, 10, 20))
    assert year(october, 2027)["origin"] == "trend"
    # On August 20 the provider knew nothing: the site's figure stands.
    august = await db.estimates.consensus(listing.ticker_id, date(2026, 8, 20))
    found = year(august, 2027)
    assert (found["origin"], found["source"], found["mean"]) == (
        "other_site",
        MARKETWATCH,
        Decimal("-0.69"),
    )
    assert found["source_url"] == (
        "https://web.archive.org/web/20261118080329/" + MW_URL
    )


# --- History (phase 3) ---------------------------------------------------------


async def _backfilled(db, listing, live=True):
    from ..market.test_estimates_backfill import FakeArchive, FakeRecord

    if live:
        await update_listing(db.estimates, _Provider(_consensus()), listing, _Blobs())
    outcome = Backfill(listing)
    await backfill_record(db.estimates, FakeRecord(), listing, _Blobs(), outcome)
    archive = FakeArchive(
        {"20230111160642": "aapl_2023", "20250112150805": "aapl_2025"}
    )
    await backfill_archive(db.estimates, archive, listing, "AAPL", _Blobs(), outcome)
    return outcome


async def test_the_history_is_stored_beside_the_live_rows(db, listing, test_engine):
    await update_listing(db.estimates, _Provider(_consensus()), listing, _Blobs())
    live = await db.estimates.series(listing.ticker_id, "yahoo")
    outcome = await _backfilled(db, listing, live=False)
    assert (outcome.reports, outcome.read) == (6, 2) and outcome.changed
    # A backfill leaves the series' state as the live run left it; its first
    # day is the earliest its snapshots hold, the first copy's EPS trend 90
    # days before it.
    after = await db.estimates.series(listing.ticker_id, "yahoo")
    assert live is not None and after is not None
    assert (after.checked_at, after.status, after.next_earnings, after.last_as_of) == (
        live.checked_at,
        live.status,
        live.next_earnings,
        live.last_as_of,
    )
    assert after.first_as_of == date(2022, 10, 13)

    with test_engine.connect() as conn:
        reports = conn.execute(
            text(
                "SELECT reported_on, actual, estimate, currency FROM "
                "raw.estimate_reports WHERE origin = 'history' ORDER BY reported_on"
            )
        ).all()
        archived = conn.execute(
            text(
                "SELECT as_of, mean, source_url, quote FROM raw.estimate_snapshots "
                "WHERE origin = 'archive' AND metric = 'eps' AND period = 'year' "
                "ORDER BY as_of, period_end"
            )
        ).all()
    assert len(reports) == 6
    assert tuple(reports[-1]) == (
        date(2025, 5, 1),
        Decimal("1.65"),
        Decimal("1.63"),
        "USD",
    )
    assert [(r.as_of, r.mean) for r in archived][:2] == [
        (date(2023, 1, 11), Decimal("6.19")),
        (date(2023, 1, 11), Decimal("6.74")),
    ]
    assert archived[0].source_url.startswith("https://web.archive.org/web/20230111")
    with test_engine.connect() as conn:
        recalled = conn.execute(
            text(
                "SELECT as_of, mean, source_url, quote FROM raw.estimate_snapshots "
                "WHERE origin = 'archive_trend' AND metric = 'eps' AND period = 'year' "
                "AND period_end = '2024-09-30' ORDER BY as_of"
            )
        ).all()
    assert [(r.as_of, r.mean) for r in recalled] == [
        (date(2022, 10, 13), Decimal("6.89")),
        (date(2022, 11, 12), Decimal("6.81")),
        (date(2022, 12, 12), Decimal("6.8")),
        (date(2023, 1, 4), Decimal("6.75")),
    ]
    assert recalled[0].source_url.startswith("https://web.archive.org/web/20230111")
    assert recalled[0].quote == "EPS Trend | Next Year 2024: 90 Days Ago 6.89"
    assert archived[0].quote.startswith("Earnings Estimate | Current Year")
    assert await db.estimates.payload_days(listing.ticker_id, "yahoo", "archive") == {
        date(2023, 1, 11),
        date(2025, 1, 12),
    }

    again = await _backfilled(db, listing, live=False)
    assert again.reports == 0 and again.weeks == 0


async def test_stored_copies_read_again_name_their_payload(db, listing, test_engine):
    from ..market.test_estimates_backfill import FakeArchive
    from ..market.test_estimates_ingest import Blobs

    await update_listing(db.estimates, _Provider(_consensus()), listing, _Blobs())
    blobs = Blobs()
    archive = FakeArchive({"20031008222533": "aapl_2003"})
    await backfill_archive(
        db.estimates, archive, listing, "AAPL", blobs, Backfill(listing)
    )
    year_rows = (
        "FROM raw.estimate_snapshots WHERE origin = 'archive' AND period = 'year'"
    )
    with test_engine.begin() as conn:  # as the parser before the years were read
        conn.execute(text(f"DELETE {year_rows}"))
    (stored,) = await db.estimates.payloads_of(listing.ticker_id, "yahoo", "archive")
    assert stored.observed_on == date(2003, 10, 8)

    outcome = Backfill(listing)
    await reread_archive(db.estimates, archive, listing, "AAPL", blobs, outcome)
    assert outcome.snapshots == 4 and outcome.changed
    with test_engine.connect() as conn:
        rows = conn.execute(
            text(
                f"SELECT period_end, mean, payload_sha256, source_url {year_rows} "
                "AND metric = 'eps' ORDER BY period_end"
            )
        ).all()
        payloads = conn.execute(
            text("SELECT count(*) FROM raw.estimate_payloads")
        ).scalar()
    assert [(r.period_end, r.mean) for r in rows] == [
        (date(2003, 9, 30), Decimal("0.19")),
        (date(2004, 9, 30), Decimal("0.35")),
    ]
    assert {r.payload_sha256 for r in rows} == {stored.sha256}
    assert {r.source_url for r in rows} == {stored.url}
    assert payloads == 2  # the live response's and the copy's: none added


async def test_the_refresh_places_the_history_and_the_api_reads_it(
    db, listing, test_engine, test_db_url
):
    _file(test_engine, listing.company_id)
    await _backfilled(db, listing)
    report = await script.refresh_changed(
        [script.Outcome(listing, OK, changed=True)], test_db_url, jobs=1
    )
    assert report.ok
    surprises = await db.estimates.surprises(listing.ticker_id)
    keyed = {(r["fiscal_year"], r["fiscal_quarter"]): r for r in surprises}
    # The record's last report, out on 2025-05-01, is of fiscal 2025's
    # second quarter; the live actuals name the quarters after it.
    q2 = keyed[(2025, 2)]
    assert (q2["origin"], q2["actual"], q2["estimate"]) == (
        "history",
        Decimal("1.65"),
        Decimal("1.63"),
    )
    assert q2["basis"] is None  # no KPI tables in this database
    assert {r["origin"] for r in surprises} == {"history", "provider"}
    # The page reader sets Finviz's next quarter after the latest one out.
    latest = max(
        (r["fiscal_year"], r["fiscal_quarter"])
        for r in surprises
        if r["reported_on"] is not None
    )
    assert await db.estimates.last_reported_quarter(
        listing.ticker_id, date.today()
    ) == (latest)
    assert await db.estimates.last_reported_quarter(
        listing.ticker_id, date(2025, 5, 1)
    ) == (2025, 2)
    assert (
        await db.estimates.last_reported_quarter(listing.ticker_id, date(1990, 1, 1))
        is None
    )

    # The archive's 2023 page, as known in early 2023.
    early = await db.estimates.consensus(listing.ticker_id, date(2023, 2, 1))
    year = next(r for r in early if r["period"] == "year" and r["metric"] == "eps")
    assert (year["origin"], year["fiscal_year"], year["mean"]) == (
        "archive",
        2023,
        Decimal("6.19"),
    )
    assert year["source_url"].startswith("https://web.archive.org/")


async def test_a_backup_keeps_the_history(
    db, listing, test_engine, tmp_path, test_db_url
):
    await _backfilled(db, listing)
    before = await db.estimates.dump()
    assert before["estimate_reports"]
    assert await script.backup(database_url=test_db_url, dest=tmp_path) == 0
    (path,) = tmp_path.glob("estimates-*.jsonl.gz")
    with test_engine.begin() as conn:
        conn.execute(text("TRUNCATE raw.estimate_series CASCADE"))
    assert _count(test_engine, "estimate_reports") == 0
    assert await script.restore(database_url=test_db_url, src=path) == 0
    assert await db.estimates.dump() == before


def test_a_backup_written_before_the_record_existed_reads(tmp_path):
    import gzip

    path = tmp_path / "estimates-old.jsonl.gz"
    tables = (
        "estimate_series",
        "estimate_snapshots",
        "estimate_actuals",
        "estimate_payloads",
    )
    with gzip.open(path, "wt", encoding="utf-8") as out:
        out.write(
            json.dumps(
                {
                    "format": script.FORMAT,
                    "version": script.VERSION,
                    "rows": {name: 0 for name in tables},
                }
            )
            + "\n"
        )
    read = script.read_backup(path)
    assert read["estimate_reports"] == []

    with gzip.open(path, "wt", encoding="utf-8") as out:
        out.write(
            json.dumps(
                {
                    "format": script.FORMAT,
                    "version": script.VERSION,
                    "rows": {"estimate_forecasts": 0},
                }
            )
            + "\n"
        )
    with pytest.raises(script.EstimatesError):
        script.read_backup(path)


async def test_a_stored_nan_loads_as_no_figure(listing, test_engine, test_db_url):
    # Tesla's 2010 pages were stored with "Year Ago Sales NaN" as a NaN
    # before the parser read it as none; a Polars decimal cannot hold one.
    with test_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO raw.estimate_series (ticker_id, source, symbol, "
                "status) VALUES (:t, 'yahoo', 'TSLA', 'ok')"
            ),
            {"t": listing.ticker_id},
        )
        conn.execute(
            text(
                "INSERT INTO raw.estimate_snapshots (ticker_id, source, origin, "
                "metric, period, period_end, as_of, seen_through, mean, low, "
                "high, analysts, year_ago, currency) VALUES (:t, 'yahoo', "
                "'archive', 'revenue', 'quarter', '2010-12-31', '2010-09-02', "
                "'2010-09-02', 31300000, 30290000, 32300000, 2, 'NaN', 'USD')"
            ),
            {"t": listing.ticker_id},
        )
    conn = await asyncpg.connect(refresh_db.to_dsn(test_db_url))
    try:
        frame = await refresh_db.load(
            conn, TABLES["estimate_snapshots"], listing.company_id
        )
    finally:
        await conn.close()
    (row,) = frame.to_dicts()
    assert row["year_ago"] is None
    assert row["mean"] == Decimal("31300000") and row["analysts"] == 2


async def test_the_ratios_read_the_forward_base_in_effect_on_each_close(
    db, listing, test_engine
):
    """``make estimates-ingest`` runs the ratios where this hash moved: a
    base in effect after the last close moves nothing they read."""
    with test_engine.begin() as conn:
        conn.execute(text("TRUNCATE derived.period_prices, derived.forward_bases"))
        conn.execute(
            text(
                "INSERT INTO derived.period_prices (company_id, ticker_id, "
                "fiscal_year, fiscal_quarter, period_start, period_end, close_date, "
                "close, average_close, high, low, volume, trading_days, "
                "split_factor, total_factor) VALUES (:c, :t, 2026, 4, '2026-06-28', "
                "'2026-09-26', '2026-09-25', 250, 240, 260, 230, 1000, 63, 1, 1)"
            ),
            {"c": listing.company_id, "t": listing.ticker_id},
        )

    def base(day: str, eps: str) -> None:
        with test_engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO derived.forward_bases (company_id, ticker_id, "
                    "effective_date, fiscal_year, fy1_end, split_factor, eps_fy1, "
                    "approximate) VALUES (:c, :t, :day, 2027, '2027-09-25', 1, :eps, "
                    "false)"
                ),
                {
                    "c": listing.company_id,
                    "t": listing.ticker_id,
                    "day": day,
                    "eps": eps,
                },
            )

    assert await db.estimates.ratio_reads([listing.company_id]) == {}
    base("2026-09-01", "8.1")
    first = await db.estimates.ratio_reads([listing.company_id, 999])
    assert set(first) == {listing.company_id}
    base("2026-12-27", "9.4")
    assert await db.estimates.ratio_reads([listing.company_id]) == first
    base("2026-09-20", "8.2")
    assert await db.estimates.ratio_reads([listing.company_id]) != first
    assert await db.estimates.ratio_reads([]) == {}


async def test_the_capture_imports_once_and_a_dry_run_writes_nothing(
    db, listing, test_engine, tmp_path, test_db_url
):
    with test_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO core.filing_entities (registry, number, status, "
                "company_id) VALUES ('SEC', '320193', 'active', :company)"
            ),
            {"company": listing.company_id},
        )
    assert await db.estimates.ciks([listing.company_id]) == {
        listing.company_id: {320193}
    }
    body = json.loads((FIXTURES / "yahoo_estimates_aapl.json").read_bytes())
    root = tmp_path / "capture"
    for n in range(3):
        day = DAY + timedelta(days=n)
        writer = capture.PartWriter(
            root, "yahoo", capture.QUOTE_SUMMARY, f"{day:%Y%m%d}T020000Z", "host"
        )
        writer.add(
            capture.Line(
                symbol="AAPL",
                as_of=day,
                fetched_at=datetime(
                    day.year, day.month, day.day, 2, tzinfo=timezone.utc
                ),
                kind=capture.QUOTE_SUMMARY,
                status=capture.OK,
                url="https://example/AAPL",
                cik=320193,
                body=canonical(body),
            )
        )
        writer.seal()
    seed = tmp_path / "universe.csv"
    seed.write_text(
        universe.render(
            [universe.Member("AAPL", 320193, "Apple", "Nasdaq", "10-K", "large", DAY)]
        )
    )
    run = dict(
        database_url=test_db_url,
        tickers=["AAPL"],
        companies=[],
        root=root,
        payloads=_Blobs(),
        seed_path=seed,
    )
    assert await script.import_capture(dry_run=True, **run) == 0
    assert _count(test_engine, "estimate_snapshots") == 0

    assert await script.import_capture(**run) == 0
    snapshots = _count(test_engine, "estimate_snapshots")
    assert snapshots > 8 and _count(test_engine, "estimate_payloads") == 3
    series = await db.estimates.series(listing.ticker_id, "yahoo")
    assert series is not None
    assert (series.last_as_of, series.next_earnings) == (
        DAY + timedelta(days=2),
        date(2027, 1, 28),
    )

    assert await script.import_capture(**run) == 0
    assert _count(test_engine, "estimate_snapshots") == snapshots
    assert _count(test_engine, "estimate_payloads") == 3
