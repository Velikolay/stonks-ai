"""The price store against the migrated test database: bars upserted only
where they changed, actions replaced by window, and failures recorded
without touching stored bars."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest
from sqlalchemy import text

from filings.models.prices import DIVIDEND, OVERRIDE, SPLIT, PriceAction, PriceBar


@pytest.fixture
def ticker(test_engine) -> int:
    with test_engine.begin() as conn:
        conn.execute(text("TRUNCATE core.companies RESTART IDENTITY CASCADE"))
        company = conn.execute(
            text("INSERT INTO core.companies (name) VALUES ('Apple Inc.') RETURNING id")
        ).scalar_one()
        return conn.execute(
            text(
                "INSERT INTO core.tickers (ticker, exchange, status, company_id) "
                "VALUES ('AAPL', 'Nasdaq', 'active', :company) RETURNING id"
            ),
            {"company": company},
        ).scalar_one()


def _bar(day: date, close: str, volume: int = 1000) -> PriceBar:
    price = Decimal(close)
    return PriceBar(day, price, price + 1, price - 1, price, volume)


BARS = [
    _bar(date(2020, 8, 27), "500.04"),
    _bar(date(2020, 8, 28), "499.23"),
    _bar(date(2020, 8, 31), "129.04"),
]
SPLIT_2020 = PriceAction(date(2020, 8, 31), SPLIT, Decimal(4), Decimal(1))
DIVIDEND_2020 = PriceAction(date(2020, 8, 7), DIVIDEND, amount=Decimal("0.82"))
ROW_2012 = PriceAction(
    date(2012, 11, 29), SPLIT, Decimal(77), Decimal(100), origin=OVERRIDE
)


async def _store(db, ticker, bars=BARS, actions=(), since=None, final=None):
    return await db.prices.store(
        ticker,
        source="yahoo",
        symbol="AAPL",
        currency="USD",
        final_through=final or bars[-1].day,
        bars=bars,
        actions=list(actions),
        since=since,
    )


async def test_a_second_store_of_the_same_bars_writes_nothing(db, ticker):
    first = await _store(db, ticker, actions=[DIVIDEND_2020, SPLIT_2020])
    assert (first.inserted, first.updated, first.actions) == (3, 0, 2)
    assert (first.first_bar_date, first.last_bar_date) == (
        date(2020, 8, 27),
        date(2020, 8, 31),
    )

    again = await _store(db, ticker, actions=[DIVIDEND_2020, SPLIT_2020])
    assert (again.inserted, again.updated) == (0, 0)

    corrected = BARS[:2] + [_bar(date(2020, 8, 31), "129.04", volume=225_702_700)]
    changed = await _store(db, ticker, bars=corrected)
    assert (changed.inserted, changed.updated) == (0, 1)

    closes = await db.prices.closes(ticker, date(2020, 8, 28), date(2020, 8, 31))
    assert closes == {
        date(2020, 8, 28): Decimal("499.230000"),
        date(2020, 8, 31): Decimal("129.040000"),
    }

    series = await db.prices.series(ticker)
    assert (series.source, series.symbol, series.currency, series.status) == (
        "yahoo",
        "AAPL",
        "USD",
        "ok",
    )
    assert series.final_through == date(2020, 8, 31)
    assert series.fetched_at is not None


async def test_a_window_keeps_older_actions_and_the_companys_rows(db, ticker):
    await _store(db, ticker, actions=[ROW_2012, DIVIDEND_2020, SPLIT_2020])

    # The provider no longer lists the dividend inside the window.
    await _store(db, ticker, actions=[SPLIT_2020], since=date(2020, 8, 1))
    assert await db.prices.actions(ticker) == [ROW_2012, SPLIT_2020]

    # A split the provider now lists replaces the company's row of that day.
    listed = PriceAction(date(2012, 11, 29), SPLIT, Decimal(77), Decimal(100))
    await _store(db, ticker, actions=[listed], since=date(2012, 11, 20))
    assert await db.prices.actions(ticker) == [listed]

    # A whole history replaces every action.
    await _store(db, ticker, actions=[DIVIDEND_2020])
    assert await db.prices.actions(ticker) == [DIVIDEND_2020]


async def test_a_failed_fetch_is_recorded_and_the_bars_stay(db, ticker):
    await db.prices.mark(
        ticker, source="yahoo", symbol="AAPL", status="failed", error="timeout"
    )
    series = await db.prices.series(ticker)
    assert (series.status, series.error, series.last_bar_date) == (
        "failed",
        "timeout",
        None,
    )
    assert series.fetched_at is None

    await _store(db, ticker)
    await db.prices.mark(
        ticker, source="yahoo", symbol="AAPL", status="conflict", error="moved"
    )
    series = await db.prices.series(ticker)
    assert (series.status, series.last_bar_date) == ("conflict", date(2020, 8, 31))
    assert len(await db.prices.closes(ticker, None, date(2030, 1, 1))) == 3

    await _store(db, ticker)
    series = await db.prices.series(ticker)
    assert (series.status, series.error) == ("ok", None)


async def test_a_bar_whose_low_is_above_its_close_is_refused(db, ticker):
    broken = PriceBar(
        date(2020, 9, 1), Decimal(10), Decimal(11), Decimal("10.5"), Decimal(10), 1
    )
    with pytest.raises(Exception, match="ck_price_bars_range"):
        await _store(db, ticker, bars=[broken])
    assert await db.prices.series(ticker) is None


async def test_tickers_lists_core_tickers_and_a_deleted_ticker_takes_its_prices(
    db, ticker, test_engine
):
    (row,) = await db.prices.tickers()
    assert (row.id, row.ticker, row.exchange) == (ticker, "AAPL", "Nasdaq")

    await _store(db, ticker, actions=[SPLIT_2020])
    with test_engine.begin() as conn:
        conn.execute(text("DELETE FROM core.tickers WHERE id = :id"), {"id": ticker})
        left = conn.execute(
            text(
                "SELECT (SELECT count(*) FROM raw.price_series) "
                "+ (SELECT count(*) FROM raw.price_bars) "
                "+ (SELECT count(*) FROM raw.price_actions)"
            )
        ).scalar_one()
    assert left == 0
