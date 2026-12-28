"""The price store against the migrated test database: bars upserted only
where they changed, actions replaced by window, failures recorded without
touching stored bars, the charts' reads on each basis, and the fiscal
link's reads: prices per period, the calendar, filings and releases."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest
from sqlalchemy import text

from filings.db.prices import NONE, SPLIT_BASIS, TOTAL
from filings.models.prices import DIVIDEND, OVERRIDE, SPLIT, PriceAction, PriceBar


@pytest.fixture
def ticker(test_engine) -> int:
    with test_engine.begin() as conn:
        conn.execute(text("TRUNCATE core.companies RESTART IDENTITY CASCADE"))
        # Derived rows carry no foreign key, so the cascade leaves them.
        conn.execute(text("TRUNCATE derived.price_adjustments, derived.period_prices"))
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


async def test_fetched_at_moves_only_when_a_reader_would_see_a_change(db, ticker):
    first = await _store(db, ticker, actions=[SPLIT_2020])
    assert first.changed
    before = await db.prices.series(ticker)

    same = await _store(db, ticker, actions=[SPLIT_2020])
    assert not same.changed
    after = await db.prices.series(ticker)
    assert after.fetched_at == before.fetched_at
    assert after.checked_at > before.checked_at

    # A new action alone, or a later final day alone, is a change.
    dividend = await _store(db, ticker, actions=[DIVIDEND_2020, SPLIT_2020])
    assert (dividend.inserted, dividend.updated) == (0, 0)
    assert dividend.others_changed and dividend.changed
    moved = await db.prices.series(ticker)
    assert moved.fetched_at > after.fetched_at

    final = await _store(
        db, ticker, actions=[DIVIDEND_2020, SPLIT_2020], final=date(2020, 8, 28)
    )
    assert final.changed
    assert (await db.prices.series(ticker)).final_through == date(2020, 8, 28)


# --- The charts' reads -------------------------------------------------------

SEPTEMBER = _bar(date(2020, 9, 1), "130.00")
#: The 4-for-1 split of 2020-08-31, and a dividend of a fifth of the price
#: going ex on 2020-09-01, as the price_adjustments stage writes them: a
#: row's factors hold for the bars before its ex-date.
FACTORS = [(date(2020, 8, 31), 0.25, 0.2), (date(2020, 9, 1), 1.0, 0.8)]


def _adjust(test_engine, ticker, factors=FACTORS) -> None:
    with test_engine.begin() as conn:
        conn.execute(text("DELETE FROM derived.price_adjustments"))
        for ex_date, split, total in factors:
            conn.execute(
                text(
                    "INSERT INTO derived.price_adjustments (company_id, ticker_id, "
                    "ex_date, split_factor, total_factor) SELECT company_id, id, "
                    ":ex_date, :split, :total FROM core.tickers WHERE id = :id"
                ),
                {"id": ticker, "ex_date": ex_date, "split": split, "total": total},
            )


def _add_ticker(test_engine, symbol: str, company: str | None = None) -> int:
    with test_engine.begin() as conn:
        if company is not None:
            company_id = conn.execute(
                text("INSERT INTO core.companies (name) VALUES (:n) RETURNING id"),
                {"n": company},
            ).scalar_one()
        else:
            company_id = conn.execute(
                text("SELECT id FROM core.companies WHERE name = 'Apple Inc.'")
            ).scalar_one()
        return conn.execute(
            text(
                "INSERT INTO core.tickers (ticker, exchange, status, company_id) "
                "VALUES (:t, 'Nasdaq', 'active', :c) RETURNING id"
            ),
            {"t": symbol, "c": company_id},
        ).scalar_one()


def _rows(bars):
    return [(b.day, b.open, b.high, b.low, b.close, b.volume) for b in bars]


@pytest.fixture
async def priced(db, ticker, test_engine) -> int:
    await _store(db, ticker, bars=BARS + [SEPTEMBER], actions=[SPLIT_2020])
    _adjust(test_engine, ticker)
    return ticker


START, END = date(2020, 1, 1), date(2020, 12, 31)


async def test_daily_bars_on_each_basis(db, priced):
    traded = await db.prices.bars(priced, START, END, "day", NONE)
    assert [(b.day, b.close, b.volume) for b in traded] == [
        (date(2020, 8, 27), 500.04, 1000),
        (date(2020, 8, 28), 499.23, 1000),
        (date(2020, 8, 31), 129.04, 1000),
        (date(2020, 9, 1), 130.0, 1000),
    ]

    split = await db.prices.bars(priced, START, END, "day", SPLIT_BASIS)
    assert _rows(split)[0] == pytest.approx(
        (date(2020, 8, 27), 125.01, 125.26, 124.76, 125.01, 4000)
    )
    assert [b.close for b in split] == pytest.approx([125.01, 124.8075, 129.04, 130])
    assert [b.volume for b in split] == [4000, 4000, 1000, 1000]

    total = await db.prices.bars(priced, START, END, "day", TOTAL)
    assert [b.close for b in total] == pytest.approx([100.008, 99.846, 103.232, 130])
    # Volume is on today's share count whatever the price's basis.
    assert [b.volume for b in total] == [4000, 4000, 1000, 1000]


async def test_a_bucket_rolls_up_its_days_across_a_split(db, priced):
    weeks = await db.prices.bars(priced, START, END, "week", SPLIT_BASIS)
    assert [_rows([b])[0] for b in weeks] == [
        pytest.approx((date(2020, 8, 28), 125.01, 125.26, 124.5575, 124.8075, 8000)),
        pytest.approx((date(2020, 9, 1), 129.04, 131, 128.04, 130, 2000)),
    ]

    # August holds two days before the split and the split's day.
    (august, september) = await db.prices.bars(priced, START, END, "month", SPLIT_BASIS)
    assert _rows([august])[0] == pytest.approx(
        (date(2020, 8, 31), 125.01, 130.04, 124.5575, 129.04, 9000)
    )
    assert _rows([september])[0] == pytest.approx(
        (date(2020, 9, 1), 130, 131, 129, 130, 1000)
    )

    (year,) = await db.prices.bars(priced, START, END, "year", NONE)
    assert _rows([year])[0] == pytest.approx(
        (date(2020, 9, 1), 500.04, 501.04, 128.04, 130, 4000)
    )


async def test_bars_keep_to_the_window_and_refuse_an_unknown_unit(db, priced):
    window = await db.prices.bars(
        priced, date(2020, 8, 28), date(2020, 8, 31), "day", NONE
    )
    assert [b.day for b in window] == [date(2020, 8, 28), date(2020, 8, 31)]
    assert await db.prices.bars(priced, date(2021, 1, 1), END, "day", NONE) == []
    with pytest.raises(ValueError, match="unit"):
        await db.prices.bars(priced, START, END, "hour", NONE)
    with pytest.raises(ValueError, match="basis"):
        await db.prices.bars(priced, START, END, "day", "adjusted")


async def test_previous_close_is_the_last_bar_before_on_the_basis(db, priced):
    before = date(2020, 8, 31)
    assert await db.prices.previous_close(priced, before, NONE) == 499.23
    assert await db.prices.previous_close(priced, before, SPLIT_BASIS) == (
        pytest.approx(124.8075)
    )
    assert await db.prices.previous_close(priced, before, TOTAL) == (
        pytest.approx(99.846)
    )
    assert await db.prices.previous_close(priced, date(2020, 8, 27), NONE) is None


async def test_latest_puts_the_close_before_on_the_last_ones_share_count(
    db, ticker, test_engine
):
    await _store(db, ticker)
    _adjust(test_engine, ticker)
    other = _add_ticker(test_engine, "MSFT", company="Microsoft Corp.")
    await _store(db, other, bars=[SEPTEMBER])
    unpriced = _add_ticker(test_engine, "TSLA", company="Tesla, Inc.")

    latest = await db.prices.latest([ticker, other, unpriced, ticker])
    assert set(latest) == {ticker, other}
    last = latest[ticker]
    assert (last.day, last.close, last.previous_day) == (
        date(2020, 8, 31),
        129.04,
        date(2020, 8, 28),
    )
    # 499.23 traded before the 4-for-1 split is 124.8075 after it.
    assert last.previous_close == pytest.approx(124.8075)
    lone = latest[other]
    assert (lone.close, lone.previous_day, lone.previous_close) == (130.0, None, None)
    assert await db.prices.latest([]) == {}


async def test_listings_serve_a_ticker_from_its_own_series_or_its_companys(
    db, ticker, test_engine
):
    assert await db.prices.listings(["AAPL"]) == {}

    await _store(db, ticker)
    own = _add_ticker(test_engine, "AAPL.B")
    await _store(db, own, bars=[SEPTEMBER])
    _add_ticker(test_engine, "AAPLX")
    _add_ticker(test_engine, "EMPTY", company="No Bars Inc.")

    found = await db.prices.listings([" aapl ", "AAPL.B", "aaplx", "EMPTY", "XYZ", ""])
    assert list(found) == ["AAPL", "AAPL.B", "AAPLX"]
    assert (found["AAPL"].ticker_id, found["AAPL"].ticker) == (ticker, "AAPL")
    assert found["AAPL.B"].ticker_id == own
    fallback = found["AAPLX"]
    assert (fallback.requested, fallback.ticker_id, fallback.ticker) == (
        "AAPLX",
        ticker,
        "AAPL",
    )
    assert (fallback.first_bar_date, fallback.last_bar_date) == (
        date(2020, 8, 27),
        date(2020, 8, 31),
    )
    assert (fallback.source, fallback.currency, fallback.exchange) == (
        "yahoo",
        "USD",
        "Nasdaq",
    )
    assert fallback.adjustments is None


async def test_a_listings_version_follows_its_bars_and_factors(db, ticker, test_engine):
    await _store(db, ticker)

    async def version() -> str:
        return (await db.prices.listings(["AAPL"]))["AAPL"].version

    first = await version()
    await _store(db, ticker)
    assert await version() == first

    _adjust(test_engine, ticker)
    with_factors = await version()
    assert with_factors != first
    _adjust(test_engine, ticker, factors=[(date(2020, 8, 31), 0.25, 0.24)])
    assert await version() not in (first, with_factors)

    changed = await version()
    await _store(db, ticker, bars=BARS + [SEPTEMBER])
    assert await version() != changed


# --- The fiscal link's reads -------------------------------------------------


def _company(test_engine, ticker: int) -> int:
    with test_engine.begin() as conn:
        return conn.execute(
            text("SELECT company_id FROM core.tickers WHERE id = :id"), {"id": ticker}
        ).scalar_one()


def _file(test_engine, company: int, *filings: tuple) -> None:
    with test_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO core.filing_entities (id, registry, number, status, "
                "company_id) VALUES (1, 'SEC', '320193', 'active', :c)"
            ),
            {"c": company},
        )
        for i, (form, filed, end, year, quarter, shell) in enumerate(filings, 1):
            conn.execute(
                text(
                    "INSERT INTO core.filings (id, company_id, filing_entity_id, "
                    "registry, number, form_type, filing_date, fiscal_period_end, "
                    "fiscal_year, fiscal_quarter, public_url, is_shell) VALUES "
                    "(:id, :c, 1, 'SEC', :number, :form, :filed, :end, :year, "
                    ":quarter, :url, :shell)"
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
                    "url": f"https://www.sec.gov/{i}-index.html",
                    "shell": shell,
                },
            )


FILINGS_2020 = (
    ("10-K", date(2019, 10, 31), date(2019, 9, 28), 2019, 4, False),
    ("10-Q", date(2020, 7, 31), date(2020, 6, 27), 2020, 3, False),
    ("10-K", date(2020, 10, 30), date(2020, 9, 26), 2020, 4, False),
    # A shell's report and a form that reports no period are neither read.
    ("10-Q", date(2019, 8, 1), date(2019, 6, 29), 2019, 3, True),
    ("8-K", date(2020, 10, 29), date(2020, 9, 26), 2020, 4, False),
)


async def test_the_calendar_and_filings_leave_a_shell_and_other_forms_out(
    db, ticker, test_engine
):
    company = _company(test_engine, ticker)
    assert await db.prices.calendar(company) is None
    assert await db.prices.filings(company) == []

    _file(test_engine, company, *FILINGS_2020)
    calendar = await db.prices.calendar(company)
    assert calendar is not None
    assert calendar.period_end_of(2020, 3) == date(2020, 6, 27)
    assert calendar.period_end_of(2020, 4) == date(2020, 9, 26)
    # The shell's 10-Q declared none of the company's quarters.
    assert calendar.period_end_of(2019, 3) != date(2019, 6, 29)

    filed = await db.prices.filings(company)
    assert [(f.form_type, f.filing_date, f.fiscal_quarter) for f in filed] == [
        ("10-K", date(2019, 10, 31), 4),
        ("10-Q", date(2020, 7, 31), 3),
        ("10-K", date(2020, 10, 30), 4),
    ]
    assert filed[1].url == "https://www.sec.gov/2-index.html"
    assert filed[1].fiscal_period_end == date(2020, 6, 27)


async def test_a_days_release_is_its_first_edgar_release_or_letter(
    db, ticker, test_engine
):
    company = _company(test_engine, ticker)
    documents = [
        # Two exhibits of one 8-K: the release wins over the deck.
        ("edgar", "8-K", "presentation", "2020-10-29", "https://e/deck.pdf"),
        ("edgar", "8-K", "release", "2020-10-29", "https://e/release.htm"),
        ("edgar", "6-K", "letter", "2020-07-30", "https://e/letter.htm"),
        # Neither an IR copy nor a 10-Q's MD&A dates a release.
        ("ir", None, "release", "2020-04-30", "https://ir/release.pdf"),
        ("edgar", "10-Q", "mdna", "2020-05-01", "https://e/mdna.htm"),
    ]
    with test_engine.begin() as conn:
        for source, form, kind, day, url in documents:
            conn.execute(
                text(
                    "INSERT INTO docs.source_documents (company_id, source, "
                    "form_type, document_type, published_date, url, sha256, size, "
                    "content_type) VALUES (:c, :source, :form, :kind, :day, :url, "
                    ":url, 1, 'html')"
                ),
                {
                    "c": company,
                    "source": source,
                    "form": form,
                    "kind": kind,
                    "day": date.fromisoformat(day),
                    "url": url,
                },
            )
    assert await db.prices.release_documents(company) == {
        date(2020, 7, 30): "https://e/letter.htm",
        date(2020, 10, 29): "https://e/release.htm",
    }
    assert await db.prices.release_documents(company + 1) == {}


async def test_periods_are_a_listings_quarters_or_its_years_in_order(
    db, ticker, test_engine
):
    rows = [(2020, 4), (2020, 0), (2019, 4), (2020, 3), (2019, 0)]
    with test_engine.begin() as conn:
        for year, quarter in rows:
            conn.execute(
                text(
                    "INSERT INTO derived.period_prices (company_id, ticker_id, "
                    "fiscal_year, fiscal_quarter, period_start, period_end, "
                    "close_date, close, average_close, high, low, volume, "
                    "trading_days, split_factor, total_factor) SELECT company_id, "
                    "id, :year, :quarter, '2020-01-01', '2020-03-31', "
                    "'2020-03-31', 112.28, 110.5, 120, 100, 5000, 63, 1, 0.97 "
                    "FROM core.tickers WHERE id = :id"
                ),
                {"id": ticker, "year": year, "quarter": quarter},
            )
    quarters = await db.prices.periods(ticker, yearly=False)
    assert [(p.fiscal_year, p.fiscal_quarter) for p in quarters] == [
        (2019, 4),
        (2020, 3),
        (2020, 4),
    ]
    years = await db.prices.periods(ticker, yearly=True)
    assert [(p.fiscal_year, p.fiscal_quarter) for p in years] == [(2019, 0), (2020, 0)]
    first = quarters[0]
    assert (first.close, first.volume, first.trading_days) == (
        Decimal("112.280000"),
        5000,
        63,
    )
    assert (first.split_factor, first.total_factor) == (1.0, 0.97)
    assert await db.prices.periods(ticker + 1, yearly=False) == []


async def test_all_series_gives_each_series_row_by_ticker(db, ticker):
    assert await db.prices.all_series() == {}
    await _store(db, ticker)
    (state,) = (await db.prices.all_series()).values()
    assert (state.ticker_id, state.status, state.final_through) == (
        ticker,
        "ok",
        date(2020, 8, 31),
    )


async def test_one_run_at_a_time_holds_the_prices_lock(db):
    async with db.prices.run_lock() as first:
        assert first
        async with db.prices.run_lock() as second:
            assert not second
    async with db.prices.run_lock() as again:
        assert again


async def test_ratio_reads_move_with_what_the_ratios_read_and_not_with_a_bar(
    db, ticker, test_engine
):
    """The prices ingest refreshes a company's ratios only where this hash
    moved: a new bar inside an open period reads into no ratio, a dividend
    and a closed period's price do."""
    await _store(db, ticker)
    company = (await db.prices.listings(["AAPL"]))["AAPL"].company_id
    before = await db.prices.ratio_reads([company, 999])
    assert set(before) == {company}

    await _store(db, ticker, bars=BARS + [SEPTEMBER])
    assert await db.prices.ratio_reads([company]) == before

    await _store(db, ticker, bars=BARS + [SEPTEMBER], actions=[DIVIDEND_2020])
    with_dividend = await db.prices.ratio_reads([company])
    assert with_dividend != before

    with test_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO derived.period_prices (company_id, ticker_id, "
                "fiscal_year, fiscal_quarter, period_start, period_end, "
                "close_date, close, average_close, high, low, volume, "
                "trading_days, split_factor, total_factor) VALUES (:c, :t, 2020, "
                "4, '2020-06-28', '2020-09-26', '2020-09-25', 112.28, 110, 120, "
                "100, 1000, 63, 1, 1)"
            ),
            {"c": company, "t": ticker},
        )
    with_period = await db.prices.ratio_reads([company])
    assert with_period != with_dividend
    assert await db.prices.ratio_reads([]) == {}

    # The shares a unit stands for move it.
    assert await db.prices.set_units({ticker: Decimal(5)}) == {ticker}
    with_units = await db.prices.ratio_reads([company])
    assert with_units != with_period

    # A rate of a currency the company's inputs are in moves it on a day
    # the ratios read (a period's close), and not on another.
    with test_engine.begin() as conn:
        conn.execute(text("DELETE FROM core.usd_exchange_rates WHERE currency = 'TWD'"))
        conn.execute(
            text(
                "INSERT INTO derived.ratio_inputs (company_id, input, granularity, "
                "fiscal_year, fiscal_quarter, currency, source) VALUES (:c, "
                "'revenue', 'quarterly', 2020, 4, 'TWD', 'statement')"
            ),
            {"c": company},
        )
        conn.execute(
            text(
                "INSERT INTO core.usd_exchange_rates (currency, rate_date, "
                "units_per_usd) VALUES ('TWD', '2020-07-01', 29.5)"
            )
        )
    try:
        with_currency = await db.prices.ratio_reads([company])
        with test_engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO core.usd_exchange_rates (currency, rate_date, "
                    "units_per_usd) VALUES ('TWD', '2020-09-25', 29.4)"
                )
            )
        with_rate = await db.prices.ratio_reads([company])
        assert with_rate != with_currency
        with test_engine.begin() as conn:
            conn.execute(
                text(
                    "INSERT INTO core.usd_exchange_rates (currency, rate_date, "
                    "units_per_usd) VALUES ('TWD', '2020-09-28', 29.3)"
                )
            )
        assert await db.prices.ratio_reads([company]) == with_rate
    finally:
        with test_engine.begin() as conn:
            conn.execute(
                text("DELETE FROM core.usd_exchange_rates WHERE currency = 'TWD'")
            )
            conn.execute(
                text("DELETE FROM derived.ratio_inputs WHERE company_id = :c"),
                {"c": company},
            )
