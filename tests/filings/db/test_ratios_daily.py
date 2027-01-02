"""The daily market ratios against the migrated test database: each bar's
close on today's share count, by its base's own split factor, over the
base in effect that day, rolled up
as /prices rolls up its bars, on the basis asked for; the window's
statistics; each listing's ratios on its last bar; and each company's
latest trailing-twelve-month period ratios."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest
from sqlalchemy import text

from filings.models.prices import SPLIT, PriceAction, PriceBar
from filings.ratios.catalog import MARKET_RATIOS, RATIOS

START, END = date(2020, 1, 1), date(2020, 12, 31)


def _bar(day: date, close: str) -> PriceBar:
    price = Decimal(close)
    return PriceBar(day, price, price + 1, price - 1, price, 1000)


#: Four days around a 4-for-1 split that goes ex on 2020-08-31.
BARS = [
    _bar(date(2020, 8, 27), "500.00"),
    _bar(date(2020, 8, 28), "480.00"),
    _bar(date(2020, 8, 31), "125.00"),
    _bar(date(2020, 9, 1), "130.00"),
]


def _ex(name: str) -> tuple[str, str]:
    return name, RATIOS[name].daily or ""


PE, MARKET_CAP, PB = _ex("pe"), _ex("market_cap"), _ex("pb")
FORWARD_PE, PEG, FORWARD_PS = _ex("forward_pe"), _ex("peg"), _ex("forward_ps")
GROWTH = _ex("expected_eps_growth")


@pytest.fixture
def ticker(test_engine) -> int:
    with test_engine.begin() as conn:
        conn.execute(text("TRUNCATE core.companies RESTART IDENTITY CASCADE"))
        conn.execute(
            text(
                "TRUNCATE derived.price_adjustments, derived.valuation_bases, "
                "derived.period_ratios, derived.forward_bases"
            )
        )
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


def _base(conn, ticker, day, quarter, basis="as_known", **fields) -> None:
    columns = ["company_id", "ticker_id", "basis", "effective_date"]
    columns += ["fiscal_year", "fiscal_quarter", *fields]
    conn.execute(
        text(
            f"INSERT INTO derived.valuation_bases ({', '.join(columns)}) "
            f"SELECT company_id, id, :basis, :day, :year, :quarter"
            + "".join(f", :{k}" for k in fields)
            + " FROM core.tickers WHERE id = :id"
        ),
        {
            "id": ticker,
            "basis": basis,
            "day": day,
            "year": quarter[0],
            "quarter": quarter[1],
            **fields,
        },
    )


@pytest.fixture
async def priced(db, ticker, test_engine) -> int:
    await db.prices.store(
        ticker,
        source="yahoo",
        symbol="AAPL",
        currency="USD",
        final_through=BARS[-1].day,
        bars=BARS,
        actions=[PriceAction(date(2020, 8, 31), SPLIT, Decimal(4), Decimal(1))],
        since=None,
    )
    with test_engine.begin() as conn:
        # The price charts' factor, which the ratios do not read: a
        # provider's list can hold what is no share count (a spin-off).
        conn.execute(
            text(
                "INSERT INTO derived.price_adjustments (company_id, ticker_id, "
                "ex_date, split_factor, total_factor) SELECT company_id, id, "
                "'2020-08-31', 0.2, 0.2 FROM core.tickers WHERE id = :id"
            ),
            {"id": ticker},
        )
        # Bases on today's share count: one from the day after the first
        # bar, its closes a quarter of today's shares until the split's
        # row, a loss quarter from September, and a restated basis.
        old = Decimal("0.25")
        _base(
            conn,
            ticker,
            date(2020, 8, 28),
            (2020, 3),
            split_factor=old,
            eps_ttm=2,
            shares=100,
        )
        _base(conn, ticker, date(2020, 8, 31), (2020, 3), eps_ttm=2, shares=100)
        _base(
            conn, ticker, date(2020, 9, 1), (2020, 4), eps_ttm=-1, shares=100, equity=0
        )
        _base(
            conn,
            ticker,
            date(2020, 8, 28),
            (2020, 3),
            "restated",
            split_factor=old,
            eps_ttm=4,
        )
        _base(conn, ticker, date(2020, 8, 31), (2020, 3), "restated", eps_ttm=4)
    return ticker


async def test_each_day_divides_its_close_on_todays_count_by_its_base(db, priced):
    rows = await db.ratios.daily(
        priced, "as_known", START, END, "day", [PE, MARKET_CAP]
    )
    assert rows == [
        # No base is in effect yet.
        (date(2020, 8, 27), None, None),
        # 480 on the old count is 120 on today's.
        (date(2020, 8, 28), pytest.approx(60.0), pytest.approx(12000.0)),
        (date(2020, 8, 31), pytest.approx(62.5), pytest.approx(12500.0)),
        # A loss gives no P/E; the market cap still is one.
        (date(2020, 9, 1), None, pytest.approx(13000.0)),
    ]
    # An equity at zero gives no P/B, and no base before it none either.
    pb = await db.ratios.daily(priced, "as_known", START, END, "day", [PB])
    assert [r[1] for r in pb] == [None, None, None, None]


async def test_a_close_in_another_currency_is_put_on_a_share_and_the_bases_currency(
    db, priced, test_engine
):
    """TSMC's case: an ADS of five shares in dollars beside bases in TWD.
    Each close is divided by the five shares and converted by the TWD rate
    of its own day, the latest within 14 days; a day the rates do not
    reach has no value."""
    assert await db.prices.set_units({priced: Decimal(5)}) == {priced}
    assert await db.prices.set_units({priced: Decimal(5)}) == set()
    with test_engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE derived.valuation_bases SET currency = 'TWD' WHERE ticker_id = :id"
            ),
            {"id": priced},
        )
        conn.execute(text("DELETE FROM core.usd_exchange_rates WHERE currency = 'TWD'"))
        conn.execute(
            text(
                "INSERT INTO core.usd_exchange_rates (currency, rate_date, units_per_usd) "
                "VALUES ('TWD', '2020-08-14', 30), ('TWD', '2020-08-31', 32)"
            )
        )
    try:
        rows = await db.ratios.daily(
            priced, "as_known", START, END, "day", [PE, MARKET_CAP]
        )
        assert rows == [
            (date(2020, 8, 27), None, None),
            # 480 on the old count is 120 on today's, 24 a share, NT$720 at
            # the 14th's rate, 14 days back.
            (date(2020, 8, 28), pytest.approx(360.0), pytest.approx(72000.0)),
            (date(2020, 8, 31), pytest.approx(400.0), pytest.approx(80000.0)),
            (date(2020, 9, 1), None, pytest.approx(83200.0)),
        ]
        latest = await db.ratios.latest([priced], "as_known", [MARKET_CAP])
        assert latest[priced]["currency"] == "TWD"
        assert latest[priced]["market_cap"] == pytest.approx(83200.0)
        assert await db.ratios.rates_version(["TWD", "USD"], START, END) != ""
        assert await db.ratios.rates_version(["USD"], START, END) == ""
        with test_engine.begin() as conn:
            conn.execute(
                text(
                    "DELETE FROM core.usd_exchange_rates WHERE currency = 'TWD' "
                    "AND rate_date = '2020-08-14'"
                )
            )
        rows = await db.ratios.daily(priced, "as_known", START, END, "day", [PE])
        # The 28th has no rate within 14 days.
        assert rows[1] == (date(2020, 8, 28), None)
    finally:
        with test_engine.begin() as conn:
            conn.execute(
                text("DELETE FROM core.usd_exchange_rates WHERE currency = 'TWD'")
            )


async def test_a_bucket_takes_its_last_bars_value(db, priced):
    weeks = await db.ratios.daily(priced, "as_known", START, END, "week", [MARKET_CAP])
    assert weeks == [
        (date(2020, 8, 28), pytest.approx(12000.0)),
        (date(2020, 9, 1), pytest.approx(13000.0)),
    ]
    (year,) = await db.ratios.daily(priced, "as_known", START, END, "year", [PE])
    # The year's last bar is a loss's.
    assert year == (date(2020, 9, 1), None)


async def test_the_basis_reads_its_own_bases(db, priced):
    rows = await db.ratios.daily(priced, "restated", START, END, "day", [PE])
    assert [r[1] for r in rows] == [
        None,
        pytest.approx(30.0),
        pytest.approx(31.25),
        pytest.approx(32.5),
    ]


async def test_the_window_bounds_the_days_and_the_stats(db, priced):
    rows = await db.ratios.daily(
        priced, "as_known", date(2020, 8, 31), END, "day", [MARKET_CAP]
    )
    assert [r[0] for r in rows] == [date(2020, 8, 31), date(2020, 9, 1)]
    stats = await db.ratios.daily_stats(
        priced, "as_known", START, END, [MARKET_CAP, PE]
    )
    assert stats["market_cap"] == pytest.approx(
        {
            "min": 12000.0,
            "max": 13000.0,
            "mean": 12500.0,
            "median": 12500.0,
            # Interpolated between the three days: 12,000, 12,500, 13,000.
            "p25": 12250.0,
            "p75": 12750.0,
            # The last value is the highest of the three days with one.
            "percentile": 100.0,
        }
    )
    # The P/E's last value is that of its last day with one, a loss after it.
    assert stats["pe"] == pytest.approx(
        {
            "min": 60.0,
            "max": 62.5,
            "mean": 61.25,
            "median": 61.25,
            "p25": 60.625,
            "p75": 61.875,
            "percentile": 100.0,
        }
    )


async def test_every_market_ratio_of_the_catalog_runs_in_the_daily_query(db, priced):
    pairs = [_ex(r.key) for r in MARKET_RATIOS]
    assert all(sql for _, sql in pairs)
    rows = await db.ratios.daily(priced, "as_known", START, END, "day", pairs)
    assert len(rows) == len(BARS) and all(len(r) == len(pairs) + 1 for r in rows)
    by_key = dict(zip((k for k, _ in pairs), zip(*(r[1:] for r in rows))))
    assert by_key["market_cap"][1] == pytest.approx(12000.0)


async def test_a_flag_says_where_a_figure_held_above_zero_was_not(db, priced):
    """The loss quarter from September: no P/E, and its flag says the EPS
    was at or below zero; before the first base the flag is 0, since there
    was no figure at all. Every market ratio's flag runs in the query."""
    flags = [
        (f"{r.key}_flag", r.daily_below_zero)
        for r in MARKET_RATIOS
        if r.daily_below_zero is not None
    ]
    rows = await db.ratios.daily(priced, "as_known", START, END, "day", flags)
    by_key = dict(zip((k for k, _ in flags), zip(*(r[1:] for r in rows))))
    assert by_key["pe_flag"] == (0, 0, 0, 1)
    # An equity at zero is at or below it too.
    assert by_key["pb_flag"] == (0, 0, 0, 1)


async def test_an_expression_may_name_only_the_close_and_the_bases(db, priced):
    for sql in ("pg_sleep(1)", "p; DROP TABLE x", "p -- comment", "(SELECT 1)"):
        with pytest.raises(ValueError):
            await db.ratios.daily(priced, "as_known", START, END, "day", [("bad", sql)])
    with pytest.raises(ValueError, match="key"):
        await db.ratios.daily(priced, "as_known", START, END, "day", [("Bad", "p")])
    with pytest.raises(ValueError, match="unit"):
        await db.ratios.daily(priced, "as_known", START, END, "hour", [PE])


async def test_latest_reads_each_listings_last_bar_and_its_base(
    db, priced, test_engine
):
    with test_engine.begin() as conn:
        bare = conn.execute(
            text(
                "INSERT INTO core.tickers (ticker, exchange, status, company_id) "
                "SELECT 'AAPX', 'Nasdaq', 'active', company_id FROM core.tickers "
                "WHERE id = :id RETURNING id"
            ),
            {"id": priced},
        ).scalar_one()
    await db.prices.store(
        bare,
        source="yahoo",
        symbol="AAPX",
        currency="USD",
        final_through=BARS[0].day,
        bars=BARS[:1],
        actions=[],
        since=None,
    )
    latest = await db.ratios.latest([priced, bare, 999], "as_known", [PE, MARKET_CAP])
    assert set(latest) == {priced, bare}
    last = latest[priced]
    assert last["trade_date"] == date(2020, 9, 1)
    assert (last["fiscal_year"], last["fiscal_quarter"]) == (2020, 4)
    assert last["pe"] is None and last["market_cap"] == pytest.approx(13000.0)
    assert last["approximate_fields"] == []
    # A listing with no base has its bar and no ratio.
    assert latest[bare]["fiscal_year"] is None and latest[bare]["market_cap"] is None
    assert latest[bare]["approximate_fields"] == []


async def test_a_base_names_the_fields_read_from_a_stand_in(db, priced, test_engine):
    # The last base, as a refresh writes it where Walmart's intangible
    # assets are its indefinite-lived alone.
    with test_engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE derived.valuation_bases SET approximate_fields = "
                "ARRAY['tangible_equity'] WHERE ticker_id = :id "
                "AND basis = 'as_known' AND effective_date = '2020-09-01'"
            ),
            {"id": priced},
        )
    bases = await db.ratios.bases(priced, "as_known")
    assert bases[-1]["approximate_fields"] == ["tangible_equity"]
    assert all(b["approximate_fields"] == [] for b in bases[:-1])
    latest = await db.ratios.latest([priced], "as_known", [MARKET_CAP])
    assert latest[priced]["approximate_fields"] == ["tangible_equity"]


def _forward(conn, ticker, day, **fields) -> None:
    columns = ["company_id", "ticker_id", "effective_date", "fiscal_year"]
    columns += ["fy1_start", "fy1_end", "approximate", *fields]
    conn.execute(
        text(
            f"INSERT INTO derived.forward_bases ({', '.join(columns)}) "
            "SELECT company_id, id, :day, 2020, '2019-09-28', '2020-09-26', false"
            + "".join(f", :{k}" for k in fields)
            + " FROM core.tickers WHERE id = :id"
        ),
        {"id": ticker, "day": day, **fields},
    )


#: Fiscal 2020's consensus, on today's count: the provider's own split
#: factor puts the closes before the split on it.
CONSENSUS = dict(
    eps_currency="USD",
    eps_fy1=Decimal(3),
    eps_fy2=Decimal(4),
    eps_year_ago=Decimal("2.5"),
    revenue_currency="USD",
    revenue_fy1=Decimal(250),
    revenue_fy2=Decimal(300),
    eps_growth_long_term=Decimal("0.1"),
)


async def test_the_forward_ratios_divide_each_close_by_the_consensus_of_its_day(
    db, priced, test_engine
):
    with test_engine.begin() as conn:
        _forward(
            conn, priced, date(2020, 8, 28), split_factor=Decimal("0.25"), **CONSENSUS
        )
        _forward(conn, priced, date(2020, 8, 31), split_factor=Decimal(1), **CONSENSUS)
        # The consensus went stale: nothing to divide by.
        _forward(conn, priced, date(2020, 9, 1), split_factor=Decimal(1))
    rows = await db.ratios.daily(
        priced, "as_known", START, END, "day", [FORWARD_PE, PEG, FORWARD_PS, GROWTH]
    )

    def ntm(first, second, day):
        share = (date(2020, 9, 26) - day).days / 364
        return first * share + second * (1 - share)

    eps = ntm(3, 4, date(2020, 8, 28))
    revenue = ntm(250, 300, date(2020, 8, 28))
    assert rows[0] == (date(2020, 8, 27), None, None, None, None)
    # 480 on the old count is 120 on today's.
    assert rows[1] == (
        date(2020, 8, 28),
        pytest.approx(120 / eps),
        pytest.approx(120 / eps / 10),
        pytest.approx(12000 / revenue),
        pytest.approx(20.0),
    )
    assert rows[2][1] == pytest.approx(125 / ntm(3, 4, date(2020, 8, 31)))
    assert rows[3] == (date(2020, 9, 1), None, None, None, None)
    latest = await db.ratios.latest([priced], "as_known", [FORWARD_PE, MARKET_CAP])
    assert latest[priced]["forward_pe"] is None
    assert latest[priced]["market_cap"] == pytest.approx(13000.0)
    with test_engine.begin() as conn:
        conn.execute(
            text(
                "DELETE FROM derived.forward_bases WHERE effective_date = '2020-09-01'"
            )
        )
    latest = await db.ratios.latest([priced], "as_known", [FORWARD_PE])
    assert latest[priced]["forward_pe"] == pytest.approx(
        130 / ntm(3, 4, date(2020, 9, 1))
    )
    stored = await db.ratios.forward_bases(priced)
    assert [r["effective_date"] for r in stored] == [
        date(2020, 8, 28),
        date(2020, 8, 31),
    ]


async def test_latest_period_ratios_take_each_ratios_last_period(
    db, ticker, test_engine
):
    with test_engine.begin() as conn:
        for year, quarter, value in [(2019, 4, 40), (2020, 2, 42), (2020, 3, None)]:
            conn.execute(
                text(
                    "INSERT INTO derived.period_ratios (company_id, ratio, "
                    "granularity, fiscal_year, fiscal_quarter, value) "
                    "VALUES (1, 'gross_margin', 'ttm', :y, :q, :v)"
                ),
                {"y": year, "q": quarter, "v": value},
            )
    (row,) = await db.ratios.latest_period_ratios([1], "ttm", ["gross_margin"])
    # The last period with a value: a quarter with none is passed over.
    assert (row["fiscal_year"], row["fiscal_quarter"], row["value"]) == (2020, 2, 42)
    assert await db.ratios.latest_period_ratios([1], "yearly", ["gross_margin"]) == []
