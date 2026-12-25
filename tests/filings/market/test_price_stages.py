"""The prices pipeline's stages on frames built by hand: ``price_adjustments``
gives one row per listing and ex-date, ``period_prices`` one per listing
and closed fiscal period, whatever order the rows come in."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import polars as pl
import pytest

from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of
from filings.core.schemas import (
    FILINGS,
    PERIOD_PRICES,
    PRICE_ACTIONS,
    PRICE_ADJUSTMENTS,
    PRICE_BARS,
)
from filings.market.prices.stages import (
    PRICES,
    run_period_prices,
    run_price_adjustments,
)

AAPL, GOOG = 1, 3


def _bars(*rows: tuple[int, date, str]) -> pl.DataFrame:
    return pl.DataFrame(
        [
            (ticker, day, Decimal(c), Decimal(c), Decimal(c), Decimal(c), 1000)
            for ticker, day, c in rows
        ],
        schema=PRICE_BARS.schema,
        orient="row",
    )


def _actions(*rows: tuple) -> pl.DataFrame:
    return pl.DataFrame(
        [
            (ticker, day, kind, new, old, amount, "provider")
            for ticker, day, kind, new, old, amount in rows
        ],
        schema=PRICE_ACTIONS.schema,
        orient="row",
    )


BARS = _bars(
    (AAPL, date(2020, 8, 6), "455.61"),
    (AAPL, date(2020, 8, 7), "444.45"),
    (AAPL, date(2020, 8, 28), "499.23"),
    (AAPL, date(2020, 8, 31), "129.04"),
    (GOOG, date(2022, 7, 15), "2255.34"),
    (GOOG, date(2022, 7, 18), "109.03"),
)
ACTIONS = _actions(
    (AAPL, date(2020, 8, 7), "dividend", None, None, Decimal("0.82")),
    (AAPL, date(2020, 8, 31), "split", Decimal(4), Decimal(1), None),
    (GOOG, date(2022, 7, 18), "split", Decimal(20), Decimal(1), None),
)


def _run(bars: pl.DataFrame, actions: pl.DataFrame, seed=None) -> pl.DataFrame:
    data = CompanyData(2, shuffle_seed=seed)
    data.put(PRICE_BARS, bars)
    data.put(PRICE_ACTIONS, actions)
    return run_price_adjustments(data)


def test_each_listing_gets_a_factor_per_ex_date():
    out = _run(BARS, ACTIONS)
    assert out.schema == PRICE_ADJUSTMENTS.schema
    rows = out.rows()
    assert [r[:3] for r in rows] == [
        (2, AAPL, date(2020, 8, 7)),
        (2, AAPL, date(2020, 8, 31)),
        (2, GOOG, date(2022, 7, 18)),
    ]
    dividend, split, goog = rows
    assert (split[3], split[4]) == (0.25, 0.25)
    assert dividend[3] == 0.25
    assert dividend[4] == pytest.approx(0.25 * (1 - 0.82 / 455.61))
    assert (goog[3], goog[4]) == (0.05, 0.05)


@pytest.mark.parametrize("seed", [1, 7, 42])
def test_the_order_of_the_rows_changes_nothing(seed):
    assert _run(BARS, ACTIONS, seed).equals(_run(BARS, ACTIONS))


def test_a_company_with_no_actions_has_no_factors():
    out = _run(BARS, PRICE_ACTIONS.empty())
    assert out.is_empty() and out.schema == PRICE_ADJUSTMENTS.schema
    assert _run(PRICE_BARS.empty(), PRICE_ACTIONS.empty()).is_empty()


def test_the_pipeline_reads_the_price_tables_the_filings_and_no_config():
    adjustments, periods = PRICES.stages
    assert (adjustments.name, adjustments.group) == ("price_adjustments", "prices")
    assert set(adjustments.reads) == {"price_bars", "price_actions"}
    assert (periods.name, periods.group) == ("period_prices", "prices")
    assert set(periods.reads) == {"price_bars", "price_adjustments", "filings"}
    assert PRICES.config == () and PRICES.isolated


# --- period_prices -----------------------------------------------------------

#: Apple's fiscal 2020 and the 10-K before it. Its quarters closed on
#: Saturdays; fiscal 2019's first three quarters have no filing here.
FILED = pl.DataFrame(
    [
        (id_, 2, None, "edgar", f"0000320193-{id_}", form, filed, end, year, quarter)
        for id_, form, filed, end, year, quarter in [
            (1, "10-K", date(2019, 10, 31), date(2019, 9, 28), 2019, 4),
            (2, "10-Q", date(2020, 1, 29), date(2019, 12, 28), 2020, 1),
            (3, "10-Q", date(2020, 5, 1), date(2020, 3, 28), 2020, 2),
            (4, "10-Q", date(2020, 7, 31), date(2020, 6, 27), 2020, 3),
            (5, "10-K", date(2020, 10, 30), date(2020, 9, 26), 2020, 4),
            # A prior filing (a negative id) closes no period.
            (-5, "10-K", date(2020, 10, 30), date(2019, 9, 1), 2019, 4),
        ]
    ],
    schema={
        k: v for k, v in FILINGS.schema.items() if k not in ("public_url", "is_shell")
    },
    orient="row",
).with_columns(
    pl.lit(None, pl.String).alias("public_url"), pl.lit(False).alias("is_shell")
)

PERIOD_BARS = _bars(
    (AAPL, date(2019, 6, 21), "198.78"),
    (AAPL, date(2020, 6, 26), "353.63"),
    (AAPL, date(2020, 8, 27), "500.04"),
    (AAPL, date(2020, 8, 28), "499.23"),
    (AAPL, date(2020, 8, 31), "129.04"),
    (AAPL, date(2020, 9, 25), "112.28"),
    (AAPL, date(2020, 9, 28), "114.96"),
    (GOOG, date(2020, 6, 26), "1424.64"),
    (GOOG, date(2020, 9, 25), "1444.96"),
    (GOOG, date(2020, 9, 28), "1464.52"),
)
#: The 4-for-1 split of 2020-08-31, with a dividend folded into the total
#: factor; as price_adjustments writes it, a row holds before its ex-date.
FACTORS = pl.DataFrame(
    [(2, AAPL, date(2020, 8, 31), 0.25, 0.2475)],
    schema=PRICE_ADJUSTMENTS.schema,
    orient="row",
)


def _periods(bars=PERIOD_BARS, filed=FILED, factors=FACTORS, seed=None):
    data = CompanyData(2, shuffle_seed=seed)
    data.put(PRICE_BARS, bars)
    data.put(PRICE_ADJUSTMENTS, factors)
    data.put(FILINGS, filed)
    return run_period_prices(data)


def _row(out: pl.DataFrame, ticker: int, year: int, quarter: int) -> dict:
    (row,) = out.filter(
        (pl.col("ticker_id") == ticker)
        & (pl.col("fiscal_year") == year)
        & (pl.col("fiscal_quarter") == quarter)
    ).to_dicts()
    return row


def test_a_quarter_closes_on_its_last_trading_day_on_that_days_share_count():
    out = _periods()
    assert out.schema == PERIOD_PRICES.schema
    q4 = _row(out, AAPL, 2020, 4)
    assert (q4["period_start"], q4["period_end"]) == (
        date(2020, 6, 28),
        date(2020, 9, 26),
    )
    # The quarter ends on a Saturday: its close is Friday's.
    assert (q4["close_date"], q4["close"]) == (date(2020, 9, 25), Decimal("112.28"))
    # The split inside the quarter moves none of them: the two days before it
    # are put on the 4-for-1 count of the quarter's last day.
    assert q4["average_close"] == pytest.approx(
        (125.01 + 124.8075 + 129.04 + 112.28) / 4
    )
    assert (q4["high"], q4["low"]) == pytest.approx((129.04, 112.28))
    assert (q4["volume"], q4["trading_days"]) == (4000 + 4000 + 1000 + 1000, 4)
    assert (q4["split_factor"], q4["total_factor"]) == (1.0, 1.0)


def test_a_quarter_before_the_split_keeps_its_own_share_count_and_factors():
    q3 = _row(_periods(), AAPL, 2020, 3)
    assert (q3["period_start"], q3["period_end"]) == (
        date(2020, 3, 29),
        date(2020, 6, 27),
    )
    assert (q3["close_date"], q3["close"], q3["volume"]) == (
        date(2020, 6, 26),
        Decimal("353.63"),
        1000,
    )
    assert (q3["split_factor"], q3["total_factor"]) == (0.25, 0.2475)


def test_a_year_holds_its_quarters_bars_on_its_last_days_count():
    year = _row(_periods(), AAPL, 2020, 0)
    assert (year["period_start"], year["period_end"]) == (
        date(2019, 9, 29),
        date(2020, 9, 26),
    )
    assert (year["close"], year["trading_days"]) == (Decimal("112.28"), 5)
    assert (year["high"], year["low"]) == pytest.approx((129.04, 88.4075))


def test_a_quarter_before_the_first_filing_takes_the_calendars_estimate():
    out = _periods()
    calendar = calendar_of(FILED)
    q3 = _row(out, AAPL, 2019, 3)
    assert q3["period_end"] == calendar.period_end_of(2019, 3)
    assert (q3["close_date"], q3["close"]) == (date(2019, 6, 21), Decimal("198.78"))
    # The 10-K's own year end, not the prior filing's.
    assert _row(out, AAPL, 2019, 0)["period_end"] == date(2019, 9, 28)


def test_a_period_is_left_out_until_a_bar_on_or_after_its_end():
    out = _periods()
    # Monday's bar opens fiscal 2021; its first quarter has not closed.
    assert out.filter(pl.col("fiscal_year") == 2021).is_empty()
    assert not out.filter(
        (pl.col("fiscal_year") == 2020) & (pl.col("fiscal_quarter") == 4)
    ).is_empty()

    # Through Friday, the quarter ending on Saturday is still open.
    friday = _periods(bars=PERIOD_BARS.filter(pl.col("trade_date") < date(2020, 9, 28)))
    assert friday.filter(
        (pl.col("fiscal_year") == 2020) & (pl.col("fiscal_quarter").is_in([0, 4]))
    ).is_empty()
    assert not friday.filter(pl.col("fiscal_quarter") == 3).is_empty()


def test_each_listing_is_priced_on_its_own_bars_and_factors():
    out = _periods()
    goog = out.filter(pl.col("ticker_id") == GOOG)
    assert goog.select("fiscal_year", "fiscal_quarter").rows() == [
        (2020, 0),
        (2020, 3),
        (2020, 4),
    ]
    q3 = _row(out, GOOG, 2020, 3)
    assert (q3["close"], q3["split_factor"]) == (Decimal("1424.64"), 1.0)
    assert (out["company_id"] == 2).all()
    assert out.select("ticker_id", "fiscal_year", "fiscal_quarter").rows() == sorted(
        out.select("ticker_id", "fiscal_year", "fiscal_quarter").rows()
    )


@pytest.mark.parametrize("seed", [1, 7, 42])
def test_the_order_of_the_period_rows_changes_nothing(seed):
    assert _periods(seed=seed).equals(_periods())


def test_no_calendar_or_no_bars_prices_no_period():
    assert _periods(filed=FILINGS.empty()).is_empty()
    assert _periods(bars=PRICE_BARS.empty()).is_empty()
    # A listing with no factors is on its own share count throughout.
    plain = _periods(factors=PRICE_ADJUSTMENTS.empty())
    assert _row(plain, AAPL, 2020, 3)["split_factor"] == 1.0
