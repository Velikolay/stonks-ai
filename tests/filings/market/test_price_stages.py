"""The prices pipeline's ``price_adjustments`` stage on frames built by
hand: one row per listing and ex-date, whatever order the rows come in."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import polars as pl
import pytest

from filings.core.inputs import CompanyData
from filings.core.schemas import PRICE_ACTIONS, PRICE_ADJUSTMENTS, PRICE_BARS
from filings.market.prices.stages import PRICES, run_price_adjustments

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


def test_the_pipeline_reads_the_price_tables_and_no_config():
    (stage,) = PRICES.stages
    assert (stage.name, stage.group) == ("price_adjustments", "prices")
    assert set(stage.reads) == {"price_bars", "price_actions"}
    assert PRICES.config == () and PRICES.isolated
