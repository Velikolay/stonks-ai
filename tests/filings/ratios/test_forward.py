"""The forward inputs at each fiscal period's close
(:mod:`filings.ratios.forward`): read from the forward base in effect that
day, on the market inputs' share count and currency."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from fractions import Fraction
from typing import Any

import polars as pl

from filings.core.schemas import FORWARD_BASES, PERIOD_PRICES
from filings.ratios.formulas import QUARTERLY, YEARLY
from filings.ratios.forward import ESTIMATES_SOURCE, forward_figures
from filings.ratios.market import Rates
from filings.splits.listing import PriceSplit

Q3 = (QUARTERLY, 2019, 3)
FY = (YEARLY, 2019, 0)


def _closes(*rows: tuple) -> pl.DataFrame:
    """(fiscal_year, fiscal_quarter, period_end, close_date)"""
    return pl.DataFrame(
        [
            {
                "company_id": 1,
                "ticker_id": 1,
                "fiscal_year": year,
                "fiscal_quarter": quarter,
                "period_start": None,
                "period_end": end,
                "close_date": close,
                "close": Decimal(200),
                "average_close": None,
                "high": None,
                "low": None,
                "volume": None,
                "trading_days": None,
                "split_factor": 1.0,
                "total_factor": 1.0,
            }
            for year, quarter, end, close in rows
        ],
        schema=PERIOD_PRICES.schema,
    )


def _base(effective: date, **figures: Any) -> dict[str, Any]:
    row = {name: None for name in FORWARD_BASES.schema}
    row.update(
        company_id=1,
        ticker_id=1,
        effective_date=effective,
        fiscal_year=2019,
        fy1_start=date(2018, 9, 29),
        fy1_end=date(2019, 9, 28),
        split_factor=Decimal(1),
        as_of=effective,
        origin="archive",
        approximate=False,
    )
    row.update(
        {
            k: (
                Decimal(v)
                if isinstance(v, str)
                and k != "eps_currency"
                and k != "revenue_currency"
                else v
            )
            for k, v in figures.items()
        }
    )
    return row


def _bases(*rows: dict[str, Any]) -> pl.DataFrame:
    return pl.DataFrame(list(rows), schema=FORWARD_BASES.schema)


JUNE = _closes((2019, 3, date(2019, 6, 29), date(2019, 6, 28)))


def test_each_input_is_read_from_the_base_in_effect_on_the_close():
    bases = _bases(
        _base(date(2019, 6, 1), eps_fy1="1", eps_fy2="2"),
        _base(
            date(2019, 6, 18),
            eps_currency="USD",
            eps_fy1="2.86",
            eps_fy2="3.16",
            eps_year_ago="2.98",
            revenue_currency="USD",
            revenue_fy1="259e9",
            revenue_fy2="271e9",
            revenue_year_ago="265.6e9",
            eps_growth_long_term="0.12",
        ),
        # After the close: not read.
        _base(date(2019, 6, 29), eps_fy1="9", eps_fy2="9"),
    )
    out = forward_figures(JUNE, bases, [], "AAPL", "USD")
    share = Decimal(92) / Decimal(364)
    eps = out["forward_eps"][Q3]
    assert eps.value == Decimal("2.86") * share + Decimal("3.16") * (1 - share)
    assert (eps.currency, eps.source, eps.printed_on) == (
        "USD",
        ESTIMATES_SOURCE,
        date(2019, 6, 28),
    )
    assert eps.original_value == eps.value and not eps.approximate
    assert "consensus of AAPL known on 2019-06-18 (archive)" in eps.source_quote
    assert "25.27% of FY2019 ahead on 2019-06-28" in eps.source_quote
    assert out["forward_eps_fy1"][Q3].value == Decimal("2.86")
    assert out["forward_eps_fy2"][Q3].value == Decimal("3.16")
    assert out["eps_year_ago"][Q3].value == Decimal("2.98")
    assert out["forward_revenue"][Q3].value == Decimal("259e9") * share + Decimal(
        "271e9"
    ) * (1 - share)
    assert out["revenue_year_ago"][Q3].value == Decimal("265.6e9")
    growth = out["forward_eps_growth"][Q3]
    assert growth.value == Decimal(12) and growth.currency is None


def test_a_period_with_no_base_by_its_close_has_no_forward_input():
    bases = _bases(_base(date(2019, 7, 1), eps_fy1="2.86", eps_fy2="3.16"))
    assert forward_figures(JUNE, bases, [], "AAPL", "USD") == {}
    assert forward_figures(JUNE, FORWARD_BASES.empty(), [], "AAPL", "USD") == {}


def test_the_far_years_rate_goes_before_the_long_term_one():
    bases = _bases(
        _base(
            date(2019, 6, 18),
            eps_fy1="10",
            eps_fy2="11",
            far_year=2022,
            eps_far="13.31",
            eps_growth_far="0.1",
            eps_growth_long_term="0.12",
        )
    )
    growth = forward_figures(JUNE, bases, [], "AAPL", "USD")["forward_eps_growth"][Q3]
    assert growth.value == Decimal(10)
    assert "yearly from FY2019 10 to FY2022 13.31" in growth.source_quote


def test_a_split_the_provider_lists_alone_moves_the_estimate_onto_the_closes_count():
    """The estimates stand on the provider's count, the close on the
    filings': where the provider lists a split the filings never show
    (S&P Global's spin-off of 2026), the estimate is put back on the
    close's."""
    bases = _bases(
        _base(
            date(2019, 6, 18),
            split_factor=Decimal(1000) / Decimal(1057),
            eps_fy1="2",
            eps_fy2="2",
        )
    )
    out = forward_figures(JUNE, bases, [], "SPGI", "USD")
    # The stored factor keeps ten places.
    assert abs(out["forward_eps_fy1"][Q3].value - Decimal("2.114")) < Decimal("1e-8")
    # Where both lists hold the split, the two counts are one.
    splits = [PriceSplit(date(2020, 8, 31), Fraction(4), Fraction(1))]
    bases = _bases(_base(date(2019, 6, 18), split_factor="0.25", eps_fy1="2"))
    out = forward_figures(JUNE, bases, splits, "AAPL", "USD")
    assert out["forward_eps_fy1"][Q3].value == Decimal(2)


def test_a_foreign_listing_is_read_per_share_in_the_reporting_currency():
    """TSMC: EPS per ADS in dollars, five shares a unit, revenue in New
    Taiwan dollars, statements in New Taiwan dollars."""
    rates = Rates(
        pl.DataFrame(
            {
                "currency": ["TWD"],
                "rate_date": [date(2019, 6, 28)],
                "units_per_usd": [Decimal(31)],
            }
        )
    )
    bases = _bases(
        _base(
            date(2019, 6, 18),
            eps_currency="USD",
            eps_fy1="2",
            eps_fy2="2.5",
            revenue_currency="TWD",
            revenue_fy1="1e12",
        )
    )
    out = forward_figures(
        _closes((2019, 4, date(2019, 12, 31), date(2019, 12, 31))).with_columns(
            pl.lit(date(2019, 6, 28)).alias("close_date"),
            pl.lit(2).alias("fiscal_quarter"),
        ),
        bases,
        [],
        "TSM",
        "USD",
        {(QUARTERLY, 2019, 2): "TWD"},
        rates,
        Decimal(5),
    )
    q2 = (QUARTERLY, 2019, 2)
    eps = out["forward_eps_fy1"][q2]
    assert (eps.value, eps.currency) == (Decimal("12.4"), "TWD")
    assert "times 31 TWD per USD (2019-06-28)" in eps.source_quote
    assert "over 5 shares a unit" in eps.source_quote
    assert out["forward_revenue_fy1"][q2].value == Decimal("1e12")
    # A day the rates do not reach has no per-share forward input.
    out = forward_figures(
        JUNE, bases, [], "TSM", "USD", {Q3: "TWD"}, Rates(), Decimal(5)
    )
    assert "forward_eps_fy1" not in out
    assert out["forward_revenue_fy1"][Q3].value == Decimal("1e12")


def test_a_year_reads_the_base_in_effect_on_its_own_close():
    closes = _closes(
        (2019, 3, date(2019, 6, 29), date(2019, 6, 28)),
        (2019, 0, date(2019, 9, 28), date(2019, 9, 27)),
    )
    bases = _bases(
        _base(date(2019, 6, 18), eps_fy1="2.86", eps_fy2="3.16"),
        _base(date(2019, 9, 1), eps_fy1="2.9", eps_fy2="3.2"),
    )
    out = forward_figures(closes, bases, [], "AAPL", "USD")
    assert out["forward_eps_fy1"][Q3].value == Decimal("2.86")
    assert out["forward_eps_fy1"][FY].value == Decimal("2.9")
