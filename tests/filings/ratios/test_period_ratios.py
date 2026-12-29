"""The period ratios on input frames built by hand: each kind of formula,
the denominators that give no value, the two bases, the span's days, and
the catalog's own consistency."""

from __future__ import annotations

import csv
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional

import polars as pl
import pytest

from filings.core.inputs import CompanyData
from filings.core.schemas import PERIOD_RATIOS, RATIO_INPUTS
from filings.ratios import formulas
from filings.ratios.catalog import (
    EXPRESSIONS,
    FORWARD_INPUTS,
    INPUTS,
    MARKET_INPUTS,
    RATIO_LIST,
    RATIOS,
    ratio_inputs_of,
)
from filings.ratios.formulas import (
    GRANULARITIES,
    QUARTERLY,
    TTM,
    YEARLY,
    Combination,
    references,
)
from filings.ratios.inputs import not_applying
from filings.ratios.period_ratios import compute
from filings.ratios.stages import RATIOS as RATIOS_PIPELINE
from filings.ratios.stages import run_period_ratios

COMPANY = 1
GLOBAL_SOURCES = (
    Path(__file__).parents[3] / "migrations/data/global/ratio-input-sources.csv"
)


def _row(
    key: str,
    granularity: str,
    year: int,
    quarter: int,
    value: Optional[str],
    *,
    original: Optional[str] = "same",
    currency: Optional[str] = "USD",
    period_end: Optional[date] = None,
    approximate: bool = False,
) -> dict[str, Any]:
    amount = None if value is None else Decimal(value)
    return {
        "company_id": COMPANY,
        "input": key,
        "granularity": granularity,
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "period_end": period_end,
        "value": amount,
        "original_value": (
            amount
            if original == "same"
            else (None if original is None else Decimal(original))
        ),
        "currency": currency,
        "source": "statement",
        "alternative": 1,
        "original_source": "statement",
        "original_alternative": 1,
        "concept": None,
        "filing_id": None,
        "original_filing_id": None,
        "source_url": None,
        "source_quote": None,
        "printed_on": None,
        "published_on": None,
        "approximate": approximate,
    }


def _year(key: str, year: int, value: Optional[str], **kw: Any) -> dict[str, Any]:
    return _row(key, YEARLY, year, 0, value, **kw)


def _ratios(*rows: dict[str, Any]) -> pl.DataFrame:
    frame = pl.DataFrame(list(rows), schema=RATIO_INPUTS.schema, orient="row")
    return compute(COMPANY, frame, PERIOD_RATIOS.schema)


def _value(
    out: pl.DataFrame,
    ratio: str,
    granularity: str = YEARLY,
    year: int = 2024,
    quarter: int = 0,
    column: str = "value",
) -> Optional[float]:
    found = out.filter(
        (pl.col("ratio") == ratio)
        & (pl.col("granularity") == granularity)
        & (pl.col("fiscal_year") == year)
        & (pl.col("fiscal_quarter") == quarter)
    )
    assert found.height <= 1
    return found[column][0] if found.height else None


def test_a_margin_is_a_percent_of_revenue_on_each_span():
    out = _ratios(
        _year("revenue", 2024, "391035"),
        _year("gross_profit", 2024, "180683"),
        _row("revenue", QUARTERLY, 2024, 1, "200"),
        _row("gross_profit", QUARTERLY, 2024, 1, "90"),
        _row("revenue", TTM, 2024, 1, "800"),
        _row("gross_profit", TTM, 2024, 1, "360"),
    )
    assert _value(out, "gross_margin") == pytest.approx(46.2063498)
    assert _value(out, "gross_margin", QUARTERLY, 2024, 1) == pytest.approx(45.0)
    assert _value(out, "gross_margin", TTM, 2024, 1) == pytest.approx(45.0)
    row = out.filter(
        (pl.col("ratio") == "gross_margin") & (pl.col("granularity") == YEARLY)
    ).row(0, named=True)
    assert (row["numerator"], row["denominator"]) == (Decimal(180683), Decimal(391035))


def test_no_revenue_or_a_missing_input_gives_no_margin():
    out = _ratios(
        _year("revenue", 2024, "0"),
        _year("gross_profit", 2024, "10"),
        _year("revenue", 2023, "100"),
    )
    assert _value(out, "gross_margin") is None
    assert _value(out, "gross_margin", year=2023) is None


def test_each_basis_is_computed_alone():
    """A first print missing (a reprint) leaves the value as the statements
    show it, and the ratio has no first print."""
    out = _ratios(
        _year("revenue", 2024, "100", original="90"),
        _year("operating_income", 2024, "30", original=None),
    )
    assert _value(out, "operating_margin") == pytest.approx(30.0)
    assert _value(out, "operating_margin", column="original_value") is None
    out = _ratios(
        _year("revenue", 2024, "100", original="80"),
        _year("operating_income", 2024, "30", original="20"),
    )
    assert _value(out, "operating_margin", column="original_value") == pytest.approx(
        25.0
    )


def test_a_return_divides_by_the_average_of_the_opening_and_closing_balances():
    out = _ratios(
        _year("net_income", 2024, "93736"),
        _year("equity", 2024, "56950"),
        _year("equity", 2023, "62146"),
        _row("net_income", TTM, 2024, 2, "50"),
        _row("equity", QUARTERLY, 2024, 2, "300"),
        _row("equity", QUARTERLY, 2023, 2, "200"),
    )
    assert _value(out, "roe") == pytest.approx(157.4125, rel=1e-6)
    # A trailing twelve months opens at the same quarter a year before.
    assert _value(out, "roe", TTM, 2024, 2) == pytest.approx(20.0)
    # No opening balance, no average.
    assert _value(out, "roe", year=2023) is None


def test_a_negative_average_equity_gives_no_return():
    out = _ratios(
        _year("net_income", 2024, "10"),
        _year("equity", 2024, "-5"),
        _year("equity", 2023, "-3"),
    )
    assert _value(out, "roe") is None


def test_net_debt_to_ebitda_keeps_net_cash_and_reads_a_quarter_over_its_ttm():
    out = _ratios(
        _row("total_debt", QUARTERLY, 2024, 3, "100"),
        _row("cash", QUARTERLY, 2024, 3, "250"),
        _row("short_term_investments", QUARTERLY, 2024, 3, "50"),
        _row("operating_income", TTM, 2024, 3, "80"),
        _row("depreciation_amortization", TTM, 2024, 3, "20"),
        _row("operating_income", QUARTERLY, 2024, 3, "20"),
        _row("depreciation_amortization", QUARTERLY, 2024, 3, "5"),
    )
    assert _value(out, "net_debt_to_ebitda", QUARTERLY, 2024, 3) == pytest.approx(-2.0)
    out = _ratios(
        _year("total_debt", 2024, "100"),
        _year("cash", 2024, "10"),
        _year("short_term_investments", 2024, "0"),
        _year("operating_income", 2024, "-5"),
        _year("depreciation_amortization", 2024, "2"),
    )
    assert _value(out, "net_debt_to_ebitda") is None


def test_days_count_the_span_from_one_period_end_to_the_next():
    """A 53-week year has 371 days; an undated span 365."""
    out = _ratios(
        _year("revenue", 2024, "371", period_end=date(2024, 9, 1)),
        _year("receivables", 2024, "40", period_end=date(2024, 9, 1)),
        _year("receivables", 2023, "60", period_end=date(2023, 8, 27)),
    )
    assert _value(out, "days_sales_outstanding") == pytest.approx(50.0)
    out = _ratios(
        _year("revenue", 2024, "365"),
        _year("receivables", 2024, "40"),
        _year("receivables", 2023, "60"),
    )
    assert _value(out, "days_sales_outstanding") == pytest.approx(50.0)


def test_the_cash_conversion_cycle_needs_all_three_parts():
    rows = [
        _year("revenue", 2024, "365"),
        _year("cost_of_revenue", 2024, "365"),
        _year("receivables", 2024, "30"),
        _year("receivables", 2023, "30"),
        _year("inventory", 2024, "20"),
        _year("inventory", 2023, "20"),
        _year("payables", 2024, "60"),
        _year("payables", 2023, "60"),
    ]
    out = _ratios(*rows)
    assert _value(out, "cash_conversion_cycle") == pytest.approx(30 + 20 - 60)
    out = _ratios(*[r for r in rows if r["input"] != "inventory"])
    assert _value(out, "days_sales_outstanding") == pytest.approx(30.0)
    assert _value(out, "cash_conversion_cycle") is None


def test_days_inventory_is_zero_where_the_company_holds_none():
    """A company whose none row says it holds no inventory (Uber, Meta,
    S&P Global from 2013) has a cycle of receivables less payables, and
    no days inventory of its own; in a year the row does not cover, a
    missing inventory still leaves the cycle empty."""
    config = pl.DataFrame(
        [
            {"company_id": COMPANY, "input": "inventory", "source": "none"}
            | {"from_year": 2024, "to_year": None},
            {"company_id": 2, "input": "inventory", "source": "none"}
            | {"from_year": None, "to_year": None},
        ],
        schema={
            "company_id": pl.Int64,
            "input": pl.Utf8,
            "source": pl.Utf8,
            "from_year": pl.Int64,
            "to_year": pl.Int64,
        },
    )
    applies = not_applying(config, COMPANY)
    assert not applies("inventory", 2024)
    assert applies("inventory", 2023)
    assert applies("receivables", 2024)
    rows = [_year("revenue", year, "365") for year in (2023, 2024)] + [
        _year(key, year, value)
        for year in (2022, 2023, 2024)
        for key, value in (
            ("cost_of_revenue", "365"),
            ("receivables", "30"),
            ("payables", "60"),
        )
    ]
    frame = pl.DataFrame(rows, schema=RATIO_INPUTS.schema, orient="row")
    out = compute(COMPANY, frame, PERIOD_RATIOS.schema, applies)
    assert _value(out, "cash_conversion_cycle") == pytest.approx(30 - 60)
    assert _value(out, "days_inventory") is None
    assert _value(out, "cash_conversion_cycle", year=2023) is None


def test_growth_needs_a_positive_base_a_year_before():
    out = _ratios(
        _year("revenue", 2024, "120"),
        _year("revenue", 2023, "100"),
        _year("net_income", 2024, "10"),
        _year("net_income", 2023, "-5"),
        _row("revenue", QUARTERLY, 2024, 2, "33"),
        _row("revenue", QUARTERLY, 2023, 2, "30"),
    )
    assert _value(out, "revenue_growth") == pytest.approx(20.0)
    assert _value(out, "revenue_growth", QUARTERLY, 2024, 2) == pytest.approx(10.0)
    assert _value(out, "net_income_growth") is None
    row = out.filter(
        (pl.col("ratio") == "revenue_growth") & (pl.col("granularity") == YEARLY)
    ).row(0, named=True)
    assert (row["numerator"], row["denominator"]) == (Decimal(120), Decimal(100))


def test_a_cagr_compounds_over_its_years():
    out = _ratios(
        _year("revenue", 2024, "133.1"),
        _year("revenue", 2021, "100"),
        _year("revenue", 2019, "100"),
    )
    assert _value(out, "revenue_cagr_3y") == pytest.approx(10.0)
    assert _value(out, "revenue_cagr_5y") == pytest.approx(5.8853, rel=1e-4)


def test_eps_grows_and_compounds_on_todays_share_count():
    out = _ratios(
        _year("eps_diluted", 2024, "1.50"),
        _year("eps_diluted", 2023, "1.20"),
        _year("eps_diluted", 2021, "-0.10"),
        _year("eps_diluted", 2019, "1.00"),
    )
    assert _value(out, "eps_growth") == pytest.approx(25.0)
    assert _value(out, "eps_cagr_3y") is None
    assert _value(out, "eps_cagr_5y") == pytest.approx(8.4472, rel=1e-4)


def test_per_share_ratios_divide_by_weighted_or_closing_shares():
    out = _ratios(
        _year("revenue", 2024, "1000"),
        _year("operating_cash_flow", 2024, "300"),
        _year("capital_expenditures", 2024, "100"),
        _year("diluted_shares", 2024, "50", currency=None),
        _year("equity", 2024, "400"),
        _year("goodwill", 2024, "100"),
        _year("intangibles", 2024, "50"),
        _year("shares_outstanding", 2024, "40", currency=None, approximate=True),
    )
    assert _value(out, "revenue_per_share") == pytest.approx(20.0)
    assert _value(out, "fcf_per_share") == pytest.approx(4.0)
    assert _value(out, "book_value_per_share") == pytest.approx(10.0)
    assert _value(out, "tangible_book_value_per_share") == pytest.approx(6.25)
    assert _value(out, "book_value_per_share", column="currency") == "USD"
    assert _value(out, "book_value_per_share", column="approximate") is True
    assert _value(out, "revenue_per_share", column="approximate") is False


def test_the_net_buyback_rate_is_the_fall_in_shares_outstanding():
    out = _ratios(
        _year("shares_outstanding", 2024, "98", currency=None),
        _year("shares_outstanding", 2023, "100", currency=None),
        _row("shares_outstanding", QUARTERLY, 2024, 2, "103", currency=None),
        _row("shares_outstanding", QUARTERLY, 2023, 2, "100", currency=None),
    )
    assert _value(out, "net_buyback_rate") == pytest.approx(2.0)
    assert _value(out, "net_buyback_rate", QUARTERLY, 2024, 2) == pytest.approx(-3.0)


def test_roic_taxes_operating_income_at_the_effective_rate_held_to_50_percent():
    rows = [
        _year("operating_income", 2024, "100"),
        _year("income_tax", 2024, "25"),
        _year("pretax_income", 2024, "100"),
    ] + [
        _year(key, year, value)
        for year in (2023, 2024)
        for key, value in (
            ("total_debt", "100"),
            ("equity_incl_nci", "450"),
            ("cash", "40"),
            ("short_term_investments", "10"),
        )
    ]
    out = _ratios(*rows)
    assert _value(out, "roic") == pytest.approx(15.0)
    taxed = [
        r if r["input"] != "income_tax" else _year("income_tax", 2024, "60")
        for r in rows
    ]
    assert _value(_ratios(*taxed), "roic") is None
    lost = [
        r if r["input"] != "pretax_income" else _year("pretax_income", 2024, "-1")
        for r in rows
    ]
    assert _value(_ratios(*lost), "roic") is None


def test_free_cash_flow_is_an_amount_in_its_currency():
    out = _ratios(
        _year("operating_cash_flow", 2024, "118254", currency="EUR"),
        _year("capital_expenditures", 2024, "9447", currency="EUR"),
    )
    assert _value(out, "free_cash_flow") == pytest.approx(108807)
    assert _value(out, "free_cash_flow", column="currency") == "EUR"
    assert _value(out, "free_cash_flow", column="denominator") is None


def test_inputs_in_two_currencies_give_no_ratio():
    out = _ratios(
        _year("revenue", 2024, "100", currency="USD"),
        _year("gross_profit", 2024, "40", currency="TWD"),
    )
    assert _value(out, "gross_margin") is None


def test_the_forward_ratios_divide_the_close_by_the_consensus():
    out = _ratios(
        _year("price", 2024, "200"),
        _year("market_cap", 2024, "3000"),
        _year("forward_eps", 2024, "8"),
        _year("forward_eps_fy1", 2024, "7.5"),
        _year("forward_eps_fy2", 2024, "9"),
        _year("eps_year_ago", 2024, "6"),
        _year("forward_revenue", 2024, "400"),
        _year("forward_revenue_fy1", 2024, "380"),
        _year("forward_revenue_fy2", 2024, "418"),
        _year("revenue_year_ago", 2024, "350"),
        _year("forward_eps_growth", 2024, "12.5", currency=None),
    )
    assert _value(out, "forward_pe") == pytest.approx(25.0)
    assert _value(out, "forward_pe_fy1") == pytest.approx(200 / 7.5)
    assert _value(out, "forward_pe_fy2") == pytest.approx(200 / 9)
    assert _value(out, "forward_ps") == pytest.approx(7.5)
    assert _value(out, "expected_eps_growth") == pytest.approx(25.0)
    assert _value(out, "expected_eps_growth_next") == pytest.approx(20.0)
    assert _value(out, "expected_revenue_growth") == pytest.approx(
        380 / 350 * 100 - 100
    )
    assert _value(out, "expected_revenue_growth_next") == pytest.approx(10.0)
    assert _value(out, "expected_eps_growth_long_term") == pytest.approx(12.5)
    # PEG is the forward P/E over the growth in percent, both kept.
    assert _value(out, "peg") == pytest.approx(2.0)
    assert _value(out, "peg", column="numerator") == pytest.approx(25.0)
    assert _value(out, "peg", column="denominator") == pytest.approx(12.5)
    assert _value(out, "peg", column="currency") is None


def test_a_loss_or_no_growth_ahead_gives_no_forward_pe_or_peg():
    out = _ratios(
        _year("price", 2024, "200"),
        _year("forward_eps", 2024, "-1"),
        _year("forward_eps_fy1", 2024, "2"),
        _year("eps_year_ago", 2024, "-3"),
        _year("forward_eps_growth", 2024, "20", currency=None),
    )
    assert _value(out, "forward_pe") is None
    assert _value(out, "peg") is None
    # Growth from a loss is no rate.
    assert _value(out, "expected_eps_growth") is None
    out = _ratios(
        _year("price", 2024, "200"),
        _year("forward_eps", 2024, "8"),
        _year("forward_eps_growth", 2024, "-2", currency=None),
    )
    assert _value(out, "forward_pe") == pytest.approx(25.0)
    assert _value(out, "peg") is None


def test_a_count_has_no_currency_beside_an_amount():
    out = _ratios(
        _year("revenue", 2024, "391035000000"),
        _year("employees", 2024, "164000", currency=None),
    )
    assert _value(out, "revenue_per_employee") == pytest.approx(2384359.756)
    assert _value(out, "revenue_per_employee", column="currency") == "USD"


def test_the_period_end_is_that_of_the_period_itself():
    out = _ratios(
        _year("net_income", 2024, "10", period_end=date(2024, 9, 28)),
        _year("equity", 2024, "50", period_end=date(2024, 9, 28)),
        _year("equity", 2023, "50", period_end=date(2023, 9, 30)),
    )
    assert _value(out, "roe", column="period_end") == date(2024, 9, 28)


def test_references_list_every_row_a_value_reads_once():
    period = (TTM, 2024, 2)
    assert references(RATIOS["roe"].expression, period, EXPRESSIONS) == [
        ("net_income", TTM, 2024, 2),
        ("equity", QUARTERLY, 2023, 2),
        ("equity", QUARTERLY, 2024, 2),
    ]
    ccc = references(
        RATIOS["cash_conversion_cycle"].expression, (YEARLY, 2024, 0), EXPRESSIONS
    )
    assert ("revenue", YEARLY, 2024, 0) in ccc
    assert ("cost_of_revenue", YEARLY, 2024, 0) in ccc
    assert len(ccc) == len(set(ccc))


def test_the_stage_writes_its_schema_and_the_record_runs_it_after_the_inputs():
    data = CompanyData(
        COMPANY,
        {
            "ratio_inputs": pl.DataFrame(
                [_year("revenue", 2024, "10"), _year("gross_profit", 2024, "4")],
                schema=RATIO_INPUTS.schema,
                orient="row",
            )
        },
    )
    out = run_period_ratios(data)
    assert out.schema == PERIOD_RATIOS.schema
    assert out["ratio"].to_list() == ["gross_margin"]
    assert [s.name for s in RATIOS_PIPELINE.stages] == [
        "ratio_inputs",
        "period_ratios",
        "valuation_bases",
    ]
    assert RATIOS_PIPELINE.stages[1].reads == ("ratio_inputs",)
    empty = run_period_ratios(
        CompanyData(COMPANY, {"ratio_inputs": RATIO_INPUTS.empty()})
    )
    assert empty.is_empty() and empty.schema == PERIOD_RATIOS.schema


def test_every_ratio_reads_inputs_the_catalog_and_the_global_config_know():
    with GLOBAL_SOURCES.open() as f:
        configured = {row["input"] for row in csv.DictReader(f)}
    keys = [r.key for r in RATIO_LIST]
    assert len(keys) == len(set(keys))
    for ratio in RATIO_LIST:
        assert ratio.granularities and set(ratio.granularities) <= set(GRANULARITIES)
        for key in ratio_inputs_of(ratio):
            assert key in INPUTS, (ratio.key, key)
            # A market input is read from the prices, and a forward input
            # from the estimates, for every company.
            assert key in configured or key in MARKET_INPUTS + FORWARD_INPUTS, (
                ratio.key,
                key,
            )
        if isinstance(ratio.expression, Combination):
            for part, _ in ratio.expression.parts:
                assert set(ratio.granularities) <= set(RATIOS[part].granularities)


def test_a_balance_ratio_reads_balances_and_a_span_ratio_flows():
    """A flow read as a balance (or the reverse) would read a row the inputs
    never hold: no trailing twelve months of a balance."""
    for ratio in RATIO_LIST:
        for granularity in ratio.granularities:
            period = (granularity, 2024, 0 if granularity == YEARLY else 2)
            for key, row_granularity, _, _ in references(
                ratio.expression, period, EXPRESSIONS
            ):
                if row_granularity == TTM:
                    assert INPUTS[key].has_ttm, (ratio.key, key)


def test_formulas_round_stored_figures_to_the_columns_places():
    out = _ratios(
        _year("operating_income", 2024, "100"),
        _year("income_tax", 2024, "1"),
        _year("pretax_income", 2024, "3"),
        *[
            _year(key, year, value)
            for year in (2023, 2024)
            for key, value in (
                ("total_debt", "1"),
                ("equity_incl_nci", "2"),
                ("cash", "0"),
                ("short_term_investments", "0"),
            )
        ],
    )
    numerator = _value(out, "roic", column="numerator")
    assert numerator == Decimal("66.6666666667")
    assert formulas.DAYS_IN_YEAR == 365
