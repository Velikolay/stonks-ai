"""Each quarter's final consensus against the provider's actual, and which
of the company's EPS series that actual follows (docs/estimates.md,
section 10): the rules of :mod:`filings.market.estimates.surprises` and the
``estimate_surprises`` stage on Tesla's 2022, around its 3-for-1 split of
August 25."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from fractions import Fraction

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.schemas import (
    ESTIMATE_ACTUALS,
    ESTIMATE_REPORTS,
    FILINGS,
    PRICE_ACTIONS,
    QUARTERLY_KPIS,
    STOCK_SPLITS,
)
from filings.market.estimates.stages import run_estimate_surprises
from filings.market.estimates.surprises import (
    ADJUSTED,
    GAAP,
    UNKNOWN,
    Company,
    RecordRow,
    basis,
    follows,
    record_switches,
    reported_quarter,
    reporting_currency,
    statement_currency,
    unit_currency,
)
from filings.refresh.published import STATEMENT_LINES
from filings.splits.counts import Switch, per_share_factor

from .filed_splits import filed_splits
from .test_estimates_placement import TESLA, _actions, _calendar

TODAY = date(2026, 12, 26)
SPLIT = (5, date(2022, 8, 25), "3", "1")


def _reports(*rows: tuple, currency: str = "USD") -> pl.DataFrame:
    """(id, reported_on, actual, estimate), read today, on today's count."""
    return pl.DataFrame(
        [
            (
                id_,
                5,
                "yahoo",
                "history",
                "eps",
                on,
                TODAY,
                Decimal(a),
                Decimal(e),
                currency,
            )
            for id_, on, a, e in rows
        ],
        schema=ESTIMATE_REPORTS.schema,
        orient="row",
    )


def _live(*rows: tuple) -> pl.DataFrame:
    """(id, period_end, as_of, reported_on, actual, estimate)"""
    return pl.DataFrame(
        [
            (
                id_,
                5,
                "yahoo",
                "provider",
                "eps",
                end,
                as_of,
                on,
                Decimal(a),
                Decimal(e),
                "USD",
            )
            for id_, end, as_of, on, a, e in rows
        ],
        schema=ESTIMATE_ACTUALS.schema,
        orient="row",
    )


def _kpis(*rows: tuple) -> pl.DataFrame:
    """(kpi, fiscal_year, fiscal_quarter, value, unit), as first printed."""
    return pl.DataFrame(
        [
            (
                n,
                5,
                kpi,
                kpi,
                "non_gaap",
                unit,
                None,
                None,
                Decimal(v),
                None,
                fy,
                fq,
                "statement",
                "reported",
                None,
                None,
                None,
            )
            for n, (kpi, fy, fq, v, unit) in enumerate(rows, 1)
        ],
        schema=QUARTERLY_KPIS.schema,
        orient="row",
    )


def _lines(*rows: tuple) -> pl.DataFrame:
    """(fiscal_year, unit): one published statement line each."""
    return pl.DataFrame(
        [
            (
                None,
                "Income Statement",
                "us-gaap:Revenues",
                "Revenue",
                unit,
                Decimal(1),
                Decimal(1),
                False,
                False,
                1,
                1,
                date(fy, 12, 31),
                fy,
                4,
                12,
            )
            for fy, unit in rows
        ],
        schema=STATEMENT_LINES,
        orient="row",
    )


def _run(
    actuals=None, reports=None, kpis=None, actions=None, lines=None, stock_splits=None
) -> pl.DataFrame:
    data = CompanyData(5)
    data.put(FILINGS, TESLA)
    data.put(ESTIMATE_ACTUALS, actuals if actuals is not None else _live())
    data.put(ESTIMATE_REPORTS, reports if reports is not None else _reports())
    data.put(QUARTERLY_KPIS, kpis if kpis is not None else _kpis())
    listed = actions if actions is not None else _actions(SPLIT)
    data.put(PRICE_ACTIONS, listed)
    data.put(
        STOCK_SPLITS,
        stock_splits if stock_splits is not None else filed_splits(listed, 5),
    )
    data.put("statement_lines", lines if lines is not None else _lines())
    return run_estimate_surprises(data)


# --- Rules ----------------------------------------------------------------------


def test_a_report_is_of_the_latest_quarter_ended_five_to_a_hundred_days_before():
    tesla = _calendar(TESLA)
    assert reported_quarter(tesla, date(2022, 7, 20)) == (2022, 2, date(2022, 6, 30))
    assert reported_quarter(tesla, date(2023, 1, 25)) == (2022, 4, date(2022, 12, 31))
    # Too soon after a quarter's end for its results: the one before.
    assert reported_quarter(tesla, date(2022, 7, 3)) == (2022, 1, date(2022, 3, 31))


def test_an_actual_follows_a_figure_within_both_roundings():
    # 2.27 on the old count is 0.7567 on today's; Yahoo prints 0.76.
    assert follows(Decimal("0.76"), Decimal("2.27") / 3, Fraction(1, 3))
    assert not follows(Decimal("0.78"), Decimal("2.27") / 3, Fraction(1, 3))
    assert follows(Decimal("1.05"), Decimal("1.05"), Fraction(1))


def test_the_basis_is_the_series_the_actual_follows():
    one = Fraction(1)
    assert (
        basis(Decimal("1.05"), Company(Decimal("0.95"), Decimal("1.05"), one))
        == ADJUSTED
    )
    assert (
        basis(Decimal("0.95"), Company(Decimal("0.95"), Decimal("1.05"), one)) == GAAP
    )
    # Both follow and agree with each other: GAAP.
    assert (
        basis(Decimal("2.27"), Company(Decimal("2.27"), Decimal("2.27"), one)) == GAAP
    )
    # Both follow but not each other: the nearer.
    assert (
        basis(Decimal("1.004"), Company(Decimal("1.00"), Decimal("1.012"), one)) == GAAP
    )
    assert basis(Decimal("1.19"), Company(Decimal("1.07"), None, one)) == UNKNOWN
    assert basis(Decimal("1.19"), Company(None, None, one)) is None
    assert basis(None, Company(Decimal("1.07"), None, one)) is None


NVDA_SPLIT = (date(2024, 6, 10), 10, 1)


def _record(*rows: tuple, factor: Fraction = Fraction(1)) -> list[RecordRow]:
    """(reported_on, estimate, actual, company's non-GAAP EPS on today's
    count) per quarter."""
    return [
        RecordRow(
            on,
            Decimal(estimate),
            Decimal(actual),
            Company(None, Decimal(own), factor),
        )
        for on, estimate, actual, own in rows
    ]


def test_a_split_the_record_left_on_the_old_count_switches_at_its_step():
    # NVIDIA's record: the three quarters before its 2024 10-for-1 split on
    # the old count, the one reported 19 days before it already on the new.
    rows = _record(
        (date(2023, 8, 23), "2.09", "2.70", "0.270"),
        (date(2023, 11, 21), "3.37", "4.02", "0.402"),
        (date(2024, 2, 21), "4.64", "5.16", "0.516"),
        (date(2024, 5, 22), "0.56", "0.61", "0.612"),
        (date(2024, 8, 28), "0.64", "0.68", "0.675"),
        factor=Fraction(1, 10),
    )
    (switch,) = record_switches(rows, [NVDA_SPLIT])
    assert switch == Switch(date(2024, 5, 22), 10, 1)
    assert per_share_factor(date(2024, 2, 21), [switch]) == Fraction(1, 10)
    assert per_share_factor(date(2024, 5, 22), [switch]) == 1


def test_a_split_the_record_applies_switches_before_its_first_quarter():
    rows = _record(
        (date(2023, 8, 23), "0.21", "0.27", "0.270"),
        (date(2023, 11, 21), "0.34", "0.40", "0.402"),
        (date(2024, 2, 21), "0.46", "0.52", "0.516"),
        (date(2024, 8, 28), "0.64", "0.68", "0.675"),
        factor=Fraction(1, 10),
    )
    assert record_switches(rows, [NVDA_SPLIT]) == [Switch(date.min, 10, 1)]


def test_a_split_stays_applied_without_enough_evidence_against_it():
    split = (date(2006, 4, 7), 2, 1)
    # Figures of a cent follow the company's either way: no evidence.
    cents = _record(
        (date(2005, 5, 12), "0.01", "0.01", "0.0075"),
        (date(2005, 8, 11), "0.01", "0.01", "0.0075"),
        (date(2005, 11, 9), "0.01", "0.01", "0.0075"),
        factor=Fraction(1, 2),
    )
    assert record_switches(cents, [split]) == [Switch(date.min, 2, 1)]
    # Two quarters on the old count are fewer than three.
    two = _record(
        (date(2005, 8, 11), "0.60", "0.64", "0.32"),
        (date(2005, 11, 9), "0.70", "0.76", "0.38"),
        factor=Fraction(1, 2),
    )
    assert record_switches(two, [split]) == [Switch(date.min, 2, 1)]
    # No company EPS to set the record against: as served.
    bare = [
        RecordRow(
            r.reported_on, r.estimate, r.actual, Company(None, None, r.company.factor)
        )
        for r in two + two
    ]
    assert record_switches(bare, [split]) == [Switch(date.min, 2, 1)]


def test_a_kpi_units_currency():
    assert unit_currency("usd_per_share") == "USD"
    assert unit_currency("twd_per_share") == "TWD"
    assert unit_currency("usd") is None
    assert unit_currency(None) is None


def test_a_statement_units_currency():
    assert statement_currency("twd") == "TWD"
    assert statement_currency("twdPerShare") == "TWD"
    assert statement_currency("shares") is None
    assert statement_currency("pure") is None
    assert statement_currency(None) is None


def test_the_reporting_currency_is_the_years_else_the_most_named():
    reporting = reporting_currency(
        [
            (2024, "twd"),
            (2024, "twdPerShare"),
            (2024, "usd"),
            (2024, "shares"),
            (2025, "twd"),
            (2025, "usd"),
        ]
    )
    # Most of 2024's lines are in TWD; 2025's tie goes to the first code.
    assert (reporting.of(2024), reporting.of(2025)) == ("TWD", "TWD")
    # A year the statements do not reach takes the one most lines name.
    assert reporting.of(2010) == "TWD"
    assert reporting_currency([(2024, "shares")]).of(2024) is None


# --- The stage ------------------------------------------------------------------


def test_each_quarter_takes_the_live_actual_else_the_record_on_todays_count():
    out = _run(
        actuals=_live(
            # Read the day after the results, before the split.
            (
                1,
                date(2022, 6, 30),
                date(2022, 7, 21),
                date(2022, 7, 20),
                "2.27",
                "1.81",
            ),
            (
                2,
                date(2022, 9, 30),
                date(2022, 10, 20),
                date(2022, 10, 19),
                "1.05",
                "0.99",
            ),
        ),
        reports=_reports(
            # The record repeats the third quarter, which the live actual
            # names, and holds the fourth alone.
            (11, date(2022, 10, 19), "1.05", "0.99"),
            (12, date(2023, 1, 25), "1.19", "1.13"),
        ),
        kpis=_kpis(
            ("eps_diluted", 2022, 2, "2.27", "usd_per_share"),
            ("non_gaap_eps_diluted", 2022, 2, "2.27", "usd_per_share"),
            ("eps_diluted", 2022, 3, "0.95", "usd_per_share"),
            ("non_gaap_eps_diluted", 2022, 3, "1.05", "usd_per_share"),
            ("eps_diluted", 2022, 4, "1.07", "usd_per_share"),
        ),
    )
    rows = {r["fiscal_quarter"]: r for r in out.iter_rows(named=True)}
    assert sorted(rows) == [2, 3, 4]

    q2 = rows[2]
    assert q2["origin"] == "provider" and q2["split_factor"] == 1 / 3
    assert q2["actual"] == Decimal("0.7566666667")
    assert q2["estimate"] == Decimal("0.6033333333")
    assert q2["eps_diluted"] == Decimal("0.7566666667")
    assert q2["basis"] == GAAP

    q3 = rows[3]
    assert (q3["origin"], q3["split_factor"], q3["actual"]) == (
        "provider",
        1.0,
        Decimal("1.05"),
    )
    assert q3["surprise"] == Decimal("0.06")
    assert abs(q3["surprise_pct"] - 0.06 / 0.99) < 1e-9
    assert q3["basis"] == ADJUSTED

    q4 = rows[4]
    assert (q4["origin"], q4["reported_on"], q4["period_end"]) == (
        "history",
        date(2023, 1, 25),
        date(2022, 12, 31),
    )
    assert q4["basis"] == UNKNOWN and q4["non_gaap_eps_diluted"] is None


def test_a_record_left_on_the_old_count_is_put_on_todays():
    # The record read after the split, its three quarters before it still on
    # the old count, as the company printed them.
    out = _run(
        reports=_reports(
            (11, date(2022, 1, 26), "2.54", "2.36"),
            (12, date(2022, 4, 20), "3.22", "2.26"),
            (13, date(2022, 7, 20), "2.27", "1.81"),
            (14, date(2022, 10, 19), "1.05", "0.99"),
        ),
        kpis=_kpis(
            ("eps_diluted", 2021, 4, "2.05", "usd_per_share"),
            ("non_gaap_eps_diluted", 2021, 4, "2.54", "usd_per_share"),
            ("eps_diluted", 2022, 1, "3.20", "usd_per_share"),
            ("non_gaap_eps_diluted", 2022, 1, "3.22", "usd_per_share"),
            ("eps_diluted", 2022, 2, "2.27", "usd_per_share"),
            ("non_gaap_eps_diluted", 2022, 2, "2.27", "usd_per_share"),
            ("eps_diluted", 2022, 3, "0.95", "usd_per_share"),
            ("non_gaap_eps_diluted", 2022, 3, "1.05", "usd_per_share"),
        ),
    )
    rows = {
        (r["fiscal_year"], r["fiscal_quarter"]): r for r in out.iter_rows(named=True)
    }
    q4 = rows[(2021, 4)]
    assert q4["split_factor"] == 1 / 3
    assert q4["actual"] == Decimal("0.8466666667")
    assert q4["estimate"] == Decimal("0.7866666667")
    assert q4["basis"] == ADJUSTED
    assert rows[(2022, 2)]["basis"] == GAAP
    q3 = rows[(2022, 3)]
    assert (q3["split_factor"], q3["actual"], q3["basis"]) == (
        1.0,
        Decimal("1.05"),
        ADJUSTED,
    )


def test_a_record_on_a_split_the_filings_never_show_is_put_back_as_printed():
    """A record that applied a split only the provider lists (ASML's 2012
    capital repayment, 77:100 to the provider) stands on a count no filing
    is on: it is judged on the provider's list, then put back onto the
    count the company printed, so its actual and the company's EPS move
    together and the surprise is the provider's."""
    out = _run(
        reports=_reports(
            (11, date(2022, 1, 26), "3.30", "3.06"),
            (14, date(2022, 10, 19), "1.05", "0.99"),
        ),
        kpis=_kpis(
            ("eps_diluted", 2021, 4, "2.05", "usd_per_share"),
            ("non_gaap_eps_diluted", 2021, 4, "2.54", "usd_per_share"),
            ("eps_diluted", 2022, 3, "0.95", "usd_per_share"),
            ("non_gaap_eps_diluted", 2022, 3, "1.05", "usd_per_share"),
        ),
        actions=_actions((5, date(2022, 8, 25), "77", "100")),
        stock_splits=filed_splits(_actions(), 5),
    )
    rows = {
        (r["fiscal_year"], r["fiscal_quarter"]): r for r in out.iter_rows(named=True)
    }
    q4 = rows[(2021, 4)]
    assert q4["split_factor"] == 0.77
    assert (q4["actual"], q4["basis"]) == (Decimal("2.541"), ADJUSTED)
    q3 = rows[(2022, 3)]
    assert (q3["split_factor"], q3["actual"]) == (1.0, Decimal("1.05"))


def test_a_kpi_in_another_currency_is_not_compared():
    out = _run(
        reports=_reports((11, date(2022, 10, 19), "1.05", "0.99")),
        kpis=_kpis(("eps_diluted", 2022, 3, "29.0", "twd_per_share")),
    )
    (row,) = out.iter_rows(named=True)
    assert row["eps_diluted"] is None and row["basis"] is None


def test_a_kpi_is_in_the_statements_currency_whatever_its_unit_says():
    # TSMC's shape: the catalog's unit says dollars, the statements report
    # in New Taiwan dollars, and Yahoo's actual is in dollars per ADR.
    out = _run(
        reports=_reports((11, date(2022, 10, 19), "1.05", "0.99")),
        kpis=_kpis(("eps_diluted", 2022, 3, "1.05", "usd_per_share")),
        lines=_lines((2022, "twd"), (2022, "twdPerShare"), (2022, "shares")),
    )
    (row,) = out.iter_rows(named=True)
    assert row["eps_diluted"] is None and row["basis"] is None


def test_a_kpi_in_the_actuals_currency_is_compared_whatever_its_unit_says():
    # ASML's shape: the catalog's unit says dollars, and the statements and
    # Yahoo's actual are both in euros.
    out = _run(
        reports=_reports((11, date(2022, 10, 19), "1.05", "0.99"), currency="EUR"),
        kpis=_kpis(("eps_diluted", 2022, 3, "1.05", "usd_per_share")),
        lines=_lines((2021, "eur"), (2021, "eurPerShare")),
    )
    (row,) = out.iter_rows(named=True)
    # 2022 is past the statements' reach: their currency over all years.
    assert row["eps_diluted"] == Decimal("1.05") and row["basis"] == GAAP


def test_no_report_and_no_actual_give_no_rows():
    assert _run().is_empty()
