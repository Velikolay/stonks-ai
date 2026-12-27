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
)
from filings.market.estimates.stages import run_estimate_surprises
from filings.market.estimates.surprises import (
    ADJUSTED,
    GAAP,
    UNKNOWN,
    Company,
    basis,
    follows,
    reported_quarter,
    unit_currency,
)

from .test_estimates_placement import TESLA, _actions, _calendar

TODAY = date(2026, 12, 26)
SPLIT = (5, date(2022, 8, 25), "3", "1")


def _reports(*rows: tuple) -> pl.DataFrame:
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
                "USD",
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


def _run(actuals=None, reports=None, kpis=None, actions=None) -> pl.DataFrame:
    data = CompanyData(5)
    data.put(FILINGS, TESLA)
    data.put(ESTIMATE_ACTUALS, actuals if actuals is not None else _live())
    data.put(ESTIMATE_REPORTS, reports if reports is not None else _reports())
    data.put(QUARTERLY_KPIS, kpis if kpis is not None else _kpis())
    data.put(PRICE_ACTIONS, actions if actions is not None else _actions(SPLIT))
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


def test_a_kpi_units_currency():
    assert unit_currency("usd_per_share") == "USD"
    assert unit_currency("twd_per_share") == "TWD"
    assert unit_currency("usd") is None
    assert unit_currency(None) is None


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


def test_a_kpi_in_another_currency_is_not_compared():
    out = _run(
        reports=_reports((11, date(2022, 10, 19), "1.05", "0.99")),
        kpis=_kpis(("eps_diluted", 2022, 3, "29.0", "twd_per_share")),
    )
    (row,) = out.iter_rows(named=True)
    assert row["eps_diluted"] is None and row["basis"] is None


def test_no_report_and_no_actual_give_no_rows():
    assert _run().is_empty()
