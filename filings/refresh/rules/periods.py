"""Forms, fiscal periods and the gaps between them."""

from __future__ import annotations

from datetime import date
from typing import Optional

import polars as pl

from filings.fiscal_periods import FiscalCalendar

#: A 10-K and its amendment. ``fiscal_periods.ANNUAL_FORMS`` adds the 20-F.
DOMESTIC_ANNUAL_FORMS = ("10-K", "10-K/A")
QUARTERLY_FORMS = ("10-Q", "10-Q/A")
FOREIGN_ANNUAL_FORMS = ("20-F", "20-F/A")
AMENDMENTS = ("10-K/A", "10-Q/A", "20-F/A")

#: Two quarter-ends this many days apart are consecutive quarters.
QUARTER_GAP_DAYS = (80, 100)
#: A third quarter's end and its year end are this many days apart. A year
#: of 12, 12, 12 and 16 weeks closes 16 or 17 weeks after its third quarter
#: (Costco's 112 or 119 days), where a 13-week quarter runs 91 or 98.
LAST_QUARTER_GAP_DAYS = (80, 125)
#: Two period-ends this many days apart are the same quarter a year apart.
YEAR_GAP_DAYS = (340, 380)


def form_family(form: pl.Expr) -> pl.Expr:
    """``10-K`` for 10-K and 10-K/A, and likewise for 10-Q and 20-F."""
    return (
        pl.when(form.is_in(DOMESTIC_ANNUAL_FORMS))
        .then(pl.lit("10-K"))
        .when(form.is_in(QUARTERLY_FORMS))
        .then(pl.lit("10-Q"))
        .when(form.is_in(FOREIGN_ANNUAL_FORMS))
        .then(pl.lit("20-F"))
        .otherwise(form)
    )


def days_between(later: pl.Expr, earlier: pl.Expr) -> pl.Expr:
    """``later - earlier`` in days, as SQL date subtraction gives."""
    return (later - earlier).dt.total_days()


def within(days: pl.Expr, bounds: tuple[int, int]) -> pl.Expr:
    """``days BETWEEN low AND high``."""
    return days.is_between(bounds[0], bounds[1], closed="both")


def quarter_apart(later: pl.Expr, earlier: pl.Expr) -> pl.Expr:
    """The two dates are consecutive quarter-ends (80 to 100 days)."""
    return within(days_between(later, earlier), QUARTER_GAP_DAYS)


def dates_within(later: date, earlier: date, bounds: tuple[int, int]) -> bool:
    """:func:`within` for two plain dates."""
    return bounds[0] <= (later - earlier).days <= bounds[1]


def consecutive_quarters(later: date, earlier: date) -> bool:
    """:func:`quarter_apart` for two plain dates."""
    return dates_within(later, earlier, QUARTER_GAP_DAYS)


def closes_year_after(annual_end: pl.Expr, quarter_end: pl.Expr) -> pl.Expr:
    """``annual_end`` is the year end right after the quarter ending ``quarter_end``.

    A fourth quarter can be longer than the others: Costco's runs 16 or 17
    weeks, so its third quarter's nine months (36 weeks) were never the
    ones before the 10-K, and a line its first 10-Q left out had no Q4.
    """
    return within(days_between(annual_end, quarter_end), LAST_QUARTER_GAP_DAYS)


def last_quarter_before(annual_end: date, quarter_end: date) -> bool:
    """:func:`closes_year_after` for two plain dates."""
    return dates_within(annual_end, quarter_end, LAST_QUARTER_GAP_DAYS)


def fiscal_year_of(
    filing_fiscal_year: pl.Expr, filing_period_end: pl.Expr, period_end: pl.Expr
) -> pl.Expr:
    """Fiscal year of a column for ``period_end`` printed in another year's filing.

    Zero shift on the filing that closed ``period_end``; otherwise the
    calendar-year gap, for a period whose own filing was never ingested.
    """
    return filing_fiscal_year - (filing_period_end.dt.year() - period_end.dt.year())


def on_own_fiscal_period(
    rows: pl.DataFrame,
    calendar: Optional[FiscalCalendar],
    quarter: bool = True,
) -> pl.DataFrame:
    """``rows`` with each column printed for another period placed by its date.

    A filing prints columns for other periods beside its own: the same
    quarter a year back, and in a 10-Q the balance at the last year end. A
    row's ``fiscal_year`` and ``fiscal_quarter`` start as its filing's,
    shifted by the calendar-year gap (:func:`fiscal_year_of`), which is
    right a whole year back and wrong for that year-end balance: Netflix's
    third-quarter 2012 10-Q prints its DVD content assets at December 31,
    2011, which took the 10-Q's quarter and landed in FY2011 Q3, beside the
    quarter's own balance. Such a row takes the fiscal period its date's
    own filing declared (:meth:`FiscalCalendar.filed_period_of`). A date no
    filing of the company closed keeps the gap rule: an estimate from the
    year ends can be off where the year end moved or a 52/53-week year
    drifts. ``quarter=False`` places the year only (``fiscal_quarter`` is not
    a column of the yearly rows).
    """
    if calendar is None or rows.is_empty():
        return rows
    other = rows.filter(pl.col("period_end") != pl.col("filing_period_end"))
    if other.is_empty():
        return rows
    placed = [
        (day, *period)
        for day in other["period_end"].unique().sort().to_list()
        if (period := calendar.filed_period_of(day)) is not None
    ]
    if not placed:
        return rows
    periods = pl.DataFrame(
        placed,
        schema={"period_end": pl.Date, "_year": pl.Int32, "_quarter": pl.Int32},
        orient="row",
    )
    own = pl.col("period_end") != pl.col("filing_period_end")
    joined = rows.join(periods, on="period_end", how="left", maintain_order="left")
    columns = [
        pl.when(own & pl.col("_year").is_not_null())
        .then(pl.col("_year"))
        .otherwise(pl.col("fiscal_year"))
        .cast(rows.schema["fiscal_year"])
        .alias("fiscal_year")
    ]
    if quarter:
        columns.append(
            pl.when(own & pl.col("_quarter").is_not_null())
            .then(pl.col("_quarter"))
            .otherwise(pl.col("fiscal_quarter"))
            .cast(rows.schema["fiscal_quarter"])
            .alias("fiscal_quarter")
        )
    return joined.with_columns(columns).drop("_year", "_quarter")
