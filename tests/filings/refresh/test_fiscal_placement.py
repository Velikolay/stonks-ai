"""Columns printed for another period take that period's fiscal quarter.

``rules.periods.on_own_fiscal_period``: a 10-Q prints the balance at the
last year end beside its own quarter; that row belongs to the fourth
quarter of the year before, not to the 10-Q's quarter.
"""

from datetime import date

import polars as pl

from filings.fiscal_periods import FilingPeriod, FiscalCalendar
from filings.refresh.rules.periods import on_own_fiscal_period

CALENDAR = FiscalCalendar.of(
    [
        FilingPeriod(1, "10-K", date(2011, 12, 31), 2011, 4),
        FilingPeriod(2, "10-Q", date(2012, 3, 31), 2012, 1),
        FilingPeriod(3, "10-Q", date(2012, 9, 30), 2012, 3),
        FilingPeriod(4, "10-K", date(2012, 12, 31), 2012, 4),
    ]
)


def _rows(*rows):
    """(period_end, filing_period_end, fiscal_year, fiscal_quarter) per row."""
    return pl.DataFrame(
        rows,
        schema={
            "period_end": pl.Date,
            "filing_period_end": pl.Date,
            "fiscal_year": pl.Int32,
            "fiscal_quarter": pl.Int32,
        },
        orient="row",
    )


def _periods(frame):
    return list(frame.select("fiscal_year", "fiscal_quarter").iter_rows())


def test_a_year_end_balance_in_a_10q_belongs_to_the_fourth_quarter():
    # Netflix's Q3 2012 10-Q prints DVD content assets at December 31, 2011;
    # the gap rule gave them FY2011 Q3, the 10-Q's quarter a year back.
    rows = _rows((date(2011, 12, 31), date(2012, 9, 30), 2011, 3))
    assert _periods(on_own_fiscal_period(rows, CALENDAR)) == [(2011, 4)]


def test_the_quarter_a_year_back_keeps_its_period():
    rows = _rows((date(2011, 9, 30), date(2012, 9, 30), 2011, 3))
    assert _periods(on_own_fiscal_period(rows, CALENDAR)) == [(2011, 3)]


def test_a_row_of_its_own_filings_period_is_left_as_filed():
    rows = _rows((date(2012, 9, 30), date(2012, 9, 30), 2012, 3))
    assert _periods(on_own_fiscal_period(rows, CALENDAR)) == [(2012, 3)]


def test_without_a_calendar_the_rows_keep_the_gap_rule():
    rows = _rows((date(2011, 12, 31), date(2012, 9, 30), 2011, 3))
    assert _periods(on_own_fiscal_period(rows, None)) == [(2011, 3)]


def test_year_only_leaves_the_quarter_column_alone():
    rows = _rows((date(2011, 12, 31), date(2012, 12, 31), 2011, 4)).drop(
        "fiscal_quarter"
    )
    out = on_own_fiscal_period(rows, CALENDAR, quarter=False)
    assert out["fiscal_year"].to_list() == [2011]
    assert "fiscal_quarter" not in out.columns
