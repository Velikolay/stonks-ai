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


def _calendar(*filings):
    return FiscalCalendar.of(FilingPeriod(i, *f) for i, f in enumerate(filings, 1))


def test_a_june_year_end_in_a_december_10q_closes_the_prior_year():
    # Microsoft's FY2012 Q2 10-Q prints the June 30, 2011 balance: the gap
    # rule gave it FY2012 Q2, the 10-Q's own quarter.
    calendar = _calendar(
        ("10-K", date(2011, 6, 30), 2011, 4),
        ("10-Q", date(2011, 12, 31), 2012, 2),
    )
    rows = _rows((date(2011, 6, 30), date(2011, 12, 31), 2012, 2))
    assert _periods(on_own_fiscal_period(rows, calendar)) == [(2011, 4)]


def test_a_year_named_for_its_start_keeps_its_name():
    # A retailer whose fiscal 2011 ends on January 28, 2012.
    calendar = _calendar(
        ("10-K", date(2011, 1, 29), 2010, 4),
        ("10-K", date(2012, 1, 28), 2011, 4),
        ("10-Q", date(2012, 10, 27), 2012, 3),
    )
    rows = _rows((date(2012, 1, 28), date(2012, 10, 27), 2012, 3))
    assert _periods(on_own_fiscal_period(rows, calendar)) == [(2011, 4)]


def test_a_52_53_week_year_end_matches_within_a_week():
    calendar = _calendar(
        ("10-K", date(2012, 9, 29), 2012, 4),
        ("10-Q", date(2013, 3, 30), 2013, 2),
    )
    rows = _rows((date(2012, 9, 30), date(2013, 3, 30), 2013, 2))
    assert _periods(on_own_fiscal_period(rows, calendar)) == [(2012, 4)]


def test_a_date_no_filing_closed_keeps_the_gap_rule():
    # The calendar could estimate June 30, 2010 as a second quarter, but no
    # filing closed it (the year end moved), so the row is left as it was.
    calendar = _calendar(
        ("10-K", date(2010, 12, 31), 2010, 4),
        ("10-K", date(2011, 12, 31), 2011, 4),
        ("10-Q", date(2011, 6, 30), 2011, 2),
    )
    rows = _rows((date(2010, 6, 30), date(2011, 6, 30), 2010, 2))
    assert _periods(on_own_fiscal_period(rows, calendar)) == [(2010, 2)]


def test_rows_keep_their_order():
    rows = _rows(
        (date(2012, 9, 30), date(2012, 9, 30), 2012, 3),
        (date(2011, 12, 31), date(2012, 9, 30), 2011, 3),
        (date(2012, 3, 31), date(2012, 3, 31), 2012, 1),
    )
    out = on_own_fiscal_period(rows, CALENDAR)
    assert out["period_end"].to_list() == rows["period_end"].to_list()


def test_a_late_xbrl_filer_s_calendar_reaches_its_first_releases():
    # TSMC's first XBRL 20-F is for 2015 and its 6-Ks reach back to 2002:
    # twelve years before 2015 left 2002's quarters with no period end, so
    # a mapping bounded by period never read them.
    calendar = _calendar(
        ("20-F", date(2015, 12, 31), 2015, 4),
        ("20-F", date(2016, 12, 31), 2016, 4),
    )
    assert calendar.period_end_of(2002, 2) == date(2002, 6, 30)
    assert calendar.period_of(date(2000, 9, 30)) == (2000, 3)


def test_an_early_filer_s_calendar_still_reaches_twelve_years_back():
    calendar = _calendar(("10-K", date(2009, 6, 30), 2009, 4))
    assert calendar.period_end_of(1998, 4) == date(1998, 6, 30)
