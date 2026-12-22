"""Column headers: periods (rule 1) and column kinds (rule 2)."""

from datetime import date

import pytest

from filings.parsers.doc_tables.headers import column_kind, read_period, yoy_period


@pytest.mark.parametrize(
    "header, end, months",
    [
        ("Three Months Ended September 30, | 2026", date(2026, 9, 30), 3),
        # One day for two years: the column's own year says which.
        (
            "Periods ended March 31, 2004 and 2003 | Three Months | 2003",
            date(2003, 3, 31),
            3,
        ),
        ("Nine Months Ended | September 30, | 2025", date(2025, 9, 30), 9),
        ("Six Months Ended June 30, 2026", date(2026, 6, 30), 6),
        ("Twelve Months Ended December 31, 2025", date(2025, 12, 31), 12),
        ("Year Ended | December 31, 2025", date(2025, 12, 31), 12),
        ("Years Ended January 31, | 2010", date(2010, 1, 31), 12),
        ("Fiscal Year Ended | Sept. 28, 2025", date(2025, 9, 28), 12),
        ("Quarter Ended | Dec. 26, | 2009", date(2009, 12, 26), 3),
        ("12 Weeks Ended | February 15, 2004", date(2004, 2, 15), 3),
        ("16 Weeks Ended | August 30, 2026", date(2026, 8, 30), 4),
        ("24 Weeks Ended | Feb. 13, 2005", date(2005, 2, 13), 6),
        ("36 Weeks Ended | May 10, 2026", date(2026, 5, 10), 9),
        ("52 Weeks Ended | August 31, 2025", date(2025, 8, 31), 12),
        ("53 Weeks Ended | September 3, 2023", date(2023, 9, 3), 12),
        ("As of | December 31, 2025", date(2025, 12, 31), 0),
        ("At December 31, 2025", date(2025, 12, 31), 0),
        ("December 31, 2025", date(2025, 12, 31), None),
        ("Three Months Ended | Oct 26, 2026", date(2026, 10, 26), 3),
        ("Three Months Ended | January 26, 2025", date(2025, 1, 26), 3),
        ("Three Months Ended | Jan. 25, 2026", date(2026, 1, 25), 3),
        ("Three Months Ended | 12/31/2025", date(2025, 12, 31), 3),
        ("13 Weeks Ended | 10/30/2026", date(2026, 10, 30), 3),
        ("Three Months Ended | 2026-09-30", date(2026, 9, 30), 3),
    ],
)
def test_dated_headers(header, end, months):
    period = read_period(header)
    assert period.period_end == end
    assert period.months == months
    assert period.fiscal_label is None
    assert column_kind(header, period) == "period"


@pytest.mark.parametrize(
    "header, label, months",
    [
        ("Q3'25", "Q3 2025", 3),
        ("Q3 2025", "Q3 2025", 3),
        ("3Q25", "Q3 2025", 3),
        ("3Q 2025", "Q3 2025", 3),
        ("Q3 FY26", "Q3 2026", 3),
        ("Q3FY27", "Q3 2027", 3),
        ("FY26 Q1", "Q1 2026", 3),
        ("Q4-08", "Q4 2008", 3),
        ("Third Quarter 2026", "Q3 2026", 3),
        ("FY2025", "FY 2025", 12),
        ("FY25", "FY 2025", 12),
        ("Fiscal 2026", "FY 2026", 12),
        ("2025", "FY 2025", None),
        ("Year Ended | 2025", "FY 2025", 12),
    ],
)
def test_fiscal_labels(header, label, months):
    period = read_period(header)
    assert period.period_end is None
    assert period.fiscal_label == label
    assert period.months == months
    assert column_kind(header, period) == "period"


def test_bare_year_under_a_quarter_span_is_not_a_fiscal_year():
    period = read_period("Three Months Ended | 2025")
    assert period.months == 3
    assert period.fiscal_label is None


def test_two_dates_are_ambiguous_but_a_range_ends_on_the_second():
    assert read_period("August 30, 2026 August 31, 2025").period_end is None
    period = read_period("January 1, 2026 to March 31, 2026")
    assert period.period_end == date(2026, 3, 31)


@pytest.mark.parametrize(
    "header",
    [
        "% Change",
        "Change",
        "Growth",
        "Y/Y*",
        "YoY",
        "Q/Q",
        "Q3'26 vs. Q3'25",
        "Variance",
        "Increase (Decrease)",
        "% Chg",
        "bps",
        "Three Months Ended | %",
    ],
)
def test_change_columns(header):
    assert column_kind(header, read_period(header)) == "change"


@pytest.mark.parametrize(
    "header",
    [
        "Constant Currency Impact",
        "Three Months Ended | September 30, 2026 | Constant Currency Adjustment",
        "FX",
        "FXN",
        "Fuel Impact | 13 Weeks Ended | 10/30/2026",
        "Adjustments",
        "Guidance | Low",
        "High",
        "Range",
        "Note",
        "",
    ],
)
def test_other_columns(header):
    assert column_kind(header, read_period(header)) == "other"


@pytest.mark.parametrize(
    "header",
    [
        "Q4'26 Forecast",
        "Q4 FY2027 Outlook",
        "Q1 FY2023 Outlook | ($ in millions)",
        "Projected full-year ended December 31, | 2013",
    ],
)
def test_forecast_columns(header):
    assert column_kind(header, read_period(header)) == "forecast"


def test_a_forecast_range_or_change_is_not_a_forecast_column():
    for header in ("Full Year, 2004 Guidance Range", "Q4'21 Forecast % change"):
        assert column_kind(header, read_period(header)) != "forecast"


@pytest.mark.parametrize(
    "header, label, end",
    [
        ("Change from Q4 2014 to Q4 2015 (YoY)", "Q4 2015", None),
        (
            "% change from September 30, 2024 to September 30, 2025 (Y/Y)",
            None,
            date(2025, 9, 30),
        ),
    ],
)
def test_year_over_year_columns(header, label, end):
    period = yoy_period(header)
    assert period is not None
    assert (period.fiscal_label, period.period_end) == (label, end)
    assert column_kind(header, period) == "yoy"


@pytest.mark.parametrize(
    "header",
    [
        "Change from Q3 2015 to Q4 2015 (QoQ)",
        "Change from Q3 2015 to Q4 2015 (YoY)",
        "Y/Y change",
    ],
)
def test_other_changes_are_not_year_over_year(header):
    assert yoy_period(header) is None
    assert column_kind(header, read_period(header)) == "change"


@pytest.mark.parametrize(
    "header, end, months",
    [
        (
            "International | 3 Months Ended September 30, 2014 vs. 2013 | Constant",
            date(2014, 9, 30),
            3,
        ),
        (
            "Visa Inc. | Twelve Months Ended June 30, 2022 vs 2021(1),(2) | Nominal",
            date(2022, 6, 30),
            12,
        ),
    ],
)
def test_a_dated_span_against_the_year_before_is_year_over_year(header, end, months):
    period = yoy_period(header)
    assert period is not None
    assert (period.period_end, period.months) == (end, months)
    assert column_kind(header, period) == "yoy"


@pytest.mark.parametrize(
    "header",
    [
        "2014 vs. 2013",
        "3 Months Ended September 30, 2014 vs. 2012",
        "Q3'26 vs. Q3'25",
    ],
)
def test_a_bare_year_or_a_span_two_years_apart_is_no_year_over_year(header):
    assert yoy_period(header) is None
    assert column_kind(header, read_period(header)) == "change"
