"""The fiscal quarters and years prices are placed in, and the releases that
date each quarter, on calendars built from filings by hand."""

from __future__ import annotations

from datetime import date, timedelta

import pytest

from filings.fiscal_periods import FilingPeriod, FiscalCalendar
from filings.market.prices.periods import (
    YEAR,
    FiscalPeriod,
    fiscal_periods,
    quarter_of,
    releases,
)


def _calendar(*filings: tuple[str, date, int, int]) -> FiscalCalendar:
    calendar = FiscalCalendar.of(
        FilingPeriod(i, form, end, year, quarter)
        for i, (form, end, year, quarter) in enumerate(filings, start=1)
    )
    assert calendar is not None
    return calendar


#: A calendar-year filer.
CALENDAR_YEAR = _calendar(
    ("10-K", date(2024, 12, 31), 2024, 4),
    ("10-Q", date(2025, 3, 31), 2025, 1),
    ("10-Q", date(2025, 6, 30), 2025, 2),
)
#: Apple's 52/53-week years: fiscal 2023 runs 53 weeks, its first quarter 14.
WEEKS = _calendar(
    ("10-K", date(2022, 9, 24), 2022, 4),
    ("10-Q", date(2022, 12, 31), 2023, 1),
    ("10-Q", date(2023, 4, 1), 2023, 2),
    ("10-Q", date(2023, 7, 1), 2023, 3),
    ("10-K", date(2023, 9, 30), 2023, 4),
    ("10-Q", date(2023, 12, 30), 2024, 1),
)


def _quarters(calendar: FiscalCalendar) -> list[FiscalPeriod]:
    return [p for p in fiscal_periods(calendar) if p.fiscal_quarter != YEAR]


def _years(calendar: FiscalCalendar) -> dict[int, FiscalPeriod]:
    return {
        p.fiscal_year: p for p in fiscal_periods(calendar) if p.fiscal_quarter == YEAR
    }


@pytest.mark.parametrize("calendar", [CALENDAR_YEAR, WEEKS])
def test_the_quarters_cover_every_day_once(calendar):
    quarters = _quarters(calendar)
    assert quarters == sorted(quarters, key=lambda q: q.end)
    for before, after in zip(quarters, quarters[1:]):
        assert after.start == before.end + timedelta(days=1)
    # The first quarter runs back three months.
    first = quarters[0]
    assert (first.end.month - first.start.month) % 12 in (2, 3)
    assert all(q.start <= q.end for q in quarters)


def test_a_calendar_years_quarters_and_years():
    quarters = [q for q in _quarters(CALENDAR_YEAR) if q.fiscal_year == 2025]
    assert [(q.fiscal_quarter, q.start, q.end) for q in quarters] == [
        (1, date(2025, 1, 1), date(2025, 3, 31)),
        (2, date(2025, 4, 1), date(2025, 6, 30)),
        (3, date(2025, 7, 1), date(2025, 9, 30)),
        (4, date(2025, 10, 1), date(2025, 12, 31)),
    ]
    year = _years(CALENDAR_YEAR)[2025]
    assert (year.start, year.end) == (date(2025, 1, 1), date(2025, 12, 31))


def test_a_53_week_year_and_its_14_week_quarter():
    q1 = next(
        q for q in _quarters(WEEKS) if (q.fiscal_year, q.fiscal_quarter) == (2023, 1)
    )
    assert (q1.start, q1.end) == (date(2022, 9, 25), date(2022, 12, 31))
    assert (q1.end - q1.start).days + 1 == 98
    year = _years(WEEKS)[2023]
    assert (year.start, year.end) == (date(2022, 9, 25), date(2023, 9, 30))
    assert (year.end - year.start).days + 1 == 371


def test_years_before_the_first_filing_are_the_calendars_estimates():
    """A 10-K of 2024 reaches back to 2000, the KPI tables' earliest year."""
    years = _years(CALENDAR_YEAR)
    assert min(years) == 2000
    assert (years[2000].start, years[2000].end) == (
        date(2000, 1, 1),
        date(2000, 12, 31),
    )
    # Every year has its four quarters.
    quarters = _quarters(CALENDAR_YEAR)
    assert len(quarters) == 4 * len(years)


def test_a_quarter_that_ends_before_the_one_before_is_left_out():
    """A 10-Q that declares the quarter before's end: the two would overlap."""
    calendar = _calendar(
        ("10-K", date(2024, 12, 31), 2024, 4),
        ("10-Q", date(2025, 3, 31), 2025, 1),
        ("10-Q", date(2025, 3, 31), 2025, 2),
    )
    in_2025 = [q.fiscal_quarter for q in _quarters(calendar) if q.fiscal_year == 2025]
    assert in_2025 == [1, 3, 4]
    q3 = next(
        q for q in _quarters(calendar) if (q.fiscal_year, q.fiscal_quarter) == (2025, 3)
    )
    # After a gap a quarter runs back four months at most.
    assert (q3.start, q3.end) == (date(2025, 5, 31), date(2025, 9, 30))
    # The year starts with its first quarter.
    assert _years(calendar)[2025].start == date(2025, 1, 1)


def test_quarter_of_places_a_day_by_its_quarters_end():
    quarters = _quarters(CALENDAR_YEAR)
    assert quarter_of(date(2025, 3, 31), quarters).fiscal_quarter == 1
    assert quarter_of(date(2025, 4, 1), quarters).fiscal_quarter == 2
    assert quarter_of(date(2025, 2, 28), quarters).fiscal_year == 2025
    assert quarter_of(date(1999, 12, 31), quarters) is None
    assert quarter_of(date(2027, 1, 1), quarters) is None
    assert quarter_of(date(2025, 1, 1), []) is None


def test_a_quarters_release_is_the_first_document_within_100_days():
    quarters = [q for q in _quarters(CALENDAR_YEAR) if q.fiscal_year == 2025]
    q1, q2, q3, q4 = quarters
    published = {
        q1.end: "on the day the quarter closes: no release of it",
        date(2025, 4, 24): "q1 release",
        date(2025, 4, 30): "a second document",
        date(2025, 10, 23): "q3 release",
    }
    found = releases(quarters, published)
    assert found == {
        (2025, 1): (date(2025, 4, 24), "q1 release"),
        # Q3's release is 115 days after June 30: Q2 has none.
        (2025, 3): (date(2025, 10, 23), "q3 release"),
    }
    assert releases(quarters, {}) == {}


def test_a_quarter_with_no_release_does_not_take_the_next_quarters():
    q1, q2 = [q for q in _quarters(CALENDAR_YEAR) if q.fiscal_year == 2025][:2]
    # Q1 has no release of its own; Q2's comes 8 days after June 30, still
    # within 100 days of March 31, and is Q2's alone.
    q2_release = q2.end + timedelta(days=8)
    assert q2_release <= q1.end + timedelta(days=100)
    assert releases([q1, q2], {q2_release: "q2 release"}) == {
        (2025, 2): (q2_release, "q2 release")
    }


def test_the_hundredth_day_is_the_last_a_release_is_read_on():
    (q1,) = [
        q
        for q in _quarters(CALENDAR_YEAR)
        if (q.fiscal_year, q.fiscal_quarter) == (2025, 1)
    ]
    day_100, day_101 = q1.end + timedelta(days=100), q1.end + timedelta(days=101)
    assert releases([q1], {day_100: "in"}) == {(2025, 1): (day_100, "in")}
    assert releases([q1], {day_101: "out"}) == {}
