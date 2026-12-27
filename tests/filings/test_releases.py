"""The earnings release that reports a fiscal quarter, one rule for the
price charts, the IR documents, the stock splits and the ratios."""

from __future__ import annotations

from datetime import date

from filings.core.releases import QuarterPrint, by_day, prints_sql, release_of
from filings.db.splits import fiscal_place

END = date(2021, 3, 31)


def _quarter(months=3, results=True, end=END, label=None):
    return QuarterPrint(end, months, label, results)


def test_a_release_is_the_first_that_prints_the_quarter_on_a_results_row():
    """Tesla files its deliveries on the second day of a quarter and its
    letter weeks later: the deliveries print the quarter's units, the letter
    its revenue."""
    days = [date(2021, 4, 2), date(2021, 4, 26)]
    prints = {
        date(2021, 4, 2): [_quarter(results=False)],
        date(2021, 4, 26): [_quarter()],
    }
    assert release_of(END, 2021, 1, days, prints) == date(2021, 4, 26)


def test_a_column_labelled_with_the_quarter_counts():
    """Tesla's and TSMC's slides head their columns "Q1-2021", "1Q21",
    which the parser labels and does not date."""
    days = [date(2021, 4, 2), date(2021, 4, 26)]
    prints = {date(2021, 4, 26): [_quarter(months=3, end=None, label="Q1 2021")]}
    assert release_of(END, 2021, 1, days, prints) == date(2021, 4, 26)
    # Another quarter's label is a comparative, not this quarter.
    prints = {date(2021, 4, 26): [_quarter(end=None, label="Q1 2020")]}
    assert release_of(END, 2021, 1, days, prints) == date(2021, 4, 2)


def test_a_sixteen_week_fourth_quarter_reads_as_four_months():
    """Costco's fourth quarter runs 16 weeks; a third quarter of four
    months is no quarter."""
    end = date(2021, 8, 29)
    days = [date(2021, 9, 2), date(2021, 9, 23)]
    prints = {
        date(2021, 9, 2): [_quarter(months=1, end=end)],
        date(2021, 9, 23): [_quarter(months=4, end=end)],
    }
    assert release_of(end, 2021, 4, days, prints) == date(2021, 9, 23)
    assert release_of(end, 2021, 3, days, prints) == date(2021, 9, 2)


def test_with_no_results_print_the_first_document_silent_on_the_quarter():
    """Tesla's 2021-2023 letters set their tables as images: the release
    is the first document that prints nothing of the quarter, which passes
    over the deliveries."""
    days = [date(2021, 4, 2), date(2021, 4, 26)]
    prints = {date(2021, 4, 2): [_quarter(results=False)]}
    assert release_of(END, 2021, 1, days, prints) == date(2021, 4, 26)
    # Every document prints the quarter on other rows: the first, as before.
    prints[date(2021, 4, 26)] = [_quarter(results=False)]
    assert release_of(END, 2021, 1, days, prints) == date(2021, 4, 2)
    # No prints at all: the first document after the quarter's end.
    assert release_of(END, 2021, 1, days, {}) == date(2021, 4, 2)


def test_a_release_is_within_100_days_and_before_the_next_quarter_ends():
    days = [date(2021, 3, 31), date(2021, 7, 20)]
    assert release_of(END, 2021, 1, days, {}) is None
    days = [date(2021, 6, 1)]
    assert release_of(END, 2021, 1, days, {}, last=date(2021, 5, 31)) is None
    assert release_of(END, 2021, 1, days, {}) == date(2021, 6, 1)


def test_a_column_a_week_off_the_quarter_s_end_is_the_quarter():
    days = [date(2021, 4, 20)]
    prints = {date(2021, 4, 20): [_quarter(end=date(2021, 4, 3))]}
    assert release_of(END, 2021, 1, [date(2021, 4, 2), *days], prints) == date(
        2021, 4, 20
    )


def test_the_query_s_rows_read_by_day():
    rows = [
        (date(2021, 4, 26), END, 3, None, True),
        (date(2021, 4, 26), None, 3, "Q1 2021", False),
    ]
    assert by_day(rows) == {
        date(2021, 4, 26): frozenset(
            {
                QuarterPrint(END, 3, None, True),
                QuarterPrint(None, 3, "Q1 2021", False),
            }
        )
    }
    assert "$1" in prints_sql("$1") and ":company_id" in prints_sql(":company_id")


def test_a_split_is_placed_in_the_first_period_whose_release_follows_it():
    """Netflix's July 14, 2015 split is the second quarter's, which the next
    day's letter printed on the new share count; a sales release on the
    split's eve does not move it to the first."""
    periods = [
        (2015, 1, date(2015, 3, 31)),
        (2015, 2, date(2015, 6, 30)),
        (2015, 3, date(2015, 9, 30)),
    ]
    releases = [date(2015, 4, 15), date(2015, 7, 2), date(2015, 7, 15)]
    prints = {date(2015, 7, 15): [QuarterPrint(date(2015, 6, 30), 3, None, True)]}
    assert fiscal_place(date(2015, 7, 14), periods, releases, prints) == (2015, 2)
    # Without the letter's tables the first document after the quarter
    # dates it, before the split: the third quarter's.
    assert fiscal_place(date(2015, 7, 14), periods, releases, {}) == (2015, 3)
    assert fiscal_place(date(2016, 1, 1), periods, releases, {}) is None
