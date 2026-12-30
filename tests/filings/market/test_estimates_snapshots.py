"""The merge rules of docs/estimates.md, section 7: what one day's
observation inserts, extends and replaces."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

from filings.market.estimates.snapshots import (
    MAX_GAP,
    jumps,
    merge,
    merge_dated,
    merge_recalled,
    pending,
)
from filings.models.estimates import (
    ARCHIVE,
    ARCHIVE_TREND,
    HISTORY,
    PROVIDER,
    TREND,
    StoredRow,
)

FY27 = ("eps", "year", date(2027, 9, 30))
Q1 = ("eps", "quarter", date(2026, 12, 31))
DAY = date(2026, 12, 26)


def _values(mean: str, analysts: int = 40) -> tuple:
    return (Decimal(mean), Decimal("8.16"), Decimal("10.28"), analysts, None, "USD")


def _trend(mean: str) -> tuple:
    return (Decimal(mean), None, None, None, None, "USD")


def _row(id_, as_of, seen, values, origin=PROVIDER, group=FY27) -> StoredRow:
    return StoredRow(id_, origin, group, as_of, seen, values)


def test_a_first_sighting_is_a_row_of_its_own_day():
    changes = merge([], [(FY27, _values("9.43"))], DAY)
    (row,) = changes.inserted
    assert (row.origin, row.as_of, row.seen_through) == (PROVIDER, DAY, DAY)
    assert row.values == _values("9.43")
    assert not changes.extended and not changes.replaced


def test_the_same_values_the_next_day_extend_the_row():
    stored = [_row(1, DAY, DAY, _values("9.43"))]
    changes = merge(stored, [(FY27, _values("9.43"))], DAY + timedelta(days=1))
    assert changes.extended == [(1, DAY + timedelta(days=1))]
    assert not changes.inserted and changes.rows == 0


def test_a_change_starts_a_new_row_and_the_old_one_keeps_its_span():
    stored = [_row(1, DAY, DAY, _values("9.43"))]
    later = DAY + timedelta(days=1)
    changes = merge(stored, [(FY27, _values("9.43", analysts=41))], later)
    assert [(r.as_of, r.values[3]) for r in changes.inserted] == [(later, 41)]
    assert not changes.extended


def test_a_second_run_the_same_day_replaces_that_days_values():
    stored = [
        _row(1, DAY - timedelta(days=3), DAY - timedelta(days=1), _values("9.40")),
        _row(2, DAY, DAY, _values("9.43")),
    ]
    changes = merge(stored, [(FY27, _values("9.44"))], DAY)
    assert changes.replaced == [(2, _values("9.44"))]
    assert not changes.inserted and not changes.extended
    assert not merge(stored, [(FY27, _values("9.43"))], DAY)


def test_a_gap_of_a_week_is_spanned_and_a_longer_one_is_not():
    stored = [_row(1, DAY, DAY, _values("9.43"))]
    week = DAY + timedelta(days=MAX_GAP)
    assert merge(stored, [(FY27, _values("9.43"))], week).extended == [(1, week)]
    longer = merge(stored, [(FY27, _values("9.43"))], week + timedelta(days=1))
    assert [r.as_of for r in longer.inserted] == [week + timedelta(days=1)]


def test_a_stored_row_after_today_wins():
    stored = [_row(1, DAY, DAY, _values("9.43"))]
    assert not merge(stored, [(FY27, _values("9.50"))], DAY - timedelta(days=1))


def test_trend_points_fill_the_days_before_the_first_run():
    trend = [
        (FY27, DAY - timedelta(days=90), _trend("9.60")),
        (FY27, DAY - timedelta(days=60), _trend("9.59")),
        (FY27, DAY - timedelta(days=30), _trend("9.43")),
        (FY27, DAY - timedelta(days=7), _trend("9.43")),
    ]
    changes = merge([], [(FY27, _values("9.43"))], DAY, trend)
    inserted = {(r.origin, r.as_of, r.seen_through) for r in changes.inserted}
    # The day 7 back equals the day 30 back: that row extends to it.
    assert inserted == {
        (TREND, DAY - timedelta(days=90), DAY - timedelta(days=90)),
        (TREND, DAY - timedelta(days=60), DAY - timedelta(days=60)),
        (TREND, DAY - timedelta(days=30), DAY - timedelta(days=7)),
        (PROVIDER, DAY, DAY),
    }
    trend_rows = [r for r in changes.inserted if r.origin == TREND]
    assert all(r.values[1:5] == (None, None, None, None) for r in trend_rows)


def test_a_trend_point_on_a_day_the_provider_saw_is_skipped():
    stored = [
        _row(1, DAY - timedelta(days=10), DAY - timedelta(days=1), _values("9.43"))
    ]
    trend = [(FY27, DAY - timedelta(days=7), _trend("9.99"))]
    changes = merge(stored, [(FY27, _values("9.43"))], DAY, trend)
    assert changes.extended == [(1, DAY)]
    assert not changes.inserted


def test_a_trend_point_fills_a_missed_run_where_it_differs():
    # Seen through the 19th, missed until the 30th: the 23rd's mean, 7 days
    # before the 30th, moved.
    stored = [
        _row(1, DAY - timedelta(days=14), DAY - timedelta(days=7), _values("9.43"))
    ]
    today = DAY + timedelta(days=4)
    same = merge(stored, [], today, [(FY27, today - timedelta(days=7), _trend("9.43"))])
    assert not same
    moved = merge(
        stored, [], today, [(FY27, today - timedelta(days=7), _trend("9.50"))]
    )
    assert [(r.origin, r.as_of) for r in moved.inserted] == [
        (TREND, today - timedelta(days=7))
    ]


def test_the_first_trend_sighting_of_a_day_stays():
    day = DAY - timedelta(days=30)
    stored = [_row(1, day, day, _trend("9.43"), origin=TREND)]
    assert not merge(stored, [], DAY, [(FY27, day, _trend("9.45"))])


def test_a_trend_point_compares_the_mean_and_currency_only():
    # The provider's row in effect has a range and a count; the trend
    # point's mean is the same, so it says nothing new.
    stored = [
        _row(1, DAY - timedelta(days=40), DAY - timedelta(days=35), _values("9.43"))
    ]
    changes = merge(stored, [], DAY, [(FY27, DAY - timedelta(days=30), _trend("9.43"))])
    assert not changes


def test_groups_are_merged_apart():
    stored = [
        _row(1, DAY, DAY, _values("9.43")),
        _row(2, DAY, DAY, _values("2.92"), group=Q1),
    ]
    later = DAY + timedelta(days=1)
    changes = merge(stored, [(FY27, _values("9.43")), (Q1, _values("2.95"))], later)
    assert changes.extended == [(1, later)]
    assert [(r.group, r.as_of) for r in changes.inserted] == [(Q1, later)]


def test_a_jump_of_more_than_forty_percent_is_named():
    stored = [
        _row(1, DAY - timedelta(days=1), DAY - timedelta(days=1), _values("9.43"))
    ]
    assert jumps(stored, [(FY27, _values("2.36"))], DAY) == [
        (FY27, Decimal("9.43"), Decimal("2.36"))
    ]
    assert jumps(stored, [(FY27, _values("9.80"))], DAY) == []


# --- An archived page, dated before what is stored --------------------------

PAGE = "https://web.archive.org/web/20190610000000/https://finance.yahoo.com/quote/AAPL/analysis"
JUNE = date(2019, 6, 10)


def test_an_archived_page_inserts_its_day_with_its_page_and_text():
    stored = [_row(1, DAY, DAY, _values("9.43"))]
    changes = merge_dated(
        stored,
        [(FY27, _values("12.62"), "Current Year 2019: Avg. Estimate 12.62")],
        JUNE,
        url=PAGE,
    )
    (row,) = changes.inserted
    assert (row.origin, row.as_of, row.seen_through) == (ARCHIVE, JUNE, JUNE)
    assert (row.source_url, row.quote) == (
        PAGE,
        "Current Year 2019: Avg. Estimate 12.62",
    )


def test_an_archived_page_extends_the_week_before_when_unchanged():
    week = JUNE - timedelta(days=MAX_GAP)
    stored = [_row(1, week, week, _values("12.62"), origin=ARCHIVE)]
    changes = merge_dated(stored, [(FY27, _values("12.62"), None)], JUNE)
    assert changes.extended == [(1, JUNE)] and not changes.inserted
    # A day more than a week after it starts a row of its own.
    later = JUNE + timedelta(days=1)
    assert merge_dated(stored, [(FY27, _values("12.62"), None)], later).inserted
    # As does a change.
    assert merge_dated(stored, [(FY27, _values("12.60"), None)], JUNE).inserted


def test_an_archived_day_the_provider_saw_or_read_before_adds_nothing():
    stored = [
        _row(1, JUNE - timedelta(days=1), JUNE + timedelta(days=1), _values("9.43")),
        _row(2, JUNE, JUNE, _values("12.62"), origin=ARCHIVE, group=Q1),
    ]
    observed = [(FY27, _values("12.62"), None), (Q1, _values("3.00"), None)]
    assert not merge_dated(stored, observed, JUNE)


def test_an_archived_page_leaves_other_origins_alone():
    # A trend or history row of an earlier day is not the archive's row
    # before, so the page starts its own.
    stored = [
        _row(
            1,
            JUNE - timedelta(days=2),
            JUNE - timedelta(days=2),
            _values("12.62"),
            origin=TREND,
        )
    ]
    changes = merge_dated(stored, [(FY27, _values("12.62"), None)], JUNE)
    assert [r.origin for r in changes.inserted] == [ARCHIVE]


# --- An archived page's EPS trend -------------------------------------------


def _ago(days: int) -> date:
    return JUNE - timedelta(days=days)


def _recall(mean: str, days: int, quote=None) -> tuple:
    return (FY27, _ago(days), _trend(mean), quote)


def test_an_archived_trend_point_is_a_row_of_its_day_with_the_copy_and_its_row():
    quote = "EPS Trend | Current Year 2019: 30 Days Ago 12.40"
    changes = merge_recalled([], [_recall("12.40", 30, quote)], JUNE, PAGE)
    (row,) = changes.inserted
    assert (row.origin, row.as_of, row.seen_through, row.values) == (
        ARCHIVE_TREND,
        _ago(30),
        _ago(30),
        _trend("12.40"),
    )
    assert (row.source_url, row.quote) == (PAGE, quote)


def test_an_archived_trend_point_on_a_day_a_page_or_the_provider_saw_is_skipped():
    for origin in (ARCHIVE, PROVIDER):
        stored = [_row(1, _ago(35), _ago(28), _values("12.62"), origin=origin)]
        assert not merge_recalled(stored, [_recall("12.40", 30)], JUNE)
    # A live trend row spans no day it was not read for.
    stored = [_row(1, _ago(35), _ago(28), _trend("12.62"), origin=TREND)]
    assert merge_recalled(stored, [_recall("12.40", 30)], JUNE).inserted


def test_an_archived_trend_point_repeating_the_consensus_extends_only_its_own_rows():
    # The consensus in effect, of any origin, already says so.
    stored = [_row(1, _ago(60), _ago(60), _values("12.40"), origin=ARCHIVE)]
    assert not merge_recalled(stored, [_recall("12.40", 30)], JUNE)
    # One copy's points: a run of one mean is one row.
    points = [_recall("12.0", 90), _recall("12.0", 60), _recall("12.4", 30)]
    points.append(_recall("12.4", 7))
    changes = merge_recalled([], points, JUNE)
    assert [(r.as_of, r.seen_through) for r in changes.inserted] == [
        (_ago(90), _ago(60)),
        (_ago(30), _ago(7)),
    ]
    # An earlier copy's row is extended.
    stored = [_row(5, _ago(95), _ago(95), _trend("12.0"), origin=ARCHIVE_TREND)]
    changes = merge_recalled(stored, [_recall("12.0", 90)], JUNE)
    assert changes.extended == [(5, _ago(90))] and not changes.inserted


def test_an_archived_trend_point_leaves_a_day_that_has_a_row_and_its_own_day():
    stored = [_row(1, _ago(30), _ago(30), _trend("12.10"), origin=TREND)]
    assert not merge_recalled(stored, [_recall("12.40", 30)], JUNE)
    assert not merge_recalled([], [_recall("12.40", 0)], JUNE)


def test_pending_rows_are_the_stored_rows_once_a_pages_figures_are_written():
    stored = [_row(1, _ago(7), _ago(7), _values("12.62"), origin=ARCHIVE)]
    observed = [(FY27, _values("12.62"), None), (Q1, _values("3.00"), None)]
    rows = pending(stored, merge_dated(stored, observed, JUNE))
    assert rows[0].seen_through == JUNE
    assert [(r.id, r.origin, r.group, r.as_of) for r in rows[1:]] == [
        (-1, ARCHIVE, Q1, JUNE)
    ]
    # So the page's own week is seen, and its trend adds nothing there.
    assert not merge_recalled(rows, [_recall("12.40", 3)], JUNE)


def test_the_record_extends_unchanged_reports_and_adds_new_ones():
    report = ("eps", date(2025, 5, 1))
    stored = [
        StoredRow(
            1, HISTORY, report, JUNE, JUNE, (Decimal("1.65"), Decimal("1.63"), "USD")
        )
    ]
    observed = [
        (report, (Decimal("1.65"), Decimal("1.63"), "USD")),
        (("eps", date(2025, 1, 30)), (Decimal("2.40"), Decimal("2.35"), "USD")),
    ]
    changes = merge(stored, observed, JUNE + timedelta(days=3), origin=HISTORY)
    assert changes.extended == [(1, JUNE + timedelta(days=3))]
    assert [r.group for r in changes.inserted] == [("eps", date(2025, 1, 30))]
