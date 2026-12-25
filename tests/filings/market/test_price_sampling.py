"""Which days a chart covers and in bars of what length: presets anchored at
the listing's last bar, dates that replace them, and the interval that fits
a chart's budget of points."""

from __future__ import annotations

from datetime import date

import pytest

from filings.market.prices.sampling import (
    bucket_count,
    interval_for,
    months_before,
    window,
)

FIRST = date(1980, 12, 12)
#: A Thursday.
LAST = date(2026, 12, 24)


@pytest.mark.parametrize(
    "preset, start",
    [
        ("1w", date(2026, 12, 18)),
        ("1m", date(2026, 11, 25)),
        ("3m", date(2026, 9, 25)),
        ("6m", date(2026, 6, 25)),
        ("ytd", date(2026, 1, 1)),
        ("1y", date(2025, 12, 25)),
        ("5y", date(2021, 12, 25)),
        ("all", FIRST),
    ],
)
def test_a_preset_reaches_back_from_the_last_bar(preset, start):
    assert window(preset, FIRST, LAST) == (start, LAST)


def test_a_week_is_five_trading_days():
    start, end = window("1w", FIRST, LAST)
    assert bucket_count(start, end, "1d") == 5


def test_a_month_back_from_march_31_starts_after_the_last_day_of_february():
    assert months_before(date(2024, 3, 31), 1) == date(2024, 2, 29)
    assert window("1m", FIRST, date(2024, 3, 31)) == (
        date(2024, 3, 1),
        date(2024, 3, 31),
    )
    assert window("1m", FIRST, date(2023, 3, 31))[0] == date(2023, 3, 1)


def test_ytd_on_january_2_is_one_day():
    assert window("ytd", FIRST, date(2026, 1, 2)) == (
        date(2026, 1, 1),
        date(2026, 1, 2),
    )


def test_a_window_is_held_to_the_listings_bars():
    # Palantir listed on 2020-09-30: five years back is before its first bar.
    assert window("5y", date(2020, 9, 30), date(2024, 6, 3)) == (
        date(2020, 9, 30),
        date(2024, 6, 3),
    )


def test_dates_replace_the_preset_and_the_other_end_is_the_listings():
    assert window("1w", FIRST, LAST, start=date(2020, 8, 24)) == (
        date(2020, 8, 24),
        LAST,
    )
    assert window("1w", FIRST, LAST, end=date(1981, 1, 31)) == (
        FIRST,
        date(1981, 1, 31),
    )
    assert window("all", FIRST, LAST, date(2020, 8, 24), date(2020, 9, 4)) == (
        date(2020, 8, 24),
        date(2020, 9, 4),
    )


@pytest.mark.parametrize(
    "start, end, message",
    [
        (date(2021, 1, 1), date(2020, 1, 1), "after end"),
        (date(2030, 1, 1), None, "no bars from 2030-01-01"),
        (None, date(1970, 1, 1), "no bars"),
    ],
)
def test_a_window_with_none_of_the_listings_days_is_refused(start, end, message):
    with pytest.raises(ValueError, match=message):
        window("1y", FIRST, LAST, start, end)


def test_an_unknown_preset_is_refused():
    with pytest.raises(ValueError, match="unknown range"):
        window("2y", FIRST, LAST)


def test_buckets_count_what_the_window_touches():
    # Monday 2026-12-21 through Monday 2026-12-28.
    start, end = date(2026, 12, 21), date(2026, 12, 28)
    assert bucket_count(start, end, "1d") == 6
    assert bucket_count(start, end, "1w") == 2
    assert bucket_count(start, end, "1mo") == 1
    assert bucket_count(date(2026, 3, 31), date(2026, 4, 1), "3mo") == 2
    assert bucket_count(date(2025, 12, 31), date(2026, 1, 1), "1y") == 2


def test_auto_picks_the_finest_interval_that_fits():
    assert interval_for(*window("1y", FIRST, LAST)) == "1d"
    assert interval_for(*window("5y", FIRST, LAST)) == "1w"
    assert interval_for(*window("all", FIRST, LAST)) == "1mo"
    # 185 quarters from December 1980.
    assert interval_for(*window("all", FIRST, LAST), max_points=200) == "3mo"
    assert interval_for(*window("all", FIRST, LAST), max_points=50) == "1y"
    assert interval_for(FIRST, LAST, max_points=1) == "1y"


def test_the_budget_is_a_maximum():
    start, end = window("1y", FIRST, LAST)
    days = bucket_count(start, end, "1d")
    assert interval_for(start, end, max_points=days) == "1d"
    assert interval_for(start, end, max_points=days - 1) == "1w"
