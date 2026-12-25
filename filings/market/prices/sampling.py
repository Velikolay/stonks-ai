"""Which days a price chart shows, and in bars of what length
(docs/market-data.md, section 9).

A preset is anchored at the listing's last bar, not at today, so a chart
read on a Sunday shows the week that ended on Friday. A span of ``n``
months covers the days after the same day ``n`` months back, so the close
before the window, which the change over it is measured from, is that
day's close or the one before it; ``ytd`` covers the year, measured from
the last close of the year before. ``start`` and ``end`` replace a preset.

``auto`` picks the finest interval whose bars fit the chart's budget of
points, counting the buckets the window touches, a weekday for a day.
"""

from __future__ import annotations

import calendar
from datetime import date, timedelta
from typing import Optional

#: The windows a chart offers.
PRESETS = ("1w", "1m", "3m", "6m", "ytd", "1y", "5y", "all")
#: Months each span preset reaches back.
_MONTHS = {"1m": 1, "3m": 3, "6m": 6, "1y": 12, "5y": 60}

AUTO = "auto"
#: The intervals, finest first, and what each rolls a day's bars up by.
INTERVALS = ("1d", "1w", "1mo", "3mo", "1y")
UNIT_OF = {"1d": "day", "1w": "week", "1mo": "month", "3mo": "quarter", "1y": "year"}

#: The points a chart gets when it does not say.
MAX_POINTS = 750


def months_before(day: date, months: int) -> date:
    """The same day ``months`` earlier, or the last day of that month
    where it has fewer days (March 31 less a month is February 28)."""
    index = day.year * 12 + day.month - 1 - months
    year, month = divmod(index, 12)
    month += 1
    return date(year, month, min(day.day, calendar.monthrange(year, month)[1]))


def window(
    preset: str,
    first: date,
    last: date,
    start: Optional[date] = None,
    end: Optional[date] = None,
) -> tuple[date, date]:
    """The first and last day a chart covers, within the listing's bars
    from ``first`` through ``last``. ``start`` or ``end`` replaces the
    preset, and the other then defaults to the listing's first or last bar.

    Raises ValueError for an unknown preset, a ``start`` after ``end``, or
    a window that holds none of the listing's days.
    """
    if start is not None and end is not None and start > end:
        raise ValueError(f"start {start} is after end {end}")
    if start is not None or end is not None:
        lo, hi = start or first, end or last
    elif preset == "all":
        lo, hi = first, last
    elif preset == "ytd":
        lo, hi = date(last.year, 1, 1), last
    elif preset == "1w":
        lo, hi = last - timedelta(days=6), last
    elif preset in _MONTHS:
        lo, hi = months_before(last, _MONTHS[preset]) + timedelta(days=1), last
    else:
        raise ValueError(f"unknown range {preset!r}; choose from {PRESETS}")
    lo, hi = max(lo, first), min(hi, last)
    if lo > hi:
        raise ValueError(
            f"no bars from {start or lo} to {end or hi}: the listing's bars "
            f"run from {first} to {last}"
        )
    return lo, hi


def _weekdays(start: date, end: date) -> int:
    weeks, rest = divmod((end - start).days + 1, 7)
    return weeks * 5 + sum((start.weekday() + i) % 7 < 5 for i in range(rest))


def bucket_count(start: date, end: date, interval: str) -> int:
    """How many bars of ``interval`` the days from ``start`` through
    ``end`` give at most: their weekdays, or the weeks, months, quarters
    or years they touch."""
    if interval == "1d":
        return _weekdays(start, end)
    if interval == "1w":
        monday = start - timedelta(days=start.weekday())
        return (end - monday).days // 7 + 1
    if interval == "1mo":
        return (end.year - start.year) * 12 + end.month - start.month + 1
    if interval == "3mo":
        return (
            (end.year - start.year) * 4
            + (end.month - 1) // 3
            - (start.month - 1) // 3
            + 1
        )
    if interval == "1y":
        return end.year - start.year + 1
    raise ValueError(f"unknown interval {interval!r}; choose from {INTERVALS}")


def interval_for(start: date, end: date, max_points: int = MAX_POINTS) -> str:
    """The finest interval whose bars over the window fit ``max_points``;
    years when none does."""
    for interval in INTERVALS:
        if bucket_count(start, end, interval) <= max_points:
            return interval
    return INTERVALS[-1]
