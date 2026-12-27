"""Placing a provider's consensus on the company's fiscal periods, on
today's share count (docs/estimates.md, section 9). Pure rules; the
``estimates`` pipeline's stage applies them.

- **Periods.** A provider dates a period by a month end on a grid of
  months from the fiscal year end's: Yahoo gives Apple's quarter ending
  2026-12-26 as 2026-12-31, Costco's third quarter, which ends about May
  10, as May 31, and Broadcom's fiscal year ending 2025-11-02 as
  2025-10-31. The date is placed by the company's fiscal calendar, on the
  quarter grid it places an untagged document's column by, and kept only
  where the period it names ends within :data:`PLACE_DAYS` of it.
- **Share count.** An EPS estimate stands on the count of its day. A
  provider moves its estimates onto a split's new count some days around
  the ex-date, and not every period on the same day, so each period's
  switch is read from its own means (:func:`switch_day`), and
  :func:`filings.splits.counts.per_share_factor` puts every earlier one on
  today's count.
- **Reported.** A period's results are out from the day the provider's
  actual says, else from the day its own 10-Q, 10-K or 20-F was filed. A
  snapshot of a period already reported on its day is that period's final
  consensus, not a forecast.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from typing import Iterable, Mapping, Optional, Sequence

from filings.fiscal_periods import FiscalCalendar
from filings.models.estimates import QUARTER, YEAR
from filings.splits.counts import Switch

#: A fiscal year row's quarter, as in the KPI and price tables.
WHOLE_YEAR = 0
#: How far a placed period's end may sit from the provider's date: Costco's
#: third quarter ends 21 days before the May 31 Yahoo gives it.
PLACE_DAYS = 31
#: Years past the calendar's own reach a forecast may name: five fiscal
#: years ahead of an annual report not yet filed.
AHEAD_YEARS = 6
#: Days either side of an ex-date in which a period's estimates may move
#: onto the new count.
SWITCH_DAYS = 30

#: Fiscal year and quarter (0 for the year).
Key = tuple[int, int]


def ahead(calendar: FiscalCalendar) -> FiscalCalendar:
    """The calendar reaching the years a forecast names."""
    return calendar.extended(AHEAD_YEARS)


def place(
    calendar: FiscalCalendar, period: str, provider_end: date
) -> Optional[tuple[int, int, date]]:
    """The fiscal year, quarter (0 for a year) and period end a provider's
    ``quarter`` or ``year`` ending on ``provider_end`` stands for, or None
    where the calendar names no period near that date."""
    if period not in (QUARTER, YEAR):
        return None
    found = calendar.period_of(provider_end)
    if found is None:
        return None
    fiscal_year, quarter = found
    if period == YEAR and quarter != 4:
        return None
    end = calendar.period_end_of(fiscal_year, quarter)
    if end is None or abs((end - provider_end).days) > PLACE_DAYS:
        return None
    return fiscal_year, (WHOLE_YEAR if period == YEAR else quarter), end


def results_quarter(key: Key) -> Key:
    """The quarter whose results report a period: a year's is its fourth."""
    fiscal_year, quarter = key
    return (fiscal_year, 4) if quarter == WHOLE_YEAR else key


def reported_on(
    key: Key,
    provider_reported: Mapping[Key, date],
    filed: Mapping[Key, date],
) -> Optional[date]:
    """The day a period's results came out, where they have: the
    provider's own date for its actual, else the day the period's own
    report was filed."""
    quarter = results_quarter(key)
    return provider_reported.get(quarter) or filed.get(quarter)


@dataclass(frozen=True)
class Mean:
    """One snapshot of a period: the day it stood from, and its mean."""

    as_of: date
    mean: Decimal


def _distance(mean: Decimal, reference: Decimal) -> Optional[float]:
    """How far apart two means are in ratio, or None where a sign or a
    zero leaves the ratio meaningless."""
    if mean == 0 or reference == 0 or (mean > 0) != (reference > 0):
        return None
    return abs(math.log(float(mean / reference)))


def switch_day(means: Sequence[Mean], ex_date: date, ratio: float) -> date:
    """The first day a period's estimates stand on a split's new count.

    Outside :data:`SWITCH_DAYS` of the ex-date a snapshot is on the count
    of its side. Inside, each is on the count whose level it is nearer:
    the last mean before the window, on the old count, and the first after
    it, on the new; one side missing is the other moved by the split's
    ratio. The switch is the first snapshot in the window from which every
    later one is on the new count; with none in the window it is the
    ex-date, and with none moved it is the window's end. A mean whose sign
    differs from a reference is read by its day alone.
    """
    window = timedelta(days=SWITCH_DAYS)
    rows = sorted(means, key=lambda m: m.as_of)
    before = [m for m in rows if m.as_of < ex_date - window]
    after = [m for m in rows if m.as_of >= ex_date + window]
    inside = [m for m in rows if ex_date - window <= m.as_of < ex_date + window]
    if not inside:
        return ex_date
    old = before[-1].mean if before else None
    new = after[0].mean if after else None
    factor = Decimal(repr(ratio))
    if old is None and new is not None:
        old = new * factor
    if new is None and old is not None:
        new = old / factor
    if old is None or new is None:
        return ex_date

    def on_new(m: Mean) -> bool:
        to_old, to_new = _distance(m.mean, old), _distance(m.mean, new)
        if to_old is None or to_new is None:
            return m.as_of >= ex_date
        return to_new < to_old

    switch = ex_date + window
    for m in reversed(inside):
        if not on_new(m):
            break
        switch = m.as_of
    return switch


def switches(
    means: Sequence[Mean], splits: Iterable[tuple[date, int, int]]
) -> list[Switch]:
    """Each split's switch for one period's means: ``splits`` are
    ``(ex_date, new_shares, old_shares)``."""
    return [
        Switch(switch_day(means, ex, new / old), new, old)
        for ex, new, old in splits
        if new and old and new != old
    ]
