"""What a listing's forward ratios divide by on each day (docs/estimates.md,
section 12): the consensus of its next fiscal years as known that day.
Pure rules; the ``estimates`` pipeline's ``forward_bases`` stage applies
them to the placed snapshots.

- **The years ahead.** ``fy1`` is the first fiscal year whose results were
  not out by the day: out from the day the provider's actual says, else
  the day the year's 10-K or 20-F was filed, else, for a year neither
  dates, :data:`RESULTS_DAYS` after its end, the release rule's window.
  ``fy2`` is the year after it, and the far year the furthest of the three
  after ``fy2`` that the consensus holds (an agent's reading, section 11).
- **As known.** Each year's figure is its latest placed snapshot from the
  day or before, seen within :data:`~filings.models.estimates.STALE_DAYS`
  of it, as ``/estimates/?as_of=`` serves it: a year with no such snapshot
  has no figure, and the archive's gaps stay gaps. Another site's archived
  page (origin ``other_site``) is read only on a day no other snapshot of
  the year is known, since its panel is its own: the provider's archived
  pages win wherever they reach, and another site's fills the days they
  leave empty.
- **Effect.** A base takes effect the day after the day it is known on,
  as a release does: a row's ``effective_date`` is that day, and a bar
  takes the latest row on or before its own day.
- **Twelve months ahead.** Not stored: the daily query and the ratio
  inputs blend ``fy1`` and ``fy2`` by the share of ``fy1`` still ahead on
  the bar's own day (:func:`ahead_share`), which moves every day.
- **Growth.** The far year's yearly rate from ``fy1`` where both are
  positive, and the long-term rate the provider or an agent's page gives.
  PEG divides by the first of the two that applies. The year before
  ``fy1`` is the provider's own figure beside it (``year_ago``, the
  analysts' basis), from the latest snapshot that gives one: Yahoo's trend
  points give a mean alone.
- **Share count.** The estimates are on today's share count by the
  splits the filings show, on the price provider's ex-dates (the ratios'
  list, :func:`~filings.splits.listing.valuation_splits`). ``split_factor``
  is what a close on the row's days is multiplied by to stand on it, by
  the same list, so a forward P/E reads the close and the estimate on one
  count; a split's ex-date starts a row.
- **Currency.** Each metric keeps its own (TSMC's EPS per ADR in dollars,
  its revenue in New Taiwan dollars). An estimate that names none is in
  the listing's (Yahoo's pages before about 2010), and so ``approximate``.
  A year in another currency than ``fy1``'s is not read beside it.
"""

from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass, fields
from datetime import date, timedelta
from decimal import Decimal
from fractions import Fraction
from typing import Callable, Iterable, Mapping, Optional, Sequence

from filings.core.releases import RELEASE_DAYS
from filings.models.estimates import (
    EPS,
    EPS_GROWTH_LONG_TERM,
    OTHER_SITE,
    REVENUE,
    STALE_DAYS,
)
from filings.splits.counts import Switch

#: A fiscal year whose results no source dates is out this many days after
#: its end, the window the release rule reads a quarter's release in.
RESULTS_DAYS = RELEASE_DAYS
#: The far years a growth rate may run to, after ``fy1``: ``fy3`` to ``fy5``.
FAR_YEARS = (4, 3, 2)
#: Decimal places a stored factor and rate keep.
_PLACES = Decimal(10) ** -10


@dataclass(frozen=True)
class Snapshot:
    """A placed snapshot of one fiscal year's consensus, or of the
    long-term rate (``fiscal_year`` None): what a base reads of a row of
    ``consensus_estimates``."""

    metric: str
    fiscal_year: Optional[int]
    as_of: date
    seen_through: date
    mean: Decimal
    year_ago: Optional[Decimal]
    currency: Optional[str]
    origin: str
    snapshot_id: int
    reported_on: Optional[date] = None


@dataclass(frozen=True)
class Base:
    """One row of ``forward_bases``, without the company and the listing."""

    effective_date: date
    fiscal_year: int
    fy1_start: Optional[date]
    fy1_end: date
    split_factor: Decimal
    eps_currency: Optional[str]
    eps_fy1: Optional[Decimal]
    eps_fy2: Optional[Decimal]
    eps_year_ago: Optional[Decimal]
    far_year: Optional[int]
    eps_far: Optional[Decimal]
    eps_growth_far: Optional[Decimal]
    eps_growth_long_term: Optional[Decimal]
    revenue_currency: Optional[str]
    revenue_fy1: Optional[Decimal]
    revenue_fy2: Optional[Decimal]
    revenue_year_ago: Optional[Decimal]
    as_of: Optional[date]
    origin: Optional[str]
    approximate: bool

    @property
    def figures(self) -> tuple:
        """What a reader divides by, beside the day it takes effect."""
        return tuple(
            getattr(self, f.name) for f in fields(self) if f.name != "effective_date"
        )

    @property
    def empty(self) -> bool:
        return all(
            v is None
            for v in (
                self.eps_fy1,
                self.eps_fy2,
                self.eps_far,
                self.eps_growth_long_term,
                self.revenue_fy1,
                self.revenue_fy2,
            )
        )


def ahead_share(day: date, start: Optional[date], end: date) -> Decimal:
    """The share of ``fy1`` still ahead on ``day``: 1 on the day the year
    before ended, 0 from its own end on. A year whose start the calendar
    does not give counts 365 days."""
    length = (end - start).days if start is not None else 365
    if length <= 0:
        return Decimal(0)
    ahead = Decimal((end - day).days) / Decimal(length)
    return min(Decimal(1), max(Decimal(0), ahead))


def twelve_months(
    fy1: Optional[Decimal], fy2: Optional[Decimal], share: Decimal
) -> Optional[Decimal]:
    """The next twelve months: ``fy1`` times the share of it still ahead,
    plus ``fy2`` times the rest. A year whose weight is zero need not be
    held."""
    if share >= 1:
        return fy1
    if share <= 0:
        return fy2
    if fy1 is None or fy2 is None:
        return None
    return fy1 * share + fy2 * (1 - share)


def _decimal(value: Fraction) -> Decimal:
    return (Decimal(value.numerator) / Decimal(value.denominator)).quantize(_PLACES)


class _Known:
    """One metric and year's snapshots, by the day they were known."""

    def __init__(self, rows: Iterable[Snapshot]):
        self.rows = sorted(rows, key=lambda r: (r.as_of, r.snapshot_id))
        self.days = [r.as_of for r in self.rows]
        self.span = max(((r.seen_through - r.as_of).days for r in self.rows), default=0)

    def on(self, day: date, year_ago: bool = False) -> Optional[Snapshot]:
        """The latest snapshot known on ``day``: from it or before, seen
        within the stale days, of a period not reported on it; with
        ``year_ago``, the latest such that gives the year before's figure,
        which the provider's trend points do not."""
        earliest = day - timedelta(days=STALE_DAYS)
        for i in range(bisect_right(self.days, day) - 1, -1, -1):
            row = self.rows[i]
            if row.as_of + timedelta(days=self.span) < earliest:
                return None
            if (
                row.seen_through >= earliest
                and (row.reported_on is None or row.reported_on > day)
                and (not year_ago or row.year_ago is not None)
            ):
                return row
        return None


def _events(
    snapshots: Sequence[Snapshot],
    year_ends: Mapping[int, date],
    reported: Mapping[int, date],
    splits: Sequence[Switch],
) -> list[date]:
    """The days a base can change: each snapshot's first day of effect,
    the day after its last and the day after its period's results, each
    year's results' next day, and each split's ex-date."""
    days: set[date] = set()
    for r in snapshots:
        days.add(r.as_of + timedelta(days=1))
        days.add(r.seen_through + timedelta(days=STALE_DAYS + 2))
        if r.reported_on is not None:
            days.add(r.reported_on + timedelta(days=1))
    for year, end in year_ends.items():
        out = reported.get(year)
        days.add(
            out + timedelta(days=1)
            if out is not None
            else end + timedelta(days=RESULTS_DAYS + 2)
        )
    days.update(s.day for s in splits)
    return sorted(days)


def first_open_year(
    day: date, year_ends: Mapping[int, date], reported: Mapping[int, date]
) -> Optional[int]:
    """``fy1`` on ``day``: the first fiscal year whose results were not out
    by it, the day they came out included (a base known on that day takes
    effect the next)."""
    for year in sorted(year_ends):
        out = reported.get(year)
        if out is not None:
            if out > day:
                return year
        elif year_ends[year] + timedelta(days=RESULTS_DAYS) >= day:
            return year
    return None


def _same(a: Optional[str], b: Optional[str], listed: str) -> bool:
    return (a or listed) == (b or listed)


def bases(
    snapshots: Sequence[Snapshot],
    year_ends: Mapping[int, date],
    reported: Mapping[int, date],
    splits: Sequence[Switch],
    listed: str,
) -> list[Base]:
    """A listing's forward bases from each day they change.

    ``snapshots`` are its placed fiscal years' EPS and revenue and its
    long-term rates; ``year_ends`` the fiscal calendar's year ends, years
    ahead included; ``reported`` the day each year's results came out;
    ``splits`` the price provider's, on their ex-dates; ``listed`` the
    listing's currency, which an estimate that names none is in."""
    # One metric and year's snapshots, other sites' apart: theirs are read
    # only where no other is known.
    known: dict[tuple[str, Optional[int], bool], _Known] = {}
    grouped: dict[tuple[str, Optional[int], bool], list[Snapshot]] = {}
    for r in snapshots:
        key = (r.metric, r.fiscal_year, r.origin == OTHER_SITE)
        grouped.setdefault(key, []).append(r)
    for key, rows in grouped.items():
        known[key] = _Known(rows)

    def on(
        metric: str, year: Optional[int], day: date, year_ago: bool = False
    ) -> Optional[Snapshot]:
        for other_site in (False, True):
            found = known.get((metric, year, other_site))
            row = found.on(day, year_ago) if found is not None else None
            if row is not None:
                return row
        return None

    out: list[Base] = []
    previous: Optional[Base] = None
    for effective in _events(snapshots, year_ends, reported, splits):
        day = effective - timedelta(days=1)
        fy1 = first_open_year(day, year_ends, reported)
        if fy1 is None or fy1 not in year_ends:
            continue
        base = _base(effective, day, fy1, year_ends, splits, listed, on)
        if base.empty:
            # Only to end the figures before it: no row of nothing.
            if previous is None or previous.empty:
                continue
        elif previous is not None and base.figures == previous.figures:
            continue
        out.append(base)
        previous = base
    return out


def _base(
    effective: date,
    day: date,
    fy1: int,
    year_ends: Mapping[int, date],
    splits: Sequence[Switch],
    listed: str,
    on: Callable[..., Optional[Snapshot]],
) -> Base:
    """The base taking effect on ``effective``, as known on ``day``."""
    eps1 = on(EPS, fy1, day)
    eps_before = on(EPS, fy1, day, year_ago=True)
    eps2 = on(EPS, fy1 + 1, day)
    if (
        eps1 is not None
        and eps2 is not None
        and not _same(eps1.currency, eps2.currency, listed)
    ):
        eps2 = None
    far = None
    for ahead in FAR_YEARS:
        row = on(EPS, fy1 + ahead, day)
        if (
            row is not None
            and row.mean > 0
            and (eps1 is None or _same(eps1.currency, row.currency, listed))
        ):
            far = (fy1 + ahead, row)
            break
    rev1 = on(REVENUE, fy1, day)
    rev_before = on(REVENUE, fy1, day, year_ago=True)
    rev2 = on(REVENUE, fy1 + 1, day)
    if (
        rev1 is not None
        and rev2 is not None
        and not _same(rev1.currency, rev2.currency, listed)
    ):
        rev2 = None
    long_term = on(EPS_GROWTH_LONG_TERM, None, day)
    rate = None
    if far is not None and eps1 is not None and eps1.mean > 0:
        years = far[0] - fy1
        rate = Decimal(
            (float(far[1].mean) / float(eps1.mean)) ** (1.0 / years) - 1.0
        ).quantize(_PLACES)
    used = [r for r in (eps1, eps2, far[1] if far else None, rev1, rev2) if r]
    if long_term is not None:
        used.append(long_term)
    factor = Fraction(1)
    for split in splits:
        if split.day > effective:
            factor /= split.ratio
    first = eps1 or rev1 or (far[1] if far else None) or eps2 or rev2 or long_term
    return Base(
        effective_date=effective,
        fiscal_year=fy1,
        fy1_start=year_ends.get(fy1 - 1),
        fy1_end=year_ends[fy1],
        split_factor=_decimal(factor),
        eps_currency=_currency(eps1, eps2, far[1] if far else None),
        eps_fy1=eps1.mean if eps1 else None,
        eps_fy2=eps2.mean if eps2 else None,
        eps_year_ago=(
            eps_before.year_ago
            if eps1 is not None
            and eps_before is not None
            and _same(eps1.currency, eps_before.currency, listed)
            else None
        ),
        far_year=far[0] if far else None,
        eps_far=far[1].mean if far else None,
        eps_growth_far=rate,
        eps_growth_long_term=long_term.mean if long_term else None,
        revenue_currency=_currency(rev1, rev2),
        revenue_fy1=rev1.mean if rev1 else None,
        revenue_fy2=rev2.mean if rev2 else None,
        revenue_year_ago=(
            rev_before.year_ago
            if rev1 is not None
            and rev_before is not None
            and _same(rev1.currency, rev_before.currency, listed)
            else None
        ),
        as_of=max((r.as_of for r in used), default=None),
        origin=first.origin if first is not None else None,
        approximate=any(
            r.currency is None for r in used if r.metric != EPS_GROWTH_LONG_TERM
        ),
    )


def _currency(*rows: Optional[Snapshot]) -> Optional[str]:
    """The currency of the first of ``rows`` held that names one."""
    for r in rows:
        if r is not None and r.currency:
            return r.currency
    return None
