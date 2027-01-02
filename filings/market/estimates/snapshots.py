"""How one day's observation joins the snapshots stored (docs/estimates.md,
section 7). Pure: the stored rows of one listing in, the rows to insert and
the rows to extend or replace out.

A snapshot is a run of days one group (a metric of one period) stood at the
same values: ``as_of`` the first day seen, ``seen_through`` the last. The
consensus on day D is the latest row with ``as_of <= D``.

- A provider observation on day D replaces the values of the group's
  provider row first seen on D (a second run that day), else extends the
  latest provider row when its values are the same and it was seen at most
  :data:`MAX_GAP` days before, else starts a new row.
- A trend point (the provider's own record of an earlier day's mean) is
  skipped on a day a provider row covers. Where the row in effect on its
  day has the same mean and currency, nothing is written, except that a
  trend row extends to the day. Otherwise it is a row of its own day. Of
  two trend points for one day, the first stored stays.

- A dated observation (:func:`merge_dated`: an archived page, read in any
  order of days) is skipped on a day a row of its origin starts, or a
  provider row covers; else it extends the row of its origin in effect
  that day where the values are the same and it was seen at most
  :data:`MAX_GAP` days before, else it is a row of its own day.
- An archived page's trend point (:func:`merge_recalled`) follows a trend
  point's rules as origin ``archive_trend``, and is skipped on a day an
  archived page's own row covers as well: a copy's figure for its day
  ranks before a later copy's memory of it. Another site's page's figures
  for earlier days (FactSet's month and three months before) follow the
  same rules as origin ``other_site``, under that site's own source.

- A whole view (:func:`merge_whole`: the provider's quarterly record, read
  again each month by the capture) extends the row of its origin in
  effect on its day where the values are the same, however long since it
  was seen, so a record that does not change adds no row.

Nothing is ever deleted, and no stored row but one first seen on D changes
its values.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Iterable, List, Optional, Sequence, Tuple

from filings.models.estimates import (
    ARCHIVE,
    ARCHIVE_TREND,
    PROVIDER,
    TREND,
    NewRow,
    RowChanges,
    StoredRow,
)

#: The most days between two sightings of the same values that one row
#: spans; after a longer outage the values start a row of their own.
MAX_GAP = 7

#: A per-share mean that moves more than this in a day is warned about.
JUMP = Decimal("0.4")

#: Where two rows of one group start on one day, the one in effect.
ORIGIN_RANK = {PROVIDER: 0, TREND: 1}

#: The positions of a snapshot's mean and currency in its values.
MEAN, CURRENCY = 0, 5


@dataclass
class _View:
    id: Optional[int]
    origin: str
    group: tuple
    as_of: date
    seen_through: date
    values: tuple


def _same_mean(a: tuple, b: tuple) -> bool:
    return bool(a[MEAN] == b[MEAN] and a[CURRENCY] == b[CURRENCY])


def merge(
    stored: Iterable[StoredRow],
    observed: Sequence[Tuple[tuple, tuple]],
    today: date,
    trend: Sequence[Tuple[tuple, date, tuple]] = (),
    origin: str = PROVIDER,
) -> RowChanges:
    """The changes that ``observed`` (group and values, seen ``today``) and
    ``trend`` (group, earlier day and values) make to ``stored``.

    ``trend`` compares means and currencies only (:data:`MEAN`,
    :data:`CURRENCY`), since a trend point has no range or count.
    """
    original = {s.id: s for s in stored}
    views: dict[tuple, List[_View]] = {}
    for s in original.values():
        views.setdefault(s.group, []).append(
            _View(s.id, s.origin, s.group, s.as_of, s.seen_through, s.values)
        )

    for group, values in observed:
        rows = views.setdefault(group, [])
        mine = [r for r in rows if r.origin == origin]
        last = max(mine, key=lambda r: r.as_of, default=None)
        if last is not None and last.as_of > today:
            continue  # a clock gone back: what is stored stands
        if last is not None and last.as_of == today:
            last.values = values
        elif (
            last is not None
            and last.values == values
            and (today - last.seen_through).days <= MAX_GAP
        ):
            last.seen_through = max(last.seen_through, today)
        else:
            rows.append(_View(None, origin, group, today, today, values))

    for group, day, values in sorted(trend, key=lambda t: t[1]):
        if day >= today:
            continue
        rows = views.setdefault(group, [])
        if any(r.origin == PROVIDER and r.as_of <= day <= r.seen_through for r in rows):
            continue
        before = [r for r in rows if r.as_of <= day]
        effective = max(
            before,
            key=lambda r: (r.as_of, -ORIGIN_RANK.get(r.origin, len(ORIGIN_RANK))),
            default=None,
        )
        if effective is not None and _same_mean(effective.values, values):
            if effective.origin == TREND and effective.seen_through < day:
                effective.seen_through = day
            continue
        if effective is not None and effective.as_of == day:
            continue  # the first sighting of the day stays
        rows.append(_View(None, TREND, group, day, day, values))

    changes = RowChanges()
    for rows in views.values():
        for r in rows:
            if r.id is None:
                changes.inserted.append(
                    NewRow(r.origin, r.group, r.as_of, r.seen_through, r.values)
                )
                continue
            was = original[r.id]
            if r.values != was.values:
                changes.replaced.append((r.id, r.values))
            elif r.seen_through != was.seen_through:
                changes.extended.append((r.id, r.seen_through))
    changes.inserted.sort(key=lambda r: (str(r.group), r.as_of, r.origin))
    return changes


def merge_dated(
    stored: Iterable[StoredRow],
    observed: Sequence[Tuple[tuple, tuple, Optional[str]]],
    day: date,
    origin: str = ARCHIVE,
    url: Optional[str] = None,
) -> RowChanges:
    """The changes that ``observed`` (group, values and the text each was
    read from), as it stood on ``day``, makes to ``stored``. Unlike
    :func:`merge`, the day may be before rows already stored."""
    changes = RowChanges()
    rows: dict[tuple, List[StoredRow]] = {}
    for s in stored:
        rows.setdefault(s.group, []).append(s)
    for group, values, quote in observed:
        mine = [r for r in rows.get(group, ()) if r.origin == origin]
        covered = any(
            r.origin == PROVIDER and r.as_of <= day <= r.seen_through
            for r in rows.get(group, ())
        )
        if covered or any(r.as_of == day for r in mine):
            continue
        before = max(
            (r for r in mine if r.as_of < day), key=lambda r: r.as_of, default=None
        )
        if (
            before is not None
            and before.values == values
            and (day - before.seen_through).days <= MAX_GAP
        ):
            if before.seen_through < day:
                changes.extended.append((before.id, day))
            continue
        changes.inserted.append(NewRow(origin, group, day, day, values, url, quote))
    changes.inserted.sort(key=lambda r: (str(r.group), r.as_of, r.origin))
    return changes


def merge_whole(
    stored: Iterable[StoredRow],
    observed: Sequence[Tuple[tuple, tuple]],
    day: date,
    origin: str,
) -> RowChanges:
    """The changes that ``observed``, every group of a view read whole on
    ``day`` (the provider's record), makes to ``stored``. Per group, the row
    of ``origin`` in effect on the day extends to it where the values are
    the same, however long since it was seen; a row first seen that day
    takes the new values; else a row of its own day. A group with a row of
    ``origin`` after the day stays as stored, since what a later reading
    gave stands (:func:`merge`'s rule)."""
    changes = RowChanges()
    rows: dict[tuple, List[StoredRow]] = {}
    for s in stored:
        if s.origin == origin:
            rows.setdefault(s.group, []).append(s)
    for group, values in observed:
        mine = rows.get(group, [])
        if any(r.as_of > day for r in mine):
            continue
        effective = max(mine, key=lambda r: r.as_of, default=None)
        if effective is not None and effective.values == values:
            if effective.seen_through < day:
                changes.extended.append((effective.id, day))
        elif effective is not None and effective.as_of == day:
            changes.replaced.append((effective.id, values))
        else:
            changes.inserted.append(NewRow(origin, group, day, day, values))
    changes.inserted.sort(key=lambda r: (str(r.group), r.as_of, r.origin))
    return changes


def pending(stored: Iterable[StoredRow], changes: RowChanges) -> list[StoredRow]:
    """``stored`` as it stands once ``changes`` are written: its extended
    rows to their new day, its replaced rows with their new values, and the
    inserted rows (with ids below zero, which no stored row has)."""
    extended = dict(changes.extended)
    replaced = dict(changes.replaced)
    out = [
        StoredRow(
            s.id,
            s.origin,
            s.group,
            s.as_of,
            extended.get(s.id, s.seen_through),
            replaced.get(s.id, s.values),
        )
        for s in stored
    ]
    for n, row in enumerate(changes.inserted, start=1):
        out.append(
            StoredRow(
                -n, row.origin, row.group, row.as_of, row.seen_through, row.values
            )
        )
    return out


def merge_recalled(
    stored: Iterable[StoredRow],
    recalled: Sequence[Tuple[tuple, date, tuple, Optional[str]]],
    day: date,
    url: Optional[str] = None,
    origin: str = ARCHIVE_TREND,
    covering: tuple[str, ...] = (PROVIDER, ARCHIVE),
) -> RowChanges:
    """The changes that the EPS trend an archived page of ``day`` printed
    (group, the earlier day, values and the text each was read from) makes
    to ``stored``, as ``origin``: a trend point's rules (:func:`merge`), and
    a day a row of ``covering`` covers is skipped (a provider row, an
    archived page's own). Each row keeps the copy's address and its first
    point's text."""
    original = {s.id: s for s in stored}
    views: dict[tuple, List[_View]] = {}
    for s in original.values():
        views.setdefault(s.group, []).append(
            _View(s.id, s.origin, s.group, s.as_of, s.seen_through, s.values)
        )
    quotes: dict[tuple[tuple, date], Optional[str]] = {}
    for group, when, values, quote in sorted(recalled, key=lambda t: t[1]):
        if when >= day:
            continue
        rows = views.setdefault(group, [])
        if any(
            r.origin in covering and r.as_of <= when <= r.seen_through for r in rows
        ):
            continue
        before = [r for r in rows if r.as_of <= when]
        effective = max(
            before,
            key=lambda r: (r.as_of, -ORIGIN_RANK.get(r.origin, len(ORIGIN_RANK))),
            default=None,
        )
        if effective is not None and _same_mean(effective.values, values):
            if effective.origin == origin and effective.seen_through < when:
                effective.seen_through = when
            continue
        if effective is not None and effective.as_of == when:
            continue  # the first sighting of the day stays
        rows.append(_View(None, origin, group, when, when, values))
        quotes[(group, when)] = quote

    changes = RowChanges()
    for rows in views.values():
        for r in rows:
            if r.id is None:
                changes.inserted.append(
                    NewRow(
                        origin,
                        r.group,
                        r.as_of,
                        r.seen_through,
                        r.values,
                        url,
                        quotes.get((r.group, r.as_of)),
                    )
                )
            elif r.seen_through != original[r.id].seen_through:
                changes.extended.append((r.id, r.seen_through))
    changes.inserted.sort(key=lambda r: (str(r.group), r.as_of, r.origin))
    return changes


def jumps(
    stored: Iterable[StoredRow],
    observed: Sequence[Tuple[tuple, tuple]],
    today: date,
    origin: str = PROVIDER,
    threshold: Decimal = JUMP,
) -> List[Tuple[tuple, Decimal, Decimal]]:
    """Groups whose mean moves more than ``threshold`` of its last value
    seen before ``today``: a split the provider applied, or a wrong
    figure. Kept and warned about, never refused (section 7)."""
    last: dict[tuple, StoredRow] = {}
    for s in stored:
        if s.origin == origin and s.as_of < today:
            if s.group not in last or s.as_of > last[s.group].as_of:
                last[s.group] = s
    moved = []
    for group, values in observed:
        before = last.get(group)
        if before is None:
            continue
        old, new = before.values[MEAN], values[MEAN]
        if old and abs(new - old) > threshold * abs(old):
            moved.append((group, old, new))
    return moved
