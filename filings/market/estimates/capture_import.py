"""The capture's files into ``raw.estimate_*`` (docs/estimates.md, section
18.7): a listing's days as the live ingest would have stored them, had it
run on each of them.

What is read:

- A listing's lines are those of the symbols its company's CIKs were
  asked under (every row of the universe's lists and of the git file),
  and of them only the lines the capture stamped with one of those CIKs,
  so a symbol another company held before is not read. Per symbol and day
  the last ``ok`` line counts (:func:`~.capture.latest`); a company asked
  under two symbols on one day takes the one fetched last.
- ``quote_summary`` lines become snapshots, actuals and a payload per day.
  A day the store holds a payload of is skipped: the live ingest saw it.
- ``record`` lines become the quarterly record's rows, origin ``history``,
  by :func:`~.snapshots.merge_whole`, since the capture reads the whole
  record again each month: a record that did not change adds no row.
- The batch quote and the monthly extras stay in the files; no table
  reads them yet.

How a day is written:

- A day after the listing's last provider day is merged as the live
  ingest merges it (:func:`~.snapshots.merge`), its trend points and
  actuals included, in day order. The newest such day is written as a
  live observation, which sets the series' next earnings date.
- A day on or before it (before the live ingest began, or a day it
  missed) is a dated observation (:func:`~.snapshots.merge_dated`, origin
  ``provider``): it is skipped for a group a provider row already covers,
  extends the row in effect where the values are the same, and is
  otherwise a row of its own day, beside rows stored. Its trend points
  follow the live rule. No stored row changes its values.

Each day is one transaction, as a live run is, and the listing's days are
written under the estimates lock. A second import writes nothing.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field, replace
from datetime import date
from pathlib import Path
from typing import Iterable, List, Mapping, Optional, Sequence

from filings.db.estimates import FAILED, OK
from filings.models.estimates import (
    HISTORY,
    HISTORY_PAYLOAD,
    PER_SHARE,
    PROVIDER,
    QUOTE_SUMMARY,
    Payload,
    RowChanges,
    StoredRow,
    actual_values,
    report_values,
    snapshot_values,
    trend_values,
)

from ..prices.ingest import Listing
from . import capture
from .ingest import EstimateStore, PayloadStore, eps_currency, gzipped
from .provider import ProviderError
from .snapshots import jumps, merge, merge_dated, merge_whole, pending
from .universe import Member
from .yahoo import NAME, RECORD_URLS, parse, parse_record, symbol_for

logger = logging.getLogger(__name__)


@dataclass
class Imported:
    """What one listing's import did, or would do with ``dry_run``."""

    listing: Listing
    status: str = OK
    #: Captured days read, and of them those the store already held.
    days: int = 0
    skipped: int = 0
    first: Optional[date] = None
    last: Optional[date] = None
    inserted: int = 0
    extended: int = 0
    replaced: int = 0
    actuals: int = 0
    records: int = 0
    reports: int = 0
    changed: bool = False
    message: str = ""
    warnings: List[str] = field(default_factory=list)


def symbols_of(rows: Iterable[Member], ciks: Iterable[int]) -> set[str]:
    """Every symbol the rows give one of ``ciks``, as the capture writes it."""
    wanted = set(ciks)
    return {symbol_for(m.symbol) for m in rows if m.cik in wanted}


def captured(
    root: Path,
    kind: str,
    symbols: Iterable[str],
    start: Optional[date] = None,
    end: Optional[date] = None,
    source: str = NAME,
) -> dict[tuple[str, date], capture.Line]:
    """The last ``ok`` line of ``kind`` per symbol and day, of ``symbols``,
    from ``start`` to ``end``. A part whose manifest names none of them is
    not opened."""
    wanted = set(symbols)
    found: list[capture.Line] = []
    if not wanted:
        return {}
    for part in capture.parts(root, source, kind, start, end):
        if part.manifest is not None and not any(
            e.get("symbol") in wanted and e.get("status") == capture.OK
            for e in part.manifest.get("lines") or ()
        ):
            continue
        found += capture.lines(part, wanted)
    return capture.latest(found)


def of_company(
    found: Mapping[tuple[str, date], capture.Line], ciks: Iterable[int]
) -> dict[date, capture.Line]:
    """Per day, the line the capture stamped with one of ``ciks``, the one
    fetched last where two symbols were asked."""
    wanted = set(ciks)
    days: dict[date, capture.Line] = {}
    for (_, day), line in found.items():
        if line.cik not in wanted:
            continue
        if day not in days or line.fetched_at > days[day].fetched_at:
            days[day] = line
    return days


def as_written(stored: Sequence[StoredRow], changes: RowChanges) -> list[StoredRow]:
    """``stored`` once ``changes`` are written (:func:`~.snapshots.pending`),
    its new rows under ids below every one stored, so that rows pending
    from earlier days keep theirs."""
    floor = min(0, min((r.id for r in stored), default=0))
    rows = pending(stored, changes)
    count = len(changes.inserted)
    if not count:
        return rows
    return rows[:-count] + [
        replace(r, id=floor - n) for n, r in enumerate(rows[-count:], start=1)
    ]


def _combined(first: RowChanges, second: RowChanges) -> RowChanges:
    return RowChanges(
        inserted=first.inserted + second.inserted,
        extended=first.extended + second.extended,
        replaced=first.replaced + second.replaced,
    )


def day_changes(
    stored: Sequence[StoredRow],
    stored_actuals: Sequence[StoredRow],
    observed: Sequence[tuple[tuple, tuple]],
    trend: Sequence[tuple[tuple, date, tuple]],
    actuals: Sequence[tuple[tuple, tuple]],
    day: date,
    last: Optional[date],
) -> tuple[RowChanges, RowChanges]:
    """The snapshot and actual changes of one captured day, against the
    listing's last provider day ``last`` (see the module's docstring)."""
    if last is None or day > last:
        snapshots = merge(stored, observed, day, trend)
    else:
        dated = merge_dated(
            stored, [(g, v, None) for g, v in observed], day, origin=PROVIDER
        )
        snapshots = _combined(dated, merge(as_written(stored, dated), [], day, trend))
    return snapshots, merge(stored_actuals, actuals, day)


def _last_provider_day(rows: Sequence[StoredRow]) -> Optional[date]:
    return max((r.seen_through for r in rows if r.origin == PROVIDER), default=None)


async def _put(
    payloads: Optional[PayloadStore], data: bytes, dry_run: bool
) -> Optional[str]:
    if payloads is None or dry_run:
        return None
    return await asyncio.to_thread(payloads.put, gzipped(data))


async def import_listing(
    store: EstimateStore,
    listing: Listing,
    summaries: Mapping[date, capture.Line],
    records: Mapping[date, capture.Line] = {},
    payloads: Optional[PayloadStore] = None,
    *,
    dry_run: bool = False,
    source: str = NAME,
) -> Imported:
    """Import one listing's captured days (see the module's docstring).
    With ``dry_run`` nothing is written: the changes are counted on the
    rows as they would stand."""
    symbol = symbol_for(listing.ticker)
    outcome = Imported(listing)
    async with store.write_lock() as held:
        if not held:
            outcome.status = FAILED
            outcome.message = "the estimates lock stayed held: try again later"
            return outcome
        stored = await store.snapshots(listing.ticker_id, source)
        stored_actuals = await store.actuals(listing.ticker_id, source)
        seen = set(await store.payload_days(listing.ticker_id, source, QUOTE_SUMMARY))
        last = _last_provider_day(stored)
        todo = sorted(d for d in summaries if d not in seen)
        outcome.days = len(summaries)
        outcome.skipped = len(summaries) - len(todo)
        newest = next((d for d in reversed(todo) if last is None or d > last), None)
        for day in todo:
            line = summaries[day]
            try:
                consensus = parse(line.json(), line.symbol, day, line.url or "")
            except ProviderError as exc:
                outcome.warnings.append(f"{day}: {exc}")
                continue
            observed = [(e.group, snapshot_values(e)) for e in consensus.estimates]
            trend = [(p.group, p.day, trend_values(p)) for p in consensus.trend]
            actuals = [
                ((a.metric, a.period_end), actual_values(a)) for a in consensus.actuals
            ]
            snapshots, actual_changes = day_changes(
                stored, stored_actuals, observed, trend, actuals, day, last
            )
            if last is None or day > last:
                per_share = [(g, v) for g, v in observed if g[0] in PER_SHARE]
                for (metric, period, end), old, new in jumps(stored, per_share, day):
                    outcome.warnings.append(
                        f"{day}: {metric} {period} {end or ''} moved from {old} "
                        f"to {new}: a split?"
                    )
            sha = await _put(payloads, consensus.payload, dry_run)
            payload = Payload(QUOTE_SUMMARY, day, consensus.url, sha) if sha else None
            outcome.first = min(outcome.first or day, day)
            outcome.last = max(outcome.last or day, day)
            outcome.inserted += len(snapshots.inserted)
            outcome.extended += len(snapshots.extended)
            outcome.replaced += len(snapshots.replaced)
            outcome.actuals += actual_changes.rows
            outcome.changed |= bool(snapshots or actual_changes)
            if dry_run:
                stored = as_written(stored, snapshots)
                stored_actuals = as_written(stored_actuals, actual_changes)
                continue
            live = day == newest
            await store.store(
                listing.ticker_id,
                source=source,
                symbol=symbol,
                snapshots=snapshots,
                actuals=actual_changes,
                payload=payload,
                next_earnings=consensus.next_earnings if live else None,
                next_earnings_estimated=(
                    consensus.next_earnings_estimated if live else None
                ),
                live=live,
            )
            stored = await store.snapshots(listing.ticker_id, source)
            stored_actuals = await store.actuals(listing.ticker_id, source)
        await _records(store, listing, records, payloads, outcome, stored, dry_run)
    return outcome


async def _records(
    store: EstimateStore,
    listing: Listing,
    records: Mapping[date, capture.Line],
    payloads: Optional[PayloadStore],
    outcome: Imported,
    snapshots: Sequence[StoredRow],
    dry_run: bool,
    source: str = NAME,
) -> None:
    """The captured readings of the listing's quarterly record, in day
    order; a day the store holds a record payload of is skipped."""
    seen = set(await store.payload_days(listing.ticker_id, source, HISTORY_PAYLOAD))
    todo = sorted(d for d in records if d not in seen)
    if not todo:
        return
    stored = await store.reports(listing.ticker_id, source)
    currency = eps_currency(snapshots)
    symbol = symbol_for(listing.ticker)
    for day in todo:
        line = records[day]
        pages = (line.json() or {}).get("pages") or []
        record = parse_record(
            pages, line.symbol, day, line.url or RECORD_URLS[0], currency
        )
        changes = merge_whole(
            stored,
            [((r.metric, r.reported_on), report_values(r)) for r in record.reports],
            day,
            origin=HISTORY,
        )
        sha = await _put(payloads, record.payload, dry_run)
        payload = Payload(HISTORY_PAYLOAD, day, record.url, sha) if sha else None
        outcome.records += 1
        outcome.reports += changes.rows
        outcome.changed |= bool(changes)
        if dry_run:
            stored = as_written(stored, changes)
            continue
        await store.store(
            listing.ticker_id,
            source=source,
            symbol=symbol,
            snapshots=RowChanges(),
            actuals=RowChanges(),
            payload=payload,
            next_earnings=None,
            next_earnings_estimated=None,
            reports=changes,
            live=False,
        )
        stored = await store.reports(listing.ticker_id, source)
