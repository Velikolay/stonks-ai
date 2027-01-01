"""Keep each priced listing's consensus, day by day (docs/estimates.md,
section 8).

One listing at a time (:func:`update_listing`):

1. The provider's consensus for the listing, as it stands now.
2. The response goes into the blob store, gzipped canonical JSON, and is
   named in ``raw.estimate_payloads`` for its day.
3. The merge rules (:mod:`.snapshots`) turn the day's estimates and the
   provider's trend points into rows to insert, extend or replace, and the
   day's actuals likewise.
4. Rows, payload and the series row are written in one transaction. A
   per-share mean that jumps more than :data:`~.snapshots.JUMP` is kept,
   with a warning.

:func:`update_listings` runs several listings at once and keeps a failure
to its listing, which is marked ``failed`` with its error.

:func:`backfill_listing` reads what the provider and the Internet Archive
keep of earlier days (section 10): the provider's quarterly record, then
the archived pages, newest week first, one copy a week, each page written
in a transaction of its own under the lock, so a run of hours can stop
anywhere and the next goes on from the weeks it has not read. A page's
EPS trend is kept beside its figures, as origin ``archive_trend``
(:func:`~.snapshots.merge_recalled`). Other sites' archived pages are read
the same way, each under its own source, origin ``other_site``
(:mod:`.site_archive`): the provider's rows say from which day the
archive's copies only repeat the live response, and the month the
listing's fiscal years end in, and a listing whose provider consensus is
not all in dollars is not read (:func:`other_sites_refused`).
"""

from __future__ import annotations

import asyncio
import gzip
import logging
from collections import Counter
from contextlib import AbstractAsyncContextManager
from dataclasses import dataclass, field
from datetime import date
from typing import Callable, List, Optional, Protocol, Sequence

from filings.db.estimates import FAILED, OK, Written
from filings.models.estimates import (
    ARCHIVE,
    ARCHIVE_PAYLOAD,
    ARCHIVE_TREND,
    ARCHIVE_UNREAD,
    EPS,
    HISTORY,
    HISTORY_PAYLOAD,
    PER_SHARE,
    PROVIDER,
    QUOTE_SUMMARY,
    REVENUE,
    YEAR,
    ArchivedPage,
    Capture,
    Estimate,
    Payload,
    Record,
    RowChanges,
    StoredRow,
    TrendPoint,
    actual_values,
    report_values,
    snapshot_values,
    trend_values,
)

from ..prices.ingest import Listing
from .provider import EstimatesProvider, ProviderError, UnknownSymbol
from .snapshots import jumps, merge, merge_dated, merge_recalled, pending
from .symbols import FormerSymbol, symbol_on

logger = logging.getLogger(__name__)

#: Listings fetched at once. The provider's client spaces the requests.
JOBS = 4


class EstimateStore(Protocol):
    """What the update needs of the store (``filings.db.estimates``)."""

    async def snapshots(self, ticker_id: int, source: str) -> list[StoredRow]: ...

    async def actuals(self, ticker_id: int, source: str) -> list[StoredRow]: ...

    async def reports(self, ticker_id: int, source: str) -> list[StoredRow]: ...

    async def payload_days(
        self, ticker_id: int, source: str, kind: str
    ) -> set[date]: ...

    async def payloads_of(
        self, ticker_id: int, source: str, kind: str
    ) -> list[Payload]: ...

    def write_lock(self) -> AbstractAsyncContextManager[bool]: ...

    async def store(
        self,
        ticker_id: int,
        *,
        source: str,
        symbol: str,
        snapshots: RowChanges,
        actuals: RowChanges,
        payload: Optional[Payload],
        next_earnings: Optional[date],
        next_earnings_estimated: Optional[bool],
        reports: Optional[RowChanges] = None,
        live: bool = True,
        sha256: Optional[str] = None,
    ) -> Written: ...

    async def mark(
        self, ticker_id: int, *, source: str, symbol: str, status: str, error: str
    ) -> None: ...


class PayloadStore(Protocol):
    """Where responses are kept: the blob store (``filings.documents.store``)."""

    def put(self, data: bytes) -> str: ...

    def get(self, sha256: str) -> Optional[bytes]: ...


@dataclass
class Outcome:
    """What one listing's update did."""

    listing: Listing
    status: str
    as_of: Optional[date] = None
    #: Estimates the provider served.
    served: int = 0
    inserted: int = 0
    extended: int = 0
    replaced: int = 0
    actuals: int = 0
    next_earnings: Optional[date] = None
    changed: bool = False
    message: str = ""
    warnings: List[str] = field(default_factory=list)


def gzipped(payload: bytes) -> bytes:
    """A payload as stored: the same bytes always give the same file."""
    return gzip.compress(payload, compresslevel=9, mtime=0)


async def update_listing(
    store: EstimateStore,
    provider: EstimatesProvider,
    listing: Listing,
    payloads: Optional[PayloadStore] = None,
) -> Outcome:
    """Fetch and store one listing's consensus (see the module's docstring)."""
    symbol = provider.symbol_for(listing.ticker)
    try:
        consensus = await asyncio.to_thread(provider.consensus, symbol)
    except UnknownSymbol:
        message = f"{provider.name} has no listing {symbol}"
        await store.mark(
            listing.ticker_id,
            source=provider.name,
            symbol=symbol,
            status=FAILED,
            error=message,
        )
        return Outcome(listing, FAILED, message=message)
    day = consensus.as_of
    outcome = Outcome(
        listing,
        OK,
        as_of=day,
        served=len(consensus.estimates),
        next_earnings=consensus.next_earnings,
    )
    if not consensus.estimates:
        outcome.warnings.append(f"{provider.name} serves no consensus for {symbol}")

    payload = None
    if payloads is not None:
        sha = await asyncio.to_thread(payloads.put, gzipped(consensus.payload))
        payload = Payload(QUOTE_SUMMARY, day, consensus.url, sha)

    observed = [(e.group, snapshot_values(e)) for e in consensus.estimates]
    trend = [(p.group, p.day, trend_values(p)) for p in consensus.trend]
    stored = await store.snapshots(listing.ticker_id, provider.name)
    snapshot_changes = merge(stored, observed, day, trend)
    per_share = [(g, v) for g, v in observed if g[0] in PER_SHARE]
    for (metric, period, end), old, new in jumps(stored, per_share, day):
        outcome.warnings.append(
            f"{metric} {period} {end or ''} moved from {old} to {new}: a split?"
        )
    actual_changes = merge(
        await store.actuals(listing.ticker_id, provider.name),
        [((a.metric, a.period_end), actual_values(a)) for a in consensus.actuals],
        day,
    )
    written = await store.store(
        listing.ticker_id,
        source=provider.name,
        symbol=symbol,
        snapshots=snapshot_changes,
        actuals=actual_changes,
        payload=payload,
        next_earnings=consensus.next_earnings,
        next_earnings_estimated=consensus.next_earnings_estimated,
    )
    outcome.inserted = written.inserted
    outcome.extended = written.extended
    outcome.replaced = written.replaced
    outcome.actuals = written.actuals
    outcome.changed = written.changed
    return outcome


async def update_listings(
    store: EstimateStore,
    provider: EstimatesProvider,
    listings: Sequence[Listing],
    payloads: Optional[PayloadStore] = None,
    *,
    jobs: int = JOBS,
) -> List[Outcome]:
    """Update every listing, ``jobs`` at a time, in the order given. A
    listing that raises is marked ``failed`` and the others go on."""
    gate = asyncio.Semaphore(max(1, jobs))

    async def one(listing: Listing) -> Outcome:
        async with gate:
            try:
                return await update_listing(store, provider, listing, payloads)
            except Exception as exc:  # noqa: BLE001 - kept to its listing
                logger.exception("%s failed", listing.ticker)
                message = f"{type(exc).__name__}: {exc}"
                try:
                    await store.mark(
                        listing.ticker_id,
                        source=provider.name,
                        symbol=provider.symbol_for(listing.ticker),
                        status=FAILED,
                        error=message,
                    )
                except Exception:  # noqa: BLE001 - the failure is reported
                    logger.exception("%s: marking it failed failed", listing.ticker)
                return Outcome(listing, FAILED, message=message)

    return list(await asyncio.gather(*(one(listing) for listing in listings)))


# --- History --------------------------------------------------------------


class RecordProvider(Protocol):
    """A provider that keeps a record of the quarters it reported."""

    name: str

    def symbol_for(self, ticker: str) -> str: ...

    def record(self, symbol: str, currency: Optional[str] = None) -> Record: ...


class ArchiveProvider(Protocol):
    """Copies of a page an archive kept: the provider's own
    (:mod:`.yahoo_archive`), or another site's (:mod:`.site_archive`)."""

    name: str
    #: Copies of one week tried until one reads.
    per_week: int

    @property
    def origin(self) -> str:
        """The origin of a copy's own figures."""
        ...

    @property
    def recalled_origin(self) -> str:
        """The origin of the figures a copy printed for earlier days."""
        ...

    def captures(self, symbol: str) -> list[Capture]: ...

    def day_of(self, capture: Capture) -> date: ...

    def page(
        self, capture: Capture, symbol: str, year_end_month: Optional[int] = None
    ) -> tuple[bytes, Optional[ArchivedPage]]: ...

    def unread(self, capture: Capture, body: bytes) -> bytes:
        """What is kept of a copy that gave no consensus."""
        ...

    def reread(
        self,
        data: bytes,
        symbol: str,
        as_of: date,
        year_end_month: Optional[int] = None,
    ) -> list[tuple[Estimate, str]]:
        """What a stored payload of a copy says, read again, each estimate
        with its quote."""
        ...

    def recall(
        self,
        data: bytes,
        symbol: str,
        as_of: date,
        year_end_month: Optional[int] = None,
    ) -> list[tuple[TrendPoint, str]]:
        """The EPS trend a stored payload of a copy printed, read again,
        each point with its quote."""
        ...


def with_recalled(
    stored: Sequence[StoredRow],
    changes: RowChanges,
    recalled: Sequence[tuple[TrendPoint, str]],
    day: date,
    url: Optional[str],
    archive: Optional[ArchiveProvider] = None,
) -> RowChanges:
    """``changes`` (a page's own figures) and the rows its EPS trend adds,
    merged on the rows as they stand once ``changes`` are written, as the
    ``archive``'s origins (Yahoo's by default)."""
    points = [(p.group, p.day, trend_values(p), q or None) for p, q in recalled]
    if not points:
        return changes
    origin = archive.recalled_origin if archive is not None else ARCHIVE_TREND
    own = archive.origin if archive is not None else ARCHIVE
    more = merge_recalled(
        pending(stored, changes), points, day, url, origin, (PROVIDER, own)
    )
    return RowChanges(
        inserted=changes.inserted + more.inserted,
        extended=changes.extended + [(i, d) for i, d in more.extended if i > 0],
        replaced=changes.replaced,
    )


def by_week(
    captures: Sequence[Capture], day_of: Callable[[Capture], date]
) -> dict[tuple[int, int], list[Capture]]:
    """Copies by ISO week of their day, each week's oldest first."""
    weeks: dict[tuple[int, int], list[Capture]] = {}
    for capture in sorted(captures, key=lambda c: c.timestamp):
        iso = day_of(capture).isocalendar()
        weeks.setdefault((iso[0], iso[1]), []).append(capture)
    return weeks


@dataclass
class Backfill:
    """What one listing's backfill did."""

    listing: Listing
    status: str = OK
    #: The source whose pages were read: the provider's, or another site's.
    source: str = ""
    #: Reports of the quarterly record written.
    reports: int = 0
    #: Weeks with a copy the archive holds and none was read before.
    weeks: int = 0
    #: Copies fetched and stored, and those that gave a consensus.
    pages: int = 0
    read: int = 0
    #: Snapshots inserted, and those extended to a later page's day (one row
    #: can be extended by several pages).
    snapshots: int = 0
    extended: int = 0
    changed: bool = False
    message: str = ""
    warnings: List[str] = field(default_factory=list)


def year_end_month(rows: Sequence[StoredRow]) -> Optional[int]:
    """The month a listing's fiscal years end in, as its stored year rows
    date them: the most frequent, the latest on a tie."""
    months: Counter[int] = Counter(
        int(r.group[2].month)
        for r in rows
        if r.group[1] == YEAR and r.group[2] is not None
    )
    if not months:
        return None
    return max(months, key=lambda m: (months[m], m))


#: The currency every ``$`` on the other sites' pages is in.
SITE_CURRENCY = "USD"


def other_sites_refused(live: Sequence[StoredRow]) -> Optional[str]:
    """Why other sites' pages are not read for a listing, from the
    provider's rows of it (``live``), or None where they are: the provider
    has served it no consensus yet, so nothing says which days the archive
    can add or how its years end, or its EPS or revenue consensus is in
    another currency than the sites' dollars (TSMC's revenue in New Taiwan
    dollars, ASML's EPS in euros), where a page's figures may stand on
    another currency or share."""
    currencies = {
        r.values[5]
        for r in live
        if r.origin == PROVIDER and r.group[0] in (EPS, REVENUE) and r.values[5]
    }
    if not currencies:
        return "the provider has served no consensus for it yet"
    other = sorted(currencies - {SITE_CURRENCY})
    if other:
        return (
            f"its consensus is in {', '.join(other)}, the other sites' pages in "
            f"{SITE_CURRENCY}"
        )
    return None


def _eps_currency(rows: Sequence[StoredRow]) -> Optional[str]:
    found = Counter(
        r.values[5]
        for r in rows
        if r.group[0] == EPS and r.origin == PROVIDER and r.values[5]
    )
    return found.most_common(1)[0][0] if found else None


async def _put(payloads: Optional[PayloadStore], data: bytes) -> Optional[str]:
    if payloads is None:
        return None
    return await asyncio.to_thread(payloads.put, gzipped(data))


async def backfill_record(
    store: EstimateStore,
    provider: RecordProvider,
    listing: Listing,
    payloads: Optional[PayloadStore],
    outcome: Backfill,
) -> None:
    """Store the provider's quarterly record of the listing."""
    symbol = provider.symbol_for(listing.ticker)
    currency = _eps_currency(await store.snapshots(listing.ticker_id, provider.name))
    try:
        record = await asyncio.to_thread(provider.record, symbol, currency)
    except UnknownSymbol:
        outcome.warnings.append(f"{provider.name} keeps no record of {symbol}")
        return
    sha = await _put(payloads, record.payload)
    payload = Payload(HISTORY_PAYLOAD, record.as_of, record.url, sha) if sha else None
    async with store.write_lock() as held:
        if not held:
            raise ProviderError("the estimates lock stayed held: try again later")
        changes = merge(
            await store.reports(listing.ticker_id, provider.name),
            [((r.metric, r.reported_on), report_values(r)) for r in record.reports],
            record.as_of,
            origin=HISTORY,
        )
        written = await store.store(
            listing.ticker_id,
            source=provider.name,
            symbol=symbol,
            snapshots=RowChanges(),
            actuals=RowChanges(),
            payload=payload,
            next_earnings=None,
            next_earnings_estimated=None,
            reports=changes,
            live=False,
        )
    outcome.reports += written.reports
    outcome.changed |= written.changed


async def _captures(
    archive: ArchiveProvider,
    symbol: str,
    formers: Sequence[FormerSymbol],
    outcome: Backfill,
) -> list[Capture]:
    """The copies of the listing's page under each symbol it traded under,
    each only on the days that symbol stood for it. A symbol whose pages
    the archive does not list is a warning and marks the listing failed, so
    the next run asks again, while the other symbols' weeks are read; where
    it lists no symbol's, the backfill fails as for a listing with none."""
    if not formers:
        return await asyncio.to_thread(archive.captures, symbol)
    found: list[Capture] = []
    refused: list[str] = []
    for name, holds in [
        (symbol, lambda d: symbol_on(d, symbol, formers) == symbol),
        *[(f.symbol, f.holds) for f in formers],
    ]:
        try:
            listed = await asyncio.to_thread(archive.captures, name)
        except Exception as exc:  # noqa: BLE001 - the other symbols are read
            outcome.warnings.append(f"{name}: {type(exc).__name__}: {exc}")
            refused.append(name)
            continue
        found += [c for c in listed if holds(archive.day_of(c))]
    if len(refused) == 1 + len(formers):
        raise ProviderError(
            "the archive listed no copies: "
            + "; ".join(outcome.warnings[-len(refused) :])
        )
    if refused:
        outcome.status = FAILED
        outcome.message = f"the archive did not list {', '.join(refused)}'s pages"
    return found


async def backfill_archive(
    store: EstimateStore,
    archive: ArchiveProvider,
    listing: Listing,
    symbol: str,
    payloads: Optional[PayloadStore],
    outcome: Backfill,
    *,
    weeks: Optional[int] = None,
    formers: Sequence[FormerSymbol] = (),
    live: Optional[Sequence[StoredRow]] = None,
) -> None:
    """Read the archived pages of every week not read before, or of the
    latest ``weeks`` of them, in order of their days, so a week's copy that
    repeats the week before only extends its row; only days before the
    listing's first live response, which the archive's copies of later
    days only repeat. A day inside a span of ``formers`` reads that
    symbol's page, not the listing's (``archive-symbols.csv``). ``live``
    are the provider's rows of the listing where the archive is another
    site's, whose own source holds none: they give the first live day and
    the month its fiscal years end in."""
    source = archive.name
    stored = await store.snapshots(listing.ticker_id, source)
    reference = stored if live is None else live
    days_live = [r.as_of for r in reference if r.origin == PROVIDER]
    first_live = min(days_live) if days_live else None
    hint = year_end_month(reference)
    done = {
        d.isocalendar()[:2]
        for kind in (ARCHIVE_PAYLOAD, ARCHIVE_UNREAD)
        for d in await store.payload_days(listing.ticker_id, source, kind)
    }
    captures = await _captures(archive, symbol, formers, outcome)
    weekly = by_week(
        [c for c in captures if first_live is None or archive.day_of(c) < first_live],
        archive.day_of,
    )
    todo = [w for w in sorted(weekly) if tuple(w) not in done]
    outcome.weeks += len(todo)
    for week in todo[-weeks:] if weeks else todo:
        for capture in weekly[week][: archive.per_week]:
            try:
                body, page = await asyncio.to_thread(
                    archive.page,
                    capture,
                    symbol_on(archive.day_of(capture), symbol, formers),
                    hint,
                )
            except Exception as exc:  # noqa: BLE001 - a copy that fails is skipped
                outcome.warnings.append(f"{capture.link}: {type(exc).__name__}: {exc}")
                continue
            data = page.payload if page is not None else archive.unread(capture, body)
            sha = await _put(payloads, data)
            payload = (
                Payload(
                    ARCHIVE_PAYLOAD if page is not None else ARCHIVE_UNREAD,
                    archive.day_of(capture),
                    capture.link,
                    sha,
                )
                if sha
                else None
            )
            async with store.write_lock() as held:
                if not held:
                    raise ProviderError(
                        "the estimates lock stayed held: try again later"
                    )
                stored = await store.snapshots(listing.ticker_id, source)
                changes = RowChanges()
                if page is not None:
                    quotes = dict(page.quotes)
                    changes = with_recalled(
                        stored,
                        merge_dated(
                            stored,
                            [
                                (e.group, snapshot_values(e), quotes.get(e.group))
                                for e in page.estimates
                            ],
                            page.as_of,
                            archive.origin,
                            capture.link,
                        ),
                        page.recalled,
                        page.as_of,
                        capture.link,
                        archive,
                    )
                written = await store.store(
                    listing.ticker_id,
                    source=source,
                    symbol=symbol,
                    snapshots=changes,
                    actuals=RowChanges(),
                    payload=payload,
                    next_earnings=None,
                    next_earnings_estimated=None,
                    live=False,
                )
            outcome.pages += 1
            outcome.snapshots += written.inserted
            outcome.extended += written.extended
            outcome.changed |= written.changed
            if page is not None:
                outcome.read += 1
                if hint is None:
                    hint = year_end_month(
                        [
                            StoredRow(
                                0, archive.origin, e.group, page.as_of, page.as_of, ()
                            )
                            for e in page.estimates
                        ]
                    )
                break


async def reread_archive(
    store: EstimateStore,
    archive: ArchiveProvider,
    listing: Listing,
    symbol: str,
    payloads: PayloadStore,
    outcome: Backfill,
    *,
    formers: Sequence[FormerSymbol] = (),
    live: Optional[Sequence[StoredRow]] = None,
) -> None:
    """Read the listing's stored copies again, oldest first, with the parser
    as it is now, and keep what each gives that its day lacks. A period that
    already has a row of that day keeps it, since raw rows are never
    changed, so a parser fix adds only the periods it read for the first
    time. Nothing is downloaded: a copy is read from the text its payload
    kept. Copies read as nothing before are not read again. A copy of a day
    a former symbol stood for is read as that symbol's page. A copy's EPS
    trend is merged after its figures (:func:`with_recalled`), so a re-read
    adds the trend of copies stored before it was read. ``live`` are the
    provider's rows where the archive is another site's, as for
    :func:`backfill_archive`."""
    source = archive.name
    stored = await store.snapshots(listing.ticker_id, source)
    hint = year_end_month(stored if live is None else live)
    for payload in await store.payloads_of(listing.ticker_id, source, ARCHIVE_PAYLOAD):
        data = await asyncio.to_thread(payloads.get, payload.sha256)
        if data is None:
            outcome.warnings.append(f"{payload.url}: its payload is not stored")
            continue
        body = gzip.decompress(data)
        page_symbol = symbol_on(payload.observed_on, symbol, formers)
        found = archive.reread(body, page_symbol, payload.observed_on, hint)
        recalled = archive.recall(body, page_symbol, payload.observed_on, hint)
        outcome.pages += 1
        if not found and not recalled:
            continue
        outcome.read += 1
        observed = [(e.group, snapshot_values(e), q or None) for e, q in found]

        def changes_to(rows: Sequence[StoredRow]) -> RowChanges:
            return with_recalled(
                rows,
                merge_dated(
                    rows, observed, payload.observed_on, archive.origin, payload.url
                ),
                recalled,
                payload.observed_on,
                payload.url,
                archive,
            )

        if not changes_to(stored):
            continue
        async with store.write_lock() as held:
            if not held:
                raise ProviderError("the estimates lock stayed held: try again later")
            stored = await store.snapshots(listing.ticker_id, source)
            changes = changes_to(stored)
            written = await store.store(
                listing.ticker_id,
                source=source,
                symbol=symbol,
                snapshots=changes,
                actuals=RowChanges(),
                payload=None,
                next_earnings=None,
                next_earnings_estimated=None,
                live=False,
                sha256=payload.sha256,
            )
        stored = await store.snapshots(listing.ticker_id, source)
        outcome.snapshots += written.inserted
        outcome.extended += written.extended
        outcome.changed |= written.changed
