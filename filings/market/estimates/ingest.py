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
"""

from __future__ import annotations

import asyncio
import gzip
import logging
from dataclasses import dataclass, field
from datetime import date
from typing import List, Optional, Protocol, Sequence

from filings.db.estimates import FAILED, OK, Written
from filings.models.estimates import (
    PER_SHARE,
    QUOTE_SUMMARY,
    Payload,
    RowChanges,
    StoredRow,
    actual_values,
    snapshot_values,
    trend_values,
)

from ..prices.ingest import Listing
from .provider import EstimatesProvider, UnknownSymbol
from .snapshots import jumps, merge

logger = logging.getLogger(__name__)

#: Listings fetched at once. The provider's client spaces the requests.
JOBS = 4


class EstimateStore(Protocol):
    """What the update needs of the store (``filings.db.estimates``)."""

    async def snapshots(self, ticker_id: int, source: str) -> list[StoredRow]: ...

    async def actuals(self, ticker_id: int, source: str) -> list[StoredRow]: ...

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
    ) -> Written: ...

    async def mark(
        self, ticker_id: int, *, source: str, symbol: str, status: str, error: str
    ) -> None: ...


class PayloadStore(Protocol):
    """Where responses are kept: the blob store (``filings.documents.store``)."""

    def put(self, data: bytes) -> str: ...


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
