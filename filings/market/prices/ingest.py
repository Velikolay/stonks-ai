"""Bring each priced listing's stored bars up to its provider's final day.

One listing at a time (:func:`update_listing`):

1. The whole history when nothing is stored, when ``full`` is asked, when
   the listing's provider or symbol changed, or when its
   ``price-splits.csv`` rows differ from the ones stored (they move every
   price before them). Otherwise from :data:`WINDOW` before the last bar
   stored, so a provider's late corrections of recent bars are taken.
2. Only final bars are kept: a session still open, or a close not yet
   published, is left for the next run.
3. A stored close that the response moves by more than :data:`GUARD` is a
   conflict: the provider's split list and its prices disagree, or it
   rewrote history. Nothing is written and the series says ``conflict``
   until a run with ``force`` takes the provider's version.
4. Bars, actions and the series row in one transaction.
5. A whole history checks the factors its actions give against the
   provider's own adjusted closes, one ex-date at a time, and warns where
   they step apart (:func:`~.adjust.disagreements`).

:func:`update_listings` runs several listings at once and keeps a failure
to the listing it happened in. :func:`probe_listings` is the schedule's
run (``--probe``): it updates one listing per exchange first, and the
others of that exchange only when the provider has a final day the store
does not, so a quiet run costs one request per exchange.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field, replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import (
    Collection,
    Dict,
    List,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    Tuple,
)

from filings.db.prices import (
    CONFLICT,
    FAILED,
    OK,
    SeriesState,
    Stored,
    TickerRow,
)
from filings.models.prices import OVERRIDE, PROVIDER, SPLIT, PriceAction, PriceBar

from .adjust import disagreements, steps, with_unlisted
from .listings import priced_tickers, unlisted_splits
from .provider import History, PriceProvider

logger = logging.getLogger(__name__)

#: How far before the last stored bar an update starts.
WINDOW = timedelta(days=10)
#: How far a stored close may move before the update is refused.
GUARD = Decimal("0.005")
#: Listings fetched at once. The provider's client spaces the requests.
JOBS = 4
#: US exchanges quote in decimals from this day: before it a price in
#: sixteenths is no sign of a wrong split.
DECIMAL_TRADING = date(2001, 4, 9)


class PriceStore(Protocol):
    """What the update needs of the store (``filings.db.prices``)."""

    async def tickers(self) -> list[TickerRow]: ...

    async def series(self, ticker_id: int) -> Optional[SeriesState]: ...

    async def closes(
        self, ticker_id: int, start: Optional[date], end: date
    ) -> dict[date, Decimal]: ...

    async def actions(self, ticker_id: int) -> list[PriceAction]: ...

    async def store(
        self,
        ticker_id: int,
        *,
        source: str,
        symbol: str,
        currency: Optional[str],
        final_through: Optional[date],
        bars: Sequence[PriceBar],
        actions: Sequence[PriceAction],
        since: Optional[date],
    ) -> Stored: ...

    async def mark(
        self, ticker_id: int, *, source: str, symbol: str, status: str, error: str
    ) -> None: ...


@dataclass(frozen=True)
class Listing:
    """A priced ticker of ``core.tickers``."""

    ticker_id: int
    company_id: int
    ticker: str
    exchange: str


@dataclass
class Outcome:
    """What one listing's update did."""

    listing: Listing
    status: str
    full: bool = False
    inserted: int = 0
    updated: int = 0
    actions: int = 0
    first: Optional[date] = None
    last: Optional[date] = None
    final_through: Optional[date] = None
    #: The store changed what a reader of the listing's prices sees.
    changed: bool = False
    message: str = ""
    warnings: List[str] = field(default_factory=list)


async def resolve_listings(
    store: PriceStore,
    tickers: Optional[Collection[str]] = None,
    companies: Optional[Collection[int]] = None,
    priced: Optional[Mapping[int, Sequence[str]]] = None,
    *,
    report_unstored: bool = False,
) -> Tuple[List[Listing], List[str]]:
    """The priced listings ``core.tickers`` holds, narrowed to ``tickers``
    or ``companies``, and the problems with what was asked.

    A priced ticker of a company not ingested yet is passed over with a
    warning, as the override loader passes over its rows, and is a problem
    only where ``tickers`` names it. With ``report_unstored`` every such
    ticker is a problem instead of a warning: what the status endpoint
    lists.
    """
    priced = priced_tickers() if priced is None else priced
    rows: Dict[Tuple[int, str], TickerRow] = {}
    for row in sorted(await store.tickers(), key=lambda r: r.id):
        rows.setdefault((row.company_id, row.ticker.upper()), row)
    wanted = {t.strip().upper() for t in tickers or () if t.strip()}
    pricing = {t for names in priced.values() for t in names}
    problems = [
        f"{t} is not priced: price-listings.csv can add it"
        for t in sorted(wanted - pricing)
    ]

    listings: List[Listing] = []
    found = set()
    unstored = set()
    for company_id in sorted(priced):
        if companies and company_id not in companies:
            continue
        for ticker in priced[company_id]:
            if wanted and ticker not in wanted:
                continue
            stored = rows.get((company_id, ticker))
            if stored is None:
                if report_unstored:
                    unstored.add(ticker)
                else:
                    logger.warning(
                        "%s (company %s) is priced but not in core.tickers; "
                        "ingest the company first",
                        ticker,
                        company_id,
                    )
                continue
            found.add(ticker)
            listings.append(
                Listing(stored.id, company_id, stored.ticker, stored.exchange)
            )
    problems += [
        f"{t} is priced but not in core.tickers"
        for t in sorted(((wanted & pricing) - found) | unstored)
    ]
    return listings, problems


def _same(a: Sequence[PriceAction], b: Sequence[PriceAction]) -> bool:
    def key(x: PriceAction) -> tuple:
        return (x.ex_date, x.kind, x.new_shares, x.old_shares, x.amount)

    return sorted(map(key, a)) == sorted(map(key, b))


def _overrides_changed(
    stored_actions: Sequence[PriceAction], unlisted: Sequence[PriceAction]
) -> bool:
    """The listing's ``price-splits.csv`` rows are not the override rows
    stored, leaving out a row on the day of a split the provider lists."""
    listed_days = {
        a.ex_date for a in stored_actions if a.origin == PROVIDER and a.kind == SPLIT
    }
    expected = [o for o in unlisted if o.ex_date not in listed_days]
    return not _same(expected, [a for a in stored_actions if a.origin == OVERRIDE])


def _moved(
    bars: Sequence[PriceBar], stored: Mapping[date, Decimal]
) -> List[Tuple[date, Decimal, Decimal]]:
    moved = []
    for bar in bars:
        old = stored.get(bar.day)
        if old is not None and abs(bar.close - old) > GUARD * old:
            moved.append((bar.day, old, bar.close))
    return moved


def off_cent(bars: Sequence[PriceBar], currency: Optional[str]) -> List[PriceBar]:
    """Bars since decimal trading that close at a dollar or more off the
    half-cent grid: a split applied that never happened, or one missed."""
    if currency != "USD":
        return []
    return [
        b
        for b in bars
        if b.day >= DECIMAL_TRADING
        and b.close >= 1
        and (b.close * 200) != (b.close * 200).to_integral_value()
    ]


async def update_listing(
    store: PriceStore,
    provider: PriceProvider,
    listing: Listing,
    unlisted: Sequence[PriceAction] = (),
    *,
    full: bool = False,
    force: bool = False,
    today: Optional[date] = None,
) -> Outcome:
    """Fetch and store one listing's bars (see the module's docstring)."""
    today = today or datetime.now(timezone.utc).date()
    symbol = provider.symbol_for(listing.ticker)
    series = await store.series(listing.ticker_id)
    stored_actions = await store.actions(listing.ticker_id) if series else []
    overrides_changed = series is not None and _overrides_changed(
        stored_actions, unlisted
    )
    source_changed = series is not None and (
        series.source != provider.name or series.symbol != symbol
    )
    last = series.last_bar_date if series is not None else None
    whole = full or last is None or overrides_changed or source_changed
    start = None if whole or last is None else last - WINDOW
    outcome = Outcome(listing, OK, full=whole)
    if overrides_changed:
        outcome.warnings.append("price-splits.csv changed: history fetched again")

    history: History = await asyncio.to_thread(
        provider.history, symbol, start, today, unlisted
    )
    final = history.final_through
    bars = [b for b in history.bars if final is not None and b.day <= final]
    broken = [b for b in bars if not b.is_consistent]
    if broken:
        outcome.warnings.append(
            f"{len(broken)} bars left out, high and low not around open and "
            f"close (first {broken[0].day})"
        )
        bars = [b for b in bars if b.is_consistent]

    if series is not None and series.last_bar_date is not None and not bars:
        # A window over stored days that gives no final bar is a bad answer,
        # not an empty history: storing it would replace the actions of the
        # window (of the whole history, with ``since`` None) with its own.
        outcome.status = FAILED
        outcome.message = (
            f"the provider gave no final bar from {start or 'the first day'} "
            f"through {today}; nothing written"
        )
        await store.mark(
            listing.ticker_id,
            source=provider.name,
            symbol=symbol,
            status=FAILED,
            error=outcome.message,
        )
        return outcome

    if series is not None and bars:
        stored = await store.closes(listing.ticker_id, start, bars[-1].day)
        moved = [] if force or overrides_changed else _moved(bars, stored)
        if moved:
            day, old, new = moved[0]
            outcome.status = CONFLICT
            outcome.message = (
                f"{len(moved)} stored closes would move more than {GUARD:.1%}, "
                f"first {day}: {old} to {new}; FORCE=1 takes the provider's"
            )
            await store.mark(
                listing.ticker_id,
                source=provider.name,
                symbol=symbol,
                status=CONFLICT,
                error=outcome.message,
            )
            return outcome
        if whole:
            fetched = {b.day for b in bars}
            gone = [d for d in stored if d not in fetched]
            if gone:
                outcome.warnings.append(
                    f"{len(gone)} stored days the provider no longer lists "
                    f"(first {min(gone)}); they stay"
                )

    listed = [a for a in history.actions if a.kind == SPLIT]
    _, redundant = with_unlisted(listed, unlisted)
    for split in redundant:
        outcome.warnings.append(
            f"price-splits.csv: the provider lists the split of {split.ex_date} "
            "itself now; delete the row"
        )
    actions = list(history.actions)
    if whole:
        actions += [o for o in unlisted if o not in redundant]
    if whole and history.adjusted_closes:
        closes = [(b.day, b.close) for b in bars]
        apart = disagreements(closes, steps(closes, actions), history.adjusted_closes)
        if apart:
            day, ours, theirs = apart[0]
            outcome.warnings.append(
                f"{len(apart)} ex-dates where the provider's adjusted closes "
                f"step otherwise than its actions (first {day}: {ours:.6f}, "
                f"provider {theirs:.6f})"
            )
    odd = off_cent(bars, history.currency)
    if odd:
        outcome.warnings.append(
            f"{len(odd)} closes off the cent (first {odd[0].day}: {odd[0].close}): "
            "a split the provider applies without listing it?"
        )

    stored_now = await store.store(
        listing.ticker_id,
        source=provider.name,
        symbol=symbol,
        currency=history.currency,
        final_through=final,
        bars=bars,
        actions=actions,
        since=start,
    )
    outcome.inserted = stored_now.inserted
    outcome.updated = stored_now.updated
    outcome.actions = stored_now.actions
    outcome.first = stored_now.first_bar_date
    outcome.last = stored_now.last_bar_date
    outcome.final_through = final
    outcome.changed = stored_now.changed
    return outcome


async def update_listings(
    store: PriceStore,
    provider: PriceProvider,
    listings: Sequence[Listing],
    *,
    full: bool = False,
    force: bool = False,
    jobs: int = JOBS,
    today: Optional[date] = None,
    unlisted: Optional[Mapping[Tuple[int, str], Sequence[PriceAction]]] = None,
) -> List[Outcome]:
    """Update every listing, ``jobs`` at a time, in the order given. A
    listing that raises is marked ``failed`` and the others go on."""
    splits = unlisted_splits() if unlisted is None else unlisted
    gate = asyncio.Semaphore(max(1, jobs))

    async def one(listing: Listing) -> Outcome:
        async with gate:
            try:
                outcome = await update_listing(
                    store,
                    provider,
                    listing,
                    splits.get((listing.company_id, listing.ticker.upper()), ()),
                    full=full,
                    force=force,
                    today=today,
                )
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
                except Exception:  # noqa: BLE001 - the failure is reported anyway
                    logger.exception("%s: could not record the failure", listing.ticker)
                return Outcome(listing, FAILED, message=message)
            for warning in outcome.warnings:
                logger.warning("%s: %s", listing.ticker, warning)
            return outcome

    return list(await asyncio.gather(*(one(listing) for listing in listings)))


@dataclass(frozen=True)
class Probe:
    """What :func:`probe_listings` found on one exchange."""

    exchange: str
    #: The listing asked first: of those whose final day is the exchange's
    #: newest, the one asked longest ago.
    listing: Listing
    #: The exchange's newest final day stored before the run.
    stored: date
    #: The provider's final day for :attr:`listing`; None when it failed.
    found: Optional[date]
    #: The exchange's other up-to-date listings, asked only on :attr:`news`.
    waiting: Tuple[Listing, ...] = ()

    @property
    def news(self) -> bool:
        """The provider may have a final day the store lacks: it has one,
        or the probe failed and cannot tell."""
        return self.found is None or self.found > self.stored


async def probe_listings(
    store: PriceStore,
    provider: PriceProvider,
    listings: Sequence[Listing],
    *,
    force: bool = False,
    jobs: int = JOBS,
    today: Optional[date] = None,
    unlisted: Optional[Mapping[Tuple[int, str], Sequence[PriceAction]]] = None,
) -> Tuple[List[Outcome], List[Probe]]:
    """Update the listings a schedule's run needs to (``--probe``).

    Per exchange, one listing whose stored final day is the exchange's
    newest is updated first: of those, the one asked longest ago, so a
    listing that stops trading or lags its exchange holds the others back
    for one run at most. The exchange's other listings on that day are
    updated only where the provider's final day for it is newer, or where
    its update failed; otherwise they are left alone. A listing behind its
    exchange, never fetched, failed or in conflict is updated whatever the
    probe finds, so one bad run is caught up by the next, and so is one
    whose update fetches the whole history again (its provider, symbol or
    ``price-splits.csv`` rows are not the ones stored). Returns the
    outcomes in the order of ``listings`` and the probes.
    """
    splits = unlisted_splits() if unlisted is None else unlisted
    states = {
        listing.ticker_id: await store.series(listing.ticker_id) for listing in listings
    }
    exchanges: Dict[str, List[Listing]] = {}
    for listing in listings:
        exchanges.setdefault(listing.exchange, []).append(listing)

    async def refetched(listing: Listing, state: SeriesState) -> bool:
        if state.source != provider.name or state.symbol != provider.symbol_for(
            listing.ticker
        ):
            return True
        rows = splits.get((listing.company_id, listing.ticker.upper()), ())
        return _overrides_changed(await store.actions(listing.ticker_id), rows)

    due: List[Listing] = []
    asked: List[Probe] = []
    for exchange, group in exchanges.items():
        final: Dict[int, date] = {}
        checked: Dict[int, datetime] = {}
        for listing in group:
            state = states[listing.ticker_id]
            if state is None or state.status != OK or not state.final_through:
                continue
            if await refetched(listing, state):
                continue
            final[listing.ticker_id] = state.final_through
            checked[listing.ticker_id] = state.checked_at
        if not final:
            due += group
            continue
        newest = max(final.values())
        by_id = {x.ticker_id: x for x in group}
        # Asked longest ago first; a tie keeps the order of ``listings``.
        current = [
            by_id[t]
            for t in sorted(
                (t for t, day in final.items() if day == newest),
                key=checked.__getitem__,
            )
        ]
        due += [x for x in group if final.get(x.ticker_id) != newest]
        asked.append(Probe(exchange, current[0], newest, None, tuple(current[1:])))

    async def run(chosen: Sequence[Listing]) -> List[Outcome]:
        return await update_listings(
            store,
            provider,
            chosen,
            force=force,
            jobs=jobs,
            today=today,
            unlisted=splits,
        )

    first = await run([probe.listing for probe in asked])
    probes = []
    for probe, outcome in zip(asked, first):
        found = outcome.final_through if outcome.status == OK else None
        probes.append(replace(probe, found=found))
        if probes[-1].news:
            due += probe.waiting
    rest = await run(due)
    order = {listing.ticker_id: i for i, listing in enumerate(listings)}
    outcomes = sorted(first + rest, key=lambda o: order[o.listing.ticker_id])
    return outcomes, probes
