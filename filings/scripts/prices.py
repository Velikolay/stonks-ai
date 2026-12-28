"""Store each priced listing's daily bars: ``make prices-ingest``.

A first run downloads every listing's whole history; later runs add the
days since and take the provider's corrections of the last ten. A run that
finds nothing new writes nothing, so a schedule can run it as often as it
likes (docs/market-data.md). The refresh's ``prices`` group then rebuilds
the derived prices of the companies whose bars or actions changed, and the
``ratios`` group those of the companies whose ratios read something that
moved (:func:`refresh_changed`).

    python -m filings.scripts.prices                       # every priced listing
    python -m filings.scripts.prices --tickers AAPL,NVDA   # or --companies 1,8
    python -m filings.scripts.prices --probe               # a schedule's run: one
                                                           # request per exchange
                                                           # until a new day is final
    python -m filings.scripts.prices --full                # whole histories again
    python -m filings.scripts.prices --force               # take the provider's
                                                           # version of a conflict

A run holds the prices lock (``PRICES_LOCK``) from start to end, so a
scheduled run that starts while another is still going stops: with exit
status 0 under ``--probe``, since the next run catches up, and 1 otherwise.

Exit status: 0 when every listing is stored and refreshed, 1 when one
failed, conflicts or did not refresh, 2 when the arguments or the
environment are wrong.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from decimal import Decimal
from typing import Collection, Dict, List, Mapping, Optional, Protocol, Sequence, Set

from dotenv import load_dotenv

from filings.db import AsyncFilingsDatabase
from filings.db.prices import OK
from filings.market.prices import provider as price_provider
from filings.market.prices.ingest import (
    JOBS,
    Listing,
    Outcome,
    Probe,
    probe_listings,
    resolve_listings,
    update_listings,
)
from filings.market.prices.listings import ordinary_per_unit
from filings.market.prices.provider import PriceProvider
from filings.market.prices.stages import PRICES
from filings.market.store import ListingRates, store_listing_rates
from filings.ratios.stages import RATIOS
from filings.refresh.pipeline import RefreshReport, refresh_companies

logger = logging.getLogger(__name__)


class RatioReads(Protocol):
    """What :func:`refresh_changed` needs of the store
    (:meth:`filings.db.prices.PriceOperationsAsync.ratio_reads`)."""

    async def ratio_reads(self, company_ids: Sequence[int]) -> Dict[int, str]: ...


class PricesError(Exception):
    """Wrong arguments or environment."""


def _csv(text: Optional[str]) -> List[str]:
    return [part.strip() for part in (text or "").split(",") if part.strip()]


def _companies(text: Optional[str]) -> List[int]:
    try:
        return [int(part) for part in _csv(text)]
    except ValueError as exc:
        raise PricesError(f"--companies takes company ids: {text}") from exc


def summary(outcomes: Sequence[Outcome]) -> str:
    """One line per listing: what was fetched and written."""
    header = (
        f"{'ticker':<8} {'company':>7} {'status':<9} {'fetch':<6} "
        f"{'new':>6} {'changed':>7} {'first':<10} {'last':<10} message"
    )
    lines = [header, "-" * len(header)]
    for o in outcomes:
        lines.append(
            f"{o.listing.ticker:<8} {o.listing.company_id:>7} {o.status:<9} "
            f"{'whole' if o.full else 'recent':<6} {o.inserted:>6} {o.updated:>7} "
            f"{str(o.first or ''):<10} {str(o.last or ''):<10} "
            f"{o.message or '; '.join(o.warnings)}"
        )
    written = sum(o.inserted + o.updated for o in outcomes)
    bad = sum(o.status != OK for o in outcomes)
    lines.append(
        f"{len(outcomes)} listings, {written} bars written, {bad} failed or in conflict"
    )
    return "\n".join(lines)


def probe_lines(probes: Sequence[Probe]) -> str:
    """What each exchange's probe found, and what it left alone."""
    lines = []
    for p in probes:
        head = f"probe {p.exchange}: {p.listing.ticker}"
        if p.found is None:
            lines.append(
                f"{head} failed; its {len(p.waiting)} other listings asked anyway"
            )
        elif p.news:
            lines.append(
                f"{head} is final through {p.found}, stored {p.stored}; "
                f"its {len(p.waiting)} other listings asked"
            )
        else:
            lines.append(
                f"{head} has no final day after {p.stored}; "
                f"{len(p.waiting)} listings not asked"
            )
    return "\n".join(lines)


async def ingest(
    *,
    database_url: str,
    tickers: Sequence[str],
    companies: Sequence[int],
    full: bool,
    force: bool,
    jobs: int,
    provider_name: Optional[str],
    probe: bool = False,
) -> int:
    """Update the listings asked for. Returns the process exit code."""
    if probe and full:
        raise PricesError("--probe and --full do not go together")
    try:
        source = price_provider(provider_name)
    except ValueError as exc:
        raise PricesError(str(exc)) from exc
    database = AsyncFilingsDatabase(database_url)
    await database.initialize()
    try:
        async with database.prices.run_lock() as held:
            if not held:
                logger.warning("another prices ingest is running; this run stops")
                return 0 if probe else 1
            return await _ingest(
                database,
                source,
                database_url=database_url,
                tickers=tickers,
                companies=companies,
                full=full,
                force=force,
                jobs=jobs,
                probe=probe,
            )
    finally:
        await database.aclose()


async def _ingest(
    database: AsyncFilingsDatabase,
    source: PriceProvider,
    *,
    database_url: str,
    tickers: Sequence[str],
    companies: Sequence[int],
    full: bool,
    force: bool,
    jobs: int,
    probe: bool,
) -> int:
    listings, problems = await resolve_listings(
        database.prices, tickers=tickers, companies=companies
    )
    for problem in problems:
        logger.error("%s", problem)
    if not listings:
        raise PricesError("no priced listing matches")
    # What the ratios read, before the run writes its bars and actions: a
    # hash taken after it would already hold the actions it stored, so a
    # provider's correction of a dividend's amount, which moves no derived
    # price, would move nothing.
    before = await database.prices.ratio_reads(
        sorted({listing.company_id for listing in listings})
    )
    if probe:
        outcomes, probes = await probe_listings(
            database.prices, source, listings, force=force, jobs=jobs
        )
        print(probe_lines(probes), flush=True)
    else:
        outcomes = await update_listings(
            database.prices, source, listings, full=full, force=force, jobs=jobs
        )
    print(summary(outcomes), flush=True)
    # The bars are stored: a failure below must not keep the run from
    # refreshing them, or the next run, which finds them stored, never does.
    inputs_failed = False
    try:
        others = await _store_listing_units(database, listings)
    except Exception:  # noqa: BLE001 - reported, and the refresh still runs
        logger.exception("the listings' shares per unit could not be stored")
        others, inputs_failed = set(), True
    # A probe that stored no bar asks no rate source: the schedule probes
    # every half hour, and the rates matter for the days a bar brings (the
    # next run that stores one tops them up, H.10's week included).
    rates = ListingRates(changed=set(), failed=set())
    if not probe or any(o.changed for o in outcomes):
        try:
            rates = await store_listing_rates(
                database,
                {listing.ticker_id: listing.company_id for listing in listings},
            )
        except Exception:  # noqa: BLE001 - reported, and the refresh still runs
            logger.exception("the daily exchange rates could not be stored")
            inputs_failed = True
    for currency in sorted(rates.failed):
        logger.error("%s: the daily exchange rates could not be read", currency)
    report = await refresh_changed(
        outcomes,
        database_url,
        jobs,
        database.prices,
        before=before,
        others=others | rates.changed,
    )
    bad = (
        problems
        or inputs_failed
        or rates.failed
        or any(o.status != OK for o in outcomes)
        or not report.ok
    )
    return 1 if bad else 0


async def _store_listing_units(
    database: AsyncFilingsDatabase, listings: Sequence[Listing]
) -> Set[int]:
    """Copy each listing's ``ordinary_per_unit`` from ``price-listings.csv``
    to its series row; returns the companies whose units changed."""
    units = ordinary_per_unit()
    changed = await database.prices.set_units(
        {
            listing.ticker_id: units.get(
                (listing.company_id, listing.ticker.upper()), Decimal(1)
            )
            for listing in listings
        }
    )
    return {listing.company_id for listing in listings if listing.ticker_id in changed}


async def refresh_changed(
    outcomes: Sequence[Outcome],
    database_url: str,
    jobs: int = JOBS,
    store: Optional[RatioReads] = None,
    *,
    before: Optional[Mapping[int, str]] = None,
    others: Collection[int] = (),
) -> RefreshReport:
    """Rebuild the derived prices of the companies whose prices changed,
    then the ratios of those whose ratios read something that moved.

    The ratios follow the prices (``Pipeline.follows``), but a day's new
    bar moves nothing they read unless it closes a fiscal period or comes
    with an action: the daily ratios read the bar in the query
    (docs/ratios.md, section 8). So the prices group runs alone, and the
    ratios run for a company whose :meth:`RatioReads.ratio_reads` hash it
    moved. ``before`` is that hash as it stood before the run wrote its
    bars and actions (else it is read now, which sees the raw actions
    already stored). Without a ``store`` the ratios follow every company
    refreshed. ``others`` are companies whose prices did not change but
    whose ratios may read something that did (a listing's units, the
    exchange rates of its currency): their ratios run where the hash
    moved.
    """
    companies = sorted({o.listing.company_id for o in outcomes if o.changed})
    candidates = sorted(
        set(companies) | set(others) if store is not None else companies
    )
    if not candidates:
        return RefreshReport()
    if before is None:
        before = await store.ratio_reads(candidates) if store is not None else {}
    report = RefreshReport()
    if companies:
        report = await refresh_companies(
            companies,
            database_url,
            stages=[PRICES.name],
            jobs=jobs,
            follow=store is None,
        )
    failed = {f.company_id for f in report.failures}
    for failure in report.failures:
        logger.error("%s", failure)
    print(
        f"{PRICES.name} refreshed for {len(companies) - len(failed)} "
        f"of {len(companies)} companies",
        flush=True,
    )
    if store is None:
        return report
    after = await store.ratio_reads(candidates)
    moved = [c for c in candidates if c not in failed and before.get(c) != after.get(c)]
    if moved:
        ratios = await refresh_companies(
            moved, database_url, stages=[RATIOS.name], jobs=jobs
        )
        for failure in ratios.failures:
            logger.error("%s", failure)
        report.extend(ratios)
    print(
        f"{RATIOS.name} refreshed for "
        f"{len(moved) - len({f.company_id for f in report.failures} & set(moved))} "
        f"of {len(moved)} companies whose prices they read moved",
        flush=True,
    )
    return report


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Store daily price bars.")
    parser.add_argument("--tickers", help="Comma-separated tickers, e.g. AAPL,NVDA")
    parser.add_argument("--companies", help="Comma-separated company ids, e.g. 1,8")
    parser.add_argument(
        "--probe",
        action="store_true",
        help="Ask one listing per exchange first, the rest only for a new final day",
    )
    parser.add_argument(
        "--full", action="store_true", help="Download every listing's whole history"
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Store the provider's bars where they move stored closes",
    )
    parser.add_argument(
        "--jobs",
        type=int,
        default=JOBS,
        help=f"Listings fetched at once (default: {JOBS})",
    )
    parser.add_argument(
        "--provider", help="Price provider (default: PRICE_PROVIDER, else yahoo)"
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Entry point. Returns a process exit code."""
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    load_dotenv()
    args = _parse_args(argv)
    try:
        database_url = os.getenv("DATABASE_URL")
        if not database_url:
            raise PricesError("DATABASE_URL is not set (see env.example)")
        return asyncio.run(
            ingest(
                database_url=database_url,
                tickers=_csv(args.tickers),
                companies=_companies(args.companies),
                full=args.full,
                force=args.force,
                jobs=args.jobs,
                provider_name=args.provider,
                probe=args.probe,
            )
        )
    except PricesError as exc:
        logger.error("%s", exc)
        return 2


if __name__ == "__main__":
    sys.exit(main())
