"""Store each priced listing's daily bars: ``make prices-ingest``.

A first run downloads every listing's whole history; later runs add the
days since and take the provider's corrections of the last ten. A run that
finds nothing new writes nothing, so a schedule can run it as often as it
likes (docs/market-data.md). The refresh's ``prices`` group then rebuilds
the derived prices of the companies whose bars or actions changed.

    python -m filings.scripts.prices                       # every priced listing
    python -m filings.scripts.prices --tickers AAPL,NVDA   # or --companies 1,8
    python -m filings.scripts.prices --full                # whole histories again
    python -m filings.scripts.prices --force               # take the provider's
                                                           # version of a conflict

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
from typing import List, Optional, Sequence

from dotenv import load_dotenv

from filings.db import AsyncFilingsDatabase
from filings.db.prices import OK
from filings.market.prices import provider as price_provider
from filings.market.prices.ingest import (
    JOBS,
    Outcome,
    resolve_listings,
    update_listings,
)
from filings.market.prices.stages import PRICES
from filings.refresh.pipeline import RefreshReport, refresh_companies

logger = logging.getLogger(__name__)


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


async def ingest(
    *,
    database_url: str,
    tickers: Sequence[str],
    companies: Sequence[int],
    full: bool,
    force: bool,
    jobs: int,
    provider_name: Optional[str],
) -> int:
    """Update the listings asked for. Returns the process exit code."""
    try:
        source = price_provider(provider_name)
    except ValueError as exc:
        raise PricesError(str(exc)) from exc
    database = AsyncFilingsDatabase(database_url)
    await database.initialize()
    try:
        listings, problems = await resolve_listings(
            database.prices, tickers=tickers, companies=companies
        )
        for problem in problems:
            logger.error("%s", problem)
        if not listings:
            raise PricesError("no priced listing matches")
        outcomes = await update_listings(
            database.prices, source, listings, full=full, force=force, jobs=jobs
        )
    finally:
        await database.aclose()
    print(summary(outcomes))
    report = await refresh_changed(outcomes, database_url, jobs)
    bad = problems or any(o.status != OK for o in outcomes) or not report.ok
    return 1 if bad else 0


async def refresh_changed(
    outcomes: Sequence[Outcome], database_url: str, jobs: int = JOBS
) -> RefreshReport:
    """Rebuild the derived prices of the companies whose prices changed."""
    companies = sorted({o.listing.company_id for o in outcomes if o.changed})
    if not companies:
        return RefreshReport()
    report = await refresh_companies(
        companies, database_url, stages=[PRICES.name], jobs=jobs
    )
    for failure in report.failures:
        logger.error("%s", failure)
    print(
        f"{PRICES.name} refreshed for {len(companies) - len(report.failures)} "
        f"of {len(companies)} companies"
    )
    return report


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Store daily price bars.")
    parser.add_argument("--tickers", help="Comma-separated tickers, e.g. AAPL,NVDA")
    parser.add_argument("--companies", help="Comma-separated company ids, e.g. 1,8")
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
            )
        )
    except PricesError as exc:
        logger.error("%s", exc)
        return 2


if __name__ == "__main__":
    sys.exit(main())
