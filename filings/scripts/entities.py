"""Store each company's registrants' profiles: ``make entities-ingest``.

For every registry number a company files under (``core.filing_entities``:
Alphabet's two CIKs, Broadcom's three), read EDGAR's submissions file
through edgartools (:mod:`filings.entities.submissions`) and store the
profile in ``core.registrants`` and every name it filed under in
``core.registrant_names``. The refresh's ``graph`` group then rebuilds
every company the run covers, whether its profile changed or not: a
rebuild that failed after its profile was stored is tried again, and so
is one that ``--no-refresh`` or a failed refresh of ``make ingest`` left
undone. The graph alone takes about a tenth of a second a company.
``make ingest`` stores the profiles of the companies it loads before its
own refresh.

    python -m filings.scripts.entities                  # every company
    python -m filings.scripts.entities --companies 1,9  # some
    python -m filings.scripts.entities --no-refresh     # store only

edgartools caches each file and keeps to EDGAR's request rate, so a run is
one request per filer the first time and none after while the cache holds.

Exit status: 0 when every profile is stored and refreshed, 1 when one
failed, 2 when the arguments or the environment are wrong.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from dataclasses import asdict
from datetime import date
from typing import Callable, Optional, Sequence

from dotenv import load_dotenv

from filings.db import AsyncFilingsDatabase
from filings.entities import submissions
from filings.entities.submissions import Registrant
from filings.graph.stages import GRAPH
from filings.refresh.pipeline import refresh_companies

logger = logging.getLogger(__name__)


class EntitiesError(Exception):
    """The arguments or the environment are wrong."""


async def store_registrants(
    database: AsyncFilingsDatabase,
    company_ids: Optional[Sequence[int]] = None,
    fetch: Callable[[int], Registrant] = submissions.fetch,
    today: Optional[date] = None,
) -> tuple[set[int], list[str]]:
    """Fetch and store the profile of every registry number of
    ``company_ids`` (every company's when None).

    Returns the companies whose stored profiles changed, and a message per
    registrant that failed; one failure never stops the others.
    """
    today = today or date.today()
    changed: set[int] = set()
    failures: list[str] = []
    for company_id, registry, number in await database.registrants.filers(company_ids):
        try:
            found = await asyncio.to_thread(fetch, int(number))
            profile = {k: v for k, v in asdict(found).items() if k != "names"}
            names = [asdict(n) for n in found.names]
            if await database.registrants.store(profile, names, today):
                changed.add(company_id)
                logger.info("Stored %s %s: %s", registry, number, found.name)
        except Exception as exc:  # noqa: BLE001 - reported, the run goes on
            logger.exception("Could not store %s %s", registry, number)
            failures.append(f"company {company_id}, {registry} {number}: {exc}")
    return changed, failures


async def ingest(
    database_url: str, companies: Optional[Sequence[int]], refresh: bool
) -> int:
    database = AsyncFilingsDatabase(database_url)
    await database.initialize()
    try:
        filers = await database.registrants.filers(companies)
        changed, failures = await store_registrants(database, companies)
    finally:
        await database.aclose()
    covered = sorted({company_id for company_id, _, _ in filers})
    print(f"registrants changed for {len(changed)} companies: {sorted(changed)}")
    for failure in failures:
        print(f"FAILED: {failure}")
    status = 1 if failures else 0
    if refresh and covered:
        # Every company covered, not only those whose profile changed, so a
        # graph left behind by a failed rebuild catches up on the next run.
        print(f"rebuilding the graph of {len(covered)} companies")
        report = await refresh_companies(covered, database_url, stages=[GRAPH.name])
        for refresh_failure in report.failures:
            print(f"FAILED: {refresh_failure}")
        status = status or (0 if report.ok else 1)
    return status


def _companies(value: Optional[str]) -> Optional[list[int]]:
    if not value:
        return None
    try:
        return [int(part) for part in value.split(",") if part.strip()]
    except ValueError as exc:
        raise EntitiesError(f"--companies takes ids, e.g. 1,9: {value}") from exc


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Store registrants' profiles.")
    parser.add_argument("--companies", help="Comma-separated company ids, e.g. 1,9")
    parser.add_argument(
        "--no-refresh",
        action="store_true",
        help="Store the profiles; do not refresh the graph group",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Entry point. Returns a process exit code."""
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    load_dotenv()
    try:
        args = _parse_args(argv)
        database_url = os.getenv("DATABASE_URL")
        if not database_url:
            raise EntitiesError("DATABASE_URL is not set (see env.example)")
        identity = os.getenv("EDGAR_IDENTITY")
        if not identity:
            raise EntitiesError("EDGAR_IDENTITY is not set (see AGENTS.md)")
        from edgar import set_identity

        set_identity(identity)
        return asyncio.run(
            ingest(database_url, _companies(args.companies), not args.no_refresh)
        )
    except EntitiesError as exc:
        logger.error("%s", exc)
        return 2


if __name__ == "__main__":
    sys.exit(main())
