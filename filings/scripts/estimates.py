"""Keep the analyst consensus of every priced listing, day by day:
``make estimates-ingest``, ``estimates-backup`` and ``estimates-restore``
(docs/estimates.md).

    python -m filings.scripts.estimates ingest                     # every priced listing
    python -m filings.scripts.estimates ingest --tickers AAPL,TSM  # or --companies 1,19
    python -m filings.scripts.estimates backup backups/            # every raw row, by ticker
    python -m filings.scripts.estimates restore backups/estimates-20261226-221500.jsonl.gz

A consensus cannot be fetched again for a past day, so a run that finds
nothing new still extends the rows it saw, over a missed day too where the
consensus did not change. The responses go into the blob store
(``DOCUMENT_STORE``, default ``~/.edgar/_documents``). The refresh's
``estimates`` group then rebuilds the placed consensus of every company
whose estimates changed, and after a restore of every company the backup
names, so ``derived.consensus_estimates`` and the API read what is stored.

An ingest or a restore holds the estimates lock (``ESTIMATES_LOCK``) from
start to end. An ingest that finds it held stops with exit status 0, since
the next scheduled run catches up; a restore stops with 1.

Exit status: 0 when every listing was stored and refreshed, 1 when one
failed or did not refresh, or a restore could not load or refresh, 2 when
the arguments or the environment are wrong.
"""

from __future__ import annotations

import argparse
import asyncio
import gzip
import json
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, List, Optional, Sequence

from dotenv import load_dotenv

from filings.db import AsyncFilingsDatabase
from filings.db.estimates import OK, TABLE_ORDER, from_json, to_json
from filings.documents.store import BlobStore
from filings.market.estimates import provider as estimates_provider
from filings.market.estimates.ingest import JOBS, Outcome, update_listings
from filings.market.estimates.stages import ESTIMATES
from filings.market.prices.ingest import resolve_listings
from filings.refresh.pipeline import RefreshReport, refresh_companies

logger = logging.getLogger(__name__)

#: The first line of a backup.
FORMAT = "stonks-ai estimates backup"
VERSION = 1


class EstimatesError(Exception):
    """Wrong arguments or environment."""


def _csv(text: Optional[str]) -> List[str]:
    return [part.strip() for part in (text or "").split(",") if part.strip()]


def _companies(text: Optional[str]) -> List[int]:
    try:
        return [int(part) for part in _csv(text)]
    except ValueError as exc:
        raise EstimatesError(f"--companies takes company ids: {text}") from exc


def summary(outcomes: Sequence[Outcome]) -> str:
    """One line per listing: what was served and written."""
    header = (
        f"{'ticker':<8} {'company':>7} {'status':<7} {'as_of':<10} {'served':>6} "
        f"{'new':>5} {'seen':>5} {'redone':>6} {'actual':>6} {'next':<10} message"
    )
    lines = [header, "-" * len(header)]
    for o in outcomes:
        lines.append(
            f"{o.listing.ticker:<8} {o.listing.company_id:>7} {o.status:<7} "
            f"{str(o.as_of or ''):<10} {o.served:>6} {o.inserted:>5} "
            f"{o.extended:>5} {o.replaced:>6} {o.actuals:>6} "
            f"{str(o.next_earnings or ''):<10} {o.message or '; '.join(o.warnings)}"
        )
    new = sum(o.inserted + o.replaced for o in outcomes)
    bad = sum(o.status != OK for o in outcomes)
    lines.append(f"{len(outcomes)} listings, {new} snapshots written, {bad} failed")
    return "\n".join(lines)


async def ingest(
    *,
    database_url: str,
    tickers: Sequence[str],
    companies: Sequence[int],
    jobs: int,
    provider_name: Optional[str],
    payloads: Optional[Any] = None,
) -> int:
    """Store the listings' consensus. Returns the process exit code."""
    try:
        source = estimates_provider(provider_name)
    except ValueError as exc:
        raise EstimatesError(str(exc)) from exc
    database = AsyncFilingsDatabase(database_url)
    await database.initialize()
    try:
        async with database.estimates.run_lock() as held:
            if not held:
                logger.warning("another estimates run is going; this one stops")
                return 0
            listings, problems = await resolve_listings(
                database.prices, tickers=tickers, companies=companies
            )
            for problem in problems:
                logger.error("%s", problem)
            if not listings:
                raise EstimatesError("no priced listing matches")
            outcomes = await update_listings(
                database.estimates,
                source,
                listings,
                BlobStore() if payloads is None else payloads,
                jobs=jobs,
            )
            print(summary(outcomes), flush=True)
            report = await refresh_changed(outcomes, database_url, jobs)
            bad = problems or any(o.status != OK for o in outcomes)
            return 1 if bad or not report.ok else 0
    finally:
        await database.aclose()


async def refresh_changed(
    outcomes: Sequence[Outcome], database_url: str, jobs: int = JOBS
) -> RefreshReport:
    """Rebuild the placed consensus of the companies whose estimates
    changed."""
    return await refresh_estimates(
        [o.listing.company_id for o in outcomes if o.changed], database_url, jobs
    )


async def refresh_estimates(
    company_ids: Sequence[int], database_url: str, jobs: int = JOBS
) -> RefreshReport:
    """Run the ``estimates`` refresh group for these companies, each once."""
    companies = sorted(set(company_ids))
    if not companies:
        return RefreshReport()
    report = await refresh_companies(
        companies, database_url, stages=[ESTIMATES.name], jobs=jobs
    )
    for failure in report.failures:
        logger.error("%s", failure)
    print(
        f"{ESTIMATES.name} refreshed for {len(companies) - len(report.failures)} "
        f"of {len(companies)} companies",
        flush=True,
    )
    return report


async def backup(*, database_url: str, dest: Path) -> int:
    """Write every raw estimates row to a file in ``dest``."""
    database = AsyncFilingsDatabase(database_url)
    await database.initialize()
    try:
        if not await database.estimates.exists():
            print("no estimates tables in this database: nothing to back up")
            return 0
        tables = await database.estimates.dump()
    finally:
        await database.aclose()
    dest.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
    path = dest / f"estimates-{stamp}.jsonl.gz"
    partial = path.with_suffix(".partial")
    with gzip.open(partial, "wt", encoding="utf-8") as out:
        header: dict[str, Any] = {
            "format": FORMAT,
            "version": VERSION,
            "written_at": datetime.now(timezone.utc).isoformat(),
            "rows": {name: len(tables[name]) for name in TABLE_ORDER},
        }
        out.write(json.dumps(header) + "\n")
        for name in TABLE_ORDER:
            for row in tables[name]:
                out.write(json.dumps({"table": name, "row": to_json(row)}) + "\n")
    partial.replace(path)
    counts = ", ".join(f"{n} {name}" for name, n in header["rows"].items())
    print(f"wrote {path}: {counts}")
    print(
        f"Restore after the companies are ingested: make estimates-restore SRC={path}"
    )
    return 0


def read_backup(path: Path) -> dict[str, list[dict[str, Any]]]:
    """A backup's rows by table, typed for the store.

    Raises:
        EstimatesError: The file is no estimates backup, or a row count
            disagrees with its header.
    """
    tables: dict[str, list[dict[str, Any]]] = {name: [] for name in TABLE_ORDER}
    with gzip.open(path, "rt", encoding="utf-8") as lines:
        header = json.loads(next(lines, "{}") or "{}")
        if header.get("format") != FORMAT or header.get("version") != VERSION:
            raise EstimatesError(f"{path} is no estimates backup of version {VERSION}")
        for line in lines:
            entry = json.loads(line)
            if entry.get("table") not in tables:
                raise EstimatesError(f"{path}: unknown table {entry.get('table')!r}")
            tables[entry["table"]].append(from_json(entry["row"]))
    counts = {name: len(rows) for name, rows in tables.items()}
    if counts != header.get("rows"):
        raise EstimatesError(
            f"{path} is incomplete: {counts} rows, header {header.get('rows')}"
        )
    return tables


async def restore(*, database_url: str, src: Path) -> int:
    """Load a backup into the estimates tables, merging with what is stored,
    then rebuild the placed consensus of every company it names."""
    tables = read_backup(src)
    database = AsyncFilingsDatabase(database_url)
    await database.initialize()
    try:
        async with database.estimates.run_lock() as held:
            if not held:
                logger.error("an estimates run is going; restore after it")
                return 1
            try:
                gained = await database.estimates.load(tables)
            except LookupError as exc:
                logger.error("nothing restored: %s", exc)
                return 1
            print(
                "restored "
                + ", ".join(
                    f"{gained[name]} of {len(tables[name])} {name}"
                    for name in TABLE_ORDER
                ),
                flush=True,
            )
            report = await refresh_estimates(
                [row["company_id"] for rows in tables.values() for row in rows],
                database_url,
            )
            return 0 if report.ok else 1
    finally:
        await database.aclose()


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Keep analyst consensus estimates.")
    commands = parser.add_subparsers(dest="command", required=True)
    run = commands.add_parser("ingest", help="Store today's consensus")
    run.add_argument("--tickers", help="Comma-separated tickers, e.g. AAPL,TSM")
    run.add_argument("--companies", help="Comma-separated company ids, e.g. 1,19")
    run.add_argument(
        "--jobs", type=int, default=JOBS, help=f"Listings fetched at once ({JOBS})"
    )
    run.add_argument(
        "--provider",
        help="Estimates provider (default: ESTIMATES_PROVIDER, else yahoo)",
    )
    dump = commands.add_parser("backup", help="Write every raw row to a directory")
    dump.add_argument("dest", type=Path)
    load = commands.add_parser("restore", help="Load a backup, merging")
    load.add_argument("src", type=Path)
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
            raise EstimatesError("DATABASE_URL is not set (see env.example)")
        if args.command == "backup":
            return asyncio.run(backup(database_url=database_url, dest=args.dest))
        if args.command == "restore":
            return asyncio.run(restore(database_url=database_url, src=args.src))
        return asyncio.run(
            ingest(
                database_url=database_url,
                tickers=_csv(args.tickers),
                companies=_companies(args.companies),
                jobs=args.jobs,
                provider_name=args.provider,
            )
        )
    except EstimatesError as exc:
        logger.error("%s", exc)
        return 2


if __name__ == "__main__":
    sys.exit(main())
