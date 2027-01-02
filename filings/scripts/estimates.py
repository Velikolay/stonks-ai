"""Keep the analyst consensus of every priced listing, day by day:
``make estimates-ingest``, ``estimates-backup`` and ``estimates-restore``
(docs/estimates.md).

    python -m filings.scripts.estimates ingest                     # every priced listing
    python -m filings.scripts.estimates ingest --tickers AAPL,TSM  # or --companies 1,19
    python -m filings.scripts.estimates ingest --backfill --weeks 20 --tickers AAPL
    python -m filings.scripts.estimates reread --tickers AAPL      # stored archived pages, read again
    python -m filings.scripts.estimates import --tickers AAPL --dry-run  # the capture's files, section 18.7
    python -m filings.scripts.estimates backup backups/            # every raw row, by ticker
    python -m filings.scripts.estimates restore backups/estimates-20261226-221500.jsonl.gz
    python -m filings.scripts.estimates due                        # what the agent tier should read next
    python -m filings.scripts.estimates pages --tickers AAPL --write  # read public pages (section 11)

A consensus cannot be fetched again for a past day, so a run that finds
nothing new still extends the rows it saw, over a missed day too where the
consensus did not change. The responses go into the blob store
(``DOCUMENT_STORE``, default ``~/.edgar/_documents``). The refresh's
``estimates`` group then rebuilds the placed consensus of every company
whose estimates changed, and after a restore of every company the backup
names, so ``derived.consensus_estimates`` and the API read what is stored,
and the ``ratios`` group of each of them whose forward bases moved on a
closed period's close (:func:`refresh_estimates`).

``--backfill`` then reads what earlier days left (docs/estimates.md,
section 10): the provider's quarterly record, and the Internet Archive's
copies of its page, one a week, newest first, up to ``--weeks`` weeks a
listing, then the archive's copies of other sites' pages the same way
(stockanalysis.com, MarketWatch, Barron's, from 2024), each under its own
source. A week read before is not read again, so a run of hours can be
stopped and started again. ``--listings`` names a listing of the other
sites' copies saved before (``site_archive.load_listings``), for when the
archive refuses its index while still serving its copies: the backfill then
reads the copies that file names, and only those, asking the index nothing,
so the provider's record and its archived pages wait for a run without it. ``reread`` reads the copies stored again, from
the text their payloads kept, after a change to the parser: it adds the
periods a day's copy gives and its stored rows lack, and downloads nothing.

``import`` reads the capture's files (``make estimates-capture``, section
18.7) into the raw tables, as the live ingest would have stored each day
(:mod:`filings.market.estimates.capture_import`), then refreshes like an
ingest. Pull the bucket first (``make estimates-capture-pull``).

An ingest holds the estimates lock (``ESTIMATES_LOCK``) while it stores the
day's consensus and refreshes, and a backfill for each page it writes. An
ingest that finds it held waits up to 15 minutes, then stops with exit
status 0, since the next scheduled run catches up; a restore stops at once
with 1.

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
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Any, Dict, List, Optional, Protocol, Sequence

from dotenv import load_dotenv

from filings.db import AsyncFilingsDatabase
from filings.db.estimates import FAILED, LOCK_WAIT, OK, TABLE_ORDER, from_json, to_json
from filings.documents.store import BlobStore
from filings.market.estimates import archive as estimates_archive
from filings.market.estimates import capture, capture_import, membership
from filings.market.estimates import provider as estimates_provider
from filings.market.estimates import site_archive, site_archives, universe
from filings.market.estimates.capture_import import Imported
from filings.market.estimates.ingest import (
    JOBS,
    ArchiveProvider,
    Backfill,
    Outcome,
    backfill_archive,
    backfill_record,
    other_sites_refused,
    reread_archive,
    update_listings,
)
from filings.market.estimates.stages import ESTIMATES
from filings.market.estimates.symbols import FormerSymbol, former_symbols
from filings.market.prices.ingest import resolve_listings
from filings.ratios.stages import RATIOS
from filings.refresh.pipeline import RefreshReport, refresh_companies
from filings.scripts import estimate_pages

logger = logging.getLogger(__name__)


class RatioReads(Protocol):
    """What :func:`refresh_estimates` needs of the store
    (:meth:`filings.db.estimates.EstimateOperationsAsync.ratio_reads`)."""

    async def ratio_reads(self, company_ids: Sequence[int]) -> Dict[int, str]: ...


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


def backfill_summary(backfills: Sequence[Backfill]) -> str:
    """One line per listing: what its backfill read and wrote."""
    header = (
        f"{'ticker':<8} {'company':>7} {'source':<13} {'status':<7} {'reports':>7} "
        f"{'weeks':>5} {'pages':>5} {'read':>5} {'new':>5} {'seen':>5} message"
    )
    lines = [header, "-" * len(header)]
    for b in backfills:
        lines.append(
            f"{b.listing.ticker:<8} {b.listing.company_id:>7} {b.source:<13} "
            f"{b.status:<7} {b.reports:>7} {b.weeks:>5} {b.pages:>5} {b.read:>5} "
            f"{b.snapshots:>5} {b.extended:>5} {b.message or '; '.join(b.warnings[:3])}"
        )
    return "\n".join(lines)


def import_summary(outcomes: Sequence[Imported], dry_run: bool = False) -> str:
    """One line per listing: the captured days read and what they wrote."""
    header = (
        f"{'ticker':<8} {'company':>7} {'status':<7} {'days':>5} {'had':>5} "
        f"{'first':<10} {'last':<10} {'new':>5} {'seen':>5} {'redone':>6} "
        f"{'actual':>6} {'record':>6} {'report':>6} message"
    )
    lines = [header, "-" * len(header)]
    for o in outcomes:
        lines.append(
            f"{o.listing.ticker:<8} {o.listing.company_id:>7} {o.status:<7} "
            f"{o.days:>5} {o.skipped:>5} {str(o.first or ''):<10} "
            f"{str(o.last or ''):<10} {o.inserted:>5} {o.extended:>5} "
            f"{o.replaced:>6} {o.actuals:>6} {o.records:>6} {o.reports:>6} "
            f"{o.message or '; '.join(o.warnings[:3])}"
        )
    new = sum(o.inserted + o.replaced for o in outcomes)
    bad = sum(o.status != OK for o in outcomes)
    lines.append(
        f"{len(outcomes)} listings, {new} snapshots "
        f"{'to write (dry run: nothing written)' if dry_run else 'written'}, "
        f"{bad} failed"
    )
    return "\n".join(lines)


async def import_capture(
    *,
    database_url: str,
    tickers: Sequence[str],
    companies: Sequence[int],
    root: Path,
    start: Optional[date] = None,
    end: Optional[date] = None,
    dry_run: bool = False,
    jobs: int = JOBS,
    payloads: Optional[Any] = None,
    seed_path: Path = universe.SEED_PATH,
) -> int:
    """Import the listings' captured days from ``root`` (section 18.7), then
    refresh the companies it changed. Returns the process exit code."""
    if not (root / "yahoo").is_dir():
        raise EstimatesError(
            f"{root} holds no capture: make estimates-capture-pull fetches the "
            "bucket's, or set ESTIMATES_CAPTURE_DIR"
        )
    blobs = BlobStore() if payloads is None else payloads
    database = AsyncFilingsDatabase(database_url)
    await database.initialize()
    try:
        listings, problems = await resolve_listings(
            database.prices, tickers=tickers, companies=companies
        )
        for problem in problems:
            logger.error("%s", problem)
        if not listings:
            raise EstimatesError("no priced listing matches")
        ciks = await database.estimates.ciks([x.company_id for x in listings])
        rows = membership.every_row(root) + (
            universe.read(seed_path) if seed_path.exists() else []
        )
        symbols = {
            x.company_id: capture_import.symbols_of(rows, ciks.get(x.company_id, ()))
            for x in listings
        }
        wanted = set().union(*symbols.values())
        summaries = capture_import.captured(
            root, capture.QUOTE_SUMMARY, wanted, start, end
        )
        records = capture_import.captured(root, capture.RECORD, wanted, start, end)
        outcomes = []
        for listing in listings:
            mine = ciks.get(listing.company_id, set())
            outcome = Imported(listing)
            try:
                if not mine:
                    outcome.message = "no CIK of the company in core.filing_entities"
                elif not symbols[listing.company_id]:
                    outcome.message = "never asked by the capture"
                else:
                    outcome = await capture_import.import_listing(
                        database.estimates,
                        listing,
                        capture_import.of_company(summaries, mine),
                        capture_import.of_company(records, mine),
                        blobs,
                        dry_run=dry_run,
                    )
            except Exception as exc:  # noqa: BLE001 - kept to its listing
                logger.exception("%s: the import failed", listing.ticker)
                outcome.status = FAILED
                outcome.message = f"{type(exc).__name__}: {exc}"
            outcomes.append(outcome)
        print(import_summary(outcomes, dry_run), flush=True)
        if dry_run:
            return 1 if problems or any(o.status != OK for o in outcomes) else 0
        report = await refresh_estimates(
            [o.listing.company_id for o in outcomes if o.changed],
            database_url,
            jobs,
            database.estimates,
        )
        bad = bool(problems) or any(o.status != OK for o in outcomes) or not report.ok
        return 1 if bad else 0
    finally:
        await database.aclose()


async def ingest(
    *,
    database_url: str,
    tickers: Sequence[str],
    companies: Sequence[int],
    jobs: int,
    provider_name: Optional[str],
    payloads: Optional[Any] = None,
    backfill: bool = False,
    weeks: Optional[int] = None,
    archive: Optional[ArchiveProvider] = None,
    sites: Optional[Sequence[ArchiveProvider]] = None,
    saved: Optional[site_archive.Listings] = None,
) -> int:
    """Store the listings' consensus, and with ``backfill`` what earlier
    days left: the provider's record and archived pages, then other sites'
    (``sites``, every site's by default). With ``saved``, a listing of the
    other sites' copies saved before, only those copies are read, and
    nothing asks the archive's index. Returns the process exit code."""
    try:
        source = estimates_provider(provider_name)
    except ValueError as exc:
        raise EstimatesError(str(exc)) from exc
    blobs = BlobStore() if payloads is None else payloads
    database = AsyncFilingsDatabase(database_url)
    await database.initialize()
    try:
        async with database.estimates.run_lock(wait=LOCK_WAIT) as held:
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
                database.estimates, source, listings, blobs, jobs=jobs
            )
            print(summary(outcomes), flush=True)
            report = await refresh_changed(
                outcomes, database_url, jobs, database.estimates
            )
            bad = (
                bool(problems) or any(o.status != OK for o in outcomes) or not report.ok
            )
        if backfill:
            others: list[ArchiveProvider] = (
                list(site_archives(listings=saved)) if sites is None else list(sites)
            )
            backfills = []
            if saved is not None:
                for listing in listings:
                    backfills.extend(
                        await _other_sites(
                            database.estimates, source, others, listing, blobs, weeks
                        )
                    )
            else:
                pages = (
                    archive if archive is not None else estimates_archive(source.name)
                )
                formers = former_symbols()
                for listing in listings:
                    backfills.extend(
                        await _backfill(
                            database.estimates,
                            source,
                            pages,
                            listing,
                            blobs,
                            weeks,
                            formers.get(
                                (listing.company_id, listing.ticker.upper()), []
                            ),
                            others,
                        )
                    )
            print(backfill_summary(backfills), flush=True)
            report = await refresh_estimates(
                [b.listing.company_id for b in backfills if b.changed],
                database_url,
                jobs,
                database.estimates,
            )
            bad = bad or any(b.status != OK for b in backfills) or not report.ok
        return 1 if bad else 0
    finally:
        await database.aclose()


async def _backfill(
    store: Any,
    source: Any,
    archive: Optional[ArchiveProvider],
    listing: Any,
    payloads: Any,
    weeks: Optional[int],
    formers: Sequence[FormerSymbol] = (),
    sites: Sequence[ArchiveProvider] = (),
) -> list[Backfill]:
    """One listing's backfill, one outcome per source read; a failure is
    kept to its listing and source."""
    outcome = Backfill(listing, source=source.name)
    try:
        if hasattr(source, "record"):
            await backfill_record(store, source, listing, payloads, outcome)
        if archive is not None:
            await backfill_archive(
                store,
                archive,
                listing,
                source.symbol_for(listing.ticker),
                payloads,
                outcome,
                weeks=weeks,
                formers=formers,
            )
    except Exception as exc:  # noqa: BLE001 - kept to its listing
        logger.exception("%s: backfill failed", listing.ticker)
        outcome.status = FAILED
        outcome.message = f"{type(exc).__name__}: {exc}"
    return [
        outcome,
        *await _other_sites(store, source, sites, listing, payloads, weeks),
    ]


async def _other_sites(
    store: Any,
    source: Any,
    sites: Sequence[ArchiveProvider],
    listing: Any,
    payloads: Any,
    weeks: Optional[int] = None,
    reread: bool = False,
) -> list[Backfill]:
    """Other sites' archived pages of one listing, downloaded or, with
    ``reread``, read again from their payloads, each site's failure kept to
    it. A listing :func:`other_sites_refused` refuses is not read."""
    if not sites:
        return []
    live = await store.snapshots(listing.ticker_id, source.name)
    refused = other_sites_refused(live)
    outcomes = []
    for site in sites:
        outcome = Backfill(listing, source=site.name)
        outcomes.append(outcome)
        if refused:
            outcome.message = f"not read: {refused}"
            continue
        try:
            if reread:
                await reread_archive(
                    store, site, listing, listing.ticker, payloads, outcome, live=live
                )
            else:
                await backfill_archive(
                    store,
                    site,
                    listing,
                    listing.ticker,
                    payloads,
                    outcome,
                    weeks=weeks,
                    live=live,
                )
        except Exception as exc:  # noqa: BLE001 - kept to its site
            logger.exception("%s: %s's pages failed", listing.ticker, site.name)
            outcome.status = FAILED
            outcome.message = f"{type(exc).__name__}: {exc}"
    return outcomes


async def reread(
    *,
    database_url: str,
    tickers: Sequence[str],
    companies: Sequence[int],
    jobs: int = JOBS,
    provider_name: Optional[str] = None,
    payloads: Optional[Any] = None,
    archive: Optional[ArchiveProvider] = None,
    sites: Optional[Sequence[ArchiveProvider]] = None,
) -> int:
    """Read every archived copy the listings stored again, with the parser
    as it is now, the provider's and other sites', and refresh the
    companies it added rows for. Nothing is downloaded. Returns the process
    exit code."""
    try:
        source = estimates_provider(provider_name)
    except ValueError as exc:
        raise EstimatesError(str(exc)) from exc
    pages = archive if archive is not None else estimates_archive(source.name)
    if pages is None:
        raise EstimatesError(f"{source.name} keeps no archived pages to read")
    blobs = BlobStore() if payloads is None else payloads
    database = AsyncFilingsDatabase(database_url)
    await database.initialize()
    try:
        listings, problems = await resolve_listings(
            database.prices, tickers=tickers, companies=companies
        )
        for problem in problems:
            logger.error("%s", problem)
        if not listings:
            raise EstimatesError("no priced listing matches")
        outcomes = []
        formers = former_symbols()
        others: list[ArchiveProvider] = (
            list(site_archives()) if sites is None else list(sites)
        )
        for listing in listings:
            outcome = Backfill(listing, source=source.name)
            try:
                await reread_archive(
                    database.estimates,
                    pages,
                    listing,
                    source.symbol_for(listing.ticker),
                    blobs,
                    outcome,
                    formers=formers.get(
                        (listing.company_id, listing.ticker.upper()), []
                    ),
                )
            except Exception as exc:  # noqa: BLE001 - kept to its listing
                logger.exception("%s: reading again failed", listing.ticker)
                outcome.status = FAILED
                outcome.message = f"{type(exc).__name__}: {exc}"
            outcomes.append(outcome)
            outcomes.extend(
                await _other_sites(
                    database.estimates, source, others, listing, blobs, reread=True
                )
            )
        print(backfill_summary(outcomes), flush=True)
        report = await refresh_estimates(
            [o.listing.company_id for o in outcomes if o.changed],
            database_url,
            jobs,
            database.estimates,
        )
        bad = bool(problems) or any(o.status != OK for o in outcomes) or not report.ok
        return 1 if bad else 0
    finally:
        await database.aclose()


async def refresh_changed(
    outcomes: Sequence[Outcome],
    database_url: str,
    jobs: int = JOBS,
    store: Optional[RatioReads] = None,
) -> RefreshReport:
    """Rebuild the placed consensus of the companies whose estimates
    changed, then the ratios of those whose ratios read something that
    moved (:func:`refresh_estimates`)."""
    return await refresh_estimates(
        [o.listing.company_id for o in outcomes if o.changed],
        database_url,
        jobs,
        store,
    )


async def refresh_estimates(
    company_ids: Sequence[int],
    database_url: str,
    jobs: int = JOBS,
    store: Optional[RatioReads] = None,
) -> RefreshReport:
    """Run the ``estimates`` refresh group for these companies, each once,
    then the ratios of those whose forward bases moved.

    The ratios follow the estimates (``Pipeline.follows``), but the ratio
    inputs read a forward base only on a closed period's close day
    (docs/ratios.md, section 8), so a day's new consensus moves none of
    them. The estimates group runs alone, and the ratios run for a
    company whose :meth:`RatioReads.ratio_reads` hash it moved. Without a
    ``store`` the ratios follow every company refreshed.
    """
    companies = sorted(set(company_ids))
    if not companies:
        return RefreshReport()
    before = await store.ratio_reads(companies) if store is not None else {}
    report = await refresh_companies(
        companies,
        database_url,
        stages=[ESTIMATES.name],
        jobs=jobs,
        follow=store is None,
    )
    failed = {f.company_id for f in report.failures}
    for failure in report.failures:
        logger.error("%s", failure)
    print(
        f"{ESTIMATES.name} refreshed for {len(companies) - len(failed)} "
        f"of {len(companies)} companies",
        flush=True,
    )
    if store is None:
        return report
    after = await store.ratio_reads(companies)
    moved = [c for c in companies if c not in failed and before.get(c) != after.get(c)]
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
        f"of {len(moved)} companies whose forward bases they read moved",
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
    # A backup written before a table existed names none of its rows.
    listed = header.get("rows") or {}
    expected = {name: listed.get(name, 0) for name in TABLE_ORDER}
    if counts != expected or set(listed) - set(TABLE_ORDER):
        raise EstimatesError(f"{path} is incomplete: {counts} rows, header {listed}")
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
                    f"{gained.get(name, 0)} of {len(tables.get(name, ()))} {name}"
                    for name in TABLE_ORDER
                ),
                flush=True,
            )
            report = await refresh_estimates(
                [row["company_id"] for rows in tables.values() for row in rows],
                database_url,
                store=database.estimates,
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
    run.add_argument(
        "--backfill",
        action="store_true",
        help="Also read the provider's quarterly record and its archived pages",
    )
    run.add_argument(
        "--weeks",
        type=int,
        help="With --backfill: at most this many archived weeks a listing",
    )
    run.add_argument(
        "--listings",
        type=Path,
        help="With --backfill: read only the other sites' copies this saved "
        "listing names, asking the archive's index nothing",
    )
    again = commands.add_parser(
        "reread", help="Read the stored archived pages again with today's parser"
    )
    again.add_argument("--tickers", help="Comma-separated tickers, e.g. AAPL,TSM")
    again.add_argument("--companies", help="Comma-separated company ids, e.g. 1,19")
    bring = commands.add_parser(
        "import", help="Store the capture's files as the ingest would have"
    )
    bring.add_argument("--tickers", help="Comma-separated tickers, e.g. AAPL,TSM")
    bring.add_argument("--companies", help="Comma-separated company ids, e.g. 1,19")
    bring.add_argument(
        "--from", dest="start", type=date.fromisoformat, help="First day, YYYY-MM-DD"
    )
    bring.add_argument(
        "--to", dest="end", type=date.fromisoformat, help="Last day, YYYY-MM-DD"
    )
    bring.add_argument(
        "--dry-run", action="store_true", help="Count what it would write; write none"
    )
    bring.add_argument(
        "--root",
        type=Path,
        help="The capture's root (default: ESTIMATES_CAPTURE_DIR, else ~/.edgar/_capture)",
    )
    dump = commands.add_parser("backup", help="Write every raw row to a directory")
    dump.add_argument("dest", type=Path)
    load = commands.add_parser("restore", help="Load a backup, merging")
    load.add_argument("src", type=Path)
    due = commands.add_parser(
        "due", help="List the listings the agent tier should read"
    )
    due.add_argument("--companies", help="Comma-separated company ids")
    read = commands.add_parser(
        "pages", help="Read the public pages the agent tier records far years from"
    )
    read.add_argument(
        "--tickers", help="Comma-separated tickers (default: the due ones)"
    )
    read.add_argument("--companies", help="Comma-separated company ids")
    read.add_argument(
        "--write",
        action="store_true",
        help="Append the proposed rows to each company's manual-estimates.csv",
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
            raise EstimatesError("DATABASE_URL is not set (see env.example)")
        if args.command == "backup":
            return asyncio.run(backup(database_url=database_url, dest=args.dest))
        if args.command == "restore":
            return asyncio.run(restore(database_url=database_url, src=args.src))
        if args.command == "import":
            return asyncio.run(
                import_capture(
                    database_url=database_url,
                    tickers=_csv(args.tickers),
                    companies=_companies(args.companies),
                    root=args.root or capture.default_root(),
                    start=args.start,
                    end=args.end,
                    dry_run=args.dry_run,
                )
            )
        if args.command == "reread":
            return asyncio.run(
                reread(
                    database_url=database_url,
                    tickers=_csv(args.tickers),
                    companies=_companies(args.companies),
                )
            )
        if args.command == "due":
            return asyncio.run(
                estimate_pages.due(
                    database_url=database_url, companies=_companies(args.companies)
                )
            )
        if args.command == "pages":
            return asyncio.run(
                estimate_pages.run(
                    database_url=database_url,
                    tickers=_csv(args.tickers),
                    companies=_companies(args.companies),
                    write=args.write,
                )
            )
        saved = None
        if args.listings is not None:
            if not args.backfill:
                raise EstimatesError("--listings is read by a backfill: add --backfill")
            try:
                saved = site_archive.load_listings(args.listings)
            except ValueError as exc:
                raise EstimatesError(str(exc)) from exc
        return asyncio.run(
            ingest(
                database_url=database_url,
                tickers=_csv(args.tickers),
                companies=_companies(args.companies),
                jobs=args.jobs,
                provider_name=args.provider,
                backfill=args.backfill,
                weeks=args.weeks,
                saved=saved,
            )
        )
    except EstimatesError as exc:
        logger.error("%s", exc)
        return 2


if __name__ == "__main__":
    sys.exit(main())
