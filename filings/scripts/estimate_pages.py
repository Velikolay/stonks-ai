"""Read public pages for the agent tier: ``make estimates-pages`` and
``make estimates-due`` (docs/estimates.md, section 11).

The provider serves two fiscal years. The ``source-consensus-estimates``
skill reads the years past them, and a long-term growth rate, from public
pages into each company's ``manual-estimates.csv``. This is its reader:

    python -m filings.scripts.estimates due                      # what is due, and why
    python -m filings.scripts.estimates pages --tickers AAPL     # read the pages, print the rows
    python -m filings.scripts.estimates pages --tickers AAPL --write

For each listing it fetches WallStreetZen's forecast page and Finviz's
quote page (once a day: a page fetched today is read from
``logs/estimate-pages/<day>/``), places their figures on the company's
fiscal periods by the provider's consensus of the same day
(:mod:`filings.market.estimates.pages`), and prints what it found: each
figure with the provider's beside it, and why a figure was not read. It
proposes a row for every figure whose anchors agree: the anchors
themselves, which diagnostic ``22`` checks again later, the far years and
the rate. ``--write`` appends those rows to the company's CSV, each with
the next id of its block, leaving rows already there; the agent reads the
report first, and loads the file with ``make overrides-load``.

Without ``--tickers`` or ``--companies`` it reads the listings ``due``
lists.
"""

from __future__ import annotations

import csv
import logging
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, Sequence

import requests

from filings.core import override_files
from filings.db import AsyncFilingsDatabase
from filings.market.estimates import pages
from filings.market.estimates.pages import (
    ANCHOR,
    FAR,
    FINVIZ,
    RATE,
    WALLSTREETZEN,
    Consensus,
    Placed,
)
from filings.market.http import Client
from filings.market.prices.ingest import Listing, resolve_listings
from filings.models.estimates import MANUAL, QUARTER, YEAR
from filings.scripts.seed_overrides import MANUAL_ESTIMATES_CSV

logger = logging.getLogger(__name__)

#: Where the day's pages are kept, so a second run reads them again.
PAGES_DIR = Path("logs") / "estimate-pages"
#: Seconds between two requests.
INTERVAL = 5.0
HEADER = (
    "id",
    "company_id",
    "ticker",
    "as_of",
    "metric",
    "fiscal_year",
    "fiscal_quarter",
    "mean",
    "low",
    "high",
    "analysts",
    "currency",
    "source",
    "source_url",
    "quote",
    "note",
)
#: A row's key, as the loader checks it (``_KEYS``).
_KEY = ("ticker", "as_of", "metric", "fiscal_year", "fiscal_quarter", "source")


@dataclass
class Proposal:
    """What the pages of one listing gave."""

    listing: Listing
    urls: dict[str, str]
    placed: list[Placed] = field(default_factory=list)
    problems: list[str] = field(default_factory=list)
    #: The provider whose consensus the pages were checked against.
    provider: str = ""


def provider_consensus(rows: Iterable[dict[str, Any]]) -> tuple[list[Consensus], str]:
    """The provider's quarters and years of the day, as the API serves
    them, with the provider's name; manual rows are no anchor."""
    found, sources = [], set()
    for r in rows:
        if r["origin"] == MANUAL or r["period"] not in (QUARTER, YEAR):
            continue
        found.append(
            Consensus(
                r["metric"],
                r["fiscal_year"],
                r["fiscal_quarter"],
                Decimal(r["mean"]),
                r["currency"],
            )
        )
        sources.add(r["source"])
    return found, ", ".join(sorted(sources))


def fetch(get: Callable[[str], str], url: str, path: Path) -> str:
    """The page at ``url``: from ``path`` where it was fetched today."""
    if path.exists():
        return path.read_text(encoding="utf-8")
    text = get(url)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")
    return text


def read_listing(
    listing: Listing,
    consensus: Sequence[Consensus],
    provider: str,
    get: Callable[[str], str],
    day_dir: Path,
    next_quarter: Optional[tuple[int, int]] = None,
) -> Proposal:
    """Fetch and place one listing's pages; ``next_quarter`` is the quarter
    after the latest one reported, which Finviz's next quarter is."""
    urls = {
        WALLSTREETZEN: pages.wallstreetzen_url(listing.ticker, listing.exchange),
        FINVIZ: pages.finviz_url(listing.ticker),
    }
    proposal = Proposal(listing, urls, provider=provider)
    readers = {
        WALLSTREETZEN: (pages.read_wallstreetzen, pages.place_wallstreetzen),
        FINVIZ: (
            pages.read_finviz,
            lambda prints, consensus: pages.place_finviz(
                prints, consensus, next_quarter
            ),
        ),
    }
    for site, (read, place) in readers.items():
        path = day_dir / f"{site}-{listing.ticker.lower()}.html"
        try:
            text = pages.page_text(fetch(get, urls[site], path))
        except requests.RequestException as error:
            proposal.problems.append(f"{site}: the page did not answer ({error})")
            continue
        placed, problems = place(read(text), consensus)
        proposal.placed += placed
        proposal.problems += problems
    return proposal


def _figure(value: Optional[Decimal]) -> str:
    if value is None:
        return ""
    text = format(value.normalize(), "f")
    return text


def _anchors(proposal: Proposal, site: str, metric: str) -> str:
    """The anchors a site's figure of ``metric`` was checked by."""
    shown = [
        f"fiscal {p.fiscal_year}"
        + (f" Q{p.fiscal_quarter}" if p.fiscal_quarter else "")
        + f" {p.off:+.1%}"
        for p in proposal.placed
        if p.role == ANCHOR
        and p.printed.site == site
        and (p.printed.metric == metric or metric == "eps_growth_long_term")
        and p.off is not None
    ]
    return ", ".join(shown)


def _note(proposal: Proposal, placed: Placed) -> str:
    against = proposal.provider or "the provider"
    if placed.role == ANCHOR:
        return f"anchor: {against} {_figure(placed.provider)} ({placed.off:+.1%})"
    anchors = _anchors(proposal, placed.printed.site, placed.printed.metric)
    return f"anchors {anchors} against {against} of the same day"


def csv_rows(
    proposal: Proposal, day: date, taken: Iterable[int]
) -> list[dict[str, str]]:
    """The rows the placed figures make, each with the next id of the
    company's block after ``taken``."""
    ids = list(taken)
    rows = []
    order = {ANCHOR: 0, FAR: 1, RATE: 2}
    for placed in sorted(
        proposal.placed,
        key=lambda p: (
            p.printed.site,
            order[p.role],
            p.printed.metric,
            p.fiscal_year or 0,
            p.fiscal_quarter or 0,
        ),
    ):
        new_id = override_files.next_id(proposal.listing.company_id, ids)
        ids.append(new_id)
        printed = placed.printed
        rows.append(
            {
                "id": str(new_id),
                "company_id": str(proposal.listing.company_id),
                "ticker": proposal.listing.ticker,
                "as_of": day.isoformat(),
                "metric": printed.metric,
                "fiscal_year": (
                    "" if placed.fiscal_year is None else str(placed.fiscal_year)
                ),
                "fiscal_quarter": (
                    "" if placed.fiscal_quarter is None else str(placed.fiscal_quarter)
                ),
                "mean": _figure(printed.mean),
                "low": _figure(printed.low),
                "high": _figure(printed.high),
                "analysts": "",
                "currency": printed.currency or "",
                "source": printed.site,
                "source_url": proposal.urls[printed.site],
                "quote": printed.quote,
                "note": _note(proposal, placed),
            }
        )
    return rows


def _stored(path: Path) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with path.open(encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def append(path: Path, rows: Sequence[dict[str, str]]) -> int:
    """Append ``rows`` the file does not hold yet (by the loader's key),
    the file with its header where it is new; how many were written."""
    stored = _stored(path)
    keys = {tuple(r.get(k, "").upper() for k in _KEY) for r in stored}
    new = [r for r in rows if tuple(r[k].upper() for k in _KEY) not in keys]
    if not new:
        return 0
    path.parent.mkdir(parents=True, exist_ok=True)
    fresh = not path.exists()
    with path.open("a", encoding="utf-8", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=HEADER, lineterminator="\n")
        if fresh:
            writer.writeheader()
        writer.writerows(new)
    return len(new)


def report(proposal: Proposal) -> str:
    """What one listing's pages gave, for the agent to read."""
    listing = proposal.listing
    lines = [f"== {listing.ticker} (company {listing.company_id})"]
    for site, url in proposal.urls.items():
        lines.append(f"   {site}: {url}")
    for p in proposal.placed:
        period = (
            "next 5 years"
            if p.fiscal_year is None
            else f"fiscal {p.fiscal_year}"
            + (f" Q{p.fiscal_quarter}" if p.fiscal_quarter else "")
        )
        against = (
            f"  {proposal.provider} {_figure(p.provider)} ({p.off:+.2%})"
            if p.provider is not None and p.off is not None
            else ""
        )
        lines.append(
            f"   {p.role:6} {p.printed.site:13} {p.printed.metric:20} {period:17} "
            f"{_figure(p.printed.mean)}{against}"
        )
        lines.append(f"          quote: {p.printed.quote}")
    for problem in proposal.problems:
        lines.append(f"   not read: {problem}")
    return "\n".join(lines)


async def run(
    *,
    database_url: str,
    tickers: Sequence[str],
    companies: Sequence[int],
    write: bool,
    pages_dir: Path = PAGES_DIR,
    day: Optional[date] = None,
    get: Optional[Callable[[str], str]] = None,
) -> int:
    """Read the pages of the listings asked for (else the due ones);
    print what they gave, and append the rows with ``write``."""
    today = day or date.today()
    database = AsyncFilingsDatabase(database_url)
    await database.initialize()
    try:
        if not tickers and not companies:
            due = await database.estimates.due()
            tickers = [r["ticker"] for r in due]
            if not tickers:
                print("no listing is due")
                return 0
        listings, problems = await resolve_listings(
            database.prices, tickers=tickers or None, companies=companies or None
        )
        for problem in problems:
            logger.warning("%s", problem)
        client = Client(interval=INTERVAL, rounds=2)
        fetch_page = get or (lambda url: client.get_text([url]))
        written = 0
        for listing in listings:
            rows = await database.estimates.consensus(listing.ticker_id, today)
            consensus, provider = provider_consensus(rows)
            reported = await database.estimates.last_reported_quarter(
                listing.ticker_id, today
            )
            proposal = read_listing(
                listing,
                consensus,
                provider,
                fetch_page,
                pages_dir / today.isoformat(),
                pages.quarter_after(reported) if reported else None,
            )
            print(report(proposal))
            path = override_files.path(MANUAL_ESTIMATES_CSV, listing.company_id)
            taken = [int(r["id"]) for r in _stored(path) if r.get("id", "").isdigit()]
            proposed = csv_rows(proposal, today, taken)
            if not proposed:
                continue
            if write:
                count = append(path, proposed)
                written += count
                print(f"   wrote {count} rows to {path}")
            else:
                print(f"   rows for {path} (--write appends them):")
                writer = csv.DictWriter(
                    _Printer(), fieldnames=HEADER, lineterminator="\n"
                )
                for row in proposed:
                    writer.writerow(row)
        if write and written:
            print(
                "Next: make overrides-check COMPANY_IDS=..., make overrides-load "
                "COMPANY_IDS=..., make refresh COMPANY_IDS=... STAGES=estimates"
            )
        return 1 if problems else 0
    finally:
        await database.aclose()


class _Printer:
    """A file that prints each line, indented."""

    def write(self, text: str) -> int:
        print("   " + text.rstrip("\n"))
        return len(text)


async def due(*, database_url: str, companies: Sequence[int]) -> int:
    """Print the listings the agent tier should read pages for, and why."""
    database = AsyncFilingsDatabase(database_url)
    await database.initialize()
    try:
        rows = await database.estimates.due(companies)
    finally:
        await database.aclose()
    if not rows:
        print("no listing is due")
        return 0
    columns = (
        "company_id",
        "ticker",
        "reasons",
        "provider_years",
        "far_years",
        "has_long_term_rate",
        "last_read",
        "last_release",
    )
    widths = {c: max(len(c), *(len(str(r[c] or "")) for r in rows)) for c in columns}
    print("  ".join(c.ljust(widths[c]) for c in columns))
    for r in rows:
        print(
            "  ".join(
                str(r[c] if r[c] is not None else "").ljust(widths[c]) for c in columns
            )
        )
    print(
        f"{len(rows)} listings due: make estimates-pages TICKERS=... reads their "
        "pages (the source-consensus-estimates skill)"
    )
    return 0
