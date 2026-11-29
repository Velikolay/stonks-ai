"""Fetch untagged source documents and extract their tables.

Usage:
    python -m filings.scripts.documents ingest --companies 6,7,8 [--sources edgar,mdna,xbrl,ir]
    python -m filings.scripts.documents extract --companies 6,7,8 [--force]

``ingest`` stores each earnings exhibit (``edgar``), each 10-Q and 10-K's MD&A
section (``mdna``), each filing's tagged facts outside the statements
(``xbrl``) and each IR document (``ir``) once: bytes in the blob store, a row
in ``source_documents``. A document already stored is
skipped before anything is downloaded, so re-running is cheap and picks up
only what is new. ``extract`` parses the tables of every stored HTML or XLSX
document whose extraction is missing or older than the parser, replacing its
``document_facts`` rows. Then ``make refresh STAGES=kpi`` maps them to KPIs.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from datetime import date, timedelta
from typing import Any, Optional, Sequence

import asyncpg
from dotenv import load_dotenv

from filings.documents import edgar, ir, mdna, xbrl_facts
from filings.documents.extract import document_facts
from filings.documents.store import BlobStore
from filings.documents.text import document_text, is_image_only
from filings.parsers.doc_tables import PARSER_VERSION
from filings.refresh.io import db
from filings.refresh.io.schemas import DOCUMENT_FACTS

logger = logging.getLogger(__name__)

#: An IR report's documents are dated by the earnings 8-K filed this soon
#: after its period; IR feeds rarely date a document themselves.
EARNINGS_WITHIN_DAYS = 100

_INSERT = """
INSERT INTO source_documents (company_id, source, accession, url, form_type, items,
    exhibit_type, document_type, title, published_date, fiscal_year, fiscal_quarter,
    content_type, sha256, size, is_image_only)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
ON CONFLICT (company_id, url) DO NOTHING
"""


async def _company_ciks(conn: asyncpg.Connection, company_id: int) -> list[int]:
    rows = await conn.fetch(
        "SELECT number FROM filing_entities WHERE company_id = $1 "
        "AND registry = 'SEC' ORDER BY id",
        company_id,
    )
    return [int(r["number"]) for r in rows]


async def ingest_edgar(
    conn: asyncpg.Connection, company_id: int, store: BlobStore
) -> int:
    known = {
        r["accession"]
        for r in await conn.fetch(
            "SELECT DISTINCT accession FROM source_documents "
            "WHERE company_id = $1 AND accession IS NOT NULL "
            "AND document_type NOT IN ('mdna', 'xbrl')",
            company_id,
        )
    }
    ciks = await _company_ciks(conn, company_id)
    stored = 0
    for ref in await asyncio.to_thread(lambda: list(edgar.discover(ciks, known))):
        try:
            data = await asyncio.to_thread(edgar.download, ref.url)
        except Exception:  # noqa: BLE001 - one document failing must not stop the run
            logger.warning("Download of %s failed", ref.url, exc_info=True)
            continue
        sha = store.put(data)
        await conn.execute(
            _INSERT,
            company_id,
            "edgar",
            ref.filing.accession,
            ref.url,
            ref.filing.form,
            ref.filing.items or None,
            ref.exhibit_type,
            ref.document_type,
            ref.description or None,
            ref.filing.filing_date,
            None,
            None,
            ref.content_type,
            sha,
            len(data),
            is_image_only(data, ref.content_type),
        )
        stored += 1
    return stored


async def _periodic_filings(
    conn: asyncpg.Connection, company_id: int
) -> dict[str, asyncpg.Record]:
    """The company's own 10-Qs and 10-Ks by accession, as the XBRL ingest
    attached them (an earlier CIK only up to this company's first period)."""
    rows = await conn.fetch(
        "SELECT number, fiscal_year, fiscal_quarter FROM filings "
        "WHERE company_id = $1 AND registry = 'SEC' AND NOT is_shell",
        company_id,
    )
    return {r["number"]: r for r in rows}


async def _stored_accessions(
    conn: asyncpg.Connection, company_id: int, document_type: str
) -> set[str]:
    rows = await conn.fetch(
        "SELECT accession FROM source_documents WHERE company_id = $1 "
        "AND document_type = $2 AND accession IS NOT NULL",
        company_id,
        document_type,
    )
    return {r["accession"] for r in rows}


async def ingest_mdna(
    conn: asyncpg.Connection, company_id: int, store: BlobStore
) -> int:
    """The MD&A section of each 10-Q and 10-K not stored yet."""
    own = await _periodic_filings(conn, company_id)
    known = await _stored_accessions(conn, company_id, "mdna")
    ciks = await _company_ciks(conn, company_id)
    listed = await asyncio.to_thread(lambda: list(mdna.discover(ciks, known)))
    stored = 0
    for doc in listed:
        filing = own.get(doc.accession)
        if filing is None:
            continue
        try:
            data = await asyncio.to_thread(edgar.download, doc.url)
        except Exception:  # noqa: BLE001 - one document failing must not stop the run
            logger.warning("Download of %s failed", doc.url, exc_info=True)
            continue
        section = await asyncio.to_thread(mdna.section_html, data, doc.form)
        if section is None:
            logger.warning("No MD&A section found in %s", doc.url)
            continue
        sha = store.put(section)
        await conn.execute(
            _INSERT,
            company_id,
            "edgar",
            doc.accession,
            doc.url,
            doc.form,
            None,
            None,
            "mdna",
            "Management's discussion and analysis",
            doc.filing_date,
            filing["fiscal_year"],
            filing["fiscal_quarter"],
            "html",
            sha,
            len(section),
            False,
        )
        stored += 1
    return stored


async def ingest_xbrl(
    conn: asyncpg.Connection, company_id: int, store: BlobStore
) -> int:
    """Each 10-Q and 10-K's tagged facts, from EDGAR's company facts."""
    own = await _periodic_filings(conn, company_id)
    known = await _stored_accessions(conn, company_id, "xbrl")
    ciks = await _company_ciks(conn, company_id)
    listed = await asyncio.to_thread(lambda: list(xbrl_facts.discover(ciks, known)))
    stored = 0
    for filing_facts in listed:
        filing = own.get(filing_facts.accession)
        if filing is None:
            continue
        data = filing_facts.to_bytes()
        sha = store.put(data)
        await conn.execute(
            _INSERT,
            company_id,
            "edgar",
            filing_facts.accession,
            filing_facts.url,
            filing_facts.form,
            None,
            None,
            "xbrl",
            "Tagged facts",
            filing_facts.filed,
            filing["fiscal_year"],
            filing["fiscal_quarter"],
            "json",
            sha,
            len(data),
            False,
        )
        stored += 1
    return stored


async def _earnings_dates(conn: asyncpg.Connection, company_id: int) -> list[date]:
    # Any exhibit of an earnings filing: Netflix furnishes a letter, Tesla a
    # deck, where others furnish a release.
    rows = await conn.fetch(
        "SELECT DISTINCT published_date FROM source_documents WHERE company_id = $1 "
        "AND source = 'edgar' AND form_type LIKE '8-K%' ORDER BY 1",
        company_id,
    )
    return [r["published_date"] for r in rows]


def published_date(
    report_date: Optional[date],
    earnings: list[date],
    period_end: Optional[date] = None,
) -> date:
    """The earnings date an IR report's documents came out on.

    The first earnings release filed within 100 days after the report's
    period; the report date itself when none is (or no date at all: today).
    The period is the end of the report's fiscal quarter when the company's
    filings know it, else the feed's report date: a site that re-uploads a
    quarter's files dates the whole report by the re-upload (Netflix's
    third-quarter 2018 letter and transcript, dated January 3, 2019).
    """
    start = period_end or report_date
    if start is None:
        return date.today()
    for day in earnings:
        if start < day <= start + timedelta(days=EARNINGS_WITHIN_DAYS):
            return day
    return report_date or start


async def _period_ends(
    conn: asyncpg.Connection, company_id: int
) -> dict[tuple[int, int], date]:
    rows = await conn.fetch(
        "SELECT fiscal_year, fiscal_quarter, MAX(fiscal_period_end) AS period_end "
        "FROM filings WHERE company_id = $1 AND NOT is_shell GROUP BY 1, 2",
        company_id,
    )
    return {(r["fiscal_year"], r["fiscal_quarter"]): r["period_end"] for r in rows}


async def ingest_ir(
    conn: asyncpg.Connection,
    company_id: int,
    store: BlobStore,
    fetcher: ir.Fetcher,
    sources: list[ir.IrSource],
) -> int:
    mine = [s for s in sources if s.company_id == company_id]
    if not mine:
        return 0
    known = {
        r["url"]: r["published_date"]
        for r in await conn.fetch(
            "SELECT url, published_date FROM source_documents WHERE company_id = $1",
            company_id,
        )
    }
    earnings = await _earnings_dates(conn, company_id)
    period_ends = await _period_ends(conn, company_id)
    stored = 0
    listed = await asyncio.to_thread(ir.discover, mine, fetcher)
    for doc in listed:
        year, quarter = doc.fiscal_year, doc.fiscal_quarter
        period_end = period_ends.get((year, quarter)) if year and quarter else None
        published = published_date(doc.report_date, earnings, period_end)
        if doc.url in known:
            if not doc.dated_by_text and known[doc.url] != published:
                # The date rule changed or the feed did: a stored document
                # keeps its bytes and takes the corrected date.
                await conn.execute(
                    "UPDATE source_documents SET published_date = $1, "
                    "updated_at = CURRENT_TIMESTAMP WHERE company_id = $2 AND url = $3",
                    published,
                    company_id,
                    doc.url,
                )
                logger.info("%s redated %s -> %s", doc.url, known[doc.url], published)
            continue
        data = await asyncio.to_thread(fetcher.get, doc.url)
        if data is None:
            continue
        sha = store.put(data)
        if doc.dated_by_text:
            published = ir.page_date(document_text(data, doc.content_type)) or (
                date.today()
            )
        await conn.execute(
            _INSERT,
            company_id,
            "ir",
            None,
            doc.url,
            None,
            None,
            None,
            doc.document_type,
            doc.title or None,
            published,
            doc.fiscal_year,
            doc.fiscal_quarter,
            doc.content_type,
            sha,
            len(data),
            is_image_only(data, doc.content_type),
        )
        stored += 1
    return stored


async def extract(
    conn: asyncpg.Connection, company_id: int, store: BlobStore, force: bool
) -> tuple[int, int]:
    """Re-extract a company's documents; returns (documents, cells) written."""
    documents = await conn.fetch(
        "SELECT id, url, sha256, content_type FROM source_documents "
        "WHERE company_id = $1 AND content_type IN ('html', 'xlsx', 'text', 'json') "
        "AND NOT is_image_only "
        "AND ($2 OR extracted_version IS DISTINCT FROM $3) ORDER BY id",
        company_id,
        force,
        PARSER_VERSION,
    )
    written = cells = 0
    for doc in documents:
        data = store.get(doc["sha256"])
        if data is None:
            logger.warning("Document %s is not in the blob store", doc["url"])
            continue
        try:
            rows = await asyncio.to_thread(
                document_facts,
                doc["id"],
                company_id,
                doc["url"],
                data,
                doc["content_type"],
            )
        except Exception:  # noqa: BLE001 - one bad document must not stop the run
            logger.exception("Extracting %s failed", doc["url"])
            continue
        async with conn.transaction():
            await conn.execute(
                "DELETE FROM document_facts WHERE document_id = $1", doc["id"]
            )
            if rows:
                await conn.copy_records_to_table(
                    "document_facts",
                    records=[tuple(r[c] for c in DOCUMENT_FACTS.columns) for r in rows],
                    columns=DOCUMENT_FACTS.columns,
                )
            await conn.execute(
                "UPDATE source_documents SET extracted_version = $2 WHERE id = $1",
                doc["id"],
                PARSER_VERSION,
            )
        written += 1
        cells += len(rows)
    return written, cells


async def _run(args: argparse.Namespace) -> int:
    dsn = db.to_dsn(db.database_url_from_env())
    conn = await asyncpg.connect(dsn)
    store = BlobStore()
    failed = False
    try:
        if args.companies:
            ids = [int(i) for i in args.companies.split(",")]
        else:
            ids = [
                r["id"]
                for r in await conn.fetch(
                    "SELECT id FROM companies WHERE id > 0 ORDER BY id"
                )
            ]
        if args.command == "ingest":
            sources = set(args.sources.split(","))
            fetcher = ir.Fetcher() if "ir" in sources else None
            ir_sources = ir.read_sources() if "ir" in sources else []
            for company_id in ids:
                summary: dict[str, Any] = {}
                if "edgar" in sources:
                    summary["edgar"] = await ingest_edgar(conn, company_id, store)
                if "mdna" in sources:
                    summary["mdna"] = await ingest_mdna(conn, company_id, store)
                if "xbrl" in sources:
                    summary["xbrl"] = await ingest_xbrl(conn, company_id, store)
                if fetcher is not None:
                    summary["ir"] = await ingest_ir(
                        conn, company_id, store, fetcher, ir_sources
                    )
                print(f"company {company_id}: stored {summary}")
        else:
            for company_id in ids:
                docs, cells = await extract(conn, company_id, store, args.force)
                print(f"company {company_id}: {docs} documents, {cells} cells")
    except Exception:  # noqa: BLE001
        logger.exception("documents %s failed", args.command)
        failed = True
    finally:
        await conn.close()
    return 1 if failed else 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    ingest_p = sub.add_parser("ingest", help="Fetch and store new documents")
    ingest_p.add_argument("--companies", help="Comma-separated company ids")
    ingest_p.add_argument(
        "--sources",
        default="edgar,mdna,xbrl,ir",
        help="Any of edgar (8-K exhibits), mdna, xbrl and ir (default all)",
    )
    extract_p = sub.add_parser("extract", help="Extract stored documents' tables")
    extract_p.add_argument("--companies", help="Comma-separated company ids")
    extract_p.add_argument(
        "--force", action="store_true", help="Re-extract documents already current"
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(levelname)s %(name)s: %(message)s",
    )
    load_dotenv()
    if args.command == "ingest" and set(args.sources.split(",")) & {
        "edgar",
        "mdna",
        "xbrl",
    }:
        identity = os.getenv("EDGAR_IDENTITY")
        if not identity:
            print("EDGAR_IDENTITY is not set (see AGENTS.md)", file=sys.stderr)
            return 2
        from edgar import set_identity

        set_identity(identity)
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
