"""Fetch untagged source documents and extract their tables.

Usage:
    python -m filings.scripts.documents ingest --companies 6,7,8 [--sources edgar,mdna,xbrl,ir,proxy]
    python -m filings.scripts.documents extract --companies 6,7,8 [--force]

``ingest`` stores each earnings exhibit (``edgar``), each 10-Q and 10-K's MD&A
section and each 10-K and 20-F's headcount, business and risk factors sections (``mdna``), each filing's tagged facts outside the statements
(``xbrl``), each IR document (``ir``) and each proxy's compensation discussion
(``proxy``) once: bytes in the blob store, a row
in ``source_documents``. A document already stored is
skipped before anything is downloaded, so re-running is cheap and picks up
only what is new. ``extract`` parses the tables of every stored HTML or XLSX
document whose extraction is missing or older than the parser, replacing its
``document_cells`` rows, and rebuilds the company's sentences that state a
stock split (``document_split_mentions``). Then ``make refresh STAGES=kpi``
maps the cells to KPIs, and ``STAGES=splits`` reads the splits. The business,
risk factors and proxy sections are the entity graph's (``make
graph-propose``) and are not extracted (:data:`UNEXTRACTED`).
"""

from __future__ import annotations

import argparse
import asyncio
import itertools
import json
import logging
import os
import sys
from datetime import date, timedelta
from pathlib import Path
from typing import Any, Collection, Mapping, Optional, Sequence, cast

import asyncpg
from dotenv import load_dotenv

from filings.core import db
from filings.core.releases import (
    RELEASE_DAYS,
    QuarterPrint,
    by_day,
    prints_sql,
    release_of,
)
from filings.core.schemas import DOCUMENT_CELLS
from filings.documents import (
    business,
    edgar,
    employees,
    ir,
    mdna,
    proxy,
    risk_factors,
    split_mentions,
    xbrl_facts,
    xbrl_instance,
)
from filings.documents.extract import TABLE_PDFS, TABULAR, cell_rows
from filings.documents.store import BlobStore
from filings.documents.text import document_text, is_image_only, opening_text
from filings.fiscal_periods import FiscalCalendar, calendar_from_db
from filings.parsers.doc_tables import PARSER_VERSION

logger = logging.getLogger(__name__)

#: An IR report's documents are dated by the earnings 8-K or 6-K filed this
#: soon after its period; IR feeds rarely date a document themselves.
EARNINGS_WITHIN_DAYS = RELEASE_DAYS

#: Every source a run can ingest.
SOURCES = ("edgar", "mdna", "xbrl", "ir", "proxy")

#: Document types whose tables are not extracted: the entity graph reads
#: their prose (:mod:`filings.graph`), and no KPI mapping may read a cell
#: of them, so a company's KPI tables are the same with them stored or not.
#: ``17`` leaves them out of the documents not extracted.
UNEXTRACTED = (
    business.DOCUMENT_TYPE,
    proxy.DOCUMENT_TYPE,
    risk_factors.DOCUMENT_TYPE,
)

_INSERT = """
INSERT INTO docs.source_documents (company_id, source, accession, url, form_type, items,
    exhibit_type, document_type, title, published_date, fiscal_year, fiscal_quarter,
    content_type, sha256, size, is_image_only)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)
ON CONFLICT (company_id, url) DO NOTHING
"""


async def _insert_document(
    conn: asyncpg.Connection,
    store: BlobStore,
    data: bytes,
    *,
    company_id: int,
    source: str,
    url: str,
    document_type: str,
    content_type: str,
    published_date: date,
    accession: Optional[str] = None,
    form_type: Optional[str] = None,
    items: Optional[str] = None,
    exhibit_type: Optional[str] = None,
    title: Optional[str] = None,
    fiscal_year: Optional[int] = None,
    fiscal_quarter: Optional[int] = None,
    image_only: bool = False,
) -> bool:
    """Store a document's bytes and its ``source_documents`` row.

    True when the row is new; a URL the company already has keeps its row.
    """
    sha = store.put(data)
    status: str = await conn.execute(
        _INSERT,
        company_id,
        source,
        accession,
        url,
        form_type,
        items,
        exhibit_type,
        document_type,
        title,
        published_date,
        fiscal_year,
        fiscal_quarter,
        content_type,
        sha,
        len(data),
        image_only,
    )
    return status == "INSERT 0 1"


async def _company_ciks(conn: asyncpg.Connection, company_id: int) -> list[int]:
    rows = await conn.fetch(
        "SELECT number FROM core.filing_entities WHERE company_id = $1 "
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
            "SELECT DISTINCT accession FROM docs.source_documents "
            "WHERE company_id = $1 AND accession IS NOT NULL "
            "AND document_type NOT IN ('mdna', 'xbrl')",
            company_id,
        )
    }
    ciks = await _company_ciks(conn, company_id)
    rejected = _rejected(store, company_id, "6k")
    stored = 0
    refs = await asyncio.to_thread(lambda: list(edgar.discover(ciks, known | rejected)))
    for accession, group in itertools.groupby(refs, key=lambda r: r.filing.accession):
        downloaded = []
        for ref in group:
            try:
                data = await asyncio.to_thread(edgar.download, ref.url)
            # One document failing must not stop the run.
            except Exception:  # noqa: BLE001
                logger.warning("Download of %s failed", ref.url, exc_info=True)
                continue
            document_type: Optional[str] = ref.document_type
            if ref.check_text:
                document_type = edgar.reads_like_results(
                    document_text(data, ref.content_type)
                )
            downloaded.append((ref, data, document_type))
        if any(r.check_text for r, _, _ in downloaded) and not any(
            r.check_text and t for r, _, t in downloaded
        ):
            # No document of this 6-K reads like results: remembered, so a
            # re-run does not download it again.
            _remember_rejected(store, company_id, "6k", accession)
            continue
        for ref, data, document_type in downloaded:
            stored += await _insert_document(
                conn,
                store,
                data,
                company_id=company_id,
                source="edgar",
                url=ref.url,
                document_type=document_type or ref.document_type,
                content_type=ref.content_type,
                published_date=ref.filing.filing_date,
                accession=ref.filing.accession,
                form_type=ref.filing.form,
                items=ref.filing.items or None,
                exhibit_type=ref.exhibit_type,
                title=ref.description or None,
                image_only=is_image_only(data, ref.content_type),
            )
    return stored


#: What a remembered rejection was read by: the 6-K results check, the
#: MD&A section rule on a filing older than the first XBRL one or on a
#: stored stub it still reads no discussion in, and the headcount section
#: rule on any 10-K or 20-F. Each list is per version of
#: its rule, so a rule that could read more reads them again.
_REJECTION_RULES = {
    "6k": lambda: edgar.RESULTS_TEXT_VERSION,
    "mdna": lambda: mdna.SECTION_VERSION,
    "employees": lambda: employees.SECTION_VERSION,
    "business": lambda: business.SECTION_VERSION,
    "risk_factors": lambda: risk_factors.SECTION_VERSION,
    "proxy": lambda: proxy.SECTION_VERSION,
}


def _rejected_path(store: BlobStore, company_id: int, kind: str) -> Path:
    version = _REJECTION_RULES[kind]()
    return store.root / "rejected" / f"edgar-{kind}-v{version}-company-{company_id}.txt"


def _rejected(store: BlobStore, company_id: int, kind: str) -> set[str]:
    """Accessions read and rejected by ``kind``'s rule: 6-Ks whose text is no
    results document, filings before XBRL with no MD&A section found, annual
    reports with no headcount, business or risk factors section found,
    proxies with no
    compensation discussion found."""
    path = _rejected_path(store, company_id, kind)
    if not path.exists():
        return set()
    return {line.strip() for line in path.read_text().splitlines() if line.strip()}


def _remember_rejected(
    store: BlobStore, company_id: int, kind: str, accession: str
) -> None:
    path = _rejected_path(store, company_id, kind)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a") as handle:
        handle.write(accession + "\n")


async def _periodic_filings(
    conn: asyncpg.Connection, company_id: int
) -> dict[str, asyncpg.Record]:
    """The company's own 10-Qs and 10-Ks by accession, as the XBRL ingest
    attached them (an earlier CIK only up to this company's first period)."""
    rows = await conn.fetch(
        "SELECT number, fiscal_year, fiscal_quarter FROM core.filings "
        "WHERE company_id = $1 AND registry = 'SEC' AND NOT is_shell",
        company_id,
    )
    return {r["number"]: r for r in rows}


async def _stored_accessions(
    conn: asyncpg.Connection, company_id: int, document_type: str
) -> set[str]:
    rows = await conn.fetch(
        "SELECT accession FROM docs.source_documents WHERE company_id = $1 "
        "AND document_type = $2 AND accession IS NOT NULL",
        company_id,
        document_type,
    )
    return {r["accession"] for r in rows}


async def _stored_stubs(
    conn: asyncpg.Connection, company_id: int, store: BlobStore
) -> dict[str, int]:
    """Accession to row id of each stored MD&A that holds no discussion of
    its own (:func:`mdna.is_stub`: a reference to Exhibit 13, or a table of
    contents' entry) and that no prose fact quotes. Its cells, if any, are
    the entry's page number ("Item 2 Management's Discussion ... | 35")."""
    rows = await conn.fetch(
        "SELECT d.id, d.accession, d.sha256 FROM docs.source_documents d "
        "WHERE d.company_id = $1 AND d.document_type = 'mdna' "
        "AND d.accession IS NOT NULL "
        "AND NOT EXISTS (SELECT 1 FROM raw.kpi_prose_facts f "
        "WHERE f.company_id = d.company_id AND f.source_url = d.url)",
        company_id,
    )
    out = {}
    for r in rows:
        data = store.get(r["sha256"])
        if data is not None and mdna.is_stub(data):
            out[r["accession"]] = r["id"]
    return out


async def ingest_mdna(
    conn: asyncpg.Connection, company_id: int, store: BlobStore
) -> dict[str, int]:
    """The MD&A section of each 10-Q, 10-K and 20-F not stored yet, and the
    headcount, business and risk factors sections of each 10-K and 20-F
    (:mod:`filings.documents.employees`, :mod:`filings.documents.business`,
    :mod:`filings.documents.risk_factors`), from the same download; the
    count stored of each.

    A 10-K whose Item 7 only refers to its Exhibit 13 has the exhibit's MD&A
    stored instead. A stored section that holds no discussion (a reference,
    or a table of contents' entry read by an older rule) is read again and
    replaced where the rule now finds one; where it does not, the filing is
    remembered and not downloaded again until the rule changes.
    """
    own = await _periodic_filings(conn, company_id)
    known = await _stored_accessions(conn, company_id, "mdna")
    stubs = await _stored_stubs(conn, company_id, store)
    ciks = await _company_ciks(conn, company_id)
    # Shell filings count: a de-SPAC's operating history starts after the
    # shell's 10-Qs and 10-K, which are the trust account's, never its own.
    first_filed = await conn.fetchval(
        "SELECT min(filing_date) FROM core.filings "
        "WHERE company_id = $1 AND registry = 'SEC'",
        company_id,
    )
    calendar = await _calendar(conn, company_id)
    skip = (known - set(stubs)) | _rejected(store, company_id, "mdna")
    staffed = await _stored_accessions(conn, company_id, employees.DOCUMENT_TYPE)
    staffed |= _rejected(store, company_id, "employees")
    described = await _stored_accessions(conn, company_id, business.DOCUMENT_TYPE)
    described |= _rejected(store, company_id, business.DOCUMENT_TYPE)
    risked = await _stored_accessions(conn, company_id, risk_factors.DOCUMENT_TYPE)
    risked |= _rejected(store, company_id, risk_factors.DOCUMENT_TYPE)
    # The whole listing, stored filings included: a 10-Q before XBRL is
    # checked against the next annual report it lists.
    everything = await asyncio.to_thread(lambda: list(mdna.discover(ciks, set())))
    annual_ends = sorted(
        d.report_date
        for d in everything
        if d.form.startswith("10-K") and not d.form.endswith("/A") and d.report_date
    )
    stored = {
        "mdna": 0,
        employees.DOCUMENT_TYPE: 0,
        business.DOCUMENT_TYPE: 0,
        risk_factors.DOCUMENT_TYPE: 0,
    }
    for doc in everything:
        filing = own.get(doc.accession)
        if filing is not None:
            period: Optional[tuple[int, int]] = (
                filing["fiscal_year"],
                filing["fiscal_quarter"],
            )
            annual_period = period
        else:
            period = _before_xbrl(doc, first_filed, calendar, annual_ends)
            # A 20-F before XBRL states its headcount too; its MD&A is
            # left out, as before.
            annual_period = _before_xbrl(
                doc, first_filed, calendar, annual_ends, forms=employees.FORMS
            )
        wants_mdna = doc.accession not in skip and period is not None
        wants_staff = (
            doc.form.split("/")[0] in employees.FORMS
            and doc.accession not in staffed
            and annual_period is not None
        )
        wants_business = (
            doc.form.split("/")[0] in business.FORMS
            and doc.accession not in described
            and annual_period is not None
        )
        wants_risks = (
            doc.form.split("/")[0] in risk_factors.FORMS
            and doc.accession not in risked
            and annual_period is not None
        )
        if not (wants_mdna or wants_staff or wants_business or wants_risks):
            continue
        url = doc.url
        try:
            data = await asyncio.to_thread(edgar.download, url)
        except Exception:  # noqa: BLE001 - one document failing must not stop the run
            logger.warning("Download of %s failed", url, exc_info=True)
            continue
        if wants_staff:
            stored[employees.DOCUMENT_TYPE] += await _store_section(
                conn,
                store,
                company_id,
                doc,
                data,
                cast(tuple[int, int], annual_period),
                employees,
            )
        if wants_business:
            stored[business.DOCUMENT_TYPE] += await _store_section(
                conn,
                store,
                company_id,
                doc,
                data,
                cast(tuple[int, int], annual_period),
                business,
            )
        if wants_risks:
            stored[risk_factors.DOCUMENT_TYPE] += await _store_section(
                conn,
                store,
                company_id,
                doc,
                data,
                cast(tuple[int, int], annual_period),
                risk_factors,
            )
        if not wants_mdna:
            continue
        assert period is not None
        section = await asyncio.to_thread(mdna.section_html, data, doc.form)
        failed = False
        if section is not None and mdna.by_reference(section):
            exhibit = None
            annual = None
            try:
                # The filing's index is one more EDGAR request: a failure
                # skips this filing, never the rest of the run.
                exhibit = await asyncio.to_thread(mdna.annual_report_url, doc)
                if exhibit:
                    data = await asyncio.to_thread(edgar.download, exhibit)
                    annual = await asyncio.to_thread(mdna.section_html, data, "EX-13")
            except Exception:  # noqa: BLE001
                failed = True
                logger.warning(
                    "Reading the Exhibit 13 of %s failed", url, exc_info=True
                )
            if annual is None:
                logger.warning("No MD&A found in the Exhibit 13 of %s", url)
            else:
                section, url = annual, cast(str, exhibit)
        if doc.accession in stubs and (section is None or mdna.is_stub(section)):
            # The rule still reads no discussion: the stored row stays, and
            # the filing is downloaded again only once the rule changes.
            if not failed:
                _remember_rejected(store, company_id, "mdna", doc.accession)
            continue
        if section is None:
            logger.warning("No MD&A section found in %s", url)
            if filing is None:
                # A filing before XBRL is never re-read by another run: it
                # is downloaded again only once the section rule changes.
                _remember_rejected(store, company_id, "mdna", doc.accession)
            continue
        if doc.accession in stubs:
            # The stub stored before goes, its cells with it: the section
            # read now, or the exhibit's MD&A, is the filing's. No fact
            # quotes it.
            await conn.execute(
                "DELETE FROM docs.source_documents WHERE id = $1",
                stubs[doc.accession],
            )
        stored["mdna"] += await _insert_document(
            conn,
            store,
            section,
            company_id=company_id,
            source="edgar",
            url=url,
            document_type="mdna",
            content_type="html",
            published_date=doc.filing_date,
            accession=doc.accession,
            form_type=doc.form,
            title="Management's discussion and analysis",
            fiscal_year=period[0],
            fiscal_quarter=period[1],
        )
    return stored


async def _store_section(
    conn: asyncpg.Connection,
    store: BlobStore,
    company_id: int,
    doc: mdna.FilingDocument,
    data: bytes,
    period: tuple[int, int],
    kind: Any,
) -> int:
    """A section of an annual report (``kind``: the headcount, business or
    risk factors section's module), stored under the filing's URL with its
    own fragment; a report with none is remembered."""
    section = await asyncio.to_thread(kind.section_html, data, doc.form)
    if section is None:
        logger.info("No %s section found in %s", kind.DOCUMENT_TYPE, doc.url)
        _remember_rejected(store, company_id, kind.DOCUMENT_TYPE, doc.accession)
        return 0
    return int(
        await _insert_document(
            conn,
            store,
            section,
            company_id=company_id,
            source="edgar",
            url=f"{doc.url}#{kind.FRAGMENT}",
            document_type=kind.DOCUMENT_TYPE,
            content_type="html",
            published_date=doc.filing_date,
            accession=doc.accession,
            form_type=doc.form,
            title=kind.TITLE,
            fiscal_year=period[0],
            fiscal_quarter=period[1],
        )
    )


async def ingest_proxies(
    conn: asyncpg.Connection, company_id: int, store: BlobStore
) -> int:
    """The compensation discussion of each proxy statement (DEF 14A) not
    stored yet (:mod:`filings.documents.proxy`); the count stored.

    A proxy is placed in the fiscal year of the last annual report filed
    before it, the year whose pay it reports: one filed before the
    company's first XBRL annual report has no year and is left out. One in
    which no discussion is found is remembered, and not downloaded again
    until the rule changes.
    """
    annual = sorted(
        (r["filing_date"], int(r["fiscal_year"]))
        for r in await conn.fetch(
            "SELECT filing_date, fiscal_year FROM core.filings "
            "WHERE company_id = $1 AND registry = 'SEC' AND NOT is_shell "
            "AND form_type IN ('10-K', '20-F')",
            company_id,
        )
    )
    known = await _stored_accessions(conn, company_id, proxy.DOCUMENT_TYPE)
    known |= _rejected(store, company_id, proxy.DOCUMENT_TYPE)
    stored = 0
    for cik in await _company_ciks(conn, company_id):
        try:
            proxies = await asyncio.to_thread(proxy.list_proxies, cik)
        except Exception:  # noqa: BLE001 - one CIK failing must not stop the run
            logger.exception("Listing the proxies of CIK %s failed", cik)
            continue
        for doc in sorted(proxies, key=lambda d: d.filing_date):
            years = [y for filed, y in annual if filed <= doc.filing_date]
            if doc.accession in known or not years:
                continue
            known.add(doc.accession)
            try:
                data = await asyncio.to_thread(edgar.download, doc.url)
            except (
                Exception
            ):  # noqa: BLE001 - one document failing must not stop the run
                logger.warning("Download of %s failed", doc.url, exc_info=True)
                continue
            section = await asyncio.to_thread(proxy.section_html, data)
            if section is None:
                logger.info("No compensation discussion found in %s", doc.url)
                _remember_rejected(
                    store, company_id, proxy.DOCUMENT_TYPE, doc.accession
                )
                continue
            stored += await _insert_document(
                conn,
                store,
                section,
                company_id=company_id,
                source="edgar",
                url=f"{doc.url}#{proxy.FRAGMENT}",
                document_type=proxy.DOCUMENT_TYPE,
                content_type="html",
                published_date=doc.filing_date,
                accession=doc.accession,
                form_type=doc.form,
                title=proxy.TITLE,
                fiscal_year=years[-1],
            )
    return stored


def _before_xbrl(
    doc: mdna.FilingDocument,
    first_filed: Optional[date],
    calendar: Optional[FiscalCalendar],
    annual_ends: Sequence[date] = (),
    forms: Sequence[str] = ("10-Q", "10-K"),
) -> Optional[tuple[int, int]]:
    """The fiscal period of a 10-Q or 10-K filed before the company's first
    XBRL filing, which ``core.filings`` does not hold.

    Placed by the period it reports on, in the company's fiscal calendar,
    as the release of that quarter is: Microsoft's 10-Qs of fiscal 2003 to
    2008 print its segments' operating income, and from fiscal 2005 their
    revenue, which the releases of some quarters leave out.

    ``first_filed`` is the company's first filing in ``core.filings``, a
    shell's included, so a de-SPAC's shell 10-Qs and 10-K (SoFi's 2020 and
    first 2021 filings, the trust account's) and anything filed after the
    first XBRL filing that ``core.filings`` lacks stay out.

    Before XBRL the calendar is the first XBRL year end shifted by whole
    years, which is wrong where the company moved its year end. So a 10-K
    is placed only on a year end, and a 10-Q only where the next annual
    report it lists (``annual_ends``, the report dates of every 10-K) closes
    a year in the calendar too: a 10-Q of June 2005 before a September 2005
    10-K, under a December calendar, stays out.
    """
    if first_filed is None or calendar is None or doc.report_date is None:
        return None
    if doc.filing_date >= first_filed or doc.form not in forms:
        return None
    period = calendar.period_of(doc.report_date)
    if period is None and doc.form != "10-Q":
        period = _year_before_filing(doc, calendar)
    if period is None:
        return None
    year, quarter = period
    if (doc.form != "10-Q") != (quarter == 4):
        return None
    if doc.form == "10-Q":
        after = [end for end in annual_ends if end > doc.report_date]
        if after:
            closing = calendar.period_of(after[0])
            if closing is None or closing[1] != 4:
                return None
    return year, quarter


#: An annual report is filed within this many days of its year end.
_ANNUAL_REPORT_DAYS = 100


def _year_before_filing(
    doc: mdna.FilingDocument, calendar: FiscalCalendar
) -> Optional[tuple[int, int]]:
    """The year end an annual report whose listed report date is no period
    end reports on: the last one before that date, where the report date
    falls after it and no later than the filing, and the filing within 100
    days of it. EDGAR lists NVIDIA's fiscal 2008 10-K (year end January 27,
    2008) with the report date 2008-03-21, its filing date, and Walmart's
    fiscal 2009 10-K with 2009-04-01 (issues 510 and 511)."""
    report = doc.report_date
    if report is None or report > doc.filing_date:
        return None
    before = [end for end in calendar.year_ends if end < report]
    if not before:
        return None
    year_end = before[-1]
    if (doc.filing_date - year_end).days > _ANNUAL_REPORT_DAYS:
        return None
    return calendar.period_of(year_end)


async def ingest_xbrl(
    conn: asyncpg.Connection, company_id: int, store: BlobStore
) -> int:
    """Each 10-Q and 10-K's tagged facts, from EDGAR's company facts.

    A filing stored before keeps its document, unless the company facts now
    give it more facts and none fewer (a unit read for the first time: ASML's
    EUR, ``12co D11a``): its bytes are replaced and it is extracted again.
    """
    own = await _periodic_filings(conn, company_id)
    # The company facts' own documents: a filing's instance (below) is
    # another document of the same accession.
    known = {
        r["accession"]: r
        for r in await conn.fetch(
            "SELECT id, accession, sha256 FROM docs.source_documents "
            "WHERE company_id = $1 "
            "AND document_type = 'xbrl' AND accession IS NOT NULL "
            "AND title IS DISTINCT FROM $2",
            company_id,
            xbrl_instance.TITLE,
        )
    }
    ciks = await _company_ciks(conn, company_id)
    listed = await asyncio.to_thread(lambda: list(xbrl_facts.discover(ciks, set())))
    stored = 0
    for filing_facts in listed:
        filing = own.get(filing_facts.accession)
        if filing is None:
            continue
        before = known.get(filing_facts.accession)
        if before is not None:
            await _replace_if_grown(conn, store, before, filing_facts.to_bytes())
            continue
        stored += await _insert_document(
            conn,
            store,
            filing_facts.to_bytes(),
            company_id=company_id,
            source="edgar",
            url=filing_facts.url,
            document_type="xbrl",
            content_type="json",
            published_date=filing_facts.filed,
            accession=filing_facts.accession,
            form_type=filing_facts.form,
            title="Tagged facts",
            fiscal_year=filing["fiscal_year"],
            fiscal_quarter=filing["fiscal_quarter"],
        )
    return stored


async def _replace_if_grown(
    conn: asyncpg.Connection,
    store: BlobStore,
    row: Any,
    data: bytes,
    *,
    same_facts: bool = False,
) -> bool:
    """Replace a stored filing's tagged facts by ``data`` where those hold
    every stored fact and more; True when replaced.

    With ``same_facts``, the same facts in other bytes replace them too,
    and the document is not extracted again, since its cells are the same:
    an instance read again under a new version records that version.
    """
    old = store.get(row["sha256"])
    if old is None or old == data:
        return False

    def facts(raw: bytes) -> set[str]:
        return {json.dumps(f, sort_keys=True) for f in json.loads(raw).get("facts", [])}

    before, after = facts(old), facts(data)
    if before < after:
        extract_again = True
    elif same_facts and before == after:
        extract_again = False
    else:
        return False
    sha = store.put(data)
    await conn.execute(
        "UPDATE docs.source_documents SET sha256 = $2, size = $3, "
        + ("extracted_version = NULL, " if extract_again else "")
        + "updated_at = CURRENT_TIMESTAMP WHERE id = $1",
        row["id"],
        sha,
        len(data),
    )
    if extract_again:
        logger.info("tagged facts of %s gained facts, replaced", row["accession"])
    return True


async def _read_instances_again(
    conn: asyncpg.Connection, company_id: int, store: BlobStore
) -> int:
    """Read again each stored instance document of an older version than
    ``xbrl_instance.VERSION``, from its own URL, and replace it where it
    then holds every fact it held; the number replaced."""
    rows = await conn.fetch(
        "SELECT id, accession, url, sha256, form_type, published_date "
        "FROM docs.source_documents WHERE company_id = $1 "
        "AND document_type = 'xbrl' AND title = $2 AND accession IS NOT NULL "
        "ORDER BY published_date, id",
        company_id,
        xbrl_instance.TITLE,
    )
    replaced = 0
    for row in rows:
        old = store.get(row["sha256"])
        if (
            old is not None
            and xbrl_instance.stored_version(old) >= xbrl_instance.VERSION
        ):
            continue
        try:
            found = await asyncio.to_thread(
                xbrl_instance.read_url,
                row["url"],
                row["accession"],
                row["form_type"],
                row["published_date"],
            )
        except Exception:  # noqa: BLE001 - one filing failing must not stop the run
            logger.warning(
                "XBRL instance of %s failed", row["accession"], exc_info=True
            )
            continue
        if found is None:
            continue
        if await _replace_if_grown(conn, store, row, found.to_bytes(), same_facts=True):
            replaced += 1
        else:
            logger.warning(
                "XBRL instance of %s read again lacks facts it held, kept",
                row["accession"],
            )
    return replaced


async def ingest_xbrl_instances(
    conn: asyncpg.Connection, company_id: int, store: BlobStore
) -> int:
    """Each 10-Q and 10-K's dimensioned facts, from its own XBRL instance.

    A stored instance of an older version is read again first
    (``_read_instances_again``).
    """
    await _read_instances_again(conn, company_id, store)
    filings = await conn.fetch(
        "SELECT f.number, f.form_type, f.filing_date, f.fiscal_year, f.fiscal_quarter, "
        "e.number AS cik FROM core.filings f "
        "JOIN core.filing_entities e ON e.id = f.filing_entity_id "
        "WHERE f.company_id = $1 AND f.registry = 'SEC' AND NOT f.is_shell "
        "AND f.number NOT IN (SELECT accession FROM docs.source_documents "
        "  WHERE company_id = $1 AND document_type = 'xbrl' AND title = $2 "
        "  AND accession IS NOT NULL) "
        "ORDER BY f.filing_date",
        company_id,
        xbrl_instance.TITLE,
    )
    stored = 0
    for f in filings:
        try:
            found = await asyncio.to_thread(
                xbrl_instance.read,
                int(f["cik"]),
                f["number"],
                f["form_type"],
                f["filing_date"],
            )
        except Exception:  # noqa: BLE001 - one filing failing must not stop the run
            logger.warning("XBRL instance of %s failed", f["number"], exc_info=True)
            continue
        if found is None:
            continue
        stored += await _insert_document(
            conn,
            store,
            found.to_bytes(),
            company_id=company_id,
            source="edgar",
            url=found.url,
            document_type="xbrl",
            content_type="json",
            published_date=f["filing_date"],
            accession=f["number"],
            form_type=f["form_type"],
            title=xbrl_instance.TITLE,
            fiscal_year=f["fiscal_year"],
            fiscal_quarter=f["fiscal_quarter"],
        )
    return stored


async def _earnings_dates(conn: asyncpg.Connection, company_id: int) -> list[date]:
    # Any exhibit of an earnings filing: Netflix furnishes a letter, Tesla a
    # deck, where others furnish a release.
    rows = await conn.fetch(
        "SELECT DISTINCT published_date FROM docs.source_documents WHERE company_id = $1 "
        "AND source = 'edgar' AND (form_type LIKE '8-K%' OR form_type LIKE '6-K%') "
        "ORDER BY 1",
        company_id,
    )
    return [r["published_date"] for r in rows]


async def _release_prints(
    conn: asyncpg.Connection, company_id: int
) -> dict[date, frozenset[QuarterPrint]]:
    rows = await conn.fetch(prints_sql("$1"), company_id)
    return by_day([tuple(r) for r in rows])


async def _own_report_days(
    conn: asyncpg.Connection, company_id: int
) -> dict[tuple[int, int], date]:
    """The day each fiscal quarter's own periodic report was first filed:
    its XBRL filing, else its MD&A stored from before the first one."""
    rows = await conn.fetch(
        "SELECT fiscal_year, fiscal_quarter, min(day) AS day FROM ("
        "SELECT fiscal_year, fiscal_quarter, filing_date AS day FROM core.filings "
        "WHERE company_id = $1 AND NOT is_shell AND form_type IN ('10-Q', '10-K', '20-F') "
        "UNION ALL SELECT fiscal_year, fiscal_quarter, published_date FROM "
        "docs.source_documents WHERE company_id = $1 AND source = 'edgar' "
        "AND form_type IN ('10-Q', '10-K', '20-F')) own "
        "WHERE fiscal_year IS NOT NULL AND fiscal_quarter IS NOT NULL GROUP BY 1, 2",
        company_id,
    )
    return {(r["fiscal_year"], r["fiscal_quarter"]): r["day"] for r in rows}


def published_date(
    report_date: Optional[date],
    earnings: list[date],
    period_end: Optional[date] = None,
    quarter: Optional[tuple[int, int]] = None,
    prints: Optional[Mapping[date, Collection[QuarterPrint]]] = None,
    next_end: Optional[date] = None,
    filed: Optional[date] = None,
) -> date:
    """The earnings date an IR report's documents came out on.

    The quarter's earnings release (``earnings``, the days of the company's
    EDGAR 8-K and 6-K documents), by the rule every reader of releases
    shares (:func:`filings.core.releases.release_of`, by the columns of a
    quarter each day's tables print, ``prints``) where the report's fiscal
    ``quarter`` is known, else the first filed within 100 days after its
    period. The period is the end of the report's fiscal quarter when the
    company's filings know it, else the feed's report date: a site that
    re-uploads a quarter's files dates the whole report by the re-upload
    (Netflix's third-quarter 2018 letter and transcript, dated January 3,
    2019).

    With no release, the feed's report date, unless it is on or before the
    period's end (Moody's feed dates its 2000-2002 reports on their
    quarters' ends, before any EDGAR release was stored): then the day the
    quarter's own report (``filed``) was filed, which a release precedes;
    with neither, the report date, or today.
    """
    start = period_end or report_date
    if start is None:
        return date.today()
    if quarter is not None:
        day = release_of(start, *quarter, earnings, prints or {}, next_end)
    else:
        day = next(
            (
                d
                for d in earnings
                if start < d <= start + timedelta(days=EARNINGS_WITHIN_DAYS)
            ),
            None,
        )
    if day is not None:
        return day
    if report_date is not None and (period_end is None or report_date > period_end):
        return report_date
    if filed is not None and filed > start:
        return filed
    return report_date or start


async def _period_ends(
    conn: asyncpg.Connection, company_id: int
) -> dict[tuple[int, int], date]:
    rows = await conn.fetch(
        "SELECT fiscal_year, fiscal_quarter, MAX(fiscal_period_end) AS period_end "
        "FROM core.filings WHERE company_id = $1 AND NOT is_shell GROUP BY 1, 2",
        company_id,
    )
    return {(r["fiscal_year"], r["fiscal_quarter"]): r["period_end"] for r in rows}


async def _calendar(
    conn: asyncpg.Connection, company_id: int
) -> Optional[FiscalCalendar]:
    return await calendar_from_db(conn, company_id)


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
    # By the URL without a cache-busting folder, so a site that moves its
    # files keeps each stored document under the URL its facts quote.
    # Every row a key holds: a document stored under its old and its new
    # folder is two rows, and each takes the corrected date.
    known: dict[str, list[asyncpg.Record]] = {}
    for r in await conn.fetch(
        "SELECT url, published_date, fiscal_year, fiscal_quarter, sha256, "
        "content_type FROM docs.source_documents "
        "WHERE company_id = $1 ORDER BY url",
        company_id,
    ):
        known.setdefault(ir.stored_url(r["url"]), []).append(r)
    earnings = await _earnings_dates(conn, company_id)
    prints = await _release_prints(conn, company_id)
    own_reports = await _own_report_days(conn, company_id)
    period_ends = await _period_ends(conn, company_id)
    calendar = await _calendar(conn, company_id)
    ciks = set(await _company_ciks(conn, company_id))

    def next_end_of(own: tuple[int, int]) -> Optional[date]:
        year, quarter = (own[0] + 1, 1) if own[1] == 4 else (own[0], own[1] + 1)
        return period_ends.get((year, quarter)) or (
            calendar.period_end_of(year, quarter) if calendar is not None else None
        )

    def dated(
        year: Optional[int],
        quarter: Optional[int],
        report_date: Optional[date],
        on_year: bool,
    ) -> tuple[Optional[date], date]:
        """The period's end and the day a document of it came out."""
        period_end = period_ends.get((year, quarter)) if year and quarter else None
        if period_end is None and year and quarter and calendar is not None:
            # A quarter before the first XBRL filing: its end from the
            # company's year ends, not the feed's report date, which can
            # be a later release's (Visa's fiscal 2008 and 2009 reports).
            period_end = calendar.period_end_of(year, quarter)
        if on_year and year:
            # A year's report filed under the next year's: dated by its
            # own year's end, so it comes out with that year's results.
            period_end = period_ends.get((year, 4)) or (
                calendar.period_end_of(year, 4) if calendar is not None else None
            )
        # The feed's report date is the next year's: with no release
        # after it, such a report comes out at its own year's end.
        if on_year and period_end:
            report_date = None
        own: Optional[tuple[int, int]] = None
        if year and on_year:
            own = (year, 4)
        elif year and quarter:
            own = (year, quarter)
        return period_end, published_date(
            report_date,
            earnings,
            period_end,
            own if period_end else None,
            prints,
            next_end_of(own) if own else None,
            own_reports.get(own) if own else None,
        )

    stored = 0
    listed = await asyncio.to_thread(ir.discover, mine, fetcher)
    for doc in listed:
        filer = ir.edgar_filer(doc.url)
        if filer is not None and ciks and filer not in ciks:
            # An IR page can list another filer's releases: S&P Global's
            # feed carries IHS Markit's (CIK 1598014) from before the merger.
            logger.info("%s skipped: filed by CIK %s, not this company", doc.url, filer)
            continue
        year, quarter = doc.fiscal_year, doc.fiscal_quarter
        period_end, published = dated(
            year, quarter, doc.report_date, doc.reports_on_year
        )
        # A feed can file a report under another quarter (Moody's third
        # quarters of 2012 and 2013, swapped): the headline's period wins,
        # and the feed's report date, which is the other quarter's, goes.
        restates = bool(year and quarter) and not (
            doc.dated_by_text or doc.reports_on_year
        )
        stored_rows = known.get(ir.stored_url(doc.url))
        if stored_rows and restates:
            blob = store.get(stored_rows[0]["sha256"])
            stated = (
                ir.stated_period(
                    await asyncio.to_thread(
                        opening_text, blob, stored_rows[0]["content_type"]
                    )
                )
                if blob is not None
                else None
            )
            if stated and stated != (year, quarter):
                year, quarter = stated
                period_end, published = dated(year, quarter, None, False)
        if stored_rows:
            undated = period_end is None and doc.report_date is None
            for row in stored_rows:
                url, stored_date = row["url"], row["published_date"]
                moved = (year, quarter) != (doc.fiscal_year, doc.fiscal_quarter) and (
                    row["fiscal_year"],
                    row["fiscal_quarter"],
                ) != (year, quarter)
                # A document nothing dates was dated the day it was first
                # stored; another run's day is no better.
                if not moved and (
                    doc.dated_by_text or undated or stored_date == published
                ):
                    continue
                # The date rule changed or the feed did: a stored document
                # keeps its bytes and takes the corrected date, and the
                # fiscal period the listing now reads where it had none
                # (AMD's "Q4 & FY'20" files).
                # A year's report filed under the next year's takes its own
                # year (Amazon's letters, stored a year late).
                await conn.execute(
                    "UPDATE docs.source_documents SET published_date = $1, "
                    "fiscal_year = CASE WHEN $6 OR $7 THEN $4 "
                    "ELSE COALESCE(fiscal_year, $4) END, "
                    "fiscal_quarter = CASE WHEN $7 THEN $5 "
                    "ELSE COALESCE(fiscal_quarter, $5) END, "
                    "updated_at = CURRENT_TIMESTAMP WHERE company_id = $2 AND url = $3",
                    published,
                    company_id,
                    url,
                    year,
                    quarter,
                    doc.reports_on_year,
                    moved,
                )
                logger.info(
                    "%s redated %s -> %s (%s Q%s)",
                    url,
                    stored_date,
                    published,
                    year,
                    quarter,
                )
            continue
        if doc.may_be_missing and period_end is None:
            continue  # a quarter the company has not reported yet
        data = await asyncio.to_thread(
            fetcher.get, doc.fetch_url or doc.url, doc.may_be_missing
        )
        if data is None:
            continue
        if restates:
            stated = ir.stated_period(
                await asyncio.to_thread(opening_text, data, doc.content_type)
            )
            if stated and stated != (year, quarter):
                year, quarter = stated
                period_end, published = dated(year, quarter, None, False)
        if doc.dated_by_text:
            published = ir.page_date(document_text(data, doc.content_type)) or (
                date.today()
            )
        stored += await _insert_document(
            conn,
            store,
            data,
            company_id=company_id,
            source="ir",
            url=doc.url,
            document_type=doc.document_type,
            content_type=doc.content_type,
            published_date=published,
            title=doc.title or None,
            fiscal_year=year,
            fiscal_quarter=quarter,
            image_only=is_image_only(data, doc.content_type),
        )
    return stored


async def extract(
    conn: asyncpg.Connection, company_id: int, store: BlobStore, force: bool
) -> tuple[int, int]:
    """Re-extract a company's documents; returns (documents, cells) written."""
    documents = await conn.fetch(
        "SELECT id, url, sha256, content_type, document_type "
        "FROM docs.source_documents "
        "WHERE company_id = $1 AND (content_type = ANY($4::text[]) "
        "OR (content_type = 'pdf' AND document_type = ANY($5::text[]))) "
        "AND NOT is_image_only AND document_type <> ALL($6::text[]) "
        "AND ($2 OR extracted_version IS DISTINCT FROM $3) ORDER BY id",
        company_id,
        force,
        PARSER_VERSION,
        list(TABULAR),
        list(TABLE_PDFS),
        list(UNEXTRACTED),
    )
    written = cells = 0
    for doc in documents:
        data = store.get(doc["sha256"])
        if data is None:
            logger.warning("Document %s is not in the blob store", doc["url"])
            continue
        try:
            rows = await asyncio.to_thread(
                cell_rows,
                doc["id"],
                company_id,
                doc["url"],
                data,
                doc["content_type"],
                doc["document_type"],
            )
        except Exception:  # noqa: BLE001 - one bad document must not stop the run
            logger.exception("Extracting %s failed", doc["url"])
            continue
        async with conn.transaction():
            await conn.execute(
                "DELETE FROM docs.document_cells WHERE document_id = $1", doc["id"]
            )
            if rows:
                await conn.copy_records_to_table(
                    "document_cells",
                    schema_name="docs",
                    records=[tuple(r[c] for c in DOCUMENT_CELLS.columns) for r in rows],
                    columns=DOCUMENT_CELLS.columns,
                )
            await conn.execute(
                "UPDATE docs.source_documents SET extracted_version = $2 WHERE id = $1",
                doc["id"],
                PARSER_VERSION,
            )
        written += 1
        cells += len(rows)
    return written, cells


async def _ingest_company(
    conn: asyncpg.Connection,
    company_id: int,
    store: BlobStore,
    sources: set[str],
    fetcher: Optional[ir.Fetcher],
    ir_sources: list[ir.IrSource],
) -> dict[str, int]:
    summary: dict[str, int] = {}
    if "edgar" in sources:
        summary["edgar"] = await ingest_edgar(conn, company_id, store)
    if "mdna" in sources:
        summary.update(await ingest_mdna(conn, company_id, store))
    if "xbrl" in sources:
        summary["xbrl"] = await ingest_xbrl(conn, company_id, store)
        summary["xbrl_instances"] = await ingest_xbrl_instances(conn, company_id, store)
    if fetcher is not None:
        summary["ir"] = await ingest_ir(conn, company_id, store, fetcher, ir_sources)
    if "proxy" in sources:
        summary["proxy"] = await ingest_proxies(conn, company_id, store)
    return summary


async def _run(args: argparse.Namespace) -> int:
    """Each company in turn; one failing is logged and the run goes on."""
    dsn = db.to_dsn(db.database_url_from_env())
    conn = await asyncpg.connect(dsn)
    store = BlobStore()
    fetcher: Optional[ir.Fetcher] = None
    failed = False
    try:
        if args.companies:
            ids = [int(i) for i in args.companies.split(",")]
        else:
            ids = [
                r["id"]
                for r in await conn.fetch(
                    "SELECT id FROM core.companies WHERE id > 0 ORDER BY id"
                )
            ]
        sources: set[str] = args.sources if args.command == "ingest" else set()
        if "ir" in sources:
            fetcher = ir.Fetcher()
        ir_sources = ir.read_sources() if fetcher is not None else []
        for company_id in ids:
            try:
                if args.command == "ingest":
                    summary = await _ingest_company(
                        conn, company_id, store, sources, fetcher, ir_sources
                    )
                    print(f"company {company_id}: stored {summary}")
                else:
                    docs, cells = await extract(conn, company_id, store, args.force)
                    splits = await split_mentions.rebuild(conn, company_id, store)
                    print(
                        f"company {company_id}: {docs} documents, {cells} cells, "
                        f"{splits} sentences stating a split"
                    )
            except Exception:  # noqa: BLE001 - one company must not stop the run
                logger.exception(
                    "documents %s of company %s failed", args.command, company_id
                )
                failed = True
    except Exception:  # noqa: BLE001
        logger.exception("documents %s failed", args.command)
        failed = True
    finally:
        if fetcher is not None:
            fetcher.close()
        await conn.close()
    return 1 if failed else 0


def _sources(text: str) -> set[str]:
    """``--sources`` as a set, refusing a name that is no source."""
    sources = {s.strip() for s in text.split(",") if s.strip()}
    unknown = sources - set(SOURCES)
    if unknown or not sources:
        raise argparse.ArgumentTypeError(
            f"unknown source {', '.join(sorted(unknown)) or '(none)'}; "
            f"choose from {', '.join(SOURCES)}"
        )
    return sources


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    ingest_p = sub.add_parser("ingest", help="Fetch and store new documents")
    ingest_p.add_argument("--companies", help="Comma-separated company ids")
    ingest_p.add_argument(
        "--sources",
        default=",".join(SOURCES),
        type=_sources,
        help="Any of edgar (8-K exhibits), mdna, xbrl, ir and proxy (default all)",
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
    if args.command == "ingest" and args.sources & {"edgar", "mdna", "xbrl", "proxy"}:
        identity = os.getenv("EDGAR_IDENTITY")
        if not identity:
            print("EDGAR_IDENTITY is not set (see AGENTS.md)", file=sys.stderr)
            return 2
        from edgar import set_identity

        set_identity(identity)
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
