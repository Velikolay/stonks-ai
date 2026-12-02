"""Earnings exhibits on EDGAR: which 8-Ks and 6-Ks to read, and their documents.

Only the cover of an earnings 8-K is tagged; the release, letter, CFO
commentary or deck sits in its Exhibit 99 documents as HTML. The filings that
carry them:

- every 8-K with Item 2.02 (Results of Operations), or the legacy Item 12
  used before August 2004;
- an 8-K with Item 7.01 (Regulation FD) filed within three days of one, where
  some filers furnish the deck or supplement separately;
- before 2011, an 8-K whose items metadata is empty (EDGAR's item list is
  unreliable for old filings) when one of its Exhibit 99 descriptions reads
  like results;
- for a foreign filer, every 6-K with an exhibit whose description or file
  name reads like results (ASML's releases, TSMC's presentations).

Each filing's index page gives its documents' types, descriptions and sizes,
so a filing is classified before any document is downloaded.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import date
from typing import Any, Iterable, Iterator, Optional

from .classify import content_type, exhibit_type

logger = logging.getLogger(__name__)

SEC_ARCHIVES = "https://www.sec.gov/Archives/edgar/data"

#: Item 12 carried results until 8-K items were renumbered on 23 August 2004.
LEGACY_ITEMS_UNTIL = date(2004, 8, 23)
#: EDGAR's items metadata is unreliable before this date.
ITEMS_RELIABLE_FROM = date(2011, 1, 1)
#: A Regulation FD 8-K this close to an earnings 8-K belongs to it.
NEAR_EARNINGS_DAYS = 3

_RESULTS = re.compile(
    r"result|earning|quarter|financial|press release|management report|"
    r"presentation|guidance",
    re.I,
)


@dataclass(frozen=True)
class FilingRef:
    """An 8-K or 6-K from a company's filing list."""

    cik: int
    accession: str
    form: str
    filing_date: date
    items: str


@dataclass(frozen=True)
class IndexDocument:
    """One document of a filing, as its index page lists it."""

    sequence: str
    type: str
    description: str
    name: str
    size: int


@dataclass(frozen=True)
class ExhibitRef:
    """A document worth storing, with what is known before downloading it."""

    filing: FilingRef
    exhibit_type: str
    description: str
    name: str
    size: int
    document_type: str
    content_type: str

    @property
    def url(self) -> str:
        return (
            f"{SEC_ARCHIVES}/{self.filing.cik}/"
            f"{self.filing.accession.replace('-', '')}/{self.name}"
        )


def _is_earnings(filing: FilingRef) -> bool:
    items = filing.items or ""
    if "2.02" in items:
        return True
    return filing.filing_date < LEGACY_ITEMS_UNTIL and bool(re.search(r"\b12\b", items))


def candidate_filings(filings: Iterable[FilingRef]) -> list[tuple[FilingRef, str]]:
    """The filings to read, each with why: earnings, near_earnings, legacy, 6-K."""
    filings = sorted(filings, key=lambda f: (f.filing_date, f.accession))
    earnings_dates = [f.filing_date for f in filings if _is_earnings(f)]
    picked = []
    for f in filings:
        if f.form.startswith("6-K"):
            picked.append((f, "6-K"))
        elif _is_earnings(f):
            picked.append((f, "earnings"))
        elif "7.01" in (f.items or "") and any(
            abs((f.filing_date - d).days) <= NEAR_EARNINGS_DAYS for d in earnings_dates
        ):
            picked.append((f, "near_earnings"))
        elif not (f.items or "").strip() and f.filing_date < ITEMS_RELIABLE_FROM:
            picked.append((f, "legacy"))
    return picked


def exhibits_of(
    filing: FilingRef, reason: str, documents: Iterable[IndexDocument]
) -> list[ExhibitRef]:
    """The documents of a candidate filing that hold its results.

    Exhibit 99 documents in a format the extractor reads. A legacy 8-K or a
    6-K is kept only when one of those reads like results; a 6-K with no
    exhibits keeps its main document when that does.
    """
    documents = list(documents)
    exhibits = [
        d
        for d in documents
        if d.type.upper().startswith("EX-99") and content_type(d.name)
    ]
    if reason == "6-K" and not exhibits:
        exhibits = [
            d
            for d in documents
            if d.type.upper().startswith("6-K") and content_type(d.name)
        ]
    if reason in ("legacy", "6-K") and not any(
        _RESULTS.search(f"{d.description} {d.name}") for d in exhibits
    ):
        return []
    refs = []
    for d in exhibits:
        kind = content_type(d.name)
        assert kind is not None
        refs.append(
            ExhibitRef(
                filing=filing,
                exhibit_type=d.type.upper(),
                description=d.description,
                name=d.name,
                size=d.size,
                document_type=exhibit_type(d.type, d.description, d.name),
                content_type=kind,
            )
        )
    return refs


def list_filings(cik: int) -> list[FilingRef]:
    """Every 8-K and 6-K of a CIK, from EDGAR's submissions metadata."""
    from edgar import Company

    frame = Company(cik).get_filings(form=["8-K", "8-K/A", "6-K", "6-K/A"]).to_pandas()
    refs = []
    for row in frame.itertuples():
        refs.append(
            FilingRef(
                cik=cik,
                accession=str(row.accession_number),
                form=str(row.form),
                filing_date=date.fromisoformat(str(row.filing_date)[:10]),
                items=str(getattr(row, "items", "") or ""),
            )
        )
    return refs


def index_documents(filing: FilingRef) -> list[IndexDocument]:
    """A filing's documents, from its index page (no document is downloaded)."""
    from edgar import find

    found: Any = find(filing.accession)
    documents = []
    for a in found.homepage.attachments.documents:
        documents.append(
            IndexDocument(
                sequence=str(a.sequence_number or ""),
                type=str(a.document_type or ""),
                description=str(a.description or ""),
                name=str(a.document or ""),
                size=int(a.size or 0),
            )
        )
    return documents


def download(url: str) -> bytes:
    """A document's bytes through edgartools' throttled, cached HTTP client.

    The bytes as served: ``download_file`` returns an ``.htm`` or ``.txt``
    as text whatever it is asked, decoded as UTF-8 because EDGAR names no
    charset, so a Windows-1252 exhibit's curly quotes came back as U+FFFD and
    the stored document was not the filed one.
    """
    from edgar import httprequests

    response = httprequests.get_with_retry(url)
    httprequests.inspect_response(response)
    return bytes(response.content)


def discover(
    ciks: Iterable[int], known_accessions: Optional[set[str]] = None
) -> Iterator[ExhibitRef]:
    """Every results exhibit of the CIKs, skipping filings already read.

    A filing is read when any of its documents is stored, so a re-run costs
    one listing per CIK and one index page per new filing. A filing listed
    under two of the CIKs (co-registrants) is read once, under the first.
    """
    known = set(known_accessions or ())
    for cik in ciks:
        try:
            filings = list_filings(cik)
        except Exception:  # noqa: BLE001 - one CIK failing must not stop the run
            logger.exception("Listing filings of CIK %s failed", cik)
            continue
        for filing, reason in candidate_filings(filings):
            if filing.accession in known:
                continue
            try:
                documents = index_documents(filing)
            except Exception:  # noqa: BLE001
                logger.warning("Index of %s failed", filing.accession, exc_info=True)
                continue
            known.add(filing.accession)
            yield from exhibits_of(filing, reason, documents)
