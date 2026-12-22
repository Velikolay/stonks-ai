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
- before 2011, an 8-K that lists only other events and exhibits (Items 5,
  7 and 9 before August 2004, 8.01 and 9.01 after) when the text of one of
  its Exhibit 99 documents reads like results: Costco furnished four
  quarters' releases that way, its fourth quarter of fiscal 2009 under
  Item 8.01 (``reads_like_results``, checked once downloaded);
- an 8-K with exhibits (Item 9.01) filed about a quarter after the earnings
  8-K before a gap of more than four months between two, when the text of
  one of its Exhibit 99 documents reads like results: Broadcom's first
  quarter of fiscal 2011 came under Item 2.01;
- for a foreign filer, every 6-K with an exhibit whose description or file
  name reads like results (ASML's releases, TSMC's presentations), and a
  6-K whose documents are described by nothing but their type, when the
  text of one reads like results: until 2023 TSMC furnished its earnings
  presentation as the body of a 6-K described only as "FORM 6-K", and until
  about 2016 ASML its release and statements as "EX-99.1" to "EX-99.3"
  (``reads_like_results``, checked once the documents are downloaded).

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
#: The items of an 8-K that furnishes only an exhibit or an other event:
#: before 2011 some filers furnished a quarter's release under them.
_EXHIBIT_ITEMS = {"5", "7", "9", "8.01", "9.01"}
#: A Regulation FD 8-K this close to an earnings 8-K belongs to it.
NEAR_EARNINGS_DAYS = 3
#: Earnings 8-Ks further apart than this leave a quarter out.
_QUARTER_GAP_DAYS = 120
#: An 8-K filed this close to a quarter after the earnings 8-K before a gap
#: (or before the one after it) may be the missing quarter's.
_QUARTER_DAYS, _QUARTER_SLACK = 91, 25

_RESULTS = re.compile(
    r"result|earning|quarter|financial|press release|management report|"
    r"presentation|guidance",
    re.I,
)
#: A results document's own words, read after a 6-K's cover page: the title
#: of an earnings presentation, management report or release. A monthly
#: revenue report or a board resolution prints none of them. A title broken
#: over two lines is one title: TSMC's third-quarter 2012 release heads
#: "TSMC Reports Third" over "Quarter EPS of NT$1.90". A fourth quarter's
#: title names the year beside it, hyphenated or not ("2012 Fourth Quarter
#: and Full Year Results", "fourth-quarter and full-year results", "2003 Q4
#: and Annual Results"), and a half year's too ("SECOND-HALF AND ANNUAL
#: RESULTS FOR 2002"): ASML's. A fiscal year may stand between the quarter
#: and its results ("First Quarter Fiscal Year 2011 Financial Results",
#: Broadcom's).
_RESULTS_TEXT = re.compile(
    r"(?:first|second|third|fourth|[1-4](?:st|nd|rd|th))[\s-]+quarter\s+"
    r"(?:(?:of\s+)?fiscal\s+(?:year\s+)?)?"
    r"(?:\d{4}\s+)?(?:and\s+(?:\d{4}\s+)?(?:full[\s-]+year|annual|"
    r"fiscal\s+year(?:\s+\d{4})?)\s+)?"
    r"(?:earnings|results|eps|financial\s+results)|"
    r"(?:first|second)[\s-]+half\s+(?:\d{4}\s+)?"
    r"(?:and\s+(?:\d{4}\s+)?(?:full[\s-]+year|annual)\s+)?results|"
    r"\bQ[1-4]\s+and\s+(?:\d{4}\s+)?(?:full[\s-]+year|annual)\s+results|"
    r"quarter(?:ly)?\s+earnings\s+conference|management\s+report|"
    r"\b[1-4]Q\d{2}\s+(?:financial\s+results|earnings)|"
    r"(?:reports?|releases?)\s+(?:its\s+)?(?:first|second|third|fourth)\s+quarter|"
    # The release's opening, where its headline names no results: "today
    # announced financial results for its fourth quarter and fiscal year"
    # (Amazon's Q4 2002, headed "... announces 28% sales growth ..."). Past
    # tense only, so a notice that results will be announced is none.
    r"(?:announced|reported)\s+(?:its\s+)?(?:financial\s+)?results\s+for\s+"
    r"(?:its\s+|the\s+)?(?:first|second|third|fourth)[\s-]+quarter|"
    r"reports?\s+q[1-4]\b|"
    # A quarter's statements: "Summary U.S. GAAP Consolidated Statements of
    # Operations ... Three months ended" (ASML's EX-99.3), its footnote mark
    # run into the name ("Operations1"), the heading and the columns on lines
    # of their own in a text exhibit.
    r"consolidated\s+(?:statements?\s+of\s+(?:operations|income|profit\s+or\s+loss)|"
    r"income\s+statement)[\s\S]{0,80}three\s+months\s+ended",
    re.I,
)
#: The cover of a 6-K ends at its signature block.
_COVER_END = re.compile(r"duly authorized", re.I)
#: A monthly sales report's title.
_MONTHLY_REPORT = re.compile(r"monthly\s+(?:sales|revenue)\s+report", re.I)
#: The cover's last question, on Rule 12g3-2(b), and its answer: where a
#: 6-K that signs at its end starts its own text. The question's closing
#: parenthesis is on its line ("12g3-2(b): 82: ___.)"); a cover that prints
#: none must not reach into the document for one ("Hsinchu (TSE: 2330)").
_COVER_QUESTION = re.compile(r"12g3-2\(b\)(?:[^)\n]{0,60}\))?", re.I)
#: Words after the signature block below which nothing follows it: the
#: signer's name, title and date.
_SIGNATURE_WORDS = 60
#: Bump when ``reads_like_results`` changes what it keeps: 6-Ks it rejected
#: are remembered per version, so a new rule reads them again. 4: TSMC's
#: titles over two lines and ASML's full-year and half-year titles, each
#: of which had remembered its own rejections as 3, read together. 5: a
#: fiscal year between the quarter and its results, and the 8-Ks a missing
#: quarter's earnings 8-K leaves to their text (``_fills_gap``). 6: a
#: release that opens "announced financial results for its fourth quarter".
RESULTS_TEXT_VERSION = 6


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
    #: Kept only if the filing's text reads like results
    #: (``reads_like_results``): a 6-K whose documents' index entries say
    #: nothing about them. One document that reads like results keeps all.
    check_text: bool = False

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


def _exhibit_items_only(items: str) -> bool:
    found = {i.strip() for i in (items or "").split(",") if i.strip()}
    return bool(found) and found <= _EXHIBIT_ITEMS


def candidate_filings(filings: Iterable[FilingRef]) -> list[tuple[FilingRef, str]]:
    """The filings to read, each with why: earnings, near_earnings, legacy,
    exhibits, gap, 6-K."""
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
        elif f.filing_date < ITEMS_RELIABLE_FROM and _exhibit_items_only(f.items):
            picked.append((f, "exhibits"))
        elif (
            f.filing_date >= ITEMS_RELIABLE_FROM
            and "9.01" in (f.items or "")
            and _fills_gap(f.filing_date, earnings_dates)
        ):
            # Only where item lists name every earnings 8-K: before 2011
            # gaps are common and say nothing.
            picked.append((f, "gap"))
    return picked


def _fills_gap(day: date, earnings_dates: list[date]) -> bool:
    """Whether an 8-K filed on ``day`` sits where a quarter's earnings 8-K
    is missing: between two earnings 8-Ks more than four months apart, about
    a quarter after the one before or before the one after. Broadcom
    furnished its first quarter of fiscal 2011 under Item 2.01 (the
    completion of an acquisition), with the release as Exhibit 99.1."""
    before = [d for d in earnings_dates if d < day]
    after = [d for d in earnings_dates if d > day]
    if not before or not after:
        return False
    previous, following = before[-1], after[0]
    if (following - previous).days <= _QUARTER_GAP_DAYS:
        return False
    return any(
        abs(days - _QUARTER_DAYS) <= _QUARTER_SLACK
        for days in ((day - previous).days, (following - day).days)
    )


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
    check_text = False
    if reason == "6-K" and not exhibits:
        exhibits = [
            d
            for d in documents
            if d.type.upper().startswith("6-K") and content_type(d.name)
        ]
    described = any(_RESULTS.search(f"{d.description} {d.name}") for d in exhibits)
    if reason == "6-K" and not described:
        # Exhibits described only as "EX-99.1" (ASML until 2016, TSMC's
        # bodies until 2023): their text decides, after download.
        check_text = True
    elif reason == "legacy" and not described:
        return []
    elif reason in ("exhibits", "gap"):
        # Other events and exhibits are mostly no results (a dividend, a
        # debt offering): the text decides, after download.
        check_text = True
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
                check_text=check_text,
            )
        )
    return refs


def reads_like_results(text: str, within: int = 3000) -> Optional[str]:
    """The document type of a 6-K body that reads like results, else None.

    Only the document's own text is read, where its title is: "2018 Fourth
    Quarter Earnings Conference" is a deck, and so is an "Investor
    Conference", "Management Report" a supplement, anything else a release;
    a monthly sales report is none.
    """
    head = _own_text(text)[:within]
    if _MONTHLY_REPORT.search(head[:200]):
        # "TSMC Monthly Sales Report - March 2005" names the quarter's
        # results conference, and is no results.
        return None
    found = _RESULTS_TEXT.search(head)
    if found is None:
        return None
    title = head[: found.end() + 40].lower()
    if re.search(r"(?:earnings|investor)\s+conference", title):
        return "deck"
    if re.search(r"management\s+report", title) or "consolidated" in (
        found.group(0).lower()
    ):
        return "supplement"
    return "release"


def _own_text(text: str) -> str:
    """A 6-K body without its cover: what follows the signature block, or,
    where the signature closes the document, what lies between the cover's
    questions and it. TSMC's 6-Ks to 2010 put the release or the management
    report first and sign at the end."""
    cover = _COVER_END.search(text)
    if cover is None:
        return text
    after = text[cover.end() :]
    if len(after.split()) > _SIGNATURE_WORDS:
        return after
    questions = list(_COVER_QUESTION.finditer(text, 0, cover.start()))
    if not questions:
        return after
    return text[questions[-1].end() : cover.start()]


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
