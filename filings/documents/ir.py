"""Documents on company IR sites that EDGAR does not carry.

Most of the covered companies host their IR site on Q4 Inc, whose public feed
``/feed/FinancialReport.svc/GetFinancialReportList`` lists every quarterly
report with its documents (release, transcript, slides, supplements,
workbooks) as JSON, so one adapter reads them all. ``migrations/data/
ir-sources.csv`` (one per company, ``companies/<ticker>/``) names each
company's IR host.

The fetcher sends an identifying User-Agent (``IR_USER_AGENT``) and one
request at a time. A site that refuses it (several sit behind bot walls) is
logged and skipped: its results are on EDGAR, and nothing here tries to look
like a browser.

A ``page`` source is one document at a fixed URL, for what a company
publishes outside its IR listing: Netflix's half-yearly engagement reports
on its newsroom. Its date is the first date the page's text prints.

Two kinds read IR sites that are not on Q4's feed:

- ``links``: one page that links every quarter's documents (Walmart's
  quarterly results page). The documents are the links whose URL matches
  the source's ``pattern``; each takes its type from the words of its URL
  and its fiscal period from a label in its URL or link text ("FY27 Q3",
  "Q3 2025"), or from a sibling link in the same folder that prints one.
- ``template``: a URL with ``{year}`` and ``{quarter}`` for each fiscal
  quarter from ``from_year`` (Microsoft's investor metrics and call
  transcript pages). A quarter whose page does not exist is skipped.

A site that refuses this client (TSMC and Alphabet behind Cloudflare, ASML
behind Akamai) is read from the Internet Archive's copies instead, which is
what the walls leave a non-browser: ``wayback`` lists every PDF the archive
captured under a URL prefix (its CDX API), keeps those whose URL matches
``pattern`` and prints a fiscal period, and reads each from its raw capture.
The document keeps the company's own URL, which opens in a browser; one file
reachable under several URLs (http and https, two folders) is stored once.
"""

from __future__ import annotations

import csv
import json
import logging
import os
import re
import time
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any, Iterable, Optional
from urllib.parse import unquote, urljoin, urlparse

from filings.core import override_files

from .classify import content_type, ir_type

logger = logging.getLogger(__name__)

#: Each company's IR sources, in ``migrations/data/companies/<ticker>/``.
SOURCES_CSV = "ir-sources.csv"
FEED_PATH = (
    "/feed/FinancialReport.svc/GetFinancialReportList"
    "?LanguageId=1&year=-1&pageSize=-1&pageNumber=0"
)
DEFAULT_USER_AGENT = "stonks-ai document fetcher (research use)"
#: Seconds between two requests to the same host.
REQUEST_INTERVAL = 1.0
#: Hosts that ask for more room: the Internet Archive throttles a client
#: that reads faster than about one capture every few seconds.
HOST_INTERVALS = {"web.archive.org": 4.0}
WAYBACK_CDX = "https://web.archive.org/cdx/search/cdx"
#: The CDX listing of a whole site takes 30 seconds or more to answer, and
#: the archive often answers 503 for a while: seconds to wait for it, how
#: many times to ask, and the pause between two asks.
CDX_TIMEOUT = 180.0
CDX_ATTEMPTS = 4
CDX_PAUSE = 60.0

_QUARTERS = {
    "first quarter": 1,
    "second quarter": 2,
    "third quarter": 3,
    "fourth quarter": 4,
    "q1": 1,
    "q2": 2,
    "q3": 3,
    "q4": 4,
}
_FILE_TYPES = {"pdf": "pdf", "xlsx": "xlsx", "html": "html", "htm": "html"}


@dataclass(frozen=True)
class IrSource:
    company_id: int
    kind: str
    base_url: str
    #: For a ``page`` source: what the document is (``report`` by default);
    #: for a ``template`` source, every document's type.
    document_type: str = ""
    #: For a ``links`` source: the regular expression a document's URL
    #: matches.
    pattern: str = ""
    #: For a ``template`` source: the first fiscal year to try.
    from_year: Optional[int] = None


@dataclass(frozen=True)
class IrDocument:
    """One feed entry worth storing."""

    company_id: int
    url: str
    title: str
    document_type: str
    content_type: str
    fiscal_year: Optional[int]
    fiscal_quarter: Optional[int]
    report_date: Optional[date]
    #: Date the document by the first date its text prints, not the feed.
    dated_by_text: bool = False
    #: A guessed URL (a ``template`` quarter) that may not exist.
    may_be_missing: bool = False
    #: Where the bytes are read when that is not ``url``: an archived copy.
    fetch_url: str = ""
    #: A year's report filed under the next year's (``year_of_title``): it
    #: came out with its own year's results, not the feed's year's.
    reports_on_year: bool = False


def read_sources(path: Optional[Path] = None) -> list[IrSource]:
    """Every company's sources, or one file's (``path``)."""
    if path is None:
        rows = override_files.read_rows(SOURCES_CSV)
    else:
        with open(path, encoding="utf-8") as handle:
            rows = list(csv.DictReader(handle))
    return [
        IrSource(
            int(row["company_id"]),
            row["kind"].strip(),
            row["url"].strip(),
            (row.get("document_type") or "").strip(),
            (row.get("pattern") or "").strip(),
            int(row["from_year"]) if (row.get("from_year") or "").strip() else None,
        )
        for row in rows
        if (row.get("company_id") or "").strip()
        and not row["company_id"].lstrip().startswith("#")
    ]


def _report_date(text: Optional[str]) -> Optional[date]:
    if not text:
        return None
    for fmt in ("%m/%d/%Y %H:%M:%S", "%m/%d/%Y", "%Y-%m-%dT%H:%M:%S"):
        try:
            return datetime.strptime(text.strip(), fmt).date()
        except ValueError:
            continue
    return None


def feed_documents(company_id: int, feed: dict[str, Any]) -> list[IrDocument]:
    """The storable documents of a Q4 feed response.

    A report's year and sub-type ("Third Quarter") are the company's own
    fiscal labels, kept as hints; filings, webcasts and audio are skipped.
    """
    documents = []
    seen = set()
    for report in feed.get("GetFinancialReportListResult") or []:
        quarter = _QUARTERS.get(str(report.get("ReportSubType") or "").lower())
        year = report.get("ReportYear")
        report_date = _report_date(report.get("ReportDate"))
        for doc in report.get("Documents") or []:
            url = str(doc.get("DocumentPath") or "").strip()
            if not url or url in seen:
                continue
            file_type = str(doc.get("DocumentFileType") or "").lower()
            kind = _FILE_TYPES.get(file_type) or content_type(url)
            if kind not in ("pdf", "xlsx", "html"):
                continue
            title = str(doc.get("DocumentTitle") or "")
            doc_type = ir_type(str(doc.get("DocumentCategory") or ""), title)
            if doc_type is None:
                continue
            if kind == "xlsx" and doc_type == "other":
                doc_type = "supplement"
            seen.add(url)
            own_year = year_of_title(title, year) if quarter is None else None
            documents.append(
                IrDocument(
                    company_id=company_id,
                    url=url,
                    title=title,
                    document_type=doc_type,
                    content_type=kind,
                    fiscal_year=own_year or (int(year) if year else None),
                    fiscal_quarter=quarter,
                    report_date=report_date,
                    reports_on_year=own_year is not None,
                )
            )
    return documents


#: A title that opens on its year: "2024 Letter to Shareholders".
_TITLE_YEAR = re.compile(r"\s*((?:19|20)\d\d)\b")


def year_of_title(title: str, report_year: object) -> Optional[int]:
    """The year an annual report's document reports on, where its title
    opens on the year before the report's.

    Amazon's feed files each year's letter and annual report under the next
    year's report, the year of the proxy statement beside them ("2025
    Annual Report" holds the "2024 Letter to Shareholders"), dated December
    31 of that year, so every letter read as the next year's and came out
    with that year's fourth-quarter results (issue 47).
    """
    m = _TITLE_YEAR.match(title)
    if m is None or not str(report_year or "").strip().isdigit():
        return None
    own = int(m.group(1))
    return own if own == int(str(report_year)) - 1 else None


_MONTHS = (
    "january february march april may june july august september october "
    "november december"
).split()
_DAY_MONTH_YEAR = re.compile(
    r"\b(\d{1,2}) (" + "|".join(_MONTHS) + r") (\d{4})\b", re.I
)
_MONTH_DAY_YEAR = re.compile(
    r"\b(" + "|".join(_MONTHS) + r") (\d{1,2}), (\d{4})\b", re.I
)


_EDGAR_FILER = re.compile(r"sec\.gov/Archives/edgar/data/(\d+)/", re.I)


#: A path folder named by an underscore and a hash.
_CACHE_FOLDER = re.compile(r"/_[0-9a-f]{16,}(?=/)", re.I)


def stored_url(url: str) -> str:
    """The URL with a site's cache-busting folder left out: Walmart's IR
    site moved every file from ``/_assets/_ad811fbe.../`` to
    ``/_assets/_...182b0216433ae2d92f/`` in December 2026, and AMD's CDN
    from ``cloudfront.net/_260b459d.../amd/`` to ``.../_242e3bd4.../amd/``,
    the same bytes under a new folder, and each is one document still."""
    return _CACHE_FOLDER.sub("", url)


def edgar_filer(url: str) -> Optional[int]:
    """The CIK an EDGAR document was filed under, from its URL; None off EDGAR."""
    m = _EDGAR_FILER.search(url)
    return int(m.group(1)) if m else None


_ORDINALS = {"first": 1, "second": 2, "third": 3, "fourth": 4}
_QUARTER = r"(first|second|third|fourth)[ -]quarter"
#: The quarter and year a period names: "Third Quarter 2013", "fourth
#: quarter and full year 2023", "first quarter of fiscal 2015", "2012
#: Third Quarter".
_QUARTER_YEAR = re.compile(
    _QUARTER + r"(?:\s+and\s+(?:full|fiscal)[ -]year)?,?\s+(?:of\s+)?"
    r"(?:fiscal\s+(?:year\s+)?)?((?:19|20)\d\d)\b",
    re.I,
)
_YEAR_QUARTER = re.compile(r"\b((?:19|20)\d\d)\s+" + _QUARTER, re.I)
#: A headline that names the period a document reports on: a release's
#: "Reports Results for Third Quarter 2013", a deck's "Third Quarter 2012
#: Earnings Call". Elsewhere a period named in the opening is as often a
#: comparative ("compared with the third quarter of 2025") or a trend
#: table's first column.
_HEADLINE = re.compile(
    r"(?:reports?|reported|announces?|announced)\s+(?:(?:its|financial|record)"
    r"\s+)*results\s+for\s+(?:the\s+)?([^.;]{0,60})"
    r"|([^.;]{0,45})\s+earnings\s+(?:call|webcast|conference)",
    re.I,
)


def stated_period(text: str) -> Optional[tuple[int, int]]:
    """The fiscal year and quarter a document's headline reports on.

    Moody's feed lists its third-quarter 2012 release and deck under 2013
    and 2013's under 2012 (issue 772), so each came out a year off; the
    headline says which is which. A date beside the headline ("February
    13, 2024 Fourth Quarter and Full Year 2023 Earnings Call") is not its
    period.
    """
    text = _MONTH_DAY_YEAR.sub(" ", _DAY_MONTH_YEAR.sub(" ", text))
    for m in _HEADLINE.finditer(text):
        words = m.group(1) or m.group(2)
        found = _QUARTER_YEAR.search(words)
        if found:
            return int(found.group(2)), _ORDINALS[found.group(1).lower()]
        found = _YEAR_QUARTER.search(words)
        if found:
            return int(found.group(1)), _ORDINALS[found.group(2).lower()]
    return None


def page_date(text: str, within: int = 2000) -> Optional[date]:
    """The first date the start of a page prints ("26 February 2025")."""
    head = text[:within]
    found = []
    for m in _DAY_MONTH_YEAR.finditer(head):
        found.append((m.start(), int(m.group(3)), m.group(2), int(m.group(1))))
    for m in _MONTH_DAY_YEAR.finditer(head):
        found.append((m.start(), int(m.group(3)), m.group(1), int(m.group(2))))
    for _, year, month, day in sorted(found):
        try:
            return date(year, _MONTHS.index(month.lower()) + 1, day)
        except ValueError:
            continue
    return None


class Fetcher:
    """Plain HTTP GETs with an identifying User-Agent, spaced per host."""

    def __init__(self, user_agent: Optional[str] = None, timeout: float = 30) -> None:
        import requests

        self.session = requests.Session()
        self.session.headers["User-Agent"] = (
            user_agent or os.getenv("IR_USER_AGENT") or DEFAULT_USER_AGENT
        )
        self.timeout = timeout
        self._last: dict[str, float] = {}
        #: The HTTP status of the last request, or None where it raised
        #: (a timeout, a refused connection), so a caller can tell a
        #: passing failure from a refusal.
        self.last_status: Optional[int] = None

    def close(self) -> None:
        self.session.close()

    def __enter__(self) -> "Fetcher":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def get(
        self, url: str, missing_ok: bool = False, timeout: Optional[float] = None
    ) -> Optional[bytes]:
        """The response body, or None when the site refuses or fails.

        ``missing_ok`` logs a 404 at debug level: a ``template`` source asks
        for quarters that were never published. ``timeout`` replaces the
        fetcher's for this request.
        """
        host = urlparse(url).netloc
        interval = HOST_INTERVALS.get(host, REQUEST_INTERVAL)
        wait = self._last.get(host, 0) + interval - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        self.last_status = None
        try:
            response = self.session.get(
                url, timeout=self.timeout if timeout is None else timeout
            )
        except Exception as e:  # noqa: BLE001
            logger.warning("GET %s failed: %s", url, e)
            return None
        finally:
            self._last[host] = time.monotonic()
        self.last_status = response.status_code
        if response.status_code != 200:
            level = (
                logging.DEBUG
                if missing_ok and response.status_code == 404
                else logging.WARNING
            )
            logger.log(level, "GET %s returned %s; skipped", url, response.status_code)
            return None
        return bytes(response.content)


_HREF = re.compile(
    r"""<a\b[^>]*?href\s*=\s*["']([^"']+)["'][^>]*>(.*?)</a>""", re.I | re.S
)
_TAG = re.compile(r"<[^>]+>")
#: A fiscal period as a URL or link text prints it, with the groups that
#: hold its year and quarter: "FY27 Q3", "Q3 FY2027", "Q3 2025", "2Q26",
#: "2002/Q1", "02Q1", and a year cut with an apostrophe ("Q4 & FY'20").
_PERIOD = (
    (re.compile(r"\bFY\s?'?(\d{4}|\d{2})\W{0,3}Q([1-4])\b", re.I), 1, 2),
    (re.compile(r"\bQ([1-4])\W{0,3}(?:FY\s?'?)?(\d{4}|\d{2})\b", re.I), 2, 1),
    (re.compile(r"(?<!\d)([1-4])Q(\d{4}|\d{2})(?!\d)", re.I), 2, 1),
    (re.compile(r"\b((?:19|20)\d{2})\W{1,3}Q([1-4])\b", re.I), 1, 2),
    (re.compile(r"(?<![A-Za-z0-9])(\d{2})Q([1-4])(?![A-Za-z0-9])", re.I), 1, 2),
)
#: A fiscal year named alone, with no quarter: "FY 2021 Business Update",
#: "Q4 & FY'20 ..." aside. A year's report comes out with its fourth quarter.
_FISCAL_YEAR = re.compile(r"\bFY\W{0,3}((?:19|20)\d{2}|\d{2})\b", re.I)


def _year(text: str) -> int:
    return int(text) + 2000 if len(text) == 2 else int(text)


def link_period(text: str) -> tuple[Optional[int], Optional[int]]:
    """(fiscal year, quarter) a URL or link text prints, else (None, None)."""
    words = re.sub(r"[_+]|%20", " ", text)
    for pattern, year, quarter in _PERIOD:
        m = pattern.search(words)
        if m:
            return _year(m.group(year)), int(m.group(quarter))
    m = _FISCAL_YEAR.search(words)
    if m:
        return _year(m.group(1)), 4
    return None, None


def _url_words(url: str) -> str:
    """A URL's path as words: "earnings_release/Earnings+Release+(FY27+Q2).pdf",
    "4Q00EarningsRelease.pdf"."""
    path = unquote(urlparse(url).path)
    path = re.sub(r"(?<=[a-z])(?=[A-Z])", " ", path)  # "ManagementReport"
    return re.sub(r"[_+/\-]+", " ", path)


def page_links(source: IrSource, page: str) -> list[IrDocument]:
    """The documents a ``links`` source's page links to.

    A link with no period of its own takes the period of another link in its
    folder, the URL less its last two parts (Walmart files each quarter
    under one numbered folder, its buy-side call transcript unlabelled).
    """
    pattern = re.compile(source.pattern, re.I) if source.pattern else None
    found: list[tuple[str, str, Optional[int], Optional[int]]] = []
    seen = set()
    for href, inner in _HREF.findall(page):
        # A file name with spaces ("/files/Palantir Q3 2023 Business Update.pdf")
        # is stored as the URL a browser requests.
        url = urljoin(source.base_url, href.strip()).replace(" ", "%20")
        if url in seen or (pattern and not pattern.search(url)):
            continue
        if content_type(url) not in ("pdf", "xlsx", "html"):
            continue
        seen.add(url)
        label = re.sub(r"\s+", " ", _TAG.sub(" ", inner)).strip()
        year, quarter = link_period(f"{unquote(url)} {label}")
        found.append((url, label, year, quarter))
    folders: dict[str, tuple[int, int]] = {}
    for url, _, year, quarter in found:
        if year and quarter:
            folders.setdefault(url.rsplit("/", 2)[0], (year, quarter))
    documents = []
    for url, label, year, quarter in found:
        if not (year and quarter):
            year, quarter = folders.get(url.rsplit("/", 2)[0], (None, None))
        doc_type = ir_type("", f"{_url_words(url)} {label}")
        if doc_type is None:
            continue
        documents.append(
            IrDocument(
                company_id=source.company_id,
                url=url,
                title=label,
                document_type=doc_type,
                content_type=content_type(url) or "html",
                fiscal_year=year,
                fiscal_quarter=quarter,
                report_date=None,
            )
        )
    return documents


def template_documents(source: IrSource, until_year: int) -> list[IrDocument]:
    """A ``template`` source's URL for each fiscal quarter, from_year on."""
    first = source.from_year or until_year
    return [
        IrDocument(
            company_id=source.company_id,
            url=source.base_url.format(year=year, quarter=quarter),
            title="",
            document_type=source.document_type or "other",
            content_type=content_type(source.base_url) or "html",
            fiscal_year=year,
            fiscal_quarter=quarter,
            report_date=None,
            may_be_missing=True,
        )
        for year in range(first, until_year + 1)
        for quarter in (1, 2, 3, 4)
    ]


def archived_documents(source: IrSource, listing: str) -> list[IrDocument]:
    """The documents of a ``wayback`` source from its CDX listing.

    ``listing`` is the CDX API's text output, "timestamp original" a line.
    The latest capture of each file name wins. A capture's URL may carry a
    query string (``?cache=73b37ac``, a referrer's ``?ref=``): the document
    is stored under the URL without it, and read from the capture as it was
    made, since the archive holds no capture of the bare URL for some files
    (Alphabet's 2018 third-quarter transcript, only under ``?cache=``).
    """
    pattern = re.compile(source.pattern, re.I) if source.pattern else None
    latest: dict[str, tuple[str, str, str]] = {}
    for line in listing.splitlines():
        parts = line.split()
        if len(parts) != 2:
            continue
        timestamp, captured = parts
        original = captured.split("?")[0]
        if pattern and not pattern.search(unquote(original)):
            continue
        name = unquote(original.rsplit("/", 1)[-1]).lower()
        if name not in latest or latest[name][0] < timestamp:
            latest[name] = (timestamp, original, captured)
    documents = []
    for timestamp, original, captured in sorted(latest.values(), key=lambda v: v[1]):
        year, quarter = link_period(unquote(original))
        if not (year and quarter):
            continue
        doc_type = ir_type("", _url_words(original))
        if doc_type is None:
            continue
        documents.append(
            IrDocument(
                company_id=source.company_id,
                url=original.replace("http://", "https://", 1),
                title=unquote(original.rsplit("/", 1)[-1]),
                document_type=doc_type,
                content_type=content_type(original) or "pdf",
                fiscal_year=year,
                fiscal_quarter=quarter,
                report_date=None,
                fetch_url=f"https://web.archive.org/web/{timestamp}id_/{captured}",
            )
        )
    return documents


def _q4_documents(source: IrSource, fetcher: Fetcher) -> list[IrDocument]:
    body = fetcher.get(source.base_url.rstrip("/") + FEED_PATH)
    if body is None:
        return []
    try:
        feed = json.loads(body)
    except ValueError:
        logger.warning("%s did not return JSON; skipped", source.base_url)
        return []
    return feed_documents(source.company_id, feed)


def _page_document(source: IrSource, fetcher: Fetcher) -> list[IrDocument]:
    return [
        IrDocument(
            company_id=source.company_id,
            url=source.base_url,
            title="",
            document_type=source.document_type or "report",
            content_type=content_type(source.base_url) or "html",
            fiscal_year=None,
            fiscal_quarter=None,
            report_date=None,
            dated_by_text=True,
        )
    ]


def _linked_documents(source: IrSource, fetcher: Fetcher) -> list[IrDocument]:
    body = fetcher.get(source.base_url)
    return page_links(source, body.decode("utf-8", "replace")) if body else []


def _template_quarters(source: IrSource, fetcher: Fetcher) -> list[IrDocument]:
    return template_documents(source, date.today().year + 1)


def _archived(source: IrSource, fetcher: Fetcher) -> list[IrDocument]:
    query = (
        f"{WAYBACK_CDX}?url={source.base_url}&output=txt&collapse=urlkey"
        "&filter=statuscode:200&filter=mimetype:application/pdf"
        "&fl=timestamp,original&limit=50000"
    )
    for attempt in range(CDX_ATTEMPTS):
        if attempt:
            time.sleep(CDX_PAUSE)
        body = fetcher.get(query, timeout=CDX_TIMEOUT)
        if body is not None:
            return archived_documents(source, body.decode("utf-8", "replace"))
        if not _transient(fetcher.last_status):
            # A refusal (400 for a malformed prefix, 403, 404) answers the
            # same a minute later: asking again only holds up the ingest.
            return []
    return []


def _transient(status: Optional[int]) -> bool:
    """A failure that asking again may get past: a timeout or a dropped
    connection (no status), too many requests, or a server error."""
    return status is None or status == 429 or status >= 500


#: How each kind of ``ir-sources.csv`` row lists its documents.
_KINDS = {
    "q4": _q4_documents,
    "page": _page_document,
    "links": _linked_documents,
    "template": _template_quarters,
    "wayback": _archived,
}
#: The kinds an ``ir-sources.csv`` row may name; ``make overrides-check``
#: refuses another, which :func:`discover` would skip.
KINDS = frozenset(_KINDS)


def discover(sources: Iterable[IrSource], fetcher: Fetcher) -> list[IrDocument]:
    """Every document the sources list, as each kind reads its source; a
    source the fetcher cannot read lists nothing."""
    documents = []
    for source in sources:
        lister = _KINDS.get(source.kind)
        if lister is None:
            logger.info("IR source kind %r is not supported yet", source.kind)
            continue
        found = lister(source, fetcher)
        logger.info("%s (%s): %s documents", source.base_url, source.kind, len(found))
        documents.extend(found)
    return documents
