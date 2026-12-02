"""Documents on company IR sites that EDGAR does not carry.

Most of the covered companies host their IR site on Q4 Inc, whose public feed
``/feed/FinancialReport.svc/GetFinancialReportList`` lists every quarterly
report with its documents (release, transcript, slides, supplements,
workbooks) as JSON, so one adapter reads them all. ``migrations/data/
ir-sources.csv`` names each company's IR host.

The fetcher sends an identifying User-Agent (``IR_USER_AGENT``) and one
request at a time. A site that refuses it (several sit behind bot walls) is
logged and skipped: its results are on EDGAR, and nothing here tries to look
like a browser.

A ``page`` source is one document at a fixed URL, for what a company
publishes outside its IR listing: Netflix's half-yearly engagement reports
on its newsroom. Its date is the first date the page's text prints.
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
from urllib.parse import urlparse

from .classify import content_type, ir_type

logger = logging.getLogger(__name__)

SOURCES_CSV = (
    Path(__file__).resolve().parents[2] / "migrations" / "data" / "ir-sources.csv"
)
FEED_PATH = (
    "/feed/FinancialReport.svc/GetFinancialReportList"
    "?LanguageId=1&year=-1&pageSize=-1&pageNumber=0"
)
DEFAULT_USER_AGENT = "stonks-ai document fetcher (research use)"
#: Seconds between two requests to the same host.
REQUEST_INTERVAL = 1.0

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
    #: For a ``page`` source: what the document is (``report`` by default).
    document_type: str = ""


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


def read_sources(path: Path = SOURCES_CSV) -> list[IrSource]:
    with open(path, encoding="utf-8") as handle:
        return [
            IrSource(
                int(row["company_id"]),
                row["kind"].strip(),
                row["url"].strip(),
                (row.get("document_type") or "").strip(),
            )
            for row in csv.DictReader(handle)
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
            documents.append(
                IrDocument(
                    company_id=company_id,
                    url=url,
                    title=title,
                    document_type=doc_type,
                    content_type=kind,
                    fiscal_year=int(year) if year else None,
                    fiscal_quarter=quarter,
                    report_date=report_date,
                )
            )
    return documents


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

    def close(self) -> None:
        self.session.close()

    def __enter__(self) -> "Fetcher":
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def get(self, url: str) -> Optional[bytes]:
        """The response body, or None when the site refuses or fails."""
        host = urlparse(url).netloc
        wait = self._last.get(host, 0) + REQUEST_INTERVAL - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        try:
            response = self.session.get(url, timeout=self.timeout)
        except Exception as e:  # noqa: BLE001
            logger.warning("GET %s failed: %s", url, e)
            return None
        finally:
            self._last[host] = time.monotonic()
        if response.status_code != 200:
            logger.warning("GET %s returned %s; skipped", url, response.status_code)
            return None
        return bytes(response.content)


def discover(sources: Iterable[IrSource], fetcher: Fetcher) -> list[IrDocument]:
    """Every listed document of every Q4 source the fetcher can read."""
    documents = []
    for source in sources:
        if source.kind == "page":
            documents.append(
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
            )
            continue
        if source.kind != "q4":
            logger.info("IR source kind %r is not supported yet", source.kind)
            continue
        body = fetcher.get(source.base_url.rstrip("/") + FEED_PATH)
        if body is None:
            continue
        try:
            feed = json.loads(body)
        except ValueError:
            logger.warning("%s did not return JSON; skipped", source.base_url)
            continue
        found = feed_documents(source.company_id, feed)
        logger.info("%s: %s documents listed", source.base_url, len(found))
        documents.extend(found)
    return documents
