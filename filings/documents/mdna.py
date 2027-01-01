"""MD&A sections of 10-Q, 10-K and 20-F filings.

Management's discussion is Part I Item 2 of a 10-Q and Item 7 of a 10-K; a
foreign filer's 20-F calls it Item 5, Operating and Financial Review and
Prospects, up to Item 6 (TSMC and ASML file no quarterly report). It
prints the operating metrics a release may leave out (Alphabet's paid clicks
and TAC from 2020, when its release stopped printing them), in tables the
release parser already reads.

Each filing's primary document is downloaded through edgartools' cache and
only the section is stored: from its heading to the next item's heading
(Item 3 or 4 of a 10-Q, Item 7A or 8 of a 10-K, Item 6 of a 20-F). The table
of contents names the same headings, so the heading followed by the longest
section wins.

A 10-K whose Item 7 only refers to the annual report filed as its Exhibit
13 ("The information required by this item is incorporated by reference
to ... Such information is included in Exhibit 13", Walmart's 10-Ks to
fiscal 2017) has its MD&A read from that exhibit, from the section's
heading to the financial statements or the auditor's report
(:func:`by_reference`).
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import date
from typing import Any, Iterator, Optional

from lxml import html as lxml_html

from .edgar import SEC_ARCHIVES
from .text import parse_html

logger = logging.getLogger(__name__)

FORMS = ("10-Q", "10-K", "20-F")

_APOSTROPHE = r"[’'`]?"
_STARTS = {
    "10-Q": re.compile(
        rf"^item\s*2\s*[.:\-–—]?\s*management{_APOSTROPHE}s?\s+discussion", re.I
    ),
    "10-K": re.compile(
        rf"^item\s*7\s*[.:\-–—]?\s*management{_APOSTROPHE}s?\s+discussion", re.I
    ),
    "20-F": re.compile(
        # The item number is often set apart from its title (TSMC from 2019),
        # so the title alone starts the section too.
        r"^(?:item\s*5\s*[.:\-–—]?\s*)?operating\s+and\s+financial\s+reviews?",
        re.I,
    ),
}
_ENDS = {
    # "Qualitative and Quantitative Disclosures" too (Palantir's 2021
    # filings).
    "10-Q": re.compile(
        r"^item\s*(?:3|4)\s*[.:\-–—]?\s*(?:qua(?:nti|li)tative|controls)", re.I
    ),
    "10-K": re.compile(
        r"^item\s*(?:7a|8)\s*[.:\-–—]?\s*"
        r"(?:qua(?:nti|li)tative|financial\s+statements)",
        re.I,
    ),
    "20-F": re.compile(
        r"^(?:item\s*6\s*[.:\-–—]?\s*)?directors,?\s+senior\s+management", re.I
    ),
    # An annual report runs on from its MD&A to the statements, or to the
    # reports on them that open that part.
    "EX-13": re.compile(
        r"^(?:consolidated\s+statements?\s+of\s+(?:income|operations|earnings)|"
        r"consolidated\s+balance\s+sheets?|"
        r"report\s+of\s+independent\s+registered|"
        rf"management{_APOSTROPHE}s?\s+report\s+(?:to\s+(?:our\s+)?shareholders|on\s+internal))",
        re.I,
    ),
}
_STARTS["EX-13"] = re.compile(
    # Walmart's annual reports from fiscal 2014 number it "Item 2.".
    rf"^(?:item\s*\d+[a-z]?\s*[.:\-–—]?\s*)?management{_APOSTROPHE}s?\s+"
    r"discussion\s+and\s+analysis",
    re.I,
)
#: An Item 7 that only points to the annual report filed as Exhibit 13:
#: "... is included in Exhibit 13", "... in an exhibit to this Annual
#: Report" (Walmart to fiscal 2013), "... from Exhibit (13), from the 2009
#: Annual Report to Shareholders" (McGraw-Hill).
_BY_REFERENCE = re.compile(r"incorporated\s+(?:herein\s+)?by\s+reference", re.I)
_ANNUAL_REPORT = re.compile(
    r"\bexhibit\s*\(?13\)?|\bin\s+an\s+exhibit\b|"
    r"annual\s+report\s+to\s+(?:share|stock)holders",
    re.I,
)
#: Longer than that, the section holds a discussion of its own; no longer,
#: it is a reference to the annual report or a table of contents' entry
#: (:func:`is_stub`).
_BY_REFERENCE_CHARS = 3000
#: Elements that start a line; a heading is the text of one with no other
#: such element inside. A table cell is not one, so a heading set in a table
#: row ("Item 2." | "Management's Discussion ...") reads as that row.
BLOCKS = {"p", "div", "tr", "h1", "h2", "h3", "h4", "h5", "h6", "li", "center"}
_HEADING_CHARS = 250
_BARE_ITEM = re.compile(r"item\s*\d+[a-z]?\s*[.:]?", re.I)


#: The version of the section rule (``section_html``): a filing older than
#: the company's first XBRL filing in which it found no MD&A is remembered
#: per version, so a re-run does not download it again, and a change to the
#: rule that could find more raises it.
#: Version 3 reads an item number set in a table cell of its own before
#: the heading (:func:`_row_item`) and "Qualitative and Quantitative"
#: as the end of a 10-Q's or 10-K's MD&A.
SECTION_VERSION = 3


@dataclass(frozen=True)
class FilingDocument:
    """A 10-Q or 10-K's primary document."""

    cik: int
    accession: str
    form: str
    filing_date: date
    name: str
    #: The period the filing reports on, from EDGAR's listing: a filing
    #: older than the company's first XBRL filing is placed by it.
    report_date: Optional[date] = None

    @property
    def url(self) -> str:
        return (
            f"{SEC_ARCHIVES}/{self.cik}/"
            f"{self.accession.replace('-', '')}/{self.name}"
        )


def _headings(root: Any) -> list[tuple[int, Any, str]]:
    """(document order, element, text) of every short line of the document."""
    out = []
    for i, el in enumerate(root.iter()):
        if not isinstance(el.tag, str) or el.tag.lower() not in BLOCKS:
            continue
        if any(
            isinstance(d.tag, str) and d.tag.lower() in BLOCKS
            for d in el.iterdescendants()
        ):
            continue
        text = re.sub(r"\s+", " ", el.text_content() or "").strip()
        if 0 < len(text) <= _HEADING_CHARS:
            out.append((i, el, text))
    return out


def _bounds(root: Any, form: str) -> Optional[tuple[Any, Any]]:
    """The section's first and end elements, or None when it is not found."""
    base = form.split("/")[0]
    return bounds(root, _STARTS[base], _ENDS[base])


def _row_text(el: Any, text: str) -> str:
    """The whole text of the table row a bare item line sits in, where the
    row prints more after it, else "": McGraw-Hill's 10-Ks set "Item 1." in
    one cell and "Business" in the next, which is no line of its own, so the
    line after it was a bullet (issue 512)."""
    row = next(
        (
            a
            for a in el.iterancestors()
            if isinstance(a.tag, str) and a.tag.lower() == "tr"
        ),
        None,
    )
    if row is None:
        return ""
    full = re.sub(r"\s+", " ", row.text_content() or "").strip()
    if re.search(r"\d$", full):
        # A table of contents' row ends in the item's page.
        return ""
    return full if full.startswith(text) and len(full) > len(text) else ""


def _row_item(el: Any, text: str) -> Optional[tuple[Any, str]]:
    """The table row a line sits in and the row's text, where a cell before
    the line holds the item number alone, else None: Palantir's 2020-2021
    10-Qs and 10-K set "ITEM 2." in a cell of its own and the title in a
    paragraph of the next ("MANAGEMENT'S DISCUSSION AND ANALYSIS ..."), so
    the item's heading read as its title alone and only the table of
    contents named the item (issue 633). The row is the heading: the
    section starts at it and ends before the next item's."""
    row = next(
        (
            a
            for a in el.iterancestors()
            if isinstance(a.tag, str) and a.tag.lower() == "tr"
        ),
        None,
    )
    if row is None:
        return None
    above = set(el.iterancestors())
    if any(
        isinstance(d.tag, str)
        and d.tag.lower() in BLOCKS
        and d is not el
        and d not in above
        and (d.text_content() or "").strip()
        for d in row.iterdescendants()
    ):
        # The number is a line of its own, which the bare item rule reads.
        return None
    full = re.sub(r"\s+", " ", row.text_content() or "").strip()
    if len(full) <= len(text) or not full.endswith(text):
        return None
    head = full[: len(full) - len(text)].strip()
    return (row, f"{head} {text}") if _BARE_ITEM.fullmatch(head) else None


#: A page number alone on a line: the line before it is a contents' entry.
_PAGE = re.compile(r"\d{1,3}")


def bounds(
    root: Any,
    start_re: re.Pattern[str],
    end_re: re.Pattern[str],
    paged_entries: bool = False,
) -> Optional[tuple[Any, Any]]:
    """The first and end elements of the section from a line ``start_re``
    matches to the next line ``end_re`` matches, the longest such stretch
    (the table of contents names the same headings), or None.

    With ``paged_entries``, a line followed by a page number alone is a
    contents' entry and neither starts nor ends the section: Visa's proxy
    opens its compensation discussion on a contents box of its own
    ("Compensation Committee Report" over "70"), whose entries had ended
    the discussion before its first page."""
    lines = _headings(root)
    if paged_entries:
        lines = [
            line
            for k, line in enumerate(lines)
            if k + 1 >= len(lines) or not _PAGE.fullmatch(lines[k + 1][2])
        ]
    order: dict[Any, int] = {}
    entries = []
    for k, (i, el, text) in enumerate(lines):
        if _BARE_ITEM.fullmatch(text):
            # "ITEM 2." is often its own line, its title the next one, or
            # the rest of its table row.
            following = lines[k + 1][2] if k + 1 < len(lines) else ""
            text = _row_text(el, text) or f"{text} {following}".strip()
        else:
            found = _row_item(el, text)
            if found is not None:
                if not order:
                    order = {e: n for n, e in enumerate(root.iter())}
                el, text = found
                i = order[el]
        entries.append((i, el, text))
    starts = [(i, el) for i, el, t in entries if start_re.search(t)]
    ends = [(i, el) for i, el, t in entries if end_re.search(t)]
    best: Optional[tuple[int, Any, Any]] = None
    for i, el in starts:
        after = [(j, e) for j, e in ends if j > i]
        if not after:
            continue
        j, end_el = after[0]
        if best is None or j - i > best[0]:
            best = (j - i, el, end_el)
    if best is None:
        return None
    return best[1], best[2]


def section_html(data: bytes, form: str) -> Optional[bytes]:
    """The MD&A section of a 10-Q, 10-K or 20-F primary document, as HTML."""
    root = parse_html(data)
    if root is None:
        return None
    found = _bounds(root, form)
    if found is None:
        return None
    return cut(root, [found])


def cut(root: Any, ranges: list[tuple[Any, Any]]) -> bytes:
    """The document with only the elements from each range's first element
    up to its end element, as UTF-8 HTML. ``root`` is changed."""
    order = {el: i for i, el in enumerate(root.iter())}
    spans = [(order[start], order[end]) for start, end in ranges]
    keep = {root}
    for start, end in ranges:
        keep |= set(start.iterancestors()) | set(end.iterancestors())

    def inside(i: int) -> bool:
        return any(s <= i < e for s, e in spans)

    for k, (start, _) in enumerate(ranges):
        if any(s <= order[start] < e for s, e in spans[:k]):
            continue
        for ancestor in start.iterancestors():
            # Text before the section's branch belongs to what precedes it,
            # for every range, unless an earlier range holds it.
            if not any(s <= order[ancestor] < e for s, e in spans[:k]):
                ancestor.text = None
    drop = []
    for el in root.iter():
        if el in keep:
            continue
        if inside(order[el]):
            continue
        parent = el.getparent()
        if parent is not None and parent not in keep and not inside(order[parent]):
            continue  # goes with its parent
        drop.append(el)
    for el in drop:
        parent = el.getparent()
        if parent is not None:
            parent.remove(el)
    # The head went with what precedes the section; the bytes written are
    # UTF-8 whatever the filing declared, so say so.
    meta = lxml_html.Element("meta", charset="utf-8")
    head = root.find("head")
    if head is None:
        head = lxml_html.Element("head")
        root.insert(0, head)
    head.insert(0, meta)
    section: bytes = lxml_html.tostring(root, encoding="utf-8")
    return section


def by_reference(section: bytes) -> bool:
    """The section only refers to the annual report filed as Exhibit 13."""
    root = parse_html(section)
    if root is None:
        return False
    text = " ".join((root.text_content() or "").split())
    return (
        len(text) <= _BY_REFERENCE_CHARS
        and bool(_BY_REFERENCE.search(text))
        and bool(_ANNUAL_REPORT.search(text))
    )


def is_stub(section: bytes) -> bool:
    """The section holds no discussion of its own: a reference to the annual
    report, or a table of contents' entry the rule read where it found no
    heading in the body (the item's heading alone, "Item 2 Management's
    Discussion and Analysis ... 35")."""
    root = parse_html(section)
    if root is None:
        return True
    return len(" ".join((root.text_content() or "").split())) <= _BY_REFERENCE_CHARS


def annual_report_url(doc: FilingDocument) -> Optional[str]:
    """The URL of the filing's Exhibit 13, the annual report, or None."""
    from .edgar import FilingRef, index_documents

    ref = FilingRef(doc.cik, doc.accession, doc.form, doc.filing_date, "")
    for d in index_documents(ref):
        if d.type.upper().startswith("EX-13") and d.name.lower().endswith(
            (".htm", ".html")
        ):
            return f"{SEC_ARCHIVES}/{doc.cik}/{doc.accession.replace('-', '')}/{d.name}"
    return None


def list_documents(cik: int) -> list[FilingDocument]:
    """Every 10-Q, 10-K and 20-F of a CIK with its primary document's name."""
    from edgar import Company

    frame = Company(cik).get_filings(form=list(FORMS)).to_pandas()
    out = []
    for row in frame.itertuples():
        name = str(getattr(row, "primaryDocument", "") or "")
        if not name.lower().endswith((".htm", ".html")):
            continue
        out.append(
            FilingDocument(
                cik=cik,
                accession=str(row.accession_number),
                form=str(row.form),
                filing_date=date.fromisoformat(str(row.filing_date)[:10]),
                name=name,
                report_date=_listed_date(getattr(row, "reportDate", None)),
            )
        )
    return out


def _listed_date(value: Any) -> Optional[date]:
    """A listing's date column, which may be blank, as a date."""
    text = str(value or "")[:10]
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def discover(ciks: list[int], known_accessions: set[str]) -> Iterator[FilingDocument]:
    """The 10-Qs and 10-Ks of the CIKs whose MD&A is not stored yet.

    A filing listed under two of the CIKs (co-registrants) comes once.
    """
    known = set(known_accessions)
    for cik in ciks:
        try:
            documents = list_documents(cik)
        except Exception:  # noqa: BLE001 - one CIK failing must not stop the run
            logger.exception("Listing 10-Q and 10-K filings of CIK %s failed", cik)
            continue
        for doc in documents:
            if doc.accession not in known:
                known.add(doc.accession)
                yield doc
