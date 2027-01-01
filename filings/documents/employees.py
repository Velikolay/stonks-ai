"""The headcount section of a 10-K's Item 1 and a 20-F's Item 6.

A 10-K states its headcount in Item 1, Business, under a heading of its own:
"Employees" until about 2020, then "Human Capital" or the like ("As of
September 26, 2009, the Company had approximately 34,300 full-time
equivalent employees"). A 20-F states it in Item 6.D, "Employees". No other
document the pipeline stores prints it every year, so this section is
stored as a document of its own, type ``employees``, beside the filing's
MD&A.

The section runs from its heading to the next heading set the same way
(bold, italic, underlined, in capitals, centred, the same size: the same
level), or to the end of the item. A heading is a line of its own or the
emphasised words a paragraph opens with ("**Employees.** As of ..."). Page
furniture that repeats through the document (a running title, "Table of
Contents") ends nothing. The item itself is found as the MD&A is: its
heading followed by the longest stretch to the next item's
(:func:`mdna.bounds`), which skips the table of contents.
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from typing import Any, Iterator, Optional

from . import mdna
from .text import parse_html

DOCUMENT_TYPE = "employees"
TITLE = "Employees"
#: The section's URL is its filing's with this fragment: the filing's own
#: URL is its MD&A's, and a company holds one document per URL.
FRAGMENT = "employees"

#: Forms whose item holds the section; an amendment of one may as well.
FORMS = ("10-K", "20-F")

#: The version of the section rule: a filing in which it found no section
#: is remembered per version, so a re-run does not download it again.
SECTION_VERSION = 3

_DASH = r"[.:\-–—]?"
#: A 10-K's Item 1, Business: its heading and the next item's (Item 1A from
#: 2005, Item 2 before it). The business section is the same item
#: (:mod:`filings.documents.business`).
ITEM_1 = (
    re.compile(rf"^item\s*1\s*{_DASH}\s*business", re.I),
    re.compile(
        rf"^item\s*(?:1a\s*{_DASH}\s*risk|1b\s*{_DASH}\s*unresolved|"
        rf"2\s*{_DASH}\s*(?:description\s+of\s+)?propert)",
        re.I,
    ),
)
_ITEMS = {
    "10-K": ITEM_1,
    "20-F": (
        re.compile(
            rf"^(?:item\s*6\s*{_DASH}\s*)?directors,?\s+senior\s+management", re.I
        ),
        re.compile(rf"^(?:item\s*7\s*{_DASH}\s*)?major\s+shareholders", re.I),
    ),
}

#: A heading names the headcount when it is made of these words alone and
#: holds one of ``_CORE``: "Employees", "Human Capital Resources", "Culture
#: and Employees", "Talent and People", "Employees (Associates)", "Labor".
_WORDS = (
    r"our|and|&|of|the|employees?|personnel|people|workforce|associates|team|"
    r"members|human|capital|resources?|management|labou?r|relations|base|"
    r"talent|culture|engagement|staff(?:ing)?"
)
_CORE = re.compile(
    r"\b(?:employees?|personnel|people|workforce|associates|team\s+members|"
    r"human\s+(?:capital|resources)|labou?r|talent|staff(?:ing)?)\b",
    re.I,
)
_HEADING = re.compile(
    # "D. Employees", "6.D Employees", "Item 6.D. Employees": the stop
    # after the sub-item's capital letter may be left out before a space.
    r"^(?:item\s*)?(?:6\s*\.?\s*)?(?:[a-e]\s*[.)]\s*|(?-i:[A-E])\s+)?"
    rf"(?:(?:{_WORDS})[\s,/()]*)+[.:\-–—]?$",
    re.I,
)
#: A line that states a headcount: "21,077 employees", "approximately 5,700
#: persons", "2.1 million associates".
_STATES = re.compile(
    r"(?<![\w.,])\d[\d,.]*(?:\s*(?:million|thousand))?\s+"
    r"(?:(?:full[- ]time|total|regular|permanent|equivalent)\s+)*"
    r"(?:employees|persons|people|associates|team\s+members)\b",
    re.I,
)
#: A heading is short; a longer emphasised line is a sentence.
_HEADING_CHARS = 80
_HEADING_WORDS = 10
#: A line that repeats this often is page furniture.
_FURNITURE = 3

_BOLD = re.compile(r"font-weight\s*:\s*(?:bold|bolder|[6-9]00)", re.I)
_ITALIC = re.compile(r"font-style\s*:\s*(?:italic|oblique)", re.I)
_UNDERLINE = re.compile(r"text-decoration[^;]*underline", re.I)
_UPPER = re.compile(r"text-transform\s*:\s*uppercase", re.I)
_SIZE = re.compile(r"font-size\s*:\s*([\d.]+\s*[a-z%]*)", re.I)
_CENTER = re.compile(r"text-align\s*:\s*center", re.I)


@dataclass(frozen=True)
class _Style:
    bold: bool
    italic: bool
    underline: bool
    caps: bool
    size: str
    centred: bool

    @property
    def emphasised(self) -> bool:
        return self.bold or self.italic or self.underline


@dataclass(frozen=True)
class _Line:
    order: int
    element: Any
    text: str
    #: The line's heading, the whole line or the emphasised words that
    #: open it, and how it is set; None when it opens with no heading.
    heading: Optional[str]
    style: Optional[_Style]


def _run_style(node: Any, block: Any, text: str) -> _Style:
    """How a run of text inside ``block`` is set, from ``node`` up."""
    bold = italic = underline = upper = centred = False
    size = ""
    el = node
    while el is not None:
        tag = el.tag.lower() if isinstance(el.tag, str) else ""
        style = el.get("style") or ""
        bold = bold or tag in ("b", "strong") or bool(_BOLD.search(style))
        italic = italic or tag in ("i", "em") or bool(_ITALIC.search(style))
        underline = underline or tag == "u" or bool(_UNDERLINE.search(style))
        upper = upper or bool(_UPPER.search(style))
        centred = centred or (el.get("align") or "").lower() == "center"
        centred = centred or bool(_CENTER.search(style)) or tag == "center"
        if not size:
            found = _SIZE.search(style)
            size = (found.group(1) if found else el.get("size") or "").replace(" ", "")
        if el is block:
            break
        el = el.getparent()
    letters = [c for c in text if c.isalpha()]
    caps = upper or (bool(letters) and all(c.isupper() for c in letters))
    return _Style(bold, italic, underline, caps, size.lower(), centred)


def _runs(block: Any) -> Iterator[tuple[Any, str]]:
    """(element the text is set in, text) of each run of the block, in
    document order."""
    if block.text and isinstance(block.tag, str):
        yield block, block.text
    for child in block:
        if isinstance(child.tag, str):
            yield from _runs(child)
        if child.tail:
            yield block, child.tail


def _line(order: int, block: Any) -> Optional[_Line]:
    text = " ".join((block.text_content() or "").split())
    if not text:
        return None
    runs = [(el, " ".join(t.split())) for el, t in _runs(block) if t.strip()]
    first_el, first_text = runs[0]
    style = _run_style(first_el, block, first_text)
    lead = [first_text]
    for el, t in runs[1:]:
        if _run_style(el, block, t) != style and any(c.isalnum() for c in t):
            break
        lead.append(t)
    heading = " ".join(lead).strip()
    if heading == text:
        pass  # a line of its own
    elif not style.emphasised:
        return _Line(order, block, text, None, None)
    if len(heading) > _HEADING_CHARS or len(heading.split()) > _HEADING_WORDS:
        return _Line(order, block, text, None, None)
    caps = [c for c in heading if c.isalpha()]
    style = _Style(
        style.bold,
        style.italic,
        style.underline,
        style.caps or (bool(caps) and all(c.isupper() for c in caps)),
        style.size,
        style.centred,
    )
    return _Line(order, block, text, heading, style)


def _lines(root: Any) -> list[_Line]:
    """Every line of the document, in order, with its heading if it has one."""
    out = []
    for i, el in enumerate(root.iter()):
        if not isinstance(el.tag, str) or not (
            el.tag.lower() in mdna.BLOCKS or _cell_of_split_row(el)
        ):
            continue
        if any(
            isinstance(d.tag, str) and d.tag.lower() in mdna.BLOCKS
            for d in el.iterdescendants()
        ):
            continue
        line = _line(i, el)
        if line is not None and _cell_of_split_row(el):
            # Such a cell is a line only where it states a headcount, and
            # it heads nothing.
            if not _STATES.search(line.text):
                continue
            line = _Line(line.order, line.element, line.text, None, None)
        if line is not None:
            out.append(line)
    return out


def _cell_of_split_row(el: Any) -> bool:
    """A table cell with no block of its own in a row whose blocks print
    nothing: the row is no line, since a block inside it is, so the cell's
    text is lost. McGraw-Hill's 10-Ks set an empty block in each row's
    first cell and the text in the last: "The Registrant's 17,253 employees
    are located worldwide" (issue 512)."""
    if el.tag.lower() not in ("td", "th"):
        return False
    row = el.getparent()
    if row is None:
        return False
    blocks = [
        d
        for d in row.iterdescendants()
        if isinstance(d.tag, str) and d.tag.lower() in mdna.BLOCKS
    ]
    # Only where those blocks print nothing: a row whose blocks hold its
    # text is read as before (Mastercard's 10-Ks set headings so).
    return bool(blocks) and not any((d.text_content() or "").strip() for d in blocks)


def _in_link(el: Any) -> bool:
    return any(
        isinstance(a.tag, str) and a.tag.lower() == "a" and a.get("href")
        for a in [el, *el.iterancestors(), *el.iterdescendants()]
    )


def _in_table(el: Any) -> bool:
    return any(
        isinstance(a.tag, str) and a.tag.lower() == "table" for a in el.iterancestors()
    )


def is_heading(text: str) -> bool:
    """The line heads a headcount section: "Employees", "Human Capital"."""
    words = text.strip()
    return bool(_HEADING.match(words)) and bool(_CORE.search(words))


def _ranges(root: Any, form: str) -> list[tuple[Any, Any]]:
    """Each headcount section of the item, as (first element, end element).

    An item with no such heading keeps each of its lines that states a
    headcount (``_STATES``): McGraw-Hill's 10-Ks to 2009 say "Our 21,077
    employees are located worldwide" among the segments' bullets.
    """
    base = form.split("/")[0]
    item = mdna.bounds(root, *_ITEMS[base])
    if item is None:
        return []
    every = _lines(root)
    order = {el: i for i, el in enumerate(root.iter())}
    first, last = order[item[0]], order[item[1]]
    lines = [ln for ln in every if first < ln.order < last]
    seen = Counter(ln.text.lower() for ln in every)
    out = []
    k = 0
    while k < len(lines):
        start = lines[k]
        if start.heading is None or not is_heading(start.heading):
            k += 1
            continue
        end, after = item[1], len(lines)
        for j in range(k + 1, len(lines)):
            ln = lines[j]
            if (
                ln.heading is not None
                and (
                    ln.style == start.style
                    # A heading that opens its paragraph is the lowest
                    # level: a heading line of its own ends it too.
                    or (
                        start.heading != start.text
                        and ln.heading == ln.text
                        and ln.style is not None
                        and ln.style.emphasised
                    )
                )
                and seen[ln.text.lower()] < _FURNITURE
                and any(c.isalpha() for c in ln.heading)
                and not _in_link(ln.element)
                # A table's bold row heads its columns, not a section,
                # unless the document sets its headings in tables.
                and (_in_table(start.element) or not _in_table(ln.element))
            ):
                end, after = ln.element, j
                break
        # A heading followed by the next one at once is a contents entry.
        if after > k + 1 or start.heading != start.text:
            out.append((start.element, end))
        k = after
    if not out:
        out = [
            (ln.element, lines[j + 1].element if j + 1 < len(lines) else item[1])
            for j, ln in enumerate(lines)
            if _STATES.search(ln.text)
        ]
    return out


def section_html(data: bytes, form: str) -> Optional[bytes]:
    """The headcount section of a 10-K or 20-F primary document, as HTML."""
    root = parse_html(data)
    if root is None:
        return None
    ranges = _ranges(root, form)
    if not ranges:
        return None
    return mdna.cut(root, ranges)
