"""The business section of a 10-K (Item 1) and a 20-F (Item 4).

A 10-K describes the company's business in Item 1: its segments and
products, its customers, and under a heading of its own its competition
("Our competitors include suppliers and licensors of hardware and software
for discrete and integrated GPUs, ... such as AMD, Huawei and Intel"). A
20-F does so in Item 4, Information on the Company. The entity graph reads
the competitors and the activities a company names there
(docs/entity-graph.md, phase 2), so the item is stored as a document of its
own, type ``business``, beside the filing's MD&A and headcount sections.

The item is found as the MD&A is: its heading followed by the longest
stretch to the next item's (:func:`mdna.bounds`), which skips the table of
contents. A cut of 3,000 characters or fewer holds no description of its
own (:func:`mdna.is_stub`): a cross-reference, as ASML's integrated annual
reports from about 2020 print for every item, or a contents' entry.

A business section is no table source: its tables are not extracted into
``docs.document_cells`` (:data:`UNEXTRACTED` in the documents script), so
the KPI tables read nothing of it.
"""

from __future__ import annotations

import re
from typing import Optional

from . import mdna
from .employees import ITEM_1
from .text import parse_html

DOCUMENT_TYPE = "business"
TITLE = "Business"
#: The section's URL is its filing's with this fragment: the filing's own
#: URL is its MD&A's, and a company holds one document per URL.
FRAGMENT = "business"

#: Forms whose item holds the section; an amendment of one may as well.
FORMS = ("10-K", "20-F")

#: The version of the section rule: a filing in which it found no section
#: is remembered per version, so a re-run does not download it again.
SECTION_VERSION = 1

_DASH = r"[.:\-–—]?"
_ITEMS = {
    "10-K": ITEM_1,
    "20-F": (
        re.compile(
            rf"^(?:item\s*4\s*{_DASH}\s*)?information\s+on\s+the\s+company", re.I
        ),
        re.compile(
            rf"^(?:item\s*(?:4a|5)\s*{_DASH}\s*)?(?:unresolved\s+staff|"
            rf"operating\s+and\s+financial\s+review)",
            re.I,
        ),
    ),
}


def section_html(data: bytes, form: str) -> Optional[bytes]:
    """The business item of a 10-K or 20-F primary document, as HTML, or
    None where the filing prints no such item of its own."""
    items = _ITEMS.get(form.split("/")[0])
    root = parse_html(data)
    if items is None or root is None:
        return None
    bounds = mdna.bounds(root, *items)
    if bounds is None:
        return None
    section = mdna.cut(root, [bounds])
    return None if mdna.is_stub(section) else section
