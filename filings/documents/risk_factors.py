"""The risk factors of a 10-K (Item 1A) and a 20-F (Item 3.D).

Many business sections name only kinds of rivals ("large, well-funded
technology companies") and leave the names to the risk factors, where a
company says whom it competes with and why that is a risk ("we face
significant competition from companies such as Alphabet, Amazon, Apple,
ByteDance, Microsoft ..."). Alphabet's Item 1 sends the reader there. The
entity graph reads the competitors they name (docs/entity-graph.md,
section 10), so the item is stored as a document of its own, type
``risk_factors``, beside the filing's business section, from the same
download.

The item is found as the business section is: its heading followed by the
longest stretch to the next item's (:func:`mdna.bounds`), which skips the
table of contents. A 10-K's Item 1A ends at Item 1B (unresolved staff
comments), Item 1C (cybersecurity, from fiscal 2023) or Item 2
(properties). A 20-F prints its risk factors as part D of Item 3, Key
Information, so the section is that item, up to Item 4. A cut of 3,000
characters or fewer holds no risks of its own (:func:`mdna.is_stub`): a
smaller reporting company's "Not applicable", or a cross-reference, as
the 20-F index of ASML's integrated annual report prints, whose risk
factors sit under headings of its own and are not read.

Risk factors are no table source: their tables are not extracted into
``docs.document_cells`` (``UNEXTRACTED`` in the documents script), and the
KPI model does not read them, so the KPI tables read nothing of them.
"""

from __future__ import annotations

import re
from typing import Optional

from . import mdna
from .text import parse_html

DOCUMENT_TYPE = "risk_factors"
TITLE = "Risk factors"
#: The section's URL is its filing's with this fragment (the filing's own
#: URL is its MD&A's, and a company holds one document per URL).
FRAGMENT = "risk-factors"

#: Forms whose item holds the section; an amendment of one may as well.
FORMS = ("10-K", "20-F")

#: The version of the section rule: a filing in which it found no section
#: is remembered per version, so a re-run does not download it again.
SECTION_VERSION = 1

_DASH = r"[.:\-–—]?"
_ITEMS = {
    "10-K": (
        re.compile(rf"^item\s*1a\s*{_DASH}\s*risk\s+factors", re.I),
        re.compile(
            rf"^item\s*(?:1b\s*{_DASH}\s*unresolved|1c\s*{_DASH}\s*cyber|"
            rf"2\s*{_DASH}\s*(?:description\s+of\s+)?propert)",
            re.I,
        ),
    ),
    # The whole of Item 3, whose part D is the risk factors: its parts A to
    # C are selected financial data until 2020 and "Not applicable" since.
    # Whole lines only: TSMC's text breaks "Information on The Company –
    # Environmental ..." over a line inside a sentence.
    "20-F": (
        re.compile(rf"^(?:item\s*3\s*{_DASH}\s*)?key\s+information\s*$", re.I),
        re.compile(
            rf"^(?:item\s*4\s*{_DASH}\s*)?information\s+on\s+the\s+company\s*$",
            re.I,
        ),
    ),
}


def section_html(data: bytes, form: str) -> Optional[bytes]:
    """The risk factors of a 10-K or 20-F primary document, as HTML, or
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
