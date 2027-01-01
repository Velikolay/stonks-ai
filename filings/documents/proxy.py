"""The compensation discussion of a proxy statement (DEF 14A).

A US company's proxy statement explains its executives' pay in the
Compensation Discussion and Analysis, and there names the companies its pay
is set against: its compensation peer group ("Our 2025 peer group consisted
of the following companies: Adobe, Alphabet, Amazon, ..."). The entity
graph reads that list as the company's ``benchmarks_against`` edges
(docs/entity-graph.md, phase 2), so the discussion is stored as a document
of its own, type ``proxy``.

The section runs from the heading "Compensation Discussion and Analysis"
to the committee's report or the compensation tables after it, found as
the MD&A is (:func:`mdna.bounds`: the longest such stretch, which skips the
table of contents), a heading over a page number being a contents' entry
(Visa's discussion opens on a contents box of its own). A foreign private
issuer (TSMC, ASML) files no proxy.

A proxy section is no table source, as a business section is not
(:mod:`filings.documents.business`).
"""

from __future__ import annotations

import re
from datetime import date
from typing import Optional

from . import mdna
from .text import parse_html

DOCUMENT_TYPE = "proxy"
TITLE = "Compensation discussion and analysis"
#: The section's URL is its proxy's with this fragment, so a later section
#: of the same proxy (its ownership table) can be stored beside it.
FRAGMENT = "compensation"

FORMS = ("DEF 14A",)

#: The version of the section rule: a proxy in which it found no section
#: is remembered per version, so a re-run does not download it again.
SECTION_VERSION = 1

_START = re.compile(r"^compensation\s+discussion\s+(?:and|&)\s+analysis", re.I)
#: What follows the discussion: the committee's report ("Compensation
#: Committee Report", "Report of the Compensation and Management
#: Development Committee", "Talent and Compensation Committee Report") or
#: the tables ("Summary Compensation Table", "Executive Compensation
#: Tables").
_END = re.compile(
    r"^(?:(?:the\s+)?(?:[\w,&’'-]+\s+){0,6}committee\s+report|"
    r"report\s+of\s+the\s+(?:[\w,&’'-]+\s+){0,6}committee|"
    r"(?:\d{4}\s+)?summary\s+compensation\s+table|"
    r"executive\s+compensation\s+tables)",
    re.I,
)


def section_html(data: bytes) -> Optional[bytes]:
    """The compensation discussion of a proxy's primary document, as HTML,
    or None where none is found."""
    root = parse_html(data)
    if root is None:
        return None
    bounds = mdna.bounds(root, _START, _END, paged_entries=True)
    if bounds is None:
        return None
    section = mdna.cut(root, [bounds])
    return None if mdna.is_stub(section) else section


def list_proxies(cik: int) -> list[mdna.FilingDocument]:
    """Every DEF 14A of a CIK with its primary document's name."""
    from edgar import Company

    frame = Company(cik).get_filings(form=list(FORMS)).to_pandas()
    out = []
    for row in frame.itertuples():
        name = str(getattr(row, "primaryDocument", "") or "")
        if not name.lower().endswith((".htm", ".html")):
            continue
        out.append(
            mdna.FilingDocument(
                cik=cik,
                accession=str(row.accession_number),
                form=str(row.form),
                filing_date=date.fromisoformat(str(row.filing_date)[:10]),
                name=name,
            )
        )
    return out
