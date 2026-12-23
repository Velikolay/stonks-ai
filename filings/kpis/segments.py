"""A company's segments and regions, as the model may name them.

A prose figure of a segment ("Walmart U.S. comparable sales grew 4.1%") is
stored on the cut its company's tables already use, so a KPI's prose and
table values of one segment are one series. The vocabulary is what the
company itself splits by:

- the members of revenue's cuts that also carry operating income in the
  statements (a reporting segment: Amazon's North America, International
  and AWS on its revenue split, not its product lines), and
- the members its KPI tables already hold (Netflix's regions, Visa's credit
  and debit, Uber's Mobility and Delivery).

Bookkeeping members (corporate, eliminations, reconciling items, "Other",
the lines of revenue itself) are left out. A document is shown the members
of the years it reports on (:meth:`CompanySegments.of_year`), so a
division a company dropped long ago is not offered for today's prose, nor a
segment named after the company for the years it was the company (Google
before 2010). The latest are listed first, at most :data:`LIMIT`.

What the statements hold is read as they publish it
(:mod:`filings.refresh.published`): no statement table is queried here.
:func:`company_segments` reads, once per company, the three things the
checks need: this vocabulary, the names of the lines the statements split
by (:func:`line_names`) and each member's other names
(:func:`other_names`). ``KPI_LLM_SEGMENTS=0`` empties the vocabulary
alone: the line check reads company figures, and other names only matter
for a segment's figure, which the model then never answers.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, field
from typing import Iterable, Mapping, Optional

import asyncpg
import polars as pl

from filings.refresh import published

from .llm import Segment

LIMIT = 15
#: The axes a segment's figure is drawn on.
AXES = ("Business Segment", "Geographical", "Product")
#: Members that are bookkeeping, not a segment a figure is stated for.
_NOT_A_SEGMENT = re.compile(
    # "Corporate", "Corporate and Other", "Corporate/Other" are bookkeeping;
    # Moody's "Corporate Finance" is a line of business (issue 584).
    r"corporate(?! financ)|eliminat|reconcil|unallocated|hedg|intersegment"
    r"|reportable segment"
    # "Other" is the rest of the segments, unless it names a region
    # (Costco's "Other International", which reports operating income).
    r"|^(all )?other\b(?! international\b)|^total\b|^net sales$|^membership and other income$"
    r"|^products?$|^services?( and other)?$"
    # Bookkeeping a segment axis carries: the whole of the segments
    # (Alphabet's 2011-2013 "Operating Segments") and a reconciling line
    # (S&P Global's "Equity in income of unconsolidated subsidiaries").
    r"|^operating segments?$|^equity in (?:net )?(?:income|earnings|loss)",
    re.I,
)


def is_segment(axis: str, member: str) -> bool:
    """A member a segment's figure can be stated for: on a segment axis,
    and no bookkeeping member."""
    return axis in AXES and bool(member) and not _NOT_A_SEGMENT.search(member)


#: (axis, member, first fiscal year, last fiscal year, weight).
Row = tuple[str, str, int, int, int]


def vocabulary(rows: Iterable[Row], year: Optional[int] = None) -> list[Segment]:
    """The segments from :data:`Row` rows: the latest first, the heavier
    first within a year, one axis per member, at most :data:`LIMIT`.

    With ``year``, only the members reported in it: from their first year
    to the year after their last, since a year's documents print it before
    its annual report does. A member's years are those of every row of its
    name, on any axis.
    """
    rows = [r for r in rows if is_segment(r[0], r[1])]
    spans: dict[str, tuple[int, int]] = {}
    for _, member, first, last, _ in rows:
        key = member.casefold()
        low, high = spans.get(key, (first, last))
        spans[key] = (min(low, first), max(high, last))
    seen: dict[str, Segment] = {}
    for axis, member, _, _, _ in sorted(rows, key=lambda r: (-r[3], -r[4], r[1])):
        key = member.casefold()
        if year is not None and not spans[key][0] <= year <= spans[key][1] + 1:
            continue
        seen.setdefault(key, (axis, member))
    return list(seen.values())[:LIMIT]


def enabled() -> bool:
    """``KPI_LLM_SEGMENTS=0`` asks for the company's figures alone, the
    baseline a segment round is scored against."""
    return os.getenv("KPI_LLM_SEGMENTS", "1") != "0"


def _reporting(members: pl.DataFrame) -> list[Row]:
    """A reporting segment: a member of a cut of revenue that operating
    income or a segment note's own measure is reported on, as
    ``segment_lines`` counts one, as :data:`Row` rows."""
    return list(
        members.filter(
            (pl.col("has_operating_income") | pl.col("reports_segment_measure"))
            & (pl.col("revenue_rows") > 0)
            & pl.col("axis").is_in(AXES)
        )
        .select(
            "axis", "member", "first_revenue_year", "last_revenue_year", "revenue_rows"
        )
        .iter_rows()
    )


#: A member label's trailing short name: "Structured Finance (SFG)".
_ABBREVIATION = re.compile(r"\s*\([^)]*\)\s*$")


def line_names(members: Iterable[str]) -> tuple[str, ...]:
    """The names of the lines a company's statements split by.

    A member label of a nested split names its path ("International - MIS -
    Structured Finance (SFG)"); its last step is the line, without its short
    name. Bookkeeping members are left out, and so is a name of fewer than
    three letters. The longest come first, so a name inside another
    ("Finance" in "Structured Finance") is tried after it.
    """
    names: dict[str, str] = {}
    for member in members:
        leaf = _ABBREVIATION.sub("", member.split(" - ")[-1]).strip()
        if len(leaf) < 3 or _NOT_A_SEGMENT.search(leaf) or leaf.endswith(" Other"):
            continue
        leaf = leaf.replace("’", "'")
        names.setdefault(leaf.casefold(), leaf)
    return tuple(sorted(names.values(), key=lambda n: (-len(n), n.casefold())))


#: A member's other names, by (axis, member): its labels as filed.
OtherNames = Mapping[tuple[str, str], tuple[str, ...]]


def other_names(rows: Iterable[tuple[str, str, str]]) -> dict:
    """Each member's labels as filed that the statements show it under
    another name, from (axis, label as filed, member) rows
    (:func:`filings.refresh.published.member_renames`, the rule the KPI
    refresh renames a member by): Moody's "MIS" for "Moody's Investors
    Service", which its releases still print. A label that differs only in
    case, or has fewer than two letters, is no other name."""
    out: dict[tuple[str, str], set[str]] = {}
    for axis, filed, member in rows:
        if len(filed) < 2 or filed.casefold() == member.casefold():
            continue
        out.setdefault((axis, member), set()).add(filed)
    return {
        key: tuple(sorted(names, key=lambda n: (n.casefold(), n)))
        for key, names in sorted(out.items())
    }


@dataclass(frozen=True)
class CompanySegments:
    """What the checks know of a company's segments (module docstring)."""

    segments: tuple[Segment, ...] = ()
    lines: tuple[str, ...] = ()
    names: OtherNames = field(default_factory=dict)
    #: The vocabulary's rows, which :meth:`of_year` reads.
    rows: tuple[Row, ...] = ()

    def of_year(self, year: int) -> tuple[Segment, ...]:
        """The segments a document reporting on fiscal ``year`` is shown."""
        return tuple(vocabulary(self.rows, year))


async def company_segments(
    conn: asyncpg.Connection, company_id: int
) -> CompanySegments:
    """The company's segment vocabulary, line names and other names."""
    members = await published.load(conn, "segment_members", company_id)
    renames = await published.load(conn, "member_renames", company_id)
    vocabulary_rows: list[Row] = []
    if enabled():
        own = await conn.fetch(
            """
            SELECT axis, member, min(fiscal_year) AS first,
                max(fiscal_year) AS last, count(*) AS weight
            FROM derived.quarterly_kpis
            WHERE company_id = $1 AND member <> '' AND axis = ANY($2::text[])
            GROUP BY 1, 2
            ORDER BY 1, 2
            """,
            company_id,
            list(AXES),
        )
        vocabulary_rows = [
            *_reporting(members),
            *(
                (r["axis"], r["member"], r["first"], r["last"], r["weight"])
                for r in own
            ),
        ]
    return CompanySegments(
        segments=tuple(vocabulary(vocabulary_rows)),
        rows=tuple(vocabulary_rows),
        lines=line_names(members.filter(pl.col("axis").is_in(AXES))["member"]),
        names=other_names(renames.iter_rows()),
    )
