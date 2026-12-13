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
the lines of revenue itself) are left out. The latest are listed first, at
most :data:`LIMIT`.
"""

from __future__ import annotations

import os
import re
from typing import Iterable

import asyncpg

from .llm import Segment

LIMIT = 15
#: The axes a segment's figure is drawn on.
AXES = ("Business Segment", "Geographical", "Product")
#: Members that are bookkeeping, not a segment a figure is stated for.
_NOT_A_SEGMENT = re.compile(
    r"corporate|eliminat|reconcil|unallocated|hedg|intersegment|reportable segment"
    r"|^(all )?other\b|^total\b|^net sales$|^membership and other income$"
    r"|^products?$|^services?( and other)?$",
    re.I,
)


def vocabulary(rows: Iterable[tuple[str, str, int, int]]) -> list[Segment]:
    """The segments from (axis, member, last fiscal year, weight) rows: the
    latest first, the heavier first within a year, one axis per member."""
    seen: dict[str, Segment] = {}
    for axis, member, _, _ in sorted(rows, key=lambda r: (-r[2], -r[3], r[1])):
        if axis not in AXES or not member or _NOT_A_SEGMENT.search(member):
            continue
        seen.setdefault(member.casefold(), (axis, member))
    return list(seen.values())[:LIMIT]


def enabled() -> bool:
    """``KPI_LLM_SEGMENTS=0`` asks for the company's figures alone, the
    baseline a segment round is scored against."""
    return os.getenv("KPI_LLM_SEGMENTS", "1") != "0"


async def segments_of(conn: asyncpg.Connection, company_id: int) -> list[Segment]:
    if not enabled():
        return []
    rows = await conn.fetch(
        """
        WITH segment AS (
            SELECT DISTINCT member FROM derived.yearly_financials
            WHERE company_id = $1 AND normalized_label = 'Operating Income'
              AND axis <> '')
        SELECT y.axis, y.member, max(y.fiscal_year) AS last, count(*) AS weight
        FROM derived.yearly_financials y JOIN segment USING (member)
        WHERE y.company_id = $1 AND y.normalized_label = 'Revenue'
          AND y.axis = ANY($2::text[])
        GROUP BY 1, 2
        UNION ALL
        SELECT axis, member, max(fiscal_year), count(*)
        FROM derived.quarterly_kpis
        WHERE company_id = $1 AND member <> '' AND axis = ANY($2::text[])
        GROUP BY 1, 2
        """,
        company_id,
        list(AXES),
    )
    return vocabulary((r["axis"], r["member"], r["last"], r["weight"]) for r in rows)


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


async def lines_of(conn: asyncpg.Connection, company_id: int) -> tuple[str, ...]:
    """The lines the company's statements split revenue or any other line by,
    on a segment, product or geographic axis (:func:`line_names`)."""
    rows = await conn.fetch(
        "SELECT DISTINCT member FROM derived.yearly_financials "
        "WHERE company_id = $1 AND axis = ANY($2::text[]) AND member <> ''",
        company_id,
        list(AXES),
    )
    return line_names(r["member"] for r in rows)


def other_names(rows: Iterable[tuple[str, str]]) -> dict[str, tuple[str, ...]]:
    """Each member's labels as filed that the statements renamed, from
    (label as filed, the statements' name) rows: Moody's "MIS" for "Moody's
    Investors Service", which its releases still print.

    A label as filed counts where it names one member and is no member's
    name itself, as the KPI refresh reads a member (``stages/kpis/members``);
    a name of fewer than two letters is none.
    """
    pairs = {(filed, name) for filed, name in rows if filed and name}
    shown = {name.casefold() for _, name in pairs}
    targets: dict[str, set[str]] = {}
    for filed, name in pairs:
        targets.setdefault(filed.casefold(), set()).add(name)
    out: dict[str, set[str]] = {}
    for filed, name in pairs:
        key = filed.casefold()
        if (
            len(filed) < 2
            or key == name.casefold()
            or key in shown
            or len(targets[key]) > 1
        ):
            continue
        out.setdefault(name, set()).add(filed)
    return {
        name: tuple(sorted(names, key=lambda n: (n.casefold(), n)))
        for name, names in out.items()
    }


async def member_names_of(
    conn: asyncpg.Connection, company_id: int
) -> dict[str, tuple[str, ...]]:
    """The other names of the company's members (:func:`other_names`)."""
    rows = await conn.fetch(
        "SELECT DISTINCT member_label, normalized_member_label "
        "FROM derived.dimension_normalization "
        "WHERE company_id = $1 AND normalized_member_label IS NOT NULL",
        company_id,
    )
    return other_names((r["member_label"], r["normalized_member_label"]) for r in rows)
