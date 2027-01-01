"""A proxy's compensation peer group, as the entity graph's mentions.

:mod:`filings.documents.peer_groups` reads each list a proxy's
compensation discussion prints after a line naming its peer group, each
cell as the lines it prints. Here the names are matched to entities
(:mod:`filings.graph.resolve`), which settles what the layout cannot. Two
lines of a cell, or a table cell and the one below it in its column, are
one name wrapped where the first ends unfinished ("Johnson &", "Bank of";
not "and", which as often ends a list of two),
the second is a legal form alone ("Corporation"), or the two joined match
an entity and the two alone do not both match one ("International
Business" over "Machines Corporation"); else a name per line. A table's
rows before the first row that names an entity, of two cells or more, are
its headings ("Direct Peers | Related Industry Peers", Visa's; "Technology
| General industry", Microsoft's) or its title ("Retail Industry Survey",
Walmart's), and in a table of one entity a row, all in one column, another
column that names none and repeats a value is each company's attribute
(AMD's 2011-2013 GICS sub-industries, "Semiconductors" down the column),
where a column of names repeats none; neither is a peer. A list is the peer group
of :data:`~filings.documents.peer_groups.MIN_NAMES` names or more where at
least :data:`MATCHED_SHARE` of them match an entity:
a list of screening criteria, percentile ranks or an index's name matches
few, and a peer group most, though fewer in years whose companies were
since bought or renamed (Costco's Wesfarmers, listed in Australia, matches
none either).

Each name of a peer group is a ``benchmarks_against`` mention, accepted by
the rule (``decided_by`` :data:`RULE`): the proxy prints the list as the
company's own. A name that matches no entity stays a mention, which
``23`` lists until an alias or an entity names it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Callable, Iterable, Optional

from filings.documents.peer_groups import MIN_NAMES, PeerList, Place, is_legal_form

from .mentions import BENCHMARKS_AGAINST
from .resolve import Index, resolve, split_ticker

#: The least share of a list's names that match an entity. Measured on
#: every stored proxy (2027-01-01): a list of criteria, percentile ranks or
#: marks matches 0.27 at most, and a peer group of years whose companies
#: were since bought or renamed 0.45 or more (Apple's 2014-2016 primary
#: peers 0.55, NVIDIA's fiscal 2014 0.45).
MATCHED_SHARE = 0.4
#: The method and the decision of a mention read from a peer group.
RULE = "rule:peer-group"
#: A line a name goes on from: it ends on "&", a dash or a word that joins.
#: Not "and": a cell's lines are as often two names, the first ending a
#: list ("FactSet Research Systems Inc. and" over "IHS Markit Ltd").
_UNFINISHED = re.compile(r"(?:&|[-–—]|\b(?:of|for|the))$", re.I)


@dataclass(frozen=True)
class PeerMention:
    """One company of a peer group, as printed."""

    name: str
    ticker: str
    quote: str


def _matches(idx: Index, company_id: int, name: str, year: Optional[int]) -> bool:
    return resolve(idx, company_id, name, year=year)[0] != ""


Matches = Callable[[str], bool]


def _continues(name: str, line: str, matches: Matches) -> bool:
    """Whether ``line`` is the rest of ``name``, wrapped."""
    if _UNFINISHED.search(name) or is_legal_form(line):
        return True
    return matches(f"{name} {line}") and not (matches(name) and matches(line))


def _joined(lines: Iterable[str], matches: Matches) -> list[str]:
    """A cell's names: each line, or lines joined where they wrap one."""
    out: list[str] = []
    for line in lines:
        if out and _continues(out[-1], line, matches):
            out[-1] = f"{out[-1]} {line}"
        else:
            out.append(line)
    return out


def _labels(peers: PeerList, matches: Matches) -> tuple[set[int], set[int]]:
    """The rows and columns of the list's table that are no names: the rows
    before its first row naming an entity that hold two cells or more, or
    fewer than its widest row (its headings and its title), and, in a
    table whose every row names at most one entity, all in one column,
    each other column that names none and prints one value in two rows or
    more (each company's attribute: AMD's 2011-2013 GICS sub-industry
    beside it)."""
    rows: dict[int, list[tuple[int, bool]]] = {}
    texts: dict[tuple[int, int], list[str]] = {}
    for k, cell in enumerate(peers.cells):
        place = peers.place(k)
        if place is not None:
            hit = any(matches(line) for line in cell)
            rows.setdefault(place[0], []).append((place[1], hit))
            texts.setdefault(place, []).extend(cell)
    named = [r for r, cells in rows.items() if any(hit for _, hit in cells)]
    if not named:
        return set(), set()
    first = min(named)
    widest = max(len(cells) for cells in rows.values())
    # A heading row holds a cell per column, or spans them as a title
    # ("Retail Industry Survey" over Walmart's three columns, fiscal 2015).
    headings = {
        r
        for r, cells in rows.items()
        if r < first and (len(cells) >= 2 or len(cells) < widest)
    }
    hits = [
        [c for c, hit in cells if hit] for r, cells in rows.items() if r not in headings
    ]
    columns = {c for row in hits for c in row}
    attributes: set[int] = set()
    if len(named) >= 2 and len(columns) == 1 and all(len(row) <= 1 for row in hits):
        others = {c for r, cells in rows.items() if r not in headings for c, _ in cells}
        for column in others - columns:
            printed = [
                " ".join(lines).casefold()
                for (r, c), lines in texts.items()
                if c == column and r not in headings
            ]
            if len(set(printed)) < len(printed):
                attributes.add(column)
    return headings, attributes


def names(
    peers: PeerList, idx: Index, company_id: int, year: Optional[int] = None
) -> list[str]:
    """The list's names: a cell's lines joined where that is one name, a
    table cell joined to the one above it where it goes on from it, the
    table's heading rows left out."""

    def matches(name: str) -> bool:
        return _matches(idx, company_id, name, year)

    headings, labels = _labels(peers, matches)
    # The blocks of one table cell, in turn, are one cell's lines.
    cells: list[tuple[Optional[Place], list[str]]] = []
    for k, cell in enumerate(peers.cells):
        place = peers.place(k)
        if place is not None and (place[0] in headings or place[1] in labels):
            continue
        if cells and place is not None and cells[-1][0] == place:
            cells[-1][1].extend(cell)
        else:
            cells.append((place, list(cell)))
    out: list[str] = []
    #: The index in ``out`` of each table cell's last name, by its place.
    last: dict[Place, int] = {}
    for place, lines in cells:
        if place is not None and len(lines) == 1:
            up = last.get((place[0] - 1, place[1]))
            if up is not None and _continues(out[up], lines[0], matches):
                out[up] = f"{out[up]} {lines[0]}"
                last[place] = up
                continue
        start = len(out)
        out.extend(_joined(lines, matches))
        if place is not None and len(out) > start:
            last[place] = len(out) - 1
    return out


def peer_mentions(
    lists: Iterable[PeerList], idx: Index, company_id: int, year: Optional[int] = None
) -> list[PeerMention]:
    """The names of every list that is a peer group, each once."""
    out: dict[tuple[str, str], PeerMention] = {}
    for peers in lists:
        printed = names(peers, idx, company_id, year)
        if len(printed) < MIN_NAMES:
            continue
        matched = sum(_matches(idx, company_id, n, year) for n in printed)
        if matched < MATCHED_SHARE * len(printed):
            continue
        for line in printed:
            name, ticker = split_ticker(line)
            key = (name.casefold(), ticker)
            if key not in out:
                out[key] = PeerMention(name, ticker, f"{peers.lead} … {line}")
    return list(out.values())


__all__ = [
    "BENCHMARKS_AGAINST",
    "MATCHED_SHARE",
    "PeerMention",
    "RULE",
    "names",
    "peer_mentions",
]
