"""The compensation peer groups a proxy's discussion lists.

A proxy names its peer group as a list under a line that says so: a
heading ("2025 Primary Peer Group", "Fiscal 2026 Peer Group", "Walmart
Proxy Peer Group") or a sentence ("our peer group consisted of the
following 24 companies"), then one company per cell, list item or line
("Alphabet", "Cisco", ..., "Alphabet Inc. (GOOG)", "The Kroger Co."), or
in the sentence itself after a colon ("... proxy statements for the
following peer companies: Walmart Inc., The Home Depot, Inc., ..., and
Wesfarmers Limited."). This module reads those lists from a stored proxy
section (:mod:`filings.documents.proxy`) without the model: each list is
its lead line and its cells, each cell the lines one block prints, with
the row and column of the table cell it is in: a table cell may set its
names in several blocks (Apple's 2021 list sets "American" and "Express"
as two paragraphs of one cell). A cell's lines are one name wrapped
("International Business" over "Machines Corporation", Broadcom's) or
several names (Walmart's earlier proxies set several to a cell, and
Microsoft's a column of them), and a name can wrap into the cell below it
(Walmart's 2020-2023 proxies, "United Technologies" over "Corporation"),
which only matching the names tells apart; whether a name is a company,
and which one, is the entity graph's matching (:mod:`filings.graph.peers`),
and a list most of whose names match none is no peer group.

Up to two sentences may stand between the lead and the list (Palantir's
heading, then the paragraph that introduces the companies). A list ends
at the first line that is no name: a sentence, a line that ends on a
colon, a page number, or page furniture (a line the section prints three
times or more, as "2026 Proxy Statement" and "Table of Contents" at every
page's foot, though never a cell of the list's own table, where a line
repeats as each company's attribute); and a list whose first cell is in a
table ends with that table (Broadcom's list is followed by a table of its percentile ranks,
"Percentile" over "Revenue ($M)"). Empty cells and bullets alone (S&P
Global's "•" before each company) are passed over, and so is a row's
label: a block that reads "Peers" alone, with the blocks of its cell
before it (Visa's "Equivalent-Sized" over "Peers", 2010-2015).
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass
from typing import Any, Iterator, Optional

from .text import parse_html, without_zero_width

#: A line that names the compensation peer group.
PEER = re.compile(
    r"\bpeer\s+(?:group|compan(?:y|ies)|set)s?\b|\bcompensation\s+peers?\b", re.I
)
#: The longest lead line: a heading, or a sentence that introduces the list.
LEAD_CHARS = 300
#: The most sentences between a lead and its list.
BETWEEN = 2
#: The longest name, and the most words one holds ("International Business
#: Machines Corporation (IBM)").
NAME_CHARS = 80
NAME_WORDS = 8
#: The fewest names a list holds.
MIN_NAMES = 4
#: A line the section prints this often is page furniture.
FURNITURE = 3

_LEAVES = {"p", "div", "li", "td", "th", "h1", "h2", "h3", "h4", "h5", "h6"}
_CONTAINERS = {"p", "div", "li", "td", "th", "table", "ul", "ol", "tr"}
_PAGE = re.compile(r"\d{1,3}")
#: A row's label: the word for the peers, alone or after up to three words
#: ("Peers", "Large Peers", Visa's 2009-2015 tables), which ends no
#: company's name; never a lead (:data:`PEER`), which names a peer group,
#: peer companies or compensation peers.
_PEER_WORD = re.compile(r"^(?:\S+\s+){0,3}peers?$", re.I)
#: A name that opens in lower case: a capital inside its first word
#: ("eBay Inc.") or a domain ("salesforce.com").
_LOWER_NAME = re.compile(r"^(?:[a-z]+[A-Z]|[a-z][\w-]*\.com\b)")
#: A numbered step ("1.Consider initial list of companies").
_STEP = re.compile(r"^\d+\s*[.)]")
#: A full stop that ends a name, not a sentence: "Inc.", "Co.", "N.V.";
#: not a year's ("Became a private company in February 2019.").
_ABBREVIATED = re.compile(r"(?:^|\s)(?=\S*[A-Za-z])\S{1,5}\.$")
#: Bullets and marks a cell sets before or after a name.
_MARKS = re.compile(r"^[\s•●▪■◦\-–—*†‡§¹²³⁴⁵⁶⁷⁸⁹⁰]+|[\s*†‡§¹²³⁴⁵⁶⁷⁸⁹⁰]+$|\s*\(\d\)$")
#: A legal form a sentence's list sets after a comma ("Walmart Inc., The
#: Home Depot, Inc."), which belongs to the name before it.
_FORM = re.compile(
    r"^(?:inc|incorporated|corp|corporation|co|company|ltd|limited|llc|l\.?p|"
    r"plc|n\.?v|s\.?a|se|ag)\.?$",
    re.I,
)
#: The end of a sentence: a full stop after a word that is no legal form,
#: before a capital.
#: Where one sentence of a paragraph ends and the next begins.
_SENTENCES = re.compile(r"(?<=[a-z0-9)’'][.!?])\s+(?=[A-Z“\"])")
_SENTENCE_END = re.compile(r"(?<=[a-z0-9)’'])\.(?=\s+[A-Z]|\s*$)")


#: Where a table cell sits: its row and column in the table.
Place = tuple[int, int]


@dataclass(frozen=True)
class PeerList:
    """A lead line and the cells printed under it (or after its colon),
    each cell the lines a block prints, and the place of the table cell
    it is in (none outside a table, and for a sentence's list); blocks of
    one table cell share its place."""

    lead: str
    cells: tuple[tuple[str, ...], ...]
    places: tuple[Optional[Place], ...] = ()

    def place(self, k: int) -> Optional[Place]:
        return self.places[k] if k < len(self.places) else None

    @property
    def lines(self) -> int:
        return sum(len(c) for c in self.cells)


def _lines(el: Any) -> list[str]:
    """The element's text, a line per ``<br>``."""
    parts: list[str] = []
    if el.text:
        parts.append(el.text)
    for node in el.iterdescendants():
        if isinstance(node.tag, str):
            if node.tag.lower() == "br":
                parts.append("\n")
            if node.text:
                parts.append(node.text)
        if node.tail:
            parts.append(node.tail)
    text = without_zero_width("".join(parts))
    return [" ".join(line.split()) for line in text.split("\n") if line.split()]


@dataclass(frozen=True)
class Leaf:
    """An innermost block's lines, the table cell or list item it is part
    of (its path), and the table cell's table (its path) and place."""

    lines: list[str]
    cell: Optional[str] = None
    table: Optional[str] = None
    place: Optional[Place] = None


def _tag(el: Any) -> str:
    return el.tag.lower() if isinstance(el.tag, str) else ""


def _places(root: Any) -> dict[str, tuple[str, Place]]:
    """Each table cell's table and place, by the cell's path: its row among
    the table's own rows, its column among the row's cells."""
    tree = root.getroottree()
    out: dict[str, tuple[str, Place]] = {}
    for table in root.iter("table"):
        rows = table.xpath("./tr | ./thead/tr | ./tbody/tr | ./tfoot/tr")
        path = tree.getpath(table)
        for r, tr in enumerate(rows):
            for c, td in enumerate(x for x in tr if _tag(x) in ("td", "th")):
                out[tree.getpath(td)] = (path, (r, c))
    return out


def _leaves(root: Any) -> list[Leaf]:
    """Each innermost block's lines, in order, with its cell and table."""
    tree = root.getroottree()
    places = _places(root)
    out = []
    for el in root.iter():
        if _tag(el) not in _LEAVES:
            continue
        if any(_tag(d) in _CONTAINERS for d in el.iterdescendants()):
            continue
        cell = next(
            (a for a in [el, *el.iterancestors()] if _tag(a) in ("td", "th", "li")),
            None,
        )
        if cell is None:
            out.append(Leaf(_lines(el)))
            continue
        path = tree.getpath(cell)
        table, place = places.get(path, (None, None))
        out.append(Leaf(_lines(el), path, table, place))
    return out


#: "and" after a legal form, between two names: "FactSet Research Systems
#: Inc. and IHS Markit Ltd" (S&P Global's 2020-2022 proxies).
_AND_AFTER_FORM = re.compile(
    r"\b(?P<form>Inc|Corp|Co|Ltd|plc|LLC|Limited|Corporation|Incorporated|Company)"
    r"(?P<stop>\.?)\s+and\s+(?=[A-Z])"
)


def _with_forms_joined(lines: list[str]) -> list[str]:
    """A cell's lines with a legal form set on the line after its name's
    comma joined to it, "The PNC Financial Services Group," over "Inc."
    (Visa's), and a line of two names after a legal form split in two."""
    out: list[str] = []
    for line in lines:
        if out and out[-1].endswith(",") and is_legal_form(line):
            out[-1] = f"{out[-1]} {line}"
        else:
            out.append(line)
    return [part for line in out for part in _two_names(line)]


def _two_names(line: str) -> list[str]:
    found = _AND_AFTER_FORM.search(line)
    if found is None:
        return [line]
    # The legal form and its own full stop stay with its name.
    return [line[: found.end("stop")], line[found.end() :]]


def is_name(line: str) -> bool:
    """The line can be a company's name: short, no sentence, no colon."""
    words = line.split()
    if not words or len(line) > NAME_CHARS or len(words) > NAME_WORDS:
        return False
    if not any(c.isalpha() for c in line) or _PAGE.fullmatch(line):
        return False
    if line.endswith((":", ";", ",")) or _STEP.match(line):
        return False
    if line.endswith(".") and not _ABBREVIATED.search(line):
        return False
    return line[0].isupper() or line[0].isdigit() or _LOWER_NAME.match(line) is not None


def is_legal_form(line: str) -> bool:
    """The line is a legal form alone ("Corporation", "Inc."): the end of a
    name wrapped from the line or cell above it."""
    return _FORM.match(line.strip(" ,")) is not None


def _clean(line: str) -> str:
    return _MARKS.sub("", line).strip()


def _without_labels(leaves: list[Leaf]) -> list[Leaf]:
    """The leaves with a row's label passed over: a block that ends on the
    word for the peers ("Large Peers"), and the blocks of its table cell
    before it (Visa's 2010-2012 "Equivalent-Sized" over "Peers")."""
    out = list(leaves)
    for k, leaf in enumerate(leaves):
        text = " ".join(leaf.lines)
        if not _PEER_WORD.match(text) or PEER.search(text):
            continue
        out[k] = Leaf([], leaf.cell, leaf.table, leaf.place)
        j = k - 1
        while j >= 0 and leaf.cell is not None and leaves[j].cell == leaf.cell:
            out[j] = Leaf([], leaves[j].cell, leaves[j].table, leaves[j].place)
            j -= 1
    return out


def sentence_list(text: str) -> Optional[tuple[str, ...]]:
    """The names a sentence lists after its colon, as printed, or None:
    "... for the following peer companies: Walmart Inc., The Home Depot,
    Inc., ..., and Wesfarmers Limited." A legal form after a comma stays
    with the name before it."""
    if ":" not in text:
        return None
    rest = text.split(":", 1)[1]
    end = _SENTENCE_END.search(rest)
    if end is not None:
        rest = rest[: end.start()]
    pieces = [p.strip() for p in re.split(r"[,;]", rest)]
    names: list[str] = []
    for piece in pieces:
        piece = re.sub(r"^(?:and|&)\s+", "", piece).strip()
        if not piece:
            continue
        if names and _FORM.match(piece):
            names[-1] = f"{names[-1]}, {piece}"
            continue
        names.append(piece)
    names = [n for n in names if is_name(n)]
    return tuple(names) if len(names) >= MIN_NAMES else None


def peer_lists(section: bytes) -> Iterator[PeerList]:
    """Every list of names after a line naming the peer group."""
    root = parse_html(section)
    if root is None:
        return
    leaves = []
    for leaf in _leaves(root):
        lines = [line for line in (_clean(line) for line in leaf.lines) if line]
        leaves.append(Leaf(lines, leaf.cell, leaf.table, leaf.place))
    leaves = _without_labels(leaves)
    seen = Counter(line for leaf in leaves for line in leaf.lines)
    leaves = [
        Leaf(_with_forms_joined(leaf.lines), leaf.cell, leaf.table, leaf.place)
        for leaf in leaves
    ]
    k = 0
    while k < len(leaves):
        lead = _lead(" ".join(leaves[k].lines))
        if lead is None:
            k += 1
            continue
        found = _list_after(leaves, seen, k)
        if found is None:
            k += 1
            continue
        cells, places, j = found
        yield PeerList(lead, cells, places)
        k = j


def _lead(text: str) -> Optional[str]:
    """The line that introduces a list of peers, or None: a short line
    that names the peer group, or the last sentence of a paragraph that
    ends in a colon and names it there ("In setting total target
    compensation levels ... For 2025, the peer companies were:", Moody's
    2026 proxy)."""
    if len(text) <= LEAD_CHARS:
        return text if PEER.search(text) else None
    if not text.rstrip().endswith(":"):
        return None
    last = _SENTENCES.split(text.strip())[-1]
    return last if len(last) <= LEAD_CHARS and PEER.search(last) else None


_Found = tuple[tuple[tuple[str, ...], ...], tuple[Optional[Place], ...], int]


def _list_after(leaves: list[Leaf], seen: Counter[str], k: int) -> Optional[_Found]:
    """The cells of the list the lead at ``k`` introduces, their places,
    and the index after them, or None."""
    lead = " ".join(leaves[k].lines)
    in_lead = sentence_list(lead)
    if in_lead is not None:
        return tuple((n,) for n in in_lead), (), k + 1
    j, between = k + 1, 0
    cells: list[tuple[str, ...]] = []
    places: list[Optional[Place]] = []
    #: The table of the list's first cell, if it is in one.
    table: Optional[str] = None
    while j < len(leaves):
        lines = leaves[j].lines
        if not lines:
            j += 1
            continue
        text = " ".join(lines)
        in_table = cells and table is not None and leaves[j].table == table
        if cells and table is not None and not in_table:
            # A list set in a table ends with it.
            break
        # Page furniture is no cell of the list's table: a line repeated
        # there is a company's attribute (AMD's "Semiconductors").
        if not in_table and any(seen[line] >= FURNITURE for line in lines):
            if cells:
                break
            j += 1
            continue
        if all(is_name(line) for line in lines):
            if PEER.search(text) and not cells:
                # Another lead: the list, if any, is that one's.
                return None
            if not cells:
                table = leaves[j].table
            cells.append(tuple(lines))
            places.append(leaves[j].place)
            j += 1
            continue
        if cells:
            break
        listed = sentence_list(text)
        if listed is not None:
            return tuple((n,) for n in listed), (), j + 1
        between += 1
        if between > BETWEEN:
            return None
        j += 1
    if sum(len(c) for c in cells) < MIN_NAMES:
        return None
    return tuple(cells), tuple(places), j
