"""How the graph reads a member's name, and finds the node a name means.

- A member label of a nested split names its path, a step per axis
  ("Relationship Revenue - MIS - Corporate finance (CFG)"), as the KPI
  vocabulary reads it (``kpis.segments.line_names``): it is a cut of
  several lines, no line of its own.
- A name may end in its short name, in parentheses and maybe in quotes:
  Netflix's "United States and Canada (UCAN)", Uber's 'Asia Pacific
  ("APAC")', Moody's "Structured finance (SFG)". Either half names the
  line, so Netflix's letters' "UCAN" is that region. A short name is two
  to eight letters or "&", two of them capitals, so "Devices and Consumer
  (FY2013-FY2015)", Microsoft's own member for its fiscal 2013-2015
  segment, has none.
- A label as filed may end in a footnote mark ("Online stores (1)"), which
  is no part of it (the statements' ``FOOTNOTE_MARK`` in
  ``refresh/rules/facts.py``).
- A total names the line it totals: Walmart's releases split comparable
  sales by "Walmart U.S.", "Sam's Club" and "Total U.S.", the two together,
  which is the statements' "U.S." region. A whole of lines is no line of
  its own (:data:`WHOLE`): a total, the whole of the segments (Netflix's
  "Reportable Segment", Alphabet's 2011-2013 "Operating Segments").
"""

from __future__ import annotations

import re
from typing import Iterable, Optional

#: The separator of a nested split's steps.
PATH = " - "

_SHORT_NAME = re.compile(
    r"^(?P<long>.*\S)\s*\(\s*[\"“]?(?P<short>[A-Za-z&]{2,8})[\"”]?\s*\)$"
)
#: The statements' footnote mark (``refresh/rules/facts.FOOTNOTE_MARK``).
_FOOTNOTE_MARK = re.compile(r"\s*\(\d{1,2}\)\s*$")
#: The members that are a whole of lines, of the bookkeeping members
#: (``published.BOOKKEEPING``, which holds each of these): the others
#: (corporate, eliminations, hedging, unallocated and reconciling items)
#: reconcile the lines to the whole.
WHOLE = r"^total\b|reportable segment|^operating segments?$"
_WHOLE = re.compile(WHOLE, re.I)
_TOTAL = re.compile(r"^total\s+(?P<whole>\S.*)$", re.I)


def text_key(text: str) -> str:
    """The order of text where an order picks a row, the statements' own
    (``refresh/rules/ordering.text_key``): case aside first, then lowercase
    before uppercase, so a tie never rests on the order rows came in."""
    return text.casefold() + "\x00" + text.swapcase()


def is_path(member: str) -> bool:
    """Whether a member label names a nested split's path."""
    return PATH in member


def steps(member: str) -> list[str]:
    """A path's steps, first axis first."""
    return [s.strip() for s in member.split(PATH)]


def without_mark(name: str) -> str:
    """A label without a trailing footnote mark."""
    return _FOOTNOTE_MARK.sub("", name)


def short_names(name: str) -> tuple[str, ...]:
    """The two halves of a name that ends in its short name, else none."""
    found = _SHORT_NAME.match(name)
    if not found or sum(c.isupper() for c in found["short"]) < 2:
        return ()
    return (found["long"], found["short"])


def is_whole(name: str) -> bool:
    """Whether a member names a whole of lines (:data:`WHOLE`)."""
    return bool(_WHOLE.search(name))


def total_of(name: str) -> Optional[str]:
    """The line a total names ("Total U.S." is the U.S.), else none."""
    found = _TOTAL.match(name)
    return found["whole"] if found else None


def other_names(name: str) -> tuple[str, ...]:
    """The names a name stands for besides itself: without its footnote
    mark, and the halves of its short name."""
    bare = without_mark(name)
    out = [bare] if bare != name else []
    out += short_names(bare)
    return tuple(out)


def name_index(
    own: Iterable[tuple[str, int]], others: Iterable[tuple[str, int]] = ()
) -> dict[str, int]:
    """Each name, case aside, to the node it means.

    ``own`` are the nodes' own names, which always mean their node.
    ``others`` (labels as filed, short names) mean a node where no own name
    is theirs and no other node goes by them too: a name two nodes go by
    means neither.
    """
    index = {name.casefold(): node for name, node in own}
    claims: dict[str, set[int]] = {}
    for name, node in others:
        key = name.casefold()
        if key not in index:
            claims.setdefault(key, set()).add(node)
    index.update(
        (key, next(iter(nodes))) for key, nodes in claims.items() if len(nodes) == 1
    )
    return index


def resolve(index: dict[str, int], name: str) -> Optional[int]:
    """The node a name means, by the name or a name it stands for, or, for
    a total, by the name of the line it totals."""
    candidates = (name, *other_names(name))
    total = total_of(name)
    if total is not None:
        candidates += (total, *other_names(total))
    for candidate in candidates:
        node = index.get(candidate.casefold())
        if node is not None:
            return node
    return None
