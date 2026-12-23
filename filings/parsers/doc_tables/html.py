"""HTML documents to grids.

EDGAR exhibits print one table cell as several ``<td>``: the ``$`` in one,
the number in the next, the ``%`` or the closing parenthesis in a third, with
empty spacer cells between columns and header cells spanning a group of
them. A grid built cell by cell would hand :mod:`.cells` three columns for
one value. So this module rebuilds the table's *logical* columns:

1. Each ``<tr>`` becomes a list of placed cells (start column, span, text),
   colspans and rowspans honoured.
2. In each row, symbol-only cells (``$``, ``%``, ``)``, ``pts``) join the
   number beside them, giving one interval per printed value.
3. Intervals that overlap across rows are one logical column. Physical
   columns left of the first value column are the label.
4. Each row is written out as ``[label, col_1, ..., col_n]``; a header cell
   over several logical columns is repeated in each, which is what "colspans
   expanded" means for :mod:`.cells`.

Superscripts (``<sup>`` and Workiva's ``position:relative;top:-3pt`` spans)
are rendered as Unicode superscript characters, so a footnote mark can never
be read as a number later.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Iterator, Optional, cast

from lxml import html as lxml_html
from lxml.etree import _Element

from . import Grid
from .cells import is_dated_span, is_period_alone, scale_in, scale_match
from .encoding import decode
from .headers import is_span_alone
from .values import is_year, parse_value, split_footnote

_BLOCKS = {
    "p",
    "div",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "center",
    "li",
    "ul",
    "ol",
    "table",
    "br",
    "hr",
    "pre",
    "blockquote",
    "caption",
    "section",
    "article",
    "body",
    "dl",
    "dt",
    "dd",
}
_SKIP = {"script", "style", "head", "title", "noscript"}
_BOLD_TAGS = {"b", "strong", "th", "h1", "h2", "h3", "h4", "h5", "h6"}
_SUPERSCRIPT = str.maketrans("0123456789()+-", "⁰¹²³⁴⁵⁶⁷⁸⁹⁽⁾⁺⁻")
_SPACE = re.compile("[\\s\xa0\u2002\u2003\u2009\u200b]+")
#: Cell texts that belong to the number beside them rather than being a value.
_LEFT_SYMBOL = re.compile(r"^(?:\$|US\$|NT\$|€|£|¥|\(|\(\$|R\$|C\$|A\$)$")
_RIGHT_SYMBOL = re.compile(
    r"^(?:%|\)|\)%|%\)|pts?\.?|bps|bp|pp|ppts?|x|\*+|[⁰¹²³⁴⁵⁶⁷⁸⁹⁽⁾]+)$", re.I
)
#: A capital scale letter in a cell of its own right after a figure ("$ |
#: 969 | M", "(50 | )M", AMD's 2003-2006 Selected Corporate Data) is the
#: figure's: as a text cell it went to the next column, and each column read
#: its left neighbour's scale. A small letter there is a footnote
#: (Mastercard's "48 | b"), and a letter that follows no figure (TSMC's bond
#: tranche "B") stays text.
_SCALE_LETTER = re.compile(r"^\)?\s?[MBK]$")
#: Footnote marks listed in one superscript: "1,2", "(1, 3)", "a,b".
_MARK_LIST = re.compile(r"\(?(?:\d{1,2}|[A-Za-z])(?:\s*,\s*(?:\d{1,2}|[A-Za-z]))+\)?")
_LENGTH = re.compile(r"(-?(?:\d+\.?\d*|\.\d+))\s*(pt|px|em|in|%)?")
_PAREN_LINE = re.compile(r"^\(.*\)$")
_TRAILING_MARK = re.compile(r"(?:\s*[⁰¹²³⁴⁵⁶⁷⁸⁹⁽⁾*]+)+$")
_NOT_TITLE = re.compile(
    r"^(?:unaudited|subject to reclassification|continued|page \d+|\d+)$", re.I
)


def html_grids(html: str | bytes) -> list[Grid]:
    """Every ``<table>`` of the document as a grid, in document order."""
    if isinstance(html, bytes):
        html = decode(html)
    if not html.strip() or "<table" not in html.lower():
        return []
    # lxml rejects a str with an XML encoding declaration.
    html = re.sub(r"^\s*<\?xml[^>]*\?>", "", html)
    root = lxml_html.document_fromstring(html)
    grids: list[Grid] = []
    blocks: list[tuple[str, bool]] = []
    since: list[str] = []  # blocks since the previous table
    last_scale = ""  # the latest text stating a scale, in or between tables
    heading_scale = ""  # the latest scale an item's heading states
    heading_item = ""  # the item that heading names ("2", "7a")
    own_contexts: list[str] = []  # each table's context before a scale carried to it
    box_title = ""  # the name a box of heading lines gives the next table
    box_lines = 0  # how many of ``since`` the box printed
    for kind, payload, bold in _walk(root):
        if kind == "block":
            block = cast(str, payload)  # a block's payload is its text
            if block:
                blocks.append((block, bold))
                since.append(block)
                if _ITEM_HEADER.match(block):
                    # The item's heading, at its start or as each page's
                    # running header. Another item's heading that states
                    # none ends the scale: "Item 7A" or "Item 8" after an
                    # Item 7 in millions states its own.
                    item = _item_of(block)
                    if scale := _heading_scale(block):
                        heading_scale, heading_item = scale, item
                    elif item != heading_item and _is_item_heading(block):
                        heading_scale, heading_item = "", item
                elif len(blocks) > 1 and _ITEM_HEADER.match(blocks[-2][0]):
                    # The scale line right under the item's heading
                    # ("Item 2—Management's Discussion ..." over "(amounts
                    # in millions, except ...)"), printed once.
                    if scale := _scale_alone(block):
                        heading_scale = scale
                        heading_item = _item_of(blocks[-2][0])
            continue
        table = cast(_Element, payload)  # a table's is its element
        rows, indents = _table_rows(table)
        rows = _with_decimals_joined(rows)
        # Only a bold box is a heading: a box of plain text (highlights, a
        # footnote) is left as a table the next one may continue.
        box = _box_lines(table, rows) if _all_bold(table) else []
        previous = grids[-1] if grids else None
        period_line = ""
        if not since and previous is not None:
            # Nothing printed between two tables: the second continues the
            # first (a statement split across pages), and shares its title.
            title, context = previous.title, own_contexts[-1]
        else:
            # A box names the table only right above it: a heading printed
            # between them is the table's own.
            named = box_title if len(since) == box_lines else ""
            title = _caption(table) or named or _title(blocks)
            if _is_fragment(title) and since:
                # The end of a bracket the line before opened ("Except for
                # Per Share Amounts and Shares Outstanding)") names nothing:
                # the statement's name is in the bold lines above it, as in
                # a box (TSMC's unconsolidated and consolidated statements,
                # one after the other under the same lines but the name).
                run: list[str] = []
                for text, bold in reversed(blocks[-len(since) :]):
                    if not bold:
                        break
                    run.insert(0, text)
                title = _box_title(run) or title
            context = " ".join(since[-2:])
            if since and is_period_alone(since[-1]):
                period_line = since[-1]
        box_title = ""
        inner = _inner_title(rows)
        title = inner or title
        own = " ".join([context, title] + [" ".join(r) for r in rows[:6]])
        # A row of figures whose label states a scale ("Total cardholders
        # (000's)") states its own, not the table's.
        own_table = " ".join(
            [context, title]
            + [
                " ".join(r)
                for r in rows[:6]
                if not any(_FIGURE.match(c) for c in r[1:])
            ]
        )
        # An item's heading states the scale of the amounts under it, not a
        # row label of the table before (issue 432): it holds for a table of
        # amounts that states none but in its rows' own labels, while a table
        # of rates keeps the scale carried before.
        header_scale = (
            heading_scale
            if heading_scale and any(_CURRENCY_SIGN.search(c) for r in rows for c in r)
            else ""
        )
        # Releases state the scale once over a run of tables ("Non-GAAP
        # Reconciliations (in thousands, ...)"): the last statement above
        # still holds for a table that states none.
        unstated = scale_in(own) is None
        chained = (
            (context + " " + last_scale).strip() if unstated and last_scale else context
        )
        # A table continued after it reads the context it had before an
        # item heading's scale (``own_contexts``).
        own_contexts.append(chained)
        found = _scale_line([chained] + [r[0] for r in rows[:6]])
        context = (
            # Before the context, which may end in a lead-in's colon.
            (header_scale + " " + context).strip()
            if header_scale and scale_in(own_table) is None
            else chained
        )
        if found:
            last_scale = found
        grids.append(
            Grid(
                index=len(grids),
                rows=rows,
                title=title,
                context=context,
                indents=indents,
                # A table that names a statement in its own first rows is
                # that statement, not the page before it continued; a line's
                # caption over its rows ("Diluted net income per share") is
                # no such name.
                follows=previous is not None
                and not _names_statement(inner)
                and all(map(_is_furniture, since)),
                period_line=period_line,
            )
        )
        since = []
        if box:
            # A box of heading lines (TSMC's statements print their name,
            # period and scale in a one-cell table above the figures) heads
            # the next table as those lines would printed above it.
            blocks.extend((line, True) for line in box)
            since = list(box)
            box_title = _box_title(box)
            box_lines = len(since)
            box_scale = _scale_line(box)
            if box_scale:
                last_scale = box_scale
    return grids


def _box_lines(table: _Element, rows: list[list[str]]) -> list[str]:
    """The lines of a table that only holds heading text, else nothing.

    Such a table has a few rows of one text cell each and no figure: a
    statement's name, its period and its scale, one line each.
    """
    if not rows or len(rows) > 6 or any(any(r[1:]) for r in rows):
        return []
    if any(_FIGURE.match(r[0]) for r in rows):
        return []
    lines: list[str] = []
    for cell in table.iter("td", "th"):
        text = _text_lines(cell)
        lines.extend(line for line in (_clean(x) for x in text) if line)
    if not lines or sum(len(x) for x in lines) > 600:
        return []
    return lines


#: A line that dates a statement rather than naming it.
#: An MD&A heading that names a comparison ("Nine months ended September 30,
#: 2013 compared with nine months ended September 30, 2012") is the table's
#: title, not a statement's period line under its name.
_COMPARISON = re.compile(r"\bcompared (?:with|to)\b", re.I)
_CONTENTS = re.compile(r"^table of contents$", re.I)


#: Words a page repeats over its tables, bare or in parentheses.
_FURNITURE_WORDS = re.compile(
    r"^\(?(?:unaudited|subject to reclassification|continued|page \d{1,3})\)?$",
    re.I,
)


def _is_furniture(block: str) -> bool:
    """A line a page repeats, which names no table: a page number, a scale or
    "(Unaudited)" line, "Table of Contents".

    A footnote in parentheses ("(1) Includes share-based compensation") and
    a bare year ("2013") are not: the table after them is another one.
    """
    core = _TRAILING_MARK.sub("", block).strip()
    return (
        not core
        or (_PAREN_LINE.match(core) is not None and scale_in(core) is not None)
        or _FURNITURE_WORDS.match(core) is not None
        or _CONTENTS.match(core) is not None
        or re.fullmatch(r"[-–—\s]*\d{1,3}[-–—\s]*", core) is not None
    )


_PERIOD_LINE = re.compile(
    r"^(?:(?:for|as of|as at)\b|(?:three|six|nine|twelve)\s+months\b)", re.I
)


def _is_fragment(text: str) -> bool:
    """A line that closes a bracket it did not open."""
    core = _TRAILING_MARK.sub("", text)
    return core.endswith(")") and "(" not in core


def _box_title(lines: list[str]) -> str:
    """The statement's name among a box's lines: the last that is not a
    parenthetical, the end of one ("Except for Per Share Amounts and
    Shares Outstanding)") or the period line under the name."""
    for line in reversed(lines):
        core = _TRAILING_MARK.sub("", line)
        if len(core) >= 200 or not re.search(r"[A-Za-z]", core):
            continue
        if core.startswith("(") or (core.endswith(")") and "(" not in core):
            continue
        if _PERIOD_LINE.match(core) or _NOT_TITLE.match(core):
            continue
        if _CONTENTS.match(core):
            continue
        return core
    return ""


def _text_lines(element: _Element) -> list[str]:
    """An element's text broken at its ``<br>`` and block children."""
    parts: list[str] = [""]

    def visit(node: _Element, sup: bool) -> None:
        tag = node.tag.lower() if isinstance(node.tag, str) else ""
        if tag in _SKIP:
            return
        sup = sup or (bool(tag) and _is_superscript(node))
        if tag == "br" or tag in _BLOCKS:
            parts.append("")
        if tag and node.text:
            parts[-1] += _superscript(node.text) if sup else node.text
        for child in node:
            visit(child, sup)
            if child.tail:
                parts[-1] += _superscript(child.tail) if sup else child.tail
        if tag in _BLOCKS:
            parts.append("")

    visit(element, False)
    return parts


def _walk(element: _Element) -> Iterator[tuple[str, object, bool]]:
    """Blocks of text and tables in document order.

    A table that holds another table is a layout table: its cells are walked
    as blocks, so only the innermost tables become grids.
    """
    inline: list[str] = []
    inline_bold: list[bool] = []

    def flush() -> Iterator[tuple[str, object, bool]]:
        text = _clean(" ".join(inline))
        if text:
            yield "block", text, all(inline_bold) and bool(inline_bold)
        inline.clear()
        inline_bold.clear()

    if element.text and element.text.strip():
        inline.append(element.text)
        inline_bold.append(_is_bold(element))
    for child in element:
        tag = child.tag if isinstance(child.tag, str) else ""
        tag = tag.lower()
        if tag in _SKIP or not tag:
            pass
        elif tag == "table" and child.find(".//table") is None:
            yield from flush()
            yield "table", child, False
        elif tag in _BLOCKS or tag in {"tr", "td", "th", "tbody"}:
            yield from flush()
            if _has_block(child):
                yield from _walk(child)
            else:
                text = _clean(_text(child))
                if text:
                    yield "block", text, _is_bold(child) or _all_bold(child)
        else:
            if _has_block(child):
                yield from flush()
                yield from _walk(child)
            else:
                text = _text(child)
                if text.strip():
                    inline.append(text)
                    inline_bold.append(_is_bold(child) or _all_bold(child))
        if child.tail and child.tail.strip():
            inline.append(child.tail)
            inline_bold.append(_is_bold(element))
    yield from flush()


def _has_block(element: _Element) -> bool:
    for child in element.iter():
        if child is element or not isinstance(child.tag, str):
            continue
        if child.tag.lower() in _BLOCKS or child.tag.lower() in {"tr", "td"}:
            return True
    return False


def _style(element: _Element) -> dict[str, str]:
    style = element.get("style")
    out: dict[str, str] = {}
    if not style:
        return out
    for part in style.split(";"):
        if ":" in part:
            key, value = part.split(":", 1)
            out[key.strip().lower()] = value.strip().lower()
    return out


def _is_underlined(element: _Element) -> bool:
    """Underlined outside a link: a link's underline ("Table of Contents",
    "Back to index") marks no heading."""
    if element.tag != "u" and "underline" not in _style(element).get(
        "text-decoration", ""
    ):
        return False
    node: Optional[_Element] = element
    while node is not None:
        if node.tag == "a":
            return False
        node = node.getparent()
    return not any(n.tag == "a" for n in element.iter())


def _is_bold(element: _Element) -> bool:
    """Bold, or underlined, which marks a heading the same way: Walmart's
    10-Q MD&A underlines "Walmart U.S. Segment" over the segment's table."""
    if element.tag in _BOLD_TAGS or _is_underlined(element):
        return True
    style = _style(element)
    weight = style.get("font-weight", "")
    return weight in {"bold", "bolder"} or weight.isdigit() and int(weight) >= 600


def _all_bold(element: _Element) -> bool:
    """Every piece of text under ``element`` sits in a bold element."""
    found = False
    for node in element.iter():
        if not isinstance(node.tag, str):
            # lxml-stubs types every tag as str; a comment's is a function.
            continue  # type: ignore[unreachable]
        own = (node.text or "").strip()
        if own:
            found = True
            if not any(_is_bold(a) for a in _self_and_ancestors(node, element)):
                return False
        tail = (node.tail or "").strip()
        if tail and node is not element:
            parent = node.getparent()
            if parent is None or not any(
                _is_bold(a) for a in _self_and_ancestors(parent, element)
            ):
                return False
    return found


def _self_and_ancestors(node: Optional[_Element], stop: _Element) -> Iterator[_Element]:
    while node is not None:
        yield node
        if node is stop:
            return
        node = node.getparent()


def _is_superscript(element: _Element) -> bool:
    if element.tag == "sup":
        return True
    style = _style(element)
    if style.get("vertical-align") in {"super", "top"} and element.tag != "td":
        return True
    top = style.get("top", "")
    return style.get("position") == "relative" and top.startswith("-")


def _text(element: _Element) -> str:
    """Text of an element, superscripts as superscript characters."""
    parts: list[str] = []

    def visit(node: _Element, sup: bool) -> None:
        tag = node.tag.lower() if isinstance(node.tag, str) else ""
        if tag in _SKIP:
            return
        sup = sup or (bool(tag) and _is_superscript(node))
        if tag == "br":
            parts.append(" ")
        if tag and node.text:
            parts.append(_superscript(node.text) if sup else node.text)
        for child in node:
            visit(child, sup)
            if child.tail:
                parts.append(_superscript(child.tail) if sup else child.tail)
        if tag in {"p", "div", "li"}:
            parts.append(" ")

    visit(element, False)
    return "".join(parts)


def _superscript(text: str) -> str:
    """Superscript text as a footnote mark: "¹", "⁽¹⁾", "⁽a⁾".

    A list of marks ("1,2" beside Walmart's "Comp sales (ex. fuel)", "3,4"
    after ASML's "Dec 31, 2017") becomes one mark each, "⁽¹⁾⁽²⁾", so it is
    read as footnotes 1 and 2 rather than left in the label or glued to the
    year as "20173,4".
    """
    text = text.strip()
    if not text:
        return ""
    if re.fullmatch(r"[\d()+\-]+", text):
        return text.translate(_SUPERSCRIPT)
    if re.fullmatch(r"\(?[A-Za-z]{1,2}\)?", text):
        return "⁽" + text.strip("()") + "⁾"
    if _MARK_LIST.fullmatch(text):
        marks = re.split(r"\s*,\s*", text.strip("()"))
        return "".join("⁽" + m.translate(_SUPERSCRIPT) + "⁾" for m in marks)
    return text


def _clean(text: str) -> str:
    return _SPACE.sub(" ", text).strip()


def _caption(table: _Element) -> str:
    caption = table.find("caption")
    if caption is None:
        return ""
    return _clean(_text(caption))[:200]


def _title(blocks: list[tuple[str, bool]]) -> str:
    """Nearest heading above the table.

    A bold, short block, skipping the parenthetical lines that sit between a
    statement's name and its table ("(In millions)", "(Unaudited)"), and a
    period line right under a bold heading: "Condensed Statement of Cash
    Flows (Unconsolidated)" over "For the Six Months Ended June 30, 2006 ..."
    names the table, and only the name says which basis it is on.
    """
    for i in range(len(blocks) - 1, -1, -1):
        text, bold = blocks[i]
        if not text or not bold or len(text) >= 200:
            continue
        # A footnote mark after the parenthetical is not part of the line:
        # "(Figures in Millions of New Taiwan Dollars (NTD)) ⁽¹⁾".
        core = _TRAILING_MARK.sub("", text)
        if _PAREN_LINE.match(core) or _NOT_TITLE.match(core):
            continue
        if _CONTENTS.match(core):
            # A page's link back names nothing.
            continue
        if (
            _PERIOD_LINE.match(core)
            and not _COMPARISON.search(core)
            and i > 0
            and _is_heading_line(blocks[i - 1])
        ):
            continue
        if not re.search(r"[A-Za-z]", text):
            continue
        return text
    return ""


def _is_heading_line(block: tuple[str, bool]) -> bool:
    """A bold block that could name a table: short, with letters, no period.

    "Table of Contents", a page's link back, names nothing.
    """
    text, bold = block
    core = _TRAILING_MARK.sub("", text)
    return (
        bold
        and 0 < len(text) < 200
        and re.search(r"[A-Za-z]", text) is not None
        and not _PAREN_LINE.match(core)
        and not _NOT_TITLE.match(core)
        and not _PERIOD_LINE.match(core)
        and not _CONTENTS.match(core)
    )


def _scale_line(texts: list[str]) -> str:
    """The last of ``texts`` that states a scale, cut to its parenthetical.

    Where no parenthetical states it alone (TSMC's "(Expressed in Millions
    of New Taiwan Dollars ("NTD") and U.S. Dollars ("USD") Except for Per
    Share Amounts ...)" nests its own), the words around the scale are kept:
    the first 200 characters of the line ended before it.
    """
    for text in reversed(texts):
        found = scale_match(text) if text else None
        if found is not None:
            for group in re.findall(r"\([^()]*\)", text):
                if scale_in(group) is not None:
                    return cast(str, group)  # re.findall's are typed Any
            at = found[0]
            return text[max(0, at.start() - 100) : at.end() + 100]
    return ""


_CURRENCY_SIGN = re.compile(r"[$€£¥]")
#: A report's running header names its item: "Item 2—Management's ...".
_ITEM_HEADER = re.compile(r"item\s*\d+[a-z]?\b", re.I)


def _item_of(block: str) -> str:
    """The item a block that opens on "Item" names: "7a" of "Item 7A."."""
    found = re.match(r"item\s*(\d+[a-z]?)\b", block, re.I)
    return found.group(1).lower() if found else ""


def _is_item_heading(block: str) -> bool:
    """An item's heading, not a sentence that opens on one: "Item 7A.
    Quantitative and Qualitative Disclosures About Market Risk", not "Item
    1A of our annual report describes ...". Its title opens on a capital,
    and the item's own number and stop end no sentence."""
    if len(block) > 200:
        return False
    title = re.sub(r"^item\s*\d+[a-z]?\s*[.:\-\u2013\u2014]*\s*", "", block, flags=re.I)
    title = re.sub(r"\([^()]*\)", " ", title).strip(' "“')
    return (
        title[:1].isupper()
        and not title.endswith(".")
        and not re.search(r"[.!?]\s+[A-Z]", title)
    )


def _heading_scale(block: str) -> str:
    """The scale a report's running page header, which names its item,
    states in parentheses, else "".

    A 10-Q's MD&A repeats "Item 2—Management's Discussion and Analysis ...
    (Continued) (dollars in millions, except per share and warehouse number
    data)" at the top of every page (Costco's), and that scale holds for
    the tables of amounts below it, not a scale a table before it printed
    in a row's label ("Total cardholders (000s)", issue 432). A sentence is
    no heading.
    """
    if len(block) > 300 or "(" not in block or not _ITEM_HEADER.match(block):
        return ""
    # A stop after the closing parenthesis ends no sentence (Costco's
    # fiscal 2012 10-Qs: "... (dollars in millions, ... data).").
    block = re.sub(r"\)\.\s*$", ")", block)
    outside = re.sub(r"\([^()]*\)", " ", block).strip()
    if outside.endswith(".") or re.search(r"[.!?]\s+[A-Z]", outside):
        return ""
    for group in re.findall(r"\([^()]*\)", block):
        if scale_in(group) is not None:
            return cast(str, group)
    return ""


def _scale_alone(block: str) -> str:
    """A line that is only a parenthetical stating a scale, else ""."""
    block = block.strip()
    if not (block.startswith("(") and block.endswith(")")) or len(block) > 200:
        return ""
    return block if scale_in(block) is not None else ""


def _inner_title(rows: list[list[str]]) -> str:
    """A statement name printed in the table's own first rows.

    Rows before the first one with text over the value columns, holding a
    label only: "NVIDIA CORPORATION", "CONDENSED CONSOLIDATED BALANCE
    SHEETS", "(In millions)". The last that is not parenthetical and has two
    words or more wins; a lone "GAAP" over a summary is not a title, nor a
    span with its day ("Three months ended,", ASML's quarterly summaries,
    whose statement's name is printed above the table).
    """
    found = ""
    for row in rows:
        if any(row[1:]):
            break
        text = row[0]
        if (
            len(text) < 200
            and len(text.split()) >= 2
            and not _PAREN_LINE.match(text)
            and not text.endswith(":")
            and re.search(r"[A-Za-z]", text)
            # A span alone heads the value column, not the table
            # (cells._span_over_values), and so does a span with its day
            # (cells._under_span_words).
            and not is_span_alone(text)
            and not is_dated_span(text)
        ):
            found = text
    return found


_STATEMENT_WORDS = re.compile(
    r"\b(?:statements?|balance sheets?|reconciliations?|outlook|summary|highlights)\b",
    re.I,
)


def _names_statement(text: str) -> bool:
    """Whether a first-row title names a statement or table, not a line.

    A name in capitals ("CONDENSED CONSOLIDATED BALANCE SHEETS", "NVIDIA
    CORPORATION") or one with a statement's words ("Reconciliation of GAAP
    to Non-GAAP"); a line caption in sentence case over its rows ("Diluted
    net income per share") names none.
    """
    if not text:
        return False
    letters = re.sub(r"[^A-Za-z]", "", text)
    return letters.isupper() or bool(_STATEMENT_WORDS.search(text))


@dataclass
class _Placed:
    start: int
    span: int
    text: str
    #: The cell, whose indent is measured only if it heads a row label.
    td: _Element


#: A cell that prints a figure: "$104.8", "8.2%", "(0.3)", "~80 bps".
_FIGURE = re.compile(r"^[($~<>\-–−]*\s*\$?\s*\d")


def _with_rows_under_headers(placed: list[list[_Placed]]) -> None:
    """Move a row's figures right under their headers where the filer set
    them a cell too far left.

    Walmart's Walmart U.S. tables of Q4 FY2021 to Q4 FY2023 print an empty
    cell after the segment's name in the header row, so "Q3 FY23" stood
    over the prior year's figures and "Change" past the last one, while
    the operating income row sits under the headers as printed. The table
    shows which rows are off: a row with a value under the header's empty
    cell, which moved one cell right still ends within the last header,
    while every other row already sits under the headers. Only then are
    those rows moved.
    """
    body = [[c for c in row if c.start > 0 and _FIGURE.match(c.text)] for row in placed]
    first_body = next((k for k, cells in enumerate(body) if cells), None)
    if first_body is None:
        return
    v0 = min(c.start for cells in body[first_body:] for c in cells)
    for row in placed[:first_body]:
        after = [c for c in row if c.start > 0]
        texts = [c for c in after if c.text]
        gap = [c for c in after if not c.text and c.start == v0]
        if not texts or not gap or texts[0].start != v0 + gap[0].span:
            continue
        shift = gap[0].span
        head_end = max(c.start + c.span for c in texts)
        moved = []
        for cells in placed[first_body:]:
            values = [c for c in cells if c.start >= v0 and c.text]
            if not values:
                continue
            end = max(c.start + c.span for c in values)
            if any(c.start == v0 for c in values):
                if end + shift > head_end:
                    return
                moved.append(cells)
            elif end > head_end or min(c.start for c in values) < v0 + shift:
                return
        seen: set[int] = set()
        for cells in moved:
            for c in cells:
                if c.start >= v0 and id(c) not in seen:
                    seen.add(id(c))
                    c.start += shift
        return


def _headers_over_values(
    placed: list[list[_Placed]],
    intervals: list[list[_Interval]],
    labelled: list[bool],
    label_end: int,
) -> set[int]:
    """Header cells that start left of the values and reach over them.

    TSMC's 2005-2006 releases span "2Q06" and "Amount*" over a spacer cell
    and the first value column, so the header starts before the values do
    and read as a row label, leaving the quarter's figures with no header.
    In a header row that prints several headers, a cell that starts right
    of every row label and ends past the start of the values heads the
    column it reaches. A lone line ("(Unit: NT$ million, except for EPS)")
    stays where it is. The row may print its own label within the row
    labels' columns (parser 45): Broadcom's fiscal 2016 "Other Quarterly
    Data" heads its quarters "Net Revenue by Segment | Q1 16 | Q4 15 | Q1
    15", and "Q1 16" had joined the label.

    So does a header row in the middle of the table, over a block whose
    values start further left than the block above (parser 41): a data
    sheet prints the segments' revenue from the fifth column and, under a
    second header, the products' units from the third, and the second
    header's quarter and "Units" over the quarter's units had read as row
    labels.
    """
    body = [
        k
        for k, (rows, has_label) in enumerate(zip(intervals, labelled))
        if has_label and any(lo >= label_end for lo, *_ in rows)
    ]
    if not body:
        return set()
    label_stop = max(
        (
            c.start + c.span
            for k in body
            for c in placed[k]
            if c.text and c.start < label_end
        ),
        default=0,
    )
    in_body = set(body)
    out: set[int] = set()
    for k, row in enumerate(placed):
        if k in in_body:
            continue
        texts = [c for c in row if c.text]
        if texts and texts[0].start + texts[0].span <= label_stop:
            texts = texts[1:]
        if len(texts) < 2 or any(c.start < label_stop for c in texts):
            continue
        for c in texts:
            if c.start < label_end < c.start + c.span:
                out.add(id(c))
    return out


def _is_figure(c: _Placed) -> bool:
    """A cell that prints a figure, not a sign or a unit alone beside it;
    a year with its footnote mark ("2018 ⁽¹⁾") heads a column."""
    if not c.text or not _FIGURE.match(c.text) or is_year(split_footnote(c.text)[0]):
        return False
    return parse_value(c.text) is not None


def _spanned_figures(
    placed: list[list[_Placed]], r: int
) -> dict[int, set[tuple[int, int]]]:
    """The figures each header of row ``r`` heads, by its cell, for the
    headers over two figures or more of one row."""
    first = next((k for k, row in enumerate(placed) if any(map(_is_figure, row))), 0)
    figures = [
        (k, c.start + c.span - 1)
        for k in range(first, len(placed))
        for c in placed[k]
        if _is_figure(c)
    ]
    out = {}
    for c in placed[r]:
        under = {(k, col) for k, col in figures if c.start <= col < c.start + c.span}
        rows = [k for k, _ in under]
        if c.text and any(rows.count(k) > 1 for k in rows):
            # Each figure by its row and its order in the row, which a
            # move of the header row leaves as it was.
            out[id(c.td)] = under
    return out


def _header_fit(placed: list[list[_Placed]]) -> tuple[int, int, list[tuple[int, int]]]:
    """How a table's header rows sit over its figures: the columns of
    figures no header heads, the headers over no figures, and each header
    row that opens on an empty cell, holds a header spanning the rows below
    and ends short of the figures, with the columns it is short by."""

    figure = _is_figure
    first = next((r for r, row in enumerate(placed) if any(figure(c) for c in row)), 0)
    if not first:
        return 0, 0, []
    columns = {c.start + c.span - 1 for row in placed[first:] for c in row if figure(c)}
    width = max(
        c.start + c.span
        for row in placed[first:]
        if any(figure(c) for c in row)
        for c in row
    )
    lo = min(c.start for row in placed[first:] for c in row if figure(c))
    headed: set[int] = set()
    idle = 0
    short = []
    for r, row in enumerate(placed[:first]):
        texts = [c for c in row if c.text]
        for c in texts:
            under = {col for col in columns if c.start <= col < c.start + c.span}
            headed |= under
            idle += not under and c.start >= lo
        end = max((c.start + c.span for c in row), default=0)
        if (
            texts
            and row[0].start == 0
            and not row[0].text
            and end < width
            and any(_int(c.td.get("rowspan"), 1) > 1 for c in texts)
        ):
            short.append((r, width - end))
    return len(columns - headed), idle, short


def _with_short_headers_padded(
    table: _Element, placed: list[list[_Placed]]
) -> list[list[_Placed]]:
    """The table placed again with a header row that ends short of the
    figures set that many columns right, where then fewer columns of
    figures lack a header, every header sits over figures and a header over
    several columns of figures still heads them all (parser 46).

    Uber's 10-K MD&A tables of FY2019 to FY2025 print the row of "Year
    Ended December 31," and the change headers six columns short of the
    figures, the changes spanning the row of years too: "2019 to 2020 %
    Change" sat over 2020's figures, pushed "2020" over a spacer, and the
    last change had no header. Moving a span row whose last header alone
    ends short (Amazon's) is ``_within_width``'s.
    """
    unheaded, idle, short = _header_fit(placed)
    if not unheaded:
        return placed
    for r, by in short:
        again = _place(table, {r: by})
        after, after_idle, _ = _header_fit(again)
        spanned = _spanned_figures(placed, r)
        moved = _spanned_figures(again, r)
        if (
            after < unheaded
            and after_idle == 0 < idle
            and all(cols <= moved.get(td, set()) for td, cols in spanned.items())
        ):
            return again
    return placed


def _table_rows(table: _Element) -> tuple[list[list[str]], list[int]]:
    placed = _place(table)
    if not placed:
        return [], []
    placed = _with_short_headers_padded(table, placed)
    _with_rows_under_headers(placed)
    intervals = [_value_intervals(row) for row in placed]
    labelled = _labelled(placed)
    label_end = _label_end(placed, intervals, labelled)
    columns = _logical_columns(intervals, label_end, labelled)
    heads = _headers_over_values(placed, intervals, labelled, label_end)
    rows: list[list[str]] = []
    raw_indents: list[Optional[float]] = []
    for row, row_intervals in zip(placed, intervals):
        out = [""] * (len(columns) + 1)
        label_parts: list[str] = []
        indent: Optional[float] = None
        for cell in row:
            if not cell.text or id(cell) in heads:
                continue
            if cell.start < label_end and not _LEFT_SYMBOL.match(cell.text):
                label_parts.append(cell.text)
                if indent is None:
                    indent = _indent(cell.td)
        for lo, hi, text, core_lo, core_hi in row_intervals:
            if lo < label_end:
                continue
            # A value lands in one column; a year heads every column it spans.
            spread = is_year(split_footnote(text)[0])
            for k, (c_lo, c_hi) in enumerate(columns):
                if core_lo < c_hi and core_hi > c_lo:
                    out[k + 1] = (out[k + 1] + " " + text).strip()
                    if not spread:
                        break
        # Text cells (headers, notes) that are not part of a value interval.
        for cell in row:
            if not cell.text or (cell.start < label_end and id(cell) not in heads):
                continue
            if _LEFT_SYMBOL.match(cell.text) or _RIGHT_SYMBOL.match(cell.text):
                continue
            # A year that heads the values from left of them is placed here,
            # since the values' loop skips what starts left of the values.
            if id(cell) not in heads and any(
                v[0] <= cell.start < v[1] for v in row_intervals
            ):
                continue
            hit = [
                k
                for k, (c_lo, c_hi) in enumerate(columns)
                if cell.start < c_hi and cell.start + cell.span > c_lo
            ]
            if not hit:
                # A header cell over a "$" slot only: the column to its right.
                hit = [k for k, (c_lo, _) in enumerate(columns) if c_lo >= cell.start][
                    :1
                ]
            for k in hit:
                out[k + 1] = (out[k + 1] + " " + cell.text).strip()
        out[0] = _clean(" ".join(label_parts))
        rows.append(out)
        raw_indents.append(indent if out[0] else None)
    # Drop rows with no text at all (spacer rows).
    kept = [(r, i) for r, i in zip(rows, raw_indents) if any(r)]
    rows = [r for r, _ in kept]
    return rows, _indent_levels([i for _, i in kept])


def _place(
    table: _Element, pad: Optional[dict[int, int]] = None
) -> list[list[_Placed]]:
    """Cells of each row at their physical column, spans honoured.

    A rowspan covers the rows below it whatever they print: a cell whose
    colspan runs over the covered slot (a malformed table) does not carry
    the rowspan into a later row. ``pad`` sets a row's own cells that
    many columns further right (``_with_short_headers_padded``).

    A row or cell the filer hid (``visibility:hidden``, ``display:none``)
    prints nothing, and keeps its columns (parser 41): Apple's fiscal 2010
    to 2012 releases set a hidden "September 30," over every column, so
    the quarters' headers read two dates and none was placed.
    """
    out: list[list[_Placed]] = []
    pending: dict[int, tuple[int, _Placed]] = {}  # column -> (rows left, cell)

    def count_down(start: int) -> _Placed:
        left, cell = pending[start]
        if left <= 1:
            del pending[start]
        else:
            pending[start] = (left - 1, cell)
        return cell

    for tr in table.iter("tr"):
        if tr.getparent() is not None and _owning_table(tr) is not table:
            continue
        hidden_row = _is_hidden(tr)
        row: list[_Placed] = []
        col = (pad or {}).get(len(out), 0)
        due = set(pending)

        def take_pending() -> None:
            nonlocal col
            while col in pending:
                due.discard(col)
                cell = count_down(col)
                row.append(_Placed(col, cell.span, cell.text, cell.td))
                col += cell.span

        for td in tr:
            if not isinstance(td.tag, str) or td.tag.lower() not in {"td", "th"}:
                continue
            take_pending()
            span = _int(td.get("colspan"), 1)
            rowspan = _int(td.get("rowspan"), 1)
            text = "" if hidden_row or _is_hidden(td) else _cell_text(td)
            cell = _Placed(col, span, text, td)
            row.append(cell)
            if rowspan > 1:
                pending[col] = (rowspan - 1, cell)
            col += span
        take_pending()
        # Rowspans that start beyond this row's own cells.
        for start in sorted(c for c in due if c >= col):
            cell = count_down(start)
            row.append(_Placed(start, cell.span, cell.text, cell.td))
        # Rowspans a wider cell of this row ran over.
        for start in due:
            if start < col:
                count_down(start)
        out.append(row)
    _within_width(out)
    return out


def _within_width(placed: list[list[_Placed]]) -> None:
    """A header row whose spans run past the table's rows of figures loses
    the empty cells its wide cells already cover (parser 45).

    Some filings of 2019 and 2020 give a header cell the colspan of the
    columns it heads and still print the cells it covers, empty, after it:
    Amazon's Q2 2020 10-Q heads its net sales table "Three Months Ended June
    30," over nine columns (three cells of three) and then prints the two it
    covers, so "Six Months Ended June 30," sat over the second "2020" alone
    and its "2019" read as fiscal 2019; Broadcom's fiscal 2020 highlights
    put "Non-GAAP" and its quarters one column right of their figures, and
    S&P Global's 2020 revenue by geographic area "International". The row
    is cut at the width of the widest row of figures where only empty
    cells run past it, or else first loses, after each cell wider than the
    row's usual cell, as many empty cells as it covers less one; the second is taken only where more of the row's headers then
    sit over a column of figures (S&P Global's 2011 segment tables print
    one empty cell too many at the end of the year row, and their years
    span two columns each). A row that ends short of the figures in a wide
    header after an empty cell moves that header to the table's edge,
    where it then sits over the columns of figures it did and more
    (Amazon's Q1 releases
    from 2021 print two spacer cells fewer in their span row). A row of
    figures, a row that does not fit either way, and a row not laid out
    from the first column by its own cells are left as they are.
    """
    ends = [max((c.start + c.span for c in row), default=0) for row in placed]

    def figure(c: _Placed) -> bool:
        return bool(c.text) and not is_year(c.text) and parse_value(c.text) is not None

    rows_of_figures = [row for row in placed if any(figure(c) for c in row)]
    if not rows_of_figures:
        return
    width = max(e for row, e in zip(placed, ends) if any(figure(c) for c in row))
    columns = {
        c.start + c.span - 1 for row in rows_of_figures for c in row if figure(c)
    }

    def fitted(row: list[_Placed], drop: set[int]) -> Optional[list[_Placed]]:
        """The row without the cells dropped, cut at the table's width
        where only empty cells run past it."""
        out, start = [], 0
        for k, c in enumerate(row):
            if k in drop:
                continue
            if start + c.span > width:
                if c.text:
                    return None
                if start < width:
                    out.append(_Placed(start, width - start, c.text, c.td))
            else:
                out.append(_Placed(start, c.span, c.text, c.td))
            start += c.span
        return out

    def over_figures(row: list[_Placed]) -> int:
        return sum(
            1
            for c in row
            if c.text and any(c.start <= col < c.start + c.span for col in columns)
        )

    def figures_under(c: _Placed) -> set[int]:
        return {col for col in columns if c.start <= col < c.start + c.span}

    for r, row in enumerate(placed):
        excess = ends[r] - width
        if excess == 0 or not any(c.text for c in row):
            continue
        if any(figure(c) for c in row):
            continue
        expected = 0
        for c in row:
            if c.start != expected:
                break
            expected += c.span
        else:
            if excess < 0:
                last = row[-1]
                if (
                    len(row) >= 2
                    and last.text
                    and not row[-2].text
                    and figures_under(last)
                    and figures_under(
                        _Placed(last.start - excess, last.span, "", last.td)
                    )
                    > figures_under(last)
                ):
                    # Moved, it heads every column of figures it headed and
                    # more.
                    # The row printed fewer spacer cells than the rows under
                    # it, so its last header ends short of the figures it
                    # heads: Amazon's Q1 releases from 2021 set "Twelve
                    # Months Ended March 31," over the first trailing year
                    # alone.
                    placed[r] = [
                        *row[:-1],
                        _Placed(last.start - excess, last.span, last.text, last.td),
                    ]
                continue
            spans = [c.span for c in row]
            unit = max(set(spans), key=lambda s: (spans.count(s), -s))
            drop: set[int] = set()
            for k, c in enumerate(row):
                covered = c.span // unit - 1 if c.text and c.span > unit else 0
                n = k + 1
                while covered > 0 and n < len(row) and not row[n].text:
                    if excess >= row[n].span:
                        drop.add(n)
                        excess -= row[n].span
                    covered -= 1
                    n += 1
            options = [o for o in (fitted(row, set()), fitted(row, drop)) if o]
            if options:
                placed[r] = max(options, key=over_figures)


def _is_hidden(element: _Element) -> bool:
    """A row or cell whose own style keeps it off the page."""
    style = _style(element)
    return style.get("visibility") == "hidden" or style.get("display") == "none"


def _owning_table(element: _Element) -> Optional[_Element]:
    node = element.getparent()
    while node is not None and node.tag != "table":
        node = node.getparent()
    return node


def _int(value: Optional[str], default: int) -> int:
    if value is None:
        return default
    try:
        number = int(str(value).strip())
    except (TypeError, ValueError):
        return default
    return max(1, min(number, 100))


def _cell_text(td: _Element) -> str:
    return _clean(_text(td))


def _indent(td: _Element) -> float:
    """Left offset of the cell's text in points, from styles and nbsp."""
    total = 0.0
    for node in td.iter():
        if not isinstance(node.tag, str):
            # lxml-stubs types every tag as str; a comment's is a function.
            continue  # type: ignore[unreachable]
        style = _style(node)
        for key in ("padding-left", "margin-left", "text-indent"):
            total += _points(style.get(key, ""))
        padding = style.get("padding", "")
        if padding:
            parts = padding.split()
            if len(parts) == 4:
                total += _points(parts[3])
            elif len(parts) in (2, 3):
                total += _points(parts[1])
            elif len(parts) == 1:
                total += _points(parts[0])
        if node is not td and (node.text or "").strip():
            break
    # A cell of a document parsed by lxml.html is an HtmlElement.
    raw = (cast(lxml_html.HtmlElement, td).text_content() or "").replace("\r", "")
    leading = len(raw) - len(raw.lstrip("\xa0 \t\n"))
    nbsp = raw[:leading].count("\xa0")
    return total + nbsp * 3.0


def _points(value: str) -> float:
    match = _LENGTH.match(value.strip())
    if not match:
        return 0.0
    number = float(match.group(1))
    unit = match.group(2) or "px"
    factor = {"pt": 1.0, "px": 0.75, "em": 10.0, "in": 72.0, "%": 0.0}[unit]
    return number * factor


def _indent_levels(raw: list[Optional[float]]) -> list[int]:
    """Rank the distinct label offsets of a table into levels 0, 1, 2, ...

    Offsets within 2pt are one level: cell padding differs by a point or two
    between rows that a reader sees as aligned.
    """
    values = sorted({round(v, 1) for v in raw if v is not None})
    levels: dict[float, int] = {}
    level = -1
    previous: Optional[float] = None
    for value in values:
        if previous is None or value - previous > 2.0:
            level += 1
        levels[value] = level
        previous = value
    if len(set(levels.values())) <= 1:
        return [0] * len(raw)
    return [levels[round(v, 1)] if v is not None else 0 for v in raw]


_Interval = tuple[int, int, str, int, int]


def _value_intervals(row: list[_Placed]) -> list[_Interval]:
    """Printed values of a row as (start, end, text), symbols joined.

    A ``$`` or ``(`` joins the next non-empty cell; a ``%``, ``)`` or
    footnote mark joins the previous one when that holds a digit. The
    interval starts at the ``$``: header cells usually span it too. Its
    *core* is the cell holding the digits, which alone decides the logical
    column, so a ``)`` printed in the next column's ``$`` slot does not merge
    two columns. Only joined texts that read as a number (or a dash) are
    kept, as (start, end, text, core start, core end).
    """
    merged: list[list] = []  # [start, end, text, core start, core end]
    left: Optional[_Placed] = None
    for cell in row:
        if not cell.text:
            continue
        if _LEFT_SYMBOL.match(cell.text):
            if left is not None:
                end = left.start + left.span
                merged.append([left.start, end, left.text, left.start, end])
            left = cell
            continue
        text, start = cell.text, cell.start
        if left is not None:
            text, start = left.text + text, left.start
            left = None
        if (
            (_RIGHT_SYMBOL.match(cell.text) or _SCALE_LETTER.match(cell.text))
            and merged
            and re.search(r"\d|[—–-]$", merged[-1][2])
            and merged[-1][1] <= cell.start
            # A "%" right of a year in a header row is the change column's
            # unit ("2022 | 2021 | %"), not a percentage of 2021.
            and not ("%" in cell.text and is_year(merged[-1][2]))
        ):
            merged[-1][1] = cell.start + cell.span
            merged[-1][2] = merged[-1][2] + text
            continue
        end = cell.start + cell.span
        merged.append([start, end, text, cell.start, end])
    if left is not None:
        end = left.start + left.span
        merged.append([left.start, end, left.text, left.start, end])
    return [tuple(m) for m in merged if _is_value_text(m[2])]


_FRACTION = re.compile(r"\.\d+\)?%?[\u00b9\u00b2\u00b3\u2070-\u2079]*")
_WHOLE = re.compile(r"\(?-?\d{1,3}(?:,\d{3})*")
_DASHES = {"-", "--", "\u2014", "\u2013"}


def _with_decimals_joined(rows: list[list[str]]) -> list[list[str]]:
    """A column of bare decimal fractions after a column of whole numbers
    holds the second half of each figure.

    ASML's 2004-2005 quarterly summaries set "329" and ".1" in two cells
    under one date, so 329.1 read as 329 and 0.1. Only where every figure
    of the column is such a fraction, two at least, each beside a whole
    number.
    """
    width = max((len(r) for r in rows), default=0)
    out = [list(r) for r in rows]
    for j in range(2, width):
        cells = [(i, r[j]) for i, r in enumerate(out) if j < len(r) and r[j]]
        figures = [
            (i, t)
            for i, t in cells
            if (_is_value_text(t) and not is_year(t)) or _FRACTION.fullmatch(t)
        ]
        fractions = [i for i, t in figures if _FRACTION.fullmatch(t)]
        if (
            len(fractions) < 2
            or len(fractions) != len([t for _, t in figures if t not in _DASHES])
            or not all(_WHOLE.fullmatch(out[i][j - 1]) for i in fractions)
        ):
            continue
        for i in fractions:
            out[i][j - 1] += out[i][j]
            out[i][j] = ""
    return out


def _is_value_text(text: str) -> bool:
    """A cell that prints a number (or a dash standing for one)."""
    return parse_value(text) is not None


def _labelled(placed: list[list[_Placed]]) -> list[bool]:
    """Rows whose first text is a label rather than a value."""
    out = []
    for row in placed:
        first = next((c for c in row if c.text), None)
        out.append(first is not None and not _is_value_text(first.text))
    return out


def _label_end(
    placed: list[list[_Placed]],
    intervals: list[list[_Interval]],
    labelled: list[bool],
) -> int:
    """First physical column of the values.

    It is the leftmost start of a value printed after a label in its row. A
    row label holding digits ("2025 Notes") is the first text of its row, so
    it never opens a value column, and neither does a header row of years.
    """
    starts = []
    for row, row_intervals, has_label in zip(placed, intervals, labelled):
        if not has_label:
            continue
        first = next(c for c in row if c.text)
        for lo, *_ in row_intervals:
            if lo > first.start:
                starts.append(lo)
                break
    if starts:
        return min(starts)
    # No row prints a label beside a value (a table of years and unlabelled
    # totals): values are wherever they start.
    all_starts = [lo for row in intervals for lo, *_ in row]
    return min(all_starts) if all_starts else 10**6


def _logical_columns(
    intervals: list[list[_Interval]],
    label_end: int,
    labelled: list[bool],
) -> list[tuple[int, int]]:
    """Physical column ranges that each hold one logical column.

    Value cores that overlap in any labelled row are one column, except a
    core that would join two columns already found. Header
    rows do not take part: a year over two quarter columns would merge them.
    Their cells are placed onto these columns afterwards.
    """
    use = labelled if any(labelled) else [True] * len(intervals)
    spans = sorted(
        (core_lo, core_hi)
        for row, keep in zip(intervals, use)
        if keep
        for lo, _, _, core_lo, core_hi in row
        if lo >= label_end
    )
    # Narrow cells first: a value printed across several columns (a total
    # centred under two headers) must not fuse the columns it spans.
    columns: list[list[int]] = []
    for lo, hi in sorted(set(spans), key=lambda span: (span[1] - span[0], span)):
        hits = [c for c in columns if lo < c[1] and hi > c[0]]
        if not hits:
            columns.append([lo, hi])
            continue
        if len(hits) > 1:
            continue
        column = hits[0]
        union = [min(lo, column[0]), max(hi, column[1])]
        if not any(
            c is not column and union[0] < c[1] and union[1] > c[0] for c in columns
        ):
            column[:] = union
    columns.sort()
    return [(lo, hi) for lo, hi in columns]
