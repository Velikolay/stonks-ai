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
from .cells import scale_in
from .encoding import decode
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
#: Footnote marks listed in one superscript: "1,2", "(1, 3)", "a,b".
_MARK_LIST = re.compile(r"\(?(?:\d{1,2}|[A-Za-z])(?:\s*,\s*(?:\d{1,2}|[A-Za-z]))+\)?")
_LENGTH = re.compile(r"(-?(?:\d+\.?\d*|\.\d+))\s*(pt|px|em|in|%)?")
_PAREN_LINE = re.compile(r"^\(.*\)$")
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
    for kind, payload, bold in _walk(root):
        if kind == "block":
            block = cast(str, payload)  # a block's payload is its text
            if block:
                blocks.append((block, bold))
                since.append(block)
            continue
        table = cast(_Element, payload)  # a table's is its element
        rows, indents = _table_rows(table)
        previous = grids[-1] if grids else None
        if not since and previous is not None:
            # Nothing printed between two tables: the second continues the
            # first (a statement split across pages), and shares its title.
            title, context = previous.title, previous.context
        else:
            title = _caption(table) or _title(blocks)
            context = " ".join(since[-2:])
        title = _inner_title(rows) or title
        own = " ".join([context, title] + [" ".join(r) for r in rows[:6]])
        if scale_in(own) is None and last_scale:
            # Releases state the scale once over a run of tables ("Non-GAAP
            # Reconciliations (in thousands, ...)"): the last statement
            # above still holds for a table that states none.
            context = (context + " " + last_scale).strip()
        found = _scale_line([context] + [r[0] for r in rows[:6]])
        if found:
            last_scale = found
        grids.append(
            Grid(
                index=len(grids),
                rows=rows,
                title=title,
                context=context,
                indents=indents,
            )
        )
        since = []
    return grids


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


def _is_bold(element: _Element) -> bool:
    if element.tag in _BOLD_TAGS:
        return True
    weight = _style(element).get("font-weight", "")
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
    statement's name and its table ("(In millions)", "(Unaudited)").
    """
    for text, bold in reversed(blocks):
        if not text or not bold or len(text) >= 200:
            continue
        if _PAREN_LINE.match(text) or _NOT_TITLE.match(text):
            continue
        if not re.search(r"[A-Za-z]", text):
            continue
        return text
    return ""


def _scale_line(texts: list[str]) -> str:
    """The last of ``texts`` that states a scale, cut to its parenthetical."""
    for text in reversed(texts):
        if text and scale_in(text) is not None:
            for group in re.findall(r"\([^()]*\)", text):
                if scale_in(group) is not None:
                    return cast(str, group)  # re.findall's are typed Any
            return text[:200]
    return ""


def _inner_title(rows: list[list[str]]) -> str:
    """A statement name printed in the table's own first rows.

    Rows before the first one with text over the value columns, holding a
    label only: "NVIDIA CORPORATION", "CONDENSED CONSOLIDATED BALANCE
    SHEETS", "(In millions)". The last that is not parenthetical and has two
    words or more wins; a lone "GAAP" over a summary is not a title.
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
        ):
            found = text
    return found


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


def _table_rows(table: _Element) -> tuple[list[list[str]], list[int]]:
    placed = _place(table)
    if not placed:
        return [], []
    _with_rows_under_headers(placed)
    intervals = [_value_intervals(row) for row in placed]
    labelled = _labelled(placed)
    label_end = _label_end(placed, intervals, labelled)
    columns = _logical_columns(intervals, label_end, labelled)
    rows: list[list[str]] = []
    raw_indents: list[Optional[float]] = []
    for row, row_intervals in zip(placed, intervals):
        out = [""] * (len(columns) + 1)
        label_parts: list[str] = []
        indent: Optional[float] = None
        for cell in row:
            if not cell.text:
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
            if not cell.text or cell.start < label_end:
                continue
            if _LEFT_SYMBOL.match(cell.text) or _RIGHT_SYMBOL.match(cell.text):
                continue
            if any(v[0] <= cell.start < v[1] for v in row_intervals):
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


def _place(table: _Element) -> list[list[_Placed]]:
    """Cells of each row at their physical column, spans honoured.

    A rowspan covers the rows below it whatever they print: a cell whose
    colspan runs over the covered slot (a malformed table) does not carry
    the rowspan into a later row.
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
        row: list[_Placed] = []
        col = 0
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
            cell = _Placed(col, span, _cell_text(td), td)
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
    return out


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
            _RIGHT_SYMBOL.match(cell.text)
            and merged
            and re.search(r"\d|[—–-]$", merged[-1][2])
            and merged[-1][1] <= cell.start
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
