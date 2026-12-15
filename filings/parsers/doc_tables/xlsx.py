"""XLSX workbooks to grids, read straight from the zip.

Only what a grid needs is read: sheet names and order, shared strings, each
cell's value and number format, merged ranges and indents. openpyxl would do
this too, but it is a large dependency for a few hundred lines of XML.

Stored numbers go to ``Grid.numbers`` as the XML prints them, at the 15
significant digits Excel displays (see :func:`_decimal`). The
display text in ``Grid.rows`` follows the number format only as far as
:mod:`.cells` needs it:

- a percent format (``numFmtId`` 9 or 10, or a custom code with ``%``) shows
  the stored fraction times 100 with a trailing ``%``: a stored 0.123 shows
  as "12.3%", and :mod:`.cells` takes 12.3 as the value, unit ``percent``;
- a currency format (``$`` or ``€`` in the code) shows the symbol first;
- a date format shows an ISO date ("2026-09-30"), which headers read as a
  period end;
- anything else shows the stored number, unrounded.

Merged ranges repeat their top-left text over the range, so a header merged
over four quarter columns heads each of them. A merged number is not
repeated.
"""

from __future__ import annotations

import io
import posixpath
import re
import zipfile
from datetime import date, timedelta
from decimal import Context, Decimal, InvalidOperation
from typing import Optional, cast

from lxml import etree

from . import Grid

_NS = {
    "m": "http://schemas.openxmlformats.org/spreadsheetml/2006/main",
    "r": "http://schemas.openxmlformats.org/officeDocument/2006/relationships",
    "rel": "http://schemas.openxmlformats.org/package/2006/relationships",
}
_R_ID = "{%s}id" % _NS["r"]
_PERCENT_IDS = {9, 10}
_DATE_IDS = set(range(14, 23)) | {27, 30, 36, 45, 46, 47, 50, 57}
_EXCEL = Context(prec=15)
_CELL_REF = re.compile(r"^([A-Z]+)(\d+)$")
_PARSER = etree.XMLParser(resolve_entities=False, no_network=True, huge_tree=True)


def xlsx_grids(data: bytes) -> list[Grid]:
    """Every worksheet of the workbook as a grid, in workbook order."""
    with zipfile.ZipFile(io.BytesIO(data)) as archive:
        names = set(archive.namelist())

        def read(path: str) -> Optional[etree._Element]:
            if path not in names:
                return None
            return etree.fromstring(archive.read(path), _PARSER)

        workbook = read("xl/workbook.xml")
        if workbook is None:
            return []
        targets = _relationships(read("xl/_rels/workbook.xml.rels"))
        strings = _shared_strings(read("xl/sharedStrings.xml"))
        styles = _styles(read("xl/styles.xml"))
        pr = workbook.find("m:workbookPr", _NS)
        date1904 = pr is not None and pr.get("date1904") in {"1", "true"}
        grids: list[Grid] = []
        for sheet in workbook.iterfind("m:sheets/m:sheet", _NS):
            target = targets.get(sheet.get(_R_ID) or "")
            if not target:
                continue
            path = (
                target.lstrip("/")
                if target.startswith("/")
                else posixpath.normpath(posixpath.join("xl", target))
            )
            root = read(path)
            if root is None:
                continue
            grid = _sheet_grid(
                root, len(grids), sheet.get("name") or "", strings, styles, date1904
            )
            if grid is not None:
                grids.append(grid)
        return grids


def _relationships(root: Optional[etree._Element]) -> dict[str, str]:
    if root is None:
        return {}
    # The filter keeps relationships with both attributes set.
    return {
        cast(str, rel.get("Id")): cast(str, rel.get("Target"))
        for rel in root.iterfind("rel:Relationship", _NS)
        if rel.get("Id") and rel.get("Target")
    }


def _text_of(element: etree._Element) -> str:
    """Text of a string item: plain or rich runs, phonetic hints left out."""
    parts = []
    for t in element.iter("{%s}t" % _NS["m"]):
        parent = t.getparent()
        if parent is not None and parent.tag == "{%s}rPh" % _NS["m"]:
            continue
        parts.append(t.text or "")
    return "".join(parts)


def _shared_strings(root: Optional[etree._Element]) -> list[str]:
    if root is None:
        return []
    return [_text_of(si) for si in root.iterfind("m:si", _NS)]


class _Style:
    __slots__ = ("kind", "symbol", "indent")

    def __init__(self, kind: str, symbol: str, indent: int) -> None:
        self.kind = kind  # number, percent, date
        self.symbol = symbol
        self.indent = indent


def _styles(root: Optional[etree._Element]) -> list[_Style]:
    if root is None:
        return []
    codes = {
        int(cast(str, fmt.get("numFmtId"))): fmt.get("formatCode") or ""
        for fmt in root.iterfind("m:numFmts/m:numFmt", _NS)
        if (fmt.get("numFmtId") or "").isdigit()
    }
    out = []
    for xf in root.iterfind("m:cellXfs/m:xf", _NS):
        fmt_id = int(xf.get("numFmtId") or 0)
        code = codes.get(fmt_id, "")
        alignment = xf.find("m:alignment", _NS)
        indent = int((alignment.get("indent") if alignment is not None else 0) or 0)
        out.append(_Style(_format_kind(fmt_id, code), _format_symbol(code), indent))
    return out


def _format_kind(fmt_id: int, code: str) -> str:
    # Quoted literals and [colour]/[$€-2] blocks are not format tokens.
    bare = re.sub(r'"[^"]*"|\[[^\]]*\]|\\.', "", code)
    if fmt_id in _PERCENT_IDS or "%" in bare:
        return "percent"
    if (
        fmt_id in _DATE_IDS
        or re.search(r"[dy]|mmm", bare, re.I)
        and not re.search(r"[#0]", bare)
    ):
        return "date"
    return "number"


def _format_symbol(code: str) -> str:
    if "€" in code:
        return "€"
    if "$" in code.replace("[$", "["):
        return "$"
    return ""


def _column_index(letters: str) -> int:
    index = 0
    for char in letters:
        index = index * 26 + ord(char) - 64
    return index - 1


def _decimal(text: Optional[str]) -> Optional[Decimal]:
    """The stored number, at the 15 significant digits Excel shows.

    The XML holds a binary double's round-trip form ("0.56999999999999995"
    for 0.57). Excel never shows more than 15 significant digits, so that is
    the number the workbook's author typed or computed.
    """
    if text is None:
        return None
    try:
        number = Decimal(text.strip())
    except InvalidOperation:
        return None
    if not number.is_finite():
        return None
    if len(number.as_tuple().digits) > 15:
        number = _EXCEL.plus(number)
        # Past 28 digits an integer cannot be written out in full (the
        # default precision), so it keeps its exponent.
        if number == number.to_integral_value() and number.adjusted() < 28:
            number = number.quantize(Decimal(1))
        else:
            number = number.normalize()
    return number


def _plain(number: Decimal) -> str:
    text = format(number, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return text or "0"


def _display(number: Decimal, style: Optional[_Style], date1904: bool) -> str:
    if style is None:
        return _plain(number)
    if style.kind == "percent":
        return _plain(number * 100) + "%"
    if style.kind == "date":
        base = date(1904, 1, 1) if date1904 else date(1899, 12, 30)
        try:
            return (base + timedelta(days=int(number))).isoformat()
        except (OverflowError, ValueError):
            return _plain(number)
    if style.symbol:
        sign = "-" if number < 0 else ""
        return f"{sign}{style.symbol}{_plain(abs(number))}"
    return _plain(number)


def _sheet_grid(
    root: etree._Element,
    index: int,
    name: str,
    strings: list[str],
    styles: list[_Style],
    date1904: bool,
) -> Optional[Grid]:
    texts: dict[tuple[int, int], str] = {}
    numbers: dict[tuple[int, int], Decimal] = {}
    indents: dict[tuple[int, int], int] = {}
    for row in root.iterfind("m:sheetData/m:row", _NS):
        for cell in row.iterfind("m:c", _NS):
            match = _CELL_REF.match(cell.get("r") or "")
            if not match:
                continue
            key = (int(match.group(2)) - 1, _column_index(match.group(1)))
            kind = cell.get("t") or "n"
            style_index = int(cell.get("s") or 0)
            style = styles[style_index] if style_index < len(styles) else None
            raw = cell.findtext("m:v", namespaces=_NS)
            if kind == "s":
                position = int(raw) if raw and raw.isdigit() else -1
                text = strings[position] if 0 <= position < len(strings) else ""
            elif kind == "inlineStr":
                inline = cell.find("m:is", _NS)
                text = _text_of(inline) if inline is not None else ""
            elif kind in {"str", "e"}:
                text = raw or ""
            elif kind == "b":
                text = "TRUE" if raw == "1" else "FALSE"
            else:
                number = _decimal(raw)
                if number is None:
                    continue
                numbers[key] = number
                text = _display(number, style, date1904)
            text = re.sub(r"\s+", " ", text).strip()
            if not text:
                numbers.pop(key, None)
                continue
            texts[key] = text
            if style is not None and style.indent:
                indents[key] = style.indent
    for merge in root.iterfind("m:mergeCells/m:mergeCell", _NS):
        bounds = _range(merge.get("ref") or "")
        if bounds is None:
            continue
        (r0, c0), (r1, c1) = bounds
        merged = texts.get((r0, c0))
        if not merged or (r0, c0) in numbers:
            continue
        for r in range(r0, r1 + 1):
            for c in range(c0, c1 + 1):
                texts.setdefault((r, c), merged)
    if not texts:
        return None
    used_rows = sorted({r for r, _ in texts})
    used_cols = sorted({c for _, c in texts})
    rows = [[texts.get((r, c), "") for c in used_cols] for r in used_rows]
    grid_numbers = [[numbers.get((r, c)) for c in used_cols] for r in used_rows]
    levels = []
    for r in used_rows:
        # The label's column and its indent both nest a row: workbooks print
        # a section's children one column to the right, or indented.
        first = next(
            (
                k
                for k, c in enumerate(used_cols)
                if (r, c) in texts and (r, c) not in numbers
            ),
            None,
        )
        if first is None:
            levels.append(0)
        else:
            levels.append(first + indents.get((r, used_cols[first]), 0))
    return Grid(
        index=index,
        rows=rows,
        title=name,
        context="",
        numbers=grid_numbers,
        indents=levels,
    )


def _range(ref: str) -> Optional[tuple[tuple[int, int], tuple[int, int]]]:
    parts = ref.split(":")
    if len(parts) != 2:
        return None
    a, b = _CELL_REF.match(parts[0]), _CELL_REF.match(parts[1])
    if not a or not b:
        return None
    return (
        (int(a.group(2)) - 1, _column_index(a.group(1))),
        (int(b.group(2)) - 1, _column_index(b.group(1))),
    )
