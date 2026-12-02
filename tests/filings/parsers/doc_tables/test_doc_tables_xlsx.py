"""XLSX workbooks read from the zip, without openpyxl."""

import io
import zipfile
from datetime import date
from decimal import Decimal

from filings.parsers.doc_tables import document_cells, grid_cells, xlsx_grids
from filings.parsers.doc_tables.xlsx import _decimal

_MAIN = 'xmlns="http://schemas.openxmlformats.org/spreadsheetml/2006/main"'
_REL = 'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships"'


def _serial(day: date) -> int:
    return (day - date(1899, 12, 30)).days


def _workbook() -> bytes:
    strings = [
        "Acme Inc.",
        "(in thousands, except per share data)",
        "Three Months Ended",
        "Revenues",
        "Operating margin",
        "Diluted EPS",
        "Paid memberships",
        "Costs",
    ]
    shared = "".join(f"<si><t>{s}</t></si>" for s in strings)
    rich = "<si><r><t>Cost of </t></r><r><t>revenues</t></r></si>"
    styles = f"""<styleSheet {_MAIN}>
      <numFmts count="2">
        <numFmt numFmtId="164" formatCode="0.0%"/>
        <numFmt numFmtId="165" formatCode="&quot;$&quot;#,##0.00"/>
      </numFmts>
      <cellXfs count="5">
        <xf numFmtId="0"/>
        <xf numFmtId="164"/>
        <xf numFmtId="14"/>
        <xf numFmtId="165"/>
        <xf numFmtId="0"><alignment indent="1"/></xf>
      </cellXfs>
    </styleSheet>"""
    q3, prior = _serial(date(2026, 9, 30)), _serial(date(2025, 9, 30))
    sheet = f"""<worksheet {_MAIN}><sheetData>
      <row r="1"><c r="A1" t="s"><v>0</v></c></row>
      <row r="2"><c r="A2" t="s"><v>1</v></c></row>
      <row r="3"><c r="B3" t="s"><v>2</v></c><c r="C3"/></row>
      <row r="4"><c r="B4" s="2"><v>{q3}</v></c><c r="C4" s="2"><v>{prior}</v></c></row>
      <row r="5"><c r="A5" t="s"><v>3</v></c><c r="B5" s="3"><v>1234567</v></c>
        <c r="C5" s="3"><v>1000000</v></c></row>
      <row r="6"><c r="A6" t="s"><v>4</v></c><c r="B6" s="1"><v>0.123</v></c>
        <c r="C6" s="1"><v>0.11000000000000001</v></c></row>
      <row r="7"><c r="A7" t="s"><v>5</v></c><c r="B7" s="3"><v>0.56999999999999995</v></c>
        <c r="C7" s="3"><v>0.5</v></c></row>
      <row r="8"><c r="A8" t="s"><v>6</v></c><c r="B8"><v>282720</v></c>
        <c r="C8" t="str"><v>n/a</v></c></row>
      <row r="9"><c r="A9" t="s"><v>7</v></c></row>
      <row r="10"><c r="A10" t="s" s="4"><v>8</v></c><c r="B10"><v>-500</v></c>
        <c r="C10" t="inlineStr"><is><t>—</t></is></c></row>
    </sheetData>
    <mergeCells count="1"><mergeCell ref="B3:C3"/></mergeCells>
    </worksheet>"""
    workbook = f"""<workbook {_MAIN} {_REL}><sheets>
      <sheet name="Income Statement" sheetId="1" r:id="rId1"/>
    </sheets></workbook>"""
    rels = """<Relationships
      xmlns="http://schemas.openxmlformats.org/package/2006/relationships">
      <Relationship Id="rId1" Target="worksheets/sheet1.xml"
        Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"/>
    </Relationships>"""
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("xl/workbook.xml", workbook)
        archive.writestr("xl/_rels/workbook.xml.rels", rels)
        archive.writestr("xl/sharedStrings.xml", f"<sst {_MAIN}>{shared}{rich}</sst>")
        archive.writestr("xl/styles.xml", styles)
        archive.writestr("xl/worksheets/sheet1.xml", sheet)
    return buffer.getvalue()


def test_sheet_becomes_a_grid_with_exact_numbers():
    (grid,) = xlsx_grids(_workbook())
    assert grid.title == "Income Statement"
    assert grid.rows[2] == ["", "Three Months Ended", "Three Months Ended"]
    assert grid.rows[3] == ["", "2026-09-30", "2025-09-30"]
    assert grid.rows[4] == ["Revenues", "$1234567", "$1000000"]
    assert grid.rows[5] == ["Operating margin", "12.3%", "11%"]
    assert grid.numbers[4][1] == Decimal(1234567)
    # Excel's 15 significant digits, not the double's round-trip digits.
    assert grid.numbers[6][1] == Decimal("0.57")
    assert grid.rows[9][0] == "Cost of revenues"
    assert grid.indents[9] == 1


def test_workbook_cells():
    cells = {
        (c.row_label, c.column_index): c for c in document_cells(_workbook(), "xlsx")
    }
    revenue = cells[("Revenues", 1)]
    assert revenue.period_end == date(2026, 9, 30)
    assert revenue.period_months == 3
    assert revenue.column_kind == "period"
    assert (revenue.value, revenue.unit, revenue.currency) == (
        Decimal(1234567),
        "currency",
        "usd",
    )
    assert revenue.scale == Decimal(1000)
    margin = cells[("Operating margin", 1)]
    assert (margin.value, margin.unit, margin.scale) == (Decimal("12.3"), "percent", 1)
    assert cells[("Operating margin", 2)].value == Decimal(11)
    eps = cells[("Diluted EPS", 1)]
    assert (eps.value, eps.unit, eps.scale) == (Decimal("0.57"), "per_share", 1)
    members = cells[("Paid memberships", 1)]
    assert (members.value, members.unit) == (Decimal(282720), "count")
    assert cells[("Paid memberships", 2)].value is None
    cost = cells[("Cost of revenues", 1)]
    assert (cost.value, cost.row_path) == (Decimal(-500), "Costs")


def test_same_bytes_same_cells():
    data = _workbook()
    assert document_cells(data, "xlsx") == document_cells(data, "xlsx")


def test_a_number_past_28_digits_does_not_stop_the_workbook():
    # Excel's 15 digits of 1.2345678901234567E+30 cannot be written out as an
    # integer at Decimal's default precision.
    assert _decimal("1.2345678901234567E+30") == Decimal("1.23456789012346E+30")
    assert _decimal("12345678901234567") == Decimal(12345678901234600)


def test_not_a_workbook_part_is_ignored():
    buffer = io.BytesIO()
    with zipfile.ZipFile(buffer, "w") as archive:
        archive.writestr("word/document.xml", "<w/>")
    assert xlsx_grids(buffer.getvalue()) == []
    assert [grid_cells(g) for g in xlsx_grids(_workbook())][0]
