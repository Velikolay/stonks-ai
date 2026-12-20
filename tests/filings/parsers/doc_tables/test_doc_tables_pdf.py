"""PDF supplements whose tables are rebuilt from where their glyphs sit."""

from datetime import date
from decimal import Decimal
from typing import Any

from filings.documents.extract import cell_rows, is_tabular
from filings.parsers.doc_tables import document_cells

#: (x, top, text, size, bold[, gray]): one run of text, at a point of the page.
Run = tuple[Any, ...]


def _pdf(runs: list[Run], height: int = 792) -> bytes:
    """A one-page PDF printing each run in Helvetica at its place."""
    ops = []
    for x, top, text, size, bold, *rest in runs:
        gray = rest[0] if rest else 0
        font = "F2" if bold else "F1"
        text = text.replace("\\", "\\\\").replace("(", "\\(").replace(")", "\\)")
        ops.append(
            f"BT {gray} g /{font} {size} Tf {x} {height - top - size} Td ({text}) Tj ET"
        )
    stream = "\n".join(ops).encode("latin-1")
    objects = [
        b"<< /Type /Catalog /Pages 2 0 R >>",
        b"<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
        (
            f"<< /Type /Page /Parent 2 0 R /MediaBox [0 0 612 {height}] "
            "/Resources << /Font << /F1 5 0 R /F2 6 0 R >> >> /Contents 4 0 R >>"
        ).encode(),
        b"<< /Length %d >>\nstream\n" % len(stream) + stream + b"\nendstream",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
        b"<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica-Bold >>",
    ]
    out = b"%PDF-1.4\n"
    offsets = []
    for i, body in enumerate(objects, 1):
        offsets.append(len(out))
        out += b"%d 0 obj\n" % i + body + b"\nendobj\n"
    xref = len(out)
    out += b"xref\n0 %d\n0000000000 65535 f \n" % (len(objects) + 1)
    for offset in offsets:
        out += b"%010d 00000 n \n" % offset
    out += b"trailer\n<< /Size %d /Root 1 0 R >>\nstartxref\n%d\n%%%%EOF\n" % (
        len(objects) + 1,
        xref,
    )
    return out


def _quarter(top: int, period: str, rows: list[Run]) -> list[Run]:
    """One stacked table: a period line over wrapped captions, then rows."""
    return [
        (230, top, period, 8, True),
        (190, top + 12, "Total", 8, True),
        (260, top + 12, "Cards", 8, True),
        (186, top + 21, "Volume", 8, True),
        (255, top + 21, "(millions)", 8, True),
        (182, top + 30, "($ billions)", 8, True),
        *[(x, top + 45 + dy, *rest) for x, dy, *rest in rows],
    ]


SUPPLEMENT = _pdf(
    [
        (36, 40, "1. Branded Volume and Transactions", 11, True),
        (
            36,
            55,
            "The tables present regional total volume and the number of cards.",
            9,
            False,
        ),
        *_quarter(
            80,
            "For the 3 Months Ended September 30, 2026",
            [
                (36, 0, "All Visa Credit & Debit", 8, True),
                (41, 10, "Asia Pacific", 8, False),
                (200, 10, "$617", 8, False),
                (270, 10, "1,195", 8, False),
                (41, 20, "US", 8, False),
                (196, 20, "2,100", 8, False),
                (270, 20, "1,336", 8, False),
                # A figure printed white is hidden: no column, no cell.
                (330, 20, "9", 8, False, 1),
                (41, 35, "Visa Credit Programs", 8, True),
                (46, 45, "US", 8, False),
                (200, 45, "$974", 8, False),
                (274, 45, "378", 8, False),
            ],
        ),
        *_quarter(
            260,
            "For the 3 Months Ended June 30, 2026",
            [
                (36, 0, "All Visa Credit & Debit", 8, True),
                (41, 10, "Asia Pacific", 8, False),
                (200, 10, "$606", 8, False),
                (270, 10, "1,190", 8, False),
                (41, 20, "US", 8, False),
                (196, 20, "2,095", 8, False),
                (270, 20, "1,330", 8, False),
            ],
        ),
        (300, 740, "1", 8, False),
    ]
)


def _cells() -> dict[tuple[str, str, str, date], Any]:
    return {
        (c.row_path, c.row_label, c.column_header, c.period_end): c
        for c in document_cells(SUPPLEMENT, "pdf")
    }


def test_stacked_tables_take_their_own_period_line_and_wrapped_captions():
    cells = _cells()
    q3 = "For the 3 Months Ended September 30, 2026"
    cell = cells[
        (
            "All Visa Credit & Debit",
            "US",
            f"{q3} | Total Volume ($ billions)",
            date(2026, 9, 30),
        )
    ]
    assert cell.value == Decimal("2100")
    assert cell.scale == Decimal("1000000000")
    assert cell.period_months == 3
    cards = cells[
        (
            "All Visa Credit & Debit",
            "Asia Pacific",
            f"{q3} | Cards (millions)",
            date(2026, 9, 30),
        )
    ]
    assert cards.value == Decimal("1195") and cards.scale == Decimal("1000000")
    q2 = "For the 3 Months Ended June 30, 2026"
    assert cells[
        ("All Visa Credit & Debit", "US", f"{q2} | Cards (millions)", date(2026, 6, 30))
    ].value == Decimal("1330")


def test_section_rows_and_the_heading_name_a_table():
    cells = _cells()
    credit = [c for c in cells.values() if c.row_path.endswith("Visa Credit Programs")]
    assert {c.row_label for c in credit} == {"US"}
    assert credit[0].row_path == "All Visa Credit & Debit > Visa Credit Programs"
    assert {c.table_title for c in cells.values()} == {
        "1. Branded Volume and Transactions"
    }


def test_hidden_figures_and_page_numbers_are_no_cells():
    values = {c.value for c in document_cells(SUPPLEMENT, "pdf")}
    assert Decimal("9") not in values
    assert Decimal("1") not in values
    assert len(document_cells(SUPPLEMENT, "pdf")) == 10


def test_a_currency_sign_in_its_own_column_joins_its_figure():
    data = _pdf(
        [
            (300, 40, "Three Months Ended", 8, True),
            (290, 50, "January 25,", 8, True),
            (370, 50, "October 26,", 8, True),
            (300, 60, "2026", 8, True),
            (380, 60, "2025", 8, True),
            (36, 75, "GAAP gross profit", 8, False),
            (280, 75, "$", 8, False),
            (300, 75, "51,093", 8, False),
            (360, 75, "$", 8, False),
            (380, 75, "41,849", 8, False),
            (36, 85, "GAAP operating income", 8, False),
            (280, 85, "$", 8, False),
            (300, 85, "44,299", 8, False),
            (360, 85, "$", 8, False),
            (380, 85, "36,010", 8, False),
        ]
    )
    cells = {(c.row_label, c.period_end): c for c in document_cells(data, "pdf")}
    assert cells[("GAAP gross profit", date(2026, 1, 25))].value == Decimal("51093")
    assert cells[("GAAP operating income", date(2025, 10, 26))].value == Decimal(
        "36010"
    )
    assert cells[("GAAP gross profit", date(2026, 1, 25))].currency == "usd"


def test_only_supplement_pdfs_are_read_for_tables():
    assert is_tabular("pdf", "supplement")
    assert not is_tabular("pdf", "release")
    assert is_tabular("html", "release")
    rows = cell_rows(
        1, 11, "https://example.com/s.pdf", SUPPLEMENT, "pdf", "supplement"
    )
    assert len(rows) == 10
    assert (
        cell_rows(1, 11, "https://example.com/r.pdf", SUPPLEMENT, "pdf", "deck") == []
    )
