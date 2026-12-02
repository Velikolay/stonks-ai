"""A table continued after a page break takes the headers of its first part."""

from datetime import date
from decimal import Decimal

from filings.parsers.doc_tables import document_cells

FIRST = """
<p><b>RECONCILIATION OF GAAP TO NON-GAAP FINANCIAL MEASURES</b></p>
<p>(In millions)</p>
<table>
<tr><td></td><td colspan="2">Three Months Ended</td></tr>
<tr><td></td><td>October 26, 2025</td><td>October 27, 2024</td></tr>
<tr><td>GAAP gross profit</td><td>$41,849</td><td>$26,156</td></tr>
</table>
"""
SECOND = """
<table>
<tr><td>Free cash flow</td><td>$22,089</td><td>$16,787</td></tr>
</table>
"""


def test_a_headerless_table_under_the_same_title_inherits_its_columns():
    cells = document_cells((FIRST + SECOND).encode(), "html")
    fcf = [c for c in cells if c.row_label == "Free cash flow"]
    assert [(c.period_end, c.period_months, c.column_kind) for c in fcf] == [
        (date(2025, 10, 26), 3, "period"),
        (date(2024, 10, 27), 3, "period"),
    ]
    assert fcf[0].value == Decimal("22089")
    assert fcf[0].column_header.startswith("Three Months Ended")


def test_a_table_with_its_own_title_does_not_inherit():
    other = "<p><b>OTHER DATA</b></p>" + SECOND
    cells = document_cells((FIRST + other).encode(), "html")
    fcf = [c for c in cells if c.row_label == "Free cash flow"]
    assert all(c.period_end is None for c in fcf)
