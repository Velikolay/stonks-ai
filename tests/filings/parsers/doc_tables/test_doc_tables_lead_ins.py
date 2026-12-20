"""What heads a table: a scale in the singular, a box of heading lines, and a
header the filer set over the label column (TSMC's 2005-2010 6-Ks)."""

from decimal import Decimal

from filings.parsers.doc_tables import document_cells
from filings.parsers.doc_tables.cells import scale_in

STATEMENT = """
<table><tr><td></td><td>Q2 2006</td><td>Q1 2006</td></tr>
<tr><td></td><td>NTD</td><td>NTD</td></tr>
<tr><td>Net Sales</td><td>$82,118</td><td>$77,850</td></tr>
<tr><td>Total Operating Expenses</td><td>(7,175)</td><td>(6,950)</td></tr>
</table>
"""


def _box(*lines: str) -> str:
    return "<table><tr><td><b>" + "<br>".join(lines) + "</b></td></tr></table>"


def test_the_singular_scale_counts_before_a_currency():
    assert scale_in("(Expressed in Million New Taiwan Dollars (NTD))") == Decimal(
        1_000_000
    )
    assert scale_in("Figures in Million of New Taiwan Dollars") == Decimal(1_000_000)
    assert scale_in("an increase in million units") is None


def test_a_box_of_heading_lines_heads_the_table_after_it():
    box = _box(
        "TAIWAN SEMICONDUCTOR MANUFACTURING COMPANY LIMITED AND SUBSIDIARIES",
        "Unaudited Consolidated Condensed Income Statements",
        "(Expressed in Millions of New Taiwan Dollars (&#147;NTD&#148;) and U.S."
        " Dollars (&#147;USD&#148;) <sup>(1)</sup>",
        "Except for Per Share Amounts and Shares Outstanding)",
    )
    html = "<p><b>Table of Contents</b></p>" + box + STATEMENT
    cells = document_cells(html.encode(), "html")
    sales = [c for c in cells if c.row_label == "Net Sales"]
    assert sales and all(c.scale == Decimal(1_000_000) for c in sales)
    assert sales[0].table_title == "Unaudited Consolidated Condensed Income Statements"


def test_the_scale_line_keeps_the_words_around_a_nested_scale():
    """The scale sits past the first 200 characters of a line whose own
    parentheses nest, so no parenthetical states it alone."""
    box = _box(
        "TAIWAN SEMICONDUCTOR MANUFACTURING COMPANY LIMITED AND SUBSIDIARIES "
        "Unaudited Consolidated Condensed Income Statements For the Three Months"
        " Ended March 31, 2010, December 31, 2009, March 31, 2009 (Expressed in "
        "Millions of New Taiwan Dollars (&#147;NTD&#148;) and U.S. Dollars "
        "(&#147;USD&#148;) Except for Per Share Amounts and Shares Outstanding)"
    )
    cells = document_cells((box + STATEMENT).encode(), "html")
    sales = [c for c in cells if c.row_label == "Net Sales"]
    assert sales and all(c.scale == Decimal(1_000_000) for c in sales)


def test_a_one_column_table_of_figures_is_no_box():
    figures = "<table><tr><td>2,000</td></tr><tr><td>3,000</td></tr></table>"
    lead = "<p><b>Revenue summary</b></p><p>(In thousands)</p>"
    cells = document_cells((lead + figures + STATEMENT).encode(), "html")
    sales = [c for c in cells if c.row_label == "Net Sales"]
    # The figures stay a table, so the statement continues it, as before.
    assert sales and sales[0].table_title == "Revenue summary"


def test_a_header_set_over_the_label_column_heads_the_values():
    """TSMC's 2006 second-quarter release spans "2Q06" over a spacer cell and
    the first value column, so the quarter's figures had no header."""
    html = """
    <p><b>TSMC's 2006 second quarter consolidated results :</b></p>
    <table>
    <tr><td></td><td></td><td colspan="6">(Unit: NT$ million, except for EPS)</td></tr>
    <tr><td></td><td></td><td colspan="2">2Q06</td><td></td>
        <td colspan="2">1Q06</td><td>QoQ</td></tr>
    <tr><td></td><td></td><td colspan="2">Amount*</td><td></td>
        <td colspan="2">Amount</td><td>Inc. (Dec.)%</td></tr>
    <tr><td>Net sales</td><td></td><td></td><td>82,118</td><td></td>
        <td></td><td>77,850</td><td>5.5</td></tr>
    </table>
    """
    cells = document_cells(html.encode(), "html")
    sales = [c for c in cells if c.row_label == "Net sales"]
    assert [(c.column_header, c.value) for c in sales][:2] == [
        ("2Q06 | Amount*", Decimal("82118")),
        ("1Q06 | Amount", Decimal("77850")),
    ]
    assert sales[0].fiscal_label is not None
    assert all("(Unit" not in c.column_header for c in sales)
    assert all(c.scale == Decimal(1_000_000) for c in sales[:2])


def test_a_table_after_a_box_is_named_by_the_statement_not_its_period():
    box = _box(
        "TAIWAN SEMICONDUCTOR MANUFACTURING COMPANY LIMITED",
        "Condensed Income Statements (Unconsolidated)",
        "For the Three Months Ended December 31, 2005 and 2004",
        "(Figures in Millions of New Taiwan Dollars (NTD)) <sup>(1)</sup>",
        "Except for Per Share Amounts and Shares Outstanding)",
    )
    cells = document_cells((box + STATEMENT).encode(), "html")
    assert {c.table_title for c in cells if c.row_label == "Net Sales"} == {
        "Condensed Income Statements (Unconsolidated)"
    }


def test_a_parenthetical_with_a_footnote_mark_is_no_title():
    html = (
        "<p><b>Condensed Balance Sheets</b></p>"
        "<p><b>(Figures in Millions of New Taiwan Dollars (NTD)) <sup>(1)</sup></b></p>"
        + STATEMENT
    )
    cells = document_cells(html.encode(), "html")
    assert {c.table_title for c in cells if c.row_label == "Net Sales"} == {
        "Condensed Balance Sheets"
    }


def test_a_bracket_s_end_is_no_title_where_bold_lines_above_name_the_table():
    """TSMC's management reports print the unconsolidated and consolidated
    statements one after the other under the same lines but the name."""

    def statement(basis: str) -> str:
        return (
            "<p><b>TAIWAN SEMICONDUCTOR MANUFACTURING COMPANY LIMITED</b></p>"
            f"<p><b>Unaudited Condensed Income Statements ({basis})</b></p>"
            "<p><b>For the Three Months Ended June 30, 2006 and March 31, 2006</b></p>"
            "<p><b>(Expressed in Million New Taiwan Dollars (NTD)</b></p>"
            "<p><b>Except for Per Share Amounts and Shares Outstanding)</b></p>"
            + STATEMENT
        )

    html = statement("Unconsolidated") + "<p>Note: (1) Translated.</p>"
    html += statement("Consolidated")
    cells = document_cells(html.encode(), "html")
    titles = [c.table_title for c in cells if c.row_label == "Net Sales"]
    assert titles[0] == "Unaudited Condensed Income Statements (Unconsolidated)"
    assert titles[-1] == "Unaudited Condensed Income Statements (Consolidated)"
    assert all(
        c.scale == Decimal(1_000_000) for c in cells if c.row_label == "Net Sales"
    )


def test_a_period_line_under_a_statement_s_name_is_no_title():
    """The name says which basis the statement is on; the period line under
    it does not (TSMC's 2003-2010 cash flow statements and balance sheets)."""

    def statement(basis: str) -> str:
        return (
            "<p><b>TAIWAN SEMICONDUCTOR MANUFACTURING COMPANY LIMITED</b></p>"
            f"<p><b>Condensed Statement of Cash Flows ({basis})</b></p>"
            "<p><b>For the Six Months Ended June 30, 2006 and the Three Months"
            " Ended June 30, 2006</b></p>"
            "<p><b>(Figures in Million of New Taiwan Dollars)</b></p>" + STATEMENT
        )

    html = statement("Unconsolidated") + "<p>Note: (1) Translated.</p>"
    html += statement("Consolidated")
    cells = document_cells(html.encode(), "html")
    titles = [c.table_title for c in cells if c.row_label == "Net Sales"]
    assert titles[0] == "Condensed Statement of Cash Flows (Unconsolidated)"
    assert titles[-1] == "Condensed Statement of Cash Flows (Consolidated)"


def test_a_comparison_heading_stays_the_title():
    html = (
        "<p><b>Results of Operations</b></p>"
        "<p><b>Nine months ended September 30, 2013 compared with nine months"
        " ended September 30, 2012</b></p>" + STATEMENT
    )
    cells = document_cells(html.encode(), "html")
    assert {c.table_title for c in cells} == {
        "Nine months ended September 30, 2013 compared with nine months ended"
        " September 30, 2012"
    }


def test_a_year_set_over_the_label_column_heads_the_values():
    """A year spanned over a spacer cell and the first value column, beside
    a year over the second: the first was read as a figure left of the
    values and dropped, so the current balance had no year."""
    html = """
    <table>
    <tr><td></td><td></td><td colspan="6">September 30,</td><td></td>
        <td></td><td colspan="2" rowspan="2">% Change</td></tr>
    <tr><td></td><td></td><td colspan="2">2010</td><td></td><td></td>
        <td colspan="2">2009</td></tr>
    <tr><td>Total</td><td></td><td></td><td>4,288</td><td></td><td></td>
        <td></td><td>3,986</td><td></td><td></td><td></td><td>8</td><td>%</td></tr>
    </table>
    """
    cells = document_cells(html.encode(), "html")
    total = [c for c in cells if c.row_label == "Total"]
    assert [(c.column_header, c.value) for c in total][:2] == [
        ("September 30, | 2010", Decimal("4288")),
        ("September 30, | 2009", Decimal("3986")),
    ]


def test_a_percent_sign_right_of_a_year_heads_the_change_column():
    """A header row that prints the years and, over the change column, its
    unit: the "%" joined the second year as a percentage, "2021%", and that
    column lost its year."""
    html = """
    <table>
    <tr><td></td><td></td><td colspan="5">March 31,</td><td></td>
        <td colspan="2">Change</td></tr>
    <tr><td></td><td></td><td>2022</td><td></td><td></td><td>2021</td>
        <td></td><td></td><td colspan="2">%</td></tr>
    <tr><td>Total</td><td></td><td>5,399</td><td></td><td></td><td>5,142</td>
        <td></td><td></td><td>5</td><td>%</td></tr>
    </table>
    """
    cells = document_cells(html.encode(), "html")
    total = [c for c in cells if c.row_label == "Total"]
    assert [(c.column_header, c.value) for c in total][:2] == [
        ("March 31, | 2022", Decimal("5399")),
        ("March 31, | 2021", Decimal("5142")),
    ]
