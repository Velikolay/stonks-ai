"""Columns that print a span and no date, dated by the document's own
headers; a lone span over a one-column table; a lead-in's basis (Costco's
releases)."""

from datetime import date

from filings.parsers.doc_tables import document_cells
from filings.parsers.doc_tables.cells import lead_basis

STATEMENT = """
<p><b>CONSOLIDATED STATEMENTS OF INCOME</b></p>
<table>
<tr><td></td><td>16 Weeks Ended</td><td>16 Weeks Ended</td><td>52 Weeks Ended</td><td>52 Weeks Ended</td></tr>
<tr><td></td><td>August 30, 2026</td><td>August 31, 2025</td><td>August 30, 2026</td><td>August 31, 2025</td></tr>
<tr><td>Total revenue</td><td>95,723</td><td>86,156</td><td>303,154</td><td>275,235</td></tr>
</table>
"""

COMPARABLE = """
<p>Comparable sales for the fourth quarter and fiscal year were as follows:</p>
<table>
<tr><td></td><td>16 Weeks</td><td>16 Weeks</td><td>52 Weeks</td><td>4 Weeks</td></tr>
<tr><td></td><td></td><td>Adjusted*</td><td></td><td></td></tr>
<tr><td>Total Company</td><td>9.4%</td><td>6.7%</td><td>8.4%</td><td>7.1%</td></tr>
</table>
"""


def _cells(html: str, label: str):
    return [c for c in document_cells(html.encode(), "html") if c.row_label == label]


def test_a_span_with_no_date_takes_the_documents_latest_date_for_it():
    cells = {c.column_index: c for c in _cells(COMPARABLE + STATEMENT, "Total Company")}
    assert cells[1].period_end == date(2026, 8, 30)
    assert (cells[1].column_kind, cells[1].period_months) == ("period", 4)
    # The adjusted column is dated too, and stays on its own basis.
    assert cells[2].period_end == date(2026, 8, 30)
    assert cells[2].column_kind == "other"
    assert cells[3].period_end == date(2026, 8, 30)
    assert cells[3].period_months == 12
    # A retail month the document dates nowhere else stays undated.
    assert cells[4].period_end is None


def test_a_span_stays_undated_without_a_dated_header_of_that_span():
    cells = _cells(COMPARABLE, "Total Company")
    assert cells and all(c.period_end is None for c in cells)


def test_a_header_that_prints_a_year_is_not_dated_by_another():
    html = (
        "<table><tr><td></td><td>12 Weeks | 2026</td><td>12 Weeks | 2025</td></tr>"
        "<tr><td>Comparable sales</td><td>5%</td><td>4%</td></tr></table>"
        "<table><tr><td></td><td>12 Weeks Ended November 23, 2025</td></tr>"
        "<tr><td>Net sales</td><td>66,000</td></tr></table>"
    )
    cells = _cells(html, "Comparable sales")
    assert cells and all(c.period_end is None for c in cells)


ONE_COLUMN = """
<p>Comparable sales for the first quarter of fiscal 2014 were as follows:</p>
<table>
<tr><td>12 Weeks</td><td></td></tr>
<tr><td>U.S.</td><td>3%</td></tr>
<tr><td>Total Company</td><td>3%</td></tr>
</table>
<p>Comparable sales for the twelve-week period, excluding negative impacts
from gasoline price deflation and foreign exchange, were as follows:</p>
<table>
<tr><td>12 Weeks</td><td></td></tr>
<tr><td>U.S.</td><td>4%</td></tr>
<tr><td>Total Company</td><td>5%</td></tr>
</table>
<table>
<tr><td></td><td>12 Weeks Ended</td></tr>
<tr><td></td><td>November 24, 2013</td></tr>
<tr><td>Net sales</td><td>24,467</td></tr>
</table>
"""


def test_a_lone_span_in_the_label_cell_heads_a_one_column_table():
    reported, adjusted = _cells(ONE_COLUMN, "Total Company")
    assert reported.column_header == "12 Weeks"
    assert reported.row_path == ""
    assert reported.table_title != "12 Weeks"
    assert (reported.column_kind, reported.period_months) == ("period", 3)
    assert reported.period_end == date(2013, 11, 24)
    assert reported.value == 3


def test_a_lead_in_that_excludes_puts_its_table_on_that_basis():
    reported, adjusted = _cells(ONE_COLUMN, "Total Company")
    assert adjusted.column_kind == "other"
    assert adjusted.column_header == (
        "12 Weeks | excluding negative impacts from gasoline price deflation "
        "and foreign exchange"
    )
    assert adjusted.period_end == date(2013, 11, 24)
    assert adjusted.value == 5


def test_the_lead_basis_is_the_last_sentence_ending_in_a_colon():
    assert (
        lead_basis(
            "Inflation in gasoline prices had a positive impact. Excluding these "
            "effects, comparable sales were as follows:"
        )
        == "Excluding these effects"
    )
    assert (
        lead_basis(
            "Comparable sales for these periods excluding the negative impacts "
            "from gasoline price deflation and foreign exchange were as follows:"
        )
        == "excluding the negative impacts from gasoline price deflation and "
        "foreign exchange"
    )
    # Words before the colon's sentence, or no colon, name no basis.
    assert lead_basis("Excluding these effects, sales rose. Sales were:") == ""
    assert lead_basis("Comparable sales excluding gas were 5%.") == ""
    assert (
        lead_basis(
            "Comparable sales were negatively impacted by foreign exchange "
            "(primarily in Canada), as follows:"
        )
        == ""
    )


YEARS_IN_ROWS = """
<p>Reconciliations:</p>
<table>
<tr><td></td><td>Three Months Ended June 30,</td></tr>
<tr><td>2025 As reported revenue</td><td>4,741</td></tr>
<tr><td>2026 As reported revenue</td><td>5,881</td></tr>
</table>
<table>
<tr><td></td><td>Three Months Ended</td><td>Three Months Ended</td></tr>
<tr><td></td><td>June 30, 2026</td><td>June 30, 2025</td></tr>
<tr><td>Revenue</td><td>5,881</td><td>4,741</td></tr>
</table>
"""

YEARS_LOST = """
<table>
<tr><td></td><td>Three Months Ended June 30,</td><td>Three Months Ended June 30,</td></tr>
<tr><td>Revenue</td><td>5,881</td><td>4,741</td></tr>
</table>
<table>
<tr><td></td><td>Three Months Ended</td><td>Three Months Ended</td></tr>
<tr><td></td><td>June 30, 2026</td><td>June 30, 2025</td></tr>
<tr><td>Net income</td><td>881</td><td>741</td></tr>
</table>
"""

ONE_COLUMN_UNDATED = """
<table>
<tr><td></td><td>Three Months Ended June 30,</td><td>Three Months Ended June 30, 2025</td></tr>
<tr><td>Revenue</td><td>5,881</td><td>4,741</td></tr>
</table>
<table>
<tr><td></td><td>Three Months Ended</td></tr>
<tr><td></td><td>June 30, 2025</td></tr>
<tr><td>Net income</td><td>741</td></tr>
</table>
"""


def test_a_table_that_prints_its_years_in_its_rows_is_not_dated():
    cells = _cells(YEARS_IN_ROWS, "2025 As reported revenue")
    assert [c.period_end for c in cells] == [None]


def test_a_table_with_two_columns_under_one_span_is_not_dated():
    cells = _cells(YEARS_LOST, "Revenue")
    assert [c.period_end for c in cells] == [None, None]


def test_a_column_beside_a_dated_one_is_not_dated():
    """A header that lost its year beside one that prints it."""
    cells = _cells(ONE_COLUMN_UNDATED, "Revenue")
    assert cells[0].period_end is None


RECONCILIATION = """
<p>The following table provides a reconciliation of gross profit excluding stock-based compensation:</p>
<table>
<tr><td></td><td>Three Months Ended June 30, 2026</td></tr>
<tr><td>Gross margin</td><td>80%</td></tr>
<tr><td>Gross margin, excluding stock-based compensation</td><td>82%</td></tr>
</table>
"""

AMOUNTS = """
<p>Our repayments excluding interest expense as of December 31, 2026:</p>
<table>
<tr><td></td><td>December 31, 2026</td></tr>
<tr><td>Eurobonds</td><td>2.8</td></tr>
</table>
"""


def test_a_reconciliation_keeps_its_rows_basis():
    cells = _cells(RECONCILIATION, "Gross margin")
    assert [c.column_kind for c in cells] == ["period"]


def test_a_lead_in_over_amounts_adds_no_basis():
    cells = _cells(AMOUNTS, "Eurobonds")
    assert [c.column_kind for c in cells] == ["period"]
