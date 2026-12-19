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


# Meta's 2012-2017 releases: the reconciliation names itself in its first row,
# and its second page, after the page number and the repeated scale line, took
# the heading over the section above.
NAMED = """
<p><b>Non-GAAP Financial Measures</b></p>
<p>We use free cash flow ...</p>
<table>
<tr><td>Reconciliation of Non-GAAP Results to Nearest GAAP Measures</td><td></td><td></td></tr>
<tr><td></td><td>Three Months Ended December 31,</td><td>Three Months Ended December 31,</td></tr>
<tr><td></td><td>2012</td><td>2013</td></tr>
<tr><td>GAAP revenue</td><td>$1,585</td><td>$2,585</td></tr>
</table>
"""
PAGE_TWO = """
<p>10</p>
<p>(In millions, except percentages and per share amounts)</p>
<table>
<tr><td>Non-GAAP effective tax rate</td><td>41%</td><td>46%</td></tr>
<tr><td>Free cash flow</td><td>$394</td><td>$748</td></tr>
</table>
"""


def _free_cash_flow(html: str) -> list:
    cells = document_cells(html.encode(), "html")
    return [c for c in cells if c.row_label == "Free cash flow"]


def test_a_table_after_only_a_page_number_continues_under_another_title():
    fcf = _free_cash_flow(NAMED + PAGE_TWO)
    assert [(c.period_end, c.period_months) for c in fcf] == [
        (date(2012, 12, 31), 3),
        (date(2013, 12, 31), 3),
    ]
    assert fcf[0].table_title == (
        "Reconciliation of Non-GAAP Results to Nearest GAAP Measures"
    )


def test_a_heading_between_the_tables_starts_a_table_of_its_own():
    page = PAGE_TWO.replace("<p>10</p>", "<p>10</p><p><b>Other Data</b></p>")
    assert all(c.period_end is None for c in _free_cash_flow(NAMED + page))


def test_a_table_using_fewer_columns_is_no_continuation():
    """NVIDIA's outlook, two columns, right after its reconciliation."""
    page = PAGE_TWO.replace("<td>$748</td>", "").replace("<td>46%</td>", "")
    named = NAMED.replace("<td>$2,585</td>", "<td>$2,585</td><td>$7,872</td>").replace(
        "<td>2013</td>", "<td>2013</td><td>2014</td>"
    )
    assert all(c.period_end is None for c in _free_cash_flow(named + page))


def test_a_table_continues_only_the_table_right_before_it():
    text = (
        "<table><tr><td>• Tesla delivered a record number of packs.</td></tr></table>"
    )
    assert all(c.period_end is None for c in _free_cash_flow(NAMED + text + PAGE_TWO))


def test_a_table_naming_itself_in_its_first_row_is_no_continuation():
    page = PAGE_TWO.replace(
        "<table>\n",
        "<table>\n<tr><td>CONDENSED CONSOLIDATED BALANCE SHEETS</td><td></td><td></td></tr>\n",
    )
    fcf = _free_cash_flow(NAMED + page)
    assert all(c.period_end is None for c in fcf)
    assert fcf[0].table_title == "CONDENSED CONSOLIDATED BALANCE SHEETS"


def test_a_footnote_between_the_tables_starts_a_table_of_its_own():
    note = "<p>(1) Includes share-based compensation (SBC)</p>"
    page = PAGE_TWO.replace("<p>10</p>", note)
    assert all(c.period_end is None for c in _free_cash_flow(NAMED + page))


def test_a_year_between_the_tables_starts_a_table_of_its_own():
    page = PAGE_TWO.replace("<p>10</p>", "<p>2013</p>")
    assert all(c.period_end is None for c in _free_cash_flow(NAMED + page))


def test_a_line_caption_in_the_first_row_still_continues():
    # NVIDIA's releases break the reconciliation before "Diluted net income
    # per share", a caption with no figures over its GAAP and non-GAAP rows.
    page = PAGE_TWO.replace(
        "<table>\n",
        "<table>\n<tr><td>Diluted net income per share</td><td></td><td></td></tr>\n",
    )
    assert all(c.period_end is not None for c in _free_cash_flow(NAMED + page))
