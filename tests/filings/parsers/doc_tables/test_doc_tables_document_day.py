"""Columns dated by what the rest of the document prints: a title's span
over bare years, a lead-in that ends on the day, a span on a line of its
own, and the one day a document's tables end on (S&P Global's releases and
10-Qs)."""

from datetime import date

from filings.parsers.doc_tables import document_cells


def _cells(html: str):
    return document_cells(html.encode(), "html")


def _periods(html: str, label: str):
    return [
        (c.period_end, c.period_months, c.fiscal_label, c.column_kind)
        for c in _cells(html)
        if c.row_label == label
    ]


STATEMENT = """<p>Condensed Consolidated Statements of Income</p>
<p>Three and nine months ended September 30, 2026 and 2025 (dollars in millions)</p>
<table><tr><td>(unaudited) Three Months</td><td></td><td></td>
<td colspan=2>Nine Months</td></tr>
<tr><td></td><td>2026</td><td>2025</td><td>2026</td><td>2025</td></tr>
<tr><td>Revenue</td><td>$3,890</td><td>$3,620</td><td>$11,600</td><td>$10,700</td></tr>
</table>"""


def test_a_span_and_a_year_take_the_day_the_document_dates_its_tables_by():
    """The reconciliations after the statements head "Three Months | 2026"
    and print no day in their own title."""
    html = (
        STATEMENT
        + """<p>Adjusted Operating Profit (dollars in millions)</p>
    <table><tr><td>(unaudited)</td><td>Three Months</td><td>Three Months</td>
    <td>Nine Months</td></tr>
    <tr><td></td><td>2026</td><td>2025</td><td>2026</td></tr>
    <tr><td>Adjusted operating profit</td><td>$1,950</td><td>$1,800</td>
    <td>$5,700</td></tr></table>"""
    )
    assert _periods(html, "Adjusted operating profit") == [
        (date(2026, 9, 30), 3, None, "period"),
        (date(2025, 9, 30), 3, None, "period"),
        (date(2026, 9, 30), 9, None, "period"),
    ]


def test_two_days_in_a_document_date_nothing_by_the_document():
    """A filing that reprints another quarter's tables names two days: a
    table that names none keeps no date."""
    html = (
        STATEMENT
        + """<p>Statements of Income</p>
    <p>Three months ended June 30, 2026 and 2025</p>
    <table><tr><td></td><td>2026</td><td>2025</td></tr>
    <tr><td>Revenue</td><td>1</td><td>2</td></tr></table>
    <p>Adjusted Operating Profit</p>
    <table><tr><td></td><td>Three Months</td><td>Three Months</td></tr>
    <tr><td></td><td>2026</td><td>2025</td></tr>
    <tr><td>Adjusted operating profit</td><td>$1,950</td><td>$1,800</td></tr>
    </table>"""
    )
    assert {p[0] for p in _periods(html, "Adjusted operating profit")} == {None}


def test_a_bare_year_takes_the_one_span_its_title_names():
    """McGraw-Hill's first-quarter 2011 release: "Three months ended March
    31, 2011 and 2010" over "2011 | 2010 | % Change"."""
    html = """<p>Consolidated Statements of Income</p>
    <p>Three months ended March 31, 2011 and 2010 (dollars in millions)</p>
    <table><tr><td>(unaudited)</td><td>2011</td><td>2010</td><td>% Change</td></tr>
    <tr><td>Revenue</td><td>$1,281.9</td><td>$1,190.4</td><td>7.7%</td></tr></table>"""
    assert _periods(html, "Revenue") == [
        (date(2011, 3, 31), 3, None, "period"),
        (date(2010, 3, 31), 3, None, "period"),
        (date(2011, 3, 31), 3, None, "yoy"),
    ]


def test_a_title_of_two_spans_gives_bare_years_none():
    html = """<p>Cash Flows</p>
    <p>Three and six months ended June 30, 2016 and 2015</p>
    <table><tr><td></td><td>2016</td><td>2015</td></tr>
    <tr><td>Net income</td><td>5</td><td>4</td></tr></table>"""
    assert {(p[0], p[1]) for p in _periods(html, "Net income")} == {
        (date(2016, 6, 30), None),
        (date(2015, 6, 30), None),
    }


def test_a_lead_in_that_ends_on_the_day_dates_the_columns_below():
    """S&P Global's 10-Q MD&A: "... for the periods ended June 30:" over
    "Three Months | 2024", and "for the six months ended June 30:" over
    bare years."""
    html = """<p>Ratings</p>
    <p>The following table provides billed issuance for the periods ended June 30:</p>
    <table><tr><td></td><td>Three Months</td><td>Three Months</td></tr>
    <tr><td>(in billions)</td><td>2024</td><td>2023</td></tr>
    <tr><td>Total billed issuance</td><td>$1,062</td><td>$691</td></tr></table>
    <p>Cash Flow Overview</p>
    <p>The following table provides cash flow information for the six months ended June 30:</p>
    <table><tr><td>(in millions)</td><td>2024</td><td>2023</td></tr>
    <tr><td>Operating activities</td><td>$2,504</td><td>$1,363</td></tr></table>"""
    assert _periods(html, "Total billed issuance") == [
        (date(2024, 6, 30), 3, None, "period"),
        (date(2023, 6, 30), 3, None, "period"),
    ]
    assert _periods(html, "Operating activities") == [
        (date(2024, 6, 30), 6, None, "period"),
        (date(2023, 6, 30), 6, None, "period"),
    ]


def test_bare_years_under_a_lead_in_for_the_years_keep_their_fiscal_year():
    """Netflix's 10-K: "... for the years ended December 31:" over
    "2012 | (in thousands ...)": the years are fiscal years, as before."""
    html = """<p>Results of Operations</p>
    <p>The following represents our consolidated performance highlights for the years ended December 31:</p>
    <table><tr><td></td><td>2012</td><td>2011</td></tr>
    <tr><td></td><td>(in thousands)</td><td>(in thousands)</td></tr>
    <tr><td>Revenues</td><td>$3,609,282</td><td>$3,204,577</td></tr></table>"""
    assert [p[2] for p in _periods(html, "Revenues")] == ["FY 2012", "FY 2011"]


def test_a_span_on_a_line_of_its_own_heads_the_years_below():
    """S&P Global's 2026 free cash flow: "(unaudited) Nine Months" alone on
    the first row, over "2026 | 2025"."""
    html = (
        STATEMENT
        + """<p>(dollars in millions) Computation of Free Cash Flow</p>
    <table><tr><td>(unaudited) Nine Months</td><td></td><td></td></tr>
    <tr><td></td><td>2026</td><td>2025</td></tr>
    <tr><td>Free cash flow</td><td>$3,299</td><td>$2,950</td></tr></table>"""
    )
    assert _periods(html, "Free cash flow") == [
        (date(2026, 9, 30), 9, None, "period"),
        (date(2025, 9, 30), 9, None, "period"),
    ]


def test_a_title_that_names_a_span_and_no_day_is_dated_by_the_document():
    """S&P Global's revenue by type heads its table "(unaudited) Three
    Months": a member column under it ("Subscription | 2026") stays
    undated, not fiscal 2026; a bare year beside a scale is the quarter."""
    html = (
        STATEMENT
        + """<p>Revenue by Type (dollars in millions)</p>
    <table><tr><td>(unaudited) Three Months</td><td></td><td></td></tr>
    <tr><td></td><td>Subscription</td><td>Subscription</td></tr>
    <tr><td></td><td>2026</td><td>2025</td></tr>
    <tr><td>Total revenue</td><td>$1,719</td><td>$1,624</td></tr></table>
    <p>Revenue by Geography</p>
    <table><tr><td>(unaudited) Three Months</td><td></td><td></td></tr>
    <tr><td></td><td>2026</td><td>2025</td></tr>
    <tr><td></td><td>(in millions)</td><td>(in millions)</td></tr>
    <tr><td>U.S. revenue</td><td>$2,100</td><td>$1,900</td></tr></table>"""
    )
    assert {(p[0], p[2]) for p in _periods(html, "Total revenue")} == {(None, None)}
    assert _periods(html, "U.S. revenue") == [
        (date(2026, 9, 30), 3, None, "period"),
        (date(2025, 9, 30), 3, None, "period"),
    ]


Q1_STATEMENT = """<p>Condensed Consolidated Statements of Income</p>
<p>Three months ended March 31, 2026 and 2025 (dollars in millions)</p>
<table><tr><td>(unaudited)</td><td>2026</td><td>2025</td><td>% Change</td></tr>
<tr><td>Revenue</td><td>$4,171</td><td>$3,777</td><td>10%</td></tr>
</table>
<p>Condensed Consolidated Balance Sheets</p>
<p>March 31, 2026 and December 31, 2025 (dollars in millions)</p>
<table><tr><td>(unaudited)</td><td>March 31,</td><td>December 31,</td></tr>
<tr><td></td><td>2026</td><td>2025</td></tr>
<tr><td>Total assets</td><td>$60,000</td><td>$59,000</td></tr>
</table>"""

RECONCILIATION = """<p>Adjusted Operating Profit (dollars in millions)</p>
<table><tr><td>(unaudited)</td><td>2026</td><td>2025</td><td>% Change</td></tr>
<tr><td>Adjusted operating profit</td><td>$2,159</td><td>$1,920</td><td>12%</td></tr>
</table>"""


def test_bare_years_take_the_one_span_every_dated_title_names():
    """A first quarter's release dates each statement "Three months ended
    March 31": a reconciliation's bare years under a title that names no
    period are the quarter and its comparative, not fiscal years."""
    assert _periods(Q1_STATEMENT + RECONCILIATION, "Adjusted operating profit") == [
        (date(2026, 3, 31), 3, None, "period"),
        (date(2025, 3, 31), 3, None, "period"),
        (date(2026, 3, 31), 3, None, "yoy"),
    ]


def test_a_document_of_two_spans_leaves_bare_years_as_years():
    """Under "Three and nine months ended", a table's bare years could be
    either span: they keep the fiscal years they name."""
    assert _periods(STATEMENT + RECONCILIATION, "Adjusted operating profit")[:2] == [
        (None, None, "FY 2026", "period"),
        (None, None, "FY 2025", "period"),
    ]


def test_more_than_two_years_stay_fiscal_years():
    """A history of several years in a first quarter's filing is years."""
    history = """<p>Selected Data</p>
    <table><tr><td></td><td>2025</td><td>2024</td><td>2023</td></tr>
    <tr><td>Revenue</td><td>1</td><td>2</td><td>3</td></tr></table>"""
    assert [p[2] for p in _periods(Q1_STATEMENT + history, "Revenue")][-3:] == [
        "FY 2025",
        "FY 2024",
        "FY 2023",
    ]


def test_a_span_in_a_table_s_own_first_rows_dates_the_document():
    """S&P Global's first-quarter 2012 release prints "Three months ended
    March 31, 2012 and 2011" in the cash flow statement's first row, under
    the statement's bold name, which titles the table: that line still
    dates the reconciliations' bare years."""
    html = (
        """<p><b>Condensed Consolidated Statements of Cash Flows</b></p>
    <table><tr><td>Three months ended March 31, 2026 and 2025</td><td></td><td></td></tr>
    <tr><td>(dollars in millions)</td><td>2026</td><td>2025</td></tr>
    <tr><td>Cash provided by operating activities</td><td>$900</td><td>$800</td></tr>
    </table>"""
        + RECONCILIATION
    )
    assert _periods(html, "Adjusted operating profit") == [
        (date(2026, 3, 31), 3, None, "period"),
        (date(2025, 3, 31), 3, None, "period"),
        (date(2026, 3, 31), 3, None, "yoy"),
    ]


def test_a_span_alone_over_a_table_under_a_bold_heading_is_dated_by_the_document():
    """S&P Global's 2022 releases print "Three Months" alone in the first
    row of the revenue by type table, under a bold heading that names it:
    the span still stands for the title, so "Subscription (a) | 2022" stays
    undated rather than fiscal 2022."""
    html = (
        STATEMENT
        + """<p><b>Adjusted Revenue by Type</b></p>
    <table><tr><td>Three Months</td><td></td><td></td></tr>
    <tr><td>(unaudited)</td><td>Subscription (a)</td><td>Subscription (a)</td></tr>
    <tr><td></td><td>2026</td><td>2025</td></tr>
    <tr><td>Total revenue</td><td>$1,719</td><td>$1,624</td></tr></table>"""
    )
    assert {(p[0], p[2]) for p in _periods(html, "Total revenue")} == {(None, None)}
