"""Spans and groups the column headers leave implicit: a span printed over
two lines, weeks spelled out, a group header over a later block, a change
column after its group, and an underlined heading (Walmart and Uber)."""

from datetime import date

from filings.parsers.doc_tables import document_cells
from filings.parsers.doc_tables.headers import months_of


def _cells(html: str):
    return document_cells(html.encode(), "html")


def test_a_span_printed_over_two_lines_dates_the_years_beside_the_scale():
    """Walmart's first-quarter fiscal 2026 release: "Three Months Ended" over
    "April 30," over the scale line, which prints the years beside it."""
    html = """<table>
    <tr><td>Three Months Ended</td><td></td><td></td><td></td></tr>
    <tr><td>April 30,</td><td></td><td></td><td></td></tr>
    <tr><td>(Amounts in millions, except per share data)</td><td>2025</td>
        <td>2024</td><td>Percent Change</td></tr>
    <tr><td>Total revenues</td><td>165,609</td><td>161,508</td><td>2.5%</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Total revenues"]
    assert [(c.period_end, c.period_months, c.column_kind) for c in cells] == [
        (date(2025, 4, 30), 3, "period"),
        (date(2024, 4, 30), 3, "period"),
        (date(2025, 4, 30), 3, "yoy"),
    ]


def test_weeks_spelled_out_are_a_span():
    assert months_of("Thirteen Weeks Ended") == 3
    assert months_of("Twenty-Six Weeks Ended") == 6
    assert months_of("Thirty-Nine Weeks Ended") == 9
    assert months_of("Fifty-Two Weeks Ended") == 12
    assert months_of("13 Weeks Ended") == 3


def test_a_group_header_over_a_later_block_heads_it():
    """Walmart's comparable sales tables print "With Fuel | Without Fuel"
    over the quarter's block and again over the year's."""
    html = """<table>
    <tr><td></td><td>With Fuel</td><td>Without Fuel</td></tr>
    <tr><td></td><td>13 Weeks Ended</td><td>13 Weeks Ended</td></tr>
    <tr><td></td><td>1/30/2026</td><td>1/30/2026</td></tr>
    <tr><td>Walmart U.S.</td><td>4.6%</td><td>4.6%</td></tr>
    <tr><td></td><td>With Fuel</td><td>Without Fuel</td></tr>
    <tr><td></td><td>52 Weeks Ended</td><td>52 Weeks Ended</td></tr>
    <tr><td></td><td>1/30/2026</td><td>1/30/2026</td></tr>
    <tr><td>Walmart U.S.</td><td>4.5%</td><td>4.6%</td></tr>
    </table>"""
    year = [c for c in _cells(html) if c.period_months == 12]
    assert [c.column_header for c in year] == [
        "With Fuel | 52 Weeks Ended | 1/30/2026",
        "Without Fuel | 52 Weeks Ended | 1/30/2026",
    ]


def test_a_change_after_its_group_is_the_year_over_year():
    """Uber's segment revenue: "% Change" and "% Change (Constant Currency)"
    after the quarter's two years, under no group of their own."""
    html = """<table>
    <tr><td></td><td colspan=2>Three Months Ended September 30,</td>
        <td></td><td></td></tr>
    <tr><td>(In millions, except percentages)</td><td>2025</td><td>2026</td>
        <td>% Change</td><td>% Change (Constant Currency)</td></tr>
    <tr><td>Mobility</td><td>$7,682</td><td>$7,520</td><td>(2)%</td>
        <td>(1)%</td></tr>
    </table>"""
    changes = [c for c in _cells(html) if c.column_kind == "yoy"]
    assert [(c.period_end, c.period_months, c.value) for c in changes] == [
        (date(2026, 9, 30), 3, -2),
        (date(2026, 9, 30), 3, -1),
    ]


def test_an_underlined_heading_names_the_table():
    """Walmart's 10-Q MD&A underlines each segment's heading."""
    html = """<p><font><u>Walmart U.S. Segment </u></font></p>
    <p>Three and nine months ended October 31, 2011 and 2010</p>
    <table><tr><td></td><td>Three Months Ended October 31,</td></tr>
    <tr><td></td><td>2011</td></tr>
    <tr><td>Unit counts</td><td>3,850</td></tr></table>"""
    assert {c.table_title for c in _cells(html)} == {"Walmart U.S. Segment"}


def test_a_span_line_that_names_its_years_dates_each_column_by_its_own():
    """S&P Global's first-quarter 2012 release prints "Three months ended
    March 31, 2012 and 2011" inside the table, over "2012 | 2011 | % Change":
    the 2011 column is 2011's, not the line's first date."""
    html = """<table>
    <tr><td>Three months ended March 31, 2012 and 2011</td><td></td><td></td>
        <td></td></tr>
    <tr><td>(dollars in millions)</td><td>2012</td><td>2011</td>
        <td>% Change</td></tr>
    <tr><td>Operating Income</td><td>221</td><td>216</td><td>2%</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Operating Income"]
    assert [c.period_end for c in cells[:2]] == [date(2012, 3, 31), date(2011, 3, 31)]


def test_a_change_after_three_years_stays_a_change():
    """A 10-K prints three years and two changes after them: which pair each
    compares is not said, so neither is dated to the middle year."""
    html = """<table>
    <tr><td></td><td colspan=3>Year Ended December 31,</td><td></td><td></td></tr>
    <tr><td>(In millions)</td><td>2026</td><td>2025</td><td>2024</td>
        <td>% Change</td><td>% Change</td></tr>
    <tr><td>Revenue</td><td>300</td><td>200</td><td>100</td><td>50%</td>
        <td>100%</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Revenue"]
    assert [c.column_kind for c in cells] == [
        "period",
        "period",
        "period",
        "change",
        "change",
    ]


def test_an_increase_decrease_column_is_a_plain_change():
    """ "% Increase (Decrease)" is a change as it stands: its parenthetical
    is no basis."""
    html = """<table>
    <tr><td></td><td colspan=2>Three Months Ended March 31,</td><td></td></tr>
    <tr><td>(In millions)</td><td>2026</td><td>2025</td>
        <td>% Increase (Decrease)</td></tr>
    <tr><td>Revenue</td><td>110</td><td>100</td><td>10%</td></tr>
    </table>"""
    (change,) = [c for c in _cells(html) if c.column_kind == "yoy"]
    assert (change.period_end, change.value) == (date(2026, 3, 31), 10)


def test_an_underlined_link_names_no_table():
    """EDGAR filings underline their links back ("Table of Contents"): the
    bold heading above stays the table's title."""
    html = """<p><b>Results of Operations</b></p><p>Revenue grew.</p>
    <p><a href="#toc"><u>Table of Contents</u></a></p>
    <table><tr><td></td><td>Three Months Ended March 31, 2026</td></tr>
    <tr><td>Revenue</td><td>110</td></tr></table>"""
    assert {c.table_title for c in _cells(html)} == {"Results of Operations"}
    linked = html.replace(
        '<a href="#toc"><u>', '<a href="#toc" style="text-' 'decoration: underline">'
    ).replace("</u></a>", "</a>")
    assert {c.table_title for c in _cells(linked)} == {"Results of Operations"}


def test_a_span_alone_over_days_heads_them_and_names_no_table():
    """ASML's quarterly summaries print "Three months ended," alone in the
    label cell over each quarter's day and year, the statement's name above
    the table."""
    html = """<p><b>ASML - Quarterly Summary US GAAP Consolidated Statements of
    Operations</b></p>
    <table>
    <tr><td>Three months ended,</td><td></td><td></td></tr>
    <tr><td></td><td>Dec 31,</td><td>Mar 29,</td></tr>
    <tr><td></td><td>2014</td><td>2015</td></tr>
    <tr><td>(in millions EUR, except per share data)</td><td></td><td></td></tr>
    <tr><td>Total net sales</td><td>1,494.0</td><td>1,649.9</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Total net sales"]
    assert [(c.period_end, c.period_months) for c in cells] == [
        (date(2014, 12, 31), 3),
        (date(2015, 3, 29), 3),
    ]
    assert cells[0].table_title.startswith("ASML - Quarterly Summary")


def test_span_words_head_no_column_that_names_its_own_span():
    """Where a header column names a span of its own, the words above head
    none of them."""
    html = """<table>
    <tr><td>Three months ended,</td><td></td><td></td></tr>
    <tr><td></td><td>Dec 31, 2014</td><td>Twelve months ended Dec 31, 2014</td></tr>
    <tr><td>Total net sales</td><td>1,494.0</td><td>5,856.3</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Total net sales"]
    assert [c.period_months for c in cells] == [None, 12]
