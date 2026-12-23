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


def test_a_footnote_mark_inside_a_change_basis_is_no_part_of_it():
    """Uber's releases from 2019 head the constant currency change "% Change
    (Constant Currency ⁽¹⁾)", the mark inside the parentheses (issue 691)."""
    html = """<table>
    <tr><td></td><td colspan=2>Three Months Ended December 31,</td>
        <td></td><td></td></tr>
    <tr><td>(In millions, except percentages)</td><td>2018</td><td>2019</td>
        <td>% Change</td><td>% Change (Constant Currency <sup>(1)</sup>)</td></tr>
    <tr><td>Eats</td><td>$427</td><td>$734</td><td>72%</td><td>70%</td></tr>
    </table>"""
    changes = [c for c in _cells(html) if c.row_label == "Eats"][2:]
    assert [(c.column_kind, c.period_end, c.period_months) for c in changes] == [
        ("yoy", date(2019, 12, 31), 3),
        ("yoy", date(2019, 12, 31), 3),
    ]
    assert changes[1].column_header == "% Change (Constant Currency ⁽¹⁾)"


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


def test_a_growth_column_beside_its_two_years_is_the_year_over_year():
    """Moody's organic revenue tables print "2026 | 2025 | Change | Growth"
    under the quarter: the change in dollars and the growth in percent are
    both the change over the year."""
    html = """<table>
    <tr><td></td><td colspan=4>Three Months Ended September 30,</td></tr>
    <tr><td>Amounts in millions</td><td>2026</td><td>2025</td><td>Change</td>
        <td>Growth</td></tr>
    <tr><td>Organic constant currency MCO revenue</td><td>$2,022</td>
        <td>$1,965</td><td>$57</td><td>3%</td></tr>
    </table>"""
    changes = [c for c in _cells(html) if c.column_kind == "yoy"]
    assert [(c.period_end, c.period_months, c.unit, c.value) for c in changes] == [
        (date(2026, 9, 30), 3, "currency", 57),
        (date(2026, 9, 30), 3, "percent", 3),
    ]


def test_a_change_that_names_its_favorable_sign_is_a_plain_change():
    """Moody's MD&A heads its change columns "% Change Favorable
    (Unfavorable)": the words say which sign is good, not a basis."""
    html = """<table>
    <tr><td></td><td colspan=3>Three Months Ended September 30,</td></tr>
    <tr><td></td><td>2026</td><td>2025</td>
        <td>% Change Favorable (Unfavorable)</td></tr>
    <tr><td>Total MA revenue</td><td>$939</td><td>$912</td><td>3%</td></tr>
    </table>"""
    (change,) = [c for c in _cells(html) if c.column_kind == "yoy"]
    assert (change.period_end, change.period_months, change.value) == (
        date(2026, 9, 30),
        3,
        3,
    )


def test_a_favorable_sign_broken_over_two_header_rows_is_a_plain_change():
    """Moody's 2010-2011 10-Qs set "% Change Favorable" over
    "(Unfavorable)" in the header's two rows: one heading, no basis."""
    html = """<table>
    <tr><td></td><td colspan=2>Three Months Ended September 30,</td>
        <td>% Change Favorable</td></tr>
    <tr><td></td><td>2011</td><td>2010</td><td>(Unfavorable)</td></tr>
    <tr><td>Total external revenue</td><td>$351.4</td><td>$359.0</td>
        <td>(2)%</td></tr>
    </table>"""
    (change,) = [c for c in _cells(html) if c.column_kind == "yoy"]
    assert (change.period_end, change.period_months, change.value) == (
        date(2011, 9, 30),
        3,
        -2,
    )


def test_a_growth_column_with_its_own_basis_stays_a_change():
    """A change that names another basis in its own words ("Constant
    currency growth") is no plain change."""
    html = """<table>
    <tr><td></td><td colspan=3>Three Months Ended September 30,</td></tr>
    <tr><td></td><td>2026</td><td>2025</td><td>Constant currency growth</td></tr>
    <tr><td>Revenue</td><td>110</td><td>100</td><td>12%</td></tr>
    </table>"""
    kinds = [c.column_kind for c in _cells(html) if c.row_label == "Revenue"]
    assert kinds[-1] != "yoy"


def test_a_header_that_prints_the_cells_its_colspan_covers_loses_them():
    """Amazon's Q2 2020 10-Q: "Three Months Ended June 30," spans the two
    years' columns and the two empty cells it covers follow it, so "Six
    Months Ended June 30," sat over the second "2020" alone."""
    html = """<table>
    <tr><td colspan="3"></td><td colspan="9">Three Months Ended June 30,</td>
        <td colspan="3"></td><td colspan="3"></td><td colspan="3"></td>
        <td colspan="9">Six Months Ended June 30,</td>
        <td colspan="3"></td><td colspan="3"></td></tr>
    <tr><td colspan="3"></td><td colspan="3">2019</td><td colspan="3"></td>
        <td colspan="3">2020</td><td colspan="3"></td><td colspan="3">2019</td>
        <td colspan="3"></td><td colspan="3">2020</td></tr>
    <tr><td colspan="3">North America</td><td>$</td><td>38,653</td><td></td>
        <td colspan="3"></td><td>$</td><td>55,436</td><td></td>
        <td colspan="3"></td><td>$</td><td>74,465</td><td></td>
        <td colspan="3"></td><td>$</td><td>101,563</td><td></td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "North America"]
    assert [(c.period_end, c.period_months) for c in cells] == [
        (date(2019, 6, 30), 3),
        (date(2020, 6, 30), 3),
        (date(2019, 6, 30), 6),
        (date(2020, 6, 30), 6),
    ]


def test_a_header_one_empty_cell_too_wide_is_cut_at_its_end():
    """S&P Global's 2011 segment tables print one empty cell too many at
    the end of the year row, whose years span two columns: the row is cut
    at its end, and the years stay over their figures."""
    html = """<table>
    <tr><td></td><td></td><td colspan="10">Three Months</td><td></td></tr>
    <tr><td></td><td></td><td colspan="2">2011</td><td></td><td></td>
        <td colspan="2">2010</td><td></td><td></td><td colspan="2">%Change</td>
        <td></td><td></td></tr>
    <tr><td>SEG</td><td></td><td>$</td><td>292.2</td><td></td><td></td>
        <td>$</td><td>324.9</td><td></td><td></td><td></td><td>(10.1</td><td>%)</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "SEG"]
    assert [c.column_header for c in cells] == [
        "Three Months | 2011",
        "Three Months | 2010",
        "Three Months | %Change",
    ]


def test_a_wide_empty_cell_at_a_headers_end_is_cut_to_the_tables_width():
    """NVIDIA's fiscal 2008 first-quarter release ends its date row in an
    empty cell two columns wide, one past the figures: the cell is cut,
    and "April 30, 2006" still heads all three of its columns."""
    html = """<table>
    <tr><td></td><td colspan="5">Three Months Ended</td><td></td>
        <td colspan="5">Three Months Ended</td></tr>
    <tr><td></td><td colspan="5">April 29, 2007</td><td></td>
        <td colspan="3">April 30, 2006</td><td colspan="2"></td></tr>
    <tr><td></td><td>Reported</td><td></td><td>Non-GAAP</td><td></td><td></td>
        <td></td><td>Reported</td><td></td><td>Non-GAAP</td><td></td></tr>
    <tr><td>Revenue</td><td>844,280</td><td></td><td>844,280</td><td></td><td></td>
        <td></td><td>681,807</td><td></td><td>681,807</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Revenue"]
    assert [(c.period_end, c.column_header.split(" | ")[-1]) for c in cells] == [
        (date(2007, 4, 29), "Reported"),
        (date(2007, 4, 29), "Non-GAAP"),
        (date(2006, 4, 30), "Reported"),
        (date(2006, 4, 30), "Non-GAAP"),
    ]


def test_a_span_row_short_of_its_years_moves_its_last_header_to_them():
    """Amazon's Q1 releases from 2021 print two spacer cells fewer in the
    span row of their cash flow statement, so "Twelve Months Ended March
    31," sat over the first trailing year alone and the second read as
    fiscal 2021."""
    html = """<table>
    <tr><td colspan="3"></td><td colspan="9">Three Months Ended March 31,</td>
        <td colspan="3"></td><td colspan="3"></td><td colspan="3"></td>
        <td colspan="9">Twelve Months Ended March 31,</td></tr>
    <tr><td colspan="3"></td><td colspan="3">2020</td><td colspan="3"></td>
        <td colspan="3">2021</td><td colspan="3"></td><td colspan="3"></td>
        <td colspan="3"></td><td colspan="3"></td><td colspan="3"></td>
        <td colspan="3">2020</td><td colspan="3"></td><td colspan="3">2021</td></tr>
    <tr><td colspan="3">Net income</td><td colspan="2">2,535</td><td></td>
        <td colspan="3"></td><td colspan="2">8,107</td><td></td>
        <td colspan="3"></td><td colspan="3"></td><td colspan="3"></td>
        <td colspan="3"></td><td colspan="3"></td><td colspan="2">10,563</td><td></td>
        <td colspan="3"></td><td colspan="2">26,903</td><td></td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Net income"]
    assert [(c.period_end, c.period_months) for c in cells] == [
        (date(2020, 3, 31), 3),
        (date(2021, 3, 31), 3),
        (date(2020, 3, 31), 12),
        (date(2021, 3, 31), 12),
    ]


def test_a_short_header_stays_where_moving_it_would_leave_a_column():
    """Visa's 10-Q overview spans "Three Months Ended" over four of its six
    measures: moved right it would cover five, but leave operating
    expenses, so it stays."""
    measures = {
        9: "Operating Expenses",
        21: "Non-operating Income",
        33: "Tax",
        39: "Rate",
        45: "Net Income",
        51: "Diluted EPS",
    }
    head, body = "", ""
    for start in range(3, 54, 3):
        name = measures.get(start, "")
        head += f'<td colspan="3">{name}</td>'
        body += "<td>$</td><td>1,000</td><td></td>" if name else '<td colspan="3"></td>'
    html = f"""<table>
    <tr><td colspan="3"></td><td colspan="3"></td><td colspan="3"></td>
        <td colspan="33">Three Months Ended March 31, 2024</td></tr>
    <tr><td colspan="3"></td>{head}</tr>
    <tr><td colspan="3">As reported</td>{body}</tr>
    </table>"""
    first = [c for c in _cells(html) if c.row_label == "As reported"][0]
    assert first.period_end == date(2024, 3, 31)
