"""HTML tables to cells: one test per parser rule, on snippets shaped like the
EDGAR exhibits (``$`` and ``%`` in their own cells, spacer columns, header
rows split over several ``<tr>``)."""

from datetime import date
from decimal import Decimal

import pytest

from filings.parsers.doc_tables import document_cells, grid_cells, html_grids
from filings.parsers.doc_tables.cells import _measure_period, is_span_line

MILLION = Decimal(1_000_000)
THOUSAND = Decimal(1_000)


def _cells(html: str):
    return [c for grid in html_grids(html) for c in grid_cells(grid)]


def _cell(cells, label, column=None, header=None):
    found = [
        c
        for c in cells
        if c.row_label == label
        and (column is None or c.column_index == column)
        and (header is None or header in c.column_header)
    ]
    assert len(found) == 1, [(c.row_label, c.column_index) for c in found]
    return found[0]


# Rule 1: periods ------------------------------------------------------------

STATEMENT = """
<p style="font-weight:bold">CONDENSED CONSOLIDATED STATEMENTS OF INCOME</p>
<p>(In millions, except per share data)</p>
<p>(Unaudited)</p>
<table>
<tr><td></td><td></td><td colspan="3">Three Months Ended</td><td></td>
    <td colspan="3">Nine Months Ended</td></tr>
<tr><td></td><td></td><td colspan="3">September 30,</td><td></td>
    <td colspan="3">September 30,</td></tr>
<tr><td></td><td></td><td>2026</td><td></td><td>2025</td><td></td>
    <td>2026</td><td></td><td>2025</td></tr>
<tr><td>Revenue</td><td>$</td><td>1,234</td><td>$</td><td>1,000</td><td></td>
    <td>3,600</td><td></td><td>3,100</td></tr>
<tr><td>Operating expenses:</td></tr>
<tr><td style="padding-left:12pt">Research and development</td><td></td><td>300</td>
    <td></td><td>(250</td><td>)</td><td>900</td><td></td><td>800</td></tr>
<tr><td style="padding-left:12pt">Other</td><td></td><td>(1</td><td>)</td><td>—</td>
    <td></td><td>(3</td><td>)</td><td>2</td></tr>
<tr><td>Total operating expenses</td><td></td><td>299</td><td></td><td>250</td>
    <td></td><td>897</td><td></td><td>802</td></tr>
<tr><td>Diluted net income per share</td><td>$</td><td>0.27</td><td>$</td><td>0.25</td>
    <td>$</td><td>0.80</td><td>$</td><td>0.71</td></tr>
</table>
"""


def test_spanning_period_header_and_separate_year_row():
    cells = _cells(STATEMENT)
    revenue = [c for c in cells if c.row_label == "Revenue"]
    assert [(c.period_end, c.period_months) for c in revenue] == [
        (date(2026, 9, 30), 3),
        (date(2025, 9, 30), 3),
        (date(2026, 9, 30), 9),
        (date(2025, 9, 30), 9),
    ]
    assert all(c.column_kind == "period" for c in revenue)
    assert revenue[0].column_header == "Three Months Ended | September 30, | 2026"
    assert revenue[0].table_title == "CONDENSED CONSOLIDATED STATEMENTS OF INCOME"


def test_balance_sheet_dates_as_of():
    html = """
    <table>
    <tr><td></td><td>As of</td><td>As of</td></tr>
    <tr><td></td><td>December 31, 2025</td><td>Sept. 28, 2025</td></tr>
    <tr><td>Total assets</td><td>$ 5,000</td><td>$ 4,800</td></tr>
    </table>"""
    first, second = _cells(html)
    assert (first.period_end, first.period_months) == (date(2025, 12, 31), 0)
    assert (second.period_end, second.period_months) == (date(2025, 9, 28), 0)


def test_weeks_headers():
    html = """
    <table>
    <tr><td></td><td>12 Weeks Ended</td><td>36 Weeks Ended</td></tr>
    <tr><td></td><td>May 10, 2026</td><td>May 10, 2026</td></tr>
    <tr><td>Net sales</td><td>$ 63,205</td><td>$ 199,810</td></tr>
    </table>"""
    quarter, ytd = _cells(html)
    assert quarter.period_months == 3
    assert ytd.period_months == 9


def test_fiscal_label_headers():
    html = """
    <table>
    <tr><td>(in millions)</td><td>Q3'25</td><td>Q4 FY25</td><td>3Q26</td>
        <td>FY2025</td></tr>
    <tr><td>Revenue</td><td>$ 10</td><td>$ 11</td><td>$ 12</td><td>$ 40</td></tr>
    </table>"""
    labels = [c.fiscal_label for c in _cells(html)]
    assert labels == ["Q3 2025", "Q4 2025", "Q3 2026", "FY 2025"]


def test_a_new_header_block_inside_the_table():
    html = """
    <table>
    <tr><td></td><td>Three Months Ended March 31, 2026</td></tr>
    <tr><td>Revenue</td><td>100</td></tr>
    <tr><td></td><td>Six Months Ended June 30, 2026</td></tr>
    <tr><td>Revenue</td><td>210</td></tr>
    </table>"""
    first, second = _cells(html)
    assert (first.period_end, first.period_months) == (date(2026, 3, 31), 3)
    assert (second.period_end, second.period_months) == (date(2026, 6, 30), 6)


def test_a_new_header_block_keeps_the_rows_under_its_period():
    # Moody's segment table: the year block's segment row names no period,
    # and is still part of that block's header.
    html = """
    <table>
    <tr><td></td><td colspan=2>Three Months Ended December 31, 2021</td></tr>
    <tr><td></td><td>MIS</td><td>Consolidated</td></tr>
    <tr><td>Adjusted Operating Income</td><td>489</td><td>589</td></tr>
    <tr><td></td><td colspan=2>Year Ended December 31, 2021</td></tr>
    <tr><td></td><td>MIS</td><td>Consolidated</td></tr>
    <tr><td>Adjusted Operating Income</td><td>2,474</td><td>3,101</td></tr>
    </table>"""
    headers = [(c.column_header, c.period_months, c.value) for c in _cells(html)]
    assert [(h.split(" | ")[-1], m, v) for h, m, v in headers] == [
        ("MIS", 3, Decimal(489)),
        ("Consolidated", 3, Decimal(589)),
        ("MIS", 12, Decimal(2474)),
        ("Consolidated", 12, Decimal(3101)),
    ]


def test_periods_printed_as_rows():
    html = """
    <table>
    <tr><td></td><td>Processed Transactions (millions)</td></tr>
    <tr><td>3 Months Ended</td></tr>
    <tr><td>Dec 31, 2009</td><td>10,463</td></tr>
    </table>"""
    (cell,) = _cells(html)
    assert cell.column_kind == "period"
    assert cell.period_end == date(2009, 12, 31)
    assert cell.period_months == 3
    assert cell.scale == MILLION


# Rule 2: column kinds -------------------------------------------------------


def test_change_and_other_columns_beside_periods():
    html = """
    <table>
    <tr><td>($ in billions)</td><td>Q3 FY27</td><td>Q3 FY26</td><td>Y/Y</td>
        <td>Constant currency</td><td>Q4 FY27 Outlook</td></tr>
    <tr><td>Revenue</td><td>$115.8</td><td>$57.0</td><td>103</td><td>%</td>
        <td>101%</td><td>$65.0</td></tr>
    </table>"""
    kinds = [(c.column_kind, c.unit) for c in _cells(html)]
    assert kinds == [
        ("period", "currency"),
        ("period", "currency"),
        ("yoy", "percent"),
        ("other", "percent"),
        ("other", "currency"),
    ]


def test_header_without_a_period_is_other():
    html = """
    <table>
    <tr><td></td><td>GAAP</td><td>Adjustments</td><td>Non-GAAP</td></tr>
    <tr><td>Operating income</td><td>100</td><td>20</td><td>120</td></tr>
    </table>"""
    assert {c.column_kind for c in _cells(html)} == {"other"}


# Rule 3: numbers ------------------------------------------------------------


def test_symbols_in_their_own_cells_join_the_number():
    cells = _cells(STATEMENT)
    revenue = _cell(
        cells, "Revenue", header="Three Months Ended | September 30, | 2026"
    )
    assert (revenue.value, revenue.unit, revenue.currency) == (
        Decimal(1234),
        "currency",
        "usd",
    )
    rnd = [c.value for c in cells if c.row_label == "Research and development"]
    assert rnd == [Decimal(300), Decimal(-250), Decimal(900), Decimal(800)]


def test_a_statements_dash_is_zero_and_small_negatives_stay_values():
    """A statement prints nil as "—": beside figures in other columns of
    its row it is 0 (Amazon's "Common stock repurchased", issue 300)."""
    cells = [c for c in _cells(STATEMENT) if c.row_label == "Other"]
    assert [c.value for c in cells] == [
        Decimal(-1),
        Decimal(0),
        Decimal(-3),
        Decimal(2),
    ]
    assert [c.raw_text for c in cells][1] == "—"


def test_a_dash_outside_a_statement_or_alone_in_its_row_has_no_value():
    """Outside a financial statement a dash may mean not meaningful, and a
    row of dashes alone says nothing of its columns."""
    other = """<p>Operating metrics</p><table>
    <tr><td></td><td>Q3 2026</td><td>Q3 2025</td><td>Change</td></tr>
    <tr><td>Paid units</td><td>12</td><td>—</td><td>—</td></tr></table>"""
    assert [c.value for c in _cells(other)] == [Decimal(12), None, None]
    alone = """<p>Consolidated Statements of Cash Flows</p><table>
    <tr><td></td><td>Q3 2026</td><td>Q3 2025</td><td>Change</td></tr>
    <tr><td>Common stock repurchased</td><td>—</td><td>—</td><td>—</td></tr>
    <tr><td>Net cash</td><td>5</td><td>4</td><td>—</td></tr></table>"""
    cells = _cells(alone)
    assert [c.value for c in cells if c.row_label != "Net cash"] == [None, None, None]
    # The change column's dash stays a change with no value.
    assert [c.value for c in cells if c.row_label == "Net cash"] == [5, 4, None]


def test_percent_and_bps_cells():
    html = """
    <table>
    <tr><td></td><td>Q3 2026</td><td>Q3 2025</td><td>Change</td></tr>
    <tr><td>Gross margin</td><td>74.8</td><td>%</td><td>73.4 %</td><td>140 bps</td></tr>
    <tr><td>Operating margin</td><td>(1.2)%</td><td>2.0%</td><td>(320) bps</td></tr>
    </table>"""
    cells = _cells(html)
    assert [(c.value, c.unit, c.scale) for c in cells[:3]] == [
        (Decimal("74.8"), "percent", 1),
        (Decimal("73.4"), "percent", 1),
        (Decimal(140), "bps", 1),
    ]
    assert cells[3].value == Decimal("-1.2")
    assert cells[5].value == Decimal(-320)


def test_footnote_marks_are_never_values():
    html = """
    <table>
    <tr><td></td><td></td><td>Q3 2026</td><td>Q3 2025</td></tr>
    <tr><td>Adjusted EBITDA<sup>(1)</sup></td><td></td><td>$ 2,963</td>
        <td>$ 2,256</td></tr>
    <tr><td>Free cash flow</td><td>(2)</td><td>2,535</td><td>2,230</td></tr>
    <tr><td>Net income</td><td></td><td>1,128</td><td>(1)</td></tr>
    <tr><td>Bookings</td><td></td><td>59,819</td><td>49,740</td></tr>
    </table>"""
    cells = _cells(html)
    ebitda = [c for c in cells if c.row_label == "Adjusted EBITDA"]
    assert [c.value for c in ebitda] == [Decimal(2963), Decimal(2256)]
    assert ebitda[0].footnote == "1"
    fcf = [c for c in cells if c.row_label == "Free cash flow"]
    assert [c.value for c in fcf] == [Decimal(2535), Decimal(2230)]
    # "(1)" alone in a column of thousands is a footnote, not -1.
    net = [c for c in cells if c.row_label == "Net income"]
    assert [c.value for c in net] == [Decimal(1128)]


def test_letter_and_listed_superscript_marks_leave_label_and_value():
    # S&P Global prints letter marks as <sup>(a)</sup>, Walmart lists two
    # marks in one superscript. Neither stays in the label ("Operating
    # margin a"), and a marked value is still read.
    html = """
    <table>
    <tr><td></td><td>2025</td><td>2024</td></tr>
    <tr><td>Operating margin<sup>(a)</sup></td><td>45<sup>(b)</sup></td>
        <td>44</td></tr>
    <tr><td>Comp sales (ex. fuel)<sup>1,2</sup></td><td>6.4<sup>3</sup></td>
        <td>5.1</td></tr>
    <tr><td>Revenue<sup>c</sup></td><td>900</td><td>800<sup>d</sup></td></tr>
    </table>"""
    cells = [(c.row_label, c.value, c.footnote) for c in _cells(html)]
    assert cells == [
        ("Operating margin", Decimal(45), "b"),
        ("Operating margin", Decimal(44), "a"),
        ("Comp sales (ex. fuel)", Decimal("6.4"), "3"),
        ("Comp sales (ex. fuel)", Decimal("5.1"), "1,2"),
        ("Revenue", Decimal(900), "c"),
        ("Revenue", Decimal(800), "d"),
    ]


# Rule 4: scale --------------------------------------------------------------


def test_table_scale_except_per_share():
    cells = _cells(STATEMENT)
    assert _cell(cells, "Revenue", column=1).scale == MILLION
    eps = _cell(cells, "Diluted net income per share", column=1)
    assert (eps.unit, eps.scale, eps.value) == ("per_share", 1, Decimal("0.27"))


def test_row_scale_overrides_the_table():
    html = """
    <p>(in millions, except per share data)</p>
    <table>
    <tr><td></td><td>Q3'24</td></tr>
    <tr><td>Streaming revenues</td><td>$ 9,825</td></tr>
    <tr><td>Paid memberships at end of period (in thousands)</td><td>282,720</td></tr>
    <tr><td>Paid net membership additions (000's)</td><td>5,070</td></tr>
    </table>"""
    cells = _cells(html)
    assert _cell(cells, "Streaming revenues").scale == MILLION
    members = _cell(cells, "Paid memberships at end of period (in thousands)")
    assert (members.unit, members.scale) == ("count", THOUSAND)
    adds = _cell(cells, "Paid net membership additions (000's)")
    assert (adds.unit, adds.scale) == ("count", THOUSAND)


def test_a_page_headers_scale_holds_over_a_rows_scale_above_it():
    # Costco's 10-Q MD&A (issue 432): every page repeats the Item 2 heading
    # with its scale, and the membership table's "(000s)" row had carried
    # to the gross margin table below it.
    header = (
        "<p>Item 2\u2014Management's Discussion and Analysis of Financial "
        "Condition and Results of Operations (Continued) (dollars in "
        "millions, except per share and warehouse number data)</p>"
    )
    html = f"""
    {header}
    <table>
    <tr><td></td><td>12 Weeks Ended November 21, 2010</td></tr>
    <tr><td>Membership fees</td><td>$ 446</td></tr>
    <tr><td>Total cardholders (000s)</td><td>58,300</td></tr>
    </table>
    <p>24</p>
    {header}
    <p>Membership fees increased 10.2% compared to the first quarter of 2010.</p>
    <p><b>Gross Margin</b></p>
    <table>
    <tr><td></td><td>12 Weeks Ended November 21, 2010</td></tr>
    <tr><td>Gross Margin</td><td>$ 2,066</td></tr>
    </table>"""
    cells = _cells(html)
    assert _cell(cells, "Total cardholders (000s)").scale == THOUSAND
    assert _cell(cells, "Gross Margin").scale == MILLION


def test_an_items_heading_scale_ends_at_the_next_item():
    # Item 7 states millions; Item 8 states none in its heading, and a note
    # table that states no scale keeps the thousands of the table before.
    html = """
    <p>Item 7—Management's Discussion and Analysis (dollars in millions)</p>
    <table>
    <tr><td></td><td>2010</td></tr>
    <tr><td>Net sales</td><td>$ 100</td></tr>
    </table>
    <p>Item 8—Financial Statements and Supplementary Data</p>
    <p>Consolidated Statements of Income</p>
    <p>(in thousands)</p>
    <table>
    <tr><td></td><td>2010</td></tr>
    <tr><td>Revenue</td><td>$ 2,000</td></tr>
    </table>
    <p>Note 5</p>
    <p>Leases</p>
    <table>
    <tr><td></td><td>2010</td></tr>
    <tr><td>Rent expense</td><td>$ 300</td></tr>
    </table>"""
    cells = _cells(html)
    assert _cell(cells, "Net sales").scale == MILLION
    assert _cell(cells, "Revenue").scale == THOUSAND
    assert _cell(cells, "Rent expense").scale == THOUSAND
    # A sentence that opens on an item ends nothing.
    from filings.parsers.doc_tables.html import _is_item_heading

    assert _is_item_heading("Item 7A. Quantitative and Qualitative Disclosures")
    assert not _is_item_heading("Item 1A of our annual report describes the risks.")
    assert not _is_item_heading("Item 1A, Risk Factors, in our Form 10-K.")


def test_scale_phrasings():
    for phrase, scale in [
        ("$ in millions", MILLION),
        ("(In millions, except per share amounts)", MILLION),
        ("in millions, except per share data and percentages", MILLION),
        ("(€ millions)", MILLION),
        ("NT$ billions", Decimal(1_000_000_000)),
        ("US$ millions", MILLION),
        ("(in thousands)", THOUSAND),
        ("(dollars in billions)", Decimal(1_000_000_000)),
    ]:
        html = f"""<p>{phrase}</p><table><tr><td></td><td>2025</td></tr>
        <tr><td>Revenue</td><td>12</td></tr></table>"""
        (cell,) = _cells(html)
        assert cell.scale == scale, phrase


def test_except_clause_names_a_row_scale():
    html = """
    <table>
    <tr><td>(in millions, except per share data and subscribers in thousands)</td>
        <td>Q3 2025</td></tr>
    <tr><td>Revenue</td><td>$ 400</td></tr>
    <tr><td>Paid subscribers</td><td>12,268</td></tr>
    </table>"""
    cells = _cells(html)
    assert _cell(cells, "Revenue").scale == MILLION
    assert _cell(cells, "Paid subscribers").scale == THOUSAND


def test_section_scale_applies_to_its_rows():
    html = """
    <table>
    <tr><td></td><td>16 Weeks Ended August 30, 2026</td></tr>
    <tr><td>NET INCOME</td><td>$ 2,998</td></tr>
    <tr><td>Shares used in calculation (000's):</td></tr>
    <tr><td>Diluted</td><td>444,364</td></tr>
    </table>"""
    diluted = _cell(_cells(html), "Diluted")
    assert (diluted.unit, diluted.scale) == ("count", THOUSAND)
    assert diluted.row_path == "Shares used in calculation (000's)"


# Rule 5: units --------------------------------------------------------------


def test_units_from_cell_row_and_table():
    html = """
    <p>(Figures in millions of euros unless otherwise indicated)</p>
    <table>
    <tr><td></td><td>Q3 2026</td></tr>
    <tr><td>Total net sales</td><td>11,662</td></tr>
    <tr><td>Gross margin (%)</td><td>57.5</td></tr>
    <tr><td>New lithography systems sold (units)</td><td>113</td></tr>
    <tr><td>EPS (basic; in euros)</td><td>12.95</td></tr>
    <tr><td>Trips</td><td>4,061</td></tr>
    <tr><td>Return on equity ratio</td><td>1.8x</td></tr>
    </table>"""
    cells = {c.row_label: c for c in _cells(html)}
    assert (cells["Total net sales"].unit, cells["Total net sales"].currency) == (
        "currency",
        "eur",
    )
    assert cells["Total net sales"].scale == MILLION
    assert cells["Gross margin (%)"].unit == "percent"
    units = cells["New lithography systems sold (units)"]
    assert (units.unit, units.scale) == ("count", 1)
    assert cells["EPS (basic; in euros)"].unit == "per_share"
    assert cells["Trips"].unit == "count"
    assert cells["Return on equity ratio"].unit == "ratio"


def test_count_rows_and_currency_rows_share_a_table():
    html = """
    <table>
    <tr><td>(In millions)</td><td>Q3 2026</td></tr>
    <tr><td>Monthly Active Platform Consumers (MAPCs)</td><td>215</td></tr>
    <tr><td>Gross Bookings</td><td>$ 59,819</td></tr>
    <tr><td>Average revenue per membership</td><td>$ 17.06</td></tr>
    <tr><td>Accounts receivable</td><td>1,200</td></tr>
    <tr><td>Mystery line</td><td>5</td></tr>
    </table>"""
    cells = {c.row_label: c for c in _cells(html)}
    assert cells["Monthly Active Platform Consumers (MAPCs)"].unit == "count"
    assert cells["Gross Bookings"].unit == "currency"
    arm = cells["Average revenue per membership"]
    assert (arm.unit, arm.scale) == ("currency", 1)
    # A $ elsewhere in the table makes the table a currency table.
    assert cells["Accounts receivable"].unit == "currency"
    assert cells["Mystery line"].unit == "currency"


def test_unknown_without_any_currency():
    html = """<table><tr><td></td><td>2025</td></tr>
    <tr><td>Index</td><td>104.2</td></tr></table>"""
    (cell,) = _cells(html)
    assert (cell.unit, cell.currency) == ("unknown", None)


def test_margin_label_in_dollars_is_not_a_percent():
    html = """<table><tr><td>(in millions)</td><td>2025</td></tr>
    <tr><td>Gross margin</td><td>$ 2,272</td></tr></table>"""
    (cell,) = _cells(html)
    assert cell.unit == "currency"


# Rule 6: row labels and paths -----------------------------------------------


def test_row_labels_are_cleaned():
    html = """
    <table>
    <tr><td></td><td>2025</td></tr>
    <tr><td>Net&#160;&#160;income   attributable to   Uber:</td><td>1</td></tr>
    <tr><td>Adjusted EBITDA (1)</td><td>2</td></tr>
    <tr><td>Free cash flow (a)</td><td>3</td></tr>
    <tr><td>Revenue¹</td><td>4</td></tr>
    <tr><td>Earnings per share*:</td><td>5</td></tr>
    <tr><td>Bookings†</td><td>6</td></tr>
    </table>"""
    labels = [(c.row_label, c.footnote) for c in _cells(html)]
    assert labels == [
        ("Net income attributable to Uber", None),
        ("Adjusted EBITDA", "1"),
        ("Free cash flow", "a"),
        ("Revenue", "1"),
        ("Earnings per share", "*"),
        ("Bookings", "†"),
    ]


def test_sections_nest_by_indent():
    html = """
    <table>
    <tr><td></td><td>2025</td></tr>
    <tr><td>Cash flows from operating activities:</td></tr>
    <tr><td style="padding-left:9pt">Net income</td><td>10</td></tr>
    <tr><td style="padding-left:9pt">Changes in assets and liabilities:</td></tr>
    <tr><td style="padding-left:18pt">Inventories</td><td>(4)</td></tr>
    <tr><td style="padding-left:9pt">Other</td><td>1</td></tr>
    <tr><td>Net cash provided by operating activities</td><td>7</td></tr>
    </table>"""
    paths = [(c.row_path, c.row_label) for c in _cells(html)]
    assert paths == [
        ("Cash flows from operating activities", "Net income"),
        (
            "Cash flows from operating activities > Changes in assets and liabilities",
            "Inventories",
        ),
        ("Cash flows from operating activities", "Other"),
        ("", "Net cash provided by operating activities"),
    ]


def test_a_row_back_at_the_section_indent_closes_it():
    cells = _cells(STATEMENT)
    assert _cell(cells, "Other", column=1).row_path == "Operating expenses"
    assert _cell(cells, "Total operating expenses", column=1).row_path == ""


def test_sections_without_indents_close_after_a_total():
    html = """
    <table>
    <tr><td></td><td>2025</td></tr>
    <tr><td>Revenue:</td></tr>
    <tr><td>Products</td><td>$ 10</td></tr>
    <tr><td>Services</td><td>5</td></tr>
    <tr><td>Total revenue</td><td>15</td></tr>
    <tr><td>Net income</td><td>3</td></tr>
    </table>"""
    paths = [(c.row_path, c.row_label) for c in _cells(html)]
    assert paths == [
        ("Revenue", "Products"),
        ("Revenue", "Services"),
        ("Revenue", "Total revenue"),
        ("", "Net income"),
    ]


# Rule 7: determinism and layout tables --------------------------------------


def test_same_bytes_same_cells():
    data = STATEMENT.encode()
    first = document_cells(data, "html")
    second = document_cells(data, "html")
    assert first == second
    keys = [(c.table_index, c.row_index, c.column_index) for c in first]
    assert keys == sorted(keys)


def test_layout_tables_and_images_yield_no_cells():
    html = """
    <table><tr><td>IR Contact: Jane Doe</td><td>press@example.com</td></tr></table>
    <table><tr><td><img src="slide1.jpg"></td></tr></table>
    <table><tr><td></td><td>7</td></tr></table>"""
    assert len(html_grids(html)) == 3
    assert _cells(html) == []
    assert html_grids("<html><body><img src='a.jpg'></body></html>") == []


def test_a_rowspan_run_over_by_a_wider_cell_ends_with_its_rows():
    # The section row's colspan covers the slot the header's rowspan holds;
    # the header must not reappear in the first body row and shift it.
    html = """
    <table>
    <tr><td></td><td rowspan="2">Q3 2026</td><td>Q3 2025</td></tr>
    <tr><td colspan="3">Segment results</td></tr>
    <tr><td>Revenue</td><td>5</td><td>4</td></tr>
    <tr><td>Cost</td><td>3</td><td>2</td></tr>
    </table>"""
    assert html_grids(html)[0].rows[2:] == [["Revenue", "5", "4"], ["Cost", "3", "2"]]
    revenue = [c for c in _cells(html) if c.row_label == "Revenue"]
    assert [(c.value, c.fiscal_label) for c in revenue] == [
        (Decimal(5), "Q3 2026"),
        (Decimal(4), "Q3 2025"),
    ]


def test_a_malformed_length_in_a_style_does_not_stop_the_document():
    html = """
    <table><tr><td></td><td>2025</td></tr>
    <tr><td style="padding-left:-.pt;margin-left:1.5.2pt">Revenue</td><td>7</td></tr>
    <tr><td>Cost</td><td>3</td></tr></table>"""
    assert [c.value for c in _cells(html)] == [Decimal(7), Decimal(3)]


def test_nested_layout_table_yields_the_inner_table():
    html = """
    <table><tr><td>
      <p style="font-weight:bold">Segment results</p>
      <table><tr><td></td><td>2025</td></tr>
      <tr><td>Cloud</td><td>$ 50</td></tr></table>
    </td></tr></table>"""
    (cell,) = _cells(html)
    assert cell.table_title == "Segment results"
    assert cell.value == Decimal(50)


def test_continued_table_keeps_the_title():
    html = """
    <p style="font-weight:bold">STATEMENTS OF CASH FLOWS</p>
    <table><tr><td></td><td>2025</td></tr><tr><td>Net income</td><td>5</td></tr></table>
    <table><tr><td></td><td>2025</td></tr><tr><td>Dividends</td><td>(1)</td></tr></table>
    """
    grids = html_grids(html)
    assert [g.title for g in grids] == ["STATEMENTS OF CASH FLOWS"] * 2


# Year-over-year change columns and headerless tables --------------------------


def test_a_yoy_change_column_carries_the_period_it_ends_on():
    cells = _cells(
        """<table>
        <tr><td></td><td>Change from Q4 2014 to Q4 2015 (YoY)</td>
            <td>Change from Q3 2015 to Q4 2015 (QoQ)</td></tr>
        <tr><td>Aggregate paid clicks</td><td>31%</td><td>17%</td></tr>
        </table>"""
    )
    yoy = _cell(cells, "Aggregate paid clicks", header="YoY")
    assert (yoy.column_kind, yoy.fiscal_label, yoy.period_months) == (
        "yoy",
        "Q4 2015",
        3,
    )
    assert yoy.value == Decimal("31")
    qoq = _cell(cells, "Aggregate paid clicks", header="QoQ")
    assert (qoq.column_kind, qoq.fiscal_label) == ("change", None)


def test_a_percent_change_beside_two_years_is_the_later_years_change():
    # Walmart's income statement: the change column shares its header group
    # with exactly two dated columns a year apart.
    cells = _cells(
        """<table>
        <tr><td></td><td colspan="3">Three Months Ended</td>
            <td colspan="3">Fiscal Year Ended</td></tr>
        <tr><td></td><td colspan="3">January 31,</td>
            <td colspan="3">January 31,</td></tr>
        <tr><td>(Amounts in millions)</td><td>2026</td><td>2025</td>
            <td>Percent Change</td><td>2026</td><td>2025</td>
            <td>Percent Change</td></tr>
        <tr><td>Total revenues</td><td>190,656</td><td>180,554</td><td>5.6%</td>
            <td>713,163</td><td>680,985</td><td>4.7%</td></tr>
        </table>"""
    )
    quarter = _cell(cells, "Total revenues", column=3)
    assert (quarter.column_kind, quarter.period_end, quarter.period_months) == (
        "yoy",
        date(2026, 1, 31),
        3,
    )
    assert quarter.value == Decimal("5.6")
    year = _cell(cells, "Total revenues", column=6)
    assert (year.column_kind, year.period_end, year.period_months) == (
        "yoy",
        date(2026, 1, 31),
        12,
    )


def test_a_change_column_with_no_header_group_compares_the_tables_two_years():
    # S&P Global's first-quarter tables: no group above the change column.
    cells = _cells(
        """<table>
        <tr><td></td><td>March 31, 2026</td><td>March 31, 2025</td>
            <td>% Change</td></tr>
        <tr><td>Revenue</td><td>$3,777</td><td>$3,491</td><td>8%</td></tr>
        </table>"""
    )
    change = _cell(cells, "Revenue", column=3)
    assert (change.column_kind, change.period_end) == ("yoy", date(2026, 3, 31))
    assert change.value == Decimal("8")


def test_a_change_between_two_years_is_the_change_to_the_year_on_its_left():
    # Apple's 10-Ks: "2014 | Change | 2013 | Change | 2012", each change set
    # between the two years it compares, the later on its left (parser 45).
    cells = _cells(
        """<table>
        <tr><td></td><td>2026</td><td>Change</td><td>2025</td>
            <td>Change</td><td>2024</td></tr>
        <tr><td>Net sales</td><td>416</td><td>6%</td><td>391</td>
            <td>2%</td><td>383</td></tr>
        <tr><td>Units sold</td><td>12</td><td>(1)</td><td>13</td>
            <td>1</td><td>12</td></tr>
        </table>"""
    )
    late = _cell(cells, "Net sales", column=2)
    assert (late.column_kind, late.fiscal_label, late.value) == (
        "yoy",
        "FY 2026",
        Decimal("6"),
    )
    early = _cell(cells, "Net sales", column=4)
    assert (early.column_kind, early.fiscal_label) == ("yoy", "FY 2025")
    # A change that prints no percent sign is no growth rate.
    assert _cell(cells, "Units sold", column=2).column_kind == "change"


def test_an_inc_dec_column_is_a_plain_change():
    """Microsoft's fiscal 2004 10-Qs and releases head their segment tables
    "Three Months Ended March 31 | 2003 | 2004 | Percentage Inc./(Dec.)",
    some with "Percentage" over "Inc./ (Dec.)" (issue 662)."""
    for header in (
        "<td>Percentage Inc./(Dec.)</td>",
        "<td>Percentage<br/>Inc./ (Dec.)</td>",
    ):
        cells = _cells(
            f"""<table>
            <tr><td></td><td colspan="3">Three Months Ended March 31</td></tr>
            <tr><td>(In millions, except percentages)</td><td>2003</td>
                <td>2004</td>{header}</tr>
            <tr><td>Revenue</td><td>$2,543</td><td>$2,840</td><td>12%</td></tr>
            </table>"""
        )
        change = _cell(cells, "Revenue", column=3)
        assert (change.column_kind, change.period_end, change.period_months) == (
            "yoy",
            date(2004, 3, 31),
            3,
        )
    cells = _cells(
        """<table>
        <tr><td></td><td>Three Months Ended March 31</td>
            <td>Three Months Ended March 31</td><td>Three Months Ended March 31</td></tr>
        <tr><td></td><td></td><td></td><td>Percentage</td></tr>
        <tr><td>(In millions, except percentages)</td><td>2003</td><td>2004</td>
            <td>Inc./ (Dec.)</td></tr>
        <tr><td>Revenue</td><td>$2,543</td><td>$2,840</td><td>12%</td></tr>
        </table>"""
    )
    change = _cell(cells, "Revenue", column=3)
    assert (change.column_kind, change.period_end) == ("yoy", date(2004, 3, 31))


def test_a_change_after_each_later_year_is_that_years_change():
    """Microsoft's fiscal 2004 10-K: "2002 | 2003 | Percentage inc./ (dec.) |
    2004 | Percentage inc./ (dec.)", each change after the later of its two
    years (issue 662)."""
    cells = _cells(
        """<table>
        <tr><td>(In millions, except percentages)</td><td>2002</td><td>2003</td>
            <td>Percentage inc./ (dec.)</td><td>2004</td>
            <td>Percentage inc./ (dec.)</td></tr>
        <tr><td>Revenue</td><td>$9,360</td><td>$10,394</td><td>11%</td>
            <td>$11,546</td><td>11%</td></tr>
        </table>"""
    )
    assert [
        (c.column_kind, c.fiscal_label, c.value)
        for c in cells
        if c.column_index in (3, 5)
    ] == [("yoy", "FY 2003", Decimal("11")), ("yoy", "FY 2004", Decimal("11"))]


def test_two_changes_under_one_pair_of_years_are_each_years_own():
    """Walmart's fiscal 2010 10-Qs: "2009 | Percent of Total | Percent Change
    | 2008 | Percent of Total | Percent Change" under "Three Months Ended
    October 31,", where the second change is 2008's over 2007."""
    cells = _cells(
        """<table>
        <tr><td></td><td colspan="6">Three Months Ended October 31,</td></tr>
        <tr><td>(Amounts in millions)</td><td>2009</td><td>Percent of Total</td>
            <td>Percent Change</td><td>2008</td><td>Percent of Total</td>
            <td>Percent Change</td></tr>
        <tr><td>Walmart U.S.</td><td>$4,525</td><td>80.9%</td><td>6.9%</td>
            <td>$4,232</td><td>80.0%</td><td>7.3%</td></tr>
        </table>"""
    )
    assert [
        (c.column_kind, c.period_end, c.value)
        for c in cells
        if c.column_index in (3, 6)
    ] == [
        ("yoy", date(2009, 10, 31), Decimal("6.9")),
        ("change", None, Decimal("7.3")),
    ]


def test_a_year_over_year_change_under_a_title_naming_the_year_is_its_change():
    """TSMC's fourth-quarter releases of 2005 to 2007 print "TSMC’s 2005
    results :" over "2005 | Amount*", "2004 | Amount" and "YoY | Inc.
    (Dec.)%"; the quarter's table of the same release prints bare years
    nowhere."""
    html = """<p><b>TSMC’s 2005 results :</b></p><table>
    <tr><td></td><td>2005</td><td>2004</td><td>YoY</td></tr>
    <tr><td></td><td>Amount*</td><td>Amount</td><td>Inc. (Dec.)%</td></tr>
    <tr><td>Net sales</td><td>264,588</td><td>255,992</td><td>3.4</td></tr>
    </table>
    <p><b>TSMC’s 2005 fourth quarter results :</b></p><table>
    <tr><td></td><td>2005</td><td>2004</td><td>YoY</td></tr>
    <tr><td></td><td>Amount*</td><td>Amount</td><td>Inc. (Dec.)%</td></tr>
    <tr><td>Net sales</td><td>81,161</td><td>63,875</td><td>27.1</td></tr>
    </table>"""
    year, quarter = [c for c in _cells(html) if c.column_index == 3]
    assert (year.column_kind, year.fiscal_label, year.value) == (
        "yoy",
        "FY 2005",
        Decimal("3.4"),
    )
    assert quarter.column_kind == "change"


def test_a_share_of_sales_column_takes_the_period_of_the_amounts_before_it():
    """TSMC's 2002-2005 management reports print each line's share of sales
    beside the quarter's amounts: "Q4 2004 | NTD", "% of | Sales", "Q4 2003
    | NTD" under "Year over Year Comparison"."""
    cells = _cells(
        """<table>
        <tr><td></td><td colspan="5">Year over Year Comparison</td></tr>
        <tr><td></td><td>Q4 2004</td><td>Q4 2004</td><td>% of</td><td>Q4 2003</td>
            <td>YoY</td></tr>
        <tr><td></td><td>USD</td><td>NTD</td><td>Sales</td><td>NTD</td>
            <td>Inc.(Dec.) %</td></tr>
        <tr><td>Net Sales</td><td>1,936</td><td>63,875</td><td>100.0</td>
            <td>57,780</td><td>10.5</td></tr>
        <tr><td>Gross Profit</td><td>823</td><td>27,153</td><td>42.5</td>
            <td>22,707</td><td>19.6</td></tr>
        </table>"""
    )
    share = _cell(cells, "Gross Profit", column=3)
    assert (share.column_kind, share.fiscal_label, share.period_months) == (
        "other",
        "Q4 2004",
        3,
    )
    assert (share.unit, share.value) == ("percent", Decimal("42.5"))


def test_a_change_between_years_in_the_wrong_order_stays_a_change():
    cells = _cells(
        """<table>
        <tr><td></td><td>2024</td><td>Change</td><td>2025</td>
            <td>Change</td><td>2027</td></tr>
        <tr><td>Net sales</td><td>383</td><td>2%</td><td>391</td>
            <td>6%</td><td>416</td></tr>
        </table>"""
    )
    assert {c.column_kind for c in cells if c.column_index in (2, 4)} == {"change"}


def test_a_change_that_names_its_two_years_is_the_later_years_change():
    # S&P Global's 10-K segment tables ("% Change | ’25 vs ’24"), Uber's
    # earlier-first order ("2017 vs. 2018 % Change") and SoFi's 10-Q blocks
    # of three and six months ("2021 vs 2020 % Change" after each pair).
    cells = _cells(
        """<table>
        <tr><td></td><td colspan="3">Years ended December 31,</td>
            <td colspan="2">% Change</td></tr>
        <tr><td>(in millions)</td><td>2025</td><td>2024</td><td>2023</td>
            <td>’25 vs ’24</td><td>’24 vs ’23</td></tr>
        <tr><td>Revenue</td><td>$4,800</td><td>$4,400</td><td>$3,300</td>
            <td>9%</td><td>33%</td></tr>
        </table>"""
    )
    late = _cell(cells, "Revenue", column=4)
    assert (late.column_kind, late.period_end, late.period_months) == (
        "yoy",
        date(2025, 12, 31),
        12,
    )
    assert late.value == Decimal("9")
    assert _cell(cells, "Revenue", column=5).period_end == date(2024, 12, 31)

    cells = _cells(
        """<table>
        <tr><td></td><td colspan="2">Three Months Ended June 30,</td><td></td>
            <td colspan="2">Six Months Ended June 30,</td><td></td></tr>
        <tr><td></td><td>2021</td><td>2020</td><td>2021 vs 2020 % Change</td>
            <td>2021</td><td>2020</td><td>2021 vs 2020 % Change</td></tr>
        <tr><td>Total net revenue</td><td>$231</td><td>$165</td><td>40%</td>
            <td>$446</td><td>$322</td><td>39%</td></tr>
        </table>"""
    )
    quarter = _cell(cells, "Total net revenue", column=3)
    assert (quarter.column_kind, quarter.period_end, quarter.period_months) == (
        "yoy",
        date(2021, 6, 30),
        3,
    )
    half = _cell(cells, "Total net revenue", column=6)
    assert (half.column_kind, half.period_months) == ("yoy", 6)

    cells = _cells(
        """<table>
        <tr><td></td><td colspan="3">Year Ended December 31,</td><td></td><td></td></tr>
        <tr><td></td><td>2017</td><td>2018</td><td>2019</td>
            <td>2017 vs. 2018 % Change</td><td>2018 vs. 2019 % Change</td></tr>
        <tr><td>Revenue</td><td>$7,932</td><td>$11,270</td><td>$14,147</td>
            <td>42%</td><td>26%</td></tr>
        </table>"""
    )
    assert _cell(cells, "Revenue", column=5).period_end == date(2019, 12, 31)


def test_a_change_from_one_year_to_the_next_is_the_later_years_change():
    """Uber's 10-K MD&A heads its segment tables "2023 to 2024 % Change"
    (FY2019-FY2025 10-Ks, issue 692)."""
    cells = _cells(
        """<table>
        <tr><td></td><td colspan="2">Year Ended December 31,</td>
            <td>2023 to 2024 % Change</td></tr>
        <tr><td>(In millions, except percentages)</td><td>2023</td><td>2024</td>
            <td></td></tr>
        <tr><td>Freight</td><td>$5,245</td><td>$5,141</td><td>(2)%</td></tr>
        </table>"""
    )
    change = _cell(cells, "Freight", column=3)
    assert (change.column_kind, change.period_end, change.period_months) == (
        "yoy",
        date(2024, 12, 31),
        12,
    )
    assert change.value == Decimal("-2")


def test_a_header_row_short_of_its_figures_is_placed_over_them():
    """Uber's FY2020 10-K prints the row of "Year Ended December 31," and the
    two changes six columns short of the figures, the changes spanning the
    row of years too: "2018 to 2019 % Change" sat over 2020's figures and
    the second change had no header (issue 692)."""
    empty = '<td colspan="3"></td>'
    html = f"""<table>
    <tr>{empty * 6}<td colspan="15">Year Ended December 31,</td>{empty}
        <td colspan="3" rowspan="2">2018 to 2019 % Change</td>{empty}
        <td colspan="3" rowspan="2">2019 to 2020 % Change</td></tr>
    <tr><td colspan="3">(In millions, except percentages)</td>{empty * 7}
        <td colspan="3">2018</td>{empty}<td colspan="3">2019</td>{empty}
        <td colspan="3">2020</td>{empty}{empty}</tr>
    <tr><td colspan="3">Revenue</td>{empty * 7}
        <td>$</td><td colspan="2">10,433</td>{empty}
        <td>$</td><td colspan="2">13,000</td>{empty}
        <td>$</td><td colspan="2">11,139</td>{empty}
        <td colspan="2">25</td><td>%</td>{empty}
        <td colspan="2">(14)</td><td>%</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Revenue"]
    assert [(c.column_kind, c.period_end, c.value) for c in cells] == [
        ("period", date(2018, 12, 31), Decimal("10433")),
        ("period", date(2019, 12, 31), Decimal("13000")),
        ("period", date(2020, 12, 31), Decimal("11139")),
        ("yoy", date(2019, 12, 31), Decimal("25")),
        ("yoy", date(2020, 12, 31), Decimal("-14")),
    ]


def test_a_short_header_row_stays_where_moving_it_takes_its_span_off_a_year():
    """Mastercard's first-quarter 2023 10-Q prints its net revenue table's
    span row short too, but its span already sits over both years: moved,
    it would leave 2023, so the table stays as placed."""
    empty = '<td colspan="3"></td>'
    html = f"""<table>
    <tr>{empty * 2}<td colspan="9">Three Months Ended March 31,</td>
        <td colspan="3" rowspan="2">Increase/(Decrease)</td></tr>
    <tr>{empty * 2}<td colspan="3">2023</td>{empty}<td colspan="3">2022</td>
        {empty}{empty}</tr>
    <tr><td colspan="3">Payment network</td>{empty}<td>$</td><td>3,650</td>
        <td></td>{empty}<td>$</td><td>3,399</td><td></td>{empty}{empty}
        <td colspan="3">7%</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Payment network"]
    assert [c.period_end for c in cells[:2]] == [date(2023, 3, 31), date(2022, 3, 31)]


def test_a_dollar_or_other_basis_change_naming_two_years_stays_a_change():
    cells = _cells(
        """<table>
        <tr><td></td><td>Fiscal Year | 2026</td><td>Fiscal Year | 2025</td>
            <td>2026 vs. 2025 | $ Change</td><td>2026 vs. 2025 | % Change</td>
            <td>2026 vs. 2025 | Constant Currency Change</td></tr>
        <tr><td>Net revenue</td><td>$40,000</td><td>$36,000</td><td>4,000</td>
            <td>11%</td><td>12%</td></tr>
        </table>"""
    )
    assert _cell(cells, "Net revenue", column=3).column_kind == "change"
    assert _cell(cells, "Net revenue", column=4).column_kind == "yoy"
    assert _cell(cells, "Net revenue", column=5).column_kind == "change"


def test_a_short_year_over_year_column_is_dated_like_year_year_change():
    # NVIDIA's 10-Q summaries: "Q3 FY18 | Q2 FY18 | Q3 FY17 | Q/Q | Y/Y" as
    # dates; Apple's constant currency table prints "Y/Y | (Non-GAAP)" after
    # the constant currency figure, which is no reported growth (parser 45).
    cells = _cells(
        """<table>
        <tr><td></td><td>October 29, 2017</td><td>July 30, 2017</td>
            <td>October 30, 2016</td><td>Q/Q</td><td>Y/Y</td>
            <td>Y/Y | (Non-GAAP)</td></tr>
        <tr><td></td><td>Three Months Ended</td><td>Three Months Ended</td>
            <td>Three Months Ended</td><td></td><td></td><td></td></tr>
        <tr><td>Revenue</td><td>$2,636</td><td>$2,230</td><td>$2,004</td>
            <td>18%</td><td>32%</td><td>31%</td></tr>
        </table>"""
    )
    yoy = _cell(cells, "Revenue", column=5)
    assert (yoy.column_kind, yoy.period_end, yoy.period_months) == (
        "yoy",
        date(2017, 10, 29),
        3,
    )
    assert _cell(cells, "Revenue", column=4).column_kind == "change"
    assert _cell(cells, "Revenue", column=6).column_kind == "change"


def test_a_scale_line_under_every_column_is_no_change_columns_own_words():
    # Meta's 10-Q MD&A: "(in millions, except percentages)" under every
    # column, "% change" included. NVIDIA's "Change | (in millions)" holds
    # dollar changes, which stay a change (parser 45).
    cells = _cells(
        """<table>
        <tr><td></td><td colspan="3">Three Months Ended June 30,</td></tr>
        <tr><td></td><td>2022</td><td>2021</td><td>% change</td></tr>
        <tr><td></td><td colspan="3">(in millions, except percentages)</td></tr>
        <tr><td>Reality Labs</td><td>452</td><td>305</td><td>48%</td></tr>
        </table>"""
    )
    growth = _cell(cells, "Reality Labs", column=3)
    assert (growth.column_kind, growth.period_end, growth.period_months) == (
        "yoy",
        date(2022, 6, 30),
        3,
    )
    cells = _cells(
        """<table>
        <tr><td></td><td colspan="3">Three Months Ended</td></tr>
        <tr><td></td><td>April 30, 2006</td><td>May 1, 2005</td><td>Change</td></tr>
        <tr><td></td><td colspan="3">(in millions)</td></tr>
        <tr><td>Salaries and benefits</td><td>$86.0</td><td>$66.9</td>
            <td>$19.1</td></tr>
        <tr><td>Revenue</td><td>$682.2</td><td>$583.8</td><td>17%</td></tr>
        </table>"""
    )
    assert _cell(cells, "Salaries and benefits", column=3).column_kind == "change"
    assert _cell(cells, "Revenue", column=3).column_kind == "yoy"


def test_a_change_from_prior_period_is_over_the_year_only_against_a_year_back():
    # Alphabet's releases: revenues by geography against the quarter a year
    # back, then against the quarter before, each "% Change from Prior
    # Period | As Reported" (parser 45).
    table = """<table>
        <tr><td></td><td>Quarter Ended | {early}</td>
            <td>Quarter Ended | September 30, 2026</td>
            <td>Quarter Ended September 30, 2026 | % Change from Prior Period
                | As Reported</td>
            <td>Quarter Ended September 30, 2026 | % Change from Prior Period
                | Less FX Effect</td></tr>
        <tr><td>United States</td><td>$48,758</td><td>$67,681</td>
            <td>39%</td><td>0%</td></tr>
        </table>"""
    cells = _cells(table.format(early="September 30, 2025"))
    yoy = _cell(cells, "United States", column=3)
    assert (yoy.column_kind, yoy.period_end, yoy.period_months) == (
        "yoy",
        date(2026, 9, 30),
        3,
    )
    assert _cell(cells, "United States", column=4).column_kind == "change"
    cells = _cells(table.format(early="June 30, 2026"))
    assert _cell(cells, "United States", column=3).column_kind == "change"


def test_a_day_alone_in_the_label_cell_joins_the_header_it_sits_in():
    # Alphabet's 10-Q Executive Overview from Q1 2022 (parser 45).
    cells = _cells(
        """<table>
        <tr><td></td><td>Three Months Ended</td><td>Three Months Ended</td>
            <td></td><td></td></tr>
        <tr><td>March 31,</td><td></td><td></td><td></td><td></td></tr>
        <tr><td></td><td>2022</td><td>2023</td><td>$ Change</td><td>% Change</td></tr>
        <tr><td>Operating expenses</td><td>$18,318</td><td>$21,760</td>
            <td>$3,442</td><td>19%</td></tr>
        </table>"""
    )
    quarter = _cell(cells, "Operating expenses", column=2)
    assert (quarter.period_end, quarter.period_months, quarter.fiscal_label) == (
        date(2023, 3, 31),
        3,
        None,
    )
    growth = _cell(cells, "Operating expenses", column=4)
    assert (growth.column_kind, growth.period_end) == ("yoy", date(2023, 3, 31))


def test_a_change_with_a_year_alone_is_that_years_change():
    # Mastercard's 10-Ks: "2013 | 2012 | 2011 | Percent Increase (Decrease)
    # | 2013 | 2012" (parser 45). A dollar change beside it stays a change.
    cells = _cells(
        """<table>
        <tr><td></td><td colspan="3">For the Years Ended December 31,</td>
            <td colspan="2">Dollar Increase (Decrease)</td>
            <td colspan="2">Percent Increase (Decrease)</td></tr>
        <tr><td>(in millions, except percentages)</td><td>2013</td><td>2012</td>
            <td>2011</td><td>2013</td><td>2012</td><td>2013</td><td>2012</td></tr>
        <tr><td>Net revenue</td><td>$8,346</td><td>$7,391</td><td>$6,714</td>
            <td>$955</td><td>$677</td><td>12.9%</td><td>10.1%</td></tr>
        </table>"""
    )
    late = _cell(cells, "Net revenue", column=6)
    assert (late.column_kind, late.period_end, late.period_months) == (
        "yoy",
        date(2013, 12, 31),
        12,
    )
    assert _cell(cells, "Net revenue", column=7).period_end == date(2012, 12, 31)
    assert _cell(cells, "Net revenue", column=4).column_kind == "change"
    # The year a change names must have its year before in the table.
    cells = _cells(
        """<table>
        <tr><td></td><td>2013</td><td>Percent Increase (Decrease) | 2013</td></tr>
        <tr><td>Net revenue</td><td>$8,346</td><td>12.9%</td></tr>
        </table>"""
    )
    assert _cell(cells, "Net revenue", column=2).column_kind == "change"


def test_a_change_column_not_beside_two_years_stays_a_change():
    cells = _cells(
        """<table>
        <tr><td></td><td colspan="3">Three Months Ended</td></tr>
        <tr><td></td><td>June 30, 2026</td><td>March 31, 2026</td>
            <td>Change</td></tr>
        <tr><td>Revenue</td><td>100</td><td>90</td><td>11%</td></tr>
        </table>"""
    )
    change = _cell(cells, "Revenue", column=3)
    assert (change.column_kind, change.period_end) == ("change", None)


def test_a_table_without_header_takes_its_period_from_the_lead_in():
    html = """<p>The following table presents changes in paid clicks and
    cost-per-click (expressed as a percentage) from the three months ended
    March 31, 2022 to the three months ended March 31, 2023:</p>
    <table>
    <tr><td>Paid clicks change</td><td>8%</td></tr>
    <tr><td>Cost-per-click change</td><td>(7)%</td></tr>
    </table>"""
    cells = _cells(html)
    clicks = _cell(cells, "Paid clicks change")
    assert (clicks.column_kind, clicks.period_end, clicks.period_months) == (
        "period",
        date(2023, 3, 31),
        3,
    )
    assert _cell(cells, "Cost-per-click change").value == Decimal("-7")


def test_a_lead_in_may_leave_out_the_article():
    html = """<p>... expressed as a percentage, from three months ended March 31,
    2024 to three months ended March 31, 2025:</p>
    <table><tr><td>Google Search &amp; other</td><td></td></tr>
    <tr><td>Paid clicks change</td><td>2%</td></tr></table>"""
    clicks = _cell(_cells(html), "Paid clicks change")
    assert (clicks.period_end, clicks.period_months) == (date(2025, 3, 31), 3)
    assert clicks.row_path == "Google Search & other"


def test_a_lead_in_naming_two_years_dates_the_later_fiscal_year():
    """Alphabet's 10-Ks from fiscal 2022: "... from 2021 to 2022:"."""
    html = """<p>The following table presents changes in paid clicks and
    cost-per-click (expressed as a percentage) from 2021 to 2022:</p>
    <p>(in millions)</p>
    <table><tr><td>Paid clicks change</td><td>10%</td></tr>
    <tr><td>Cost-per-click change</td><td>(1)%</td></tr></table>"""
    clicks = _cell(_cells(html), "Paid clicks change")
    assert (clicks.column_kind, clicks.fiscal_label, clicks.period_months) == (
        "period",
        "FY 2022",
        12,
    )


def test_a_lead_in_naming_years_apart_dates_nothing():
    html = """<p>The following table presents changes from 2019 to 2022:</p>
    <table><tr><td>Paid clicks change</td><td>10%</td></tr></table>"""
    clicks = _cell(_cells(html), "Paid clicks change")
    assert clicks.fiscal_label is None and clicks.column_kind == "other"


def test_a_title_naming_two_years_dates_columns_headed_by_a_year():
    """S&P Global's releases to 2007 head columns "Three Months | 2007" under
    the title "Periods ended March 31, 2007 and 2006"."""
    html = """<p>Statements of Income</p><p>Periods ended March 31, 2007 and 2006</p>
    <p>(in thousands)</p>
    <table><tr><td></td><td colspan=2>Three Months</td><td></td></tr>
    <tr><td></td><td>2007</td><td>2006</td><td>% Change</td></tr>
    <tr><td>Revenue</td><td>$1,327,544</td><td>$1,201,023</td><td>10.5</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Revenue"]
    assert [(c.period_end, c.period_months) for c in cells[:2]] == [
        (date(2007, 3, 31), 3),
        (date(2006, 3, 31), 3),
    ]
    # The header is stored as printed.
    assert cells[0].column_header == "Three Months | 2007"
    # The change after the two years is the year over year to 2007.
    assert (cells[2].column_kind, cells[2].period_end) == ("yoy", date(2007, 3, 31))


def test_a_member_column_under_a_dated_title_is_not_the_line():
    """S&P Global's "Revenue by Type" heads each column with a type: a split
    of revenue, never revenue itself. Its columns are dated, as the kind
    ``other`` that only a mapping naming the column reads (D10, issue 342)."""
    html = """<p>Revenue by Type</p><p>Periods ended June 30, 2016 and 2015</p>
    <table><tr><td></td><td>Subscription</td><td>Subscription</td></tr>
    <tr><td></td><td>2016</td><td>2015</td></tr>
    <tr><td></td><td>Three Months</td><td>Three Months</td></tr>
    <tr><td>Revenue</td><td>904</td><td>850</td></tr></table>"""
    cells = [c for c in _cells(html) if c.row_label == "Revenue"]
    assert [(c.column_kind, c.period_end, c.period_months) for c in cells] == [
        ("other", date(2016, 6, 30), 3),
        ("other", date(2015, 6, 30), 3),
    ]


def test_a_measure_between_span_and_year_takes_the_documents_day():
    """S&P Global's adjusted EPS tables head "2026 | Diluted EPS | Three
    Months" under a title that names no day: the day of the document's
    dated titles dates them, as the kind ``other``."""
    html = """<p>Condensed Consolidated Statements of Income</p>
    <p>Three and six months ended June 30, 2026 and 2025</p>
    <table><tr><td></td><td>2026</td><td>2025</td></tr>
    <tr><td></td><td>Three Months</td><td>Three Months</td></tr>
    <tr><td>Revenue</td><td>3,900</td><td>3,600</td></tr></table>
    <p>Adjusted Net Income attributable to SPGI and Diluted EPS</p>
    <table><tr><td></td><td>2026</td><td>2025</td></tr>
    <tr><td></td><td>Diluted EPS</td><td>Diluted EPS</td></tr>
    <tr><td></td><td>Three Months</td><td>Three Months</td></tr>
    <tr><td>Adjusted</td><td>$4.43</td><td>$4.10</td></tr></table>"""
    cells = [
        c for c in document_cells(html.encode(), "html") if c.row_label == "Adjusted"
    ]
    assert [(c.column_kind, c.period_end, c.period_months) for c in cells] == [
        ("other", date(2026, 6, 30), 3),
        ("other", date(2025, 6, 30), 3),
    ]


@pytest.mark.parametrize(
    "header",
    [
        "commentary: | Three Months Ended September | 30, | 2022",
        "restructuring program | Three Months Ended | 2020",
        "2026 | Senior Notes | due 2030",
        "Six Months Ended | (a) | 2017",
    ],
)
def test_a_lead_in_or_a_maturity_beside_a_year_is_no_measure(header):
    """Moody's 10-Qs run a lead-in's last words into the header, and its
    debt tables print maturities: neither names a measure the year is
    the period of."""
    assert _measure_period(header, "December 31", 3) is None


def test_a_span_in_the_label_cell_heads_the_blank_columns_after_it():
    html = """<p>Condensed Consolidated Statements of Income</p>
    <p>Three and six months ended June 30, 2016 and 2015 (dollars in millions)</p>
    <table><tr><td>(unaudited) Three Months</td><td></td><td></td>
    <td colspan=2>Six Months</td></tr>
    <tr><td></td><td>2016</td><td>2015</td><td>2016</td><td>2015</td></tr>
    <tr><td>Revenue</td><td>$1,482</td><td>$1,342</td><td>$2,823</td><td>$2,615</td></tr>
    </table>"""
    revenue = [c for c in _cells(html) if c.row_label == "Revenue"]
    assert [(c.period_end, c.period_months) for c in revenue] == [
        (date(2016, 6, 30), 3),
        (date(2015, 6, 30), 3),
        (date(2016, 6, 30), 6),
        (date(2015, 6, 30), 6),
    ]


def test_a_bare_year_under_a_dated_title_is_not_a_fiscal_year():
    html = """<p>Operating Results</p>
    <p>Three months ended March 31, 2017 and 2016 (dollars in millions)</p>
    <table><tr><td>(unaudited)</td><td>Revenue</td><td>Revenue</td></tr>
    <tr><td></td><td>2017</td><td>2016</td></tr>
    <tr><td>Total revenue</td><td>$1,341</td><td>$1,200</td></tr></table>"""
    for c in _cells(html):
        assert c.period_months is None and c.fiscal_label is None


def test_bare_dates_under_a_quarterly_title_are_quarters():
    html = """
    <p style="font-weight:bold">Quarterly Summary Ratios and other data</p>
    <table>
    <tr><td></td><td>Jun 30,</td><td>Sep 29,</td><td>Three Months Ended</td></tr>
    <tr><td></td><td>2024</td><td>2024</td><td>Dec 31, 2024</td></tr>
    <tr><td>Net bookings</td><td>5,567</td><td>2,633</td><td>7,088</td></tr>
    </table>"""
    cells = _cells(html)
    assert [(c.period_end, c.period_months) for c in cells] == [
        (date(2024, 6, 30), 3),
        (date(2024, 9, 29), 3),
        (date(2024, 12, 31), 3),
    ]
    # Without the title, a bare date says no span.
    plain = _cells(html.replace("Quarterly Summary", "Summary"))
    assert plain[0].period_months is None


def test_fiscal_quarters_spans_and_percentage_of_revenue_columns():
    html = """
    <table>
    <tr><td></td><td>Fiscal Quarter Ended</td><td>Two Fiscal Quarters Ended</td>
        <td>Fiscal Quarter Ended</td></tr>
    <tr><td></td><td>April 29, 2012</td><td>April 29, 2012</td>
        <td>April 29, 2012</td></tr>
    <tr><td></td><td>(In millions)</td><td>(In millions)</td>
        <td>(As a percentage of net revenue)</td></tr>
    <tr><td>Total operating expenses</td><td>141</td><td>279</td><td>26</td></tr>
    </table>"""
    quarter, half, share = _cells(html)
    assert (quarter.period_months, half.period_months) == (3, 6)
    assert quarter.unit != "percent" and share.unit == "percent"


def test_a_footnote_mark_is_not_a_scale():
    from filings.parsers.doc_tables.cells import scale_in

    assert scale_in("30,000 (b)") is None and scale_in("Note (m)") is None
    assert scale_in("Revenue (B)") == Decimal(1_000_000_000)
    assert scale_in("($m)") == MILLION and scale_in("(in thousands)") == THOUSAND


def test_a_scale_row_under_the_dates_scales_the_table():
    html = """
    <p>ASML - Summary U.S. GAAP Consolidated Statements of Operations</p>
    <table>
    <tr><td></td><td>Three months ended,</td><td>Three months ended,</td></tr>
    <tr><td></td><td>March 27, 2005</td><td>April 2, 2006</td></tr>
    <tr><td>(Amounts in thousands EUR except per share data)</td><td></td><td></td></tr>
    <tr><td>Net income</td><td>100,262</td><td>80,034</td></tr>
    </table>"""
    first, second = _cells(html)
    assert (first.scale, second.value) == (THOUSAND, Decimal("80034"))


def test_a_change_row_is_the_line_above_its_change():
    html = """
    <table>
    <tr><td></td><td>Q3'25</td></tr>
    <tr><td>Revenues</td><td>$ 11,510</td></tr>
    <tr><td>Y/Y % Growth</td><td>17.2%</td></tr>
    <tr><td>F/X Neutral Y/Y % Growth</td><td>17.0%</td></tr>
    <tr><td>Operating income</td><td>$ 3,248</td></tr>
    <tr><td>Paid memberships</td><td>301.6</td></tr>
    <tr><td>Y/Y % Growth</td><td>15.9%</td></tr>
    </table>"""
    cells = _cells(html)
    growth = [(c.row_label, c.row_path) for c in cells if "Growth" in c.row_label]
    assert growth == [
        ("Y/Y % Growth", "Revenues"),
        ("F/X Neutral Y/Y % Growth", "Revenues"),
        ("Y/Y % Growth", "Paid memberships"),
    ]
    assert _cell(cells, "Operating income").row_path == ""


def test_a_change_row_qualifies_only_its_own_section_s_lines():
    html = """
    <table>
    <tr><td></td><td>Q3'25</td></tr>
    <tr><td>Revenues</td><td>$ 11,510</td></tr>
    <tr><td><b>Memberships</b></td><td></td></tr>
    <tr><td>Y/Y % Growth</td><td>15.9%</td></tr>
    <tr><td>FX-neutral Y/Y growth</td><td>17.0%</td></tr>
    </table>"""
    paths = [(c.row_label, c.row_path) for c in _cells(html) if "rowth" in c.row_label]
    # Under a new section with no line of its own, no line is borrowed.
    assert paths[0] == ("Y/Y % Growth", "Memberships")
    assert paths[1][0] == "FX-neutral Y/Y growth"


def test_an_unbracketed_scale_line_above_the_figures_scales_the_table():
    # Moody's 2008 releases print the scale as the table's first line.
    html = """
    <p>Consolidated Statements of Operations (Unaudited)</p>
    <table>
    <tr><td></td><td>Three Months Ended June 30, 2008</td></tr>
    <tr><td>Amounts in millions, except per share amounts</td><td></td></tr>
    <tr><td>Revenue</td><td>$487.6</td></tr>
    <tr><td>Net income</td><td>$135.2</td></tr>
    <tr><td>Diluted earnings per share</td><td>$0.55</td></tr>
    </table>"""
    cells = _cells(html)
    revenue = _cell(cells, "Revenue")
    assert (revenue.unit, revenue.scale, revenue.row_path) == ("currency", MILLION, "")
    assert _cell(cells, "Net income").scale == MILLION
    eps = _cell(cells, "Diluted earnings per share")
    assert (eps.unit, eps.scale) == ("per_share", 1)


def test_a_name_in_the_corner_cell_joins_the_title():
    """Two segment tables under one heading, each named only in its corner
    ("U.S." beside a logo); one with no corner keeps the heading alone."""
    html = """
    <p style="font-weight:bold">Segment results</p>
    <table><tr><td>U.S.</td><td>Q1 FY20</td><td>Q1 FY19</td></tr>
    <tr><td>Comp sales</td><td>3.4%</td><td>2.1%</td></tr></table>
    <p>Footnote</p>
    <table><tr><td></td><td>Q1 FY20</td><td>Q1 FY19</td></tr>
    <tr><td>Comp sales</td><td>0.3%</td><td>3.8%</td></tr></table>"""
    titles = {c.table_title for c in _cells(html) if c.value == Decimal("3.4")}
    assert titles == {"Segment results > U.S."}
    titles = {c.table_title for c in _cells(html) if c.value == Decimal("0.3")}
    assert titles == {"Segment results"}


def test_a_corner_that_states_the_scale_or_the_period_is_not_a_name():
    for corner in (
        "(in millions)",
        "Three Months Ended",
        "Amounts in millions",
        "Unaudited",
        "ADVANCED MICRO DEVICES, INC.",
    ):
        html = f"""
        <p style="font-weight:bold">Revenue</p>
        <table><tr><td>{corner}</td><td>2026</td><td>2025</td></tr>
        <tr><td>Cloud</td><td>50</td><td>40</td></tr></table>"""
        assert {c.table_title for c in _cells(html)} == {"Revenue"}, corner


def test_a_corner_name_before_the_scale_in_parentheses_names_the_table():
    """A summary printed twice under one heading, its GAAP and its
    non-GAAP figures, told apart only by the corner's name before the
    scale; the scale still reads."""
    html = """
    <p style="font-weight:bold">Q3 Fiscal 2027 Summary</p>
    <table><tr><td>GAAP ($ in billions, except earnings per share)</td>
    <td>Q3 FY27</td><td>Q2 FY27</td></tr>
    <tr><td>Net income</td><td>$65.3</td><td>$59.7</td></tr></table>
    <table><tr><td>Non-GAAP ($ in billions, except earnings per share)</td>
    <td>Q3 FY27</td><td>Q2 FY27</td></tr>
    <tr><td>Net income</td><td>$64.9</td><td>$59.1</td></tr></table>"""
    cells = [c for c in _cells(html) if c.column_header == "Q3 FY27"]
    assert {(c.table_title, c.value, c.scale) for c in cells} == {
        ("Q3 Fiscal 2027 Summary > GAAP", Decimal("65.3"), 10**9),
        ("Q3 Fiscal 2027 Summary > Non-GAAP", Decimal("64.9"), 10**9),
    }


def test_a_title_that_is_only_a_span_gives_its_dated_columns_that_span():
    """An MD&A table headed "Year Ended" over columns of dates alone; a
    column that prints its own span keeps it."""
    html = """
    <p style="font-weight:bold">Year Ended</p>
    <table><tr><td></td><td>January 28, 2007</td><td>January 29, 2006</td>
    <td>Three Months Ended January 28, 2007</td></tr>
    <tr><td>Gross profit</td><td>42.4%</td><td>38.3%</td><td>43.0%</td></tr>
    </table>"""
    found = {(c.period_end, c.period_months) for c in _cells(html)}
    assert found == {
        (date(2007, 1, 28), 12),
        (date(2006, 1, 29), 12),
        (date(2007, 1, 28), 3),
    }


def test_a_span_alone_over_the_header_gives_its_dated_columns_that_span():
    """ "Three Months Ended" in the label cell above the dates, under a
    heading that titles the table: the dated columns are quarters, as under
    a title of that span alone, whichever of the two names the table."""
    html = """
    <p style="font-weight:bold">Results of Operations</p>
    <table><tr><td>Three Months Ended</td><td></td><td></td><td></td></tr>
    <tr><td></td><td>April 30,</td><td>May 1,</td><td></td></tr>
    <tr><td></td><td>2006</td><td>2005</td><td>Change</td></tr>
    <tr><td>Revenue</td><td>$1,000</td><td>$800</td><td>25%</td></tr>
    </table>"""
    found = {
        (c.period_end, c.period_months)
        for c in _cells(html)
        if c.column_kind == "period"
    }
    assert found == {(date(2006, 4, 30), 3), (date(2005, 5, 1), 3)}


def test_a_year_over_year_column_compares_the_quarter_a_year_back():
    """ "Q3 FY27 | Q2 FY27 | Q3 FY26 | Q/Q | Y/Y": the Y/Y change is the
    third quarter's over a year; the sequential change keeps no period."""
    html = """
    <table><tr><td>($ in millions)</td><td>Q3 FY27</td><td>Q2 FY27</td>
    <td>Q3 FY26</td><td>Q/Q*</td><td>Y/Y*</td></tr>
    <tr><td>Revenue</td><td>$115,800</td><td>$96,200</td><td>$57,000</td>
    <td>20%</td><td>103%</td></tr></table>"""
    cells = {c.column_header: c for c in _cells(html)}
    yoy = cells["Y/Y*"]
    assert (yoy.column_kind, yoy.fiscal_label, yoy.value) == (
        "yoy",
        "Q3 2027",
        Decimal("103"),
    )
    assert cells["Q/Q*"].column_kind == "change"
    assert cells["Q/Q*"].period_end is None and cells["Q/Q*"].fiscal_label is None


def test_a_year_over_year_column_without_one_pair_a_year_apart_stays_a_change():
    html = """
    <table><tr><td></td><td>Q3 FY27</td><td>Q2 FY27</td><td>Y/Y</td></tr>
    <tr><td>Revenue</td><td>115.8</td><td>96.2</td><td>103%</td></tr></table>"""
    cells = {c.column_header: c for c in _cells(html)}
    assert cells["Y/Y"].column_kind == "change"


def test_a_basis_row_over_the_header_names_the_table():
    """The summary printed twice, its basis in a row spanning the table
    above the header and the scale in the corner."""
    html = """
    <p style="font-weight:bold">Q3 Fiscal 2027 Summary</p>
    <table><tr><td colspan="3">GAAP</td></tr>
    <tr><td>($ in billions)</td><td>Q3 FY27</td><td>Q2 FY27</td></tr>
    <tr><td>Net income</td><td>$65.3</td><td>$59.7</td></tr></table>
    <table><tr><td colspan="3">Non-GAAP</td></tr>
    <tr><td>($ in billions)</td><td>Q3 FY27</td><td>Q2 FY27</td></tr>
    <tr><td>Net income</td><td>$64.9</td><td>$59.1</td></tr></table>"""
    cells = [c for c in _cells(html) if c.column_header == "Q3 FY27"]
    assert {(c.table_title, c.value) for c in cells} == {
        ("Q3 Fiscal 2027 Summary > GAAP", Decimal("65.3")),
        ("Q3 Fiscal 2027 Summary > Non-GAAP", Decimal("64.9")),
    }


def test_a_header_set_a_cell_too_far_right_moves_back_over_its_figures():
    """Walmart's Q3 FY23 U.S. table: an empty cell after the name pushes
    every header right, so the quarter's header stood over last year."""
    html = """
    <table>
    <tr><td colspan="6">U.S.</td><td colspan="3"></td><td colspan="3">Q3 FY23</td>
        <td colspan="3">Q3 FY22</td><td colspan="6">Change</td></tr>
    <tr><td colspan="6">Net sales</td><td colspan="3">$104.8</td><td colspan="3">$96.6</td>
        <td colspan="3">$8.2</td><td colspan="3">8.5%</td></tr>
    <tr><td colspan="6">Transactions</td><td colspan="3">2.1%</td><td colspan="3">5.7%</td>
        <td colspan="3">NP</td><td colspan="3">NP</td></tr>
    </table>"""
    cell = _cell(_cells(html), "Transactions", header="Q3 FY23")
    assert cell.value == Decimal("2.1")


def test_rows_set_a_cell_left_move_under_headers_and_a_placed_row_stays():
    """Walmart's Q4 FY23 U.S. table: two groups, the rate rows a cell left of
    their headers, operating income under its own, a "flat" cell."""
    html = """
    <table>
    <tr><td colspan="6">U.S.</td><td colspan="3"></td><td colspan="3">Q4 FY23</td>
        <td colspan="3">Q4 FY22</td><td colspan="6">Change</td><td colspan="3"></td>
        <td colspan="3">FY23</td><td colspan="3">FY22</td><td colspan="6">Change</td></tr>
    <tr><td colspan="6">Comp sales</td><td colspan="3">8.3%</td><td colspan="3">5.6%</td>
        <td colspan="3">NP</td><td colspan="3">NP</td><td colspan="3"></td>
        <td colspan="3">6.6%</td><td colspan="3">6.4%</td><td colspan="3">NP</td>
        <td colspan="3">NP</td></tr>
    <tr><td colspan="6">Transactions</td><td colspan="3">flat</td><td colspan="3">3.1%</td>
        <td colspan="3">NP</td><td colspan="3">NP</td><td colspan="3"></td>
        <td colspan="3">NP</td><td colspan="3">NP</td><td colspan="3">NP</td>
        <td colspan="3">NP</td></tr>
    <tr><td colspan="6">Operating income</td><td colspan="3"></td><td colspan="3">$5.4</td>
        <td colspan="3">$5.2</td><td colspan="3">$0.2</td><td colspan="3">3.8%</td>
        <td colspan="3"></td><td colspan="3">$20.6</td><td colspan="3">$21.6</td>
        <td colspan="3">-$1.0</td><td colspan="3">-4.5%</td></tr>
    </table>"""
    values = {(c.row_label, c.column_header): c.value for c in _cells(html)}
    assert values["Comp sales", "Q4 FY23"] == Decimal("8.3")
    assert values["Comp sales", "FY23"] == Decimal("6.6")
    assert values["Transactions", "Q4 FY22"] == Decimal("3.1")
    assert values["Operating income", "Q4 FY23"] == Decimal("5.4")
    assert values["Operating income", "FY22"] == Decimal("21.6")


def test_a_header_over_an_unlabelled_first_column_stays_where_it_is():
    """An empty header cell over a column some row leaves blank is no shift."""
    html = """
    <table>
    <tr><td colspan="2">Item</td><td></td><td>2026</td><td>2025</td></tr>
    <tr><td colspan="2">Revenue</td><td></td><td>5</td><td>4</td></tr>
    <tr><td colspan="2">Cost</td><td>1</td><td>3</td><td>2</td></tr>
    </table>"""
    assert _cell(_cells(html), "Revenue", header="2026").value == Decimal(5)


def test_a_span_line_over_bare_years_dates_its_block():
    """Walmart's adjusted operating income reconciliation: a three-month and
    a nine-month block stacked in one table, each opened by a span line and
    a section name over bare years ("Three Months Ended October 31," |
    "Consolidated" | "2023 | 2022")."""
    html = """
    <table>
    <tr><td>Three Months Ended October 31,</td><td></td><td></td></tr>
    <tr><td>Consolidated</td><td></td><td></td></tr>
    <tr><td></td><td>2023</td><td>2022</td></tr>
    <tr><td>Operating income, as reported</td><td>$6,202</td><td>$1,814</td></tr>
    <tr><td>Nine Months Ended October 31,</td><td></td><td></td></tr>
    <tr><td>Consolidated</td><td></td><td></td></tr>
    <tr><td></td><td>2023</td><td>2022</td></tr>
    <tr><td>Operating income, as reported</td><td>$19,851</td><td>$14,013</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Operating income, as reported"]
    placed = {(c.value, c.period_end, c.period_months) for c in cells}
    assert (Decimal("6202"), date(2023, 10, 31), 3) in placed
    assert (Decimal("1814"), date(2022, 10, 31), 3) in placed
    assert (Decimal("19851"), date(2023, 10, 31), 9) in placed
    assert (Decimal("14013"), date(2022, 10, 31), 9) in placed
    # The section name between the span line and the years heads the columns.
    headers = {c.column_header for c in cells}
    assert "Three Months Ended October 31 | Consolidated | 2023" in headers
    assert "Nine Months Ended October 31 | Consolidated | 2023" in headers


def test_a_span_line_with_no_header_after_it_keeps_the_rows_sections():
    """A span line that rows of figures follow, with no header, heads no
    block: the sections under it stay the rows' own."""
    html = """
    <table>
    <tr><td></td><td>2023</td><td>2022</td></tr>
    <tr><td>Three Months Ended October 31, 2023 compared</td><td></td><td></td></tr>
    <tr><td>Revenue:</td><td></td><td></td></tr>
    <tr><td>Product</td><td>$100</td><td>$90</td></tr>
    <tr><td>Costs:</td><td></td><td></td></tr>
    <tr><td>Product</td><td>$60</td><td>$55</td></tr>
    </table>"""
    paths = {c.value: c.row_path for c in _cells(html) if c.row_label == "Product"}
    assert "Revenue" in paths[Decimal("100")]
    assert "Costs" in paths[Decimal("60")]


def test_a_span_line_that_is_a_sentence_opens_no_block():
    assert not is_span_line(
        "Operating income for the three months ended October 31, 2023 rose "
        "because of higher gross profit rates across every segment"
    )
    assert is_span_line("Nine Months Ended October 31,")


def test_a_change_after_two_fiscal_labels_a_year_apart_is_the_later_ones():
    """Walmart's "Key results": no dates, a $ and a % change after each pair."""
    html = """
    <table>
    <tr><td></td><td>Q4 FY20</td><td>Q4 FY19</td><td>Change</td><td>Change</td>
        <td>FY20</td><td>FY19</td><td>Change</td><td>Change</td></tr>
    <tr><td>Revenue (constant currency)</td><td>$141.7</td><td>$138.8</td>
        <td>$2.9</td><td>2.1%</td><td>$528.1</td><td>$514.4</td><td>$13.7</td>
        <td>2.7%</td></tr>
    </table>"""
    yoy = {
        (c.value, c.fiscal_label)
        for c in _cells(html)
        if c.column_kind == "yoy" and c.unit == "percent"
    }
    assert yoy == {(Decimal("2.1"), "Q4 2020"), (Decimal("2.7"), "FY 2020")}


def test_a_change_after_two_unrelated_fiscal_labels_stays_a_change():
    html = """
    <table>
    <tr><td></td><td>Q4 FY20</td><td>Q3 FY20</td><td>Change</td></tr>
    <tr><td>Revenue</td><td>$141.7</td><td>$135.0</td><td>5.0%</td></tr>
    </table>"""
    assert {c.column_kind for c in _cells(html) if c.unit == "percent"} == {"change"}


def test_a_common_size_column_holds_percentages_between_its_marked_rows():
    """NVIDIA's 10-Q "Results of Operations" prints "%" on revenue and net
    income only; the rows between are percentages of revenue too. A column
    whose first figure is no "100%" stays as it is."""
    from filings.parsers.doc_tables import document_cells

    def unit_of(first):
        html = f"""<table>
        <tr><td></td><td>Three Months Ended</td></tr>
        <tr><td></td><td>October 26, 2008</td></tr>
        <tr><td>Revenue</td><td>{first}</td></tr>
        <tr><td>Total operating expenses</td><td>34.7</td></tr>
        <tr><td>Net income (loss)</td><td>6.9%</td></tr>
        </table>"""
        return {
            c.row_label: (c.unit, c.scale)
            for c in document_cells(html.encode(), "html")
        }["Total operating expenses"]

    assert unit_of("100.0%") == ("percent", 1)
    assert unit_of("41.0%")[0] == "unknown"


def test_a_common_size_column_may_open_on_the_parts_of_revenue():
    """Netflix's 2002-2005 10-Qs open the column on revenue's parts, "%" on
    the first only, then "Total revenues 100.0"; operating income's (6.2)
    had read as an amount. Parts that miss 100 leave the column alone."""
    from filings.parsers.doc_tables import document_cells

    def unit_of(sales):
        html = f"""<table>
        <tr><td></td><td>Three Months Ended</td></tr>
        <tr><td></td><td>June 30, 2002</td></tr>
        <tr><td>Revenues</td><td></td></tr>
        <tr><td>Subscription</td><td>97.9%</td></tr>
        <tr><td>Sales</td><td>{sales}</td></tr>
        <tr><td>Total revenues</td><td>100.0</td></tr>
        <tr><td>Operating income (loss)</td><td>(6.2)</td></tr>
        <tr><td>Net income (loss)</td><td>(36.1)%</td></tr>
        </table>"""
        return {
            c.row_label: (c.unit, c.scale)
            for c in document_cells(html.encode(), "html")
        }["Operating income (loss)"]

    assert unit_of("2.1") == ("percent", 1)
    assert unit_of("12.1")[0] == "unknown"


def test_a_rate_of_100_percent_above_amounts_is_no_common_size_line():
    """Only revenue at 100% makes the column a share of it: a growth rate
    of 100% over amounts in thousands leaves them amounts."""
    from filings.parsers.doc_tables import document_cells

    html = """<table>
    <tr><td>(in thousands)</td><td>Three Months Ended March 31, 2026</td></tr>
    <tr><td>Revenue growth</td><td>100%</td></tr>
    <tr><td>Revenue</td><td>9,000</td></tr>
    <tr><td>Operating income</td><td>1,200</td></tr>
    </table>"""
    cells = {c.row_label: c for c in document_cells(html.encode(), "html")}
    assert cells["Revenue"].unit != "percent"
    assert cells["Revenue"].scale == THOUSAND


def test_a_span_line_in_the_label_cell_heads_the_years_beside_it():
    """Microsoft's fiscal 2004 10-Qs head the segment table's years with the
    span in the label cell: "Three Months Ended Sept. 30 | 2002 | 2003"."""
    html = """<p>SEGMENT PRODUCT REVENUE/OPERATING INCOME (LOSS)</p>
    <table><tr><td>(In millions)</td><td colspan=2>Revenue</td>
    <td colspan=2>Operating Income/(Loss)</td></tr>
    <tr><td>Three Months Ended Sept. 30</td><td>2002</td><td>2003</td>
    <td>2002</td><td>2003</td></tr>
    <tr><td>Client</td><td>$2,807</td><td>$2,809</td><td>$2,270</td><td>$2,264</td></tr>
    </table>"""
    client = [c for c in _cells(html) if c.row_label == "Client"]
    assert [(c.period_end, c.period_months) for c in client] == [
        (date(2002, 9, 30), 3),
        (date(2003, 9, 30), 3),
        (date(2002, 9, 30), 3),
        (date(2003, 9, 30), 3),
    ]
    assert client[3].column_header == (
        "Operating Income/(Loss) | Three Months Ended Sept. 30 | 2003"
    )


def test_a_span_without_its_day_in_the_label_cell_leaves_filled_columns_alone():
    html = """<table><tr><td>Three Months</td><td>2016</td><td>2015</td></tr>
    <tr><td>Revenue</td><td>$1,482</td><td>$1,342</td></tr></table>"""
    revenue = [c for c in _cells(html) if c.row_label == "Revenue"]
    assert [c.column_header for c in revenue] == ["2016", "2015"]


def test_a_span_line_in_the_label_cell_that_names_its_years_dates_each_column():
    """A label naming the years beside it gives each column its own year,
    not the first one it names."""
    html = """<table><tr><td>Three Months Ended March 31, 2012 and 2011</td>
    <td>2012</td><td>2011</td></tr>
    <tr><td>Revenue</td><td>$1,482</td><td>$1,342</td></tr></table>"""
    revenue = [c for c in _cells(html) if c.row_label == "Revenue"]
    assert [(c.period_end, c.period_months) for c in revenue] == [
        (date(2012, 3, 31), 3),
        (date(2011, 3, 31), 3),
    ]
    assert revenue[1].column_header == "Three Months Ended March 31 | 2011"


SEGMENT_HIGHLIGHTS = """
<p><b>Segment Information</b></p>
<p>(in millions)</p>
<table>
<tr><td></td><td>Three Months Ended September 30,</td><td>Three Months Ended September 30,</td></tr>
<tr><td></td><td>2025</td><td>2026</td></tr>
<tr><td><b>AWS</b></td><td></td><td></td></tr>
<tr><td>Net sales</td><td>$33,006</td><td>$45,984</td></tr>
<tr><td>Operating income</td><td>11,434</td><td>16,500</td></tr>
<tr><td><b>Segment Highlights:</b></td><td></td><td></td></tr>
<tr><td>Y/Y net sales growth:</td><td></td><td></td></tr>
<tr><td>North America</td><td>11%</td><td>9%</td></tr>
<tr><td>International</td><td>14</td><td>12</td></tr>
<tr><td>AWS</td><td>20</td><td>39</td></tr>
<tr><td>Net sales mix:</td><td></td><td></td></tr>
<tr><td>North America</td><td>59%</td><td>57%</td></tr>
<tr><td>AWS</td><td>18</td><td>21</td></tr>
</table>
"""


def test_bare_figures_under_a_blocks_first_percentage_are_percentages():
    """Amazon prints "%" on the first row of its segment growth and mix."""
    cells = _cells(SEGMENT_HIGHLIGHTS)
    growth = [c for c in cells if "growth" in c.row_path.lower()]
    assert {c.row_label for c in growth} == {"North America", "International", "AWS"}
    assert all(c.unit == "percent" for c in growth)
    mix = [c for c in cells if "mix" in c.row_path.lower()]
    assert all(c.unit == "percent" for c in mix)
    # The amounts above keep their dollars.
    amounts = [c for c in cells if c.row_label in ("Net sales", "Operating income")]
    assert amounts and all(c.unit == "currency" for c in amounts)


def test_a_block_whose_first_figure_is_an_amount_keeps_its_units():
    html = SEGMENT_HIGHLIGHTS.replace(
        "<td>11%</td><td>9%</td>", "<td>$11</td><td>$9</td>"
    )
    growth = [c for c in _cells(html) if "growth" in c.row_path.lower()]
    assert all(c.unit == "currency" for c in growth)


def test_a_row_stating_its_own_money_is_no_rate_under_a_percentage():
    html = SEGMENT_HIGHLIGHTS.replace(
        "<td>AWS</td><td>20</td>", "<td>Charity (x €1,000)</td><td>620</td>"
    )
    rows = [c for c in _cells(html) if c.row_label.startswith("Charity")]
    assert rows and all(c.unit != "percent" for c in rows)


GROWTH_EXCLUDING_FX = """
<table>
<tr><td></td><td>Three Months Ended March 31,</td><td>Three Months Ended March 31,</td></tr>
<tr><td></td><td>2011</td><td>2010</td></tr>
<tr><td>Year-over-year percentage growth:</td><td></td><td></td></tr>
<tr><td style="padding-left:9pt">Consolidated</td><td></td><td></td></tr>
<tr><td style="padding-left:27pt">Total consolidated</td><td>38%</td><td>46%</td></tr>
<tr><td>Year-over-year percentage growth:</td><td></td><td></td></tr>
<tr><td style="padding-left:9pt">Excluding the effect of exchange rates</td><td></td><td></td></tr>
<tr><td style="padding-left:9pt">International</td><td></td><td></td></tr>
<tr><td style="padding-left:27pt">Total International</td><td>27%</td><td>37%</td></tr>
<tr><td style="padding-left:9pt">Consolidated</td><td></td><td></td></tr>
<tr><td style="padding-left:27pt">Total consolidated</td><td>36%</td><td>42%</td></tr>
<tr><td>Consolidated net sales mix:</td><td></td><td></td></tr>
<tr><td style="padding-left:27pt">Total consolidated</td><td>100%</td><td>100%</td></tr>
</table>
"""


def test_a_basis_row_qualifies_the_sections_after_it():
    """Amazon's 2010-2011 10-Qs print the basis as a row of its own beside
    the sections it qualifies."""
    paths = {
        (c.row_label, c.value): c.row_path
        for c in _cells(GROWTH_EXCLUDING_FX)
        if c.column_index == 1
    }
    assert paths[("Total consolidated", 38)] == (
        "Year-over-year percentage growth > Consolidated"
    )
    excluding = (
        "Year-over-year percentage growth > Excluding the effect of exchange rates"
    )
    assert paths[("Total International", 27)] == f"{excluding} > International"
    assert paths[("Total consolidated", 36)] == f"{excluding} > Consolidated"
    assert paths[("Total consolidated", 100)] == "Consolidated net sales mix"


# A table whose columns name no period takes the one it reports on ----------

DELIVERIES_TITLED = """
<p style="font-weight:bold">Tesla Q3 2019 Vehicle Production &amp; Deliveries</p>
<p>In the third quarter, we achieved record production of 96,155 vehicles.</p>
<table>
<tr><td></td><td>Production</td><td>Deliveries</td><td>Subject to lease accounting</td></tr>
<tr><td>Model S/X</td><td>16,318</td><td>17,400</td><td>15%</td></tr>
<tr><td>Model 3</td><td>79,837</td><td>79,600</td><td>8%</td></tr>
<tr><td>Total</td><td>96,155</td><td>97,000</td><td></td></tr>
</table>
"""

DELIVERIES_CORNERS = """
<p style="font-weight:bold">Tesla Q4 2020 Vehicle Production &amp; Deliveries</p>
<table>
<tr><td>Q4 2020</td><td></td><td></td></tr>
<tr><td></td><td>Production</td><td>Deliveries</td></tr>
<tr><td>Total</td><td>179,757</td><td>180,570</td></tr>
</table>
<table>
<tr><td>2020</td><td></td><td></td></tr>
<tr><td></td><td>Production</td><td>Deliveries</td></tr>
<tr><td>Total</td><td>509,737</td><td>499,550</td></tr>
</table>
"""

DELIVERIES_LINES = """
<p style="font-weight:bold">Tesla Fourth Quarter 2025 Production, Deliveries &amp; Deployments</p>
<p>Q4 2025</p>
<table>
<tr><td></td><td>Production</td><td>Deliveries</td></tr>
<tr><td>Total</td><td>434,358</td><td>418,227</td></tr>
</table>
<p>2025</p>
<table>
<tr><td></td><td>Production</td><td>Deliveries</td></tr>
<tr><td>Total</td><td>1,654,667</td><td>1,636,129</td></tr>
</table>
"""


def test_a_title_naming_one_quarter_dates_columns_that_name_none():
    """Tesla's production and deliveries releases to 2024 name the quarter
    in the title only."""
    cells = _cells(DELIVERIES_TITLED)
    total = _cell(cells, "Total", header="Deliveries")
    assert (total.fiscal_label, total.period_months, total.column_kind) == (
        "Q3 2019",
        3,
        "period",
    )
    assert _cell(cells, "Model 3", header="Production").fiscal_label == "Q3 2019"


def test_a_period_alone_in_the_first_cell_or_the_line_above_dates_the_table():
    """A fourth quarter's release prints the quarter's table and the year's
    under one title, each headed by its own period."""
    for html in (DELIVERIES_CORNERS, DELIVERIES_LINES):
        cells = _cells(html)
        quarter, year = [c for c in cells if c.column_header == "Production"]
        assert quarter.fiscal_label.startswith("Q4 20")
        assert year.fiscal_label.startswith("FY 20")
        assert year.value > quarter.value


def test_a_table_is_not_dated_by_a_forecast_title_or_two_years():
    """An outlook's columns, a range's ends and a title over two years are
    left unplaced, and a column that names its own period keeps it."""
    outlook = """
    <p style="font-weight:bold">Fourth Quarter 2024 Outlook</p>
    <table>
    <tr><td></td><td>Production</td><td>Deliveries</td></tr>
    <tr><td>Total</td><td>500,000</td><td>510,000</td></tr>
    </table>"""
    ranged = """
    <p style="font-weight:bold">Q4 2024 Results</p>
    <table>
    <tr><td></td><td>Low</td><td>High</td></tr>
    <tr><td>Deliveries</td><td>500,000</td><td>510,000</td></tr>
    </table>"""
    two_years = """
    <p style="font-weight:bold">Q4 2024 compared with Q4 2023</p>
    <table>
    <tr><td></td><td>Production</td><td>Deliveries</td></tr>
    <tr><td>Total</td><td>500,000</td><td>510,000</td></tr>
    </table>"""
    for html in (outlook, ranged, two_years):
        assert all(c.fiscal_label is None for c in _cells(html)), html
    dated = """
    <p style="font-weight:bold">Tesla Q3 2019 Vehicle Production &amp; Deliveries</p>
    <table>
    <tr><td></td><td>Q3 2019</td><td>Q3 2018</td></tr>
    <tr><td>Deliveries</td><td>97,000</td><td>83,500</td></tr>
    </table>"""
    assert [c.fiscal_label for c in _cells(dated)] == ["Q3 2019", "Q3 2018"]


def test_a_table_is_not_dated_by_its_title_where_a_header_prints_a_figure_or_repeats():
    """A column headed by a figure forecasts or compares (Broadcom's "Up 7%
    to 10%"), and two columns under one name are not both the quarter's."""
    figure = """
    <p style="font-weight:bold">Third Quarter Fiscal 2009 Non-GAAP Results</p>
    <table>
    <tr><td></td><td>GAAP</td><td>Non-GAAP</td></tr>
    <tr><td></td><td>Up 7% to 10%</td><td>Up 7% to 10%</td></tr>
    <tr><td>Operating Expenses</td><td>170</td><td>100</td></tr>
    </table>"""
    repeated = """
    <p style="font-weight:bold">Q3 FISCAL 2021 SUMMARY</p>
    <table>
    <tr><td></td><td>GAAP</td><td>Non-GAAP</td><td>GAAP</td><td>Non-GAAP</td></tr>
    <tr><td>Net revenues</td><td>$6,130</td><td>$6,130</td><td>27%</td><td>27%</td></tr>
    </table>"""
    for html in (figure, repeated):
        assert all(c.fiscal_label is None for c in _cells(html)), html


VISA_SUMMARY = """
<table>
<tr><td colspan="5">Q3 FISCAL 2021 INCOME STATEMENT SUMMARY</td></tr>
<tr><td rowspan="3">(in millions, except percentages and per share data)</td>
<td colspan="2">Three Months Ended June 30, 2021</td><td colspan="2">YoY Change</td></tr>
<tr><td colspan="4"></td></tr>
<tr><td>GAAP</td><td>Non-GAAP</td><td>GAAP</td><td>Non-GAAP</td></tr>
<tr><td>Net revenues</td><td>$6,130</td><td>$6,130</td><td>27%</td><td>27%</td></tr>
</table>
"""


def test_a_label_spanning_the_header_rows_does_not_split_the_header():
    """Visa's fiscal 2021 summaries span the scale line over both header
    rows and a spacer between them; the spacer repeats it and the header
    goes on."""
    cells = _cells(VISA_SUMMARY)
    assert [(c.column_header, c.column_kind, c.value) for c in cells] == [
        ("Three Months Ended June 30, 2021 | GAAP", "period", 6130),
        ("Three Months Ended June 30, 2021 | Non-GAAP", "period", 6130),
        ("YoY Change | GAAP", "change", 27),
        ("YoY Change | Non-GAAP", "change", 27),
    ]


PALANTIR_SUMMARY = """
<p style="font-weight:bold">Q3 2024 Financial Summary</p>
<table>
<tr><td>(Amounts in thousands)</td><td colspan="2">Third Quarter</td></tr>
<tr><td>(Amounts in thousands)</td><td colspan="2">Amount</td></tr>
<tr><td>Revenue</td><td>$725,516</td><td></td></tr>
<tr><td></td><td>Amount</td><td>Margin</td></tr>
<tr><td>Income from Operations</td><td>$113,140</td><td>16%</td></tr>
</table>
"""


def test_a_header_row_in_the_body_renames_the_last_header_row():
    """Palantir's summaries span "Amount" over two columns and head the
    second "Margin" further down; the title dates both, and the amount and
    its margin are told apart."""
    cells = _cells(PALANTIR_SUMMARY)
    assert [(c.row_label, c.column_header, c.fiscal_label, c.value) for c in cells] == [
        ("Revenue", "Third Quarter | Amount", "Q3 2024", 725516),
        ("Income from Operations", "Third Quarter | Amount", "Q3 2024", 113140),
        ("Income from Operations", "Third Quarter | Margin", "Q3 2024", 16),
    ]


TESLA_SUPPLEMENTAL = """
<table>
<tr><td></td><td colspan="2">Three Months Ended</td></tr>
<tr><td></td><td>June 30, 2010</td><td>March 31, 2010</td></tr>
<tr><td>Revenues</td><td>28,405</td><td>20,812</td></tr>
<tr><td></td><td>June 30, 2010</td><td>March 31, 2010</td></tr>
<tr><td>Cash and cash equivalents</td><td>105,000</td><td>99,000</td></tr>
</table>
"""


def test_a_body_header_that_names_a_period_opens_a_block_of_its_own():
    """Tesla's 2010 supplemental tables print the quarter's flows under
    "Three Months Ended" and the balances under the bare dates: a header
    that names a period renames nothing, so the balances are no quarter."""
    cells = _cells(TESLA_SUPPLEMENTAL)
    cash = [c for c in cells if c.row_label == "Cash and cash equivalents"]
    assert [(c.column_header, c.period_months) for c in cash] == [
        ("June 30, 2010", None),
        ("March 31, 2010", None),
    ]
    revenues = [c for c in cells if c.row_label == "Revenues"]
    assert [c.period_months for c in revenues] == [3, 3]


APPLE_SUMMARY = """
<table>
<tr><td></td><td>Q2 2008</td><td>Q2 2008</td><td>Sequential Change</td><td>Year/Year Change</td></tr>
<tr><td></td><td>CPU Units K</td><td>Rev $M</td><td>Revenue</td><td>Revenue</td></tr>
<tr><td>Americas</td><td>884</td><td>$3,268</td><td>- 24%</td><td>32%</td></tr>
<tr><td></td><td></td><td></td><td>Sequential Change</td><td>Year/Year Change</td></tr>
<tr><td></td><td>Units K</td><td>Rev $M</td><td>Revenue</td><td>Revenue</td></tr>
<tr><td>iPod</td><td>10,644</td><td>1,818</td><td>- 55%</td><td>8%</td></tr>
</table>
"""


def test_a_renaming_row_does_not_open_a_block_with_the_row_above_it():
    """Apple's summary data rename "CPU Units K" to "Units K" over the
    product rows, under a row repeating the change columns' names: the
    renamed columns keep the quarter."""
    cells = _cells(APPLE_SUMMARY)
    ipod = [c for c in cells if c.row_label == "iPod" and c.column_kind == "period"]
    assert [(c.column_header, c.fiscal_label) for c in ipod] == [
        ("Q2 2008 | Units K", "Q2 2008"),
        ("Q2 2008 | Rev $M", "Q2 2008"),
    ]


YEAR_TO_DATE_UNDER_A_QUARTER = """
<p style="font-weight:bold">Q3 2024 Results</p>
<table>
<tr><td></td><td>Quarter</td><td>Year-to-Date</td></tr>
<tr><td>Deliveries</td><td>462,890</td><td>1,293,656</td></tr>
</table>
"""


def test_a_title_does_not_date_a_column_of_another_span():
    cells = _cells(YEAR_TO_DATE_UNDER_A_QUARTER)
    assert [(c.column_header, c.fiscal_label) for c in cells] == [
        ("Quarter", "Q3 2024"),
        ("Year-to-Date", None),
    ]


def test_a_change_from_a_named_year_is_the_change_to_the_year_after_it():
    # TSMC's 20-F: "% Change in NT$ from 2023" after the 2024 columns (NT$
    # and the US$ translation) is 2024's growth over 2023.
    cells = _cells(
        """<table>
        <tr><td></td><td colspan="10">For the year ended December 31,</td></tr>
        <tr><td></td><td>2023</td><td></td><td>% Change in NT$ from 2022</td>
            <td></td><td colspan="3">2024</td><td></td>
            <td>% Change in NT$ from 2023</td></tr>
        <tr><td>Net revenue</td><td>2,161,736</td><td></td><td>(4.5)%</td>
            <td></td><td>2,894,308</td><td></td><td>88,268</td><td></td>
            <td>33.9%</td></tr>
        </table>"""
    )
    late = _cell(cells, "Net revenue", header="from 2023")
    assert late.column_kind == "yoy"
    assert (late.period_end, late.period_months, late.fiscal_label) == (
        date(2024, 12, 31),
        12,
        None,
    )
    assert late.value == Decimal("33.9")
    early = _cell(cells, "Net revenue", header="from 2022")
    assert (early.column_kind, early.period_end) == ("yoy", date(2023, 12, 31))
    # A change from a year whose next year no column before it prints stays
    # a change.
    cells = _cells(
        """<table>
        <tr><td></td><td>2022</td><td>% Change from 2020</td></tr>
        <tr><td>Net revenue</td><td>2,263,891</td><td>70.0%</td></tr>
        </table>"""
    )
    assert _cell(cells, "Net revenue", column=2).column_kind == "change"


OPERATING_PERFORMANCE = """
<table>
<tr><td></td><td colspan="7">Three Months Ended September 30, 2026</td></tr>
<tr><td></td><td>GDV (Bil.)</td><td>Growth (USD)</td><td>Growth (Local)</td>
    <td>Purchase Volume (Bil.)</td><td>Growth (Local)</td>
    <td>Purchase Trans. (Mil.)</td><td>Purchase Trans. Growth</td></tr>
<tr><td>Worldwide</td><td>$2,952</td><td>7.2%</td><td>7.5%</td><td>$2,483</td>
    <td>8.9%</td><td>59,480</td><td>9.3%</td></tr>
</table>
"""


def test_a_growth_column_grows_the_measure_before_it():
    """Mastercard's and Visa's operating performance tables: each "Growth"
    column after a measure, inside one dated block, is that measure's change
    over the year, and the measure names it."""
    cells = {c.column_index: c for c in _cells(OPERATING_PERFORMANCE)}
    head = "Three Months Ended September 30, 2026"
    assert [(cells[j].column_header, cells[j].column_kind) for j in range(1, 8)] == [
        (f"{head} | GDV (Bil.)", "period"),
        (f"{head} | GDV (Bil.) | Growth (USD)", "yoy"),
        (f"{head} | GDV (Bil.) | Growth (Local)", "yoy"),
        (f"{head} | Purchase Volume (Bil.)", "period"),
        (f"{head} | Purchase Volume (Bil.) | Growth (Local)", "yoy"),
        (f"{head} | Purchase Trans. (Mil.)", "period"),
        (f"{head} | Purchase Trans. Growth", "yoy"),
    ]
    assert (cells[3].period_end, cells[3].period_months) == (date(2026, 9, 30), 3)
    assert cells[3].value == Decimal("7.5")


def test_a_growth_column_with_no_dated_measure_before_it_stays_a_change():
    cells = _cells(
        """<table>
        <tr><td></td><td>2026</td><td>2025</td><td>Growth (Local)</td></tr>
        <tr><td>Revenue</td><td>100</td><td>90</td><td>11%</td></tr>
        </table>"""
    )
    assert _cell(cells, "Revenue", column=3).column_kind == "change"
    cells = _cells(
        """<table>
        <tr><td></td><td colspan="2">Three Months Ended June 30, 2026</td></tr>
        <tr><td></td><td>Revenue</td><td>Center for Inclusive Growth</td></tr>
        <tr><td>Total</td><td>100</td><td>11%</td></tr>
        </table>"""
    )
    assert _cell(cells, "Total", column=2).column_kind != "yoy"


def test_a_later_header_naming_its_rows_starts_their_paths_afresh():
    """Mastercard's 2007 operating performance table names the programs in
    the header row's label cell of each year's block: the second block's
    rows are under none of the first block's sections."""
    cells = _cells(
        """<table>
        <tr><td></td><td>For the 3 Months ended March 31, 2007</td></tr>
        <tr><td>All MasterCard Credit, Charge and Debit Programs</td>
            <td>GDV (Bil.)</td></tr>
        <tr><td>Worldwide</td><td>509</td></tr>
        <tr><td>MasterCard Debit Programs</td></tr>
        <tr><td>Worldwide</td><td>142</td></tr>
        <tr><td></td><td>For the 3 Months ended March 31, 2006</td></tr>
        <tr><td>All MasterCard Credit, Charge and Debit Programs</td>
            <td>GDV (Bil.)</td></tr>
        <tr><td>Worldwide</td><td>427</td></tr>
        <tr><td>MasterCard Debit Programs</td></tr>
        <tr><td>Worldwide</td><td>105</td></tr>
        </table>"""
    )
    assert [(c.period_end.year, c.row_path, c.value) for c in cells] == [
        (2007, "", 509),
        (2007, "MasterCard Debit Programs", 142),
        (2006, "", 427),
        (2006, "MasterCard Debit Programs", 105),
    ]


def test_a_repeated_scale_label_keeps_the_section_above_it():
    """AMD's 2002 contractual obligations repeat "(Thousands)" over the
    guarantees under the "Guarantees:" heading: a scale names no rows."""
    cells = _cells(
        """<table>
        <tr><td>(Thousands)</td><td>Total</td><td>2002</td></tr>
        <tr><td>Operating leases</td><td>452</td><td>15</td></tr>
        <tr><td>Guarantees:</td><td></td><td></td></tr>
        <tr><td>(Thousands)</td><td>Total amounts guaranteed</td><td>2002</td></tr>
        <tr><td>BAC guarantee</td><td>24</td><td>0</td></tr>
        </table>"""
    )
    assert {c.row_path for c in cells if c.row_label == "BAC guarantee"} == {
        "Guarantees"
    }


AMD_SELECTED_DATA = """
<p style="font-weight:bold">Selected Corporate Data</p>
<table>
<tr><td></td><td></td><td colspan="7">Quarter Ended</td></tr>
<tr><td>Segment Information</td><td></td><td colspan="3">Sept. 25, 2005</td><td></td>
    <td colspan="3">Jun. 26, 2005</td></tr>
<tr><td>Memory Products</td></tr>
<tr><td>Revenue</td><td></td><td>$</td><td>516</td><td>M</td><td></td>
    <td>$</td><td>462</td><td>M</td></tr>
<tr><td>Operating Income (Loss)</td><td></td><td></td><td>(50</td><td>)M</td><td></td>
    <td></td><td>15</td><td>M</td></tr>
</table>
"""


def test_a_scale_letter_in_its_own_cell_is_its_figures():
    """AMD's 2003-2006 Selected Corporate Data print "$ | 516 | M" and "(50 |
    )M": the letter is the figure's, not the next column's, so the first
    column is in millions too and a loss reads as one."""
    cells = _cells(AMD_SELECTED_DATA)
    assert [(c.row_label, c.column_header, c.value, c.scale) for c in cells] == [
        ("Revenue", "Quarter Ended | Sept. 25, 2005", 516, MILLION),
        ("Revenue", "Quarter Ended | Jun. 26, 2005", 462, MILLION),
        ("Operating Income (Loss)", "Quarter Ended | Sept. 25, 2005", -50, MILLION),
        ("Operating Income (Loss)", "Quarter Ended | Jun. 26, 2005", 15, MILLION),
    ]


AMD_PAIRS = """
<p style="font-weight:bold">Reconciliation of GAAP to Non-GAAP Net Income / Earnings Per Share</p>
<p>(Millions, except per share amounts)</p>
<table>
<tr><td></td><td></td><td colspan="5">Three Months Ended</td></tr>
<tr><td></td><td></td><td colspan="2">September 28, 2024</td><td></td>
    <td colspan="2">June 29, 2024</td></tr>
<tr><td>Non-GAAP net income / earnings per share</td><td></td><td>$1,504</td>
    <td>$0.92</td><td></td><td>$1,126</td><td>$0.69</td></tr>
<tr><td>Shares used / per share</td><td></td><td>1,640</td><td></td><td></td>
    <td>1,636</td><td></td></tr>
</table>
"""


def test_an_amount_and_its_per_share_figure_under_one_header_are_read_apart():
    """Two figures under each header of a row that names an amount and its
    per-share figure: the first is the amount, in millions under the first
    half of the label, the second the per-share figure."""
    cells = _cells(AMD_PAIRS)
    got = [
        (c.row_label, c.fiscal_label or str(c.period_end), c.value, c.unit, c.scale)
        for c in cells
    ]
    pair = "Non-GAAP net income / earnings per share"
    assert got[:4] == [
        ("Non-GAAP net income", "2024-09-28", 1504, "currency", MILLION),
        (pair, "2024-09-28", Decimal("0.92"), "per_share", 1),
        ("Non-GAAP net income", "2024-06-29", 1126, "currency", MILLION),
        (pair, "2024-06-29", Decimal("0.69"), "per_share", 1),
    ]
    # One figure under each header is not a pair: the row keeps its label.
    assert {c.row_label for c in cells[4:]} == {"Shares used / per share"}


def test_a_change_beside_bare_years_under_a_fiscal_year_title_is_that_years():
    """Broadcom's fiscal 2020 release heads "Fiscal Year 2020 Financial
    Highlights" over "GAAP | 2020 | 2019 | Change": the change is fiscal
    2020's, on its percent cells; the dollar change stays a change."""
    html = """<p><b>Fiscal Year 2020 Financial Highlights</b></p>
    <table>
    <tr><td></td><td>GAAP</td><td>GAAP</td><td>GAAP</td></tr>
    <tr><td>(Dollars in millions)</td><td>2020</td><td>2019</td><td>Change</td></tr>
    <tr><td>Net revenue</td><td>$23,888</td><td>$22,597</td><td>+6%</td></tr>
    <tr><td>Net income</td><td>$2,960</td><td>$2,724</td><td>+$236</td></tr>
    </table>"""
    cells = _cells(html)
    revenue = _cell(cells, "Net revenue", 3)
    assert (revenue.column_kind, revenue.fiscal_label) == ("yoy", "FY 2020")
    assert _cell(cells, "Net income", 3).column_kind == "change"


def test_a_change_beside_bare_years_under_a_quarters_title_stays_a_change():
    """A quarter's release prints bare years too: under "Second Quarter
    Fiscal Year 2020" the years name no fiscal year to grow over."""
    html = """<p><b>Second Quarter Fiscal Year 2020 Financial Highlights</b></p>
    <table>
    <tr><td>(Dollars in millions)</td><td>2020</td><td>2019</td><td>Change</td></tr>
    <tr><td>Net revenue</td><td>$5,742</td><td>$5,517</td><td>+4%</td></tr>
    </table>"""
    assert _cell(_cells(html), "Net revenue", 3).column_kind == "change"


def test_a_change_y_y_beside_bare_years_under_a_fiscal_year_title_is_dated():
    """Broadcom's fiscal 2016 results: "2016 | 2015 | Change Y/Y"."""
    html = """<p><b>Fiscal Year 2016 Financial Results From Continuing
    Operations</b></p>
    <table>
    <tr><td>(Dollars in millions)</td><td>2016</td><td>2015</td><td>Change Y/Y</td></tr>
    <tr><td>Net revenue</td><td>$13,240</td><td>$6,824</td><td>+94%</td></tr>
    </table>"""
    revenue = _cell(_cells(html), "Net revenue", 3)
    assert (revenue.column_kind, revenue.fiscal_label) == ("yoy", "FY 2016")


def test_a_quarters_amount_and_share_beside_its_change_pair_by_quarter():
    """Broadcom's segment tables print each quarter's amount and its share
    of revenue, "Q2 20 | Q2 20 | Q2 19 | Q2 19 | Change": the change is
    the second quarter's of fiscal 2020 over fiscal 2019's."""
    html = """<table>
    <tr><td>Net revenue by segment</td><td>Q2 20</td><td>Q2 20</td>
        <td>Q2 19</td><td>Q2 19</td><td>Change</td></tr>
    <tr><td>Semiconductor solutions</td><td>$4,027</td><td>70%</td>
        <td>$4,104</td><td>74%</td><td>-2%</td></tr>
    </table>"""
    change = _cell(_cells(html), "Semiconductor solutions", 5)
    assert (change.column_kind, change.fiscal_label) == ("yoy", "Q2 2020")


def test_a_header_row_with_its_own_label_heads_the_first_value_column():
    """Broadcom's fiscal 2016 "Other Quarterly Data" heads its quarters
    "Net Revenue by Segment | Q1 16 | Q4 15 | Q1 15 | Q/Q | Y/Y", each
    quarter spanning a spacer and its figure: "Q1 16" had joined the label,
    so its column and the growth over the year had no period."""
    html = """<table>
    <tr><td>Net Revenue by Segment</td><td></td><td colspan="2">Q1 16</td><td></td>
        <td colspan="2">Q4 15</td><td></td><td colspan="2">Q1 15</td><td></td>
        <td colspan="2">Y/Y</td></tr>
    <tr><td>Enterprise Storage</td><td></td><td></td><td>38</td><td></td><td></td>
        <td>35</td><td></td><td></td><td>29</td><td></td><td></td><td>40%</td></tr>
    </table>"""
    cells = [c for c in _cells(html) if c.row_label == "Enterprise Storage"]
    assert [(c.fiscal_label, c.column_kind) for c in cells] == [
        ("Q1 2016", "period"),
        ("Q4 2015", "period"),
        ("Q1 2015", "period"),
        ("Q1 2016", "yoy"),
    ]


def test_a_change_between_one_quarter_and_the_same_a_year_back_is_yoy():
    """AMD's 2006 releases head "Change | Q1-06 vs Q4-05" and "Change |
    Q1-06 vs Q1-05": the second is the year's change to Q1 2006."""
    html = """<table>
    <tr><td></td><td>Q1-06</td><td>Q4-05</td><td>Q1-05</td>
    <td colspan=2>Change</td></tr>
    <tr><td></td><td></td><td></td><td></td><td>Q1-06 vs Q4-05</td>
    <td>Q1-06 vs Q1-05</td></tr>
    <tr><td>Net Sales (billions)</td><td>$1.33</td><td>$1.35</td><td>$0.78</td>
    <td>(1.5)%</td><td>70.5%</td></tr></table>"""
    cells = [c for c in _cells(html) if "vs" in c.column_header]
    assert [(c.column_kind, c.fiscal_label) for c in cells] == [
        ("change", None),
        ("yoy", "Q1 2006"),
    ]
