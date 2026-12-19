"""Headers a table prints again in its body, and rows it hides (parser 37):
a second header that starts left of the block above it, a second header
that leaves out the periods, and a hidden row of dates (Apple's data
sheets and releases, S&P Global's segment results)."""

from decimal import Decimal

from filings.parsers.doc_tables import document_cells


def _cells(html: str):
    return document_cells(html.encode(), "html")


def test_a_second_header_left_of_the_block_above_heads_its_values():
    """Apple's fiscal 2013 data sheet prints the segments' revenue from the
    fifth column and, under a second header, the products' units from the
    fourth: "Q1'13" and "Units" over them start in the third, and had read
    as row labels."""
    html = """<table>
    <tr><td></td><td></td><td colspan="5">Q1'13</td><td></td>
        <td colspan="5">Q4'12</td></tr>
    <tr><td></td><td></td><td colspan="2"></td><td></td><td></td>
        <td>Revenue</td><td></td><td colspan="2"></td><td></td><td></td>
        <td>Revenue</td></tr>
    <tr><td>Americas</td><td></td><td></td><td></td><td></td><td>$</td>
        <td>20,341</td><td></td><td></td><td></td><td></td><td>$</td>
        <td>13,810</td></tr>
    <tr><td></td><td></td><td colspan="5">Q1'13</td><td></td>
        <td colspan="5">Q4'12</td></tr>
    <tr><td></td><td></td><td colspan="2">Units</td><td></td><td></td>
        <td>Revenue</td><td></td><td colspan="2">Units</td><td></td><td></td>
        <td>Revenue</td></tr>
    <tr><td>iPhone</td><td></td><td></td><td>47,789</td><td></td><td>$</td>
        <td>30,660</td><td></td><td></td><td>26,910</td><td></td><td>$</td>
        <td>16,645</td></tr>
    </table>"""
    iphone = [c for c in _cells(html) if c.row_label == "iPhone"]
    assert [(c.column_header, c.fiscal_label, c.value) for c in iphone] == [
        ("Q1'13 | Units", "Q1 2013", Decimal(47789)),
        ("Q1'13 | Revenue", "Q1 2013", Decimal(30660)),
        ("Q4'12 | Units", "Q4 2012", Decimal(26910)),
        ("Q4'12 | Revenue", "Q4 2012", Decimal(16645)),
    ]
    americas = [c for c in _cells(html) if c.row_label == "Americas"]
    assert [c.fiscal_label for c in americas] == ["Q1 2013", "Q4 2012"]


def test_a_second_header_that_leaves_out_the_periods_keeps_them():
    """Apple's fiscal 2005-2008 data sheets print the quarters once, over
    the segments, and over the products repeat only the measures and the
    change columns."""
    html = """<table>
    <tr><td></td><td colspan="2">Q4 2007</td><td colspan="2">Q1 2008</td>
        <td>Year/Year Change</td></tr>
    <tr><td></td><td>CPU Units K</td><td>Rev $M</td><td>CPU Units K</td>
        <td>Rev $M</td><td>Revenue</td></tr>
    <tr><td>Americas</td><td>965</td><td>2,928</td><td>841</td><td>4,298</td>
        <td>22%</td></tr>
    <tr><td></td><td></td><td></td><td></td><td></td>
        <td>Year/Year Change</td></tr>
    <tr><td></td><td>Units K</td><td>Rev $M</td><td>Units K</td><td>Rev $M</td>
        <td>Revenue</td></tr>
    <tr><td>iPod</td><td>10,200</td><td>1,619</td><td>22,121</td><td>3,997</td>
        <td>17%</td></tr>
    </table>"""
    ipod = [c for c in _cells(html) if c.row_label == "iPod"]
    assert [(c.column_header, c.fiscal_label, c.column_kind) for c in ipod] == [
        ("Q4 2007 | Units K", "Q4 2007", "period"),
        ("Q4 2007 | Rev $M", "Q4 2007", "period"),
        ("Q1 2008 | Units K", "Q1 2008", "period"),
        ("Q1 2008 | Rev $M", "Q1 2008", "period"),
        ("Year/Year Change | Revenue", None, "change"),
    ]


def test_each_repeated_header_keeps_the_spans_of_the_first():
    """S&P Global's segment results print "Three Months" and "Twelve
    Months" over the revenue block only; the expenses and operating profit
    blocks repeat the years, and take the spans without printing the years
    twice. The title dates the table, so a bare year is no fiscal year."""
    html = """<p>Periods ended December 31, 2024 and 2023 (dollars in millions)</p>
    <table>
    <tr><td>Three Months</td><td></td><td></td><td>Twelve Months</td></tr>
    <tr><td></td><td>Revenue</td><td>Revenue</td><td>Revenue</td></tr>
    <tr><td></td><td>2024</td><td>2023</td><td>2024</td></tr>
    <tr><td>Ratings</td><td>1,062</td><td>838</td><td>4,370</td></tr>
    <tr><td></td><td>Expenses</td><td>Expenses</td><td>Expenses</td></tr>
    <tr><td></td><td>2024</td><td>2023</td><td>2024</td></tr>
    <tr><td>Ratings</td><td>435</td><td>396</td><td>1,663</td></tr>
    <tr><td></td><td>Operating Profit</td><td>Operating Profit</td>
        <td>Operating Profit</td></tr>
    <tr><td></td><td>2024</td><td>2023</td><td>2024</td></tr>
    <tr><td>Ratings</td><td>627</td><td>442</td><td>2,707</td></tr>
    </table>"""
    ratings = [c for c in _cells(html) if c.row_label == "Ratings"]
    assert [(c.column_header, c.period_months) for c in ratings] == [
        ("Three Months | Revenue | 2024", 3),
        ("Three Months | Revenue | 2023", 3),
        ("Twelve Months | Revenue | 2024", 12),
        ("Three Months | Expenses | 2024", 3),
        ("Three Months | Expenses | 2023", 3),
        ("Twelve Months | Expenses | 2024", 12),
        ("Three Months | Operating Profit | 2024", 3),
        ("Three Months | Operating Profit | 2023", 3),
        ("Twelve Months | Operating Profit | 2024", 12),
    ]
    assert ratings[-1].fiscal_label == "FY 2024"


def test_a_hidden_row_prints_nothing():
    """Apple's fiscal 2010-2012 releases set a hidden "September 30," over
    every column, so the quarters' headers read two dates."""
    html = """<table>
    <tr style="visibility:hidden; line-height:0pt; color:white">
        <td></td><td><b>September 30,</b></td><td><b>September 30,</b></td></tr>
    <tr><td></td><td colspan="2">Three Months Ended</td></tr>
    <tr><td></td><td>December 31, 2011</td><td>December 25, 2010</td></tr>
    <tr><td>Net sales</td><td>46,333</td><td>26,741</td></tr>
    </table>"""
    sales = [c for c in _cells(html) if c.row_label == "Net sales"]
    assert [(c.column_header, str(c.period_end), c.period_months) for c in sales] == [
        ("Three Months Ended | December 31, 2011", "2011-12-31", 3),
        ("Three Months Ended | December 25, 2010", "2010-12-25", 3),
    ]


def test_a_hidden_cell_prints_nothing_and_keeps_its_column():
    html = """<table>
    <tr><td></td><td>2025</td><td style="display: none">2099</td><td>2024</td></tr>
    <tr><td>Revenue</td><td>10</td><td></td><td>9</td></tr>
    </table>"""
    revenue = [c for c in _cells(html) if c.row_label == "Revenue"]
    assert [c.column_header for c in revenue] == ["2025", "2024"]
