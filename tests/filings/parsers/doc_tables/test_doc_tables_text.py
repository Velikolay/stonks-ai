"""Plain-text exhibits whose tables are aligned with spaces."""

from datetime import date
from decimal import Decimal

from filings.documents.extract import cell_rows
from filings.parsers.doc_tables import document_cells, text_grids

RELEASE = """\
<DOCUMENT>
<TYPE>EX-99.1
Moody's Corporation reported revenue of $357.9 million for the quarter, and
the corporation employs approximately 3,700 people worldwide in 27 countries.



                          Moody's Corporation
           Consolidated Statements of Operations (Unaudited)


                            Three Months Ended     Nine Months Ended
                               September 30,         September 30,
                           --------------------- ---------------------
                              2004       2003       2004       2003
Amounts in millions, except
 per share amounts
------------------------------------------------ ---------------------

Revenue                    $   357.9  $   305.0  $ 1,046.7  $   895.9
------------------------------------------------ ---------------------

Expenses

  Operating, selling,
   general and
   administrative expenses     151.8      135.7      441.2      385.1

  Depreciation and
   amortization                  8.3        8.1       25.3       23.8

                           --------------------- ---------------------
     Total expenses            160.1      143.8      466.5      408.9

------------------------------------------------ ---------------------
Operating income               197.8      161.2      580.2      487.0

  Interest and other non-
   operating expense, net       (3.5)      (7.4)     (14.9)      (3.6)

Earnings per share
 Basic                     $    0.65  $    0.57  $    2.04  $    1.87

 Diluted                   $    0.63  $    0.56  $    2.00  $    1.83
------------------------------------------------ ---------------------
</DOCUMENT>
"""


def _cells():
    return document_cells(RELEASE.encode(), "text")


def test_a_space_aligned_statement_becomes_one_grid():
    (grid,) = text_grids(RELEASE)
    assert grid.title == "Consolidated Statements of Operations (Unaudited)"
    assert "Amounts in millions" in grid.context
    labels = [row[0] for row in grid.rows if row[0]]
    assert labels[:4] == [
        "Revenue",
        "Expenses",
        "Operating, selling, general and administrative expenses",
        "Depreciation and amortization",
    ]
    assert "Interest and other non-operating expense, net" in labels
    # The figures of a sentence above are not a table.
    assert not any("3,700" in cell for row in grid.rows for cell in row)


def test_columns_take_their_periods_and_the_scale_from_the_header():
    revenue = [c for c in _cells() if c.row_label == "Revenue"]
    assert [(c.period_end, c.period_months, c.value) for c in revenue] == [
        (date(2004, 9, 30), 3, Decimal("357.9")),
        (date(2003, 9, 30), 3, Decimal("305.0")),
        (date(2004, 9, 30), 9, Decimal("1046.7")),
        (date(2003, 9, 30), 9, Decimal("895.9")),
    ]
    assert {c.scale for c in revenue} == {Decimal(1_000_000)}
    assert revenue[0].unit == "currency"


def test_parentheses_are_negative_and_sections_nest_rows():
    interest = next(c for c in _cells() if c.row_label.startswith("Interest"))
    assert interest.value == Decimal("-3.5")
    expenses = next(
        c for c in _cells() if c.row_label == "Depreciation and amortization"
    )
    assert expenses.row_path == "Expenses"


def test_basic_and_diluted_are_two_rows_of_one_section():
    eps = [c for c in _cells() if c.row_path == "Earnings per share"]
    assert {c.row_label for c in eps} == {"Basic", "Diluted"}
    assert {c.unit for c in eps} == {"per_share"}
    assert {c.scale for c in eps} == {Decimal(1)}


TITLE_DATED = """\
                          The McGraw-Hill Companies
                             Statements of Income
                  Periods ended September 30, 2004 and 2003

                    (in thousands, except per share data)

     (unaudited)          Three Months                    Nine Months
                      2004       2003   % Change      2004      2003  % Change
                  ---------- ----------  -------  ---------- --------- -------
    Revenue       $1,695,911 $1,602,667   5.8    $3,837,783 $3,605,500   6.4

    Earnings/
     (loss)from
     discontinued
     operations   $      -       $997   N/M         $(587)   $55,769   N/M

    Net income      $324,481   $290,296  11.8      $565,786   $527,726   7.2
    McGraw-Hill
      Education(a)$1,005,353   $986,012   2.0      $323,255   $296,319   9.1
    Information and
     Media Services 187,759    176,130   6.6        23,808     19,311  23.3
"""


def test_a_title_dates_columns_headed_by_years_beside_a_note():
    cells = document_cells(TITLE_DATED.encode(), "text")
    revenue = [
        c
        for c in cells
        if c.row_label == "Revenue" and c.period_end and c.column_kind == "period"
    ]
    assert [(c.period_end, c.period_months, c.value) for c in revenue] == [
        (date(2004, 9, 30), 3, Decimal("1695911")),
        (date(2003, 9, 30), 3, Decimal("1602667")),
        (date(2004, 9, 30), 9, Decimal("3837783")),
        (date(2003, 9, 30), 9, Decimal("3605500")),
    ]
    assert {c.scale for c in revenue} == {Decimal(1000)}
    # "N/M" is a printed value, so the table goes on past it.
    assert any(c.row_label == "Net income" and c.period_end for c in cells)
    labels = {c.row_label for c in cells}
    # A label printed against its first value keeps only its words.
    assert {"McGraw-Hill Education", "Information and Media Services"} <= labels


def test_a_text_exhibit_yields_document_cells():
    rows = cell_rows(1, 16, "https://example.com/ex99.txt", RELEASE.encode(), "text")
    assert len(rows) == len(_cells()) > 20
    # A text exhibit that carries HTML markup is still read as HTML.
    html = (
        b"<html><body><table><tr><td>Revenue</td><td>5</td></tr></table></body></html>"
    )
    assert document_cells(html, "text") == document_cells(html, "html")


def test_a_windows_1252_exhibit_keeps_its_quotes():
    from filings.parsers.doc_tables.html import html_grids

    data = (
        "<html><body><table><tr><td>Members’ net revenue</td><td>1,234</td></tr>"
        "<tr><td>Total</td><td>2,345</td></tr></table></body></html>"
    ).encode("cp1252")
    (grid,) = html_grids(data)
    assert "Members’ net revenue" in str(grid)


def test_a_span_centred_over_a_rule_heads_every_column_the_rule_spans():
    """McGraw-Hill's 2004 releases center "Three Months" over a rule across
    both years, its words over the second year alone."""
    text = (
        "                           The McGraw-Hill Companies\n"
        "                              Statements of Income\n"
        "                     Periods ended March 31, 2004 and 2003\n"
        "\n"
        "                     (in thousands, except per share data)\n"
        "\n"
        "       (unaudited)                                     Three Months\n"
        "                                              -----------------------------\n"
        "\n"
        "                                               2004         2003    % Change\n"
        "                                              ------       ------   --------\n"
        "\n"
        "       Operating revenue                   $ 911,575     $ 830,814      9.7\n"
        "\n"
        "       Income from operations                 91,048        65,952     38.1\n"
    )
    cells = [
        c
        for c in document_cells(text.encode(), "text")
        if c.row_label == "Operating revenue"
    ]
    assert [(c.period_end, c.period_months, c.column_kind, c.value) for c in cells] == [
        (date(2004, 3, 31), 3, "period", Decimal("911575")),
        (date(2003, 3, 31), 3, "period", Decimal("830814")),
        (date(2004, 3, 31), 3, "yoy", Decimal("9.7")),
    ]


def test_a_span_two_lines_above_its_rule_heads_every_column_the_rule_spans():
    """Moody's reconciliations print the span and the day over one rule."""
    text = (
        "      Reconciliation to Non-GAAP Financial Measures (Unaudited)\n"
        "\n"
        "                                            Three Months Ended\n"
        "                                             December 31, 2005\n"
        "                                     ---------------------------------\n"
        "Amounts in millions, except per\n"
        " share amounts\n"
        "\n"
        "                                                             Non-GAAP\n"
        "                                        As                   Financial\n"
        "                                     Reported Adjustments    Measures*\n"
        "                                     -------- -----------    ---------\n"
        "\n"
        "Revenue                              $  509.6                $  509.6\n"
        "Diluted earnings per share           $   0.50   $  0.02      $   0.52\n"
    )
    cells = [
        c
        for c in document_cells(text.encode(), "text")
        if c.row_label == "Diluted earnings per share"
    ]
    assert {(c.period_end, c.period_months) for c in cells} == {(date(2005, 12, 31), 3)}
