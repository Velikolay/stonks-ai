"""A table of blocks, one per segment, keeps each block's heading over its
lines (``_labels_repeated_under_siblings``).

SoFi's "Segment Financials" print "Lending", then "Total interest income",
"Total net revenue" (indented) and "Contribution profit", then "Financial
Services" and the same lines. The "Total" rows and the line after the
indented subtotal had closed the heading, so every block's revenue read as
the company's.
"""

from filings.parsers.doc_tables import Grid, grid_cells

HEADER = ["", "June 30, 2021", "March 31, 2021"]


def _paths(rows, indents):
    """Each (row index, label)'s path, from a table under ``HEADER``."""
    grid = Grid(index=0, rows=[HEADER, *rows], indents=[0, *indents])
    return {(c.row_index, c.row_label): c.row_path for c in grid_cells(grid)}


def test_a_heading_stays_over_the_lines_another_block_prints_too():
    paths = _paths(
        [
            ["Lending", "", ""],
            ["Total interest income", "83", "81"],
            ["Total noninterest income", "109", "96"],
            ["Total net revenue", "166", "147"],
            ["Adjusted net revenue", "172", "168"],
            ["Contribution profit", "89", "87"],
            ["Financial Services", "", ""],
            ["Total interest income", "1", "1"],
            ["Total noninterest income", "16", "6"],
            ["Total net revenue", "17", "6"],
            ["Contribution profit", "-24", "-35"],
            ["Consolidated", "", ""],
            ["Total interest income", "84", "82"],
            ["Total noninterest income", "125", "102"],
            ["Total net revenue", "231", "195"],
            ["Adjusted net revenue", "237", "216"],
        ],
        [0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 0, 0, 0, 0, 1, 0],
    )
    assert paths[(2, "Total interest income")] == "Lending"
    assert paths[(4, "Total net revenue")] == "Lending"
    assert paths[(5, "Adjusted net revenue")] == "Lending"
    assert paths[(6, "Contribution profit")] == "Lending"
    assert paths[(10, "Total net revenue")] == "Financial Services"
    assert paths[(11, "Contribution profit")] == "Financial Services"
    assert paths[(15, "Total net revenue")] == "Consolidated"
    assert paths[(16, "Adjusted net revenue")] == "Consolidated"


def test_a_line_no_other_block_prints_still_closes_the_heading():
    """After the indented subtotal, a line only this block prints is back at
    the heading's indent and closes it, as before."""
    paths = _paths(
        [
            ["Lending", "", ""],
            ["Total interest income", "83", "81"],
            ["Total noninterest income", "83", "66"],
            ["Servicing", "5", "4"],
            ["Total net revenue", "166", "147"],
            ["Contribution margin", "89", "87"],
            ["Technology Platform", "", ""],
            ["Total interest income", "1", "1"],
            ["Total noninterest income", "44", "45"],
            ["Servicing", "0", "0"],
            ["Total net revenue", "45", "46"],
            ["Contribution profit", "13", "15"],
        ],
        [0, 0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 0],
    )
    assert paths[(5, "Total net revenue")] == "Lending"
    assert paths[(6, "Contribution margin")] == ""
    assert paths[(11, "Total net revenue")] == "Technology Platform"


def test_a_statements_total_still_closes_its_section():
    """Sections that share item names ("Other") are no repeated blocks for
    their totals: "Total interest income" closes "Interest income", and
    the line after it is top-level."""
    paths = _paths(
        [
            ["Interest income", "", ""],
            ["Loans", "79", "80"],
            ["Other", "1", "1"],
            ["Total interest income", "80", "81"],
            ["Net interest income", "56", "42"],
            ["Noninterest income", "", ""],
            ["Servicing", "2", "3"],
            ["Other", "20", "4"],
            ["Total noninterest income", "22", "7"],
            ["Total net revenue", "78", "49"],
        ],
        [0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
    )
    assert paths[(3, "Other")] == "Interest income"
    assert paths[(4, "Total interest income")] == "Interest income"
    assert paths[(5, "Net interest income")] == ""
    assert paths[(8, "Other")] == "Noninterest income"
    assert paths[(10, "Total net revenue")] == ""


def test_a_block_repeated_under_the_same_heading_is_no_sibling():
    """Two blocks under one heading name (a statement stacked for two
    periods) do not hold each other open."""
    paths = _paths(
        [
            ["Revenue", "", ""],
            ["Product", "5", "4"],
            ["Total revenue", "5", "4"],
            ["Gross profit", "2", "2"],
            ["Revenue", "", ""],
            ["Product", "9", "8"],
            ["Total revenue", "9", "8"],
        ],
        [0, 1, 0, 0, 0, 1, 0],
    )
    assert paths[(4, "Gross profit")] == ""


def test_sections_sharing_one_total_are_no_blocks():
    """ "Total" under "Revenue" and again under "Expenses" closes each: two
    sections are blocks of one table only where they print three lines
    alike, so the lines after the expenses stay top-level."""
    paths = _paths(
        [
            ["Revenue", "", ""],
            ["United States", "5", "4"],
            ["Non-U.S.", "3", "2"],
            ["Total", "8", "6"],
            ["Expenses", "", ""],
            ["Operating", "2", "2"],
            ["SG&A", "1", "1"],
            ["Total", "3", "3"],
            ["Operating income", "5", "3"],
            ["Effective tax rate", "21", "22"],
        ],
        [0, 1, 1, 0, 0, 1, 1, 0, 0, 0],
    )
    assert paths[(4, "Total")] == ""
    assert paths[(9, "Operating income")] == ""
    assert paths[(10, "Effective tax rate")] == ""


def test_an_indented_subtotal_counts_toward_a_block():
    """A block that prints two lines at its indent and the indented subtotal
    the others print is one of them: its contribution profit stays under
    its heading."""
    paths = _paths(
        [
            ["Lending", "", ""],
            ["Net interest income", "139", "114"],
            ["Total noninterest income", "162", "143"],
            ["Total net revenue", "301", "257"],
            ["Adjusted net revenue", "296", "250"],
            ["Contribution profit", "180", "141"],
            ["Technology Platform", "", ""],
            ["Net interest income (expense)", "0", "0"],
            ["Total noninterest income", "84", "83"],
            ["Total net revenue", "84", "83"],
            ["Contribution profit", "19", "21"],
        ],
        [0, 0, 0, 1, 0, 0, 0, 0, 0, 1, 0],
    )
    assert paths[(10, "Total net revenue")] == "Technology Platform"
    assert paths[(11, "Contribution profit")] == "Technology Platform"


def test_blocks_compare_lines_without_a_trailing_parenthetical():
    """One block's "Total noninterest income (loss)" is another's "Total
    noninterest income": the second block's lines stay under its heading."""
    paths = _paths(
        [
            ["Lending", "", ""],
            ["Total interest income", "91", "83"],
            ["Total noninterest income (loss)", "138", "109"],
            ["Total net revenue", "210", "166"],
            ["Contribution profit (loss)", "117", "89"],
            ["Technology Platform", "", ""],
            ["Total interest income (expense)", "0", "0"],
            ["Total noninterest income", "50", "45"],
            ["Total net revenue", "50", "45"],
            ["Contribution profit", "15", "13"],
        ],
        [0, 0, 0, 1, 0, 0, 0, 0, 1, 0],
    )
    assert paths[(8, "Total noninterest income")] == "Technology Platform"
    assert paths[(9, "Total net revenue")] == "Technology Platform"
    assert paths[(10, "Contribution profit")] == "Technology Platform"
