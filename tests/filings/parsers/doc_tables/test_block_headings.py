"""A table's first row can head its sections (``_is_block_heading``).

"Revenue" over "Segments" over the segments' rows names the block; "Assets"
over "Current assets", then "Non-current assets", heads both. A section
deeper in the table never heads another, and a row at the heading's own
indent is in none of its sections.
"""

from filings.parsers.doc_tables import Grid, grid_cells

HEADER = ["", "December 31, 2024", "December 31, 2023"]


def _paths(rows, indents):
    """Each row label's path, from a table under ``HEADER``."""
    grid = Grid(index=0, rows=[HEADER, *rows], indents=[0, *indents])
    return {c.row_label: c.row_path for c in grid_cells(grid)}


def test_a_heading_stays_over_each_sub_section_at_its_indent():
    paths = _paths(
        [
            ["Assets", "", ""],
            ["Current assets", "", ""],
            ["Cash", "10", "9"],
            ["Non-current assets", "", ""],
            ["Goodwill", "5", "5"],
            ["Total assets", "15", "14"],
        ],
        [0, 0, 1, 0, 1, 0],
    )
    assert paths["Cash"] == "Assets > Current assets"
    assert paths["Goodwill"] == "Assets > Non-current assets"
    assert paths["Total assets"] == "", "a row at the heading's indent"


def test_rows_at_the_headings_indent_are_in_none_of_its_sections():
    """Microsoft's reconciling row and the total read alike, top-level, as
    a statement's lines under "Statements of Operations Data" do."""
    paths = _paths(
        [
            ["Revenue", "", ""],
            ["Segments", "", ""],
            ["Client", "3", "2"],
            ["Server", "2", "2"],
            ["Corporate", "1", "1"],
            ["Total revenue", "6", "5"],
        ],
        [0, 0, 1, 1, 0, 0],
    )
    assert paths["Client"] == "Revenue > Segments"
    assert paths["Corporate"] == paths["Total revenue"] == ""


def test_a_section_another_follows_closes_the_heading_and_heads_nothing():
    paths = _paths(
        [
            ["Assets", "", ""],
            ["Current assets", "", ""],
            ["Cash", "10", "9"],
            ["Total assets", "10", "9"],
            ["Liabilities and equity", "", ""],
            ["Current liabilities", "", ""],
            ["Payables", "4", "3"],
        ],
        [0, 0, 1, 0, 0, 0, 1],
    )
    assert paths["Cash"] == "Assets > Current assets"
    assert paths["Payables"] == "Current liabilities"


def test_a_section_after_a_repeated_header_heads_nothing():
    """A page break repeats the column header; the caption after it is no
    table's first row, so equity stays its own section."""
    paths = _paths(
        [
            ["Total liabilities", "20", "18"],
            HEADER,
            ["Commitments and contingencies", "", ""],
            ["Stockholders' equity", "", ""],
            ["Common stock", "1", "1"],
            ["Retained earnings", "30", "25"],
        ],
        [0, 0, 0, 0, 1, 1],
    )
    assert paths["Common stock"] == "Stockholders' equity"
    assert paths["Retained earnings"] == "Stockholders' equity"


def test_the_total_of_the_heading_ends_its_block():
    """A balance sheet that goes from "Total assets" straight to "Current
    liabilities" has no caption to close "Assets"; its total does."""
    paths = _paths(
        [
            ["ASSETS", "", ""],
            ["Current assets", "", ""],
            ["Cash", "10", "9"],
            ["TOTAL ASSETS", "10", "9"],
            ["Current liabilities", "", ""],
            ["Payables", "4", "3"],
        ],
        [0, 0, 1, 0, 0, 1],
    )
    assert paths["TOTAL ASSETS"] == ""
    assert paths["Payables"] == "Current liabilities"


def test_a_row_outside_the_headings_sections_keeps_a_top_level_path():
    """Broadcom's MD&A table: the lines after "Cost of revenue:" close it,
    and the indented total under them is in no section either."""
    paths = _paths(
        [
            ["Statements of Operations Data", "", ""],
            ["Net revenue:", "", ""],
            ["Products", "24", "11"],
            ["Total net revenue", "24", "11"],
            ["Gross margin", "20", "10"],
            ["Research and development", "3", "3"],
            ["Total operating expenses", "4", "4"],
        ],
        [0, 0, 1, 2, 0, 0, 2],
    )
    assert paths["Products"] == "Statements of Operations Data > Net revenue"
    assert paths["Gross margin"] == paths["Total operating expenses"] == ""
