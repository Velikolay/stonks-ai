"""Tables in a slide deck's hidden text layer (``slides.py``), on snippets
shaped like Tesla's quarterly updates on EDGAR: an image per slide and its
text in 1pt white type."""

from filings.parsers.doc_tables import document_cells
from filings.parsers.doc_tables.slides import slide_grids

HIDDEN = '<font size="1" style="font-size:1pt;color:white">{}</font>'


def _deck(*slides: str) -> bytes:
    body = "".join(
        f'<div><img src="slide{k}.jpg">{HIDDEN.format(text)}</div>'
        for k, text in enumerate(slides)
    )
    return f"<html><body>{body}</body></html>".encode()


def _cells(*slides: str):
    return document_cells(_deck(*slides), "html")


OPERATIONAL = (
    "Q3-2023 Q4-2023 Q1-2024 Q2-2024 Q3-2024 YoY "
    "Model 3/Y production 416,800 476,777 412,376 386,576 443,668 6% "
    "Total deliveries 435,059 484,507 386,810 443,956 462,890 6% "
    "Storage deployed (GWh) 4.0 3.2 4.1 9.4 6.9 75% "
    "(1)Days of supply is calculated by dividing new vehicle ending inventory "
    "by the relevant quarter's deliveries. "
    "O P E R A T I O N A L&#160;&#160; S U M M A R Y (Unaudited) 6"
)


def test_a_slide_table_is_read_from_the_hidden_text():
    cells = _cells(OPERATIONAL)
    deliveries = [c for c in cells if c.row_label == "Total deliveries"]
    assert [
        (c.fiscal_label, c.value) for c in deliveries if c.column_kind == "period"
    ] == [
        ("Q3 2023", 435059),
        ("Q4 2023", 484507),
        ("Q1 2024", 386810),
        ("Q2 2024", 443956),
        ("Q3 2024", 462890),
    ]
    change = [c for c in deliveries if c.column_header == "YoY"]
    assert [(c.column_kind, c.unit) for c in change] == [("change", "percent")]
    assert {c.table_title for c in cells} == {"OPERATIONAL SUMMARY"}
    model = [c for c in cells if c.row_label == "Model 3/Y production"]
    assert model[0].value == 416800


def test_a_heading_run_into_a_row_heads_the_rows_and_a_page_number_ends_them():
    statement = (
        "In millions of USD Q1-2024 Q2-2024 Q3-2024 "
        "REVENUES Automotive sales 16,460 18,530 18,831 "
        "Total revenues 21,301 25,500 25,182 "
        "COST OF REVENUES Automotive sales 13,897 15,962 15,743 23"
    )
    cells = [c for c in _cells(statement) if c.fiscal_label == "Q3 2024"]
    assert [(c.row_path, c.row_label, c.value, c.scale) for c in cells] == [
        ("REVENUES", "Automotive sales", 18831, 1_000_000),
        ("REVENUES", "Total revenues", 25182, 1_000_000),
        ("COST OF REVENUES", "Automotive sales", 15743, 1_000_000),
    ]


def test_columns_that_cannot_be_told_apart_are_not_read():
    """A repeated period (TSMC's actual beside its guidance), an "Amount |
    %" pair, and a row that leaves a column blank end the table before any
    figure is misplaced."""
    repeated = (
        "3Q26 3Q26 2Q26 3Q25 Guidance "
        "Net Revenue 1,494.24 1,270.38 989.92 +17.6% +50.9%"
    )
    # Its last three periods are no header either: three figures under them
    # would be the first three columns'.
    exact = "3Q26 3Q26 2Q26 3Q25 Net Revenue 1,600.00 1,494.24 1,270.38 next"
    assert _cells(exact) == []
    pairs = (
        "3Q26 2Q26 3Q25 Amount % Amount % Amount % "
        "Accounts Receivable 483.56 4.8 % 440.92 4.7 % 307.81 4.2 %"
    )
    assert _cells(repeated) == [] and _cells(pairs) == []
    blank = (
        "Q1-2024 Q2-2024 Q3-2024 "
        "Total revenues 21,301 25,500 25,182 "
        "Restructuring 622 55 Gross profit 3,696 4,578 4,997"
    )
    assert {c.row_label for c in _cells(blank)} == {"Total revenues"}


def test_the_hidden_text_is_not_read_where_the_document_prints_its_tables():
    """TSMC's releases print their tables and repeat them in a hidden layer."""
    table = (
        "<table><tr><td></td><td>Q3-2024</td></tr>"
        "<tr><td>Total deliveries</td><td>462,890</td></tr></table>"
    )
    data = _deck(OPERATIONAL).replace(b"<body>", b"<body>" + table.encode())
    cells = document_cells(data, "html")
    assert [(c.row_label, c.value) for c in cells] == [("Total deliveries", 462890)]


def test_a_block_printed_twice_is_read_once():
    cells = _cells(OPERATIONAL, OPERATIONAL)
    assert len([c for c in cells if c.row_label == "Total deliveries"]) == 6


def test_a_row_printing_only_its_change_is_skipped():
    """Tesla's Q3 2026 letter prints its margins' change and not their
    quarters: "Total GAAP gross margin 160 bp", then the next row."""
    summary = (
        "Q3-2025 Q4-2025 Q1-2026 Q2-2026 Q3-2026 YoY "
        "Total gross profit 5,054 5,009 4,720 4,751 5,494 "
        "Total GAAP gross margin 160 bp "
        "Operating expenses 3,430 3,600 3,779 4,353 4,776 - "
        "Model 3/Y production 435,826 422,652 394,611 442,936 457,387"
    )
    cells = [c for c in _cells(summary) if c.fiscal_label == "Q3 2026"]
    assert [(c.row_label, c.value) for c in cells] == [
        ("Total gross profit", 5494),
        ("Operating expenses", 4776),
        ("Model 3/Y production", 457387),
    ]


def test_a_footnote_mark_after_a_label_is_no_figure():
    """Tesla's reconciliations print "(1)" after a label: read as a figure,
    each quarter took the one before it and the last read as a page
    number. A negative first figure, where the count is exact, stays."""
    reconciliation = (
        "In millions of USD Q4-2024 Q1-2025 Q2-2025 Q3-2025 Q4-2025 "
        "Net income attributable to common stockholders (GAAP) (1) "
        "2,128 409 1,172 1,373 840 "
        "Adjusted EBITDA (1) (2) 4,333 2,814 3,401 4,227 4,154 "
        "Digital assets (gain) loss, net of tax (270) 97 (222) (62) 239 "
        "Restructuring and other (12) 97 (22) (6) 39 "
        "Stock-based compensation expense 249 428 443 459 682"
    )
    cells = _cells(reconciliation)
    by_row = {}
    for c in cells:
        by_row.setdefault(c.row_label, []).append(c.value)
    assert by_row["Net income attributable to common stockholders (GAAP)"] == [
        2128,
        409,
        1172,
        1373,
        840,
    ]
    assert by_row["Adjusted EBITDA"] == [4333, 2814, 3401, 4227, 4154]
    assert by_row["Restructuring and other"] == [-12, 97, -22, -6, 39]
    assert by_row["Digital assets (gain) loss, net of tax"] == [
        -270,
        97,
        -222,
        -62,
        239,
    ]


def test_a_figure_split_in_the_text_is_no_page_number():
    """ASML's 2009 slides set "555" apart as "55 5": after a bare figure of
    three digits or fewer, a lone short figure may be its end, so the row
    is not read rather than read short."""
    statement = "M€ Q1 09 Q2 09 Q3 09 Net Sales 184 277 55 5 " "Gross profit 12 34 191"
    assert not [c for c in _cells(statement) if c.row_label == "Net Sales"]


def test_a_change_header_that_starts_a_label_is_the_label():
    """Walmart's decks open their first row with "Y/Y Change": no change
    column, and the row keeps its whole label."""
    cells = _cells("Q1 FY25 Q2 FY25 Q3 FY25 Y/Y Change in net sales 4.8% 4.2% 5.5% 9")
    assert {(c.row_label, c.column_kind) for c in cells} == {
        ("Y/Y Change in net sales", "period")
    }


def test_capitals_that_name_a_line_are_no_heading_and_diluted_takes_the_basic_words():
    """ "EBITDA Margin" and AMD's "TTM GAAP Net Income" are one label each,
    and Tesla's "Diluted" row under "... per share ... Basic" is that
    line's, per share."""
    statement = (
        "In millions of USD or shares as applicable, except per share data "
        "Q1-2024 Q2-2024 Q3-2024 "
        "Net income per share of common stock attributable to common "
        "stockholders Basic 0.37 0.46 0.68 Diluted 0.34 0.42 0.62 "
        "Adjusted EBITDA 3,384 3,674 4,224 "
        "EBITDA Margin 16.0% 14.4% 16.8% "
        "TTM GAAP Net Income 1,100 1,200 1,300 23"
    )
    cells = [c for c in _cells(statement) if c.fiscal_label == "Q3 2024"]
    assert [(c.row_path, c.row_label, c.unit) for c in cells] == [
        (
            "",
            "Net income per share of common stock attributable to common "
            "stockholders Basic",
            "per_share",
        ),
        (
            "",
            "Net income per share of common stock attributable to common "
            "stockholders Diluted",
            "per_share",
        ),
        ("", "Adjusted EBITDA", "currency"),
        ("", "EBITDA Margin", "percent"),
        ("", "TTM GAAP Net Income", "currency"),
    ]


def test_a_header_printed_again_ends_the_table():
    """ASML's annual report runs its tables' headers into one text: the
    header again is the next table's, not a row of three figures."""
    text = (
        "Average number of payroll employees in FTEs 2018 2019 2020 "
        "Total 23,247 24,900 27,000 "
        "Year ended December 31 (€, in millions) 2018 2019 2020 "
        "Net sales 10,944 11,820 13,979 8"
    )
    grids = slide_grids(_deck(text))
    assert [(g.context, [r[0] for r in g.rows]) for g in grids] == [
        ("Average number of payroll employees in FTEs", ["", "Total"]),
        ("Year ended December 31 (€, in millions)", ["", "Net sales"]),
    ]


def test_a_white_background_is_no_hidden_text():
    """TSMC's 20-F sets its body on a white background: its text is no
    slide's."""
    body = OPERATIONAL.replace("&#160;", " ")
    data = f'<html><body style="background-color:white"><p>{body}</p></body></html>'
    assert document_cells(data.encode(), "html") == []


def test_a_parenthesised_figure_with_a_unit_is_a_figure():
    """Walmart's decks print a decline in basis points as "(4) bps"."""
    cells = _cells(
        "Q1 FY25 Q2 FY25 Q3 FY25 Gross profit rate (4) bps (19) bps 12 bps "
        "Operating income 7,100 7,900 6,700 9"
    )
    rate = [c for c in cells if c.row_label == "Gross profit rate"]
    assert [(c.value, c.unit) for c in rate] == [(-4, "bps"), (-19, "bps"), (12, "bps")]
