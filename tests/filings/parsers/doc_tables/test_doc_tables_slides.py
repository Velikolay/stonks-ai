"""Tables in a slide deck's hidden text layer (``slides.py``), on snippets
shaped like Tesla's quarterly updates on EDGAR: an image per slide and its
text in 1pt white type."""

from decimal import Decimal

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
    # The one pair a year apart dates it (parser 45): Q3 2024 over Q3 2023.
    assert [(c.column_kind, c.unit, c.fiscal_label) for c in change] == [
        ("yoy", "percent", "Q3 2024")
    ]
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
    """A repeated period (TSMC's actual beside its guidance) and an "Amount
    | %" pair with no total to check its shares by are not read, and a row
    that leaves a column blank is skipped, never read short (parser 46: it
    had ended the table)."""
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
    assert {c.row_label for c in _cells(blank)} == {"Total revenues", "Gross profit"}


def test_the_hidden_rows_the_document_prints_in_its_tables_are_not_read():
    """TSMC's releases print their tables and repeat them in a hidden layer:
    a hidden row whose figures, half of them or more, the document's own
    tables print is left out. Tesla's Q4 2016 letter prints its key metrics
    in the hidden layer alone, beside tables of other rows, and they are
    read (parser 46: the layer had been left out whole)."""
    table = (
        "<table><tr><td></td><td>Q1-2024</td><td>Q2-2024</td><td>Q3-2024</td></tr>"
        "<tr><td>Total deliveries</td><td>386,810</td><td>443,956</td>"
        "<td>462,890</td></tr></table>"
    )
    data = _deck(OPERATIONAL).replace(b"<body>", b"<body>" + table.encode())
    cells = document_cells(data, "html")
    deliveries = [c for c in cells if c.row_label == "Total deliveries"]
    assert [c.value for c in deliveries] == [386810, 443956, 462890]
    assert {c.row_label for c in cells} == {
        "Total deliveries",
        "Model 3/Y production",
        "Storage deployed (GWh)",
    }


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


def _lines(*lines: str) -> bytes:
    """A slide whose text is a white ``font`` per line, as TSMC's decks to
    2019 print it, after the slide's image."""
    body = "".join(
        f'<p style="margin-top:0px"><font size="1" color="#FFFFFF">{line}</font></p>'
        for line in lines
    )
    return f'<html><body><img src="slide.jpg">{body}<hr></body></html>'.encode()


CASH_FLOWS = (
    "Cash Flows TSMC",
    "(In NT$ billions) 4Q16 3Q16 4Q15",
    "Beginning Balance 463.97 622.36 515.73",
    "Cash from operating activities 185.22 126.41 144.67 Capital expenditures "
    "(112.54)&nbsp;(103.78)&nbsp;(84.52)",
    "Ending Balance 541.25 463.97 562.69",
    "(1)",
    "Free Cash Flow 72.68 22.63 60.15",
    "(1) Free cash flow = Cash from operating activities &#150; Capital expenditures",
    "&copy; 2017 TSMC, Ltd",
)


def test_white_type_by_attribute_is_read_one_slide_at_a_time():
    """TSMC's January 2017 deck sets each line of a slide in its own
    ``<font color="#FFFFFF">``: the lines are one text, and the footnote mark
    between two rows, which the slide explains below, ends no table."""
    cells = document_cells(_lines(*CASH_FLOWS), "html")
    by_row = {}
    for c in cells:
        by_row.setdefault(c.row_label, []).append((c.fiscal_label, c.value))
    assert by_row["Capital expenditures"] == [
        ("Q4 2016", Decimal("-112.54")),
        ("Q3 2016", Decimal("-103.78")),
        ("Q4 2015", Decimal("-84.52")),
    ]
    assert by_row["Free Cash Flow"][0] == ("Q4 2016", Decimal("72.68"))
    assert {c.scale for c in cells} == {1_000_000_000}


def test_an_image_parts_two_slides_texts():
    first = _lines("(In NT$ billions) 4Q16 3Q16 4Q15", "Beginning Balance 1.00 2.00")
    second = _lines("3.00 Ending Balance 4.00 5.00 6.00")
    data = first.replace(b"</body></html>", b"") + second.replace(b"<html><body>", b"")
    assert document_cells(data, "html") == []


def test_a_negative_figure_past_the_columns_is_no_footnote_mark():
    """ASML's 2019 deck prints its footnote mark bare ("Free cash flow 1 619
    ..."): the row has a figure more than its columns, and "(41)" is no mark,
    so the table ends there rather than shift the next row."""
    text = (
        "Q2 2018 Q3 2018 Q4 2018 Q1 2019 Q2 2019 "
        "Net income 584 680 788 355 476 "
        "Free cash flow 1 619 352 1,442 (714) (41) "
        "Cash and cash equivalents and short-term investments "
        "2,980 2,948 4,034 3,275 2,335"
    )
    assert {c.row_label for c in _cells(text)} == {"Net income"}


SUMMARY = (
    "Selected Items from Statements of Comprehensive Income 3Q23 (In NT$ "
    "billions unless otherwise noted) Guidance "
    "Net Revenue (US$ billions) 17.28 16.7-17.5 15.68 20.23 +10.2% -14.6% "
    "Net Revenue 546.73 480.84 613.14 +13.7% -10.8% "
    "Gross Margin 54.3% 51.5%-53.5% 54.1% 60.4% +0.2 ppt -6.1 ppts "
    "Operating Expenses (68.70) (58.19) (60.19) +18.1% +14.2% "
    "Operating Margin 41.7% 38%-40% 42.0% 50.6% -0.3 ppt -8.9 ppts "
    "Non-Operating Items 13.87 12.72 6.37 +9.1% +117.9% "
    'Shipment (Kpcs, 12"-equiv. Wafer) 2,902 2,916 3,974 -0.5% -27.0% '
    "* Diluted weighted average outstanding shares were 25,929mn units in 3Q23 "
    "3Q23 2Q23 3Q22 3Q23 Over 2Q23 3Q23 Over 3Q22"
)


def test_results_beside_their_guidance_are_read_by_their_changes():
    """TSMC's summary slide prints the quarter, its guidance, the quarter
    before and the year-ago quarter, then the changes to each; its text sets
    the headers after the rows and the guidance's apart. Each row's changes
    check where its figures go, and a range is the guidance's."""
    cells = _cells(SUMMARY)
    opex = [c for c in cells if c.row_label == "Operating Expenses"]
    assert [(c.fiscal_label, c.column_kind, c.value) for c in opex] == [
        ("Q3 2023", "period", Decimal("-68.70")),
        ("Q2 2023", "period", Decimal("-58.19")),
        ("Q3 2022", "period", Decimal("-60.19")),
    ]
    margin = [c for c in cells if c.row_label == "Gross Margin"]
    assert [(c.column_header, c.column_kind, c.value) for c in margin] == [
        ("3Q23", "period", Decimal("54.3")),
        ("3Q23 Guidance", "forecast", Decimal("51.5")),
        ("2Q23", "period", Decimal("54.1")),
        ("3Q22", "period", Decimal("60.4")),
    ]
    shipments = [c.value for c in cells if c.row_label.startswith("Shipment")]
    assert shipments == [2902, 2916, 3974]


def test_results_whose_changes_do_not_follow_are_not_read():
    """Where a slide printed its guidance after the periods, the second
    figure is no guidance: no row's changes follow from the figures as read,
    and nothing is. A row whose own change is misprinted ("-40ppts." for
    -4.0) is left out alone, periods out of order are no header, and two
    guidance columns cannot be told apart."""
    late = (
        "3Q23 (In NT$ billions) Guidance "
        "Net Revenue 546.73 480.84 613.14 540-550 +13.7% -10.8% "
        "Operating Expenses (68.70) (58.19) (60.19) +18.1% +14.2% "
        "EPS (NT Dollar) 8.14 7.01 10.83 8.00-8.20 +16.1% -24.9% "
        "Gross Margin 54.3% 54.1% 60.4% 51.5%-53.5% +0.2 ppt -6.1 ppts "
        "3Q23 2Q23 3Q22 3Q23 Over 2Q23 3Q23 Over 3Q22"
    )
    assert _cells(late) == []
    misprinted = SUMMARY.replace("+0.2 ppt -6.1 ppts", "-40ppts. -27ppts.")
    labels = {c.row_label for c in _cells(misprinted)}
    assert "Gross Margin" not in labels and "Operating Expenses" in labels
    # TSMC's July 2019 deck breaks a row's figures ("43.0% 43. 0% -45.0%"):
    # the rows after it are read.
    broken = SUMMARY.replace("54.3% 51.5%-53.5%", "54.3% 51. 5% -53.5%")
    assert "Operating Expenses" in {c.row_label for c in _cells(broken)}
    swapped = SUMMARY.replace("3Q23 2Q23 3Q22 3Q23 Over", "3Q23 3Q22 2Q23 3Q23 Over")
    twice = SUMMARY.replace("Guidance", "Guidance Guidance (revised)")
    assert _cells(swapped) == [] and _cells(twice) == []


def test_a_pie_charts_shares_are_read_under_its_period():
    """TSMC's decks print "Revenue by Platform" as a pie: the period and
    measure, then each label and its share, which add up to 100."""
    text = (
        "2Q20 Revenue by Platform Smartphone 47% Automotive 4% HPC 33% DCE 5% "
        "Others 3% IoT 8% Smartphone Automotive"
    )
    cells = _cells(text)
    assert [(c.row_label, c.fiscal_label, c.value, c.unit) for c in cells][:3] == [
        ("Smartphone", "Q2 2020", 47, "percent"),
        ("Automotive", "Q2 2020", 4, "percent"),
        ("HPC", "Q2 2020", 33, "percent"),
    ]
    assert {c.table_title for c in cells} == {"2Q20 Revenue by Platform"}


def test_a_pies_legend_and_another_charts_rates_are_no_labels():
    text = (
        "1Q24 Revenue by Platform +3% -16% +5% +0% +33% -8% Growth Rate by "
        "Platform (QoQ) Automotive 6% DCE 2% Others 2% IoT 6% Smartphone "
        "Automotive OthersHPC IoT DCE HPC 46% Smartphone 38%"
    )
    shares = {c.row_label: c.value for c in _cells(text)}
    assert shares == {
        "Automotive": 6,
        "DCE": 2,
        "Others": 2,
        "IoT": 6,
        "HPC": 46,
        "Smartphone": 38,
    }


def test_shares_the_text_crossed_or_that_miss_100_are_not_read():
    """TSMC's 2013 decks print a share before its label ("Computer 7% 16%
    Communication 57%"); a share run into a label ("2%90nm") loses one; and
    shares that add up to 80 are no pie."""
    crossed = (
        "2Q13 Revenue by Application Industrial/Standard Consumer 20% Computer "
        "7% 16% Communication 57%"
    )
    glued = "2Q24 Revenue by Technology 0.11/0.13um 2%90nm 1% 3nm 15% 5nm 35% 7nm 47%"
    short = "2Q20 Revenue by Platform Smartphone 47% HPC 33%"
    assert _cells(crossed) == [] and _cells(glued) == [] and _cells(short) == []


def _placed(*slides: list[tuple[int, int, str]]) -> bytes:
    """Slides whose text is placed piece by piece on the page, as TSMC's
    October 2012 deck prints them: one table cell per slide."""
    cells = "".join(
        "<tr><td>"
        + "".join(
            f"<div style='position:absolute;left:{x}px;top:{y}px;'>{text}</div>"
            for x, y, text in pieces
        )
        + "</td></tr>"
        for pieces in slides
    )
    return f"<html><body><table>{cells}</table></body></html>".encode()


def test_text_placed_on_the_page_is_read_line_by_line():
    """Pieces are read from the top, each line from the left, one slide at
    a time; a piece a pixel or two lower is on the same line."""
    cash_flows = [
        (82, 100, "Cash Flows"),
        (612, 143, "2Q12"),
        (512, 143, "3Q12"),
        (712, 143, "3Q11"),
        (82, 163, "(In NT billions)"),
        (140, 193, "Beginning Balance"),
        (520, 194, "178.44"),
        (620, 193, "170.82"),
        (720, 192, "150.98"),
        (140, 223, "Free Cash Flow"),
        (520, 223, "(1.70)"),
        (620, 223, "10.50"),
        (720, 223, "17.16"),
    ]
    other = [(100, 143, "1Q12 2Q12 3Q12"), (100, 193, "Beginning Balance 1 2 3")]
    cells = document_cells(_placed(cash_flows, other), "html")
    fcf = [(c.fiscal_label, c.value) for c in cells if c.row_label == "Free Cash Flow"]
    assert fcf == [
        ("Q3 2012", Decimal("-1.70")),
        ("Q2 2012", Decimal("10.50")),
        ("Q3 2011", Decimal("17.16")),
    ]
    assert len({c.table_index for c in cells}) == 2


def test_a_figure_past_the_columns_is_no_mark_where_the_slide_explains_none():
    """A row with one figure more than its columns keeps the table only where
    the slide prints that mark again as a mark or before a footnote's text.
    Here the other "(1)" is a figure of the Other row, so the table is not
    read, as before parser 44."""
    text = "Q1-2023 Q2-2023 Q3-2023 Revenue 10 20 30 (1) Cost 4 5 6 Other (1) 2 3"
    assert _cells(text) == []
    explained = (
        "Q1-2023 Q2-2023 Q3-2023 Revenue 10 20 30 (1) Cost 4 5 6 "
        "Other 1 2 3 (1) Revenue excludes credits sold to other manufacturers"
    )
    rows = {c.row_label for c in _cells(explained)}
    assert {"Revenue", "Cost", "Other"} <= rows


def test_a_placed_piece_inside_another_or_under_hidden_text_is_read_once():
    """A placed piece inside a placed element is part of that element's
    text, and one under a hidden element is read with the hidden text: each
    is read once, in one order."""
    from lxml import html as lxml_html

    from filings.parsers.doc_tables import slides

    at = "position:absolute;left:{}px;top:{}px"
    doc = (
        "<html><body><div>"
        f'<div style="{at.format(100, 10)}">'
        f'<span style="{at.format(200, 10)}">2Q12</span> '
        f'<span style="{at.format(100, 10)}">3Q12</span></div></div>'
        '<div style="font-size:1pt;color:white">'
        f'<div style="{at.format(50, 50)}">hidden 9 9</div></div>'
        "</body></html>"
    )
    root = lxml_html.document_fromstring(doc)
    assert list(slides._placed_texts(root)) == [("2Q12 3Q12", [])]


def test_a_row_left_short_is_skipped_where_whole_rows_follow():
    """Tesla's Q3 2026 update prints its regulatory credits' share of the
    margin for two quarters only; the non-GAAP margin after it prints every
    quarter. A chart's series named by a quarter ("Q3" short of its last
    year) ends the table as before, since its blank column is the latest."""
    text = (
        "Q3-2025 Q4-2025 Q1-2026 Q2-2026 Q3-2026 "
        "Automotive gross margin (GAAP) 17.0% 20.4% 21.1% 16.9% 18.5% "
        "Less: Total regulatory credit revenue recognized 0.6% 0.4% "
        "Automotive gross margin excluding regulatory credit sales (non-GAAP) "
        "15.4% 17.9% 19.2% 16.3% 18.1% 30"
    )
    margin = [
        (c.fiscal_label, c.value)
        for c in _cells(text)
        if c.row_label.endswith("(non-GAAP)")
    ]
    assert margin[-1] == ("Q3 2026", Decimal("18.1")) and len(margin) == 5
    assert not [c for c in _cells(text) if c.row_label.startswith("Less")]
    chart = (
        "2005 2006 2007 2008 2009 2010 Q1 685 629 949 919 183 742 "
        "Q3 533 958 934 697 555 Q4 548 1053 955 494 581 2369 Total"
    )
    assert {c.row_label for c in _cells(chart)} == {"Q1"}


def test_two_periods_are_read_where_each_rows_change_follows():
    """TSMC's fourth-quarter decks print the year beside the year before and
    the change. Two figures and a change fit any two columns, so each row's
    change must follow from its figures, two rows at least, and a row whose
    change cannot be told is left out (Mastercard's 2011 deck, whose text
    sets "$" apart: "Net revenue $ 1,438 $ 1,299 10.7%"). A scale after the
    header is the table's, not its first row's."""
    text = (
        "2025 Financial Highlights 2025 2024 YoY (In NT$ billions unless "
        "otherwise noted) Net Revenue 3,809.05 2,894.31 +31.6% "
        "Gross Margin 59.9% 56.1% +3.8ppts "
        "EPS - Diluted (NT$) 66.25 45.25 46.4% "
        "Cash Dividends 466.78 363.05 NM "
        "Capital Expenditures 1,272.41 956.01 +13.1%"
    )
    cells = _cells(text)
    assert sorted({c.row_label for c in cells}) == [
        "EPS - Diluted (NT$)",
        "Gross Margin",
        "Net Revenue",
    ]
    revenue = [c for c in cells if c.row_label == "Net Revenue"]
    assert [(c.fiscal_label, c.value, c.scale) for c in revenue[:2]] == [
        ("FY 2025", Decimal("3809.05"), 1_000_000_000),
        ("FY 2024", Decimal("2894.31"), 1_000_000_000),
    ]
    one_fits = "2025 2024 YoY Net Revenue 3,809.05 2,894.31 +31.6% Other 50 40 9%"
    assert _cells(one_fits) == []
    no_change = "Revenue (NT$B) 1Q16 2Q16 QoQ +0% Computer 150 0 Consumer 150 0"
    assert _cells(no_change) == []


def test_an_amount_and_its_share_are_read_for_the_amount():
    """TSMC's balance sheet slide prints each quarter's amount beside its
    share of total assets. A row is read where each share is its amount's
    share of the total row's, within a unit of the share's last digit; the
    decks from 2023 print the periods after the rows."""
    rows = (
        "Cash & Marketable Securities 1,589.19 31.6% 1,561.49 31.4% 1,282.06 32.1% "
        "Accounts Receivable 148.05 2.9% 231.34 4.7% 213.43 5.3% "
        "Inventories 216.07 4.3% 221.15 4.4% 200.12 9.0% "
        "Total Assets 5,045.84 100.0% 4,964.78 100.0% 3,992.68 100.0% "
        "Total Liabilities 1,952.95 38.7% 2,004.29 40.4% 1,671.21 41.9% "
    )
    before = (
        "Selected Items from Balance Sheets 1Q23 4Q22 1Q22 (In NT$ billions) "
        "Amount % Amount % Amount % " + rows + "Key Indices A/R Turnover Days 34 36 38"
    )
    after = (
        "Selected Items from Balance Sheets (In NT$ billions) Amount % Amount % "
        "Amount % " + rows + "Key Indices A/R Turnover Days Current Ratio (x) "
        "* Total outstanding shares were 25,932 mn units at 3/31/23 96 "
        "1Q23 4Q22 1Q22 34 36 38 2.3 2.2 2.1"
    )
    for text in (before, after):
        cells = _cells(text)
        cash = [c for c in cells if c.row_label == "Cash & Marketable Securities"]
        assert [(c.fiscal_label, c.value, c.scale) for c in cash] == [
            ("Q1 2023", Decimal("1589.19"), 1_000_000_000),
            ("Q4 2022", Decimal("1561.49"), 1_000_000_000),
            ("Q1 2022", Decimal("1282.06"), 1_000_000_000),
        ]
        # 200.12 of 3,992.68 is 5.0%, not 9.0%: the row is left out.
        assert {c.row_label for c in cells} == {
            "Cash & Marketable Securities",
            "Accounts Receivable",
            "Total Assets",
            "Total Liabilities",
        }
    crossed = before.replace("2.9% 231.34 4.7%", "4.7% 231.34 2.9%").replace(
        "38.7% 2,004.29", "40.4% 2,004.29"
    )
    assert {c.row_label for c in _cells(crossed)} == {
        "Cash & Marketable Securities",
        "Total Assets",
    } or _cells(crossed) == []


def test_a_header_of_days_takes_the_span_named_before_it():
    """Tesla's Q4 2016 letter prints its key metrics in a hidden layer,
    headed by days under "three months ended"."""
    text = (
        "three months ended change key automotive metrics dec 31, 2016 "
        "sep 30, 2016 dec 31, 2015 qoq yoy "
        "vehicle deliveries 22,252 24,821 17,478 -10% 27% "
        "supercharger sites 790 715 582 10% 36%"
    )
    cells = [c for c in _cells(text) if c.column_kind == "period"]
    sites = [
        (c.period_end.isoformat(), c.period_months, c.value)
        for c in cells
        if c.row_label == "supercharger sites"
    ]
    assert sites == [
        ("2016-12-31", 3, 790),
        ("2016-09-30", 3, 715),
        ("2015-12-31", 3, 582),
    ]
