"""Counts a sentence lists by place (filings/documents/place_counts.py)."""

from datetime import date
from decimal import Decimal

from filings.documents.place_counts import place_count_cells, read_sentence
from filings.parsers.doc_tables import TableCell

#: Costco's third-quarter fiscal 2003 release.
COSTCO_2003 = (
    "Costco currently operates 416 warehouses, including 307 in the United "
    "States, 61 in Canada, 15 in the United Kingdom, five in Korea, three in "
    "Taiwan, four in Japan and 21 in Mexico."
)


def _table_cell(end: date, months: int, kind: str = "period") -> TableCell:
    return TableCell(
        table_index=0,
        table_title="",
        row_index=0,
        row_label="Net sales",
        row_path="",
        column_index=1,
        column_header="12 Weeks Ended",
        column_kind=kind,
        period_end=end,
        period_months=months,
        fiscal_label=None,
        raw_text="1",
        value=Decimal(1),
        unit="currency",
        currency="usd",
        scale=Decimal(1),
        footnote=None,
    )


def test_a_total_and_its_places_in_digits_and_words():
    (found,) = read_sentence(COSTCO_2003)
    assert (found.unit, found.total) == ("warehouses", 416)
    assert [(p, c) for p, c, _ in found.parts] == [
        ("the United States", 307),
        ("Canada", 61),
        ("the United Kingdom", 15),
        ("Korea", 5),
        ("Taiwan", 3),
        ("Japan", 4),
        ("Mexico", 21),
    ]


def test_a_place_named_with_and_and_counts_given_each():
    # Costco's first-quarter fiscal 2023 release.
    (found,) = read_sentence(
        "Costco currently operates 847 warehouses, including 583 in the United "
        "States and Puerto Rico, 107 in Canada, 40 in Mexico, 31 in Japan, 29 in "
        "the United Kingdom, 18 in Korea, 14 in Taiwan, 14 in Australia, four in "
        "Spain, two each in France and China, and one each in Iceland, New "
        "Zealand and Sweden."
    )
    parts = dict((p, c) for p, c, _ in found.parts)
    assert parts["the United States and Puerto Rico"] == 583
    assert parts["France"] == parts["China"] == 2
    assert parts["Iceland"] == parts["New Zealand"] == parts["Sweden"] == 1
    assert sum(parts.values()) == found.total == 847


def test_a_list_that_misses_its_total_is_not_read():
    # 307 + 61 + ... + 21 is 416: one count off and the sentence is a
    # selection, or misread.
    assert read_sentence(COSTCO_2003.replace("61 in Canada", "60 in Canada")) == []
    # Amazon's 2019 letter: "over" is no count, and the parts fall short.
    assert (
        read_sentence(
            "Amazon directly employs 840,000 workers worldwide, including over "
            "590,000 in the U.S., 115,000 in Europe, and 95,000 in Asia."
        )
        == []
    )
    # Openings are no total of a unit.
    assert (
        read_sentence(
            "Six of the seven openings in the second quarter of fiscal 2008 were "
            "in international markets: four in Canada, one in Korea and one in "
            "Japan."
        )
        == []
    )


def test_a_total_in_operation_or_of_locations_worldwide_and_a_bracketed_list():
    # Costco's fiscal 2017 fourth-quarter release names the year it closes.
    (fy,) = read_sentence(
        "Costco ended its 2017 fiscal year with 741 warehouses in operation, "
        "including 514 in the United States and Puerto Rico, 97 in Canada, 37 in "
        "Mexico, 28 in the United Kingdom, 26 in Japan, 13 in Korea, 13 in "
        "Taiwan, nine in Australia, two in Spain, one in France and one in "
        "Iceland."
    )
    assert (fy.total, fy.fiscal_label, fy.period_end) == (741, "FY 2017", None)
    # Tesla's second-quarter 2013 letter.
    (tesla,) = read_sentence(
        "We opened seven new retail locations in Q2 for a total of 41 locations "
        "worldwide, with 30 in North America, 8 in Europe and 3 in Asia."
    )
    assert (tesla.unit, tesla.total, len(tesla.parts)) == ("locations", 41, 3)
    # Alphabet's 2012 fourth-quarter release, dated by its own words.
    (google,) = read_sentence(
        "Headcount - On a worldwide basis, we employed 53,861 full-time "
        "employees (37,544 in Google and 11,113 in Motorola Mobile and 5,204 in "
        "Motorola Home) as of December 31, 2012, compared to 53,546 full-time "
        "employees as of September 30, 2012."
    )
    assert (google.unit, google.total) == ("full-time employees", 53_861)
    assert google.period_end == date(2012, 12, 31)


def test_a_count_repeating_its_unit_and_a_list_after_a_colon():
    # Costco's second-quarter fiscal 2004 10-Q.
    (found,) = read_sentence(
        "At February 15, 2004, Costco operated 430 warehouse clubs: 318 in the "
        "United States; 62 in Canada; 15 in the United Kingdom; five in Korea; "
        "three in Taiwan; four in Japan; and 23 warehouses in Mexico with a "
        "joint venture partner."
    )
    assert found.total == 430
    assert found.parts[-1][:2] == ("Mexico", 23)
    assert found.period_end == date(2004, 2, 15)


def test_a_list_after_a_dash():
    # A Costco release on its United Kingdom subsidiary.
    (found,) = read_sentence(
        "Costco Wholesale UK Limited currently operates 15 Costco warehouse "
        "locations \u2013 12 in England and three in Scotland."
    )
    assert (found.unit, found.total) == ("Costco warehouse locations", 15)
    assert [p for p, _, _ in found.parts] == ["England", "Scotland"]


def test_cells_are_dated_by_the_period_the_document_reports_on():
    tables = [
        _table_cell(date(2003, 5, 11), 3),
        _table_cell(date(2002, 9, 1), 0),
        # A retail month after the quarter does not date the release.
        _table_cell(date(2003, 6, 8), 1),
    ]
    cells = place_count_cells(f"Results.\n{COSTCO_2003}\nA call follows.", tables)
    assert [c.row_label for c in cells][:3] == [
        "warehouses",
        "warehouses in the United States",
        "warehouses in Canada",
    ]
    assert {c.period_end for c in cells} == {date(2003, 5, 11)}
    assert {c.period_months for c in cells} == {0}
    assert {c.table_index for c in cells} == {-1}
    assert {c.row_path for c in cells} == {"(sentence)"}
    assert {c.table_title for c in cells} == {COSTCO_2003}
    assert [c.value for c in cells[:2]] == [Decimal(416), Decimal(307)]
    assert cells[4].raw_text == "five"


def test_a_list_broken_over_lines_is_joined():
    # Costco's first-quarter fiscal 2014 release breaks the sentence inside
    # "the United Kingdom".
    text = (
        "Costco currently operates 648 warehouses, including 461 in the United "
        "States and Puerto Rico, 87 in Canada, 33 in Mexico, 25 in the United\n"
        "Kingdom, 18 in Japan, 10 in Taiwan, nine in Korea and five in "
        "Australia. Costco also operates electronic commerce web sites."
    )
    cells = place_count_cells(text, [_table_cell(date(2013, 11, 24), 3)])
    assert [c.value for c in cells][0] == Decimal(648)
    assert "warehouses in the United Kingdom" in [c.row_label for c in cells]
    assert cells[0].table_title.endswith("five in Australia.")
    assert {c.period_end for c in cells} == {date(2013, 11, 24)}


def test_an_undated_document_gives_no_cells():
    # A monthly sales release heads its tables "4 Weeks" and "52 Weeks" with
    # no date, and its "four weeks ended August 27, 2006" is a month's end.
    month = "Net sales of $5.55 billion for the four weeks ended August 27, 2006.\n"
    assert place_count_cells(month + COSTCO_2003, []) == []


def test_a_release_s_cells_carry_its_sentence_beside_its_tables():
    from filings.documents.extract import cell_rows

    html = (
        "<html><body><p>Costco announced its results.</p>"
        "<table><tr><td></td><td>12 Weeks Ended May 11, 2003</td></tr>"
        "<tr><td>Net sales</td><td>9,000</td></tr></table>"
        f"<p>{COSTCO_2003}</p></body></html>"
    ).encode()
    rows = cell_rows(1, 17, "https://sec.gov/q3.htm", html, "html", "release")
    prose = [r for r in rows if r["table_index"] < 0]
    assert len(prose) == 8
    assert prose[0]["row_label"] == "warehouses"
    assert prose[0]["period_end"] == date(2003, 5, 11)
    assert len({r["id"] for r in rows}) == len(rows)


def test_a_place_ends_at_an_initialism_s_stop_before_a_new_sentence():
    """ "60 in the U.S. Sales rose 5%": the place is "the U.S."; a name that
    goes on after the stop ("the U.S. Virgin Islands") is kept whole."""
    (found,) = read_sentence(
        "The company operates 100 stores, including 40 in Canada and 60 in the "
        "U.S. Sales rose 5%."
    )
    assert [p for p, _, _ in found.parts] == ["Canada", "the U.S."]
    (found,) = read_sentence(
        "It operates 100 stores, including 40 in Canada and 60 in the U.S. "
        "Virgin Islands."
    )
    assert [p for p, _, _ in found.parts] == ["Canada", "the U.S. Virgin Islands"]


def test_a_release_whose_tables_print_no_date_is_dated_by_its_opening():
    """Costco's first-quarter fiscal 2005 release is plain text the parser
    reads no table of: its opening says the quarter ended November 21,
    2004. A mid-quarter outlook ("ending August 31") and a retail month's
    sales release state no period of their own."""
    opening = (
        "COSTCO WHOLESALE CORPORATION REPORTS FIRST QUARTER\n"
        "Costco announced today its operating results for the first quarter "
        "(12 weeks) of fiscal 2005, ended November 21, 2004.\n"
    )
    cells = place_count_cells(opening + COSTCO_2003, [])
    assert {c.period_end for c in cells} == {date(2004, 11, 21)}
    outlook = (
        "Costco today commented on its earnings outlook for its fiscal fourth "
        "quarter (16 weeks) and fiscal year ending August 31, 2008.\n"
    )
    assert place_count_cells(outlook + COSTCO_2003, []) == []
    monthly = (
        "Costco reported net sales of $5.2 billion for the retail month of "
        "November, the four weeks ended November 28, 2004, and results for the "
        "quarter ended November 21, 2004.\n"
    )
    assert place_count_cells(monthly + COSTCO_2003, []) == []
