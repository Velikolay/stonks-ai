"""Printed numbers (rule 3) and footnote marks."""

from decimal import Decimal

import pytest

from filings.parsers.doc_tables.values import parse_value, split_footnote


@pytest.mark.parametrize(
    "text, value, unit, currency",
    [
        ("1,234.5", Decimal("1234.5"), None, None),
        ("(1,234)", Decimal("-1234"), None, None),
        ("−12", Decimal("-12"), None, None),
        ("-12", Decimal("-12"), None, None),
        ("$ 1,234", Decimal("1234"), None, "usd"),
        ("$(1,242)", Decimal("-1242"), None, "usd"),
        ("12.3%", Decimal("12.3"), "percent", None),
        ("12.3 %", Decimal("12.3"), "percent", None),
        ("(1.2)%", Decimal("-1.2"), "percent", None),
        ("(0.2) pts", Decimal("-0.2"), "percent", None),
        ("15 bps", Decimal("15"), "bps", None),
        ("1.8x", Decimal("1.8"), "ratio", None),
        ("€ 6,700", Decimal("6700"), None, "eur"),
        ("NT$ 990.2", Decimal("990.2"), None, "twd"),
        (".5", Decimal(".5"), None, None),
    ],
)
def test_numbers(text, value, unit, currency):
    parsed = parse_value(text)
    assert parsed is not None
    assert parsed.value == value
    assert parsed.unit == unit
    assert parsed.currency == currency


@pytest.mark.parametrize("text", ["—", "–", "-", "n/a", "NM", "N/M", "*", "$—"])
def test_dashes_are_values_without_a_number(text):
    parsed = parse_value(text)
    assert parsed is not None
    assert parsed.value is None


@pytest.mark.parametrize(
    "text",
    ["16 Weeks Ended", "Note 3", "$93,873 $84,432", "1.234,5", "(1,234", "Revenue"],
)
def test_text_is_not_a_number(text):
    assert parse_value(text) is None


def test_a_multiplier_in_the_cell_is_its_scale():
    parsed = parse_value("$317 M")
    assert parsed.value == Decimal("317")
    assert parsed.scale == Decimal(1_000_000)


@pytest.mark.parametrize(
    "text, value, mark",
    [
        ("2.70¹", Decimal("2.70"), "1"),
        ("1,234 (1)", Decimal("1234"), "1"),
        ("12.3%*", Decimal("12.3"), "*"),
        ("$5,808⁽²⁾", Decimal("5808"), "2"),
        ("96 (a)", Decimal("96"), "a"),
    ],
)
def test_footnote_marks_after_a_number(text, value, mark):
    parsed = parse_value(text)
    assert parsed.value == value
    assert parsed.footnote == mark


def test_a_lone_paren_digit_is_flagged_not_decided():
    parsed = parse_value("(1)")
    assert parsed.value == Decimal("-1")
    assert parsed.footnote_like
    assert not parse_value("(12)").footnote_like


def test_split_footnote_keeps_a_parenthesised_number_whole():
    assert split_footnote("(12)") == ("(12)", None)
    assert split_footnote("Revenue (1)(2)") == ("Revenue", "1,2")


@pytest.mark.parametrize("text", ["—%", "-%", "–%", "flat", "Flat"])
def test_a_dash_percentage_is_zero(text):
    parsed = parse_value(text)
    assert parsed is not None
    assert (parsed.value, parsed.unit) == (Decimal("0"), "percent")


@pytest.mark.parametrize(
    "text, value, unit, currency, scale",
    [
        # An outlook table prints a range in one cell: its low end is the
        # cell's value, and the guidance stage reads both ends from the text.
        ("42.5% - 43.5%", Decimal("42.5"), "percent", None, None),
        ("$285 - $295 million", Decimal("285"), None, "usd", Decimal(10**6)),
        ("$7.20 to $7.40", Decimal("7.20"), None, "usd", None),
        ("71.0% – 72.0%", Decimal("71.0"), "percent", None, None),
        ("~$1.11 billion", Decimal("1.11"), None, "usd", Decimal(10**9)),
        ("$(20) - $0", Decimal("-20"), None, "usd", None),
        # A point plus or minus a tolerance is the range around it.
        ("$3,533M +/- $75M", Decimal("3458"), None, "usd", Decimal(10**6)),
        ("$3,550 +/- $75M", Decimal("3475"), None, "usd", Decimal(10**6)),
        ("30.75% +/- 1%", Decimal("29.75"), "percent", None, None),
        ("47.5% plus/minus 100bps", Decimal("46.5"), "percent", None, None),
        ("47.5% plus/minus 75bpt", Decimal("46.75"), "percent", None, None),
    ],
)
def test_a_range_reads_as_its_low_end(text, value, unit, currency, scale):
    parsed = parse_value(text)
    assert (parsed.value, parsed.unit, parsed.currency, parsed.scale) == (
        value,
        unit,
        currency,
        scale,
    )


@pytest.mark.parametrize("text", ["2024 - 2025", "3 - 1", "Up 3% to 6%", "5% - $7"])
def test_what_is_no_range_stays_text(text):
    assert parse_value(text) is None


def test_two_percentages_a_slash_apart_read_as_the_first():
    parsed = parse_value("24% / 22%")
    assert parsed is not None and parsed.value == Decimal("24")
    assert parsed.unit == "percent"
    assert parse_value("(3)%/(1)%").value == Decimal("-3")
    assert parse_value("1/2") is None
    assert parse_value("12/31/2025") is None
    assert parse_value("$5 / 7%") is None


def test_a_column_of_bare_decimals_joins_the_whole_numbers_before_it():
    """ASML's 2004 quarterly summaries print "329" and ".1" in two cells
    under one date."""
    from filings.parsers.doc_tables import document_cells

    html = """<table>
    <tr><td></td><td>June 30,</td><td>June 30,</td><td>Sept. 28,</td><td>Sept. 28,</td></tr>
    <tr><td></td><td>2003</td><td>2003</td><td>2003</td><td>2003</td></tr>
    <tr><td>Net Sales</td><td>329</td><td>.1</td><td>370</td><td>.0</td></tr>
    <tr><td>Restructuring expenses</td><td>(5</td><td>.8)</td><td>--</td><td></td></tr>
    <tr><td>Net income</td><td>12</td><td>.4</td><td>40</td><td>.9</td></tr>
    </table>"""
    cells = document_cells(html.encode(), "html")
    assert [(c.row_label, c.raw_text) for c in cells] == [
        ("Net Sales", "329.1"),
        ("Net Sales", "370.0"),
        ("Restructuring expenses", "(5.8)"),
        ("Restructuring expenses", "--"),
        ("Net income", "12.4"),
        ("Net income", "40.9"),
    ]


def test_a_lone_decimal_beside_a_whole_number_stays_apart():
    from filings.parsers.doc_tables import document_cells

    html = """<table>
    <tr><td></td><td>2025</td><td>Change</td></tr>
    <tr><td>Units</td><td>329</td><td>.1</td></tr>
    <tr><td>Other</td><td>12</td><td>4.5</td></tr>
    </table>"""
    cells = document_cells(html.encode(), "html")
    assert [c.raw_text for c in cells if c.row_label == "Units"] == ["329", ".1"]
