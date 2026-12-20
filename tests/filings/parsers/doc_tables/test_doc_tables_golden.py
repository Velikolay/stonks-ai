"""Golden cells from trimmed real exhibits in ``fixtures/``.

Each fixture is one table of a real EDGAR exhibit with the blocks above it,
inline styles cut to the ones the parser reads (indents, bold, superscript
offsets). The assertions pin cells a KPI mapping will rely on.
"""

from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from filings.parsers.doc_tables import document_cells

FIXTURES = Path(__file__).parent / "fixtures"
MILLION = Decimal(1_000_000)


def _cells(name: str):
    return document_cells((FIXTURES / name).read_bytes(), "html")


def _one(cells, label, **where):
    found = [
        c
        for c in cells
        if c.row_label == label and all(getattr(c, k) == v for k, v in where.items())
    ]
    assert len(found) == 1, found
    return found[0]


def test_netflix_summary_paid_memberships_q3_24():
    cells = _cells("nflx_q324_summary.htm")
    members = _one(cells, "Global Streaming Paid Memberships", fiscal_label="Q3 2024")
    assert members.value == Decimal("282.72")
    assert (members.unit, members.scale) == ("count", MILLION)
    assert members.column_kind == "period"
    assert members.period_end is None
    revenue = _one(cells, "Revenue", fiscal_label="Q3 2024")
    assert (revenue.value, revenue.currency, revenue.scale) == (
        Decimal(9825),
        "usd",
        MILLION,
    )
    forecast = _one(cells, "Revenue", fiscal_label="Q4 2024")
    assert forecast.column_kind == "forecast"
    margin = _one(cells, "Operating Margin", fiscal_label="Q3 2024")
    assert (margin.value, margin.unit, margin.scale) == (Decimal("29.6"), "percent", 1)
    eps = _one(cells, "Diluted EPS", fiscal_label="Q3 2024")
    assert (eps.value, eps.unit, eps.scale) == (Decimal("5.40"), "per_share", 1)


def test_netflix_regional_sections():
    cells = _cells("nflx_q324_regional.htm")
    ucan = _one(
        cells, "Paid Memberships", fiscal_label="Q3 2024", row_path="UCAN Streaming"
    )
    assert (ucan.value, ucan.unit, ucan.scale) == (Decimal("84.80"), "count", MILLION)
    arm = _one(
        cells,
        "Average Revenue per Membership",
        fiscal_label="Q3 2024",
        row_path="UCAN Streaming",
    )
    assert (arm.value, arm.unit, arm.scale) == (Decimal("17.06"), "currency", 1)
    # "—%" is a change that rounds to zero: UCAN ARM went from $16.23 in
    # Q3'22 to $16.29 in Q3'23.
    growth = [
        c
        for c in cells
        if c.row_label == "Y/Y % Growth"
        and c.fiscal_label == "Q3 2023"
        and c.row_path == "UCAN Streaming > Average Revenue per Membership"
    ]
    assert growth and (growth[0].value, growth[0].unit) == (Decimal("0"), "percent")


def test_nvidia_income_statement_quarter():
    cells = _cells("nvda_q3fy27_income.htm")
    revenue = _one(cells, "Revenue", period_end=date(2026, 10, 25), period_months=3)
    assert (revenue.value, revenue.unit, revenue.currency, revenue.scale) == (
        Decimal(115844),
        "currency",
        "usd",
        MILLION,
    )
    assert revenue.table_title == "CONDENSED CONSOLIDATED STATEMENTS OF INCOME"
    assert revenue.column_header == "Three Months Ended | October 25, | 2026"
    ytd = _one(cells, "Revenue", period_end=date(2025, 10, 26), period_months=9)
    assert ytd.value == Decimal(147811)
    basic = _one(
        cells,
        "Basic",
        row_path="Net income per share",
        period_end=date(2026, 10, 25),
        period_months=3,
    )
    assert (basic.value, basic.unit, basic.scale) == (Decimal("2.71"), "per_share", 1)
    shares = _one(
        cells,
        "Diluted",
        row_path="Weighted average shares used in per share computation",
        period_end=date(2026, 10, 25),
        period_months=3,
    )
    assert (shares.value, shares.unit, shares.scale) == (
        Decimal(24186),
        "count",
        MILLION,
    )


def test_nvidia_summary_fiscal_labels_and_change_columns():
    cells = _cells("nvda_q3fy27_summary.htm")
    revenue = _one(cells, "Revenue", fiscal_label="Q3 2027", column_kind="period")
    assert (revenue.value, revenue.scale) == (Decimal("115.8"), Decimal(1_000_000_000))
    # Q/Q is a change of no period; Y/Y is over the quarter a year back.
    changes = [
        (c.column_kind, c.fiscal_label, c.value, c.unit)
        for c in cells
        if c.row_label == "Gross margin" and c.column_kind in {"change", "yoy"}
    ]
    assert changes == [
        ("change", None, Decimal("-0.2"), "percent"),
        ("yoy", "Q3 2027", Decimal("1.4"), "percent"),
    ]
    growth = _one(cells, "Revenue", column_kind="yoy")
    assert (growth.fiscal_label, growth.value) == ("Q3 2027", Decimal("103"))
    margin = _one(cells, "Gross margin", fiscal_label="Q3 2027", column_kind="period")
    assert (margin.value, margin.unit) == (Decimal("74.8"), "percent")


def test_amd_footnoted_years_and_negative_values():
    cells = _cells("amd_q409_operations.htm")
    revenue = _one(
        cells, "Net revenue", period_end=date(2008, 12, 27), period_months=12
    )
    assert revenue.value == Decimal(5808)
    # The year row reads "2008⁽¹⁾": a footnoted year is still a header.
    assert revenue.column_header.startswith("Year Ended | Dec. 27, | 2008")
    settlement = _one(
        cells, "Legal settlement", period_end=date(2009, 12, 26), period_months=3
    )
    assert settlement.value == Decimal(-1242)
    # A real "(3)" among small numbers is -3, not a footnote mark.
    discontinued = _one(
        cells,
        "Income (loss) from discontinued operations, net of tax",
        period_end=date(2009, 12, 26),
        period_months=3,
    )
    assert discontinued.value == Decimal(-3)
    pct = _one(cells, "Gross margin %", period_end=date(2009, 12, 26), period_months=3)
    assert (pct.value, pct.unit) == (Decimal(45), "percent")
    # "Gross margin" in dollars stays a currency row.
    dollars = _one(
        cells, "Gross margin", period_end=date(2009, 12, 26), period_months=3
    )
    assert dollars.unit == "currency"


def test_costco_weeks():
    cells = _cells("cost_q426_income.htm")
    q4 = _one(cells, "Net sales", period_end=date(2026, 8, 30), period_months=4)
    assert (q4.value, q4.row_path, q4.scale) == (Decimal(93873), "REVENUE", MILLION)
    year = _one(cells, "Net sales", period_end=date(2026, 8, 30), period_months=12)
    assert year.value == Decimal(297247)


def test_uber_highlights_label_footnotes_and_counts():
    cells = _cells("uber_q326_highlights.htm")
    trips = _one(cells, "Trips", period_end=date(2026, 9, 30), column_kind="period")
    assert (trips.value, trips.unit, trips.scale) == (Decimal(4061), "count", MILLION)
    net = _one(
        cells,
        "GAAP Net income attributable to Uber Technologies, Inc.",
        period_end=date(2026, 9, 30),
        column_kind="period",
    )
    assert (net.value, net.footnote) == (Decimal(512), "2")
    # The change after the quarter's two years, under no header group of its
    # own, is the year over year to the later one.
    change = _one(
        cells,
        "GAAP Net income attributable to Uber Technologies, Inc.",
        column_kind="yoy",
    )
    assert (change.value, change.unit) == (Decimal(-92), "percent")
    assert (change.period_end, change.period_months) == (date(2026, 9, 30), 3)


@pytest.mark.parametrize("name", sorted(p.name for p in FIXTURES.glob("*.htm")))
def test_fixtures_are_deterministic_and_small(name):
    data = (FIXTURES / name).read_bytes()
    assert len(data) < 33_000
    assert document_cells(data, "html") == document_cells(data, "html")


def test_a_section_over_another_at_its_indent_heads_it():
    """Microsoft's fiscal 2005 releases print "Revenue" then "Segments" over
    the segments' revenue, and "Operating Income / (Loss)" then "Segments"
    over their operating income, all at one indent: the first section heads
    the second, so the two blocks keep apart."""
    cells = _cells("msft_q2fy05_segments.htm")
    quarter = {"period_end": date(2004, 12, 31), "period_months": 3}
    revenue = _one(cells, "Client", row_path="Revenue > Segments", **quarter)
    income = _one(
        cells, "Client", row_path="Operating Income / (Loss) > Segments", **quarter
    )
    assert (revenue.value, income.value) == (Decimal(3221), Decimal(2530))
    total = _one(cells, "Total revenue", **quarter)
    assert total.value == Decimal(10818)
