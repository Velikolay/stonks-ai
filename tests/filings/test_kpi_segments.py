"""A company's segments, as the model may name them."""

import polars as pl

from filings.kpis import segments
from filings.refresh import published


def test_the_vocabulary_drops_bookkeeping_and_lists_the_latest_first():
    rows = [
        ("Business Segment", "Sam's Club", 2026, 10),
        ("Business Segment", "Walmart U.S.", 2026, 20),
        ("Business Segment", "Walmart International", 2025, 30),
        ("Business Segment", "Corporate and support", 2026, 40),
        ("Business Segment", "Intersegment eliminations", 2026, 40),
        ("Business Segment", "Other", 2026, 40),
        ("Business Segment", "All other", 2026, 40),
        ("Business Segment", "Total", 2026, 40),
        ("Product", "Net sales", 2026, 40),
        ("Product", "Membership and other income", 2026, 40),
        ("Product", "Services", 2026, 40),
        ("Geographical", "Hedging gains (losses)", 2026, 40),
        # The whole of the segments, and a reconciling line.
        ("Business Segment", "Operating Segments", 2026, 40),
        (
            "Business Segment",
            "Equity in income of unconsolidated subsidiaries",
            2026,
            40,
        ),
        # Not an axis a segment's figure is drawn on.
        ("Customer", "Government", 2026, 50),
        ("Business Segment", "", 2026, 50),
        # One axis per member: the latest, heaviest wins, whatever its case.
        ("Geographical", "walmart u.s.", 2024, 99),
    ]
    assert segments.vocabulary(rows) == [
        ("Business Segment", "Walmart U.S."),
        ("Business Segment", "Sam's Club"),
        ("Business Segment", "Walmart International"),
    ]
    # "Other" that names a region is a segment.
    assert segments.vocabulary([("Geographical", "Other International", 2026, 1)]) == [
        ("Geographical", "Other International")
    ]
    # "Other" opens a word only: "Otherworld" is a name.
    assert segments.vocabulary([("Product", "Otherworld", 2026, 1)]) == [
        ("Product", "Otherworld")
    ]


def test_the_vocabulary_is_capped():
    rows = [("Geographical", f"Region {i:02}", 2000 + i, 1) for i in range(30)]
    found = segments.vocabulary(rows)
    assert len(found) == segments.LIMIT
    assert found[0] == ("Geographical", "Region 29")
    # Ties in year go to the heavier, then by name.
    rows = [
        ("Product", "B", 2026, 1),
        ("Product", "C", 2026, 5),
        ("Product", "A", 2026, 1),
    ]
    assert [m for _, m in segments.vocabulary(rows)] == ["C", "A", "B"]


def test_the_switch_off_asks_for_the_companys_figures_alone(monkeypatch):
    monkeypatch.setenv("KPI_LLM_SEGMENTS", "0")
    assert not segments.enabled()
    monkeypatch.delenv("KPI_LLM_SEGMENTS")
    assert segments.enabled()


def test_a_reporting_segment_carries_revenue_and_operating_income():
    members = pl.DataFrame(
        [
            ("Business Segment", "AWS", 10, 2025, True, False),
            # A segment note's measure, and no operating income (Uber's
            # Segment Adjusted EBITDA).
            ("Product", "Mobility", 8, 2025, False, True),
            # A product line: revenue, no operating income.
            ("Product", "Online stores", 10, 2025, False, False),
            # Operating income on a member of no cut of revenue.
            ("Business Segment", "Corporate", 0, None, True, False),
            # Not an axis a segment's figure is drawn on.
            ("Customer", "Government", 3, 2025, True, False),
        ],
        schema=published.SEGMENT_MEMBERS,
        orient="row",
    )
    assert segments._reporting(members) == [
        ("Business Segment", "AWS", 2025, 10),
        ("Product", "Mobility", 2025, 8),
    ]


def test_line_names_are_the_last_step_of_a_path_without_its_short_name():
    names = segments.line_names(
        [
            "International - MIS - Structured Finance (SFG)",
            "Non-U.S. - MIS - Structured Finance",
            "MIS - Americas",
            "International - MIS - MIS Other",
            "Eliminations",
            "Corporate and other",
            "Lending",
            "AI",
        ]
    )
    # One per name whatever its case, the longest first; bookkeeping, a
    # path's "Other" and names of fewer than three letters left out.
    assert names == ("Structured Finance", "Americas", "Lending")


def test_other_names_are_the_labels_as_filed_the_statements_rename():
    names = segments.other_names(
        [
            ("Business Segment", "MIS", "Moody's Investors Service"),
            ("Business Segment", "MA", "Moody's Analytics"),
            ("Business Segment", "Analytics", "Moody's Analytics"),
            # Another case of the name is no other name, nor is one letter.
            ("Geographical", "AMERICAS", "Americas"),
            ("Geographical", "A", "Americas"),
        ]
    )
    assert names == {
        ("Business Segment", "Moody's Analytics"): ("Analytics", "MA"),
        ("Business Segment", "Moody's Investors Service"): ("MIS",),
    }
