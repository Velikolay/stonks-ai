"""A company's segments, as the model may name them."""

import asyncio

from filings.kpis import segments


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
    # No query is made: the connection is never touched.
    assert asyncio.run(segments.segments_of(None, 15)) == []  # type: ignore[arg-type]
    monkeypatch.delenv("KPI_LLM_SEGMENTS")
    assert segments.enabled()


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


def test_other_names_are_labels_as_filed_that_name_one_member():
    names = segments.other_names(
        [
            ("MIS", "Moody's Investors Service"),
            ("MA", "Moody's Analytics"),
            # Its own name as filed is no other name.
            ("Moody's Analytics", "Moody's Analytics"),
            # A label as filed that names two members names neither.
            ("Shared", "Alpha"),
            ("Shared", "Beta"),
            # Nor one that is a member's name itself.
            ("Beta", "Alpha"),
        ]
    )
    assert names == {
        "Moody's Investors Service": ("MIS",),
        "Moody's Analytics": ("MA",),
    }
