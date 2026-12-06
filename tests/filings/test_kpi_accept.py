"""Which proposed KPI facts are accepted by rule, and which wait for review."""

from decimal import Decimal

from filings.scripts.kpi_accept import acceptable, corroborated


def _amount(text):
    return Decimal(text) if text else None


def _row(url, value="", low="", high="", kind="guidance", status="proposed", year=2026):
    """A row as ``raw.kpi_prose_facts`` returns it."""
    return {
        "company_id": 6,
        "kpi": "gross_bookings",
        "kind": kind,
        "fiscal_year": year,
        "fiscal_quarter": 1,
        "period_months": None,
        "value": _amount(value),
        "low": _amount(low),
        "high": _amount(high),
        "source_url": url,
        "status": status,
    }


TYPES = {
    "release": "release",
    "remarks": "remarks",
    "call": "transcript",
    "deck": "deck",
}


def test_a_range_from_a_release_is_accepted_and_from_a_call_is_not():
    rows = [
        _row("release", low="37000000000", high="38500000000"),
        _row("call", low="37000000000", high="38500000000", year=2027),
    ]
    assert acceptable(rows, TYPES, {6}, "guidance") == [0]


def test_a_point_needs_a_second_document_to_be_accepted():
    alone = [_row("release", value="2800000000")]
    assert acceptable(alone, TYPES, {6}, "guidance") == []
    # The same figure in prepared remarks and in a transcript: the call
    # corroborates the remarks, and stays for review itself.
    rows = [_row("remarks", value="2800000000"), _row("call", value="2801000000")]
    assert corroborated(rows) == {0, 1}
    assert acceptable(rows, TYPES, {6}, "guidance") == [0]


def test_reviewed_rows_other_kinds_and_other_companies_are_left_alone():
    rows = [
        _row("release", low="1", high="2", status="rejected"),
        _row("release", low="1", high="2", kind="actual"),
        {**_row("release", low="1", high="2"), "company_id": 7},
    ]
    assert acceptable(rows, TYPES, {6}, "guidance") == []
