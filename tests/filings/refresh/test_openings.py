"""A quarter's opening balance is the quarter before's close."""

from __future__ import annotations

from datetime import date
from typing import Optional

import polars as pl

from filings.refresh.io.schemas import QUARTERLY_FINANCIALS
from filings.refresh.rules.openings import opening_name
from filings.refresh.stages.quarterly.openings import (
    opening_lines,
    with_quarter_openings,
)


def lines(opening: str, closing: str) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "company_id": [1],
            "statement": [CFS],
            "normalized_label": [opening],
            "closing_label": [closing],
        }
    )


CFS = "Cash Flow Statement"
CASH = "Cash and Cash Equivalents"
OPENING = f"{CASH} at Beginning of Period"
CONCEPT = "us-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"


def row(
    id: int, label: str, end: date, q: int, value: Optional[int], fy: int = 2025
) -> dict:
    return {
        "id": id,
        "company_id": 1,
        "filing_id": id,
        "concept": CONCEPT,
        "label": label,
        "normalized_label": label,
        "value": value,
        "original_value": value,
        "statement": CFS,
        "axis": "",
        "member": "",
        "period_end": end,
        "fiscal_year": fy,
        "fiscal_quarter": q,
        "position": 0 if label == OPENING else 40,
        "is_abstract": False,
        "is_synthetic": False,
        "source_type": "10-Q",
    }


def table(rows: list[dict]) -> pl.DataFrame:
    schema = QUARTERLY_FINANCIALS.schema
    full = [{c: r.get(c) for c in schema} for r in rows]
    return pl.DataFrame(full, schema=schema)


def openings(frame: pl.DataFrame) -> dict[date, int]:
    rows = frame.filter(pl.col("normalized_label") == OPENING).sort("period_end")
    return {r["period_end"]: int(r["value"]) for r in rows.iter_rows(named=True)}


def test_each_quarter_opens_at_the_close_of_the_quarter_before() -> None:
    """Apple's fiscal 2025 10-Qs print the year's opening, 29,943, every quarter."""
    q1, q2, q3, q4 = (
        date(2024, 12, 28),
        date(2025, 3, 29),
        date(2025, 6, 28),
        date(2025, 9, 27),
    )
    prior = date(2024, 9, 28)
    frame = table(
        [
            row(1, CASH, prior, 4, 29943, fy=2024),
            row(2, OPENING, q1, 1, 29943),
            row(3, CASH, q1, 1, 30299),
            row(4, OPENING, q2, 2, 29943),
            row(5, CASH, q2, 2, 28162),
            row(6, OPENING, q3, 3, 29943),
            row(7, CASH, q3, 3, 36269),
            row(8, CASH, q4, 4, 35934),
        ]
    )

    out = with_quarter_openings(frame, lines(OPENING, CASH))

    assert openings(out) == {q1: 29943, q2: 30299, q3: 28162, q4: 36269}
    # A printed opening keeps its row; Q4's is new and calculated.
    by_end = {
        r["period_end"]: r
        for r in out.iter_rows(named=True)
        if r["normalized_label"] == OPENING
    }
    assert by_end[q2]["id"] == 4
    assert by_end[q4]["source_type"] == "calculated"
    assert by_end[q4]["position"] == 0


def test_a_year_to_date_opening_with_no_quarter_before_is_dropped() -> None:
    """Without the first quarter's close, the half year's opening is not Q2's."""
    q1, q2 = date(2024, 12, 28), date(2025, 3, 29)
    frame = table(
        [
            row(1, OPENING, q1, 1, 29943),
            row(2, OPENING, q2, 2, 29943),
            row(3, CASH, q2, 2, 28162),
        ]
    )

    assert openings(with_quarter_openings(frame, lines(OPENING, CASH))) == {q1: 29943}


def test_a_closing_line_that_names_its_period_end_still_opens_the_next_quarter() -> (
    None
):
    """The opening line is paired with its closing line by the data, not by name."""
    closing = "Cash, cash equivalents, and restricted cash at end of period"
    opening = "Cash, cash equivalents, and restricted cash at beginning of period"
    q1, q2 = date(2025, 3, 31), date(2025, 6, 30)
    rows = [
        row(1, closing, q1, 1, 100),
        row(2, opening, q2, 2, 70),
        row(3, closing, q2, 2, 120),
    ]
    out = with_quarter_openings(table(rows), lines(opening, closing))
    shown = out.filter(pl.col("normalized_label") == opening)
    assert dict(shown.select("period_end", "value").iter_rows()) == {q2: 100}


def test_an_opening_is_named_from_the_line_it_opens() -> None:
    names = {
        "Cash and Cash Equivalents": "Cash and Cash Equivalents at Beginning of Period",
        "Cash and cash equivalents, end of period": (
            "Cash and cash equivalents, beginning of period"
        ),
        "Ending Balance": "Beginning Balance",
        "Stockholders' equity, ending balance": "Stockholders' equity, beginning balance",
        "Temporary equity, ending period": "Temporary equity, beginning period",
        "Balance at end of period": "Balance at beginning of period",
        "Cash, End Of Period": "Cash, Beginning Of Period",
        "CASH, CASH EQUIVALENTS, AND RESTRICTED CASH, END OF PERIOD": (
            "CASH, CASH EQUIVALENTS, AND RESTRICTED CASH, BEGINNING OF PERIOD"
        ),
    }
    got = pl.DataFrame({"line": list(names)}).select(opening_name(pl.col("line")))
    assert got.to_series().to_list() == list(names.values())


def test_a_closing_balance_printed_again_as_a_total_still_groups_its_captions() -> None:
    """AMD prints its cash a third time, as a reconciliation's total; the
    closing captions ("end of period", "end of year") name the concept."""
    from filings.refresh.stages.concept_normalization import grouping

    def fact(filing: int, end: date, label: str, role: str) -> dict:
        return {
            "company_id": 10,
            "filing_id": filing,
            "statement": CFS,
            "concept": CONCEPT,
            "label": label,
            "preferred_label": role,
            "axis": "",
            "period_end": end,
        }

    total = "Total cash, cash equivalents, and restricted cash"
    facts = pl.DataFrame(
        [
            fact(1, date(2025, 12, 27), "Cash at end of year", "periodEndLabel"),
            fact(1, date(2025, 12, 27), total, "totalLabel"),
            fact(2, date(2026, 9, 26), "Cash at end of period", "periodEndLabel"),
            fact(2, date(2026, 9, 26), total, "totalLabel"),
        ]
    )
    out = grouping(facts)
    assert out.select("concept", "normalized_label").rows() == [
        (CONCEPT, "Cash at end of period")
    ]


def test_opening_lines_pair_each_opening_with_its_filings_closing_line() -> None:
    def fact(id: int, label: str, role: str) -> dict:
        return {
            "id": id,
            "company_id": 1,
            "filing_id": 1,
            "statement": CFS,
            "concept": CONCEPT,
            "normalized_label": label,
            "preferred_label": role,
            "axis": "",
            "is_abstract": False,
            "period_end": date(2025, 9, 27),
        }

    normalized = pl.DataFrame(
        [
            fact(1, OPENING, "periodStartLabel"),
            fact(2, CASH, "periodEndLabel"),
            fact(3, "Other", "terseLabel"),
        ]
    )
    out = opening_lines(normalized)
    assert out.select("normalized_label", "closing_label").rows() == [(OPENING, CASH)]
