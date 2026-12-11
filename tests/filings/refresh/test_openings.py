"""A quarter's opening balance is the quarter before's close."""

from __future__ import annotations

from datetime import date
from typing import Optional

import polars as pl

from filings.refresh.io.schemas import QUARTERLY_FINANCIALS
from filings.refresh.rules.openings import opening_lines, opening_name
from filings.refresh.stages.quarterly.openings import with_quarter_openings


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


def test_a_balance_is_named_by_its_closing_caption_over_a_later_unroled_one() -> None:
    """Broadcom's fiscal 2016 and 2017 10-Ks declare no roles on their
    statement of equity and caption its total equity with a balance sheet
    total; the 10-Ks before named it as the closing balance."""
    from filings.refresh.stages.concept_normalization import grouping

    equity = "us-gaap:StockholdersEquity"

    def fact(filing: int, year: int, label: str, role: str | None) -> dict:
        return {
            "company_id": 14,
            "filing_id": filing,
            "statement": "Statement of Equity",
            "concept": equity,
            "label": label,
            "preferred_label": role,
            "axis": "",
            "period_end": date(year, 10, 31),
        }

    facts = pl.DataFrame(
        [
            fact(
                1, 2015, "Total shareholders' equity, Ending Balance", "periodEndLabel"
            ),
            fact(2, 2017, "Total liabilities and shareholders' equity", "terseLabel"),
        ]
    )
    out = grouping(facts)
    assert out.select("concept", "normalized_label").rows() == [
        (equity, "Total shareholders' equity, Ending Balance")
    ]

    # Only a roll-forward has closing balances: Walmart's fiscal 2011 filings
    # give the noncontrolling interests' share on comprehensive income a
    # period-end role, and the latest caption still names the line.
    nci = "us-gaap:NetIncomeLossAttributableToNoncontrollingInterest"
    flows = pl.DataFrame(
        [
            {
                **fact(1, 2011, "Consolidated net income", "negatedPeriodEndLabel"),
                "concept": nci,
            },
            {
                **fact(
                    2,
                    2026,
                    "Consolidated net (income) loss attributable to noncontrolling interest",
                    "negatedTerseLabel",
                ),
                "concept": nci,
            },
        ]
    ).with_columns(statement=pl.lit("Comprehensive Income"))
    assert grouping(flows).select("normalized_label").item() == (
        "Consolidated net (income) loss attributable to noncontrolling interest"
    )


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
            "unit": "usd",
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


INCLUDING = (
    "us-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"
    "IncludingDisposalGroupAndDiscontinuedOperations"
)


def balance(id: int, concept: str, label: str, role: str, unit: str = "usd") -> dict:
    return {
        "id": id,
        "company_id": 6,
        "filing_id": 1,
        "statement": CFS,
        "concept": concept,
        "normalized_label": label,
        "separated_label": None,
        "preferred_label": role,
        "axis": "",
        "unit": unit,
        "is_abstract": False,
        "position": id,
        "period_end": date(2022, 9, 30),
    }


def test_an_opening_under_another_concept_opens_the_columns_one_closing() -> None:
    """Uber's 10-Qs open at cash including the disposal group held for sale
    and close at cash excluding it, under another concept."""
    from filings.refresh.stages.facts_normalized.resolve import (
        with_opening_balances,
    )

    normalized = pl.DataFrame(
        [
            balance(1, INCLUDING, "Beginning of period", "periodStartLabel"),
            balance(2, CONCEPT, CASH, "periodEndLabel"),
            balance(3, CONCEPT, CASH, "totalLabel"),
        ]
    )
    pairs = opening_lines(normalized).select("normalized_label", "closing_label")
    assert pairs.rows() == [("Beginning of period", CASH)]
    named = with_opening_balances(normalized).filter(pl.col("id") == 1)
    assert named["separated_label"].to_list() == [OPENING]


def test_two_unpaired_openings_in_one_column_are_left_unpaired() -> None:
    """With no single closing to pair with, neither opening guesses."""
    normalized = pl.DataFrame(
        [
            balance(1, INCLUDING, "Beginning of period", "periodStartLabel"),
            balance(2, "us-gaap:Cash", "Cash, beginning", "periodStartLabel"),
            balance(3, CONCEPT, CASH, "periodEndLabel"),
        ]
    )
    assert opening_lines(normalized).is_empty()


def test_a_year_whose_report_printed_no_opening_opens_at_the_close_before() -> None:
    """Uber's FY2019-2023 10-Ks leave the opening out; FY2024's prints it."""
    from filings.refresh.io.schemas import YEARLY_FINANCIALS
    from filings.refresh.stages.yearly import with_year_openings

    def year(id: int, label: str, fy: int, value: int) -> dict:
        return {
            "id": id,
            "company_id": 6,
            "filing_id": fy,
            "concept": CONCEPT,
            "label": label,
            "normalized_label": label,
            "value": value,
            "original_value": value,
            "statement": CFS,
            "axis": "",
            "member": "",
            "period_end": date(fy, 12, 31),
            "fiscal_year": fy,
            "is_abstract": False,
            "is_synthetic": False,
            "source_type": "10-K",
        }

    schema = YEARLY_FINANCIALS.schema
    given = [
        year(1, CASH, 2021, 7805),
        year(2, CASH, 2022, 6677),
        year(3, CASH, 2023, 7004),
        year(4, CASH, 2024, 8610),
        year(5, OPENING, 2024, 7004),
    ]
    rows = pl.DataFrame([{c: r.get(c) for c in schema} for r in given], schema=schema)
    lines = pl.DataFrame(
        {
            "company_id": [6],
            "statement": [CFS],
            "normalized_label": [OPENING],
            "closing_label": [CASH],
        }
    )
    # 2022's filings printed no opening at all, the 2023 10-Qs the line's,
    # and the 2025 10-Qs another line's: Meta's cash after restricted cash
    # joined the balance.
    opened = pl.DataFrame(
        {
            "company_id": [6, 6],
            "statement": [CFS, CFS],
            "normalized_label": [OPENING, "Restricted cash at Beginning of Period"],
            "period_end": [date(2023, 9, 30), date(2025, 9, 30)],
        }
    )
    given = [year(6, CASH, 2025, 9647)]
    rows = pl.concat(
        [
            rows,
            pl.DataFrame([{c: r.get(c) for c in schema} for r in given], schema=schema),
        ]
    )
    out = with_year_openings(rows, lines, opened).filter(
        pl.col("normalized_label") == OPENING
    )
    assert out.sort("fiscal_year").select(
        "fiscal_year", "value", "source_type"
    ).rows() == [
        (2022, 7805, "calculated"),
        (2023, 6677, "calculated"),
        (2024, 7004, "10-K"),
    ]


def test_an_opening_and_a_closing_in_other_units_are_not_one_balance() -> None:
    """A share count's opening never opens a balance in dollars."""
    normalized = pl.DataFrame(
        [
            balance(1, INCLUDING, "Shares, beginning", "periodStartLabel", "shares"),
            balance(2, CONCEPT, CASH, "periodEndLabel"),
        ]
    )
    assert opening_lines(normalized).is_empty()
