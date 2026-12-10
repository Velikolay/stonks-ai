"""Sign inversions settled by the filing's own totals (rules/signs.py)."""

from __future__ import annotations

from decimal import Decimal
from typing import Any

from filings.refresh.rules.signs import (
    flips_that_add_up,
    with_signs_their_filings_add_up,
)

from .builders import frame

D = Decimal
CFS = "Cash Flow Statement"
OCF = "us-gaap:NetCashProvidedByUsedInOperatingActivities"
AR = "us-gaap:IncreaseDecreaseInAccountsReceivable"
NI = "us-gaap:NetIncomeLoss"


def fact(id: int, filing: int, concept: str, value: int, **extra: Any) -> dict:
    year = 2021 if filing == 1 else 2022
    return {
        "id": id,
        "filing_id": filing,
        "form_type": "10-K",
        "statement": CFS,
        "concept": concept,
        "label": concept,
        "value": value,
        "period_end": f"{year}-12-31",
        "period": "YTD",
        **extra,
    }


def statements(ar_2021: int, ar_reprint: int, ocf_2021: int = 870) -> Any:
    """A 2021 10-K and a 2022 10-K reprinting 2021; AR has weight -1."""
    prior = {"comparative_period_end": "2021-12-31"}
    return frame(
        "financial_facts",
        [
            fact(1, 1, OCF, ocf_2021),
            fact(2, 1, NI, 1000, parent_id=1),
            fact(3, 1, AR, ar_2021, parent_id=1, weight=-1),
            fact(11, 2, OCF, 1200, comparative_value=ocf_2021, **prior),
            fact(12, 2, NI, 1100, parent_id=11, comparative_value=1000, **prior),
            fact(
                13,
                2,
                AR,
                -100,
                parent_id=11,
                weight=-1,
                comparative_value=ar_reprint,
                **prior,
            ),
        ],
    )


def amounts(facts: Any, id: int) -> tuple:
    row = facts.filter(facts["id"] == id).row(0, named=True)
    return row["value"], row["comparative_value"]


def test_a_filing_that_adds_up_only_flipped_takes_the_reprints_sign() -> None:
    """Tesla's FY2021 10-K: AR filed as -130, reprinted as 130, total 870."""
    out = with_signs_their_filings_add_up(statements(ar_2021=-130, ar_reprint=130))
    assert amounts(out, 3) == (D(130), None)
    assert amounts(out, 13) == (D(-100), D(130))


def test_a_reprint_that_adds_up_only_flipped_takes_the_filings_sign() -> None:
    """Tesla's Q1 2020 10-Q adds up; next year's comparative is the inverted one."""
    facts = statements(ar_2021=130, ar_reprint=-130)
    out = with_signs_their_filings_add_up(facts)
    assert amounts(out, 3) == (D(130), None)
    assert amounts(out, 13) == (D(-100), D(130))


def test_amounts_stay_as_filed_where_neither_reading_adds_up() -> None:
    facts = statements(ar_2021=-130, ar_reprint=130, ocf_2021=500)
    out = with_signs_their_filings_add_up(facts)
    assert out.equals(facts)


def test_the_closest_subset_of_candidates_flips() -> None:
    children = [(1, D(1000)), (2, D(-130)), (3, D(-50)), (4, D(20))]
    # 1000 + 130 - 50 + 20 = 1100: flipping 2 alone adds up.
    assert flips_that_add_up(D(1100), children, {2, 3}) == [2]
    assert flips_that_add_up(D(840), children, {2, 3}) == []
