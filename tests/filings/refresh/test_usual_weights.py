"""A line keeps one sign convention across filings (``with_usual_weights``)."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import polars as pl

from filings.refresh.stages import facts_normalized, facts_overridden
from filings.refresh.stages.facts_normalized.resolve import with_usual_weights

from .builders import company

D = Decimal
CFS = "Cash Flow Statement"
LEASE = "us-gaap:FinanceLeasePrincipalPayments"
FINANCING = "us-gaap:NetCashProvidedByUsedInFinancingActivities"


def filing(id: int, year: int) -> dict:
    return {
        "id": id,
        "filing_entity_id": 1,
        "registry": "SEC",
        "number": str(id),
        "form_type": "10-K",
        "filing_date": f"{year + 1}-02-01",
        "fiscal_period_end": f"{year}-12-31",
        "fiscal_year": year,
        "fiscal_quarter": 4,
    }


def line(
    id: int, filing: int, year: int, value: int, weight: int, **extra
) -> list[dict]:
    """A lease payment under financing cash flow, and the total it sits under."""
    total_id = id + 1000
    common = {
        "filing_id": filing,
        "form_type": "10-K",
        "statement": CFS,
        "period_end": f"{year}-12-31",
        "period": "YTD",
    }
    return [
        {
            **common,
            "id": total_id,
            "concept": extra.get("parent", FINANCING),
            "label": extra.get("parent_label", "Net cash used in financing activities"),
            "value": -1000,
            "weight": D(1),
        },
        {
            **common,
            "id": id,
            "concept": LEASE,
            "label": "Principal payments on finance leases",
            "value": value,
            "weight": D(weight),
            "print_sign": D(extra.get("print_sign", 1)),
            "parent_id": total_id,
        },
    ]


def resolved(facts: list[dict]) -> dict[int, tuple[Decimal, Decimal, Decimal | None]]:
    years = sorted({(f["filing_id"], int(f["period_end"][:4])) for f in facts})
    data = company(
        financial_facts=facts,
        filings=[filing(id, year) for id, year in dict(years).items()],
    )
    data.put("financial_facts_overridden", facts_overridden.run(data))
    rows = facts_normalized.run(data).filter(pl.col("concept") == LEASE)
    return {
        r["id"]: (r["value"], r["weight"], r["print_sign"])
        for r in rows.iter_rows(named=True)
    }


def test_a_line_takes_the_weight_most_filings_tag() -> None:
    # Tesla's finance lease payments: -2.8 to -180.8 at weight +1 to 2018,
    # 321 and up at weight -1 after. Both subtract from financing.
    facts = [
        *line(1, 1, 2016, -100, 1, print_sign=1),
        *line(2, 2, 2019, 321, -1, print_sign=-1),
        *line(3, 3, 2020, 338, -1, print_sign=-1),
    ]
    out = resolved(facts)
    assert out[1] == (D(100), D(-1), D(-1))  # value x print sign stays -100
    assert out[2] == (D(321), D(-1), D(-1))
    assert out[3] == (D(338), D(-1), D(-1))


def test_a_line_under_another_parent_keeps_its_weight() -> None:
    facts = [
        *line(
            1,
            1,
            2016,
            -100,
            1,
            parent="us-gaap:RepaymentsOfDebtAndCapitalLeaseObligations",
            parent_label="Repayments of debt and leases",
        ),
        *line(2, 2, 2019, 321, -1),
        *line(3, 3, 2020, 338, -1),
    ]
    out = resolved(facts)
    assert out[1][:2] == (D(-100), D(1))


def test_a_line_on_one_weight_is_left_alone() -> None:
    facts = [*line(1, 1, 2019, 321, -1), *line(2, 2, 2020, -5, -1)]
    out = resolved(facts)
    assert out == {1: (D(321), D(-1), D(1)), 2: (D(-5), D(-1), D(1))}


def test_two_lines_under_one_caption_in_one_filing_are_left_alone() -> None:
    # Moody's comprehensive income prints "Net change" under hedges
    # (+1) and under pensions (-1) in each filing: two lines, one caption,
    # which tie on filings and periods.
    def row(id: int, filing: int, weight: int, value: int) -> dict:
        return {
            "id": id,
            "filing_id": filing,
            "company_id": 16,
            "statement": "Comprehensive Income",
            "normalized_label": "Net change",
            "parent_id": None,
            "axis": "",
            "is_abstract": False,
            "value": D(value),
            "weight": D(weight),
            "resolved_weight": D(weight),
            "period_end": date(2011 + filing, 12, 31),
            "_own_weight": True,
        }

    rows = pl.DataFrame(
        [row(1, 1, 1, 4), row(2, 1, -1, 9), row(3, 2, 1, 1), row(4, 2, -1, 8)],
        schema_overrides={"parent_id": pl.Int64},
    )
    out = with_usual_weights(rows).sort("id")
    assert out["resolved_weight"].to_list() == [D(1), D(-1), D(1), D(-1)]
