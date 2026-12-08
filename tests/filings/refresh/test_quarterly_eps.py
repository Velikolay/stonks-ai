"""Q4 EPS from net income and Q4's share count (:mod:`...quarterly.eps`)."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import polars as pl

from filings.refresh.stages.quarterly.eps import (
    Count,
    agrees,
    q4_from_shares,
    with_q4_from_shares,
)

D = Decimal
PRIOR = date(2022, 12, 31)
ENDS = (date(2023, 3, 31), date(2023, 6, 30), date(2023, 9, 30), date(2023, 12, 31))
FILED = (date(2023, 5, 1), date(2023, 8, 1), date(2023, 11, 1), date(2024, 2, 1))
NO_SPLITS = pl.DataFrame(
    schema={
        "company_id": pl.Int32,
        "effective_date": pl.Date,
        "new_shares": pl.Int32,
        "old_shares": pl.Int32,
    }
)
# 90, 91 and 92 days at 100 basic and 102 diluted, then 92 days at 104 and
# 106: the year's weighted averages are 36,868 / 365 and 37,598 / 365.
BASIC = (D(100), D(100), D(100), D("101.0082"))
DILUTED = (D(102), D(102), D(102), D("103.0082"))
INCOME = (D(50), D(51), D(49), D(52))


def year(basic=BASIC, diluted=DILUTED, income=INCOME, filed=FILED, eps=None):
    rows: dict = {}
    for q in range(4):
        rows[(("shares", "basic"), q + 1)] = Count(basic[q], ENDS[q], filed[q], True)
        rows[(("shares", "diluted"), q + 1)] = Count(
            diluted[q], ENDS[q], filed[q], True
        )
        rows[("income", q + 1)] = income[q]
        if eps and q < len(eps):
            rows[("eps", q + 1)] = eps[q]
    return rows


def test_q4_divides_by_the_count_the_year_leaves_it() -> None:
    eps = q4_from_shares(year(), NO_SPLITS, PRIOR)
    # 52 over 104 and over 106
    assert eps == {"basic": D("0.50"), "diluted": D("0.49")}


def test_a_10q_filed_before_a_split_is_put_on_the_10ks_count() -> None:
    splits = pl.DataFrame(
        {
            "company_id": [1],
            "effective_date": [date(2024, 1, 15)],
            "new_shares": [2],
            "old_shares": [1],
        }
    ).cast({"company_id": pl.Int32, "new_shares": pl.Int32, "old_shares": pl.Int32})
    halved = tuple(c / 2 for c in BASIC[:3]) + (BASIC[3],)
    halved_diluted = tuple(c / 2 for c in DILUTED[:3]) + (DILUTED[3],)
    eps = q4_from_shares(year(halved, halved_diluted), splits, PRIOR)
    assert eps == {"basic": D("0.50"), "diluted": D("0.49")}


def test_a_loss_quarter_counts_the_years_dilutive_shares() -> None:
    """Q2 lost money, so its 10-Q printed basic shares as diluted; the year
    to date, in profit, still counted its two dilutive shares."""
    income = (D(50), D(-10), D(49), D(52))
    diluted = (D(102), D(100), D(102), DILUTED[3])
    eps = q4_from_shares(year(diluted=diluted, income=income), NO_SPLITS, PRIOR)
    assert eps["diluted"] == D("0.49")  # 0.48 on the filed count


def test_a_count_tagged_in_thousands_is_put_on_shares() -> None:
    basic = (D("0.1"), D(100), D(100), BASIC[3])
    diluted = (D("0.102"), D(102), D(102), DILUTED[3])
    eps = (D("0.49"), D("0.50"), D("0.48"))
    result = q4_from_shares(year(basic, diluted, eps=eps), NO_SPLITS, PRIOR)
    assert result == {"basic": D("0.50"), "diluted": D("0.49")}


def test_a_profit_q4_in_a_loss_year_is_left_alone() -> None:
    income = (D(-50), D(-51), D(-49), D(52))
    assert q4_from_shares(year(income=income), NO_SPLITS, PRIOR) is None


def test_a_loss_q4_divides_by_basic_shares() -> None:
    income = (D(-50), D(-51), D(-49), D(-52))
    eps = q4_from_shares(year(income=income), NO_SPLITS, PRIOR)
    assert eps["diluted"] == D("-0.50")


def test_agrees_within_two_cents_or_three_percent() -> None:
    assert agrees(D("0.49"), D("0.51"))
    assert not agrees(D("0.10"), D("0.13"))
    assert agrees(D("14.08"), D("14.40"))  # 3% of 14.40 is 0.43
    assert not agrees(D("1.53"), D("1.47"))  # AMD's 2020: convertibles


def _table(
    q4_value: Decimal, income: str = "us-gaap:NetIncomeLoss"
) -> tuple[pl.DataFrame, pl.DataFrame]:
    rows = []
    concepts = {
        "us-gaap:WeightedAverageNumberOfSharesOutstandingBasic": BASIC,
        "us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding": DILUTED,
        income: INCOME,
    }
    for concept, values in concepts.items():
        for q in range(4):
            rows.append((concept, q + 1, values[q], "10-Q" if q < 3 else "10-K"))
    rows.append(("us-gaap:EarningsPerShareDiluted", 4, q4_value, "calculated"))
    table = pl.DataFrame(
        {
            "id": [str(i) for i in range(len(rows))],
            "statement": ["Income Statement"] * len(rows),
            "axis": [None] * len(rows),
            "is_abstract": [False] * len(rows),
            "fiscal_year": [2023] * len(rows),
            "fiscal_quarter": [r[1] for r in rows],
            "concept": [r[0] for r in rows],
            "value": [r[2] for r in rows],
            "original_value": [r[2] for r in rows],
            "source_type": [r[3] for r in rows],
            "period_end": [ENDS[r[1] - 1] for r in rows],
            "filing_id": [r[1] for r in rows],
        },
        schema_overrides={
            "value": pl.Decimal(38, 10),
            "original_value": pl.Decimal(38, 10),
            "axis": pl.Utf8,
        },
    )
    filings = pl.DataFrame({"id": [1, 2, 3, 4], "filing_date": list(FILED)})
    return table, filings


def _q4(table: pl.DataFrame) -> Decimal:
    return table.filter(pl.col("concept").str.ends_with("Diluted"))["value"][0]


def test_the_subtraction_yields_where_the_two_agree() -> None:
    table, filings = _table(D("0.5000"))
    result = with_q4_from_shares(table, filings, None, 1)
    assert _q4(result) == D("0.49")
    assert result["original_value"][-1] == D("0.49")


def test_the_subtraction_stands_where_they_disagree() -> None:
    table, filings = _table(D("0.6000"))
    result = with_q4_from_shares(table, filings, None, 1)
    assert _q4(result) == D("0.60")


def test_net_income_tagged_as_profit_loss_is_read() -> None:
    """Visa tags its net income as ``ProfitLoss``."""
    table, filings = _table(D("0.5000"), income="us-gaap:ProfitLoss")
    assert _q4(with_q4_from_shares(table, filings, None, 1)) == D("0.49")
