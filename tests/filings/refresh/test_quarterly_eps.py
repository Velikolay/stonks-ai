"""Q4 EPS from net income and Q4's share count (:mod:`...quarterly.eps`)."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Optional

import polars as pl

from filings.refresh.stages.quarterly.eps import (
    Count,
    Year,
    agrees,
    is_share_count,
    q4_from_shares,
    with_q4_from_shares,
    with_q4s,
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
        "is_applied": pl.Boolean,
    }
)
# 90, 91 and 92 days at 100 basic and 102 diluted, then 92 days at 104 and
# 106: the year's weighted averages are 36,868 / 365 and 37,598 / 365.
BASIC = (D(100), D(100), D(100), D("101.0082"))
DILUTED = (D(102), D(102), D(102), D("103.0082"))
INCOME = (D(50), D(51), D(49), D(52))
DECIMAL = pl.Decimal(38, 10)


def year(basic=BASIC, diluted=DILUTED, income=INCOME, filed=FILED, eps=()) -> Year:
    inputs = Year()
    for i in range(4):
        q = i + 1
        inputs.shares["basic"][q] = Count(basic[i], ENDS[i], filed[i])
        inputs.shares["diluted"][q] = Count(diluted[i], ENDS[i], filed[i])
        inputs.income[q] = income[i]
    inputs.eps.update({i + 1: e for i, e in enumerate(eps)})
    return inputs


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
            "is_applied": [True],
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


def test_a_year_count_of_zero_is_left_alone() -> None:
    basic = BASIC[:3] + (D(0),)
    assert q4_from_shares(year(basic=basic), NO_SPLITS, PRIOR) is None


def test_dilutive_shares_alone_are_no_count() -> None:
    assert is_share_count("us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding")
    assert not is_share_count(
        "us-gaap:WeightedAverageNumberDilutedSharesOutstandingAdjustment"
    )


def test_agrees_within_two_cents_or_three_percent() -> None:
    assert agrees(D("0.49"), D("0.51"))
    assert not agrees(D("0.10"), D("0.13"))
    assert agrees(D("14.08"), D("14.40"))  # 3% of 14.40 is 0.43
    assert not agrees(D("1.53"), D("1.47"))  # AMD's 2020: convertibles


BASIC_CONCEPT = "us-gaap:WeightedAverageNumberOfSharesOutstandingBasic"
CONCEPTS = {
    BASIC_CONCEPT: BASIC,
    "us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding": DILUTED,
}


def _table(
    q4_value: Decimal,
    income: str = "us-gaap:NetIncomeLoss",
    q3_basic: Optional[Decimal] = None,
) -> pl.DataFrame:
    rows = []
    for concept, values in {**CONCEPTS, income: INCOME}.items():
        for q in range(4):
            rows.append([concept, q + 1, values[q], "10-Q" if q < 3 else "10-K"])
    if q3_basic is not None:
        rows[2][2] = q3_basic
    rows.append(["us-gaap:EarningsPerShareDiluted", 4, q4_value, "calculated"])
    return pl.DataFrame(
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
            "original_filing_id": [r[1] for r in rows],
        },
        schema_overrides={"value": DECIMAL, "original_value": DECIMAL, "axis": pl.Utf8},
    )


FILINGS = pl.DataFrame({"id": [1, 2, 3, 4], "filing_date": list(FILED)})


def _facts(rows: list[tuple] = ()) -> pl.DataFrame:
    """Normalized facts: id, period, value of the basic count at Q3."""
    return pl.DataFrame(
        {
            "id": [r[0] for r in rows],
            "concept": [BASIC_CONCEPT] * len(rows),
            "axis": [""] * len(rows),
            "period": [r[1] for r in rows],
            "period_end": [ENDS[2]] * len(rows),
            "filing_id": [3] * len(rows),
            "value": [r[2] for r in rows],
        },
        schema={
            "id": pl.Utf8,
            "concept": pl.Utf8,
            "axis": pl.Utf8,
            "period": pl.Utf8,
            "period_end": pl.Date,
            "filing_id": pl.Int64,
            "value": DECIMAL,
        },
    )


def _q4(table: pl.DataFrame) -> Decimal:
    return table.filter(pl.col("concept").str.ends_with("Diluted"))["value"][0]


def test_the_subtraction_yields_where_the_two_agree() -> None:
    result = with_q4_from_shares(_table(D("0.5000")), _facts(), FILINGS, NO_SPLITS, 1)
    assert _q4(result) == D("0.49")
    assert result["original_value"][-1] == D("0.49")


def test_the_subtraction_stands_where_they_disagree() -> None:
    result = with_q4_from_shares(_table(D("0.6000")), _facts(), FILINGS, NO_SPLITS, 1)
    assert _q4(result) == D("0.60")


def test_net_income_tagged_as_profit_loss_is_read() -> None:
    """Visa tags its net income as ``ProfitLoss``."""
    table = _table(D("0.5000"), income="us-gaap:ProfitLoss")
    assert _q4(with_q4_from_shares(table, _facts(), FILINGS, NO_SPLITS, 1)) == D("0.49")


def test_a_third_quarter_count_is_the_quarters_not_the_nine_months() -> None:
    """Moody's fiscal 2023 third quarter: the table kept the nine months'
    average; the 10-Q's own quarter is beside it in the facts."""
    table = _table(D("0.5000"), q3_basic=D(10))
    nine_months = [("2", "YTD", D(10)), ("q3", "Q", D(100))]
    result = with_q4_from_shares(table, _facts(nine_months), FILINGS, NO_SPLITS, 1)
    assert _q4(result) == D("0.49")


def test_a_count_with_no_quarter_beside_its_nine_months_leaves_the_year() -> None:
    table = _table(D("0.5000"), q3_basic=D(10))
    result = with_q4_from_shares(
        table, _facts([("2", "YTD", D(10))]), FILINGS, NO_SPLITS, 1
    )
    assert _q4(result) == D("0.50")


def test_a_restated_value_stays_where_the_q4_is_replaced() -> None:
    table = pl.DataFrame(
        {
            "id": ["a"],
            "value": [D("1.10")],
            "original_value": [D("1.00")],
            "filing_id": [7],
            "original_filing_id": [5],
            "source_type": ["calculated"],
        },
        schema_overrides={"value": DECIMAL, "original_value": DECIMAL},
    )
    q4s = pl.DataFrame(
        {
            "id": ["a"],
            "q4": [D("0.99")],
            "q4_filing_id": [6],
            "q4_source_type": ["10-K"],
        },
        schema_overrides={"q4": DECIMAL},
    )
    row = with_q4s(table, q4s).row(0, named=True)
    assert (row["value"], row["filing_id"], row["source_type"]) == (
        D("1.10"),
        7,
        "calculated",
    )
    assert (row["original_value"], row["original_filing_id"]) == (D("0.99"), 6)
