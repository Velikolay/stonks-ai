"""Q4 earnings per share from net income and Q4's own share count.

A filer computes each quarter's EPS on that quarter's weighted share count,
so the year less the nine months (:func:`.q4.first_three_quarters`) only
approximates Q4, and it subtracts two figures already rounded to the cent.
Where the 10-K and 10-Qs tag their share counts, Q4's count follows from
the year's: the year's weighted average is the day-weighted average of its
quarters' (ASC 260-10-55-3 for the incremental shares), so

    Q4 shares = (year x days in year - sum of Q1-Q3 x their days) / Q4's days

and Q4 EPS is Q4 net income over it, basic shares for a loss, to the cent
as filers print it. Against 154 printed fourth quarters, the table matched
121 to the cent where the subtraction alone matched 82, and 142 within a
cent against 131; against the 38 that earnings releases printed, 35
against 21.

The count is backed out only where that is sound:

- every count is put on the 10-K's, across a split in ``stock-splits.csv``
  between a 10-Q and it (:func:`splits_after`);
- a count tagged in thousands (NVIDIA's early 10-Qs, 549,574 diluted
  shares) is put on shares where the quarter's net income over its EPS
  implies a count a thousand times its own (:func:`on_shares`);
- a quarter of a loss reports basic shares as diluted, while the year to
  date still counts its dilutive shares when the year shows income: such a
  quarter's diluted count is its basic one plus the year's dilutive shares
  (Microsoft's fiscal 2018 second quarter, a loss on the Tax Act);
- a profit Q4 in a loss year is left alone, since the year's diluted count
  is then its basic one and says nothing of Q4's dilution;
- the result must lie within a quarter of the year's count.

Convertible notes break the back-out: the year's diluted count can fall
below every quarter's (AMD's 2020, 1,207 million against 1,215 to 1,227).
So the result replaces the subtraction only within :data:`TOLERANCE` (2
cents) or :data:`RELATIVE` (3%) of it, whichever is wider; otherwise the
subtraction stands. Chosen with each company held out in turn, the same
bounds won in 11 of 13 folds and matched 109 to the cent.
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Optional

import polars as pl

#: The calculated Q4s this applies to: the company's EPS, not a part of it.
EPS = re.compile(r"(?i)^[^:]*:EarningsPerShare(Basic|Diluted|BasicAndDiluted)$")
SHARES = re.compile(r"(?i)^[^:]*:WeightedAverage\w*Share\w*$")
#: The numerator, by preference: net income less preferred dividends and
#: participating securities where the filer tags it.
NET_INCOME = (
    "us-gaap:NetIncomeLossAvailableToCommonStockholdersBasic",
    "us-gaap:NetIncomeLossAvailableToCommonStockholdersDiluted",
    "us-gaap:NetIncomeLoss",
)
#: Else the consolidated line less the noncontrolling interests' share, as
#: the KPI tables read net income (:mod:`..kpis.statements`): Visa tags its
#: net income as ``ProfitLoss``.
CONSOLIDATED = "us-gaap:ProfitLoss"
TO_NONCONTROLLING = (
    "us-gaap:NetIncomeLossAttributableToNoncontrollingInterest",
    "us-gaap:IncomeLossFromContinuingOperationsAttributableToNoncontrollingEntity",
)
TOLERANCE = Decimal("0.02")
RELATIVE = Decimal("0.03")
#: Q4's count against the year's.
LOW, HIGH = Decimal("0.75"), Decimal("1.33")
#: A filer prints EPS to the cent, and this is its own arithmetic.
CENT = Decimal("0.01")


def _kinds(concept: str) -> tuple[str, ...]:
    local = concept.split(":", 1)[-1].lower()
    if "basicanddiluted" in local:
        return ("basic", "diluted")
    if "diluted" in local:
        return ("diluted",)
    if "basic" in local or local.startswith("weightedaveragenumberofsharesoutstanding"):
        return ("basic",)
    return ()


@dataclass(frozen=True)
class Count:
    value: Decimal
    period_end: date
    filed: Optional[date]
    us_gaap: bool


def splits_after(splits: pl.DataFrame, filed: Optional[date], until: Optional[date]):
    """Shares per share for the splits effective after ``filed`` and by ``until``."""
    factor = Decimal(1)
    if filed is None or until is None:
        return factor
    for effective, new, old in splits.select(
        "effective_date", "new_shares", "old_shares"
    ).iter_rows():
        if filed < effective <= until:
            factor *= Decimal(new) / Decimal(old)
    return factor


def on_shares(count: Decimal, income: Optional[Decimal], eps: Optional[Decimal]):
    """``count`` on shares where its quarter implies a thousand times it."""
    if income is None or eps is None or abs(eps) < Decimal("0.05") or not count:
        return count
    ratio = income / eps / count
    if 300 < ratio < 3000:
        return count * 1000
    if Decimal(1) / 3000 < ratio < Decimal(1) / 300:
        return count / 1000
    return count


def _value(row: dict) -> Optional[Decimal]:
    """The row as filed: a Q4 of a moved year keeps its own basis here too."""
    v = row["original_value"]
    return row["value"] if v is None else v


def q4_from_shares(year: dict, splits: pl.DataFrame, prior_end: Optional[date]):
    """Q4 basic and diluted EPS of one year, or None where unsound.

    ``year`` maps (kind, quarter) to the inputs: ``("income", q)``,
    ``("eps", q)`` and ``(("shares", kind), q)`` with quarter 4 the year's
    count.
    """
    counts = {
        k: [year.get((("shares", k), q)) for q in (1, 2, 3, 4)]
        for k in ("basic", "diluted")
    }
    income = [year.get(("income", q)) for q in (1, 2, 3, 4)]
    eps = [year.get(("eps", q)) for q in (1, 2, 3, 4)]
    if any(c is None for cs in counts.values() for c in cs) or income[3] is None:
        return None
    if any(i is None for i in income[:3]):
        return None
    annual_income = sum(income, Decimal(0))
    filed_10k = counts["diluted"][3].filed

    on_10k = {}
    for kind, cs in counts.items():
        quarters = [
            on_shares(c.value, income[i], eps[i])
            * splits_after(splits, c.filed, filed_10k)
            for i, c in enumerate(cs[:3])
        ]
        year_count = cs[3].value
        median = sorted(quarters)[1]
        if median and 300 < median / year_count < 3000:
            year_count *= 1000
        on_10k[kind] = (quarters, year_count)

    if annual_income > 0:
        dilution = on_10k["diluted"][1] - on_10k["basic"][1]
        diluted = [
            on_10k["basic"][0][i] + dilution if income[i] < 0 else q
            for i, q in enumerate(on_10k["diluted"][0])
        ]
        on_10k["diluted"] = (diluted, on_10k["diluted"][1])
    elif income[3] >= 0:
        return None

    ends = [c.period_end for c in counts["diluted"]]
    start = prior_end
    if start is None or not 350 <= (ends[3] - start).days <= 380:
        start = ends[0] - (ends[1] - ends[0])
    starts = [start, *ends[:3]]
    days = [Decimal((e - s).days) for s, e in zip(starts, ends)]
    if any(d <= 0 for d in days):
        return None
    year_days = sum(days, Decimal(0))

    result = {}
    for kind, (quarters, year_count) in on_10k.items():
        q4 = (
            year_count * year_days - sum(q * d for q, d in zip(quarters, days))
        ) / days[3]
        if year_count <= 0 or not LOW < q4 / year_count < HIGH:
            return None
        result[kind] = q4
    denominator = {
        "basic": result["basic"],
        "diluted": result["basic"] if income[3] < 0 else result["diluted"],
    }
    return {
        kind: (income[3] / count).quantize(CENT, ROUND_HALF_UP)
        for kind, count in denominator.items()
    }


def agrees(shares: Decimal, subtraction: Decimal) -> bool:
    """Within two cents or 3% of the subtraction, whichever is wider."""
    return abs(shares - subtraction) <= max(TOLERANCE, RELATIVE * abs(subtraction))


def with_q4_from_shares(
    table: pl.DataFrame,
    filings: pl.DataFrame,
    splits: Optional[pl.DataFrame],
    company_id: int,
) -> pl.DataFrame:
    """``table`` with each calculated Q4 EPS taken from net income and shares
    where that agrees with the subtraction."""
    if splits is None:
        splits = pl.DataFrame(
            schema={
                "company_id": pl.Int32,
                "effective_date": pl.Date,
                "new_shares": pl.Int32,
                "old_shares": pl.Int32,
            }
        )
    splits = splits.filter(pl.col("company_id") == company_id)
    filed = dict(filings.select("id", "filing_date").iter_rows())
    rows = table.filter(
        (pl.col("statement") == "Income Statement")
        & (pl.col("axis").fill_null("") == "")
        & ~pl.col("is_abstract")
        & pl.col("fiscal_quarter").is_not_null()
        & (
            pl.col("concept").is_in([*NET_INCOME, CONSOLIDATED, *TO_NONCONTROLLING])
            | pl.col("concept").str.contains(EPS.pattern)
            | pl.col("concept").str.contains(SHARES.pattern)
        )
    )
    years: dict[int, dict] = defaultdict(dict)
    q4_eps: list[dict] = []
    year_end: dict[int, date] = {}
    for row in rows.iter_rows(named=True):
        fy, q, concept = row["fiscal_year"], row["fiscal_quarter"], row["concept"]
        value = _value(row)
        if value is None:
            continue
        year = years[fy]
        if concept in NET_INCOME:
            rank = NET_INCOME.index(concept)
            if year.get(("income_rank", q), len(NET_INCOME)) > rank:
                year[("income", q)] = value
                year[("income_rank", q)] = rank
        elif concept == CONSOLIDATED:
            year[("consolidated", q)] = value
        elif concept in TO_NONCONTROLLING:
            rank = TO_NONCONTROLLING.index(concept)
            if year.get(("nci_rank", q), len(TO_NONCONTROLLING)) > rank:
                year[("nci", q)] = value
                year[("nci_rank", q)] = rank
        elif EPS.match(concept):
            if q == 4:
                if row["source_type"] == "calculated":
                    q4_eps.append(row)
            elif "diluted" in concept.lower():
                year[("eps", q)] = value
        elif SHARES.match(concept):
            count = Count(
                value,
                row["period_end"],
                filed.get(row["filing_id"]),
                concept.startswith("us-gaap:"),
            )
            for kind in _kinds(concept):
                key = (("shares", kind), q)
                held = year.get(key)
                if held is None or (count.us_gaap and not held.us_gaap):
                    year[key] = count
            if q == 4:
                year_end[fy] = row["period_end"]

    for year in years.values():
        for q in (1, 2, 3, 4):
            if ("income", q) not in year and ("consolidated", q) in year:
                year[("income", q)] = year[("consolidated", q)] - year.get(
                    ("nci", q), Decimal(0)
                )

    replaced: dict[str, Decimal] = {}
    for row in q4_eps:
        fy = row["fiscal_year"]
        computed = q4_from_shares(years[fy], splits, year_end.get(fy - 1))
        if not computed:
            continue
        kind = "diluted" if "diluted" in row["concept"].lower() else "basic"
        subtraction = _value(row)
        if subtraction is not None and agrees(computed[kind], subtraction):
            replaced[row["id"]] = computed[kind]
    if not replaced:
        return table
    new = pl.DataFrame(
        {"id": list(replaced), "_shares_eps": list(replaced.values())},
        schema={"id": table.schema["id"], "_shares_eps": table.schema["value"]},
    )
    joined = table.join(new, on="id", how="left")
    same = pl.col("value") == pl.col("original_value")
    return joined.with_columns(
        pl.when(
            pl.col("_shares_eps").is_not_null()
            & (same | pl.col("original_value").is_null())
        )
        .then(pl.col("_shares_eps"))
        .otherwise(pl.col("value"))
        .alias("value"),
        pl.when(
            pl.col("_shares_eps").is_not_null() & pl.col("original_value").is_not_null()
        )
        .then(pl.col("_shares_eps"))
        .otherwise(pl.col("original_value"))
        .alias("original_value"),
    ).drop("_shares_eps")
