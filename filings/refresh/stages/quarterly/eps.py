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

- each quarter's count is its own: a 10-Q that printed the year to date
  beside the quarter (Moody's fiscal 2023 third quarter) is read at the
  quarter, and one that printed only the year to date leaves the year out;
- every count is put on the 10-K's, across a split in ``filing_splits``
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

The numerator is net income available to common stockholders where the
filer tags it, else net income, else ``ProfitLoss`` less the noncontrolling
interests' share, as the KPI tables read net income: Visa tags its net
income as ``ProfitLoss``. A filer whose classes share earnings unequally
(Visa's Class A basic EPS divides the income allocated to Class A) misses
by more than the tolerance below and keeps the subtraction.

Convertible notes break the back-out: the year's diluted count can fall
below every quarter's (AMD's 2020, 1,207 million against 1,215 to 1,227).
So the result replaces the subtraction only within :data:`TOLERANCE` (2
cents) or :data:`RELATIVE` (3%) of it, whichever is wider; otherwise the
subtraction stands. Chosen with each company held out in turn, the same
bounds won in 11 of 13 folds and matched 109 to the cent.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Optional, cast

import polars as pl

from ...rules.splits import company_splits

#: The Q4s this applies to: the company's EPS, not a part of it.
EPS = re.compile(r"(?i)^[^:]*:EarningsPerShare(Basic|Diluted|BasicAndDiluted)$")
#: Weighted-average share counts, less ``...DilutedSharesOutstandingAdjustment``:
#: the dilutive shares alone, not a count.
SHARES = re.compile(r"(?i)^[^:]*:WeightedAverage\w*Share\w*$")
NOT_A_COUNT = re.compile(r"(?i)Adjustment")


def is_share_count(concept: str) -> bool:
    return bool(SHARES.match(concept)) and not NOT_A_COUNT.search(concept)


def share_count() -> pl.Expr:
    concept = pl.col("concept").fill_null("")
    return concept.str.contains(SHARES.pattern) & ~concept.str.contains(
        NOT_A_COUNT.pattern
    )


#: The numerator, first found wins: net income less preferred dividends and
#: participating securities where the filer tags it, else net income.
NET_INCOME = (
    "us-gaap:NetIncomeLossAvailableToCommonStockholdersBasic",
    "us-gaap:NetIncomeLossAvailableToCommonStockholdersDiluted",
    "us-gaap:NetIncomeLoss",
)
#: Else the consolidated line less the noncontrolling interests' share.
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
KINDS = ("basic", "diluted")
QUARTERS = (1, 2, 3, 4)


def _kinds(concept: str) -> tuple[str, ...]:
    """The counts a share-count concept is: basic, diluted or both."""
    local = concept.split(":", 1)[-1].lower()
    if "basicanddiluted" in local:
        return KINDS
    if "diluted" in local:
        return ("diluted",)
    if "basic" in local or local.startswith("weightedaveragenumberofsharesoutstanding"):
        return ("basic",)
    return ()


@dataclass(frozen=True)
class Count:
    """A weighted-average share count as filed."""

    value: Decimal
    period_end: date
    filed: Optional[date]


@dataclass
class Year:
    """One fiscal year's inputs, by quarter; quarter 4 is the 10-K's year."""

    income: dict[int, Decimal] = field(default_factory=dict)
    consolidated: dict[int, Decimal] = field(default_factory=dict)
    noncontrolling: dict[int, Decimal] = field(default_factory=dict)
    #: Q1-Q3 diluted EPS as filed, to tell a count in thousands.
    eps: dict[int, Decimal] = field(default_factory=dict)
    shares: dict[str, dict[int, Count]] = field(
        default_factory=lambda: {k: {} for k in KINDS}
    )

    def net_income(self, quarter: int) -> Optional[Decimal]:
        if quarter in self.income:
            return self.income[quarter]
        if quarter in self.consolidated:
            return self.consolidated[quarter] - self.noncontrolling.get(
                quarter, Decimal(0)
            )
        return None


def splits_after(
    splits: pl.DataFrame, filed: Optional[date], until: Optional[date]
) -> Decimal:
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


def on_shares(
    count: Decimal, income: Optional[Decimal], eps: Optional[Decimal]
) -> Decimal:
    """``count`` on shares where its quarter implies a thousand times it."""
    if income is None or eps is None or abs(eps) < Decimal("0.05") or not count:
        return count
    ratio = income / eps / count
    if 300 < ratio < 3000:
        return count * 1000
    if Decimal(1) / 3000 < ratio < Decimal(1) / 300:
        return count / 1000
    return count


def q4_from_shares(
    year: Year, splits: pl.DataFrame, prior_end: Optional[date]
) -> Optional[dict[str, Decimal]]:
    """Q4 basic and diluted EPS of one year, or None where unsound.

    ``prior_end`` is the previous year's end, where the first quarter starts.
    """
    found_income = [year.net_income(q) for q in QUARTERS]
    found_counts = {k: [year.shares[k].get(q) for q in QUARTERS] for k in KINDS}
    if None in found_income or any(None in cs for cs in found_counts.values()):
        return None
    # Every quarter has its income and counts, as just checked.
    income = cast(list[Decimal], found_income)
    counts = cast(dict[str, list[Count]], found_counts)
    filed_10k = counts["diluted"][3].filed

    quarters: dict[str, list[Decimal]] = {}
    annual: dict[str, Decimal] = {}
    for kind, cs in counts.items():
        quarters[kind] = [
            on_shares(c.value, income[i], year.eps.get(i + 1))
            * splits_after(splits, c.filed, filed_10k)
            for i, c in enumerate(cs[:3])
        ]
        annual[kind] = cs[3].value
        if annual[kind] <= 0:
            return None
        if 300 < sorted(quarters[kind])[1] / annual[kind] < 3000:
            annual[kind] *= 1000

    if sum(income, Decimal(0)) > 0:
        dilution = annual["diluted"] - annual["basic"]
        quarters["diluted"] = [
            quarters["basic"][i] + dilution if income[i] < 0 else q
            for i, q in enumerate(quarters["diluted"])
        ]
    elif income[3] >= 0:
        return None

    ends = [c.period_end for c in counts["diluted"]]
    start = prior_end
    if start is None or not 350 <= (ends[3] - start).days <= 380:
        start = ends[0] - (ends[1] - ends[0])
    days = [Decimal((e - s).days) for s, e in zip([start, *ends[:3]], ends)]
    if any(d <= 0 for d in days):
        return None

    q4_count = {}
    for kind in KINDS:
        backed_out = (
            annual[kind] * sum(days, Decimal(0))
            - sum(q * d for q, d in zip(quarters[kind], days))
        ) / days[3]
        if not LOW < backed_out / annual[kind] < HIGH:
            return None
        q4_count[kind] = backed_out
    if income[3] < 0:
        q4_count["diluted"] = q4_count["basic"]
    return {
        kind: (income[3] / q4_count[kind]).quantize(CENT, ROUND_HALF_UP)
        for kind in KINDS
    }


def agrees(shares: Decimal, subtraction: Decimal) -> bool:
    """Within two cents or 3% of the subtraction, whichever is wider."""
    return abs(shares - subtraction) <= max(TOLERANCE, RELATIVE * abs(subtraction))


def as_filed() -> pl.Expr:
    """A row's figure as its own year's filings give it: a moved year's Q4
    keeps that basis too (:func:`.on_both_bases`)."""
    return pl.coalesce("original_value", "value")


#: The source type of a row's as-filed figure, carried while the Q4s are
#: settled so a line sent back to its quarters as filed gets it back.
FILED_SOURCE_TYPE = "_filed_source_type"


def with_q4s(
    table: pl.DataFrame, q4s: pl.DataFrame, basis: str = "original"
) -> pl.DataFrame:
    """``table`` with Q4s replaced on one basis, as filed by default.

    ``q4s`` has ``id``, ``q4`` and optionally ``q4_filing_id`` and
    ``q4_source_type``. The basis's figure (``original_value`` or
    ``restated_value``) is replaced; ``value`` with it where it shows that
    figure, with the filing and source type when given. The other basis
    stays.
    """
    if q4s.is_empty():
        return table
    for name, dtype in (("q4_filing_id", pl.Int64), ("q4_source_type", pl.Utf8)):
        if name not in q4s.columns:
            q4s = q4s.with_columns(pl.lit(None, dtype).alias(name))
    figure, filing = f"{basis}_value", f"{basis}_filing_id"
    joined = table.join(q4s, on="id", how="left")
    hit = pl.col("q4").is_not_null()
    shown = hit & (
        pl.col(figure).is_null() | (pl.col("value") == pl.col(figure))
    ).fill_null(False)
    on_basis = hit & pl.col(figure).is_not_null()

    def replace(column: str, new: str, where: pl.Expr) -> pl.Expr:
        dtype = table.schema[column]
        return (
            pl.when(where & pl.col(new).is_not_null())
            .then(pl.col(new).cast(dtype))
            .otherwise(pl.col(column))
            .alias(column)
        )

    return joined.with_columns(
        replace("value", "q4", shown),
        replace(figure, "q4", on_basis),
        replace("filing_id", "q4_filing_id", shown),
        replace("source_type", "q4_source_type", shown),
        replace(filing, "q4_filing_id", on_basis),
        *(
            [replace(FILED_SOURCE_TYPE, "q4_source_type", on_basis)]
            if basis == "original" and FILED_SOURCE_TYPE in table.columns
            else []
        ),
    ).select(table.columns)


def _years(
    table: pl.DataFrame,
    facts: pl.DataFrame,
    filings: pl.DataFrame,
    basis: Optional[pl.Expr] = None,
) -> tuple[dict[int, Year], dict[int, date]]:
    """Each fiscal year's inputs, and each year's end.

    ``basis`` is the figure read, as filed (:func:`as_filed`) by default."""
    filed = dict(filings.select("id", "filing_date").iter_rows())
    # A share count's own quarter where the 10-Q printed it beside the year
    # to date: the table keeps one of the two (:mod:`.rows`).
    quarter_counts = {
        (r["concept"], r["period_end"], r["filing_id"]): r["value"]
        for r in facts.filter(
            (pl.col("period") == "Q")
            & (pl.col("axis").fill_null("") == "")
            & share_count()
        ).iter_rows(named=True)
    }
    year_to_date = set(
        facts.filter(pl.col("period") == "YTD").select("id").to_series().to_list()
    )
    preference = {c: i for i, c in enumerate([*NET_INCOME, *TO_NONCONTROLLING])}
    rows = (
        table.filter(
            (pl.col("statement") == "Income Statement")
            & (pl.col("axis").fill_null("") == "")
            & ~pl.col("is_abstract")
            & pl.col("fiscal_quarter").is_not_null()
            & (
                pl.col("concept").is_in([*preference, CONSOLIDATED])
                | pl.col("concept").str.contains(EPS.pattern)
                | share_count()
            )
        )
        .with_columns(
            (as_filed() if basis is None else basis).alias("_value"),
            pl.coalesce("original_filing_id", "filing_id").alias("_filing_id"),
            # First found wins: the preferred numerator, a us-gaap count.
            pl.col("concept").replace_strict(preference, default=99).alias("_rank"),
            (~pl.col("concept").str.starts_with("us-gaap:")).alias("_extension"),
        )
        .filter(pl.col("_value").is_not_null())
        .sort("_rank", "_extension", "id")
    )
    years: dict[int, Year] = {}
    ends: dict[int, date] = {}
    for row in rows.iter_rows(named=True):
        fy, q, concept = row["fiscal_year"], row["fiscal_quarter"], row["concept"]
        value = row["_value"]
        year = years.setdefault(fy, Year())
        if concept in NET_INCOME:
            year.income.setdefault(q, value)
        elif concept == CONSOLIDATED:
            year.consolidated.setdefault(q, value)
        elif concept in TO_NONCONTROLLING:
            year.noncontrolling.setdefault(q, value)
        elif EPS.match(concept):
            if q < 4 and "diluted" in concept.lower():
                year.eps.setdefault(q, value)
        elif is_share_count(concept):
            if q in (2, 3) and row["id"] in year_to_date:
                key = (concept, row["period_end"], row["_filing_id"])
                if key not in quarter_counts:
                    continue
                value = quarter_counts[key]
            count = Count(value, row["period_end"], filed.get(row["_filing_id"]))
            for kind in _kinds(concept):
                year.shares[kind].setdefault(q, count)
            if q == 4:
                ends[fy] = row["period_end"]
    return years, ends


def with_q4_from_shares(
    table: pl.DataFrame,
    facts: pl.DataFrame,
    filings: pl.DataFrame,
    splits: pl.DataFrame,
    company_id: int,
) -> pl.DataFrame:
    """``table`` with each calculated Q4 EPS taken from net income and shares
    where that agrees with the subtraction. ``facts`` are the normalized
    facts the table came from, which say whether a count is a quarter's."""
    splits = company_splits(splits, company_id)
    years, ends = _years(table, facts, filings)
    targets = table.filter(
        (pl.col("fiscal_quarter") == 4)
        & (pl.col("source_type") == "calculated")
        & (pl.col("statement") == "Income Statement")
        & (pl.col("axis").fill_null("") == "")
        & pl.col("concept").str.contains(EPS.pattern)
    ).with_columns(as_filed().alias("_value"))
    q4s: dict = {}
    for row in targets.iter_rows(named=True):
        fy = row["fiscal_year"]
        computed = fy in years and q4_from_shares(years[fy], splits, ends.get(fy - 1))
        if not computed or row["_value"] is None:
            continue
        kind = "diluted" if "diluted" in row["concept"].lower() else "basic"
        if agrees(computed[kind], row["_value"]):
            q4s[row["id"]] = computed[kind]
    return with_q4s(
        table,
        pl.DataFrame(
            {"id": list(q4s), "q4": list(q4s.values())},
            schema={"id": table.schema["id"], "q4": table.schema["value"]},
        ),
    )
