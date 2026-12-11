"""Facts a filing tagged with the wrong sign, put right by the filing's own totals.

A filer now and then tags a line with the opposite sign from the one the
concept and its weight call for, and the next filing reprints the period
with the sign put right. Tesla's FY2021 10-K tags the change in accounts
receivable as -130 and debt repayments as -14,167, both with weight -1, and
its FY2022 10-K reprints 2021 as 130 and 14,167. Taken as filed, the year's
operating and financing lines no longer add up to the totals the same 10-K
tags (22,691 against 11,497 operating, 23,151 against -5,203 financing),
the fourth quarter derived from them is far off (debt repayments of -25,756),
and the reprint, being the same amount with the other sign, restates
nothing.

So which of the two prints is wrong is settled by the filing that printed
it: a fact is a candidate where another filing prints the same concept,
cut, weight and period at exactly the opposite value, and the candidates of
one parent flip when, and only when, the parent fails to equal its
children's weighted sum as filed and equals it with them flipped. Either
side can be the wrong one: Tesla's Q1 2020 10-Q adds up as filed, and it is
the Q1 2021 10-Q's comparative that is inverted, so the comparative flips
there, which the same test applied to the comparative column decides.
Where neither reading adds up, the facts stay as filed.
"""

from __future__ import annotations

from decimal import Decimal
from itertools import combinations
from typing import Iterable

import polars as pl

#: Statements whose facts are checked. A cash flow line's sign is a matter of
#: tagging (an outflow is a positive amount under weight -1), and that is
#: where filers invert it.
STATEMENTS = frozenset({"Cash Flow Statement"})

#: How far a parent may miss its children once flipped: diagnostic 05's
#: tolerance, which admits a small line the filer also inverted but the next
#: filing did not reprint under the same concept (Tesla's FY2021 digital
#: assets loss, 27 against operating cash flow of 11,497).
TOLERANCE = Decimal("0.005")

#: Most candidates under one parent whose every subset is tried; with more,
#: only flipping all of them is.
MAX_SUBSET_SEARCH = 8

#: What a fact and a reprint of it must share to be one line and period.
LINE = ["company_id", "statement", "concept", "axis", "member", "period", "weight"]

#: The two amounts of a fact row: its own period and the comparative beside it.
COLUMNS = ("value", "comparative_value")


def opposite_prints(facts: pl.DataFrame) -> pl.DataFrame:
    """``(id, column)`` of every amount another filing prints with the other sign."""
    usable = facts.filter(
        pl.col("statement").is_in(list(STATEMENTS))
        & (pl.col("axis") == "")
        & pl.col("parent_id").is_not_null()
    )
    own = usable.filter(pl.col("value").is_not_null() & (pl.col("value") != 0)).select(
        *LINE, "period_end", "value", "filing_id", "id"
    )
    reprints = usable.filter(
        pl.col("comparative_value").is_not_null()
        & (pl.col("comparative_value") != 0)
        & pl.col("comparative_period_end").is_not_null()
    ).select(
        *LINE,
        pl.col("comparative_period_end").alias("period_end"),
        "comparative_value",
        pl.col("filing_id").alias("r_filing_id"),
        pl.col("id").alias("r_id"),
    )
    pairs = own.join(
        reprints, on=[*LINE, "period_end"], how="inner", nulls_equal=True
    ).filter(
        (pl.col("comparative_value") == -pl.col("value"))
        & (pl.col("filing_id") != pl.col("r_filing_id"))
    )
    return pl.concat(
        [
            pairs.select("id", pl.lit("value").alias("column")),
            pairs.select(
                pl.col("r_id").alias("id"),
                pl.lit("comparative_value").alias("column"),
            ),
        ]
    ).unique()


def _subsets(candidates: list[tuple[int, Decimal]]) -> Iterable[tuple]:
    if len(candidates) > MAX_SUBSET_SEARCH:
        yield tuple(candidates)
        return
    for size in range(1, len(candidates) + 1):
        yield from combinations(candidates, size)


def flips_that_add_up(
    total: Decimal, children: list[tuple[int, Decimal]], candidates: set[int]
) -> list[int]:
    """The candidates to flip so the children add up to ``total``; none if as filed.

    ``children`` are ``(id, value × weight)``. Of the subsets that bring the
    sum within :data:`TOLERANCE` of the total, the closest wins, then the
    smallest.
    """
    tolerance = max(abs(total) * TOLERANCE, Decimal(1))
    as_filed = sum((c for _, c in children), Decimal(0))
    if abs(total - as_filed) <= tolerance:
        return []
    flippable = [(i, c) for i, c in children if i in candidates]
    best: tuple[Decimal, int, list[int]] | None = None
    for subset in _subsets(flippable):
        flipped = as_filed - 2 * sum((c for _, c in subset), Decimal(0))
        miss = abs(total - flipped)
        if miss > tolerance:
            continue
        key = (miss, len(subset), [i for i, _ in subset])
        if best is None or key[:2] < best[:2]:
            best = key
    return best[2] if best else []


def proven_flips(facts: pl.DataFrame, candidates: pl.DataFrame) -> pl.DataFrame:
    """``(id, column)`` of the candidates whose filing adds up only with them flipped."""
    flips: list[tuple[int, str]] = []
    undimensioned = facts.filter(pl.col("axis") == "")
    for column in COLUMNS:
        ids = candidates.filter(pl.col("column") == column)["id"]
        if ids.is_empty():
            continue
        cand = undimensioned.filter(pl.col("id").is_in(ids.implode()))
        parents = cand["parent_id"].unique().drop_nulls()
        totals = dict(
            undimensioned.filter(pl.col("id").is_in(parents.implode()))
            .select("id", column)
            .iter_rows()
        )
        kids = undimensioned.filter(
            pl.col("parent_id").is_in(parents.implode())
            & pl.col(column).is_not_null()
            & ~pl.col("is_abstract").fill_null(False)
        ).select("parent_id", "id", column, "weight")
        by_parent: dict[int, list[tuple[int, Decimal]]] = {}
        for parent, fact, amount, weight in kids.iter_rows():
            contribution = amount * (weight if weight is not None else Decimal(1))
            by_parent.setdefault(parent, []).append((fact, contribution))
        candidate_ids = set(cand["id"])
        for parent, children in by_parent.items():
            total = totals.get(parent)
            if total is None:
                continue
            for fact in flips_that_add_up(total, children, candidate_ids):
                flips.append((fact, column))
    return pl.DataFrame(
        flips, schema={"id": pl.Int64, "column": pl.String}, orient="row"
    )


def with_signs_their_filings_add_up(facts: pl.DataFrame) -> pl.DataFrame:
    """``facts`` with every proven sign inversion flipped (module docstring)."""
    if facts.is_empty():
        return facts
    candidates = opposite_prints(facts)
    if candidates.is_empty():
        return facts
    flips = proven_flips(facts, candidates)
    if flips.is_empty():
        return facts
    out = facts
    for column in COLUMNS:
        ids = flips.filter(pl.col("column") == column)["id"]
        if ids.is_empty():
            continue
        out = out.with_columns(
            pl.when(pl.col("id").is_in(ids.implode()))
            .then(-pl.col(column))
            .otherwise(pl.col(column))
            .alias(column)
        )
    return out
