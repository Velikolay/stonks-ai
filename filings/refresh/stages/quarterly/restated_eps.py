"""Earnings per share of a moved year, on the restated basis.

A year whose net income moved onto next year's comparatives
(:mod:`.restatement`) shows its income restated. Its EPS follows: each of
its first three quarters takes next year's 10-Q reprint of it, and its
fourth is the year as the amendment or 10-K gives it less those three
(:mod:`.q4`), checked like a Q4 as filed (:func:`with_restated_q4`).

A per-share reprint can stand on another share count than the quarter: a
later 10-Q reprints EPS adjusted for a split (Tesla's 2022 quarters, 2.86 as
filed against the 0.95 its 2023 10-Q reprinted). So a quarter follows only
where its reprint agrees with the restated net income over the quarter's
own share count, within :data:`.eps.TOLERANCE` or :data:`.eps.RELATIVE`;
a line follows only where all three do. Apple's fiscal 2010 10-Qs reprinted
fiscal 2009's quarters at 2.50, 1.79 and 2.01 diluted: 2,255, 1,620 and
1,828 million over 901, 904 and 909 million shares.
"""

from __future__ import annotations

from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from typing import Optional, Sequence

import polars as pl

from ...rules.splits import company_splits
from .eps import (
    CENT,
    CONSOLIDATED,
    EPS,
    FILED_SOURCE_TYPE,
    KINDS,
    NET_INCOME,
    Count,
    Year,
    _kinds,
    _years,
    agrees,
    is_share_count,
    on_shares,
    q4_from_shares,
    share_count,
    splits_after,
    with_q4s,
)
from .restatement import LINE, YearBasis, reprints_a_year_back
from .tagged import RELATIVE as TAG_RELATIVE
from .tagged import TOLERANCE as TAG_TOLERANCE
from .tagged import tagged_q4

#: Net income lines in order of preference, as the EPS a filer prints divides.
PREFERENCE = (*NET_INCOME, CONSOLIDATED)


def following_eps(
    moved: Sequence[YearBasis], quarters: pl.DataFrame, discrete: pl.DataFrame
) -> list[YearBasis]:
    """The per-share line-years that follow a moved year's net income."""
    if not moved:
        return []
    undimensioned = (pl.col("statement") == "Income Statement") & (pl.col("axis") == "")
    income = _restated_income(moved, discrete.filter(undimensioned))
    if not income:
        return []
    counts = _counts(discrete.filter(undimensioned))
    reprints = _eps_reprints(quarters.filter(undimensioned))
    # One line-year, named by its latest quarter's concept: a label can
    # carry two concepts across a year.
    own: dict[tuple, str] = {}
    for row in (
        discrete.filter(
            undimensioned
            & pl.col("concept").str.contains(EPS.pattern)
            & pl.col("fiscal_tag").is_in(list(income))
            & pl.col("fiscal_quarter").is_in([1, 2, 3])
        )
        .sort("period_end")
        .iter_rows(named=True)
    ):
        own[(tuple(row[c] for c in LINE), row["fiscal_tag"])] = row["concept"]
    taken = {(y.line, y.fiscal_tag) for y in moved}

    following = []
    for (line, fiscal_tag), concept in sorted(own.items(), key=str):
        if (line, fiscal_tag) in taken:
            continue
        restated = income[fiscal_tag]
        diluted = "diluted" in concept.lower()
        replacements: dict[date, Decimal] = {}
        sources: dict[date, int] = {}
        for end, net in restated.items():
            printed = reprints.get((line, end))
            if printed is None:
                break
            reprint, filing_id = printed
            kind = "diluted" if diluted and net >= 0 else "basic"
            count = counts.get((end, kind))
            if count is None:
                break
            shares = on_shares(count, net, reprint)
            if not shares or not agrees(
                (net / shares).quantize(CENT, ROUND_HALF_UP), reprint
            ):
                break
            replacements[end] = reprint
            sources[end] = filing_id
        if len(replacements) != len(restated) or len(replacements) != 3:
            continue
        total = sum(replacements.values(), Decimal(0))
        following.append(
            YearBasis(
                line=line,
                fiscal_tag=fiscal_tag,
                annual=total,
                next_annual=None,
                own=total,
                comparative=total,
                replacements=replacements,
                sources=sources,
            )
        )
    return following


def _restated_income(
    moved: Sequence[YearBasis], rows: pl.DataFrame
) -> dict[int, dict[date, Decimal]]:
    """Each moved year's restated net income by quarter end, preferred line first."""
    ranks: dict[tuple, int] = {}
    for *line, concept in (
        rows.filter(pl.col("concept").is_in(PREFERENCE))
        .select(*LINE, "concept")
        .unique()
        .iter_rows()
    ):
        rank = PREFERENCE.index(concept)
        ranks[tuple(line)] = min(rank, ranks.get(tuple(line), rank))
    best: dict[int, tuple[int, YearBasis]] = {}
    for year in moved:
        found = ranks.get(year.line)
        if found is None or year.by_ytd:
            continue
        if year.fiscal_tag not in best or found < best[year.fiscal_tag][0]:
            best[year.fiscal_tag] = (found, year)
    return {tag: dict(y.replacements) for tag, (_, y) in best.items()}


def _counts(rows: pl.DataFrame) -> dict[tuple[date, str], Decimal]:
    """Each quarter's own weighted share count by kind, us-gaap first."""
    counts: dict[tuple[date, str], Decimal] = {}
    candidates = (
        rows.filter(
            pl.col("value").is_not_null()
            & ((pl.col("period") == "Q") | (pl.col("fiscal_quarter") == 1))
        )
        .with_columns(
            (~pl.col("concept").str.starts_with("us-gaap:")).alias("_extension")
        )
        .sort("_extension", "concept")
        .select("concept", "period_end", "value")
        .iter_rows()
    )
    for concept, end, value in candidates:
        if not is_share_count(concept):
            continue
        for kind in _kinds(concept):
            counts.setdefault((end, kind), value)
    return counts


def _eps_reprints(quarters: pl.DataFrame) -> dict[tuple, tuple[Decimal, int]]:
    """Each EPS line's quarter as next year's 10-Q printed it, where printed once."""
    printed = (
        quarters.filter(
            pl.col("concept").str.contains(EPS.pattern)
            & (pl.col("period") == "Q")
            & reprints_a_year_back()
        )
        .group_by(*LINE, "comparative_period_end")
        .agg(
            pl.col("comparative_value").unique().alias("values"),
            pl.col("filing_id").min().alias("filing_id"),
        )
        .filter(pl.col("values").list.len() == 1)
    )
    out: dict[tuple, tuple[Decimal, int]] = {}
    for row in printed.iter_rows(named=True):
        line = tuple(row[c] for c in LINE)
        out[(line, row["comparative_period_end"])] = (
            row["values"][0],
            row["filing_id"],
        )
    return out


def with_restated_q4(
    table: pl.DataFrame,
    facts: pl.DataFrame,
    filings: pl.DataFrame,
    splits: pl.DataFrame,
    company_id: int,
    documents: pl.DataFrame,
    cells: pl.DataFrame,
) -> pl.DataFrame:
    """``table`` with each restated Q4 EPS checked like one as filed.

    A moved year's Q4 EPS is the amended or own 10-K's year less the three
    reprints. Where the next 10-K tagged the quarter, within
    :data:`.tagged.TOLERANCE` or :data:`.tagged.RELATIVE` of that and with
    no split between the two 10-Ks, the tag is Q4 (Apple's fiscal 2010
    10-K: 2.77 diluted for fiscal 2009's fourth quarter, where 9.08 less
    6.30 gave 2.78). Else the restated net income over Q4's share count,
    backed out of next year's reprinted counts, is, within
    :func:`.eps.agrees`. Only the restated figure changes;
    ``original_value`` stays as filed.

    Where neither agrees, the year's EPS goes back to the quarters as
    filed. The subtraction alone is no Q4: the year divides by one share
    count and each quarter by its own, and a 10-K/A that restated net
    income and printed no EPS leaves the original 10-K's year to subtract
    from (1.30 less 1.17 is 0.13, where 43 over 100 shares is 0.43).
    """
    # Shown on the restated basis: a moved year with no Q4 as filed (no
    # nine months to subtract) is restated too.
    restated = (
        pl.col("value").is_not_null()
        & (pl.col("value") == pl.col("restated_value"))
        & (
            pl.col("original_value").is_null()
            | (pl.col("value") != pl.col("original_value"))
        )
    ).fill_null(False)
    targets = table.filter(
        restated
        & (pl.col("fiscal_quarter") == 4)
        & (pl.col("source_type") == "calculated")
        & (pl.col("statement") == "Income Statement")
        & (pl.col("axis").fill_null("") == "")
        & pl.col("concept").str.contains(EPS.pattern)
    )
    if targets.is_empty():
        return table

    q4s: dict[int, tuple[Decimal, Optional[int], Optional[str]]] = {}
    # Unconfirmed until the shares or a tag agree with the subtraction.
    unconfirmed: set[int] = set(targets["id"])
    years, ends = _years(table, facts, filings, basis=pl.col("value"))
    company = company_splits(splits, company_id)
    _on_reprinted_counts(years, _reprinted_counts(facts, filings), company)
    for row in targets.iter_rows(named=True):
        fy = row["fiscal_year"]
        computed = fy in years and q4_from_shares(years[fy], company, ends.get(fy - 1))
        kind = "diluted" if "diluted" in row["concept"].lower() else "basic"
        if computed and agrees(computed[kind], row["value"]):
            q4s[row["id"]] = (computed[kind], None, None)
            unconfirmed.discard(row["id"])

    tags = tagged_q4(filings, documents, cells, year_back=True)
    filed = dict(filings.select("id", "filing_date").iter_rows())
    for row in targets.join(tags, on=["concept", "period_end"]).iter_rows(named=True):
        derived = row["value"]
        # A split between the year's 10-K and the next puts the tag on
        # another share count.
        if splits_after(
            company, filed.get(row["filing_id"]), filed.get(row["tagged_filing_id"])
        ) != Decimal(1):
            continue
        if abs(row["tagged_value"] - derived) <= max(
            TAG_TOLERANCE, TAG_RELATIVE * abs(derived)
        ):
            q4s[row["id"]] = (row["tagged_value"], row["tagged_filing_id"], "10-K")
            unconfirmed.discard(row["id"])

    table = _as_filed_where(table, targets.filter(pl.col("id").is_in(unconfirmed)))
    replacements = pl.DataFrame(
        [(i, v, f, s) for i, (v, f, s) in q4s.items()],
        schema={
            "id": table.schema["id"],
            "q4": table.schema["value"],
            "q4_filing_id": pl.Int64,
            "q4_source_type": pl.Utf8,
        },
        orient="row",
    )
    return with_q4s(table, replacements, basis="restated")


def _reprinted_counts(
    facts: pl.DataFrame, filings: pl.DataFrame
) -> dict[tuple[date, str], Count]:
    """Each quarter's weighted share count by kind as next year's 10-Q
    printed it, where printed once, us-gaap first."""
    filed = dict(filings.select("id", "filing_date").iter_rows())
    printed = (
        facts.filter(
            share_count()
            & (pl.col("period") == "Q")
            & (pl.col("axis").fill_null("") == "")
            & reprints_a_year_back()
        )
        .group_by("concept", "comparative_period_end")
        .agg(
            pl.col("comparative_value").unique().alias("values"),
            pl.col("filing_id").min().alias("filing_id"),
        )
        .filter(pl.col("values").list.len() == 1)
        .with_columns(
            (~pl.col("concept").str.starts_with("us-gaap:")).alias("_extension")
        )
        .sort("_extension", "concept")
    )
    counts: dict[tuple[date, str], Count] = {}
    for row in printed.iter_rows(named=True):
        end = row["comparative_period_end"]
        count = Count(row["values"][0], end, filed.get(row["filing_id"]))
        for kind in _kinds(row["concept"]):
            counts.setdefault((end, kind), count)
    return counts


def _on_reprinted_counts(
    years: dict[int, Year],
    reprinted: dict[tuple[date, str], Count],
    splits: pl.DataFrame,
) -> None:
    """Put each year's first three counts on next year's reprint of them.

    A moved year's quarters stand on the reprints' basis, and so do their
    share counts: Meta's 2017 10-Qs reprinted 2016's diluted counts at
    2,905, 2,921 and 2,931 million after ASU 2016-09, against 2,888, 2,904
    and 2,915 filed, which backed Q4's count out at 2,992 million and its
    EPS at 1.19 where Meta reported 1.21 on 2,938. A reprint filed after a
    split since the year's 10-K stands on another count and is left out.
    """
    for year in years.values():
        for kind in KINDS:
            counts = year.shares[kind]
            if 4 not in counts:
                continue
            for q in (1, 2, 3):
                own = counts.get(q)
                later = own and reprinted.get((own.period_end, kind))
                if later and splits_after(
                    splits, counts[4].filed, later.filed
                ) == Decimal(1):
                    counts[q] = later


def _as_filed_where(table: pl.DataFrame, q4s: pl.DataFrame) -> pl.DataFrame:
    """``table`` with the line-years of ``q4s``, members included, back on
    their quarters as filed.

    A quarter no filing of its year printed (a prior period) leaves the
    table; the others show ``original_value``, and Q4 keeps no restated
    figure, since the subtraction was what failed.
    """
    if q4s.is_empty():
        return table
    # The line's members too: they followed with it (EPS by class).
    line_years = ["statement", "normalized_label", "fiscal_year"]
    years = q4s.select(*line_years, pl.lit(True).alias("_back")).unique()
    marked = table.join(years, on=line_years, how="left").with_columns(
        pl.col("_back").fill_null(False)
    )
    back = pl.col("_back")
    q4 = back & (pl.col("fiscal_quarter") == 4)
    return (
        marked.filter(~back | pl.col("original_value").is_not_null())
        .with_columns(
            pl.when(back)
            .then(pl.col("original_value"))
            .otherwise("value")
            .alias("value"),
            pl.when(back)
            .then(pl.col("original_filing_id"))
            .otherwise("filing_id")
            .alias("filing_id"),
            pl.when(back)
            .then(pl.col(FILED_SOURCE_TYPE))
            .otherwise("source_type")
            .alias("source_type"),
            pl.when(q4).then(None).otherwise("restated_value").alias("restated_value"),
            pl.when(q4)
            .then(None)
            .otherwise("restated_filing_id")
            .alias("restated_filing_id"),
        )
        .select(table.columns)
    )
