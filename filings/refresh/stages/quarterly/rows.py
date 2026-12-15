"""The rows quarterly derivation starts from, tagged with their fiscal year.

Every 10-Q is tagged with the 10-K that closes its fiscal year (the first
10-K filed after it); a 10-K is tagged with itself. Q4 is derived per tag.
"""

from __future__ import annotations

from typing import Optional

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of

from ...rules import ordering
from ...rules.periods import (
    DOMESTIC_ANNUAL_FORMS,
    QUARTERLY_FORMS,
    fiscal_year_of,
    on_own_fiscal_period,
)
from ...rules.rounding import differs_beyond_reprint
from ...rules.units import is_weighted_average_shares

SERIES = ["company_id", "statement", "normalized_label", "axis", "member"]


def is_non_additive() -> pl.Expr:
    """Stocks, share counts: never differenced across sub-periods.

    A company extension of the period-end count is still a balance. Per-share
    amounts are not additive either, but a filing that only stored the
    year-to-date column still reduces on the differencing path.
    """
    concept = pl.col("concept")
    return (
        pl.col("period").is_null()
        | is_weighted_average_shares()
        | (
            (pl.col("unit").fill_null("") == "shares")
            & concept.str.contains(r"(?i)SharesOutstanding")
            & ~concept.str.contains(r"(?i)WeightedAverage")
        )
    )


def fiscal_tags(filings: pl.DataFrame) -> pl.DataFrame:
    """10-K and 10-Q filings with the 10-K that closes their fiscal year."""
    ordered = ordering.sort(
        filings.filter(
            pl.col("form_type").is_in([*DOMESTIC_ANNUAL_FORMS, *QUARTERLY_FORMS])
        ),
        ["company_id", "fiscal_period_end", "id"],
    )
    annual_id = pl.when(pl.col("form_type") == "10-K").then(pl.col("id"))
    next_annual = annual_id.shift(-1).backward_fill().over("company_id")
    return ordered.with_columns(
        pl.when(pl.col("form_type") == "10-K")
        .then(pl.col("id"))
        .otherwise(next_annual)
        .alias("fiscal_tag")
    ).select(
        "id",
        "company_id",
        "fiscal_period_end",
        "fiscal_year",
        "fiscal_quarter",
        "fiscal_tag",
    )


def tagged_rows(
    data: CompanyData, tags: pl.DataFrame, facts: pl.DataFrame | None = None
) -> pl.DataFrame:
    """Non-duplicate 10-K and 10-Q rows placed in the fiscal period that closed them.

    A row for an earlier period printed in a later filing gets no tag when
    its own filing was never ingested: that year's 10-K is another year, so
    the row stays out of the Q4 residual. A series takes its header and
    position from its latest period; headers and totals that share a label
    are separate series.
    """
    if facts is None:
        facts = data.table("financial_facts_normalized")
    rows = facts.filter(~pl.col("is_duplicate"))
    joined = rows.join(
        tags.select(
            pl.col("id").alias("fiscal_filing_id"),
            pl.col("fiscal_period_end").alias("filing_period_end"),
            pl.col("fiscal_year").alias("filing_fiscal_year"),
            "fiscal_quarter",
            pl.col("fiscal_tag").alias("filing_fiscal_tag"),
        ),
        on="fiscal_filing_id",
        how="inner",
    )
    ordered = ordering.sort(joined, [ordering.desc("period_end"), ordering.asc("id")])
    tree = [*SERIES, "is_abstract"]
    tagged = ordered.with_columns(
        fiscal_year_of(
            pl.col("filing_fiscal_year"),
            pl.col("filing_period_end"),
            pl.col("period_end"),
        ).alias("fiscal_year"),
        pl.when(pl.col("filing_period_end") == pl.col("period_end"))
        .then(pl.col("filing_fiscal_tag"))
        .alias("fiscal_tag"),
        pl.col("form_type").alias("source_type"),
        pl.col("abstract_id").first().over(tree).alias("abstract_id"),
        pl.col("position").first().over(tree).alias("position"),
    )
    return on_own_fiscal_period(tagged, calendar_of(data.table("filings")))


def quarter_rows(tagged: pl.DataFrame) -> pl.DataFrame:
    """10-Q rows, the raw material of the quarterly table."""
    return tagged.filter(pl.col("source_type").is_in(QUARTERLY_FORMS)).with_columns(
        pl.lit(False).alias("is_comparative_backfill")
    )


def annual_rows(tagged: pl.DataFrame) -> pl.DataFrame:
    """10-K rows: point-in-time lines pass through as Q4; flows give Q4 by subtraction."""
    return tagged.filter(pl.col("source_type").is_in(DOMESTIC_ANNUAL_FORMS))


def ytd_anchors(data: CompanyData) -> pl.DataFrame:
    """Year-to-date totals dedup hid behind a published quarter of the same date.

    It is a duplicate of that quarter, so it is not shown; Q4 still subtracts
    it from the annual figure. It must be the same line of the same filing,
    since one filing can print two lines under one label.
    """
    keys = [*SERIES, "period_end", "filing_id", "concept"]
    ytd = data.table("financial_facts_normalized").filter(
        pl.col("is_duplicate") & (pl.col("period") == "YTD") & ~pl.col("is_abstract")
    )
    return ordering.distinct_on(ytd, keys, [ordering.desc("id")]).select(
        *keys, pl.col("value").alias("anchor_value")
    )


#: The slot an amendment's row and the original 10-K's row share: dedup's
#: partition, so a line the amendment tags with another concept is still a twin.
TWIN = [*SERIES, "period_end", "period", "is_abstract"]


def restating_amendments(facts: pl.DataFrame, filings: pl.DataFrame) -> pl.DataFrame:
    """``company_id, amendment_id, original_id, period_end``: 10-K/As that restated their year.

    A 10-K/A for the period of a 10-K that prints an undimensioned income
    line of that year at another value, beyond rounding. Dedup prefers the
    amendment, so the year's 10-Qs, filed before it, are on the original's
    basis: Apple's fiscal 2009 10-K/A applied the new revenue rules
    (42,905 million against the 10-K's 36,537), while its third-quarter
    10-Q's nine months of 26,667 stayed on the old ones.
    """
    annual = filings.filter(pl.col("form_type").is_in(DOMESTIC_ANNUAL_FORMS)).select(
        "company_id", pl.col("fiscal_period_end").alias("period_end"), "id", "form_type"
    )
    pairs = (
        annual.filter(pl.col("form_type") == "10-K/A")
        .rename({"id": "amendment_id"})
        .drop("form_type")
        .join(
            annual.filter(pl.col("form_type") == "10-K")
            .rename({"id": "original_id"})
            .drop("form_type"),
            on=["company_id", "period_end"],
            how="inner",
        )
    )
    lines = facts.filter(
        (pl.col("statement") == "Income Statement")
        & (pl.col("axis") == "")
        & ~pl.col("is_abstract")
        & pl.col("value").is_not_null()
    ).select(*TWIN, "filing_id", "value")
    differs = (
        pairs.join(
            lines.rename({"filing_id": "amendment_id", "value": "amended"}),
            on=["company_id", "amendment_id", "period_end"],
            how="inner",
        )
        .join(
            lines.rename({"filing_id": "original_id", "value": "original"}),
            on=[c for c in TWIN if c != "period_end"] + ["original_id", "period_end"],
            how="inner",
        )
        .filter(differs_beyond_reprint(pl.col("original"), pl.col("amended")))
    )
    return differs.select(
        "company_id", "amendment_id", "original_id", "period_end"
    ).unique(maintain_order=True)


def as_originally_filed(
    facts: pl.DataFrame,
    amendments: pl.DataFrame,
    restated_lines: Optional[pl.DataFrame] = None,
) -> pl.DataFrame:
    """``facts`` with each restating amendment's year back on the original 10-K.

    Where the original prints a slot the amendment also prints, the
    original's row takes the place the amendment's row held in dedup and
    the amendment's row is left out, so the year's Q4 is the 10-K its
    quarters were filed beside less those quarters. A slot only the
    amendment prints keeps the amendment's row. Only amounts for the year
    are swapped: a Q4 balance is the amendment's, as the yearly table shows
    it. With two amendments, the slot's flag is the one dedup kept, if any;
    with two original rows in one slot, the lowest id takes it.

    ``restated_lines`` (``statement``, ``normalized_label``, ``original_id``)
    keep the amendment: lines whose year moved onto next year's
    comparatives, which stand on the amendment's basis. Every other line of
    that year stays on the original.
    """
    if amendments.is_empty():
        return facts
    own_year = amendments.select(
        pl.col("amendment_id").alias("filing_id"), "original_id", "period_end"
    ).unique()
    flows = (pl.col("statement") != "Balance Sheet") & pl.col("period").is_not_null()
    amended = facts.filter(flows).join(own_year, on=["filing_id", "period_end"])
    if restated_lines is not None and not restated_lines.is_empty():
        amended = amended.join(
            restated_lines,
            on=["statement", "normalized_label", "original_id"],
            how="anti",
        )
    printed = (
        facts.filter(flows)
        .select(*TWIN, pl.col("filing_id").alias("original_id"))
        .unique()
    )
    twins = amended.join(
        printed, on=[*TWIN, "original_id"], how="semi", nulls_equal=True
    )
    winners = (
        twins.group_by([*TWIN, "original_id"])
        .agg(pl.col("is_duplicate").min().alias("_twin_duplicate"))
        .rename({"original_id": "filing_id"})
    )
    takes = pl.col("id") == pl.col("id").min().over([*TWIN, "filing_id"])
    return (
        facts.filter(~pl.col("id").is_in(twins["id"].implode()))
        .join(winners, on=[*TWIN, "filing_id"], how="left", nulls_equal=True)
        .with_columns(
            pl.when(pl.col("_twin_duplicate").is_not_null() & takes)
            .then(pl.col("_twin_duplicate"))
            .otherwise(pl.col("is_duplicate"))
            .alias("is_duplicate")
        )
        .drop("_twin_duplicate")
    )
