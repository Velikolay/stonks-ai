"""Stage 8: the annual presentation layer.

Reads ``financial_facts_normalized``, ``filings`` and ``financial_rewrites``;
writes ``yearly_financials``. Every non-duplicate 10-K and 20-F row, placed
in the fiscal year of the filing that closed its period, with the figure the
next annual report reprinted for it where that differs, then the yearly
rewrites. A series takes its header and position from its latest period, so
a line stays put in the tree when the filer reorders statements. The
year before the first filing is its prior filing (see
:mod:`..rules.prior_periods`), the first 10-K's comparative column, and is
on the restated basis only: no report of its own is in XBRL.
"""

from __future__ import annotations

import polars as pl

from ..inputs import CompanyData
from ..io.schemas import YEARLY_FINANCIALS
from ..rules import ordering
from ..rules.periods import ANNUAL_FORMS, FOREIGN_ANNUAL_FORMS, fiscal_year_of
from ..rules.prior_periods import as_reprints, filings_with_prior
from ..rules.rewrites import apply_rewrites

SERIES = ["company_id", "statement", "normalized_label", "axis", "member"]


def with_latest_tree_position(rows: pl.DataFrame) -> pl.DataFrame:
    """Each row's header and position as of its series' latest period.

    A section header and a total can share a label. They are separate series,
    otherwise one takes the other's pointer and a header can point at itself.
    """
    series = [*SERIES, "is_abstract"]
    ordered = ordering.sort(rows, [ordering.desc("period_end"), ordering.asc("id")])
    return ordered.with_columns(
        pl.col("abstract_id").first().over(series).alias("abstract_id"),
        pl.col("position").first().over(series).alias("position"),
    )


def annual_rows(data: CompanyData) -> pl.DataFrame:
    filings = filings_with_prior(data).select(
        pl.col("id").alias("fiscal_filing_id"),
        pl.col("fiscal_year").alias("filing_fiscal_year"),
        pl.col("fiscal_period_end").alias("filing_period_end"),
    )
    facts = data.table("financial_facts_normalized").filter(
        pl.col("form_type").is_in([*ANNUAL_FORMS, *FOREIGN_ANNUAL_FORMS])
        & ~pl.col("is_duplicate")
    )
    joined = facts.join(filings, on="fiscal_filing_id", how="inner").with_columns(
        fiscal_year_of(
            pl.col("filing_fiscal_year"),
            pl.col("filing_period_end"),
            pl.col("period_end"),
        ).alias("fiscal_year"),
        pl.when(pl.col("form_type").is_in(FOREIGN_ANNUAL_FORMS))
        .then(pl.lit("20-F"))
        .otherwise(pl.lit("10-K"))
        .alias("source_type"),
    )
    return with_latest_tree_position(joined)


def later_prints(data: CompanyData) -> pl.DataFrame:
    """Every annual figure a later annual report printed for an earlier year.

    A member's earlier year is a row of the later report, which dedup marked
    a duplicate; a line's is the comparative beside the later year.
    """
    filings = data.table("filings").select(
        pl.col("id").alias("filing_id"),
        pl.col("fiscal_period_end").alias("printed_in"),
    )
    facts = (
        data.table("financial_facts_normalized")
        .filter(
            pl.col("form_type").is_in([*ANNUAL_FORMS, *FOREIGN_ANNUAL_FORMS])
            & ~pl.col("is_abstract")
        )
        .join(filings, on="filing_id", how="inner")
    )
    key = ["statement", "normalized_label", "axis", "member"]
    rows = facts.filter(pl.col("value").is_not_null()).select(
        *key, "period_end", "value", "filing_id", "printed_in"
    )
    comparatives = facts.filter(
        pl.col("comparative_value").is_not_null()
        & pl.col("comparative_period_end").is_not_null()
    ).select(
        *key,
        pl.col("comparative_period_end").alias("period_end"),
        pl.col("comparative_value").alias("value"),
        "filing_id",
        "printed_in",
    )
    return pl.concat([rows, comparatives]).filter(
        pl.col("printed_in") > pl.col("period_end")
    )


def with_both_bases(rows: pl.DataFrame, later: pl.DataFrame) -> pl.DataFrame:
    """Each row's figure as filed, and as the next annual report reprinted it.

    ``value`` stays the figure the year's own report filed. ``restated_value``
    is the first later report's figure for the same line or member when it
    differs by more than rounding: 0.1%, the tolerance a reprint in millions
    of a figure in thousands needs. The same amount with the other sign is a
    change of presentation, not a restatement. A year's quarters cannot
    always follow a restated year (the next 10-K is often on a later basis
    than the next 10-Qs), so the year shown stays as filed.
    """
    key = ["statement", "normalized_label", "axis", "member", "period_end"]
    first = ordering.distinct_on(
        later.select(
            *key,
            pl.col("value").alias("_later"),
            pl.col("filing_id").alias("_later_filing_id"),
            "printed_in",
        ),
        key,
        [ordering.asc("printed_in"), ordering.asc("_later_filing_id")],
    ).drop("printed_in")
    joined = rows.join(first, on=key, how="left")
    gap = (pl.col("_later") - pl.col("value")).abs()
    restated = (
        ~pl.col("is_abstract")
        & (pl.col("_later_filing_id") != pl.col("filing_id"))
        & (gap > pl.max_horizontal(pl.col("value").abs() / 1000, pl.lit(1)))
        & (pl.col("_later") != -pl.col("value"))
    ).fill_null(False)
    return joined.with_columns(
        pl.when(~pl.col("is_abstract")).then(pl.col("value")).alias("original_value"),
        pl.when(~pl.col("is_abstract"))
        .then(pl.col("filing_id"))
        .alias("original_filing_id"),
        pl.when(restated).then(pl.col("_later")).alias("restated_value"),
        pl.when(restated).then(pl.col("_later_filing_id")).alias("restated_filing_id"),
    ).drop("_later", "_later_filing_id")


def run(data: CompanyData) -> pl.DataFrame:
    rows = (
        as_reprints(with_both_bases(annual_rows(data), later_prints(data)))
        .select(YEARLY_FINANCIALS.columns)
        .cast(YEARLY_FINANCIALS.dtypes)
    )
    return apply_rewrites(
        rows, data.table("financial_rewrites"), "yearly", data.company_id
    )
