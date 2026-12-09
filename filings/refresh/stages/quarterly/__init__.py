"""Stage 7: the quarterly presentation layer.

Reads ``financial_facts_normalized``, ``filings``, ``financial_rewrites`` and
the 10-Ks' company facts (``source_documents``, ``document_cells``);
writes ``quarterly_financials``.

1. :mod:`.rows`: 10-K and 10-Q rows tagged with the 10-K closing their year.
2. :mod:`.ytd`: year-to-date totals reduced to discrete quarters, per series.
3. :mod:`.restatement`: a year whose 10-K stands on next year's basis moves
   onto next year's comparatives, per line and year, and its members follow
   onto next year's reprint of them where that adds up.
4. :mod:`.q4`: Q4 as the 10-K minus Q1-Q3, one 10-K per axis and year.
5. :mod:`.eps`: Q4 EPS from net income and Q4's share count, where that
   agrees with the subtraction.
6. :mod:`.tagged`: Q4 EPS as the year's own 10-K tagged it, where it did
   (fiscal years before 2021).

Steps 3 and 4 run twice when a year moved: once restated, which is the
table's ``value``, and once as filed, which is ``original_value``
(:func:`on_both_bases`).

Frames gather and filter the rows and assemble the output. The decisions in
steps 2-4 walk one series, line or axis-year at a time in plain Python, with
the records in :mod:`filings.refresh.records`.

Balance-sheet lines, share counts and other point-in-time amounts come from
the 10-K as Q4 instead of being summed. A period before the company's first
filing (see :mod:`...rules.prior_periods`) is kept only where its series
reaches the first filing without a missing quarter. Quarterly rewrites apply
last.
"""

from __future__ import annotations

import polars as pl

from ...inputs import CompanyData
from ...io.schemas import QUARTERLY_FINANCIALS
from ...rules.prior_periods import (
    as_reprints,
    attached_early_quarters,
    filings_with_prior,
    with_reprinted_fourth_quarters,
)
from ...rules.rewrites import apply_rewrites
from ...rules.splits import ShareBasis, company_splits
from .eps import with_q4_from_shares
from .q4 import (
    annual_members,
    by_year_frame,
    dimension_q4,
    line_q4,
    nine_months,
    quarters_by_year,
    sources_frame,
)
from .restatement import (
    moved_frame,
    moved_years,
    paired_years,
    with_restated_members,
    with_restated_values,
)
from .rows import (
    SERIES,
    annual_rows,
    as_originally_filed,
    fiscal_tags,
    is_weighted_average_shares,
    quarter_rows,
    restating_amendments,
    tagged_rows,
    ytd_anchors,
)
from .tagged import with_tagged_q4
from .ytd import comparative_backfill, discrete_quarters

COLUMNS = QUARTERLY_FINANCIALS.columns


def shown_quarters(restated: pl.DataFrame) -> pl.DataFrame:
    """The 10-Q rows that are quarters, restated where a restatement applies.

    An unreduced YTD is not shown; a header always is, so lines have a row
    to point at. Backfilled comparatives only fed the differencing. A
    restated quarter names the filing that printed its value; the later
    figure of a quarter that stays as filed goes out beside it.
    """
    restated_flag = pl.col("restated_value").is_not_null()
    return restated.filter(
        (~pl.col("drop_ytd") | pl.col("is_abstract"))
        & ~pl.col("is_comparative_backfill")
    ).with_columns(
        pl.coalesce("restated_value", "value").alias("value"),
        pl.coalesce("restated_filing_id", "filing_id").alias("filing_id"),
        pl.when(restated_flag)
        .then(pl.lit("calculated"))
        .otherwise(pl.col("source_type"))
        .alias("source_type"),
        pl.col("reprint_value").alias("restated_value"),
        pl.col("reprint_filing_id").alias("restated_filing_id"),
    )


def point_in_time(annual: pl.DataFrame) -> pl.DataFrame:
    """10-K rows that pass through as Q4: balances, share counts and headers.

    A header filed only on the 10-K is kept because lines point at it.
    Year-start balances ("beginning ...") are not Q4 and stay out.
    """
    beginning = pl.col("normalized_label").fill_null("").str.contains(
        r"(?i)beginning"
    ) | pl.col("label").fill_null("").str.contains(r"(?i)beginning")
    return annual.filter(
        (pl.col("statement") == "Balance Sheet")
        | pl.col("is_abstract")
        | is_weighted_average_shares()
        | (pl.col("period").is_null() & ~beginning)
    )


#: What identifies a row of the table: its unique index.
ROW_KEY = [
    "company_id",
    "statement",
    "concept",
    "normalized_label",
    "period_end",
    "axis",
    "member",
]
#: The columns that hold a row's two bases.
BASES = [
    "original_value",
    "restated_value",
    "original_filing_id",
    "restated_filing_id",
]


def _conform(frame: pl.DataFrame) -> pl.DataFrame:
    """``frame`` as table rows; a basis column it lacks is null."""
    missing = [
        pl.lit(None, QUARTERLY_FINANCIALS.schema[c]).alias(c)
        for c in BASES
        if c not in frame.columns
    ]
    return QUARTERLY_FINANCIALS.conform(frame.with_columns(missing))


def presentation(
    data: CompanyData,
    quarters: pl.DataFrame,
    moved: list,
    normalized: pl.DataFrame,
    tags: pl.DataFrame,
    filings: pl.DataFrame,
    trace: bool,
) -> pl.DataFrame:
    """The quarterly table on one basis: ``quarters`` and the Q4s they leave.

    ``normalized`` are the facts whose 10-Ks the Q4s subtract from;
    ``filings`` include the prior ones.
    """
    annual = annual_rows(tagged_rows(data, tags, normalized))
    keep = data.keep if trace else (lambda _name, frame: frame)

    basis = ShareBasis.of(
        data.table("stock_splits"), data.company_id, normalized, SERIES
    )
    by_year = quarters_by_year(quarters, filings, basis)
    by_year_rows = keep("quarters_by_year", by_year_frame(by_year))
    members = annual_members(normalized, filings, basis)
    nines = nine_months(
        normalized, filings, tags, keep("restated_years", moved_frame(moved)), basis
    )
    member_rows, sources = dimension_q4(members, nines, by_year, basis)
    keep("q4_sources", sources_frame(sources))

    frames = [
        shown_quarters(quarters),
        point_in_time(annual),
        member_rows,
        line_q4(annual, by_year_rows, filings, basis),
    ]
    return pl.concat([_conform(f) for f in frames])


def on_both_bases(shown: pl.DataFrame, filed: pl.DataFrame) -> pl.DataFrame:
    """``shown`` with each row's as-filed figure, and the rows only ``filed`` has.

    ``value`` is the figure shown: restated where a year moved onto next
    year's filings, as filed otherwise. ``original_value`` is the row as the
    filings of its own year give it, a Q4 being that year's 10-K less its
    quarters as filed. ``restated_value`` is the later figure wherever it
    differs, shown or not. A row the restatement dropped (a member next
    year's 10-Q no longer prints) stays with its original value and no
    ``value``.
    """
    as_filed = filed.filter(~pl.col("is_abstract")).select(
        *ROW_KEY,
        pl.col("value").alias("_filed_value"),
        pl.col("filing_id").alias("_filed_filing_id"),
    )
    as_filed = as_filed.unique(subset=ROW_KEY, keep="first", maintain_order=True)
    joined = shown.join(as_filed, on=ROW_KEY, how="left", nulls_equal=True)
    moved = (
        ~pl.col("is_abstract")
        & pl.col("value").is_not_null()
        & (
            pl.col("_filed_value").is_null()
            | (pl.col("value") != pl.col("_filed_value"))
        )
    )
    both = joined.with_columns(
        pl.col("_filed_value").alias("original_value"),
        pl.col("_filed_filing_id").alias("original_filing_id"),
        pl.when(moved)
        .then(pl.col("value"))
        .otherwise(pl.col("restated_value"))
        .alias("restated_value"),
        pl.when(moved)
        .then(pl.col("filing_id"))
        .otherwise(pl.col("restated_filing_id"))
        .alias("restated_filing_id"),
    ).drop("_filed_value", "_filed_filing_id")
    # A member the restated quarter reprinted at the figure filed is not
    # restated, so ``value`` is always one of the two bases.
    same = (pl.col("restated_value") == pl.col("original_value")).fill_null(False)
    both = both.with_columns(
        pl.when(~same).then(pl.col("restated_value")).alias("restated_value"),
        pl.when(~same).then(pl.col("restated_filing_id")).alias("restated_filing_id"),
    )
    dropped = (
        filed.filter(~pl.col("is_abstract") & pl.col("value").is_not_null())
        .join(shown.select(ROW_KEY), on=ROW_KEY, how="anti", nulls_equal=True)
        .join(shown.select("id"), on="id", how="anti")
        .with_columns(
            pl.col("value").alias("original_value"),
            pl.col("filing_id").alias("original_filing_id"),
            pl.lit(None, QUARTERLY_FINANCIALS.schema["value"]).alias("value"),
            pl.lit(None, QUARTERLY_FINANCIALS.schema["value"]).alias("restated_value"),
            pl.lit(None, QUARTERLY_FINANCIALS.schema["restated_filing_id"]).alias(
                "restated_filing_id"
            ),
        )
        .unique(subset=ROW_KEY, keep="first", maintain_order=True)
    )
    return pl.concat([both, dropped.select(both.columns)])


def run(data: CompanyData) -> pl.DataFrame:
    normalized = data.table("financial_facts_normalized")
    filings = filings_with_prior(data)
    tags = fiscal_tags(filings)
    tagged = tagged_rows(data, tags)
    quarters = quarter_rows(tagged)

    backfill = comparative_backfill(quarters)
    discrete = data.keep(
        "discrete",
        discrete_quarters(
            quarters,
            backfill,
            ytd_anchors(data),
            filings,
            company_splits(data.table("stock_splits"), data.company_id),
        ),
    )
    reprinted = paired_years(quarters, discrete, tagged)
    moved = moved_years(reprinted)
    restated = with_restated_members(
        with_restated_values(discrete, moved, reprinted),
        moved,
        normalized,
        filings,
        data.table("dimension_breakdowns"),
    )
    # A 10-K/A that restated its year stands beside quarters filed on the
    # original 10-K's basis: as filed, Q4 subtracts them from the original.
    # A year that moved onto next year's comparatives is on the amendment's.
    amended = restating_amendments(normalized, filings)
    moved_tags = sorted({y.fiscal_tag for y in moved})
    shown_facts = as_originally_filed(
        normalized, amended.filter(~pl.col("original_id").is_in(moved_tags))
    )
    filed_facts = as_originally_filed(normalized, amended)
    shown = presentation(data, restated, moved, shown_facts, tags, filings, trace=True)
    if moved or not amended.is_empty():
        filed = presentation(
            data,
            with_restated_values(discrete, [], reprinted),
            [],
            filed_facts,
            tags,
            filings,
            trace=False,
        )
    else:
        filed = shown
    result = with_tagged_q4(
        with_q4_from_shares(
            on_both_bases(shown, filed),
            normalized,
            filings,
            data.table("stock_splits"),
            data.company_id,
        ),
        filings,
        data.table("source_documents"),
        data.table("document_cells"),
    )
    result = as_reprints(
        with_reprinted_fourth_quarters(
            attached_early_quarters(result, filings, [*SERIES, "is_abstract"])
        )
    )
    return apply_rewrites(
        result, data.table("financial_rewrites"), "quarterly", data.company_id
    )
