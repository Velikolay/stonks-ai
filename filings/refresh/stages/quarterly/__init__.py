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
7. :mod:`.restated_eps`: a moved year's EPS follows its net income onto
   next year's reprints, and its restated Q4 is checked like steps 5-6.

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

from filings.core.inputs import CompanyData
from filings.core.schemas import QUARTERLY_FINANCIALS

from ...rules.openings import opening_lines, opens_period
from ...rules.prior_periods import (
    as_reprints,
    attached_early_quarters,
    filings_with_prior,
    with_reprinted_fourth_quarters,
)
from ...rules.rewrites import apply_rewrites
from ...rules.splits import ShareBasis, company_splits
from .eps import FILED_SOURCE_TYPE, with_q4_from_shares
from .openings import with_quarter_openings
from .q4 import (
    FirstThree,
    annual_members,
    by_year_frame,
    dimension_q4,
    line_q4,
    nine_months,
    quarters_by_year,
    sources_frame,
)
from .restated_eps import following_eps, with_restated_q4
from .restatement import (
    carved_following,
    carved_years,
    dropped_years,
    in_whole_sections,
    line_parents,
    moved_frame,
    moved_years,
    onto_reprints,
    paired_years,
    with_carved_quarters,
    with_moved_priors,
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
from .ytd import (
    CashFlowsFiled,
    annual_openings,
    cash_flows_filed,
    comparative_backfill,
    discrete_quarters,
)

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
    A year's opening balance is not Q4's, and stays out: on any statement
    its filer presented it as ``periodStartLabel``, and on the cash flow
    statement the quarter opens where Q3 closed (:mod:`.openings`). A row
    with no role (a member, or a filing whose roles did not line up) is
    known by its caption, as before roles were stored.
    """
    role = opens_period()
    caption = pl.col("normalized_label").fill_null("").str.contains(
        r"(?i)beginning"
    ) | pl.col("label").fill_null("").str.contains(r"(?i)beginning")
    opening = role | caption
    return annual.filter(
        (pl.col("statement") == "Balance Sheet")
        | pl.col("is_abstract")
        | is_weighted_average_shares()
        | (pl.col("period").is_null() & ~opening)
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
    cash_flows: CashFlowsFiled,
    trace: bool,
) -> pl.DataFrame:
    """The quarterly table on one basis: ``quarters`` and the Q4s they leave.

    ``normalized`` are the facts whose 10-Ks the Q4s subtract from;
    ``filings`` include the prior ones. A cash flow line the year's 10-Qs
    left out subtracts what they held of it (:func:`.ytd.annual_openings`).
    """
    annual = annual_rows(tagged_rows(data, tags, normalized))
    keep = data.keep if trace else (lambda _name, frame: frame)

    basis = ShareBasis.of(
        data.table("filing_splits"), data.company_id, normalized, SERIES
    )
    by_year = quarters_by_year(quarters, filings, basis)
    for key, nine in annual_openings(annual, normalized, cash_flows).items():
        by_year.setdefault(key, FirstThree(nine, None))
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
        pl.col("source_type").alias(FILED_SOURCE_TYPE),
    )
    as_filed = as_filed.unique(subset=ROW_KEY, keep="first", maintain_order=True)
    # A year moved onto a 10-K/A that tags a line under another concept than
    # the original 10-K gives its Q4 that concept: the two rows are one row.
    by_label = _paired_on_label(shown, as_filed)
    joined = shown.join(as_filed, on=ROW_KEY, how="left", nulls_equal=True)
    joined = (
        joined.join(
            by_label.select(
                *ROW_KEY, "_label_value", "_label_filing_id", "_label_source_type"
            ),
            on=ROW_KEY,
            how="left",
            nulls_equal=True,
        )
        .with_columns(
            pl.coalesce("_filed_value", "_label_value").alias("_filed_value"),
            pl.coalesce("_filed_filing_id", "_label_filing_id").alias(
                "_filed_filing_id"
            ),
        )
        .with_columns(
            pl.coalesce(FILED_SOURCE_TYPE, "_label_source_type").alias(
                FILED_SOURCE_TYPE
            )
        )
        .drop("_label_value", "_label_filing_id", "_label_source_type")
    )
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
        .join(
            by_label.select(*_LINE_KEY, pl.col("_filed_concept").alias("concept")),
            on=ROW_KEY,
            how="anti",
            nulls_equal=True,
        )
        .join(shown.select("id"), on="id", how="anti")
        .with_columns(
            pl.col("value").alias("original_value"),
            pl.col("filing_id").alias("original_filing_id"),
            pl.col("source_type").alias(FILED_SOURCE_TYPE),
            pl.lit(None, QUARTERLY_FINANCIALS.schema["value"]).alias("value"),
            pl.lit(None, QUARTERLY_FINANCIALS.schema["value"]).alias("restated_value"),
            pl.lit(None, QUARTERLY_FINANCIALS.schema["restated_filing_id"]).alias(
                "restated_filing_id"
            ),
        )
        .unique(subset=ROW_KEY, keep="first", maintain_order=True)
    )
    return pl.concat([both, dropped.select(both.columns)])


#: A row's key without its concept: one line's period on one cut.
_LINE_KEY = [c for c in ROW_KEY if c != "concept"]


def _paired_on_label(shown: pl.DataFrame, as_filed: pl.DataFrame) -> pl.DataFrame:
    """Shown rows with no as-filed row of their concept, each beside the one
    as-filed row of their label and period that no shown row has."""
    unmatched_shown = shown.filter(~pl.col("is_abstract")).join(
        as_filed.select(ROW_KEY), on=ROW_KEY, how="anti", nulls_equal=True
    )
    unmatched_filed = as_filed.join(
        shown.select(ROW_KEY), on=ROW_KEY, how="anti", nulls_equal=True
    )
    one = pl.len().over(_LINE_KEY) == 1
    return (
        unmatched_shown.select(ROW_KEY)
        .filter(one)
        .join(
            unmatched_filed.filter(one).select(
                *_LINE_KEY,
                pl.col("concept").alias("_filed_concept"),
                pl.col("_filed_value").alias("_label_value"),
                pl.col("_filed_filing_id").alias("_label_filing_id"),
                pl.col(FILED_SOURCE_TYPE).alias("_label_source_type"),
            ),
            on=_LINE_KEY,
            how="inner",
            nulls_equal=True,
        )
    )


def with_parents_in_table(rows: pl.DataFrame, facts: pl.DataFrame) -> pl.DataFrame:
    """``rows`` whose parent is not in the table pointed at the row that is.

    A row's parent is a fact of its own filing. Where the table holds that
    line's period from another filing, the row points there: a year moved
    onto a 10-K/A takes its moved lines from the amendment and the others
    from the original 10-K (Apple's fiscal 2009 operating expenses under
    operating income), on the same concept where the table has it, else on
    the concept the line holds there.
    """
    slot = ["statement", "normalized_label", "axis", "member", "period_end"]
    missing = (
        rows.filter(pl.col("parent_id").is_not_null())
        .select("parent_id")
        .unique()
        .join(rows.select(pl.col("id").alias("parent_id")), on="parent_id", how="anti")
    )
    if missing.is_empty():
        return rows
    parents = facts.join(
        missing, left_on="id", right_on="parent_id", how="semi"
    ).select(pl.col("id").alias("_parent"), "concept", *slot)
    # The line, on its own concept where the table has it: an amendment
    # can tag the line under another (ProfitLoss for NetIncomeLoss).
    twins = parents.join(
        rows.select(pl.col("id").alias("_twin"), pl.col("concept").alias("_c"), *slot),
        on=slot,
        how="inner",
        nulls_equal=True,
    ).select("_parent", "_twin", (pl.col("_c") != pl.col("concept")).alias("_other"))
    # Per row: a parent on another concept of the row's own label can have
    # the row as its only twin, and a row is never its own parent.
    picked = (
        rows.select("id", pl.col("parent_id").alias("_parent"))
        .join(twins, on="_parent", how="inner")
        .filter(pl.col("_twin") != pl.col("id"))
        .sort("id", "_other", "_twin")
        .group_by("id", maintain_order=True)
        .agg(pl.col("_twin").first())
    )
    return (
        rows.join(picked, on="id", how="left")
        .with_columns(pl.coalesce("_twin", "parent_id").alias("parent_id"))
        .drop("_twin")
    )


def run(data: CompanyData) -> pl.DataFrame:
    normalized = data.table("financial_facts_normalized")
    filings = filings_with_prior(data)
    tags = fiscal_tags(filings)
    tagged = tagged_rows(data, tags)
    quarters = quarter_rows(tagged)
    cash_flows = cash_flows_filed(normalized, tags)

    backfill = comparative_backfill(quarters)
    discrete = data.keep(
        "discrete",
        discrete_quarters(
            quarters,
            backfill,
            ytd_anchors(data),
            filings,
            company_splits(data.table("filing_splits"), data.company_id),
            cash_flows,
        ),
    )
    reprinted = paired_years(quarters, discrete, tagged)
    parents = line_parents(normalized, tags)
    moved = in_whole_sections(
        moved_years(reprinted),
        reprinted,
        parents,
        dropped_years(quarters, discrete, tagged),
    )
    # A line next year's 10-Qs carved out of the moved ones follows them,
    # zero in each quarter as filed (:func:`.restatement.carved_following`).
    discrete, carved = with_carved_quarters(
        discrete,
        carved_following(
            moved, reprinted, parents, carved_years(quarters, discrete, tagged)
        ),
        parents,
    )
    moved = [*moved, *(onto_reprints(c) for c in carved)]
    moved = [*moved, *following_eps(moved, quarters, discrete)]
    restated = with_restated_members(
        with_restated_values(with_moved_priors(discrete, moved), moved, reprinted),
        moved,
        normalized,
        filings,
        data.table("dimension_breakdowns"),
    )
    # A 10-K/A that restated its year stands beside quarters filed on the
    # original 10-K's basis: as filed, Q4 subtracts them from the original.
    # A year that moved onto next year's comparatives is on the amendment's.
    amended = restating_amendments(normalized, filings)
    restated_lines = pl.DataFrame(
        [(y.line[1], y.line[2], y.fiscal_tag) for y in moved],
        schema={
            "statement": pl.String,
            "normalized_label": pl.String,
            "original_id": amended.schema["original_id"],
        },
        orient="row",
    )
    shown_facts = as_originally_filed(normalized, amended, restated_lines)
    filed_facts = as_originally_filed(normalized, amended)
    shown = presentation(
        data, restated, moved, shown_facts, tags, filings, cash_flows, trace=True
    )
    if moved or not amended.is_empty():
        filed = presentation(
            data,
            with_restated_values(discrete, [], reprinted),
            [],
            filed_facts,
            tags,
            filings,
            cash_flows,
            trace=False,
        )
    else:
        filed = shown
    result = with_tagged_q4(
        with_q4_from_shares(
            on_both_bases(shown, filed),
            normalized,
            filings,
            data.table("filing_splits"),
            data.company_id,
        ),
        filings,
        data.table("source_documents"),
        data.table("document_cells"),
    )
    result = with_restated_q4(
        result,
        normalized,
        filings,
        data.table("filing_splits"),
        data.company_id,
        data.table("source_documents"),
        data.table("document_cells"),
    ).drop(FILED_SOURCE_TYPE)
    result = with_parents_in_table(
        as_reprints(
            with_reprinted_fourth_quarters(
                attached_early_quarters(result, filings, [*SERIES, "is_abstract"])
            )
        ),
        normalized,
    )
    return apply_rewrites(
        with_quarter_openings(result, opening_lines(normalized)),
        data.table("financial_rewrites"),
        "quarterly",
        data.company_id,
    )
