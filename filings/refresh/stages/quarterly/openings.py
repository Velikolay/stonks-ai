"""A quarter's opening balance is the closing balance of the quarter before.

A roll-forward's opening balance (:mod:`...rules.openings`: the cash flow
statement's cash at the start of the period) is printed for the filing's
period. A 10-K's year opens where the year before closed, which is right
for the year. A 10-Q prints a year to date, so its opening balance is the
year's: Apple's second-quarter 10-Q opens at the fiscal year's start, not
at the end of the first quarter. The quarter opens at its line's closing
balance the quarter before; with no such quarter, only a first quarter
keeps its printed opening, which is the year's and so the quarter's.
"""

from __future__ import annotations

import polars as pl

from ...rules import ordering
from ...rules.ids import abs_hash_expr
from ...rules.openings import closing_row, is_opening_fact
from ...rules.periods import quarter_apart
from .rows import SERIES

_COMPANY = ["company_id", "statement"]
_LINE = [*_COMPANY, "axis", "member"]


def opening_lines(normalized: pl.DataFrame) -> pl.DataFrame:
    """``company_id, statement, normalized_label, closing_label``: each
    opening line beside the line it opens.

    The closing line is the label the opening's own filings give the
    concept's closing balance in the same column, the most common one where
    a concept was renamed over the years.
    """
    slot = ["filing_id", "statement", "concept", "period_end"]
    undimensioned = normalized.filter(
        (pl.col("axis").fill_null("") == "") & ~pl.col("is_abstract")
    )
    opening = undimensioned.filter(is_opening_fact())
    closing = (
        undimensioned.filter(~is_opening_fact())
        .filter(closing_row(slot))
        .select(*slot, pl.col("normalized_label").alias("closing_label"))
    )
    pairs = (
        opening.join(closing, on=slot, how="inner")
        .group_by(*_COMPANY, "normalized_label", "closing_label")
        .agg(pl.len().alias("_n"), pl.col("period_end").max().alias("_last"))
    )
    return ordering.distinct_on(
        pairs,
        [*_COMPANY, "normalized_label"],
        [
            ordering.desc("_n"),
            ordering.desc("_last"),
            ordering.asc(ordering.by_text("closing_label")),
        ],
    ).select(*_COMPANY, "normalized_label", "closing_label")


def is_opening_line(lines: pl.DataFrame) -> pl.Expr:
    """A row of one of ``lines``' opening lines, undimensioned."""
    labels = lines.select(
        pl.concat_str([*_COMPANY, "normalized_label"], separator="\x1f")
    ).to_series()
    key = pl.concat_str(
        [pl.col("company_id").cast(pl.String), "statement", "normalized_label"],
        separator="\x1f",
    )
    return key.is_in(labels.implode()) & (pl.col("axis").fill_null("") == "")


def with_quarter_openings(rows: pl.DataFrame, lines: pl.DataFrame) -> pl.DataFrame:
    """``rows`` with every opening balance set to the quarter before's close."""
    if lines.is_empty():
        return rows
    lines = lines.with_columns(pl.col("company_id").cast(pl.Int32))
    is_open = is_opening_line(lines) & ~pl.col("is_abstract")
    opening = rows.filter(is_open)
    lines = lines.with_columns(pl.lit("").alias("axis"), pl.lit("").alias("member"))
    closings = (
        rows.filter(~pl.col("is_abstract") & pl.col("value").is_not_null())
        .join(
            lines,
            left_on=[*_LINE, "normalized_label"],
            right_on=[*_LINE, "closing_label"],
            how="inner",
            suffix="_opening",
        )
        .select(
            *_LINE,
            pl.col("normalized_label_opening").alias("normalized_label"),
            pl.col("period_end").alias("closed_on"),
            "concept",
            "label",
            "value",
            "original_value",
            "restated_value",
            "original_filing_id",
            "restated_filing_id",
            "filing_id",
            "unit",
            "position",
            "weight",
            "print_sign",
        )
    )
    periods = (
        rows.filter(pl.col("fiscal_quarter").is_not_null())
        .select("period_end", "fiscal_year", "fiscal_quarter")
        .unique(subset=["period_end"], keep="first")
    )
    # Every quarter the line has a row in, opening or closing, opens there.
    quarters = (
        pl.concat(
            [
                opening.select(*SERIES, "period_end"),
                closings.select(*SERIES, pl.col("closed_on").alias("period_end")),
            ]
        )
        .unique()
        .join(periods, on="period_end", how="left")
    )
    before = (
        quarters.join(closings, on=SERIES, how="inner")
        .filter(quarter_apart(pl.col("period_end"), pl.col("closed_on")))
        .sort("closed_on")
        .unique(subset=[*SERIES, "period_end"], keep="last")
    )
    # Where the quarter printed an opening, the row keeps its own identity
    # and place in the statement; only its amount comes from the close.
    own = ["id", "concept", "label", "position", "parent_id", "abstract_id"]
    printed = opening.select(*SERIES, "period_end", *own).unique(
        subset=[*SERIES, "period_end"], keep="first"
    )
    line_place = (
        opening.sort("period_end")
        .unique(subset=SERIES, keep="last")
        .select(
            *SERIES,
            pl.col("concept").alias("_line_concept"),
            pl.col("label").alias("_line_label"),
            pl.col("position").alias("_line_position"),
        )
    )
    derived = (
        before.join(
            printed.select(
                *SERIES,
                "period_end",
                *[pl.col(c).alias(f"_printed_{c}") for c in own],
            ),
            on=[*SERIES, "period_end"],
            how="left",
        )
        .join(line_place, on=SERIES, how="left")
        .select(
            pl.coalesce(
                "_printed_id",
                abs_hash_expr(
                    "opening",
                    pl.col("company_id"),
                    pl.col("statement"),
                    pl.col("normalized_label"),
                    pl.col("period_end"),
                ),
            ).alias("id"),
            pl.col("_printed_parent_id").alias("parent_id"),
            "company_id",
            "filing_id",
            pl.coalesce("_printed_concept", "_line_concept", "concept").alias(
                "concept"
            ),
            pl.coalesce("_printed_label", "_line_label", "label").alias("label"),
            "normalized_label",
            "value",
            "original_value",
            "restated_value",
            "original_filing_id",
            "restated_filing_id",
            "weight",
            "print_sign",
            "unit",
            "axis",
            "member",
            "statement",
            pl.col("_printed_abstract_id").alias("abstract_id"),
            "period_end",
            "fiscal_year",
            "fiscal_quarter",
            pl.coalesce("_printed_position", "_line_position", "position").alias(
                "position"
            ),
            pl.lit(False).alias("is_abstract"),
            pl.lit(False).alias("is_synthetic"),
            pl.lit("calculated").alias("source_type"),
        )
    )
    # A printed opening with no quarter before it stands only in a first
    # quarter, where the year's opening is the quarter's.
    kept = opening.join(
        derived.select(*SERIES, "period_end"),
        on=[*SERIES, "period_end"],
        how="anti",
    ).filter(pl.col("fiscal_quarter") == 1)
    others = rows.filter(~is_open)
    return pl.concat(
        [others, kept, derived.select(rows.columns)], how="vertical_relaxed"
    )
