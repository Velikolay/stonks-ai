"""``financial_rewrites``: the last-resort edits to the presentation layers.

One row edits one member of one line for one period on the quarterly or
yearly layer, after everything else is derived. ``delete`` removes it,
``set`` replaces its value, and ``add`` inserts it, copied from another
member of that axis and period, or from the undimensioned line when the axis
has no row yet. The copy takes the first such member in the statement, by
position, so the new member sits where the axis starts.
"""

from __future__ import annotations

import polars as pl

from filings.core.ids import abs_hash_expr
from filings.core.schemas import dtypes_of

from . import ordering

KEY = ["company_id", "statement", "normalized_label", "axis", "member", "period_end"]
#: One line's period, whatever the member.
PERIOD = ["company_id", "statement", "normalized_label", "period_end"]


def apply_rewrites(
    frame: pl.DataFrame, rewrites: pl.DataFrame, granularity: str, company_id: int
) -> pl.DataFrame:
    """Apply the company's ``granularity`` rewrites to a presentation frame."""
    mine = rewrites.filter(
        (pl.col("granularity") == granularity) & (pl.col("company_id") == company_id)
    )
    if mine.is_empty():
        return frame
    by_action = {
        a: mine.filter(pl.col("action") == a) for a in ("delete", "set", "add")
    }

    frame = frame.join(by_action["delete"].select(KEY), on=KEY, how="anti")

    updates = by_action["set"].select(*KEY, pl.col("value").alias("new_value"))
    restated = _restated_periods(frame)
    frame = (
        frame.join(updates, on=KEY, how="left")
        .join(restated, on=PERIOD, how="left")
        .with_columns(_basis_edits(frame, pl.col("new_value").is_not_null()))
        .drop("_line_restated")
        .with_columns(
            pl.coalesce("new_value", "value").alias("value"),
            pl.when(pl.col("new_value").is_not_null())
            .then(True)
            .otherwise(pl.col("is_synthetic"))
            .alias("is_synthetic"),
            pl.when(pl.col("new_value").is_not_null())
            .then(pl.lit("calculated"))
            .otherwise(pl.col("source_type"))
            .alias("source_type"),
        )
        .drop("new_value")
    )
    added = _added_rows(frame, by_action["add"], granularity, restated)
    return pl.concat([frame, added.select(frame.columns).cast(dtypes_of(frame.schema))])


def _shows_restated() -> pl.Expr:
    """The row holds a restated figure, or its line shows one that period."""
    own = pl.col("restated_value").is_not_null() & (
        pl.col("value") == pl.col("restated_value")
    )
    return own.fill_null(False) | pl.col("_line_restated").fill_null(False)


def _restated_periods(frame: pl.DataFrame) -> pl.DataFrame:
    """The periods of each line whose undimensioned figure is shown restated.

    A member of such a period is on the restated basis too, whether or not
    its own figure changed: a moved quarter's members follow its line.
    """
    if "original_value" not in frame.columns:
        return pl.DataFrame(
            schema={
                **{c: frame.schema[c] for c in PERIOD},
                "_line_restated": pl.Boolean,
            }
        )
    return (
        frame.filter(
            (pl.col("axis") == "")
            & ~pl.col("is_abstract")
            & pl.col("restated_value").is_not_null()
            & (pl.col("value") == pl.col("restated_value"))
        )
        .select(*PERIOD, pl.lit(True).alias("_line_restated"))
        .unique()
    )


def _basis_edits(frame: pl.DataFrame, edited: pl.Expr) -> list[pl.Expr]:
    """The edit on the basis ``value`` holds, for a frame that keeps both.

    A rewrite corrects the figure shown. That is the restated figure where
    the row or its line shows one, and the original otherwise; the other
    basis stays. A ``set`` to the figure a later filing printed shows that
    print: the row moves onto its restated basis and keeps the figure filed
    (S&P Global's depreciation for two quarters of 2012). Evaluated before
    ``value`` is replaced.
    """
    if "original_value" not in frame.columns:
        return []
    picks_restated = (pl.col("new_value") == pl.col("restated_value")).fill_null(False)
    shows_restated = _shows_restated() | picks_restated
    return [
        pl.when(edited & shows_restated)
        .then(pl.col("new_value"))
        .otherwise(pl.col("restated_value"))
        .alias("restated_value"),
        pl.when(edited & shows_restated)
        .then(pl.coalesce("restated_filing_id", "filing_id"))
        .otherwise(pl.col("restated_filing_id"))
        .alias("restated_filing_id"),
        pl.when(edited & ~shows_restated)
        .then(pl.col("new_value"))
        .otherwise(pl.col("original_value"))
        .alias("original_value"),
        pl.when(edited & picks_restated)
        .then(pl.coalesce("restated_filing_id", "filing_id"))
        .otherwise(pl.col("filing_id"))
        .alias("filing_id"),
    ]


def _added_rows(
    frame: pl.DataFrame, adds: pl.DataFrame, granularity: str, restated: pl.DataFrame
) -> pl.DataFrame:
    """New members, each copied from a sibling or from the undimensioned line."""
    adds = adds.join(frame.select(KEY), on=KEY, how="anti")
    if adds.is_empty():
        return frame.clear()
    sources = frame.filter(~pl.col("is_abstract")).rename(
        {"axis": "source_axis", "member": "source_member"}
    )
    pairs = (
        adds.select(*KEY, pl.col("value").alias("new_value"))
        .join(
            sources.rename({"value": "source_value"}),
            on=["company_id", "statement", "normalized_label", "period_end"],
        )
        .filter(
            (pl.col("source_axis") == pl.col("axis")) | (pl.col("source_axis") == "")
        )
    )
    best = ordering.distinct_on(
        pairs,
        KEY,
        [
            ordering.asc(
                pl.when(pl.col("source_axis") == pl.col("axis")).then(0).otherwise(1)
            ),
            ordering.asc("position"),
            ordering.asc(ordering.by_text("source_member")),
        ],
    )
    # The new member is on the basis shown that period, and only on that one.
    on_one_basis = []
    if "original_value" in frame.columns:
        best = best.join(restated, on=PERIOD, how="left")
        shows_restated = pl.col("_line_restated").fill_null(False)
        on_one_basis = [
            pl.when(shows_restated).then(pl.col("new_value")).alias("restated_value"),
            pl.when(~shows_restated).then(pl.col("new_value")).alias("original_value"),
            pl.when(shows_restated)
            .then(pl.coalesce("restated_filing_id", "filing_id"))
            .alias("restated_filing_id"),
            pl.when(~shows_restated)
            .then(pl.col("original_filing_id"))
            .alias("original_filing_id"),
        ]
    return best.with_columns(on_one_basis).with_columns(
        abs_hash_expr(
            "financial-rewrite",
            granularity,
            pl.col("company_id"),
            pl.col("statement"),
            pl.col("normalized_label"),
            pl.col("axis"),
            pl.col("member"),
            pl.col("period_end"),
        ).alias("id"),
        pl.col("new_value").alias("value"),
        pl.lit(False).alias("is_abstract"),
        pl.lit(True).alias("is_synthetic"),
        pl.lit("calculated").alias("source_type"),
    )
