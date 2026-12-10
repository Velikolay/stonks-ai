"""Resolve each fact's label, sign, unit, dimensions and tree pointers.

Precedence for the label and weight: the concept override, the inferred
``concept_normalization`` row, then the fact as filed. A fact is negated when
its own weight and the resolved weight disagree in sign. A ``parent_concept``
from the override (or the expanded ``hierarchy_normalization``) replaces the
filing's own parent; when that parent is not a fact of the same filing, the
pointer goes to a synthetic row built in :mod:`.synthetic`.
"""

from __future__ import annotations

import polars as pl

from ...rules import coexisting, ordering
from ...rules.facts import display_axis, without_footnote_mark
from ...rules.ids import abs_hash_expr
from ...rules.openings import closes_period, is_opening_fact, opening_name
from ...rules.overrides import best_concept_override
from ...rules.units import is_currency, is_per_share_concept

#: Columns of a resolved row, real or synthetic.
RESOLVED = [
    "id",
    "company_id",
    "filing_id",
    "form_type",
    "concept",
    "label",
    "normalized_label",
    "is_abstract",
    "value",
    "comparative_value",
    "weight",
    "print_sign",
    "preferred_label",
    "unit",
    "axis",
    "member",
    "statement",
    "period_end",
    "comparative_period_end",
    "period",
    "position",
    "parent_id",
    "parent_concept",
    "abstract_id",
    "abstract_concept",
    "is_synthetic",
]


def company_override_unit() -> pl.Expr:
    """The override names a unit and is the company's own (global ones never do)."""
    return (
        pl.col("cno_is_global").fill_null(False).not_()
        & pl.col("cno_unit").is_not_null()
    )


def synthetic_id(
    statement: pl.Expr, concept: pl.Expr, by_period: bool = False
) -> pl.Expr:
    """Id of the row standing in for ``concept`` in a filing that never tagged it.

    With ``by_period``, a printed quarter's parent is its own row: a 10-Q
    prints the quarter beside the year to date, and one subtotal for both
    would add them together. The year to date keeps the plain id.
    """
    plain = abs_hash_expr(statement, concept, pl.col("filing_id"), pl.col("company_id"))
    if not by_period:
        return plain
    quarter = abs_hash_expr(
        statement, concept, pl.col("filing_id"), pl.col("company_id"), "Q"
    )
    return pl.when(is_printed_quarter()).then(quarter).otherwise(plain)


def is_printed_quarter() -> pl.Expr:
    """The row is a 10-Q's printed quarter, not the year to date beside it."""
    return (pl.col("period") == "Q").fill_null(False)


def with_tree_overrides(
    rows: pl.DataFrame,
    facts: pl.DataFrame,
    concept_overrides: pl.DataFrame,
    hierarchy: pl.DataFrame,
    concept_column: str = "concept",
) -> pl.DataFrame:
    """Attach the override, hierarchy row and the parent/abstract facts.

    ``rows`` keep one row per (row, hierarchy parent, parent fact, abstract
    fact); a concept with several expanded parents is repeated. Added columns: ``cno_*``, ``hn_parent_concept``,
    ``hn_parent_concept_source``, ``parent_fact_id``, ``abstract_fact_id``.
    """
    joined = best_concept_override(rows, concept_overrides, concept_column)
    joined = joined.join(
        hierarchy.select(
            "company_id",
            "statement",
            pl.col("concept").alias(concept_column),
            pl.col("parent_concept").alias("hn_parent_concept"),
            pl.col("parent_concept_source").alias("hn_parent_concept_source"),
        ),
        on=["company_id", "statement", concept_column],
        how="left",
    )
    # A parent or header is a line, never one member of it.
    lines = facts.filter(pl.col("axis").fill_null("") == "")
    by_concept = lines.select(
        "company_id",
        "filing_id",
        "statement",
        "concept",
        pl.col("id").alias("found_id"),
    )
    # A printed quarter adds up to the printed quarter of its parent, and the
    # year to date to the year to date.
    by_period = lines.select(
        "company_id",
        "filing_id",
        "statement",
        pl.col("concept").alias("_parent"),
        is_printed_quarter().alias("_quarter"),
        pl.col("id").alias("parent_fact_id"),
    )
    parent = pl.coalesce("cno_parent_concept", "hn_parent_concept")
    joined = (
        joined.with_columns(
            parent.alias("_parent"), is_printed_quarter().alias("_quarter")
        )
        .join(
            by_period,
            on=["company_id", "filing_id", "statement", "_parent", "_quarter"],
            how="left",
        )
        .drop("_quarter")
        .join(
            by_concept.rename(
                {"concept": "cno_abstract_concept", "found_id": "abstract_fact_id"}
            ),
            on=["company_id", "filing_id", "statement", "cno_abstract_concept"],
            how="left",
        )
    )
    return joined


def tree_pointers(own_parent: pl.Expr, own_abstract: pl.Expr) -> list[pl.Expr]:
    """``parent_id``, ``parent_concept``, ``abstract_id``, ``abstract_concept``.

    ``own_parent``/``own_abstract`` apply when no override names a parent.
    A dimension row splits its line and is not a part of the line's parent,
    so override parents apply to undimensioned rows only; otherwise segment
    goodwill would be added into the synthetic Non-current Assets subtotal.
    """
    undimensioned = pl.col("axis").fill_null("") == ""
    parent = pl.when(undimensioned).then(
        pl.coalesce("cno_parent_concept", "hn_parent_concept")
    )
    synthetic_parent = pl.coalesce("cno_parent_concept", "hn_parent_concept_source")
    abstract = pl.col("cno_abstract_concept")
    parent_missing = parent.is_not_null() & pl.col("parent_fact_id").is_null()
    abstract_missing = abstract.is_not_null() & pl.col("abstract_fact_id").is_null()
    return [
        pl.when(parent.is_not_null() & pl.col("parent_fact_id").is_not_null())
        .then(pl.col("parent_fact_id"))
        .when(parent_missing)
        .then(synthetic_id(pl.col("statement"), synthetic_parent, by_period=True))
        .otherwise(own_parent)
        .alias("parent_id"),
        pl.when(parent_missing).then(synthetic_parent).alias("parent_concept"),
        pl.when(abstract.is_not_null() & pl.col("abstract_fact_id").is_not_null())
        .then(pl.col("abstract_fact_id"))
        .when(abstract_missing)
        .then(synthetic_id(pl.col("statement"), abstract))
        .otherwise(own_abstract)
        .alias("abstract_id"),
        pl.when(abstract_missing).then(abstract).alias("abstract_concept"),
    ]


def with_separated_lines(rows: pl.DataFrame) -> pl.DataFrame:
    """``rows`` with ``separated_label``: the label :mod:`...rules.coexisting` moves it to.

    A fact two concepts share a label with in one filing, at different
    amounts, would lose one of the two lines in dedup. The rule moves the
    loser off the label, and its label then beats a global override's; only
    the company's own override beats it, which the rule never moves.
    """
    labelled = rows.select(
        *[c for c in coexisting.COLUMNS if c not in ("shown", "tier", "group_id")],
        *[c for c in ("preferred_label",) if c in rows.columns],
        pl.col("normalized_label").alias("shown"),
        pl.when(pl.col("cno_normalized_label").is_null())
        .then(2)
        .when(pl.col("cno_is_global").fill_null(True))
        .then(1)
        .otherwise(0)
        .alias("tier"),
        pl.col("cn_group").alias("group_id"),
    )
    return rows.join(
        coexisting.separated_labels(labelled),
        on=["statement", "concept", "period_end"],
        how="left",
    )


def with_opening_balances(rows: pl.DataFrame) -> pl.DataFrame:
    """``rows`` with ``opening_label``: the line an opening balance moves to.

    A roll-forward presents one balance twice in a column (see
    :mod:`...rules.openings`), and the filing stores both under the
    column's date and concept. An undimensioned fact presented as
    ``periodStartLabel`` is the opening balance. It is named from the line
    it opens, the label the same filing's closing balance of the concept
    carries (:func:`opening_name`), so it never competes with the closing
    balance in dedup and the closing balance keeps the line. With no
    closing balance beside it, from its own concept's label.
    """
    if "preferred_label" not in rows.columns:
        return rows.with_columns(
            pl.lit(None, pl.String).alias("preferred_label"),
            pl.lit(None, pl.String).alias("opening_label"),
        )
    slot = ["filing_id", "statement", "concept", "period_end"]
    closing = (
        rows.filter(~is_opening_fact() & (pl.col("axis").fill_null("") == ""))
        .with_columns(closes_period().alias("_closes"))
        .sort(["_closes", "position"], descending=True, nulls_last=True)
        .unique(subset=slot, keep="first")
        .select(
            *slot,
            pl.coalesce(
                *[c for c in ("separated_label",) if c in rows.columns],
                "normalized_label",
            ).alias("_closing_label"),
        )
    )
    return (
        rows.join(closing, on=slot, how="left")
        .with_columns(
            pl.when(is_opening_fact())
            .then(opening_name(pl.coalesce("_closing_label", "normalized_label")))
            .alias("opening_label")
        )
        .drop("_closing_label")
    )


def with_usual_weights(rows: pl.DataFrame) -> pl.DataFrame:
    """``rows`` with each line's usual weight where the filer tagged the other.

    A filer now and then changes the sign convention of a line between
    filings: Tesla tagged its finance lease payments as -2.8 to -180.8 with
    weight +1 until 2018, and as 321 to 439 with weight -1 from 2019. Both
    subtract from financing cash flow, but the value shown changed sign, and
    a 10-Q on one convention less a 10-K on the other is no quarter. A line
    (company, statement, label) whose own weights differ takes the weight
    most of its filings tag (the latest on a tie, then +1), and a filing's facts of
    the line on the other weight are negated onto it (``resolved_weight``;
    the caller negates the value). Value times weight, which the rollups
    and every total read, is unchanged.

    Only where the weight is the fact's own, not an override's, and only
    where the filing puts the line under the parent line its usual weight
    sits under: a weight is relative to its parent, and a line moved under
    another subtotal (other income under "Other income (expense), net" one
    year, under income before taxes the next) is weighted against that one.
    A filing that tags the line with both weights printed two lines under
    one caption and is left out.
    """
    line = ["company_id", "statement", "normalized_label"]
    parents = rows.select(
        pl.col("id").alias("parent_id"),
        pl.col("normalized_label").alias("_parent_line"),
    ).unique(subset="parent_id", keep="first")
    facts = (
        rows.filter(
            pl.col("_own_weight")
            & (pl.col("axis").fill_null("") == "")
            & ~pl.col("is_abstract").fill_null(False)
            & pl.col("value").is_not_null()
            & pl.col("weight").is_not_null()
        )
        .join(parents, on="parent_id", how="left")
        .with_columns(pl.col("_parent_line").fill_null(""))
        # A filing that tags one line with both weights printed two lines
        # under one caption (Moody's comprehensive income "Net change" for hedges
        # and for pensions), not one line on another convention.
        .filter(pl.col("weight").n_unique().over("filing_id", *line) == 1)
    )
    by_weight = facts.group_by(*line, "weight").agg(
        pl.col("filing_id").n_unique().alias("_filings"),
        pl.col("period_end").max().alias("_last"),
    )
    mixed = by_weight.filter(pl.len().over(line) > 1)
    if mixed.is_empty():
        return rows.drop("_own_weight")
    usual = ordering.distinct_on(
        mixed,
        line,
        [ordering.desc("_filings"), ordering.desc("_last"), ordering.desc("weight")],
    ).select(*line, pl.col("weight").alias("_usual_weight"))
    facts = facts.join(usual, on=line, how="inner")
    usual_parent = ordering.distinct_on(
        facts.filter(pl.col("weight") == pl.col("_usual_weight"))
        .group_by(*line, "_parent_line")
        .agg(pl.len().alias("_n")),
        line,
        [ordering.desc("_n"), ordering.asc(ordering.by_text("_parent_line"))],
    ).select(*line, pl.col("_parent_line").alias("_usual_parent"))
    moved = (
        facts.filter(pl.col("weight") != pl.col("_usual_weight"))
        .join(usual_parent, on=line, how="inner")
        .group_by("filing_id", *line, "weight", "_usual_weight")
        .agg((pl.col("_parent_line") == pl.col("_usual_parent")).all().alias("_same"))
        .filter(pl.col("_same"))
        .select("filing_id", *line, "weight", "_usual_weight")
    )
    return (
        rows.join(moved, on=["filing_id", *line, "weight"], how="left")
        .with_columns(
            pl.when(pl.col("_own_weight") & pl.col("_usual_weight").is_not_null())
            .then(pl.col("_usual_weight"))
            .otherwise(pl.col("resolved_weight"))
            .alias("resolved_weight")
        )
        .drop("_usual_weight", "_own_weight")
    )


def resolve_facts(
    facts: pl.DataFrame,
    concept_overrides: pl.DataFrame,
    hierarchy: pl.DataFrame,
    concept_normalization: pl.DataFrame,
    dimension_normalization: pl.DataFrame,
    currencies: pl.DataFrame,
) -> pl.DataFrame:
    """Every fact as a resolved row (columns :data:`RESOLVED`)."""
    rows = with_tree_overrides(facts, facts, concept_overrides, hierarchy)
    rows = rows.join(currencies, on="filing_id", how="left").join(
        concept_normalization.select(
            "company_id",
            "statement",
            "concept",
            pl.col("normalized_label").alias("cn_label"),
            pl.col("weight").alias("cn_weight"),
            pl.col("unit").alias("cn_unit"),
            pl.col("group_id").alias("cn_group"),
        ),
        on=["company_id", "statement", "concept"],
        how="left",
    )
    rows = rows.with_columns(
        pl.coalesce("cno_normalized_label", "cn_label", "label").alias(
            "normalized_label"
        )
    )
    if "preferred_label" not in rows.columns:
        rows = rows.with_columns(pl.lit(None, pl.String).alias("preferred_label"))
    # Lines are kept apart first, so an opening balance follows its closing
    # balance onto the label that one moved to.
    rows = with_opening_balances(
        pl.concat(
            [
                with_separated_lines(rows.filter(~is_opening_fact())),
                rows.filter(is_opening_fact()),
            ],
            how="diagonal_relaxed",
        )
    ).with_columns(
        pl.coalesce("opening_label", "separated_label").alias("separated_label")
    )
    # A separated fact keeps no weight or unit its group inherited: those
    # came with the label it gave up. Only its concept's own override's apply.
    separated = pl.col("separated_label").is_not_null()
    rows = rows.with_columns(
        pl.when(separated)
        .then(pl.coalesce("cno_weight", "weight"))
        .otherwise(pl.coalesce("cno_weight", "cn_weight", "weight"))
        .alias("resolved_weight"),
        pl.when(separated).then(None).otherwise(pl.col("cn_unit")).alias("cn_unit"),
        (
            pl.col("cno_weight").is_null() & (separated | pl.col("cn_weight").is_null())
        ).alias("_own_weight"),
    )
    rows = rows.join(
        dimension_normalization.select(
            "company_id",
            "statement",
            "normalized_label",
            "axis",
            "member",
            "member_label",
            pl.col("normalized_axis_label").alias("dn_axis"),
            pl.col("normalized_member_label").alias("dn_member"),
        ),
        on=[
            "company_id",
            "statement",
            "normalized_label",
            "axis",
            "member",
            "member_label",
        ],
        how="left",
    )
    # After the dimension join, so a moved line's members keep the labels
    # dimension_normalization gave them under the line's inferred label.
    rows = with_usual_weights(
        rows.with_columns(
            pl.coalesce("separated_label", "normalized_label").alias("normalized_label")
        )
    )
    flip = (pl.col("weight") * pl.col("resolved_weight")) < 0
    per_share = is_per_share_concept(pl.col("concept"))
    unit = (
        pl.when(company_override_unit())
        .then(pl.col("cno_unit"))
        .when(pl.col("cn_unit").is_not_null())
        .then(pl.col("cn_unit"))
        .when(per_share & is_currency(pl.col("unit")))
        .then(pl.col("unit") + "PerShare")
        .when(
            per_share
            & pl.col("unit").str.to_lowercase().is_in(["shares", "pershare"])
            & pl.col("currency").is_not_null()
        )
        .then(pl.col("currency") + "PerShare")
        .otherwise(pl.col("unit"))
    )
    return rows.select(
        "id",
        "company_id",
        "filing_id",
        "form_type",
        "concept",
        "label",
        "normalized_label",
        "is_abstract",
        pl.when(flip).then(-pl.col("value")).otherwise(pl.col("value")).alias("value"),
        pl.when(flip)
        .then(-pl.col("comparative_value"))
        .otherwise(pl.col("comparative_value"))
        .alias("comparative_value"),
        pl.col("resolved_weight").alias("weight"),
        # Value times print sign stays the figure the filing printed.
        pl.when(flip)
        .then(-pl.col("print_sign"))
        .otherwise(pl.col("print_sign"))
        .alias("print_sign"),
        "preferred_label",
        # A company override replaces the unit; a global one keeps the fact's
        # currency, and a per-share concept keeps that shape.
        unit.alias("unit"),
        display_axis(pl.coalesce("dn_axis", "axis")).alias("axis"),
        pl.coalesce("dn_member", without_footnote_mark(pl.col("member_label"))).alias(
            "member"
        ),
        "statement",
        "period_end",
        "comparative_period_end",
        "period",
        "position",
        *tree_pointers(pl.col("parent_id"), pl.col("abstract_id")),
        pl.lit(False).alias("is_synthetic"),
    )
