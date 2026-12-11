"""Opening balances: the start of a roll-forward, told apart by its role.

A roll-forward presents one balance twice in a column: the cash flow
statement's cash at the start and at the end of the period, the statement of
equity's balances. Both are stored under the column's date and concept, and
the presentation arc's role, stored as ``preferred_label``, says which is
which. These rules name the opening line from the line it opens.
"""

from __future__ import annotations

import polars as pl

from . import ordering

#: The presentation role a filer gives a balance at the start of the period.
PERIOD_START = "periodStartLabel"
#: The role of the same balance at the end of the period.
PERIOD_END = "periodEndLabel"
#: Every role of an opening balance and of a closing one: a filer that
#: prints a balance in parentheses negates its role.
PERIOD_START_ROLES = (PERIOD_START, "negatedPeriodStartLabel")
PERIOD_END_ROLES = (PERIOD_END, "negatedPeriodEndLabel")
#: Appended to a line's label to name its opening balance, where the label
#: has no period-end wording of its own to turn round.
OPENING_SUFFIX = " at Beginning of Period"

#: Period-end wording a closing line's label may carry, and its opening's.
_TURNED = [
    (r"\bEnding ([Bb])alance", "Beginning ${1}alance"),
    (r"\bending ([Bb])alance", "beginning ${1}alance"),
    (r"\bEnding (period|Period|year|Year)\b", "Beginning ${1}"),
    (r"\bending (period|Period|year|Year)\b", "beginning ${1}"),
    (r"\bEnd of (the )?(period|year|Period|Year)\b", "Beginning of ${1}${2}"),
    (r"\bend of (the )?(period|year|Period|Year)\b", "beginning of ${1}${2}"),
    (r"\bEnd Of (The )?(Period|Year)\b", "Beginning Of ${1}${2}"),
    (r"\bENDING BALANCE", "BEGINNING BALANCE"),
    (r"\bEND OF (THE )?(PERIOD|YEAR)\b", "BEGINNING OF ${1}${2}"),
]


#: Statements whose opening balances get a line of their own.
ROLL_FORWARDS = ("Cash Flow Statement", "Statement of Equity")


def opens_period() -> pl.Expr:
    """A row its filer presented as a balance at the start of the period."""
    return pl.col("preferred_label").fill_null("").is_in(PERIOD_START_ROLES)


def closes_period() -> pl.Expr:
    """A row its filer presented as a balance at the end of the period."""
    return pl.col("preferred_label").fill_null("").is_in(PERIOD_END_ROLES)


def closing_row(over: list[str]) -> pl.Expr:
    """The row of a slot (``over``) its filer presented as the closing
    balance, or every row of a slot that has none: a reconciliation can
    print the balance again under a total's caption."""
    return closes_period() | ~closes_period().any().over(over)


def is_opening_fact() -> pl.Expr:
    """An undimensioned fact its filer presented as the period's opening."""
    return (
        opens_period()
        & (pl.col("axis").fill_null("") == "")
        & pl.col("statement").is_in(ROLL_FORWARDS)
    )


#: The column one filing prints a roll-forward's balances in.
_COLUMN = ["filing_id", "statement", "period_end"]
_COMPANY = ["company_id", "statement"]


def with_opened_concept(rows: pl.DataFrame) -> pl.DataFrame:
    """``rows`` with ``opened_concept``: for each opening fact, the concept of
    the balance it opens; null on every other row.

    Mostly its own: the column prints the concept again as the closing
    balance. A filer can tag the two under different concepts: Uber's
    10-Qs open at cash including the held-for-sale disposal group and
    close at cash excluding it. Where the column holds exactly one opening
    with no closing of its own concept, and exactly one closing balance
    (by role) with no opening of its own, both in one unit, the two are one
    balance.
    """
    column = [*_COLUMN, "unit"]
    plain = rows.filter(pl.col("axis").fill_null("") == "")
    opened = plain.filter(is_opening_fact()).select(*column, "concept").unique()
    others = plain.filter(~is_opening_fact())
    unpaired_openings = opened.join(
        others.select(*_COLUMN, "concept").unique(),
        on=[*_COLUMN, "concept"],
        how="anti",
    ).filter(pl.len().over(_COLUMN) == 1)
    unpaired_closings = (
        others.filter(closes_period())
        .select(*column, "concept")
        .unique()
        .join(opened, on=[*_COLUMN, "concept"], how="anti")
        .filter(pl.len().over(_COLUMN) == 1)
        .rename({"concept": "_closes"})
    )
    pairs = unpaired_openings.join(unpaired_closings, on=column, how="inner").drop(
        "unit"
    )
    return (
        rows.join(pairs, on=[*_COLUMN, "concept"], how="left")
        .with_columns(
            pl.when(is_opening_fact())
            .then(pl.coalesce("_closes", "concept"))
            .alias("opened_concept")
        )
        .drop("_closes")
    )


def opening_lines(normalized: pl.DataFrame) -> pl.DataFrame:
    """``company_id, statement, normalized_label, closing_label``: each
    opening line beside the line it opens.

    The closing line is the label the opening's own filings give the
    balance it opens (:func:`with_opened_concept`) in the same column, the
    most common one where a concept was renamed over the years.
    """
    slot = [*_COLUMN, "concept"]
    undimensioned = normalized.filter(
        (pl.col("axis").fill_null("") == "") & ~pl.col("is_abstract")
    )
    opening = with_opened_concept(undimensioned).filter(is_opening_fact())
    closing = (
        undimensioned.filter(~is_opening_fact())
        .filter(closing_row(slot))
        .select(*slot, pl.col("normalized_label").alias("closing_label"))
    )
    pairs = (
        opening.join(
            closing,
            left_on=[*_COLUMN, "opened_concept"],
            right_on=slot,
            how="inner",
        )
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


def opening_name(line: pl.Expr) -> pl.Expr:
    """The label of the opening balance of the line labelled ``line``.

    The line's own period-end wording turned round where it has some
    ("Cash and cash equivalents, end of period" opens as "..., beginning of
    period"; "Ending Balance" as "Beginning balance"), else the line's label
    with :data:`OPENING_SUFFIX`. Naming only: the role decides which row
    opens.
    """
    turned = line
    for pattern, replacement in _TURNED:
        turned = turned.str.replace(pattern, replacement)
    return pl.when(turned != line).then(turned).otherwise(line + OPENING_SUFFIX)
