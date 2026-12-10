"""Opening balances: the start of a roll-forward, told apart by its role.

A roll-forward presents one balance twice in a column: the cash flow
statement's cash at the start and at the end of the period, the statement of
equity's balances. Both are stored under the column's date and concept, and
the presentation arc's role, stored as ``preferred_label``, says which is
which. These rules name the opening line from the line it opens.
"""

from __future__ import annotations

import polars as pl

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
