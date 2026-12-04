"""The XBRL value of each anchor KPI, for each quarter and year.

An anchor KPI (revenue, operating income, net income) is also a line of the
Income Statement in ``quarterly_financials`` and ``yearly_financials``: its
definition's ``anchor_label`` names the line. A release's table cells are
checked against it (:mod:`.normalized`), and guidance is scored against it
when no KPI table prints the result (:mod:`.guidance`).

Net income is the company's share: net income attributable to its owners,
the figure a release headlines and diluted EPS divides. The statements'
"Net Income" line is ``us-gaap:NetIncomeLoss`` (the parent's share) for
most filers, but ``us-gaap:ProfitLoss`` (including noncontrolling
interests) for those that print both, so the parent's share is read by
concept: ``NetIncomeLoss`` where the statement has it, else ``ProfitLoss``
less the income attributable to noncontrolling interests. S&P Global's
second quarter of 2025 is 1,160 less 88, its 1,072 million.
"""

from __future__ import annotations

import polars as pl

from ...inputs import CompanyData

#: The anchor KPI read as the parent's share, by concept.
NET_INCOME = "net_income"
TO_PARENT = "us-gaap:NetIncomeLoss"
CONSOLIDATED = "us-gaap:ProfitLoss"
#: Income attributable to noncontrolling interests, as filers tag it; the
#: first a period holds is used, since a filer that splits it may also tag
#: the total.
TO_NONCONTROLLING = (
    "us-gaap:NetIncomeLossAttributableToNoncontrollingInterest",
    "us-gaap:IncomeLossFromContinuingOperationsAttributableToNoncontrollingEntity",
)

#: Where each period length is read.
SOURCES = (("quarterly_financials", 3), ("yearly_financials", 12))


def anchor_values(data: CompanyData, defs: pl.DataFrame) -> pl.DataFrame:
    """Each anchor KPI's XBRL value: ``kpi``, ``fiscal_year``,
    ``fiscal_quarter`` (4 for a year), ``period_months`` (3 or 12),
    ``value`` and ``calculated``: true for a quarter the statements derive
    (a fourth quarter as the year less nine months), which a restatement of
    an earlier quarter moves away from the quarter as filed."""
    anchors = defs.filter(pl.col("anchor_label").is_not_null()).select(
        "kpi", "anchor_label"
    )
    parts = []
    for table, months in SOURCES:
        lines = data.table(table)
        if lines.is_empty() or anchors.is_empty():
            continue
        lines = lines.filter(
            (pl.col("statement") == "Income Statement")
            & (pl.col("axis") == "")
            & ~pl.col("is_abstract")
        )
        if "fiscal_quarter" not in lines.columns:
            # A year closes the fourth quarter, as the KPI tables key it.
            lines = lines.with_columns(pl.lit(4).alias("fiscal_quarter"))
        lines = lines.with_columns(
            (pl.col("source_type") == "calculated").fill_null(False).alias("calculated")
        )
        by_label = (
            lines.join(anchors, left_on="normalized_label", right_on="anchor_label")
            .select("kpi", "fiscal_year", "fiscal_quarter", "value", "calculated")
            .unique(subset=["kpi", "fiscal_year", "fiscal_quarter"], keep="first")
        )
        if NET_INCOME in anchors["kpi"].to_list():
            parent = _to_parent(lines)
            by_label = pl.concat(
                [
                    by_label.join(
                        parent.select("fiscal_year", "fiscal_quarter", "kpi"),
                        on=["kpi", "fiscal_year", "fiscal_quarter"],
                        how="anti",
                    ),
                    parent.select(by_label.columns).cast(by_label.schema),
                ]
            )
        parts.append(by_label.with_columns(pl.lit(months).alias("period_months")))
    if not parts:
        return pl.DataFrame(
            schema={
                "kpi": pl.String,
                "fiscal_year": pl.Int64,
                "fiscal_quarter": pl.Int64,
                "value": pl.Float64,
                "calculated": pl.Boolean,
                "period_months": pl.Int32,
            }
        )
    return pl.concat(parts, how="vertical_relaxed")


def _to_parent(lines: pl.DataFrame) -> pl.DataFrame:
    """Net income attributable to the parent, per period, where the
    statement lets it be read: ``NetIncomeLoss``, else ``ProfitLoss`` less
    the first noncontrolling-interest line the period holds."""
    keys = ["fiscal_year", "fiscal_quarter"]
    concepts = (TO_PARENT, CONSOLIDATED, *TO_NONCONTROLLING)
    picked = (
        lines.filter(pl.col("concept").is_in(concepts))
        .select(*keys, "concept", "value", "calculated")
        .unique(subset=[*keys, "concept"], keep="first")
    )
    if picked.is_empty():
        return pl.DataFrame(
            schema={
                **lines.select(keys).schema,
                "kpi": pl.String,
                "value": pl.Float64,
                "calculated": pl.Boolean,
            }
        )
    calculated = picked.group_by(keys).agg(pl.col("calculated").any())
    wide = picked.pivot(on="concept", index=keys, values="value").join(
        calculated, on=keys
    )
    for concept in concepts:
        if concept not in wide.columns:
            wide = wide.with_columns(pl.lit(None, dtype=pl.Float64).alias(concept))
    noncontrolling = pl.coalesce(*[pl.col(c) for c in TO_NONCONTROLLING])
    value = (
        pl.when(pl.col(TO_PARENT).is_not_null())
        .then(pl.col(TO_PARENT))
        .when(pl.col(CONSOLIDATED).is_not_null() & noncontrolling.is_not_null())
        .then(pl.col(CONSOLIDATED) - noncontrolling)
    )
    return (
        wide.with_columns(value.alias("value"), pl.lit(NET_INCOME).alias("kpi"))
        .filter(pl.col("value").is_not_null())
        .select("kpi", *keys, "value", "calculated")
    )
