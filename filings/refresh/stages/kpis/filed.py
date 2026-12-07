"""The headline GAAP KPIs from the statement tables.

A KPI whose catalog row names a ``statement`` and a ``statement_label``
(revenue, operating and net income, diluted EPS and operating cash flow) is
that line of ``quarterly_financials`` and ``yearly_financials``,
undimensioned; net income is the parent's share (:mod:`.anchors`). A percent
KPI bound to a line (gross and operating margin) is that line as a share of
the revenue KPI's line. Where the statement tables hold the figure, it is the
value the KPI tables show (:mod:`.normalized` ranks a statement row before
any document's print), including a quarter they calculate (a fourth quarter
as the year less nine months). The exception is a calculated per-share
quarter, which is no figure: the release's print of it stands.

Each row has ``source`` ``statement``, ``source_type`` ``calculated`` for a
quarter the statement tables derive or a margin, names its filing
(``source_url``), and quotes the concept, the filing and the value; a margin
quotes both lines and the division.
"""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal
from typing import Any, Optional

import polars as pl

from ...inputs import CompanyData
from .anchors import NET_INCOME, SOURCES, anchor_values

REVENUE = "revenue"
#: A KPI in this unit bound to a statement line is that line's share of
#: revenue.
SHARE_OF_REVENUE = "percent"

#: How each kind of print ranks for a slot, first wins: the statement tables,
#: the facts a 10-Q or 10-K tagged (EDGAR's company facts), a document's
#: table, a calculated statement quarter that every document print
#: contradicts, then prose.
SOURCE_RANK = {
    "statement": 0,
    "company_facts": 1,
    "table": 2,
    "contradicted": 3,
    "extracted": 4,
}
#: A calculated statement quarter is contradicted when no document print of
#: the slot is within this share of it.
AGREES = 0.02


def _lines(data: CompanyData, bound: pl.DataFrame) -> pl.DataFrame:
    """The undimensioned statement lines the catalog binds, by period:
    statement, label, concept, value, calculated, filing and period."""
    parts = []
    for table, months in SOURCES:
        lines = data.table(table)
        if lines.is_empty():
            continue
        lines = lines.filter((pl.col("axis") == "") & ~pl.col("is_abstract")).join(
            bound,
            left_on=["statement", "normalized_label"],
            right_on=["statement", "statement_label"],
            how="semi",
        )
        if "fiscal_quarter" not in lines.columns:
            lines = lines.with_columns(pl.lit(4).alias("fiscal_quarter"))
        parts.append(
            lines.select(
                "statement",
                "normalized_label",
                "concept",
                "value",
                (pl.col("source_type") == "calculated")
                .fill_null(False)
                .alias("calculated"),
                "filing_id",
                "period_end",
                "fiscal_year",
                pl.col("fiscal_quarter").cast(pl.Int64),
                pl.lit(months).alias("period_months"),
            ).unique(
                subset=[
                    "statement",
                    "normalized_label",
                    "fiscal_year",
                    "fiscal_quarter",
                    "period_months",
                ],
                keep="first",
            )
        )
    if not parts:
        return pl.DataFrame()
    return pl.concat(parts, how="vertical_relaxed")


def _amount(value: Any, unit: str) -> str:
    number = Decimal(str(value))
    if unit == "usd_per_share":
        return f"{number:,.2f}"
    return f"{number:,.0f}"


def statement_rows(data: CompanyData, defs: pl.DataFrame) -> pl.DataFrame:
    """One row per statement-bound KPI and period the statement tables hold,
    with the columns :mod:`.normalized` ranks prints by."""
    bound = defs.filter(pl.col("statement").is_not_null())
    lines_of = {
        r["kpi"]: (r["statement"], r["statement_label"])
        for r in bound.iter_rows(named=True)
    }
    units = {r["kpi"]: r["unit"] for r in defs.iter_rows(named=True)}
    revenue_line = lines_of.get(REVENUE)
    lines = _lines(data, bound.select("statement", "statement_label").unique())
    if lines.is_empty():
        return pl.DataFrame()
    filings = {
        r["id"]: r
        for r in data.table("filings")
        .select("id", "form_type", "public_url", "filing_date")
        .iter_rows(named=True)
    }
    # Net income is the parent's share (anchors._to_parent), not always the
    # line labelled Net Income.
    parent = {
        (r["fiscal_year"], r["fiscal_quarter"], r["period_months"]): r["value"]
        for r in anchor_values(data, defs).iter_rows(named=True)
        if r["kpi"] == NET_INCOME
    }
    by_period: dict[tuple, dict[tuple[str, str], dict]] = defaultdict(dict)
    for r in lines.iter_rows(named=True):
        key = (r["fiscal_year"], r["fiscal_quarter"], r["period_months"])
        by_period[key][(r["statement"], r["normalized_label"])] = r

    def filing_of(line: dict) -> Optional[dict]:
        return filings.get(line["filing_id"])

    def where(line: dict) -> str:
        filing = filing_of(line)
        span = "FY" if line["period_months"] == 12 else f"Q{line['fiscal_quarter']}"
        form = filing["form_type"] if filing else "filing"
        if line["calculated"]:
            # No filing prints a calculated quarter: say how it was derived.
            return f"{form} FY {line['fiscal_year']} less nine months ({span})"
        return f"{form} {span} {line['fiscal_year']}"

    out: list[dict] = []

    def add(
        kpi: str, value: Any, lines_used: list[dict], quote: str, ratio: bool
    ) -> None:
        first = lines_used[0]
        filing = filing_of(first)
        if filing is None or value is None:
            return
        derived = any(x["calculated"] for x in lines_used)
        if derived and units.get(kpi) == "usd_per_share":
            # A per-share fourth quarter as the year less nine months is no
            # figure (share counts differ by quarter): the release's print
            # stands.
            return
        out.append(
            {
                "kpi": kpi,
                "axis": "",
                "member": "",
                "value": Decimal(str(value)),
                "fiscal_year": first["fiscal_year"],
                "fiscal_quarter": first["fiscal_quarter"],
                "period_months": first["period_months"],
                "period_end": first["period_end"],
                "published_date": filing["filing_date"],
                "source_url": filing["public_url"],
                "source_quote": quote,
                "source_type": "calculated" if derived or ratio else "reported",
                "_source_rank": SOURCE_RANK["statement"],
                # A quarter the statement tables derive, which every
                # document print may contradict (.normalized).
                "_calculated": derived,
            }
        )

    for key, row in by_period.items():
        revenue = row.get(revenue_line) if revenue_line else None
        for kpi, line_key in lines_of.items():
            line = row.get(line_key)
            if line is None:
                continue
            if units.get(kpi) == SHARE_OF_REVENUE:
                if kpi == REVENUE or revenue is None or not revenue["value"]:
                    continue
                share = (
                    Decimal(str(line["value"])) / Decimal(str(revenue["value"])) * 100
                ).quantize(Decimal("0.01"))
                add(
                    kpi,
                    share,
                    [line, revenue],
                    f"{line['concept']} | {where(line)} | "
                    f"{_amount(line['value'], 'usd')} / {revenue['concept']} "
                    f"{_amount(revenue['value'], 'usd')} = {share}%",
                    ratio=True,
                )
                continue
            value = line["value"]
            concept = line["concept"]
            if kpi == NET_INCOME:
                value = parent.get(key, value)
                if Decimal(str(value)) != Decimal(str(line["value"])):
                    # The parent's share: the statement's line less the
                    # income of noncontrolling interests (anchors._to_parent).
                    concept = f"{concept} less noncontrolling interests"
            add(
                kpi,
                value,
                [line],
                f"{concept} | {where(line)} | {_amount(value, units.get(kpi, 'usd'))}",
                ratio=False,
            )
    if not out:
        return pl.DataFrame()
    return pl.DataFrame(out, infer_schema_length=None)
