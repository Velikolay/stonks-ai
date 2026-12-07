"""The headline GAAP KPIs from the statement tables.

Revenue, operating income, net income, diluted EPS and operating cash flow
are lines of ``quarterly_financials`` and ``yearly_financials`` (the Income
and Cash Flow Statements); each KPI's ``anchor_label`` names its line, and
net income is the parent's share (:mod:`.anchors`). Gross and operating
margin are those lines' ratios to revenue. Where the statement tables hold
the figure, it is the value the KPI tables show (:mod:`.normalized` ranks a
statement row before any document's print), including a quarter they
calculate (a fourth quarter as the year less nine months). The exception is
a calculated per-share quarter, which is no figure: the release's print of
it stands.

Each row names its filing (``source_url``) and quotes the concept, the filing
and the value, so ``source_kind`` reads it as XBRL; a margin quotes both
lines and the division.
"""

from __future__ import annotations

from collections import defaultdict
from decimal import Decimal
from typing import Any, Optional

import polars as pl

from ...inputs import CompanyData
from .anchors import NET_INCOME, SOURCES, anchor_values

#: A margin's numerator line and the KPI it is the margin of revenue for.
MARGINS = {
    "gross_margin": "Gross Profit",
    "operating_margin": "Operating Income",
}
REVENUE = "revenue"

#: How each kind of print ranks for a slot, first wins: the statement tables,
#: the facts a 10-Q or 10-K tagged (EDGAR's company facts), a document's
#: table, a calculated statement quarter that every document print
#: contradicts, then prose.
SOURCE_RANK = {
    "statement": 0,
    "company_facts": 1,
    "table": 2,
    "contradicted": 3,
    "prose": 4,
}
#: A calculated statement quarter is contradicted when no document print of
#: the slot is within this share of it.
AGREES = 0.02


def _lines(data: CompanyData, labels: set[str]) -> pl.DataFrame:
    """The filed Income Statement lines with these labels, undimensioned,
    by period: label, concept, value, calculated, filing and period."""
    parts = []
    for table, months in SOURCES:
        lines = data.table(table)
        if lines.is_empty():
            continue
        lines = lines.filter(
            pl.col("statement").is_in(["Income Statement", "Cash Flow Statement"])
            & (pl.col("axis") == "")
            & ~pl.col("is_abstract")
            & pl.col("normalized_label").is_in(list(labels))
        )
        if "fiscal_quarter" not in lines.columns:
            lines = lines.with_columns(pl.lit(4).alias("fiscal_quarter"))
        parts.append(
            lines.select(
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


def filing_rows(data: CompanyData, defs: pl.DataFrame) -> pl.DataFrame:
    """One row per headline KPI and period the filings hold, with the
    columns :mod:`.normalized` ranks prints by."""
    labels = {
        r["kpi"]: r["anchor_label"]
        for r in defs.filter(pl.col("anchor_label").is_not_null()).iter_rows(named=True)
    }
    units = {r["kpi"]: r["unit"] for r in defs.iter_rows(named=True)}
    wanted = (
        set(labels.values())
        | {MARGINS[k] for k in MARGINS if k in units}
        | ({labels[REVENUE]} if REVENUE in labels else set())
    )
    lines = _lines(data, wanted)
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
    by_period: dict[tuple, dict[str, dict]] = defaultdict(dict)
    for r in lines.iter_rows(named=True):
        key = (r["fiscal_year"], r["fiscal_quarter"], r["period_months"])
        by_period[key][r["normalized_label"]] = r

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

    def add(kpi: str, value: Any, lines_used: list[dict], quote: str) -> None:
        first = lines_used[0]
        filing = filing_of(first)
        if filing is None or value is None:
            return
        calculated = any(x["calculated"] for x in lines_used)
        if calculated and units.get(kpi) == "usd_per_share":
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
                # A calculated quarter's quote is its arithmetic ("= ..."),
                # which the period stages read as calculated.
                "source_quote": f"= {quote}" if calculated else quote,
                "_source_rank": SOURCE_RANK["statement"],
                "_calculated": calculated,
            }
        )

    for key, row in by_period.items():
        for kpi, label in labels.items():
            line = row.get(label)
            if line is None:
                continue
            value = (
                parent.get(key, line["value"]) if kpi == NET_INCOME else line["value"]
            )
            unit = units.get(kpi, "usd")
            concept = line["concept"]
            if kpi == NET_INCOME and Decimal(str(value)) != Decimal(str(line["value"])):
                # The parent's share: the statement's line less the income
                # of noncontrolling interests (anchors._to_parent).
                concept = f"{concept} less noncontrolling interests"
            add(
                kpi,
                value,
                [line],
                f"{concept} | {where(line)} | {_amount(value, unit)}",
            )
        revenue = row.get(labels.get(REVENUE, ""))
        for kpi, label in MARGINS.items():
            part = row.get(label)
            if (
                kpi not in units
                or part is None
                or revenue is None
                or not revenue["value"]
            ):
                continue
            share = Decimal(str(part["value"])) / Decimal(str(revenue["value"])) * 100
            share = share.quantize(Decimal("0.01"))
            add(
                kpi,
                share,
                [part, revenue],
                f"{part['concept']} | {where(part)} | {_amount(part['value'], 'usd')} / "
                f"{revenue['concept']} {_amount(revenue['value'], 'usd')} = {share}%",
            )
    if not out:
        return pl.DataFrame()
    return pl.DataFrame(out, infer_schema_length=None)
