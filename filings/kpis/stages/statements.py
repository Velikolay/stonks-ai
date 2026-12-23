"""The KPIs the statements supply.

A KPI whose catalog row names a ``statement`` and a ``statement_label``
(revenue, operating and net income, diluted EPS and operating cash flow) is
that line as the statements pipeline publishes it
(:func:`...published.standard_lines`): the figure first printed, by period.
Revenue and operating income are also that line by reporting segment
(:func:`...published.segment_lines`), each segment a series of its own on
the statements' axis and member, bookkeeping members left out
(:func:`..segments.is_segment`): Walmart's three segments' operating
income from fiscal 2010, where the releases' tables name only some
quarters' segments. A table's or the model's print of a segment fills a
period the statements leave empty. A percent KPI bound to a line (gross
and operating margin) is that line's share of the revenue KPI's line, a
segment's of its own revenue, or of the line :data:`RATE_BASES` names: the
effective tax rate is the provision's share of income before tax. Filers
print that rate themselves, and their own figure stands: the division only
fills a period no document prints (``SOURCE_RANK["rate"]``), Uber's fourth
quarters of 2019 to 2023, which no release states. It reproduces 781 of
the 795 quarters the companies print within half a point (NVIDIA's,
AMD's and Moody's others are their own adjusted bases or roundings). This
module is the only reader of those
lines for the KPI tables: :mod:`.normalized` ranks its rows before any
document's print, and checks the prints of KPIs whose catalog row sets
``check_prints`` against them.

No statement table is read here. What a line is (net income as the
company's share, operating cash flow of continuing operations, a year read
restated because its 10-K stands on another basis than its 10-Qs) is the
published module's to say. A statement row includes the quarter the
statements calculate as filed (a fourth quarter as the year less the nine
months its 10-Qs filed), except a calculated per-share quarter, which is no
figure: the release's print of it stands. Each row has ``source``
``statement``, ``source_type`` ``calculated`` for a derived quarter or a
margin, names its filing (``source_url``), and quotes the concept, the
filing and the value; a margin quotes both lines and the division.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import polars as pl

from filings.core.inputs import CompanyData
from filings.kpis.segments import is_segment
from filings.refresh import published
from filings.refresh.published import PERIOD

REVENUE = "revenue"
#: A KPI in this unit bound to a statement line is that line's share of
#: revenue.
SHARE_OF_REVENUE = "percent"

#: How each kind of print ranks for a slot, first wins: the statement tables,
#: the facts a 10-Q or 10-K tagged (EDGAR's company facts), a document's
#: table, a calculated statement quarter that every document print
#: contradicts, prose, a segment's calculated quarter that every print
#: contradicts, then a statement line for a period before the company's
#: first XBRL filing, which a later filing reprinted. A segment's fourth
#: quarter subtracts nine months that a mid-year resegmentation can leave
#: on another basis (AMD's 2022 Data Center: 1,161 million, where AMD
#: reported 444), and a segment's prints are mostly prose.
SOURCE_RANK = {
    "statement": 0,
    "company_facts": 1,
    "table": 2,
    "contradicted": 3,
    "extracted": 4,
    "contradicted_segment": 5,
    "reprint": 6,
    "rate": 7,
}
#: A percent KPI bound to one of these lines is its share of the line named
#: here instead of revenue, and ranks after every print of the slot.
RATE_BASES = {"income_tax": "pretax_income"}
#: How a reprint's quote names the later filing that printed it.
REPRINTED = ", as reprinted in the "
#: The sources a reprint can come from: a statement figure, or a fact a
#: filing tagged for a period it did not report on.
REPRINT_SOURCES = frozenset({"statement", "company_facts"})


def is_reprint() -> pl.Expr:
    """A row of ``kpi_facts_normalized`` is a reprint: a statement figure of
    a period before the first filing (or a ratio of one), or a fact a
    filing tagged for a period it did not report on, its comparative
    (.normalized)."""
    quote = pl.col("source_quote")
    return (
        quote.str.contains(REPRINTED, literal=True)
        & (
            pl.col("source").is_in(list(REPRINT_SOURCES))
            # A quarter or year calculated from a reprint quotes it so
            # (.periods).
            | quote.str.starts_with("= ")
        )
    ).fill_null(False)


#: A calculated statement quarter is contradicted when no document print of
#: the slot is within this share of it.
AGREES = 0.02


def _bound(defs: pl.DataFrame, lines: pl.DataFrame) -> pl.DataFrame:
    """Each bound KPI's published line, one row per period, in catalog
    order. A catalog row names its line by statement and label; one that
    names no published line binds nothing, which the override loader
    refuses."""
    keys = pl.DataFrame(
        [
            {"line": key, "statement": line.statement, "statement_label": line.label}
            for key, line in published.LINES.items()
        ]
    )
    return (
        defs.filter(pl.col("statement").is_not_null())
        .select("kpi", "statement", "statement_label")
        .join(keys, on=["statement", "statement_label"], how="inner")
        .select("kpi", "line")
        .join(lines, on="line", how="inner", maintain_order="left")
    )


def _amount(value: Any, unit: str) -> str:
    number = Decimal(str(value))
    if unit == "usd_per_share":
        return f"{number:,.2f}"
    return f"{number:,.0f}"


def statement_rows(data: CompanyData, defs: pl.DataFrame) -> pl.DataFrame:
    """One row per bound KPI and period the statements publish, with the
    columns :mod:`.normalized` ranks prints by."""
    if defs.filter(pl.col("statement").is_not_null()).is_empty():
        return pl.DataFrame()
    lines = data.table("standard_lines").with_columns(
        pl.lit("").alias("axis"), pl.lit("").alias("member")
    )
    segments = data.table("segment_lines")
    if not segments.is_empty():
        keep = [
            is_segment(axis, member)
            for axis, member in segments.select("axis", "member").iter_rows()
        ]
        segments = segments.filter(pl.Series(keep, dtype=pl.Boolean))
    lines = pl.concat([lines, segments.select(lines.columns)], how="vertical_relaxed")
    if lines.is_empty():
        return pl.DataFrame()
    bound = _bound(defs, lines)
    slot = ["axis", "member", *PERIOD]
    units = {r["kpi"]: r["unit"] for r in defs.iter_rows(named=True)}
    filings = {
        r["id"]: r
        for r in data.table("filings")
        .select("id", "form_type", "public_url", "filing_date")
        .iter_rows(named=True)
    }
    revenue = {
        tuple(r[k] for k in slot): r
        for r in bound.filter(pl.col("kpi") == REVENUE).iter_rows(named=True)
    }
    bases = {
        (r["line"], *(r[k] for k in slot)): r
        for r in lines.filter(
            pl.col("line").is_in(list(RATE_BASES.values()))
        ).iter_rows(named=True)
    }

    def cite(line: dict, unit: str) -> str:
        """The line's concept, where it was read and its amount."""
        filing = filings[line["filing_id"]]
        form = filing["form_type"]
        quarter, year = line["fiscal_quarter"], line["fiscal_year"]
        if line["period_months"] == 12:
            period = f"FY {year}"
        elif not line["calculated"]:
            period = f"Q{quarter} {year}"
        elif quarter == 4:
            # No filing prints a calculated fourth quarter: say how it was
            # derived.
            period = f"FY {year} less nine months (Q4)"
        else:
            # A quarter a later filing restated: the value is not the one
            # this filing printed.
            period = f"Q{quarter} {year}, as restated"
        if line["reprint"]:
            # The filing is a year later than the period it reprints.
            where = f"{period}{REPRINTED}{form} filed {filing['filing_date']}"
        else:
            where = f"{form} {period}"
        concept = line["concept"]
        if line["member"]:
            concept = f"{concept} [{line['axis']}: {line['member']}]"
        return f"{concept} | {where} | {_amount(line['value'], unit)}"

    out: list[dict] = []
    for line in bound.iter_rows(named=True):
        kpi, unit = line["kpi"], units.get(line["kpi"], "usd")
        filing = filings.get(line["filing_id"])
        if filing is None or line["value"] is None:
            continue
        derived = line["calculated"]
        base_reprint = False
        value = Decimal(str(line["value"]))
        ratio = unit == SHARE_OF_REVENUE
        rate = line["line"] in RATE_BASES
        if ratio:
            key = tuple(line[k] for k in slot)
            if rate:
                base = bases.get((RATE_BASES[line["line"]], *key))
            else:
                base = revenue.get(key)
            if kpi == REVENUE or base is None or not base["value"]:
                continue
            if base["filing_id"] not in filings:
                continue
            derived = derived or base["calculated"]
            base_reprint = base["reprint"]
            value = (value / Decimal(str(base["value"])) * 100).quantize(
                Decimal("0.01")
            )
            quote = f"{cite(line, 'usd')} / {cite(base, 'usd')} = {value}%"
        else:
            quote = cite(line, unit)
        if derived and unit == "usd_per_share":
            # A per-share fourth quarter as the year less nine months is no
            # figure (share counts differ by quarter): the release's print
            # stands.
            continue
        out.append(
            {
                "kpi": kpi,
                "axis": line["axis"],
                "member": line["member"],
                "value": value,
                "fiscal_year": line["fiscal_year"],
                "fiscal_quarter": line["fiscal_quarter"],
                "period_months": line["period_months"],
                "period_end": line["period_end"],
                "published_date": filing["filing_date"],
                "source_url": filing["public_url"],
                "source_quote": quote,
                "source_type": "calculated" if derived or ratio else "reported",
                "_source_rank": SOURCE_RANK[
                    (
                        "rate"
                        if rate
                        else (
                            "reprint"
                            if line["reprint"] or base_reprint
                            else "statement"
                        )
                    )
                ],
                # A quarter the statement tables derive, which every
                # document print may contradict (.normalized).
                "_calculated": derived,
            }
        )
    if not out:
        return pl.DataFrame()
    return pl.DataFrame(out, infer_schema_length=None)
