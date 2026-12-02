"""Stage: ``kpi_guidance``.

Every guidance issue, one row per issue, so a target period keeps its
revision history: the forecast columns of mapped tables ("Q4'21 Forecast",
``source`` ``table``) and the accepted guidance in ``kpi_extracted_facts``
(``extracted``). A document's table issue stands for the same figure read
from its prose. ``actual`` is the result the
guidance aimed at: the KPI's quarterly or yearly value, else (for guidance on
a financial line, such as revenue) the anchor line in ``quarterly_financials``
or ``yearly_financials``. ``is_latest`` marks the last issue before that
result was first published, or the last issue of all while no result exists.
"""

from __future__ import annotations

from datetime import date
from typing import Any, Optional

import polars as pl

from ...inputs import CompanyData
from ...io.schemas import KPI_GUIDANCE
from ...rules.ids import positive_hash
from .normalized import definitions, table_rows
from .periods import frame_of


def _actuals(data: CompanyData, defs: pl.DataFrame) -> dict[tuple, tuple]:
    """(kpi, axis, member, year, quarter or None) -> (value, first published)."""
    out: dict[tuple, tuple] = {}
    published: dict[tuple, date] = {}
    for r in (
        data.table("kpi_facts_normalized")
        .filter(~pl.col("is_duplicate"))
        .iter_rows(named=True)
    ):
        series = (r["kpi"], r["axis"], r["member"], r["fiscal_year"])
        months, quarter = r["period_months"], r["fiscal_quarter"]
        # The print of the quarter itself (a balance is printed at its end),
        # and of the year (a balance at the year end). A year to date or a
        # trailing twelve months is neither.
        periods = []
        if months in (0, 3):
            periods.append(quarter)
        if quarter == 4 and months in (0, 12):
            periods.append(None)
        for period in periods:
            key = (*series, period)
            if key not in published or r["published_date"] < published[key]:
                published[key] = r["published_date"]
    for name, quarterly in (("quarterly_kpis", True), ("yearly_kpis", False)):
        for r in data.table(name).iter_rows(named=True):
            key = (
                r["kpi"],
                r["axis"],
                r["member"],
                r["fiscal_year"],
                r["fiscal_quarter"] if quarterly else None,
            )
            out[key] = (r["value"], published.get(key))
    anchors = {
        a: k for k, a in defs.select("kpi", "anchor_label").iter_rows() if a is not None
    }
    for name, quarterly in (
        ("quarterly_financials", True),
        ("yearly_financials", False),
    ):
        lines = data.table(name).filter(
            pl.col("normalized_label").is_in(list(anchors))
            & (pl.col("statement") == "Income Statement")
            & (pl.col("axis") == "")
            & ~pl.col("is_abstract")
        )
        for r in lines.iter_rows(named=True):
            kpi = anchors[r["normalized_label"]]
            key = (
                kpi,
                "",
                "",
                r["fiscal_year"],
                r["fiscal_quarter"] if quarterly else None,
            )
            out.setdefault(key, (r["value"], None))
    return out


def _table_issues(data: CompanyData, defs: pl.DataFrame) -> list[dict[str, Any]]:
    """Forecast cells of mapped tables, as guidance issues."""
    cells = table_rows(data, defs, forecast=True)
    if cells.is_empty():
        return []
    return [
        {
            "id": f"kpi-guidance-table|{r['document_fact_id']}",
            "kpi": r["kpi"],
            "axis": r["axis"],
            "member": r["member"],
            "fiscal_year": r["fiscal_year"],
            "fiscal_quarter": None if r["period_months"] == 12 else r["fiscal_quarter"],
            "issued_date": r["published_date"],
            "low": None,
            "high": None,
            "value": r["value"],
            "source_url": r["source_url"],
            "quote": r["source_quote"],
            "source": "table",
        }
        for r in cells.sort("document_fact_id").iter_rows(named=True)
    ]


def run(data: CompanyData) -> pl.DataFrame:
    defs = definitions(data)
    if defs.is_empty():
        return KPI_GUIDANCE.empty()
    table = _table_issues(data, defs)
    printed = {
        (
            r["source_url"],
            r["kpi"],
            r["axis"],
            r["member"],
            r["fiscal_year"],
            r["fiscal_quarter"],
        )
        for r in table
    }
    extracted = [
        {**r, "id": f"kpi-guidance|{r['id']}", "source": "extracted"}
        for r in data.table("kpi_extracted_facts")
        .filter(
            (pl.col("company_id") == data.company_id)
            & (pl.col("status") == "accepted")
            & (pl.col("kind") == "guidance")
        )
        .iter_rows(named=True)
        if (
            r["source_url"],
            r["kpi"],
            r["axis"] or "",
            r["member"] or "",
            r["fiscal_year"],
            r["fiscal_quarter"],
        )
        not in printed
    ]
    issues = table + extracted
    if not issues:
        return KPI_GUIDANCE.empty()
    meta = {r["kpi"]: r for r in defs.iter_rows(named=True)}
    actuals = _actuals(data, defs)
    rows: list[dict[str, Any]] = []
    for r in issues:
        if r["kpi"] not in meta:
            continue
        key = (
            r["kpi"],
            r["axis"] or "",
            r["member"] or "",
            r["fiscal_year"],
            r["fiscal_quarter"],
        )
        actual, published = actuals.get(key, (None, None))
        rows.append(
            {
                "id": positive_hash(r["id"]),
                "company_id": data.company_id,
                "kpi": r["kpi"],
                "label": meta[r["kpi"]]["label"],
                "unit": meta[r["kpi"]]["unit"],
                "axis": key[1],
                "member": key[2],
                "fiscal_year": r["fiscal_year"],
                "fiscal_quarter": r["fiscal_quarter"],
                "issued_date": r["issued_date"],
                "low": r["low"],
                "high": r["high"],
                "point": r["value"],
                "actual": actual,
                "_published": published,
                "_key": key,
                "source_url": r["source_url"],
                "source_quote": r["quote"],
                "source": r["source"],
            }
        )
    latest: dict[tuple, Optional[date]] = {}
    for row in rows:
        published = row["_published"]
        if published is not None and row["issued_date"] >= published:
            continue
        best = latest.get(row["_key"])
        if best is None or row["issued_date"] > best:
            latest[row["_key"]] = row["issued_date"]
    for row in rows:
        row["is_latest"] = latest.get(row["_key"]) == row["issued_date"]
        del row["_key"], row["_published"]
    return frame_of(rows, KPI_GUIDANCE).sort(
        ["kpi", "axis", "member", "fiscal_year", "fiscal_quarter", "issued_date", "id"],
        nulls_last=True,
    )
