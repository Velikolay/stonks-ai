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

import re
from datetime import date
from decimal import Decimal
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


#: A scale word printed on a range's end.
_SCALE = r"(?:thousand|million|billion|trillion|bn)"
_SCALES = {
    "thousand": Decimal(10**3),
    "million": Decimal(10**6),
    "billion": Decimal(10**9),
    "bn": Decimal(10**9),
    "trillion": Decimal(10**12),
}
#: A range printed in one cell: "7.4% to 8.4%", "$305 - $315 million",
#: "$285 million - $295 million", "$950 million to $1.1 billion".
_RANGE = re.compile(
    rf"(?P<low>\d[\d,]*(?:\.\d+)?)\s*%?\s*(?P<low_scale>{_SCALE})?\s*"
    r"(?:to|-|–|—)\s*[$€£¥]?\s*"
    rf"(?P<high>\d[\d,]*(?:\.\d+)?)\s*(?P<high_scale>{_SCALE})?",
    re.I,
)


def _range(raw: str, value: Any, printed: Any) -> tuple[Any, Any]:
    """The low and high of a cell that prints a range, scaled as its value
    is, else (None, None). An end with a scale word of its own is scaled by
    it: "$950 million to $1.1 billion" is 950 million to 1.1 billion."""
    match = _RANGE.search(raw or "")
    if not match or value is None or not printed:
        return None, None
    low, high = (Decimal(match.group(g).replace(",", "")) for g in ("low", "high"))
    if Decimal(str(printed)) != low:
        return None, None
    factor = Decimal(str(value)) / Decimal(str(printed))
    low_scale, high_scale = (
        _SCALES.get((match.group(g) or "").lower()) for g in ("low_scale", "high_scale")
    )
    high_factor = factor
    if low_scale and high_scale:
        high_factor = factor * high_scale / low_scale
    ends = (low * factor, high * high_factor)
    # A weight of -1 turns the ends around: "-285 to -295" is -295 to -285.
    low_end, high_end = min(ends), max(ends)
    if abs(low * factor) > abs(high * high_factor):
        return None, None
    return low_end, high_end


def _rescaled(issue: dict[str, Any], actual: Any) -> dict[str, Any]:
    """A table's amount set a thousand times off its result, rescaled.

    An outlook table placed among reconciliations in thousands takes their
    scale though it prints millions (NVIDIA's "Non-GAAP operating expenses
    $416" for $416 million): a forecast cannot miss its result a
    thousandfold.
    """
    figure = issue["value"] if issue["value"] is not None else issue["low"]
    if not actual or not figure:
        return issue
    ratio = abs(Decimal(str(actual)) / Decimal(str(figure)))
    for factor in (Decimal(1000), Decimal("0.001")):
        if factor / 2 <= ratio <= factor * 2:
            return {
                **issue,
                **{
                    k: issue[k] * factor
                    for k in ("value", "low", "high")
                    if issue[k] is not None
                },
            }
    return issue


def _table_issues(data: CompanyData, defs: pl.DataFrame) -> list[dict[str, Any]]:
    """Forecast cells of mapped tables, as guidance issues.

    An outlook table's Low and High columns are one issue, a range, and so
    is a cell that prints one ("7.4% to 8.4%").
    """
    cells = table_rows(data, defs, forecast=True)
    if cells.is_empty():
        return []
    issues: dict[tuple, dict[str, Any]] = {}
    for r in cells.sort("document_fact_id").iter_rows(named=True):
        end = r.get("_bound") or ""
        quarter = None if r["period_months"] == 12 else r["fiscal_quarter"]
        key = (
            (
                r["source_url"],
                r.get("table_index"),
                r.get("row_index"),
                r["kpi"],
                r["fiscal_year"],
                quarter,
            )
            if end
            else (r["document_fact_id"],)
        )
        issue = issues.setdefault(
            key,
            {
                "id": f"kpi-guidance-table|{r['document_fact_id']}",
                "kpi": r["kpi"],
                "axis": r["axis"],
                "member": r["member"],
                "fiscal_year": r["fiscal_year"],
                "fiscal_quarter": quarter,
                "issued_date": r["published_date"],
                "low": None,
                "high": None,
                "value": None,
                "source_url": r["source_url"],
                "quote": r["source_quote"],
                "source": "table",
            },
        )
        if end:
            issue[end] = r["value"]
            if end == "high":
                issue["quote"] = f"{issue['quote']} | {r['raw_text']}"
        else:
            low, high = _range(r["raw_text"], r["value"], r.get("_printed"))
            issue.update(
                low=low, high=high, value=None if low is not None else r["value"]
            )
    return [
        i for i in issues.values() if i["value"] is not None or i["low"] is not None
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
        if r["source"] == "table" and meta[r["kpi"]]["unit"] == "usd":
            r = _rescaled(r, actual)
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
