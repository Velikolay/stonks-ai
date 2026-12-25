"""Stage: ``kpi_guidance``.

Every guidance issue, one row per issue, so a target period keeps its
revision history: the forecast columns of mapped tables ("Q4'21 Forecast",
``source`` ``table``) and the guidance read from prose: accepted
``kpi_prose_facts`` and ``kpi_manual_facts`` (``extracted``). A document's
table issue stands for the same figure read from its prose. ``actual`` is
the result the guidance aimed at: the KPI's quarterly or yearly value, which
for a KPI the statement tables supply (revenue, EPS) is their figure.
``is_latest`` marks the last issue before that result was first published,
or the last issue of all while no result exists. An outlook repeated within
one report cycle (the release, the call, the IR copies, the 10-Q) is one
issue (:func:`_one_per_cycle`).
"""

from __future__ import annotations

import re
from bisect import bisect_left
from datetime import date
from decimal import Decimal
from typing import Any, Optional

import polars as pl

from filings.core.ids import positive_hash
from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of
from filings.core.schemas import KPI_GUIDANCE
from filings.fiscal_periods import FiscalCalendar
from filings.kpis.stages.facts import accepted_facts
from filings.kpis.stages.normalized import DOCUMENT_RANK, definitions, table_rows
from filings.kpis.stages.periods import frame_of
from filings.parsers.doc_tables.values import plus_minus


def _one_per_print(facts: pl.DataFrame) -> pl.DataFrame:
    """One accepted guidance fact for each figure a document states, the
    first.

    A document that states one guidance twice (under a segment's heading
    and in its outlook) can have both accepted, and a KPI named after the
    segment reads both on the company (:func:`.members.on_own_segments`):
    Moody's MIS rated issuance growth stood as two equal issues of one
    release, both the latest. Two figures for one period (the prior range
    and the raised one) stay two issues.
    """
    if facts.is_empty():
        return facts
    # A moved fact's member is "", the company's own may be null.
    cut = [pl.col(c).fill_null("").alias(f"_{c}") for c in ("axis", "member")]
    return (
        facts.with_columns(cut)
        .sort("id")
        .unique(
            subset=[
                "source_url",
                "kpi",
                "_axis",
                "_member",
                "fiscal_year",
                "fiscal_quarter",
                "low",
                "high",
                "value",
            ],
            keep="first",
            maintain_order=True,
        )
        .drop("_axis", "_member")
    )


def _actuals(data: CompanyData) -> dict[tuple, tuple]:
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
    return out


#: A scale word printed on a range's end.
_SCALES = {
    "thousand": Decimal(10**3),
    "million": Decimal(10**6),
    "billion": Decimal(10**9),
    "bn": Decimal(10**9),
    "trillion": Decimal(10**12),
}
_SCALE = "(?:" + "|".join(_SCALES) + ")"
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
    if value is None or not printed:
        return None, None
    tolerance = plus_minus(raw or "")
    if tolerance is not None:
        # "$3,533M +/- $75M": the cell is the low end, 3,458 million.
        _, low, high = tolerance
        if Decimal(str(printed)) != low:
            return None, None
        factor = Decimal(str(value)) / low
        return min(low * factor, high * factor), max(low * factor, high * factor)
    match = _RANGE.search(raw or "")
    if not match:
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
    if abs(ends[0]) > abs(ends[1]):
        return None, None
    # A weight of -1 turns the ends around: "-285 to -295" is -295 to -285.
    return min(ends), max(ends)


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
    for r in cells.sort("document_cell_id").iter_rows(named=True):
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
            else (r["document_cell_id"],)
        )
        issue = issues.setdefault(
            key,
            {
                "id": f"kpi-guidance-table|{r['document_cell_id']}",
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


def table_forecasts(
    data: CompanyData,
) -> dict[str, frozenset[tuple[str, int, Optional[int]]]]:
    """Per document URL, the guidance its forecast columns print, as (KPI,
    fiscal year, quarter or None), undimensioned.

    Read from the cells, before an outlook repeated in one report cycle is
    one issue (:func:`_one_per_cycle`): ``kpi-propose`` drops the model's
    copy of a figure the document's own table prints, and a table that
    repeats an earlier document's outlook still prints it. Read from
    ``kpi_guidance``, NVIDIA's CFO commentaries lost 249 such figures.
    """
    defs = definitions(data)
    if defs.is_empty():
        return {}
    out: dict[str, set[tuple[str, int, Optional[int]]]] = {}
    for issue in _table_issues(data, defs):
        if not issue["axis"]:
            out.setdefault(issue["source_url"], set()).add(
                (issue["kpi"], issue["fiscal_year"], issue["fiscal_quarter"])
            )
    return {url: frozenset(keys) for url, keys in out.items()}


def _cycles(calendar: Optional[FiscalCalendar], dates: list[date]) -> dict[date, Any]:
    """Each date's report cycle: the last fiscal quarter that had ended by
    then, as a document of the period's own is told in
    :func:`.normalized._with_own_period`. Without a calendar, the date."""
    if calendar is None or not dates:
        return {d: d for d in dates}
    ends = sorted(
        {
            end
            for year in range(min(dates).year - 2, max(dates).year + 2)
            for quarter in (1, 2, 3, 4)
            if (end := calendar.period_end_of(year, quarter)) is not None
        }
    )
    return {d: ends[i - 1] if (i := bisect_left(ends, d)) else None for d in dates}


def _one_per_cycle(
    rows: list[dict[str, Any]], data: CompanyData
) -> list[dict[str, Any]]:
    """One issue for an outlook a company repeats within one report cycle.

    A quarter's outlook is stated in its release, again on the call, in the
    deck and the CFO commentary, and again in the 10-Q's MD&A weeks later,
    and the IR site keeps a copy of each: one issue, stated five times, read
    as five (`tsla C6`, A25). Issues of one KPI, cut and period at one range
    (low, high and point), published while the same fiscal quarter was the
    last one ended, are one: the first published, the EDGAR copy before the
    IR site's, then by document type (:data:`.normalized.DOCUMENT_RANK`).
    A day repeats the cycle only where it gives the very ranges the last day
    gave: a range given again after another replaced it is a new issue, and
    so is one a later document settles on where a day gave two (Netflix's
    October 2008 revenue outlook, 351-357 million in one copy and 353-359
    in the other, then 351-357 in its release). A reaffirmation in the next
    quarter's release is a new issue too.
    """
    documents = {
        r["url"]: (r["source"] != "edgar", DOCUMENT_RANK.get(r["document_type"], 9))
        for r in data.table("source_documents").iter_rows(named=True)
    }

    def rank(row: dict[str, Any]) -> tuple:
        url = row["source_url"].split("#")[0]
        return (
            row["issued_date"],
            *documents.get(url, (True, 9)),
            row["source"] != "table",
            row["id"],
        )

    cycles = _cycles(
        calendar_of(data.table("filings")),
        sorted({r["issued_date"] for r in rows}),
    )
    days: dict[tuple, dict[date, dict[tuple, dict[str, Any]]]] = {}
    for row in sorted(rows, key=rank):
        cycle = (row["_key"], cycles[row["issued_date"]])
        given = days.setdefault(cycle, {}).setdefault(row["issued_date"], {})
        # Copies of one figure the same day: the first ranked.
        given.setdefault((row["low"], row["high"], row["point"]), row)
    kept: list[dict[str, Any]] = []
    for by_day in days.values():
        standing: set[tuple] = set()
        for day in sorted(by_day):
            given = by_day[day]
            if set(given) != standing:
                kept.extend(given.values())
                standing = set(given)
    return kept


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
        for r in _one_per_print(
            accepted_facts(data).filter(pl.col("kind") == "guidance")
        ).iter_rows(named=True)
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
    actuals = _actuals(data)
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
    rows = _one_per_cycle(rows, data)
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
