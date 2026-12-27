"""Stages: ``quarterly_kpis``, ``half_yearly_kpis`` and ``yearly_kpis``.

All read the non-duplicate rows of ``kpi_facts_normalized``. What a missing
period may be derived from depends on the KPI's aggregation:

=========  ======================================  ===========================
           quarter                                  year
=========  ======================================  ===========================
flow       printed; else year-to-date less the     printed; else its printed
           quarters before it (Q4 = year - 9M),    split's total; else the
           never below zero per share, and zero    sum of four quarters
           where below zero by rounding alone
stock      the balance printed at the quarter end  the balance at year end
rate       printed only                            printed only
average    printed only                            printed only
=========  ======================================  ===========================

A KPI published twice a year (Netflix's hours viewed) has no quarters. Its
six-month figures are ``half_yearly_kpis``: the first half closes the second
fiscal quarter and the second half the fourth. A flow's missing half may be
the year less the other half, and its year the sum of the two halves. A
year with a three-month figure, or next to one, is quarterly and has no
half-year rows, so a release's six-month year-to-date column does not make
one; a series can still change its cadence (Netflix's hours viewed, quarterly
in its 2012-2015 letters and half-yearly from the 2023 engagement report).

A quarter with a split and no total gets its total from the split when
the company's own totals show how the split adds up (``totals_from_splits``):
the set of one axis's members whose sum equals the printed total in every
quarter both exist, four quarters at least. Netflix printed domestic and
international streaming paid memberships from Q3 2011 and a global total
only from Q1 2013, always their sum without DVD. An average per member
(ARM) is weighted instead, by a count average on the same split.
A flow's year does the same before it sums its quarters
(``years_from_splits``): the year's own release beats quarters first
printed months earlier.

A derived row is ``source_type = 'calculated'``, and so is a printed row
``kpi_facts_normalized`` marks calculated (a statement quarter the statement
tables derive, a margin of two statement lines). A derived row's ``source``
and document are those of the larger figure (the year for a Q4) and its
quote spells out the arithmetic with every component's URL, so a reader can
check each part.
"""

from __future__ import annotations

import re
from collections import defaultdict
from decimal import Decimal
from itertools import combinations
from typing import Any, Callable, Optional, cast

import polars as pl

from filings.core.ids import positive_hash
from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of
from filings.core.schemas import HALF_YEARLY_KPIS, QUARTERLY_KPIS, YEARLY_KPIS, Table
from filings.kpis.stages.normalized import definitions
from filings.kpis.stages.statements import (
    RATE_BASES,
    REPRINT_SOURCES,
    REPRINTED,
    is_reprint,
)
from filings.refresh import published

SERIES = ("kpi", "axis", "member")

_SPAN_NAME = {3: "Q", 6: "6M", 9: "9M", 12: "FY"}

#: The unit of an amount per share. A per-share flow (dividends declared
#: per share) derives a quarter like any flow, but none below zero, which
#: a dividend never is: the year to date was filed after a stock split, on
#: the new share count, and what it subtracts before it, on the old one
#: (Apple's fiscal 2020, 0.795 for the year less 2.36 for the nine months
#: filed before its 4-for-1 split; Mastercard's 2013, Walmart's fiscal
#: 2024).
PER_SHARE = "usd_per_share"


def _between_prints(
    printed: dict[tuple[int, int, int], dict], year: int, quarter: int
) -> bool:
    """Whether the quarters on either side of this one are printed, neither
    at zero. A per-share quarter derived at exactly zero between them is a
    year to date filed after a stock split less quarters filed before it
    (a 2-for-1 split: 0.10 for the half year on the new count less 0.10 for
    the first quarter on the old), not a quarter with no dividend. The KPI
    stages read no stock split, which runs after them."""
    before = (year, quarter - 1) if quarter > 1 else (year - 1, 4)
    after = (year, quarter + 1) if quarter < 4 else (year + 1, 1)
    rows = [printed.get((*period, 3)) for period in (before, after)]
    return all(r is not None and r["value"] != 0 for r in rows)


#: The words a reprint's quote names its filing with, to its next separator.
_REPRINTED_IN = re.compile(re.escape(REPRINTED) + r"[^|]*?filed \d{4}-\d{2}-\d{2}")


def _printed(data: CompanyData) -> pl.DataFrame:
    return data.table("kpi_facts_normalized").filter(~pl.col("is_duplicate"))


def _slot(row: dict[str, Any]) -> tuple:
    return (*(row[c] for c in SERIES), row["fiscal_year"], row["fiscal_quarter"])


def _reprints_last(
    printed: pl.DataFrame,
    rows_of: Callable[[pl.DataFrame, bool], list[dict[str, Any]]],
) -> list[dict[str, Any]]:
    """``rows_of`` the prints as filed, then of all prints for the slots
    those leave empty.

    A statement reprint (a period before the first filing, printed by a
    later one) fills a slot nothing else fills, and takes no part in
    deriving the others: Walmart's fiscal 2009 third quarter keeps the
    98,642 million its release printed, not the 98,345 its fiscal 2010
    10-Q reprinted, and the reprint does not break the net sales and
    membership income that make its fiscal 2006-2008 totals.

    ``rows_of`` takes the prints and whether reprints may take part.
    """
    if printed.is_empty() or printed.filter(is_reprint()).is_empty():
        return rows_of(printed, True)
    own = rows_of(printed.filter(~is_reprint()), False)
    taken = {_slot(r) for r in own}
    return own + [r for r in rows_of(printed, True) if _slot(r) not in taken]


def _plain(value: Decimal) -> str:
    """A value without the trailing zeros its storage type carries."""
    return f"{value.normalize():f}"


def _describe(row: dict[str, Any]) -> str:
    """A component of a calculation: its period, its value and its document."""
    months, quarter, year = (
        row["period_months"],
        row["fiscal_quarter"],
        row["fiscal_year"],
    )
    if months == 6 and quarter in (2, 4):
        # Six months closing the second quarter are the first half, and
        # six closing the year the second.
        period = f"H{quarter // 2} {year}"
    elif months == 12:
        period = f"FY {year}"
    elif months == 3:
        period = f"Q{quarter} {year}"
    else:
        span = _SPAN_NAME.get(months, f"{months}M")
        period = f"{span} Q{quarter} {year}"
    described = f"{period} = {_plain(row['value'])} ({row['source_url']})"
    return described + _reprinted_words(row)


def _reprinted_words(row: dict[str, Any]) -> str:
    """The words that mark a component as a reprint, for the calculation it
    joins.

    A reprint says so in the calculation too, which keeps a period derived
    from it out of the years as filed (run_yearly): Visa's fiscal 2017 third
    quarter is the nine months its fiscal 2018 10-Q reprinted less the half
    year, and a total from a split one of whose members is a reprint is a
    reprint as well.
    """
    reprinted = _REPRINTED_IN.search(row.get("source_quote") or "")
    if reprinted and (
        row.get("source") in REPRINT_SOURCES
        or (row.get("source_quote") or "").startswith("= ")
    ):
        return reprinted.group(0)
    return ""


def _output(
    base: dict[str, Any],
    value: Decimal,
    year: int,
    quarter: Optional[int],
    source_type: str,
    origin: dict[str, Any],
    quote: Optional[str] = None,
) -> dict[str, Any]:
    key = (
        f"{base['company_id']}|{base['kpi']}|{base['axis']}|{base['member']}|"
        f"{year}|{quarter}"
    )
    return {
        "id": positive_hash(f"kpi-period|{key}"),
        "company_id": base["company_id"],
        "kpi": base["kpi"],
        "label": base["label"],
        "category": base["category"],
        "unit": base["unit"],
        "axis": base["axis"],
        "member": base["member"],
        "value": value,
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "source": origin["source"],
        "source_type": source_type,
        "document_id": origin.get("document_id"),
        "source_url": origin["source_url"],
        "source_quote": quote or origin["source_quote"],
        "period_end": origin.get("period_end"),
    }


def frame_of(rows: list[dict[str, Any]], table: Table) -> pl.DataFrame:
    """``rows`` as ``table``, typed from its schema rather than inferred.

    Polars infers a column's type from the first hundred rows, so a column
    null there (the document of extracted figures, the quarter of yearly
    guidance) fails on a later value, and a value column of whole numbers
    would round a later 2.35 to 2.
    """
    schema = {c: t for c, t in table.schema.items() if c in rows[0]}
    return table.conform(pl.DataFrame(rows, schema_overrides=schema))


def _group(rows: pl.DataFrame) -> dict[tuple, dict[tuple[int, int, int], dict]]:
    """Series -> (year, quarter, months) -> the printed row."""
    series: dict[tuple, dict[tuple[int, int, int], dict]] = defaultdict(dict)
    for r in rows.to_dicts():
        key = tuple(r[c] for c in SERIES)
        series[key][(r["fiscal_year"], r["fiscal_quarter"], r["period_months"])] = r
    return series


def quarterly_rows(rows: pl.DataFrame) -> list[dict[str, Any]]:
    out = []
    for printed in _group(rows).values():
        base = next(iter(printed.values()))
        aggregation = base["aggregation"]
        years = sorted({y for y, _, _ in printed})
        for year in years:
            if aggregation == "stock":
                for q in range(1, 5):
                    row = printed.get((year, q, 0))
                    if row:
                        out.append(
                            _output(
                                base, row["value"], year, q, row["source_type"], row
                            )
                        )
                continue
            #: Each quarter's value and what it came from, printed or derived.
            quarters: dict[int, dict] = {}
            for q in range(1, 5):
                if row := printed.get((year, q, 3)):
                    quarters[q] = row
                    out.append(
                        _output(base, row["value"], year, q, row["source_type"], row)
                    )
            if aggregation != "flow":
                continue
            for q in range(2, 5):
                if q in quarters:
                    continue
                ytd = printed.get((year, q, 3 * q))
                if ytd is None:
                    continue
                prior_ytd = printed.get((year, q - 1, 3 * (q - 1))) if q > 2 else None
                if prior_ytd is not None:
                    parts = [prior_ytd]
                elif all(p in quarters for p in range(1, q)):
                    parts = [quarters[p] for p in range(1, q)]
                else:
                    continue
                value = ytd["value"] - sum((p["value"] for p in parts), Decimal(0))
                if base["unit"] == PER_SHARE and (
                    value < 0 or (value == 0 and _between_prints(printed, year, q))
                ):
                    continue
                quote = f"= {_describe(ytd)} - " + " - ".join(
                    _describe(p) for p in parts
                )
                if _only_rounding(value, parts, ytd, printed):
                    quote += f" = {_plain(value)}, within their rounding: 0"
                    value = Decimal(0)
                derived = _output(base, value, year, q, "calculated", ytd, quote)
                out.append(derived)
                quarters[q] = {
                    **derived,
                    "period_months": 3,
                    "period_end": ytd["period_end"],
                }
            out += _inner_quarters(base, printed, year, quarters)
    return out


def _inner_quarters(
    base: dict[str, Any],
    printed: dict[tuple[int, int, int], dict],
    year: int,
    quarters: dict[int, dict],
) -> list[dict[str, Any]]:
    """A flow's quarter still missing, as a later half year or nine months
    less the other quarters it covers, where every one of those is printed.

    Netflix's 2002 releases print each quarter and the nine months, and its
    second-quarter release no table the parser reads: the second quarter is
    the nine months less the first and third. The year to date nearest the
    quarter is used; a quarter it would take below zero per share is not.
    The year is not: less three quarters it mixes a calculated fourth
    quarter or a reprint into the result (S&P Global's 2012 segments, whose
    quarters next year's 10-Qs reprinted). Nor is a part calculated or a
    reprint, since the quarter then stands on another print's basis.
    """
    out = []
    for q in range(1, 5):
        if q in quarters:
            continue
        for k in range(q + 1, 4):
            ytd = printed.get((year, k, 3 * k))
            others = [p for p in range(1, k + 1) if p != q]
            if ytd is None or not all(_as_printed(quarters.get(p)) for p in others):
                continue
            if not _as_printed(ytd):
                continue
            parts = [quarters[p] for p in others]
            value = ytd["value"] - sum((p["value"] for p in parts), Decimal(0))
            if base["unit"] == PER_SHARE and value <= 0:
                break
            quote = f"= {_describe(ytd)} - " + " - ".join(_describe(p) for p in parts)
            if _only_rounding(value, parts, ytd, printed):
                quote += f" = {_plain(value)}, within their rounding: 0"
                value = Decimal(0)
            # The year to date's document, but it closes a later quarter:
            # the quarter's own end comes from the calendar.
            origin = {**ytd, "period_end": None}
            derived = _output(base, value, year, q, "calculated", origin, quote)
            out.append(derived)
            quarters[q] = {**derived, "period_months": 3, "period_end": None}
            break
    return out


def _only_rounding(
    value: Decimal,
    parts: list[dict],
    ytd: dict,
    printed: dict[tuple[int, int, int], dict],
) -> bool:
    """A quarter derived below zero that is only its parts' rounding.

    Where every figure the series prints is zero or more, and the quarters
    a year to date subtracts already add up to it within their rounding
    (:func:`_adds_up`), what is left below zero is no quarter's figure, and
    the quarter is zero: NVIDIA's fiscal 2009 half year of repurchases,
    123,896 thousand as its next 10-Q tags it, less the first quarter's
    123.9 million gave -4,000; Moody's 2001 nine months, 195.0 million,
    less 96.5 and 99.0 gave -0.5 million.
    """
    return (
        value < 0
        and all(r["value"] >= 0 for r in printed.values())
        and _adds_up([p["value"] for p in parts], ytd["value"])
    )


def _as_printed(row: dict | None) -> bool:
    """The row is a figure printed as filed: not calculated, not a reprint."""
    return (
        row is not None
        and row.get("source_type") != "calculated"
        and not _reprinted_words(row)
    )


#: Quarters a split must match its printed total in before it fills one.
SPLIT_EVIDENCE = 4
#: Share of the total a split's sum may miss by: members printed rounded.
SPLIT_TOLERANCE = Decimal("0.001")


#: Share of the total that rounding may account for at most: half a unit
#: per part of the finest unit printed cannot pass a missing member.
ROUNDING_CAP = Decimal("0.01")


def _unit(value: Decimal) -> Decimal:
    """The rounding unit a printed amount shows: its last nonzero digit's place."""
    exponent = value.normalize().as_tuple().exponent
    return Decimal(1).scaleb(exponent if isinstance(exponent, int) else 0)


def _adds_up(parts: list[Decimal], total: Decimal) -> bool:
    """The parts add up to the total within 0.1%, or within each figure's
    rounding, half its unit, up to ``ROUNDING_CAP`` of the total: Netflix's
    letters print net additions to 0.01 million, US 0.90 and International
    2.37 beside a total of 3.28.

    A figure's trailing zeros are lost ("0.90" reads as tenths), so a unit
    is believed only from a figure of three significant digits or more, and
    every figure's is taken at most at the coarsest such unit. A split
    printed at two precisions still adds up: Netflix's 10-Q prints 2.374
    million international additions beside the letter's US 0.90 and total
    of 3.28. With no such figure, every figure is taken at the finest unit
    shown."""
    miss = abs(sum(parts, Decimal(0)) - total)
    allowed = SPLIT_TOLERANCE * max(abs(total), Decimal(1))
    figures = [v for v in (*parts, total) if v != 0]
    if len(parts) > 1 and figures:
        believed = [_unit(v) for v in figures if _digits(v) >= 3]
        if believed:
            ceiling = max(believed)
            rounding = sum((min(_unit(v), ceiling) for v in figures), Decimal(0)) / 2
        else:
            rounding = len(parts) * min(_unit(v) for v in figures) / 2
        allowed = max(allowed, min(rounding, ROUNDING_CAP * abs(total)))
    return miss <= allowed


def _digits(value: Decimal) -> int:
    """The significant digits a figure shows, trailing zeros not counted."""
    return len(value.normalize().as_tuple().digits)


Cut = dict[tuple[int, int], dict[str, dict]]


def _cuts(
    rows: list[dict[str, Any]], kpis: set[str]
) -> tuple[dict[str, dict[tuple[int, int], dict]], dict[tuple[str, str], Cut]]:
    """The KPIs' printed totals by quarter, and their splits by axis."""
    totals: dict[str, dict[tuple[int, int], dict]] = defaultdict(dict)
    splits: dict[tuple[str, str], Cut] = defaultdict(lambda: defaultdict(dict))
    for r in rows:
        if r["kpi"] not in kpis:
            continue
        period = (r["fiscal_year"], r["fiscal_quarter"])
        if r["axis"] == "":
            totals[r["kpi"]][period] = r
        else:
            splits[(r["kpi"], r["axis"])][period][r["member"]] = r
    return totals, splits


def _best(fits: list[tuple[int, Any]]) -> Optional[Any]:
    """The fit with the most evidence; None when there is none or two tie."""
    fits = sorted(fits, key=lambda f: f[0], reverse=True)
    if not fits or (len(fits) > 1 and fits[0][0] == fits[1][0]):
        return None
    return fits[0][1]


def _evidence(
    printed: dict[tuple[int, int], dict],
    combine: Callable[[tuple[int, int]], Optional[list[Decimal]]],
) -> int:
    """Quarters where ``combine`` reproduces the printed total; -1 when one
    quarter contradicts it. ``combine(period)`` gives the parts that sum to
    the total (one, for a weighted average), None where it cannot."""
    evidence = 0
    for period, total in printed.items():
        parts = combine(period)
        if parts is None:
            continue
        if not _adds_up(parts, total["value"]):
            return -1
        evidence += 1
    return evidence


def totals_from_splits(
    rows: list[dict[str, Any]],
    aggregation: dict[str, str],
    unit: Optional[dict[str, str]] = None,
) -> list[dict[str, Any]]:
    """Totals for quarters that print a split and no total.

    A flow, a stock or the average of a count (average paid memberships)
    adds up: its total is the set of one axis's members whose sum equals
    the printed total in every quarter that prints both, in
    ``SPLIT_EVIDENCE`` quarters at least. An average per member (average
    revenue per membership) does not add up; its total is the members'
    average weighted by a count average on the same split, when that weight
    reproduces the printed totals the same way. Two fits of equal evidence
    are ambiguous and fill nothing. Rates never combine.
    """
    unit = unit or {}
    summed = {
        k
        for k, a in aggregation.items()
        if a in ("flow", "stock") or (a == "average" and unit.get(k) == "count")
    }
    weighted = {
        k
        for k, a in aggregation.items()
        if a == "average" and unit.get(k) not in ("count", "percent")
    }
    totals, splits = _cuts(rows, summed | weighted)
    out = []
    for (kpi, axis), by_period in splits.items():
        printed = totals.get(kpi, {})
        members = sorted({m for cut in by_period.values() for m in cut})
        if len(members) < 2 or len(members) > 8:
            continue
        if kpi in summed:
            out += _summed(by_period, printed, members)
        else:
            weights = {
                w: splits[(w, axis)]
                for w in summed
                if aggregation.get(w) == "average" and (w, axis) in splits
            }
            out += _weighted(by_period, printed, members, weights)
    return out


def _sum_of(by_period: Cut, subset: tuple[str, ...]) -> Callable:
    """The subset's members for a quarter, or None where one is missing."""

    def parts(period: tuple[int, int]) -> Optional[list[Decimal]]:
        cut = by_period.get(period, {})
        if not all(m in cut for m in subset):
            return None
        return [cut[m]["value"] for m in subset]

    return parts


def _summed(
    by_period: Cut, printed: dict[tuple[int, int], dict], members: list[str]
) -> list[dict[str, Any]]:
    fits = []
    for size in range(2, len(members) + 1):
        for subset in combinations(members, size):
            evidence = _evidence(printed, _sum_of(by_period, subset))
            if evidence >= SPLIT_EVIDENCE:
                fits.append((evidence, subset))
    best = _best(fits)
    if best is None:
        return []
    out = []
    for period, cut in sorted(by_period.items()):
        if period in printed or not all(m in cut for m in best):
            continue
        parts = [cut[m] for m in best]
        value = sum((p["value"] for p in parts), Decimal(0))
        quote = "= " + " + ".join(
            f"{p['member']} {_plain(p['value'])} ({p['source_url']})"
            + _reprinted_words(p)
            for p in parts
        )
        base = {**parts[0], "axis": "", "member": ""}
        out.append(_output(base, value, *period, "calculated", parts[0], quote))
    return out


def _weighted(
    by_period: Cut,
    printed: dict[tuple[int, int], dict],
    members: list[str],
    weights: dict[str, Cut],
) -> list[dict[str, Any]]:
    def average(period: tuple[int, int], weight: Cut) -> Optional[Decimal]:
        cut, by = by_period.get(period, {}), weight.get(period, {})
        if not all(m in cut and m in by for m in members):
            return None
        total_weight = sum((by[m]["value"] for m in members), Decimal(0))
        if total_weight == 0:
            return None
        return (
            sum((cut[m]["value"] * by[m]["value"] for m in members), Decimal(0))
            / total_weight
        )

    fits = []
    for name, weight in weights.items():

        def weighted(p: tuple[int, int], w: Cut = weight) -> Optional[list[Decimal]]:
            value = average(p, w)
            return None if value is None else [value]

        evidence = _evidence(printed, weighted)
        if evidence >= SPLIT_EVIDENCE:
            fits.append((evidence, name))
    best = _best(fits)
    if best is None:
        return []
    weight = weights[best]
    # As fine as the series prints anywhere (ARM to the cent): one quarter's
    # members may all end in zero, which a stored number does not keep.
    places = max(
        -int(r["value"].normalize().as_tuple().exponent)
        for r in [
            *printed.values(),
            *(r for c in by_period.values() for r in c.values()),
        ]
    )
    step = Decimal(1).scaleb(-max(places, 0))
    out = []
    for period, cut in sorted(by_period.items()):
        value = average(period, weight)
        if period in printed or value is None:
            continue
        value = value.quantize(step)
        by = weight[period]
        quote = f"= weighted by {best}: " + ", ".join(
            f"{m} {_plain(cut[m]['value'])} x {_plain(by[m]['value'])} "
            f"({cut[m]['source_url']})"
            + _reprinted_words(cut[m])
            + _reprinted_words(by[m])
            for m in members
        )
        parts = [cut[m] for m in members]
        base = {**parts[0], "axis": "", "member": ""}
        out.append(_output(base, value, *period, "calculated", parts[0], quote))
    return out


#: Places a margin derived from two series keeps, as the statements' do.
MARGIN_PLACES = Decimal("0.01")


def bound_margins(defs: pl.DataFrame) -> dict[str, str]:
    """Margin KPI -> the KPI of the line it is a share of revenue of.

    A percent KPI bound to a statement line (gross and operating margin) is
    that line over revenue. Its line's KPI is the one bound to the same
    line, else the one named for it ("Gross Profit" is ``gross_profit``).
    A rate over another base (the effective tax rate, the provision over
    income before tax: ``RATE_BASES``) is no margin.
    """
    if defs.is_empty() or "statement_label" not in defs.columns:
        return {}
    rows = defs.filter(pl.col("statement_label").is_not_null()).to_dicts()
    keys = set(defs["kpi"].to_list())
    amounts = {
        (r["statement"], r["statement_label"]): r["kpi"]
        for r in rows
        if r["unit"] == "usd"
    }
    rates = {
        (published.LINES[line].statement, published.LINES[line].label)
        for line in RATE_BASES
    }
    out = {}
    for r in rows:
        if r["unit"] != "percent" or (r["statement"], r["statement_label"]) in rates:
            continue
        line = amounts.get((r["statement"], r["statement_label"]))
        named = re.sub(r"\W+", "_", r["statement_label"].strip().lower())
        line = line or (named if named in keys else None)
        if line and line != r["kpi"]:
            out[r["kpi"]] = line
    return out


def margins_from_series(
    rows: list[dict[str, Any]],
    margins: dict[str, str],
    labels: dict[str, dict[str, Any]],
) -> list[dict[str, Any]]:
    """A bound margin's periods the statements leave empty, as its line's
    series over revenue's.

    The statements give a margin only where they hold both lines, so a year
    before the first XBRL filing, or before the statements print a gross
    profit line, had none, though the KPI tables hold the release's revenue
    and operating income: Microsoft's operating margin started in fiscal
    2009 and its gross margin in 2013, Netflix's and Tesla's before XBRL
    likewise. Each such period, the company's and a segment's alike, is
    the line's figure over revenue's, ``calculated``, its quote spelling out
    both figures and their documents.
    """
    if not margins:
        return []
    by_slot = {_slot(r): r for r in rows}
    out = []
    for r in rows:
        if r["kpi"] == "revenue" or r["value"] is None:
            continue
        for margin, line in margins.items():
            if r["kpi"] != line or margin not in labels:
                continue
            slot = (margin, *_slot(r)[1:])
            revenue = by_slot.get(("revenue", *_slot(r)[1:]))
            if slot in by_slot or revenue is None or not revenue["value"] > 0:
                continue
            value = (r["value"] / revenue["value"] * 100).quantize(MARGIN_PLACES)
            quote = (
                f"= {r['label']} {_plain(r['value'])} ({r['source_url']})"
                + _reprinted_words(r)
                + f" / {revenue['label']} {_plain(revenue['value'])}"
                f" ({revenue['source_url']})" + _reprinted_words(revenue) + " x 100"
            )
            base = {**r, **labels[margin]}
            row = _output(
                base,
                value,
                r["fiscal_year"],
                r["fiscal_quarter"],
                "calculated",
                r,
                quote,
            )
            by_slot[slot] = row
            out.append(row)
    return out


def _margin_inputs(data: CompanyData) -> tuple[dict[str, str], dict[str, dict]]:
    """The company's bound margins and each margin's catalog fields."""
    defs = definitions(data)
    if defs.is_empty():
        return {}, {}
    margins = bound_margins(defs)
    labels = {
        r["kpi"]: {
            "kpi": r["kpi"],
            "label": r["label"],
            "category": r["category"],
            "unit": r["unit"],
        }
        for r in defs.filter(pl.col("kpi").is_in(list(margins))).to_dicts()
    }
    return margins, labels


def run_quarterly(data: CompanyData) -> pl.DataFrame:
    calendar = calendar_of(data.table("filings"))
    printed = _printed(data)
    kinds = printed.select("kpi", "aggregation", "unit").unique()
    aggregation = dict(kinds.select("kpi", "aggregation").iter_rows())
    unit = dict(kinds.select("kpi", "unit").iter_rows())

    margins, labels = _margin_inputs(data)

    def rows_of(prints: pl.DataFrame, _: bool) -> list[dict[str, Any]]:
        rows = quarterly_rows(prints)
        rows += totals_from_splits(rows, aggregation, unit)
        return rows + margins_from_series(rows, margins, labels)

    rows = _reprints_last(printed, rows_of)
    if not rows:
        return QUARTERLY_KPIS.empty()
    for r in rows:
        if r["period_end"] is None and calendar is not None:
            r["period_end"] = calendar.period_end_of(
                r["fiscal_year"], r["fiscal_quarter"]
            )
    return frame_of(rows, QUARTERLY_KPIS).sort(
        ["kpi", "axis", "member", "fiscal_year", "fiscal_quarter"]
    )


def _quarter_years(data: CompanyData) -> dict[tuple, set[int]]:
    """Series -> the fiscal years ``quarterly_kpis`` holds a quarter of,
    printed or calculated (a Q3 from nine months less a half, a Q4 from the
    year): such a year is quarterly, and a half beside it would be drawn on
    its Q2 or Q4."""
    years: dict[tuple, set[int]] = defaultdict(set)
    quarterly = data.table("quarterly_kpis")
    for r in quarterly.select(*SERIES, "fiscal_year").iter_rows():
        years[tuple(r[:3])].add(r[3])
    return years


def half_yearly_rows(data: CompanyData) -> list[dict[str, Any]]:
    out = []
    quarter_years = _quarter_years(data)
    for key, printed in _group(_printed(data)).items():
        base = next(iter(printed.values()))
        aggregation = base["aggregation"]
        if aggregation == "stock":
            continue
        quarterly = {y for y, _, months in printed if months == 3}
        derived = quarter_years.get(key, set())
        for year in sorted({y for y, _, _ in printed}):
            if quarterly & {year - 1, year, year + 1} or year in derived:
                continue
            first = printed.get((year, 2, 6))
            second = printed.get((year, 4, 6))
            full = printed.get((year, 4, 12)) if aggregation == "flow" else None
            halves: list[tuple[int, Decimal, str, dict, Optional[str]]] = []
            # A flow's missing half is its year less the half printed: the
            # second half from the first, or the first from the second (Netflix
            # printed 2023's total beside its second half only).
            if first:
                halves.append((1, first["value"], first["source_type"], first, None))
            elif second and full:
                quote: Optional[str] = f"= {_describe(full)} - {_describe(second)}"
                # The year's document, but the half closes the second quarter.
                origin = {**full, "period_end": None}
                halves.append(
                    (1, full["value"] - second["value"], "calculated", origin, quote)
                )
            if second:
                halves.append((2, second["value"], second["source_type"], second, None))
            elif first and full:
                quote = f"= {_describe(full)} - {_describe(first)}"
                halves.append(
                    (2, full["value"] - first["value"], "calculated", full, quote)
                )
            for half, value, source_type, origin, quote in halves:
                row = _output(base, value, year, None, source_type, origin, quote)
                row["fiscal_half"] = half
                row["id"] = positive_hash(
                    f"kpi-half|{base['company_id']}|{base['kpi']}|{base['axis']}|"
                    f"{base['member']}|{year}|{half}"
                )
                out.append(row)
    return out


def run_half_yearly(data: CompanyData) -> pl.DataFrame:
    calendar = calendar_of(data.table("filings"))
    rows = half_yearly_rows(data)
    if not rows:
        return HALF_YEARLY_KPIS.empty()
    for r in rows:
        if r["period_end"] is None and calendar is not None:
            r["period_end"] = calendar.period_end_of(
                r["fiscal_year"], 2 * r["fiscal_half"]
            )
    return frame_of(rows, HALF_YEARLY_KPIS).sort(
        ["kpi", "axis", "member", "fiscal_year", "fiscal_half"]
    )


def yearly_rows(rows: pl.DataFrame, quarterly: pl.DataFrame) -> list[dict[str, Any]]:
    out = []
    quarters_of: dict[tuple, dict[int, dict[int, dict]]] = defaultdict(
        lambda: defaultdict(dict)
    )
    for r in quarterly.to_dicts():
        quarters_of[tuple(r[c] for c in SERIES)][r["fiscal_year"]][
            r["fiscal_quarter"]
        ] = r
    for key, printed in _group(rows).items():
        base = next(iter(printed.values()))
        aggregation = base["aggregation"]
        years = sorted({y for y, _, _ in printed} | set(quarters_of[key]))
        for year in years:
            months = 0 if aggregation == "stock" else 12
            if row := printed.get((year, 4, months)):
                out.append(
                    _output(base, row["value"], year, None, row["source_type"], row)
                )
                continue
            quarters = quarters_of[key].get(year, {})
            if aggregation == "stock" and 4 in quarters:
                # A year-end balance the quarters hold but no document
                # printed: a total calculated from its split.
                q4 = quarters[4]
                out.append(
                    _output(base, q4["value"], year, None, q4["source_type"], q4)
                )
                continue
            if aggregation == "flow" and all(q in quarters for q in range(1, 5)):
                parts = [quarters[q] for q in range(1, 5)]
                quote = "= " + " + ".join(
                    _describe({**p, "period_months": 3}) for p in parts
                )
                total = sum((p["value"] for p in parts), Decimal(0))
                out.append(
                    _output(base, total, year, None, "calculated", parts[3], quote)
                )
                continue
            halves = [printed.get((year, 2, 6)), printed.get((year, 4, 6))]
            if aggregation == "flow" and all(halves):
                quote = "= " + " + ".join(_describe(h) for h in halves if h)
                total = sum((h["value"] for h in halves if h), Decimal(0))
                # Both halves are printed, as just checked.
                second_half = cast(dict, halves[1])
                out.append(
                    _output(base, total, year, None, "calculated", second_half, quote)
                )
    return out


def _derived(row: dict[str, Any]) -> bool:
    """A row the period stages calculated: its quote spells the arithmetic."""
    return (row.get("source_quote") or "").startswith("= ")


def years_from_splits(
    years: list[dict[str, Any]],
    quarters: list[dict[str, Any]],
    aggregation: dict[str, str],
) -> list[dict[str, Any]]:
    """A flow's years that print a split and no total, totalled from the split.

    The year's own documents beat the sum of its quarters: Walmart's fiscal
    2009 release prints the year's net sales and membership income, 401,244
    and 4,363 million, while its quarters as first printed add up to
    405,728. Which members add up is learned as for the quarters
    (``totals_from_splits``), from every quarter and year that prints the
    total beside the split; only printed figures take part, so a year summed
    from its quarters, or a member year summed from the member's quarters,
    neither counts as evidence nor fills a year.
    """
    flows = {k: a for k, a in aggregation.items() if a == "flow"}
    if not flows:
        return []
    periods = [r for r in quarters if not _derived(r)] + [
        {**r, "fiscal_quarter": 0} for r in years if not _derived(r)
    ]
    out = []
    for r in totals_from_splits(periods, flows):
        if r["fiscal_quarter"] != 0:
            continue
        base = {**r, "axis": "", "member": ""}
        out.append(_output(base, r["value"], r["fiscal_year"], None, "calculated", r))
    return out


def run_yearly(data: CompanyData) -> pl.DataFrame:
    quarterly = data.table("quarterly_kpis")
    calendar = calendar_of(data.table("filings"))
    printed = _printed(data)
    aggregation = dict(printed.select("kpi", "aggregation").unique().iter_rows())
    # Years as filed sum quarters as filed: a quarter derived from a reprint
    # (a fourth quarter as the reprinted year less nine months) waits for
    # the pass that admits reprints, where the reprinted year wins anyway.
    filed = quarterly.filter(~is_reprint())

    margins, labels = _margin_inputs(data)

    def rows_of(prints: pl.DataFrame, reprints: bool) -> list[dict[str, Any]]:
        quarters = quarterly if reprints else filed
        rows = yearly_rows(prints, quarters)
        split = years_from_splits(rows, quarters.to_dicts(), aggregation)
        taken = {_slot(r) for r in split}
        rows = [r for r in rows if _slot(r) not in taken] + split
        return rows + margins_from_series(rows, margins, labels)

    rows = _reprints_last(printed, rows_of)
    if not rows:
        return YEARLY_KPIS.empty()
    for r in rows:
        if r["period_end"] is None and calendar is not None:
            r["period_end"] = calendar.period_end_of(r["fiscal_year"], 4)
    return frame_of(rows, YEARLY_KPIS).sort(["kpi", "axis", "member", "fiscal_year"])
