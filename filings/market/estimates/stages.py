"""The ``estimates`` pipeline: the stored consensus on the company's
fiscal periods (docs/estimates.md, section 9).

- ``consensus_estimates``: each snapshot of ``raw.estimate_snapshots``
  placed on a fiscal quarter or year by the company's calendar, its
  per-share figures on today's share count by the splits the filings show,
  on the provider's ex-dates (:func:`split_lists`), with the day the
  period's results came out; and each figure an
  agent read from a public page (``config.manual_estimates``, origin
  ``manual``) where no stored row of the same period covers its day. An
  archived copy of another site's page (origin ``other_site``, under that
  site's source) is placed as Yahoo's are; the forward bases and the API
  read it only on a day no other figure of its period is known
  (:func:`filings.market.estimates.forward.bases`).
- ``estimate_surprises``: each quarter's final consensus against the
  provider's actual, from its live response or its quarterly record, on
  today's count, beside the company's own EPS as first printed (the KPI
  tables, in the currency the published ``statement_lines`` report in),
  and which of the two the actual follows.

- ``forward_bases``: what each listing's forward ratios divide by, from
  each day it changes: the consensus of its next fiscal years and the
  long-term rate as known the day before, which the ratios pipeline reads
  (published).

The rules are in :mod:`filings.market.estimates.placement`,
:mod:`filings.market.estimates.surprises` and
:mod:`filings.market.estimates.forward`. A snapshot no period takes is
left out, and diagnostic ``22`` lists it. The group follows the KPIs,
whose EPS the surprises read, so ``STAGES=kpi`` runs it too, and the
splits, whose ``stock_splits`` say which of the provider's splits are a
share count, so ``STAGES=splits`` does.
``make estimates-ingest`` runs the group for the companies whose
estimates it changed, and every refresh of a company runs it after the
prices, so a filing that moves a quarter's end moves its estimates too.
"""

from __future__ import annotations

from collections import defaultdict
from datetime import date, timedelta
from decimal import ROUND_HALF_EVEN, Decimal
from fractions import Fraction
from typing import Any, Iterable, Optional

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of
from filings.core.pipelines import Pipeline, Stage
from filings.core.schemas import (
    CONSENSUS_ESTIMATES,
    ESTIMATE_SURPRISES,
    FORWARD_BASES,
    MANUAL_ESTIMATES,
)
from filings.fiscal_periods import FiscalCalendar
from filings.models.estimates import (
    ARCHIVE,
    ARCHIVE_TREND,
    EPS,
    EPS_GROWTH_LONG_TERM,
    HISTORY,
    LONG_TERM,
    MANUAL,
    OTHER_SITE,
    PER_SHARE,
    PROVIDER,
    QUARTER,
    REVENUE,
    TREND,
    YEAR,
    Capture,
)
from filings.splits.counts import Switch, per_share_factor
from filings.splits.listing import (
    first_period_end,
    last_filing_date,
    valuation_splits,
)

from .forward import Snapshot, bases
from .placement import (
    WHOLE_YEAR,
    Key,
    Mean,
    ahead,
    distance,
    place,
    reported_on,
    switches,
)
from .surprises import (
    ADJUSTED_KPI,
    GAAP_KPI,
    Company,
    RecordRow,
    ReportingCurrency,
    basis,
    record_switches,
    reported_quarter,
    reporting_currency,
    unit_currency,
)
from .yahoo_archive import day_of

#: One period and day takes the first origin in this order; a manual row
#: only stands where none of them covers its day (:func:`_manual`).
ORIGIN_RANK = {
    PROVIDER: 0,
    TREND: 1,
    HISTORY: 2,
    ARCHIVE: 3,
    ARCHIVE_TREND: 4,
    OTHER_SITE: 5,
    MANUAL: 6,
}
#: The places a figure on today's count keeps (``numeric`` columns).
_PLACES = Decimal("1e-10")

#: A split per-share figures are put on today's count by: the provider's
#: ex-date, new and old shares (:func:`split_lists`).
SplitRow = tuple[date, int, int]


def own_filing_days(filings: pl.DataFrame) -> dict[Key, date]:
    """The day each fiscal quarter's own periodic report was first filed:
    its 10-Q, or the year's 10-K or 20-F for the fourth quarter (the
    ratios' rule)."""
    rows = filings.filter(
        (pl.col("id") > 0)
        & pl.col("fiscal_year").is_not_null()
        & pl.col("fiscal_quarter").is_not_null()
        & pl.col("form_type").str.contains(r"^(10-Q|10-K|20-F|40-F)")
    )
    found: dict[Key, date] = {}
    for r in rows.sort("filing_date", "id").iter_rows(named=True):
        found.setdefault((r["fiscal_year"], r["fiscal_quarter"]), r["filing_date"])
    return found


def provider_reported(
    actuals: pl.DataFrame,
    calendar: FiscalCalendar,
    reports: Optional[pl.DataFrame] = None,
) -> dict[int, dict[Key, date]]:
    """Per listing, the first day the provider's actuals say each quarter
    was reported; for a quarter they do not name, its quarterly record's."""
    found: dict[int, dict[Key, date]] = defaultdict(dict)
    rows = actuals.filter(pl.col("reported_on").is_not_null())
    for r in rows.sort("reported_on", "id").iter_rows(named=True):
        placed = place(calendar, QUARTER, r["period_end"])
        if placed is not None:
            found[r["ticker_id"]].setdefault(placed[:2], r["reported_on"])
    if reports is not None:
        named = {t: set(keys) for t, keys in found.items()}
        for r in reports.sort("reported_on", "id").iter_rows(named=True):
            quarter = reported_quarter(calendar, r["reported_on"])
            if quarter is not None and quarter[:2] not in named.get(r["ticker_id"], ()):
                found[r["ticker_id"]].setdefault(quarter[:2], r["reported_on"])
    return found


def provider_lists(actions: pl.DataFrame) -> dict[int, list[SplitRow]]:
    """Per listing, the splits its provider lists, by ex-date: what the
    provider's own figures stand on (its quarterly record,
    :func:`run_estimate_surprises`)."""
    found: dict[int, list[SplitRow]] = defaultdict(list)
    for r in (
        actions.filter(pl.col("kind") == "split").sort("ex_date").iter_rows(named=True)
    ):
        if not r["new_shares"] or not r["old_shares"]:
            continue
        ratio = Fraction(r["new_shares"]) / Fraction(r["old_shares"])
        if ratio != 1:
            found[r["ticker_id"]].append(
                (r["ex_date"], ratio.numerator, ratio.denominator)
            )
    return found


def split_lists(
    actions: pl.DataFrame,
    stock_splits: pl.DataFrame,
    filings: pl.DataFrame,
    listings: Iterable[int] = (),
) -> dict[int, list[SplitRow]]:
    """Per listing, the splits its per-share figures are put on today's
    share count by, by ex-date: those the ratios put its closes on today's
    count by (:func:`~filings.splits.listing.valuation_splits`), the splits
    the filings show on the provider's ex-dates, and the provider's own
    only where no filing could show one (before the company's first fiscal
    period, after its last periodic report). A split the provider lists
    that the filings never show is no share count and moves no figure: S&P
    Global's 2026 spin-off of Mobility, a 1057:1000 split to the provider,
    had put every earlier consensus, actual and EPS of its 5.4% low.

    Every listing ``actions`` names and every one of ``listings`` has its
    list, so a listing the provider lists no split or dividend for still
    takes the filings' splits on their own dates, as the ratios put its
    closes on them (``valuation_bases``)."""
    found: dict[int, list[SplitRow]] = defaultdict(list)
    tickers = set(actions["ticker_id"].unique().to_list()) | set(listings)
    if not tickers:
        return found
    first, last = first_period_end(filings), last_filing_date(filings)
    for ticker_id in sorted(tickers):
        own = actions.filter(pl.col("ticker_id") == ticker_id)
        for split in valuation_splits(own, stock_splits, first, last):
            ratio = Fraction(split.new_shares) / Fraction(split.old_shares)
            if ratio != 1:
                found[ticker_id].append(
                    (split.ex_date, ratio.numerator, ratio.denominator)
                )
    return found


def _times(value: Optional[Decimal], factor: Fraction) -> Optional[Decimal]:
    if value is None or factor == 1:
        return value
    exact = value * Decimal(factor.numerator) / Decimal(factor.denominator)
    return exact.quantize(_PLACES, rounding=ROUND_HALF_EVEN)


def _group(r: dict[str, Any]) -> tuple:
    return (r["ticker_id"], r["source"], r["metric"], r["period"], r["period_end"])


def _seen_whole(
    snapshots: pl.DataFrame, origins: tuple[str, ...] = (PROVIDER,)
) -> dict[tuple, list[tuple[date, date]]]:
    """Per listing and provider date, the days its rows of ``origins``
    cover."""
    spans: dict[tuple, list[tuple[date, date]]] = defaultdict(list)
    for r in snapshots.filter(pl.col("origin").is_in(origins)).iter_rows(named=True):
        spans[_group(r)].append((r["as_of"], r["seen_through"]))
    return spans


def is_recalled(row: dict[str, Any]) -> bool:
    """Whether a row is a page's figure for an earlier day than its copy's:
    Yahoo's archived EPS trend, or another site's trends (FactSet's month
    and three months before), dated before the copy its address names."""
    if row["origin"] == ARCHIVE_TREND:
        return True
    if row["origin"] != OTHER_SITE:
        return False
    capture = Capture.from_link(row["source_url"])
    return capture is not None and row["as_of"] < day_of(capture)


def _placed(snapshots: pl.DataFrame, calendar: FiscalCalendar) -> list[dict[str, Any]]:
    """Every snapshot a period takes, one per listing, metric, period and
    day: the first origin, then the provider's date nearest the period's
    end, then the first stored. A trend point on a day a provider row of
    its provider date covers is left out, as the merge leaves it out: a
    restore merges a backup's rows beside those a fresh ingest wrote. An
    archived page's trend point is left out on a day an archived page's
    own row covers too."""
    reach = ahead(calendar)
    seen = _seen_whole(snapshots)
    copied = _seen_whole(snapshots, (PROVIDER, ARCHIVE))
    places: dict[tuple[str, date], Optional[tuple[int, int, date]]] = {}
    best: dict[tuple, tuple[tuple, dict[str, Any]]] = {}
    for r in snapshots.iter_rows(named=True):
        covering = {TREND: seen, ARCHIVE_TREND: copied}.get(r["origin"])
        if covering is not None and any(
            first <= r["as_of"] <= last for first, last in covering.get(_group(r), ())
        ):
            continue
        if r["period"] == LONG_TERM:
            fiscal_year = fiscal_quarter = end = None
            gap = 0
        else:
            key = (r["period"], r["period_end"])
            if key not in places:
                places[key] = place(reach, r["period"], r["period_end"])
            found = places[key]
            if found is None:
                continue
            fiscal_year, fiscal_quarter, end = found
            gap = abs((end - r["period_end"]).days)
        row = {
            **r,
            "fiscal_year": fiscal_year,
            "fiscal_quarter": fiscal_quarter,
            "calendar_end": end,
        }
        slot = (
            r["ticker_id"],
            r["source"],
            r["metric"],
            r["period"],
            fiscal_year,
            fiscal_quarter,
            r["as_of"],
        )
        rank = (ORIGIN_RANK.get(r["origin"], len(ORIGIN_RANK)), gap, r["id"])
        if slot not in best or rank < best[slot][0]:
            best[slot] = (rank, row)
    return [row for _, row in best.values()]


def _factors(
    rows: list[dict[str, Any]], splits: dict[int, list[SplitRow]]
) -> dict[int, Optional[Fraction]]:
    """Each per-share snapshot's factor onto today's share count, by the
    switch its own period's means show. A page's figure for an earlier day
    (:func:`is_recalled`) takes no part in finding the switch, and its
    factor is :func:`_recalled_factor`'s: None leaves it out."""
    series: dict[tuple, list[dict[str, Any]]] = defaultdict(list)
    for row in rows:
        if row["metric"] in PER_SHARE and splits.get(row["ticker_id"]):
            series[
                (
                    row["ticker_id"],
                    row["source"],
                    row["metric"],
                    row["period"],
                    row["fiscal_year"],
                    row["fiscal_quarter"],
                )
            ].append(row)
    found: dict[int, Optional[Fraction]] = {}
    # Each period's figures on today's count, every source's, for another
    # site's trend points across a split (:func:`_site_recalled_factor`).
    period_levels: dict[tuple, list[tuple[date, Decimal]]] = defaultdict(list)
    sites: list[tuple[tuple, dict[str, Any], list[Switch]]] = []
    for key, members in series.items():
        period = (key[0],) + key[2:]
        own = [m for m in members if not is_recalled(m)]
        switched = switches([Mean(m["as_of"], m["mean"]) for m in own], splits[key[0]])
        levels: list[tuple[date, Decimal]] = []
        for m in sorted(own, key=lambda m: m["as_of"]):
            factor = per_share_factor(m["as_of"], switched)
            found[m["id"]] = factor
            level = _times(m["mean"], factor)
            if level is not None:
                levels.append((m["as_of"], level))
        period_levels[period].extend(levels)
        for m in members:
            if not is_recalled(m):
                continue
            if m["origin"] == OTHER_SITE:
                sites.append((period, m, switched))
            else:
                found[m["id"]] = _recalled_factor(m, switched, levels)
    # A site's point whose day and copy stand on one count is placed first,
    # and is a level for those a split lies between.
    across = []
    for period, m, switched in sites:
        counts = _site_counts(m, switched)
        if len(counts) == 1:
            (factor,) = counts
            found[m["id"]] = factor
            level = _times(m["mean"], factor)
            if level is not None:
                period_levels[period].append((m["as_of"], level))
        else:
            across.append((period, m, counts))
    for period, m, counts in across:
        found[m["id"]] = _site_recalled_factor(m, counts, period_levels[period])
    return found


def _site_counts(row: dict[str, Any], switched: list[Switch]) -> list[Fraction]:
    """The counts another site's trend point may stand on: its copy's day's
    first, then its own day's where a split lies between them; none where
    the row names no copy."""
    capture = Capture.from_link(row["source_url"])
    if capture is None:
        return []
    found = [per_share_factor(day_of(capture), switched)]
    own = per_share_factor(row["as_of"], switched)
    return found if own == found[0] else found + [own]


def _site_recalled_factor(
    row: dict[str, Any], counts: list[Fraction], levels: list[tuple[date, Decimal]]
) -> Optional[Fraction]:
    """Another site's trend point across a split stands on the count of its
    copy or of its own day, whichever puts it nearest, on today's count,
    the period's figure nearest its day of any source (``levels``), the
    copy's on a tie. FactSet mostly restates a page's earlier figures onto
    the count of its day (Netflix's MarketWatch copies after its November
    2025 10-for-1 split recall August's 2026 EPS at 3.23, where the copies
    before it printed 32.3 for September), but not always at once
    (Walmart's Barron's page of 2024-02-27, the day after its 3-for-1
    split, prints the current 2.36 beside 7.06 a month before). With no
    such figure, or a count that tells nothing, it is left out (None)."""
    if not counts:
        return None
    if row["mean"] == 0:
        return counts[0]
    if not levels:
        return None
    # Two sources' figures of one day: the lower, so the order they load in
    # decides nothing.
    _, level = min(
        levels, key=lambda lv: (abs((lv[0] - row["as_of"]).days), lv[0], lv[1])
    )
    scored = []
    for rank, factor in enumerate(counts):
        mean = _times(row["mean"], factor)
        apart = None if mean is None else distance(mean, level)
        if apart is None:
            return None
        scored.append((apart, rank, factor))
    return min(scored)[2]


#: How far a page's EPS trend reaches back: a split this near a trend
#: point may have left it on either side's count (:func:`_recalled_factor`).
RECALL_REACH = timedelta(days=90)


def _recalled_factor(
    row: dict[str, Any], switched: list[Switch], levels: list[tuple[date, Decimal]]
) -> Optional[Fraction]:
    """An archived page's trend point stands on the share count of its own
    day, of the copy that printed it (whose address the row keeps), or of
    either side of a split within :data:`RECALL_REACH` of it. Yahoo's pages
    of June 2014, after Apple's 7-for-1 split, recall March's EPS at a
    seventh of what March's own pages printed; its pages of September 2020,
    after the 4-for-1 split, recall June's on June's count; Broadcom's page
    of July 27, 2024 recalls July 20, five days after its 10-for-1 split, on
    the count before it. Where those counts differ, the point is on the one
    that puts it nearest, on today's count, the period's other snapshot
    nearest its day (``levels``: each day and mean on today's count), its
    own day's on a tie. With no such snapshot, or a sign that tells
    nothing, it is left out (None). A zero is on every count."""
    on_own = per_share_factor(row["as_of"], switched)
    days = {row["as_of"]}
    capture = Capture.from_link(row["source_url"])
    if capture is not None:
        days.add(day_of(capture))
    for switch in switched:
        if abs(switch.day - row["as_of"]) <= RECALL_REACH:
            days.update((switch.day, switch.day - timedelta(days=1)))
    counts = {per_share_factor(day, switched) for day in days}
    if counts == {on_own} or row["mean"] == 0:
        return on_own
    if not levels:
        return None
    _, level = min(levels, key=lambda lv: (abs((lv[0] - row["as_of"]).days), lv[0]))
    scored = []
    for factor in counts:
        mean = _times(row["mean"], factor)
        apart = None if mean is None else distance(mean, level)
        if apart is None:
            return None
        scored.append((apart, factor != on_own, factor))
    return min(scored)[2]


#: A fiscal period of one listing: ticker, metric, period, year, quarter.
PeriodKey = tuple[int, str, str, Optional[int], Optional[int]]


def _covered(rows: list[dict[str, Any]]) -> dict[PeriodKey, list[tuple[date, date]]]:
    """Per listing and fiscal period, the days its stored rows stand, other
    sites' aside: a manual row is checked against the provider, and stands
    beside another site's figure of its day."""
    spans: dict[PeriodKey, list[tuple[date, date]]] = defaultdict(list)
    for r in rows:
        if r["origin"] == OTHER_SITE:
            continue
        key = (
            r["ticker_id"],
            r["metric"],
            r["period"],
            r["fiscal_year"],
            r["fiscal_quarter"],
        )
        spans[key].append((r["as_of"], r["seen_through"]))
    return spans


def _manual(
    data: CompanyData,
    reach: FiscalCalendar,
    covered: dict[PeriodKey, list[tuple[date, date]]],
    exdates: dict[int, list[Switch]],
) -> list[dict[str, Any]]:
    """The company's manual estimates as placed rows: each on the period
    its fiscal year and quarter name, its figures on today's share count
    by the splits after its day, its id negated. A row whose period a
    stored row covers on its day is the agent's check against the provider
    (docs/estimates.md, section 11) and is left out; a listing the
    company-ids file no longer lists, or a period the calendar does not
    reach, is too."""
    rows = data.table(MANUAL_ESTIMATES.name).filter(
        pl.col("company_id") == data.company_id
    )
    if rows.is_empty():
        return []
    tickers = {
        r["ticker"].upper(): r["id"]
        for r in data.table("tickers").iter_rows(named=True)
        if r["company_id"] == data.company_id
    }
    out = []
    for r in rows.iter_rows(named=True):
        ticker_id = tickers.get(r["ticker"].upper())
        if ticker_id is None:
            continue
        period: str = LONG_TERM
        end: Optional[date] = None
        if r["metric"] != EPS_GROWTH_LONG_TERM:
            quarter = r["fiscal_quarter"]
            period = YEAR if quarter == WHOLE_YEAR else QUARTER
            end = reach.period_end_of(
                r["fiscal_year"], 4 if quarter == WHOLE_YEAR else quarter
            )
            if end is None:
                continue
        key = (ticker_id, r["metric"], period, r["fiscal_year"], r["fiscal_quarter"])
        if any(first <= r["as_of"] <= last for first, last in covered.get(key, ())):
            continue
        factor = (
            per_share_factor(r["as_of"], exdates.get(ticker_id, []))
            if r["metric"] in PER_SHARE
            else Fraction(1)
        )
        out.append(
            {
                "id": -r["id"],
                "ticker_id": ticker_id,
                "source": r["source"],
                "origin": MANUAL,
                "metric": r["metric"],
                "period": period,
                "fiscal_year": r["fiscal_year"],
                "fiscal_quarter": r["fiscal_quarter"],
                "calendar_end": end,
                "period_end": None,
                "as_of": r["as_of"],
                "seen_through": r["as_of"],
                "mean": r["mean"],
                "low": r["low"],
                "high": r["high"],
                "analysts": r["analysts"],
                "year_ago": None,
                "currency": r["currency"],
                "source_url": r["source_url"],
                "quote": r["quote"],
                "factor": factor,
            }
        )
    return out


def _listed(snapshots: pl.DataFrame, series: pl.DataFrame) -> pl.DataFrame:
    """The snapshots dated on or after their listing's first trading day.

    A ticker can name another issuer before the listing: Visa listed on
    2008-03-19, and the archive's pages for V from 2003 to 2006 are
    Vivendi Universal's, on December years. A listing with no price series
    keeps every row, since nothing says when it began to trade.
    """
    first: dict[int, date] = {}
    for row in series.iter_rows(named=True):
        day = row["first_bar_date"]
        if day is not None and (
            row["ticker_id"] not in first or day < first[row["ticker_id"]]
        ):
            first[row["ticker_id"]] = day
    if not first or snapshots.is_empty():
        return snapshots
    bound = pl.col("ticker_id").replace_strict(
        first, default=None, return_dtype=pl.Date
    )
    return snapshots.filter(bound.is_null() | (pl.col("as_of") >= bound))


def _recalled_after_results(
    row: dict[str, Any],
    reported: dict[int, dict[Key, date]],
    filed: dict[Key, date],
) -> bool:
    """A page's figure for an earlier day (:func:`is_recalled`) dated on or
    after its period's results: Yahoo serves a period for a while after it
    reports, and its trend then is no consensus of the day. The live trend
    leaves such a point out by the response's actuals (``yahoo.parse``); a
    page's text prints no day a period was reported, so the placed
    period's is read here (:func:`reported_on`)."""
    if not is_recalled(row) or row["period"] == LONG_TERM:
        return False
    day = reported_on(
        (row["fiscal_year"], row["fiscal_quarter"]),
        reported.get(row["ticker_id"], {}),
        filed,
    )
    return day is not None and row["as_of"] >= day


def run_consensus_estimates(data: CompanyData) -> pl.DataFrame:
    """One row per stored snapshot a fiscal period takes (and each
    long-term rate), and per manual estimate no stored row covers, on
    today's share count. A snapshot dated before its listing traded is
    another issuer's and is left out (``_listed``)."""
    snapshots = _listed(data.table("estimate_snapshots"), data.table("price_series"))
    calendar = calendar_of(data.table("filings"))
    if calendar is None:
        return CONSENSUS_ESTIMATES.empty()
    reported = provider_reported(
        data.table("estimate_actuals"), ahead(calendar), data.table("estimate_reports")
    )
    filed = own_filing_days(data.table("filings"))
    rows = _placed(snapshots, calendar) if not snapshots.is_empty() else []
    rows = [r for r in rows if not _recalled_after_results(r, reported, filed)]
    tickers = data.table("tickers")
    splits = split_lists(
        data.table("price_actions"),
        data.table("stock_splits"),
        data.table("filings"),
        [r["ticker_id"] for r in rows]
        + tickers.filter(pl.col("company_id") == data.company_id)["id"].to_list(),
    )
    factors = _factors(rows, splits)
    rows = [r for r in rows if factors.get(r["id"], Fraction(1)) is not None]
    exdates = {
        t: [Switch(ex, new, old) for ex, new, old in found]
        for t, found in splits.items()
    }
    for row in _manual(data, ahead(calendar), _covered(rows), exdates):
        factors[row["id"]] = row.pop("factor")
        rows.append(row)
    if not rows:
        return CONSENSUS_ESTIMATES.empty()
    out = []
    for row in rows:
        factor = factors.get(row["id"]) or Fraction(1)
        key = (
            (row["fiscal_year"], row["fiscal_quarter"])
            if row["period"] != LONG_TERM
            else None
        )
        out.append(
            (
                data.company_id,
                row["ticker_id"],
                row["id"],
                row["source"],
                row["origin"],
                row["metric"],
                row["period"],
                row["fiscal_year"],
                row["fiscal_quarter"],
                row["calendar_end"],
                row["period_end"],
                row["as_of"],
                row["seen_through"],
                _times(row["mean"], factor),
                _times(row["low"], factor),
                _times(row["high"], factor),
                row["analysts"],
                _times(row["year_ago"], factor),
                row["currency"],
                float(factor),
                (
                    reported_on(key, reported.get(row["ticker_id"], {}), filed)
                    if key is not None
                    else None
                ),
                row["source_url"],
                row["quote"],
            )
        )
    return pl.DataFrame(out, schema=CONSENSUS_ESTIMATES.schema, orient="row").sort(
        "ticker_id",
        "metric",
        "period",
        "fiscal_year",
        "fiscal_quarter",
        "as_of",
        "snapshot_id",
        nulls_last=True,
    )


def _latest(rows: pl.DataFrame, group: list[str]) -> list[dict[str, Any]]:
    """Each group's row as last read: the latest ``as_of``, then the last
    stored."""
    if rows.is_empty():
        return []
    return list(
        rows.sort("as_of", "id")
        .group_by(group, maintain_order=True)
        .last()
        .iter_rows(named=True)
    )


def _reporting_currency(lines: pl.DataFrame) -> Optional[ReportingCurrency]:
    """The currency the company's statements report in (the published
    ``statement_lines``), or None where it has no statement lines."""
    if lines.is_empty():
        return None
    return reporting_currency(
        list(zip(lines.get_column("fiscal_year"), lines.get_column("unit")))
    )


def _company_eps(
    kpis: pl.DataFrame,
    reporting: Optional[ReportingCurrency] = None,
) -> dict[Key, dict[str, tuple[Decimal, Optional[str]]]]:
    """The company's own diluted EPS per fiscal quarter, GAAP and non-GAAP,
    each with its currency: the statements' for its year (the KPI tables
    print it in that currency, whatever the catalog's unit says), else, for
    a company with no statement lines, the unit's."""
    found: dict[Key, dict[str, tuple[Decimal, Optional[str]]]] = defaultdict(dict)
    rows = kpis.filter(
        pl.col("kpi").is_in([GAAP_KPI, ADJUSTED_KPI])
        & (pl.col("axis").is_null() | (pl.col("axis") == ""))
        & (pl.col("member").is_null() | (pl.col("member") == ""))
        & pl.col("fiscal_quarter").is_between(1, 4)
        & pl.col("value").is_not_null()
    )
    for r in rows.sort("id").iter_rows(named=True):
        key = (r["fiscal_year"], r["fiscal_quarter"])
        currency = (
            reporting.of(r["fiscal_year"])
            if reporting is not None
            else unit_currency(r["unit"])
        )
        found[key].setdefault(r["kpi"], (r["value"], currency))
    return found


def run_estimate_surprises(data: CompanyData) -> pl.DataFrame:
    """One row per listing and fiscal quarter the provider reports an EPS
    actual or a final consensus for (module docstring)."""
    calendar = calendar_of(data.table("filings"))
    if calendar is None:
        return ESTIMATE_SURPRISES.empty()
    splits = split_lists(
        data.table("price_actions"),
        data.table("stock_splits"),
        data.table("filings"),
        data.table("estimate_actuals")["ticker_id"].to_list()
        + data.table("estimate_reports")["ticker_id"].to_list(),
    )
    exdates = {
        t: [Switch(ex, new, old) for ex, new, old in rows] for t, rows in splits.items()
    }
    # The provider's record stands on its own split list, which can hold what
    # no filing shows (ASML's consolidations of 2007 and 2012, which it
    # applies) or miss what it has not applied yet: read on that list, then
    # put on today's count by ours.
    listed = provider_lists(data.table("price_actions"))
    listed_exdates = {
        t: [Switch(ex, new, old) for ex, new, old in rows] for t, rows in listed.items()
    }
    chosen: dict[tuple, dict[str, Any]] = {}
    for r in _latest(
        data.table("estimate_actuals").filter(pl.col("metric") == EPS),
        ["ticker_id", "source", "metric", "period_end"],
    ):
        placed = place(calendar, QUARTER, r["period_end"])
        if placed is not None:
            key = (r["ticker_id"], r["source"], r["metric"], placed[0], placed[1])
            chosen.setdefault(key, {**r, "origin": PROVIDER, "calendar_end": placed[2]})
    record: list[tuple[dict[str, Any], tuple[int, int, date]]] = []
    for r in _latest(
        data.table("estimate_reports").filter(pl.col("metric") == EPS),
        ["ticker_id", "source", "metric", "reported_on"],
    ):
        quarter = reported_quarter(calendar, r["reported_on"])
        if quarter is not None:
            record.append((r, quarter))
            key = (r["ticker_id"], r["source"], r["metric"], quarter[0], quarter[1])
            chosen.setdefault(
                key,
                {
                    **r,
                    "origin": HISTORY,
                    "record_origin": r["origin"],
                    "calendar_end": quarter[2],
                },
            )
    if not chosen:
        return ESTIMATE_SURPRISES.empty()
    company = _company_eps(
        data.table("quarterly_kpis"),
        _reporting_currency(data.table("statement_lines")),
    )

    def own_eps(
        quarter: Key,
        currency: Optional[str],
        printed_on: date,
        ticker_id: int,
        on: Optional[dict[int, list[Switch]]] = None,
    ) -> Company:
        """The company's EPS for a quarter on today's count, in the
        provider's currency: today's by our splits, or by the provider's
        list ``on``."""
        factor = per_share_factor(printed_on, (on or exdates).get(ticker_id, []))
        own = company.get(quarter, {})

        def on_today(kpi: str) -> Optional[Decimal]:
            value, own_currency = own.get(kpi, (None, None))
            if value is None or (
                currency and own_currency and own_currency != currency
            ):
                return None
            return _times(value, factor)

        return Company(on_today(GAAP_KPI), on_today(ADJUSTED_KPI), factor)

    record_rows: dict[tuple[int, str], list[RecordRow]] = defaultdict(list)
    for r, (fiscal_year, fiscal_quarter, _) in record:
        if r["origin"] == HISTORY:
            record_rows[(r["ticker_id"], r["source"])].append(
                RecordRow(
                    r["reported_on"],
                    r["estimate"],
                    r["actual"],
                    own_eps(
                        (fiscal_year, fiscal_quarter),
                        r["currency"],
                        r["reported_on"],
                        r["ticker_id"],
                        listed_exdates,
                    ),
                )
            )
    record_counts = {
        key: record_switches(rows, listed.get(key[0], []))
        for key, rows in record_rows.items()
    }
    out = []
    for (ticker_id, source, metric, fiscal_year, fiscal_quarter), r in chosen.items():
        if r.get("record_origin") == HISTORY:
            day = r["reported_on"]
            factor = (
                per_share_factor(day, record_counts.get((ticker_id, source), []))
                * per_share_factor(day, exdates.get(ticker_id, []))
                / per_share_factor(day, listed_exdates.get(ticker_id, []))
            )
        else:
            factor = per_share_factor(r["as_of"], exdates.get(ticker_id, []))
        estimate, actual = _times(r["estimate"], factor), _times(r["actual"], factor)
        surprise = None if estimate is None or actual is None else actual - estimate
        pct = (
            float(surprise / abs(estimate))
            if surprise is not None and estimate
            else None
        )
        printed_on = r["reported_on"] or r["calendar_end"]
        own = own_eps(
            (fiscal_year, fiscal_quarter), r["currency"], printed_on, ticker_id
        )
        gaap, adjusted, own_factor = own.gaap, own.adjusted, own.factor
        out.append(
            (
                data.company_id,
                ticker_id,
                source,
                r["origin"],
                metric,
                fiscal_year,
                fiscal_quarter,
                r["calendar_end"],
                r["reported_on"],
                estimate,
                actual,
                surprise,
                pct,
                r["currency"],
                float(factor),
                gaap,
                adjusted,
                basis(actual, Company(gaap, adjusted, own_factor)),
                r["as_of"],
            )
        )
    return pl.DataFrame(out, schema=ESTIMATE_SURPRISES.schema, orient="row").sort(
        "ticker_id", "source", "metric", "fiscal_year", "fiscal_quarter"
    )


def _snapshots(rows: pl.DataFrame) -> dict[int, list[Snapshot]]:
    """Per listing, its placed fiscal years' EPS and revenue and its
    long-term rates."""
    found: dict[int, list[Snapshot]] = defaultdict(list)
    wanted = rows.filter(
        ((pl.col("period") == YEAR) & pl.col("metric").is_in([EPS, REVENUE]))
        | (pl.col("metric") == EPS_GROWTH_LONG_TERM)
    )
    for r in wanted.iter_rows(named=True):
        found[r["ticker_id"]].append(
            Snapshot(
                metric=r["metric"],
                fiscal_year=r["fiscal_year"] if r["period"] == YEAR else None,
                as_of=r["as_of"],
                seen_through=r["seen_through"],
                mean=r["mean"],
                year_ago=r["year_ago"],
                currency=r["currency"],
                origin=r["origin"],
                snapshot_id=r["snapshot_id"],
                reported_on=r["reported_on"],
            )
        )
    return found


def run_forward_bases(data: CompanyData) -> pl.DataFrame:
    """Each listing's forward bases from each day they change, from its
    placed consensus (:func:`filings.market.estimates.forward.bases`)."""
    placed = data.table("consensus_estimates")
    calendar = calendar_of(data.table("filings"))
    if calendar is None or placed.is_empty():
        return FORWARD_BASES.empty()
    calendar = ahead(calendar)
    by_listing = _snapshots(placed)
    years = [
        r.fiscal_year for rows in by_listing.values() for r in rows if r.fiscal_year
    ]
    if not years:
        return FORWARD_BASES.empty()
    year_ends = {
        year: end
        for year in range(min(years) - 1, max(years) + 2)
        if (end := calendar.period_end_of(year, 4)) is not None
    }
    reported_by = provider_reported(
        data.table("estimate_actuals"), calendar, data.table("estimate_reports")
    )
    filed = own_filing_days(data.table("filings"))
    splits = split_lists(
        data.table("price_actions"),
        data.table("stock_splits"),
        data.table("filings"),
        by_listing,
    )
    currencies = {
        r["ticker_id"]: (r["currency"] or "USD").upper()
        for r in data.table("price_series").iter_rows(named=True)
    }
    out = []
    for ticker_id in sorted(by_listing):
        provider = reported_by.get(ticker_id, {})
        reported = {
            year: day
            for year in year_ends
            if (day := reported_on((year, WHOLE_YEAR), provider, filed)) is not None
        }
        for b in bases(
            by_listing[ticker_id],
            year_ends,
            reported,
            [Switch(ex, new, old) for ex, new, old in splits.get(ticker_id, [])],
            currencies.get(ticker_id, "USD"),
        ):
            out.append(
                {"company_id": data.company_id, "ticker_id": ticker_id, **vars(b)}
            )
    if not out:
        return FORWARD_BASES.empty()
    return pl.DataFrame(out, schema=FORWARD_BASES.schema).sort(
        "ticker_id", "effective_date"
    )


ESTIMATES = Pipeline(
    "estimates",
    (
        Stage(
            "consensus_estimates",
            CONSENSUS_ESTIMATES,
            (
                "estimate_snapshots",
                "estimate_actuals",
                "estimate_reports",
                "price_actions",
                "price_series",
                "filings",
                "tickers",
                "stock_splits",
            ),
            run_consensus_estimates,
        ),
        Stage(
            "estimate_surprises",
            ESTIMATE_SURPRISES,
            (
                "estimate_actuals",
                "estimate_reports",
                "price_actions",
                "filings",
                "quarterly_kpis",
                "statement_lines",
                "stock_splits",
            ),
            run_estimate_surprises,
        ),
        Stage(
            "forward_bases",
            FORWARD_BASES,
            (
                "consensus_estimates",
                "estimate_actuals",
                "estimate_reports",
                "price_actions",
                "price_series",
                "filings",
                "stock_splits",
            ),
            run_forward_bases,
        ),
    ),
    config=(MANUAL_ESTIMATES,),
    publishes=("consensus_estimates", "estimate_surprises", "forward_bases"),
    follows=("kpi", "splits"),
)
