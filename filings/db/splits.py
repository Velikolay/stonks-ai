"""Read the stock splits for the API."""

from __future__ import annotations

from datetime import date
from typing import Any, Collection, Mapping, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ..core.releases import QuarterPrint, by_day, prints_sql, release_of
from ..fiscal_periods import PERIODIC_FORMS, FilingPeriod, FiscalCalendar

#: A filed fiscal period: its year, quarter (4 for a year's report) and end.
Period = tuple[int, int, date]


def fiscal_place(
    day: date,
    periods: Sequence[Period],
    releases: Sequence[date],
    prints: Mapping[date, Collection[QuarterPrint]],
) -> Optional[tuple[int, int]]:
    """The first of ``periods`` (in order of their ends) whose figures came
    out after a split effective on ``day``: whose earnings release (among
    ``releases``, by :func:`filings.core.releases.release_of`) or, without
    one, whose end falls after it."""
    for n, (year, quarter, end) in enumerate(periods):
        last = periods[n + 1][2] if n + 1 < len(periods) else None
        out = release_of(end, year, quarter, releases, prints, last) or end
        if out > day:
            return year, quarter
    return None


class SplitsOperationsAsync:
    """``derived.stock_splits`` for one company."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def get_splits(self, company_id: int) -> list[dict[str, Any]]:
        """The company's stock splits from every source (``derived.stock_splits``,
        applied), each in the first fiscal period whose figures came out
        after it (:func:`fiscal_place`): the earnings release decides, as
        it dates the price charts' markers and the ratios. Netflix's July
        14, 2015 split is Q2's, which the next day's letter printed on the
        new share count."""
        params = {"company_id": company_id}
        async with self.engine.connect() as conn:
            splits = [
                dict(r._mapping)
                for r in await conn.execute(
                    text(
                        "SELECT effective_date, new_shares, old_shares, source_url, "
                        "quote FROM derived.stock_splits WHERE company_id = "
                        ":company_id AND is_applied ORDER BY effective_date"
                    ),
                    params,
                )
            ]
            filings = (
                await conn.execute(
                    text(
                        "SELECT id, form_type, fiscal_period_end, fiscal_year, "
                        "fiscal_quarter FROM core.filings WHERE company_id = "
                        ":company_id AND NOT is_shell AND form_type = ANY(:forms)"
                    ),
                    {**params, "forms": list(PERIODIC_FORMS)},
                )
            ).all()
            releases = [
                r.published_date
                for r in await conn.execute(
                    text(
                        "SELECT DISTINCT published_date FROM docs.source_documents "
                        "WHERE company_id = :company_id AND source = 'edgar' "
                        "AND (form_type LIKE '8-K%' OR form_type LIKE '6-K%') "
                        "ORDER BY 1"
                    ),
                    params,
                )
            ]
            prints = by_day(
                [
                    tuple(r)
                    for r in await conn.execute(text(prints_sql(":company_id")), params)
                ]
            )
        periods = sorted(
            {
                (f.fiscal_year, f.fiscal_quarter or 4, f.fiscal_period_end)
                for f in filings
                if f.form_type in ("10-Q", "10-K", "20-F")
                and f.fiscal_year is not None
                and f.fiscal_period_end is not None
            },
            key=lambda p: (p[2], p[0], p[1]),
        )
        # Before the first filing the calendar extrapolates: the first quarter
        # ending on or after the split (Netflix's February 2004 split is Q1).
        first = min((f.fiscal_period_end for f in filings), default=None)
        calendar = FiscalCalendar.of(FilingPeriod(*f) for f in filings)
        for split in splits:
            day = split["effective_date"]
            split["fiscal_year"], split["fiscal_quarter"] = fiscal_place(
                day, periods, releases, prints
            ) or (None, None)
            if calendar is None or first is None or day >= first:
                continue
            ends = [
                (end, year, quarter)
                for year in range(day.year - 1, day.year + 3)
                for quarter in range(1, 5)
                if (end := calendar.period_end_of(year, quarter)) and end >= day
            ]
            if ends:
                _, split["fiscal_year"], split["fiscal_quarter"] = min(ends)
        return splits
