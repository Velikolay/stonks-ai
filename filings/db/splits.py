"""Read the stock splits for the API."""

from __future__ import annotations

from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ..fiscal_periods import PERIODIC_FORMS, FilingPeriod, FiscalCalendar


class SplitsOperationsAsync:
    """``derived.stock_splits`` for one company."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def get_splits(self, company_id: int) -> list[dict[str, Any]]:
        """The company's stock splits from every source (``derived.stock_splits``,
        applied), each in the first fiscal period whose
        figures came out after it: the first quarter or year whose earnings
        release (the first EDGAR 8-K within 100 days of its end, as the
        document ingest dates releases) or, without one, whose end falls on
        or after the split. Netflix's July 14, 2015 split is Q2's, which the
        next day's letter printed on the new share count."""
        sql = (
            "SELECT s.effective_date, s.new_shares, s.old_shares, s.source_url, "
            "s.quote, p.fiscal_year, p.fiscal_quarter "
            "FROM derived.stock_splits s LEFT JOIN LATERAL ("
            "SELECT f.fiscal_year, coalesce(f.fiscal_quarter, 4) AS fiscal_quarter "
            "FROM (SELECT DISTINCT fiscal_year, fiscal_quarter, fiscal_period_end "
            "FROM core.filings WHERE company_id = s.company_id "
            "AND form_type IN ('10-Q', '10-K', '20-F') AND NOT is_shell) f "
            "LEFT JOIN LATERAL (SELECT min(d.published_date) AS released "
            "FROM docs.source_documents d WHERE d.company_id = s.company_id "
            "AND d.source = 'edgar' AND d.form_type LIKE '8-K%%' "
            "AND d.published_date > f.fiscal_period_end "
            "AND d.published_date <= f.fiscal_period_end + 100) r ON true "
            "WHERE coalesce(r.released, f.fiscal_period_end) > s.effective_date "
            "ORDER BY f.fiscal_period_end LIMIT 1) p ON true "
            "WHERE s.company_id = :company_id AND s.is_applied "
            "ORDER BY s.effective_date"
        )
        async with self.engine.connect() as conn:
            splits = [
                dict(r._mapping)
                for r in await conn.execute(text(sql), {"company_id": company_id})
            ]
            filings = (
                await conn.execute(
                    text(
                        "SELECT id, form_type, fiscal_period_end, fiscal_year, "
                        "fiscal_quarter FROM core.filings WHERE company_id = "
                        ":company_id AND NOT is_shell AND form_type = ANY(:forms)"
                    ),
                    {"company_id": company_id, "forms": list(PERIODIC_FORMS)},
                )
            ).all()
        # Before the first filing the calendar extrapolates: the first quarter
        # ending on or after the split (Netflix's February 2004 split is Q1).
        first = min((f.fiscal_period_end for f in filings), default=None)
        calendar = FiscalCalendar.of(FilingPeriod(*f) for f in filings)
        for split in splits:
            if calendar is None or first is None or split["effective_date"] >= first:
                continue
            day = split["effective_date"]
            ends = [
                (end, year, quarter)
                for year in range(day.year - 1, day.year + 3)
                for quarter in range(1, 5)
                if (end := calendar.period_end_of(year, quarter)) and end >= day
            ]
            if ends:
                _, split["fiscal_year"], split["fiscal_quarter"] = min(ends)
        return splits
