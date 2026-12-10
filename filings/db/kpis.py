"""Read the KPI layers for the API."""

from __future__ import annotations

from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ..fiscal_periods import FilingPeriod, FiscalCalendar
from ..kpis import facts_store
from ..pg_schemas import Reflected, qualified
from ..refresh.stages.kpis.calendar import PERIODIC_FORMS

#: The value from the period table, what the KPI is from the catalog.
_PERIOD_COLUMNS = (
    "k.kpi, k.axis, k.member, k.value, k.period_end, k.fiscal_year, {quarter} "
    "k.source, k.source_type, k.source_url, k.source_quote, "
    "d.label, d.category, d.unit, d.aggregation, d.kpi_group, d.display_order"
)
#: Each granularity's period column within the fiscal year.
_PERIOD_OF: dict[str, Optional[str]] = {
    "quarterly": "fiscal_quarter",
    "half_yearly": "fiscal_half",
    "yearly": None,
}


#: The KPI's catalog row, the company's own over the global one: how it adds
#: up (a flow as bars, a balance as a line), and where a reader finds it:
#: an anchor or a KPI the statement tables supply is a GAAP result, any other
#: KPI is in its category.
_DEFINITION = (
    "LEFT JOIN LATERAL (SELECT kd.label, kd.unit, kd.category, kd.aggregation, "
    "CASE WHEN kd.statement IS NOT NULL OR kd.category = 'anchor' "
    "THEN 'gaap_results' ELSE kd.category END "
    "AS kpi_group, kd.display_order "
    "FROM config.kpi_definitions kd WHERE kd.kpi = {a}.kpi "
    "AND kd.company_id IN (0, {a}.company_id) "
    "ORDER BY kd.company_id DESC LIMIT 1) d ON true "
)


class KpisOperationsAsync:
    """``quarterly_kpis``, ``yearly_kpis`` and ``kpi_guidance`` for one company."""

    def __init__(self, engine: AsyncEngine, metadata: Reflected):
        self.engine = engine
        self.metadata = metadata

    async def get_kpis(
        self,
        company_id: int,
        granularity: str,
        kpi: Optional[str] = None,
        fiscal_year_start: Optional[int] = None,
        fiscal_year_end: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        if granularity not in _PERIOD_OF:
            # The table name is formatted into the SQL, so only a known one.
            raise ValueError(f"granularity must be one of {sorted(_PERIOD_OF)}")
        table = qualified(f"{granularity}_kpis")
        period = _PERIOD_OF[granularity]
        quarter = f"k.{period}," if period else ""
        clauses = ["k.company_id = :company_id"]
        params: dict[str, Any] = {"company_id": company_id}
        if kpi:
            clauses.append("k.kpi = :kpi")
            params["kpi"] = kpi
        if fiscal_year_start is not None:
            clauses.append("k.fiscal_year >= :start")
            params["start"] = fiscal_year_start
        if fiscal_year_end is not None:
            clauses.append("k.fiscal_year <= :end")
            params["end"] = fiscal_year_end
        order = "k.kpi, k.axis, k.member, k.fiscal_year" + (
            f", k.{period}" if period else ""
        )
        sql = (
            f"SELECT {_PERIOD_COLUMNS.format(quarter=quarter)} FROM {table} k "
            f"{_DEFINITION.format(a='k')}"
            f"WHERE {' AND '.join(clauses)} ORDER BY {order}"
        )
        async with self.engine.connect() as conn:
            result = await conn.execute(text(sql), params)
            return [dict(r._mapping) for r in result]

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

    async def get_guidance(
        self, company_id: int, kpi: Optional[str] = None
    ) -> list[dict[str, Any]]:
        sql = (
            "SELECT g.kpi, g.label, g.unit, g.axis, g.member, g.fiscal_year, "
            "g.fiscal_quarter, g.issued_date, g.low, g.high, g.point, g.actual, "
            "g.is_latest, g.source, g.source_url, g.source_quote, "
            "d.category, d.aggregation, d.kpi_group, d.display_order "
            "FROM derived.kpi_guidance g "
            f"{_DEFINITION.format(a='g')}"
            "WHERE g.company_id = :company_id"
        )
        params: dict[str, Any] = {"company_id": company_id}
        if kpi:
            sql += " AND g.kpi = :kpi"
            params["kpi"] = kpi
        sql += (
            " ORDER BY g.kpi, g.fiscal_year, g.fiscal_quarter NULLS LAST, g.issued_date"
        )
        async with self.engine.connect() as conn:
            result = await conn.execute(text(sql), params)
            return [dict(r._mapping) for r in result]


class KpiReviewOperationsAsync:
    """Prose facts as a reviewer reads and decides them."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def facts(
        self,
        company_id: int,
        status: Optional[str] = None,
        kind: Optional[str] = None,
        kpi: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        """The company's prose facts with their status and the type of the
        document each was read from, newest period first. A fact with no
        decision is ``proposed``."""
        clauses = ["f.company_id = :company_id"]
        params: dict[str, Any] = {"company_id": company_id}
        if status:
            clauses.append("COALESCE(r.status, 'proposed') = :status")
            params["status"] = status
        for column, value in (("kind", kind), ("kpi", kpi)):
            if value:
                clauses.append(f"f.{column} = :{column}")
                params[column] = value
        sql = (
            "SELECT f.id, f.fact_key, f.kpi, f.axis, f.member, f.kind, "
            "f.fiscal_year, f.fiscal_quarter, f.period_months, f.value, f.low, "
            "f.high, f.issued_date, f.source_url, f.quote, f.method, "
            "COALESCE(r.status, 'proposed') AS status, r.decided_by, r.reason, "
            "r.decided_at, "
            "(SELECT s.document_type FROM docs.source_documents s "
            " WHERE s.company_id = f.company_id AND s.url = f.source_url LIMIT 1)"
            " AS document_type, d.label, d.unit, d.category, d.aggregation, "
            "d.kpi_group, d.display_order "
            f"FROM {facts_store.FACTS} f "
            f"LEFT JOIN {facts_store.DECISIONS} r ON r.fact_key = f.fact_key "
            f"{_DEFINITION.format(a='f')}"
            f"WHERE {' AND '.join(clauses)} "
            "ORDER BY f.fiscal_year DESC, f.fiscal_quarter DESC NULLS LAST, f.kpi, f.id"
        )
        async with self.engine.connect() as conn:
            result = await conn.execute(text(sql), params)
            return [dict(r._mapping) for r in result]

    async def decide(
        self,
        company_id: int,
        ids: list[int],
        status: str,
        decided_by: str = "reader",
        reason: str = "",
    ) -> int:
        """Accept, reject or reopen the company's facts with these ids; the
        count decided."""
        async with self.engine.begin() as conn:
            raw = await conn.get_raw_connection()
            return await facts_store.decide(
                raw.driver_connection,  # type: ignore[arg-type]
                ids,
                status,
                decided_by,
                reason,
                company_id=company_id,
            )
