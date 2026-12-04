"""Read the KPI layers for the API."""

from __future__ import annotations

from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ..pg_schemas import Reflected, qualified

_PERIOD_COLUMNS = (
    "kpi, label, category, unit, axis, member, value, period_end, fiscal_year, "
    "{quarter} source_type, source_url, source_quote, "
    # The company's definition, else the global one: how the KPI adds up
    # decides how a reader should see it (a flow as bars, a balance as a line).
    "(SELECT d.aggregation FROM config.kpi_definitions d WHERE d.kpi = k.kpi "
    "AND d.company_id IN (0, k.company_id) ORDER BY d.company_id DESC LIMIT 1"
    ") AS aggregation"
)
#: Each granularity's period column within the fiscal year.
_PERIOD_OF: dict[str, Optional[str]] = {
    "quarterly": "fiscal_quarter",
    "half_yearly": "fiscal_half",
    "yearly": None,
}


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
        include_anchors: bool = False,
    ) -> list[dict[str, Any]]:
        if granularity not in _PERIOD_OF:
            # The table name is formatted into the SQL, so only a known one.
            raise ValueError(f"granularity must be one of {sorted(_PERIOD_OF)}")
        table = qualified(f"{granularity}_kpis")
        period = _PERIOD_OF[granularity]
        quarter = f"{period}," if period else ""
        clauses = ["company_id = :company_id"]
        params: dict[str, Any] = {"company_id": company_id}
        if kpi:
            clauses.append("kpi = :kpi")
            params["kpi"] = kpi
        if not include_anchors:
            clauses.append("category <> 'anchor'")
        if fiscal_year_start is not None:
            clauses.append("fiscal_year >= :start")
            params["start"] = fiscal_year_start
        if fiscal_year_end is not None:
            clauses.append("fiscal_year <= :end")
            params["end"] = fiscal_year_end
        order = "kpi, axis, member, fiscal_year" + (f", {period}" if period else "")
        sql = (
            f"SELECT {_PERIOD_COLUMNS.format(quarter=quarter)} FROM {table} k "
            f"WHERE {' AND '.join(clauses)} ORDER BY {order}"
        )
        async with self.engine.connect() as conn:
            result = await conn.execute(text(sql), params)
            return [dict(r._mapping) for r in result]

    async def get_guidance(
        self, company_id: int, kpi: Optional[str] = None
    ) -> list[dict[str, Any]]:
        sql = (
            "SELECT kpi, label, unit, axis, member, fiscal_year, fiscal_quarter, "
            "issued_date, low, high, point, actual, is_latest, source, source_url, "
            "source_quote FROM derived.kpi_guidance WHERE company_id = :company_id"
        )
        params: dict[str, Any] = {"company_id": company_id}
        if kpi:
            sql += " AND kpi = :kpi"
            params["kpi"] = kpi
        sql += " ORDER BY kpi, fiscal_year, fiscal_quarter NULLS LAST, issued_date"
        async with self.engine.connect() as conn:
            result = await conn.execute(text(sql), params)
            return [dict(r._mapping) for r in result]
