"""Read the period ratios and the inputs they are computed from, for the API."""

from __future__ import annotations

from typing import Any, Optional, Sequence

from sqlalchemy import bindparam, text
from sqlalchemy.ext.asyncio import AsyncEngine

from ..pg_schemas import qualified

PERIOD_RATIOS = qualified("period_ratios")
RATIO_INPUTS = qualified("ratio_inputs")


def _years(
    clauses: list[str],
    params: dict[str, Any],
    start: Optional[int],
    end: Optional[int],
) -> None:
    if start is not None:
        clauses.append("fiscal_year >= :start")
        params["start"] = start
    if end is not None:
        clauses.append("fiscal_year <= :end")
        params["end"] = end


class RatiosOperationsAsync:
    """``period_ratios`` and ``ratio_inputs`` for one company."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def get_period_ratios(
        self,
        company_id: int,
        granularity: str,
        ratios: Sequence[str],
        fiscal_year_start: Optional[int] = None,
        fiscal_year_end: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        """The company's rows of these ratios at one granularity, by ratio
        and period."""
        clauses = [
            "company_id = :company_id",
            "granularity = :granularity",
            "ratio IN :ratios",
        ]
        params: dict[str, Any] = {
            "company_id": company_id,
            "granularity": granularity,
            "ratios": list(ratios),
        }
        _years(clauses, params, fiscal_year_start, fiscal_year_end)
        sql = text(
            "SELECT ratio, fiscal_year, fiscal_quarter, period_end, value, "
            "original_value, numerator, denominator, original_numerator, "
            "original_denominator, currency, approximate "
            f"FROM {PERIOD_RATIOS} WHERE {' AND '.join(clauses)} "
            "ORDER BY ratio, fiscal_year, fiscal_quarter"
        ).bindparams(bindparam("ratios", expanding=True))
        async with self.engine.connect() as conn:
            result = await conn.execute(sql, params)
            return [dict(r._mapping) for r in result]

    async def get_inputs(
        self,
        company_id: int,
        inputs: Sequence[str],
        fiscal_year_start: Optional[int] = None,
        fiscal_year_end: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        """The company's rows of these inputs, every granularity: what a
        ratio's components are read from."""
        clauses = ["company_id = :company_id", "input IN :inputs"]
        params: dict[str, Any] = {"company_id": company_id, "inputs": list(inputs)}
        _years(clauses, params, fiscal_year_start, fiscal_year_end)
        sql = text(
            "SELECT input, granularity, fiscal_year, fiscal_quarter, period_end, "
            "value, original_value, currency, source, original_source, "
            "source_url, source_quote, approximate "
            f"FROM {RATIO_INPUTS} WHERE {' AND '.join(clauses)}"
        ).bindparams(bindparam("inputs", expanding=True))
        async with self.engine.connect() as conn:
            result = await conn.execute(sql, params)
            return [dict(r._mapping) for r in result]
