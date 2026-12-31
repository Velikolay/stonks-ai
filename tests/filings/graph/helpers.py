"""Frames for the graph tests, every column the stages read."""

from __future__ import annotations

from datetime import date
from typing import Any, Iterable, Optional

import polars as pl

from filings.core.schemas import TABLES
from filings.refresh.published import (
    MEMBER_RENAMES,
    REVENUE_BREAKDOWNS,
    SEGMENT_MEMBERS,
)

COMPANY = 9


def frame(schema: pl.Schema, rows: Iterable[dict[str, Any]]) -> pl.DataFrame:
    """``rows`` on ``schema``, columns they leave out null."""
    rows = [{c: r.get(c) for c in schema.names()} for r in rows]
    return pl.DataFrame(rows, schema=schema)


def table(name: str, rows: Iterable[dict[str, Any]] = ()) -> pl.DataFrame:
    return frame(TABLES[name].schema, rows)


def segment_member(
    axis: str,
    member: str,
    revenue_rows: int = 5,
    years: tuple[Optional[int], Optional[int]] = (2020, 2024),
    operating_income: bool = False,
    segment_measure: bool = False,
    line_years: Optional[tuple[Optional[int], Optional[int]]] = None,
) -> dict[str, Any]:
    """A member of ``segment_members``; ``line_years``, the years any line
    is reported on it, are its revenue's unless given."""
    line_years = line_years or years
    return dict(
        axis=axis,
        member=member,
        revenue_rows=revenue_rows,
        first_revenue_year=years[0],
        last_revenue_year=years[1],
        first_year=line_years[0],
        last_year=line_years[1],
        has_operating_income=operating_income,
        reports_segment_measure=segment_measure,
    )


def segment_members(*rows: dict[str, Any]) -> pl.DataFrame:
    return frame(SEGMENT_MEMBERS, rows)


def breakdown(
    axis: str, parent: str, members: list[str], years: tuple[int, int] = (2020, 2024)
) -> dict[str, Any]:
    return dict(
        axis=axis,
        parent_member=parent,
        members=members,
        first_year=years[0],
        last_year=years[1],
        source="inferred",
    )


def breakdowns(*rows: dict[str, Any]) -> pl.DataFrame:
    return frame(REVENUE_BREAKDOWNS, rows)


def renames(*rows: tuple[str, str, str]) -> pl.DataFrame:
    """``(axis, filed_label, member)`` rows of ``member_renames``."""
    return frame(
        MEMBER_RENAMES,
        (dict(axis=a, filed_label=f, member=m) for a, f, m in rows),
    )


def kpi_row(
    kpi: str,
    year: int,
    axis: str = "",
    member: str = "",
    label: Optional[str] = None,
    category: str = "operating",
    unit: str = "usd",
) -> dict[str, Any]:
    return dict(
        company_id=COMPANY,
        kpi=kpi,
        label=label or kpi.replace("_", " ").title(),
        category=category,
        unit=unit,
        axis=axis or None,
        member=member or None,
        fiscal_year=year,
        period_end=date(year, 12, 31),
    )


def company_tables(
    filings: Iterable[dict[str, Any]] = (),
    entities: Iterable[dict[str, Any]] = (),
    name: str = "Example Corp",
) -> dict[str, pl.DataFrame]:
    return dict(
        companies=table("companies", [dict(id=COMPANY, name=name)]),
        filings=table("filings", filings),
        filing_entities=table("filing_entities", entities),
    )
