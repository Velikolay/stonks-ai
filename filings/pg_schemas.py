"""The Postgres schema each table lives in, by layer.

- ``core``: reference data both pipelines share (companies, filings, rates).
- ``sec``: raw XBRL facts, never edited.
- ``docs``: raw documents and the cells of their tables.
- ``config``: what ``make overrides-load`` replaces from ``migrations/data``.
- ``derived``: everything ``make refresh`` rebuilds.

``public`` keeps ``alembic_version``, the RAG ``documents`` table and the
extensions. Code names a table through :func:`qualified`, so a bare name left
behind fails instead of resolving through a search path.
"""

from __future__ import annotations

from typing import Any, Iterable, Optional

SCHEMAS: dict[str, tuple[str, ...]] = {
    "core": (
        "companies",
        "tickers",
        "filing_entities",
        "filings",
        "usd_exchange_rates",
    ),
    "sec": ("financial_facts", "financial_fact_dimensions"),
    "docs": ("source_documents", "document_facts"),
    "config": (
        "concept_normalization_overrides",
        "dimension_normalization_overrides",
        "dimension_breakdown_overrides",
        "financial_facts_overrides",
        "financial_rewrites",
        "kpi_definitions",
        "kpi_mappings",
        "kpi_extracted_facts",
    ),
    "derived": (
        "financial_facts_overridden",
        "concept_normalization",
        "hierarchy_normalization",
        "dimension_normalization",
        "financial_facts_normalized",
        "dimension_breakdowns",
        "quarterly_financials",
        "yearly_financials",
        "kpi_facts_normalized",
        "quarterly_kpis",
        "half_yearly_kpis",
        "yearly_kpis",
        "kpi_guidance",
    ),
}

SCHEMA_OF: dict[str, str] = {
    table: schema for schema, tables in SCHEMAS.items() for table in tables
}


def schema_of(table: str) -> str:
    """The schema a pipeline table lives in."""
    return SCHEMA_OF[table]


def qualified(table: str) -> str:
    """``schema.table`` for a pipeline table."""
    return f"{SCHEMA_OF[table]}.{table}"


class Reflected:
    """Reflected pipeline tables, looked up by bare name as ``tables["companies"]``."""

    def __init__(self, tables: dict[str, Any]) -> None:
        self.tables = tables


def reflect(
    sync_conn: Any, metadata: Any, only: Optional[Iterable[str]] = None
) -> dict[str, Any]:
    """Reflect the pipeline tables into ``metadata``; return them by bare name.

    SQLAlchemy reflects one schema at a time and keys tables as
    ``schema.table``; callers look tables up by their bare name.
    """
    wanted = set(only) if only is not None else set(SCHEMA_OF)
    for schema, tables in SCHEMAS.items():
        names = [t for t in tables if t in wanted]
        if names:
            metadata.reflect(bind=sync_conn, schema=schema, only=names)
    return {t.name: t for t in metadata.tables.values() if t.name in wanted}
