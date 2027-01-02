"""The Postgres schema each table lives in, by layer.

- ``core``: reference data both pipelines share (companies, filings, rates).
- ``raw``: facts as read from the sources, never edited: XBRL facts, the
  figures the model read from prose, daily prices as traded, and analyst
  consensus as it stood each day.
- ``docs``: raw documents and the cells of their tables.
- ``config``: what ``make overrides-load`` replaces from ``migrations/data``.
- ``derived``: everything ``make refresh`` rebuilds.
- ``review``: what a person decided or reported: decisions on prose facts
  and data issues. Nothing rebuilds it; ``make review-backup`` dumps it.

``public`` keeps ``alembic_version`` and the extensions. Code names a table
through :func:`qualified`, so a bare name left behind fails instead of
resolving through a search path.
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
        "registrants",
        "registrant_names",
        "entity_identifiers",
    ),
    "raw": (
        "financial_facts",
        "financial_fact_dimensions",
        "kpi_prose_facts",
        "relationship_mentions",
        "entity_link_proposals",
        "price_series",
        "price_bars",
        "price_actions",
        "estimate_series",
        "estimate_snapshots",
        "estimate_actuals",
        "estimate_reports",
        "estimate_payloads",
    ),
    "docs": ("source_documents", "document_cells", "document_split_mentions"),
    "config": (
        "concept_normalization_overrides",
        "dimension_normalization_overrides",
        "dimension_breakdown_overrides",
        "financial_facts_overrides",
        "financial_rewrites",
        "kpi_definitions",
        "kpi_mappings",
        "kpi_manual_facts",
        "stock_split_overrides",
        "ratio_input_sources",
        "manual_estimates",
        "entities",
        "entity_aliases",
        "activities",
        "override_loads",
    ),
    "derived": (
        "financial_facts_overridden",
        "concept_normalization",
        "hierarchy_normalization",
        "dimension_normalization",
        "financial_facts_normalized",
        "dimension_breakdowns",
        "filing_splits",
        "quarterly_financials",
        "yearly_financials",
        "kpi_facts_normalized",
        "quarterly_kpis",
        "half_yearly_kpis",
        "yearly_kpis",
        "kpi_guidance",
        "document_splits",
        "stock_splits",
        "price_adjustments",
        "period_prices",
        "consensus_estimates",
        "estimate_surprises",
        "forward_bases",
        "ratio_inputs",
        "period_ratios",
        "valuation_bases",
        "graph_mentions",
        "graph_nodes",
        "graph_names",
        "graph_edges",
        "graph_edge_evidence",
    ),
    "review": (
        "kpi_fact_decisions",
        "data_issues",
        "relationship_decisions",
        "entity_link_decisions",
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
    ``schema.table``; callers look tables up by their bare name. A table the
    database does not have is left out.
    """
    from sqlalchemy import inspect

    wanted = set(only) if only is not None else set(SCHEMA_OF)
    inspector = inspect(sync_conn)
    for schema, tables in SCHEMAS.items():
        names = [t for t in tables if t in wanted]
        if not names:
            continue
        # A table a newer migration added may be missing from a database
        # migrated before it; reflecting it would fail the whole call, and
        # the app with it. Callers that need it look it up and say so.
        present = set(inspector.get_table_names(schema=schema))
        names = [t for t in names if t in present]
        if names:
            metadata.reflect(bind=sync_conn, schema=schema, only=names)
    return {t.name: t for t in metadata.tables.values() if t.name in wanted}
