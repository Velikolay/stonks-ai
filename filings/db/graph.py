"""Read one company's entity graph for the API: ``derived.graph_nodes``,
``derived.graph_names`` and ``derived.graph_edges`` (filings/graph/)."""

from __future__ import annotations

from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine


class GraphOperationsAsync:
    """The graph tables for one company."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def get_graph(self, company_id: int) -> dict[str, list[dict[str, Any]]]:
        """The company's nodes, their names and its edges, each in a
        stable order (nodes by kind and name, names by source rank as
        stored, edges by predicate)."""
        params = {"company_id": company_id}
        queries = {
            "nodes": (
                "SELECT id, kind, name, axis, member, metric, unit, category, "
                "is_reporting_segment, sic, sic_description, first_year, last_year, "
                "source FROM derived.graph_nodes WHERE company_id = :company_id "
                "ORDER BY kind, lower(name), id"
            ),
            "names": (
                "SELECT node_id, name, source, valid_from, valid_to FROM "
                "derived.graph_names WHERE company_id = :company_id "
                "ORDER BY node_id, valid_from NULLS FIRST, lower(name)"
            ),
            "edges": (
                "SELECT id, subject_id, predicate, object_id, first_year, last_year, "
                "source, basis FROM derived.graph_edges WHERE company_id = :company_id "
                "ORDER BY predicate, subject_id, object_id"
            ),
        }
        out: dict[str, list[dict[str, Any]]] = {}
        async with self.engine.connect() as conn:
            for key, sql in queries.items():
                rows = await conn.execute(text(sql), params)
                out[key] = [dict(r._mapping) for r in rows]
        return out
