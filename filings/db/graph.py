"""Read one company's entity graph for the API: ``derived.graph_nodes``,
``derived.graph_names``, ``derived.graph_edges`` and the evidence of its
relations, ``derived.graph_edge_evidence`` (filings/graph/)."""

from __future__ import annotations

from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

_NODE_COLUMNS = (
    "id, company_id, kind, name, axis, member, metric, unit, category, "
    "is_reporting_segment, sic, sic_description, first_year, last_year, source, ref"
)
_EDGE_COLUMNS = (
    "id, company_id, subject_id, predicate, object_id, first_year, last_year, "
    "source, basis"
)


class GraphOperationsAsync:
    """The graph tables for one company."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def get_graph(
        self, company_id: int, incoming: bool = False
    ) -> dict[str, list[dict[str, Any]]]:
        """The company's nodes, their names, its edges and their evidence,
        each in a stable order (nodes by kind and name, names by source
        rank as stored, edges by predicate). Its edges may point at another
        onboarded company's own node, which comes with them; with
        ``incoming``, so do other companies' edges that point at one of its
        nodes, with their subjects and evidence."""
        params = {"company_id": company_id}
        out: dict[str, list[dict[str, Any]]] = {}
        async with self.engine.connect() as conn:

            async def fetch(sql: str, **extra: Any) -> list[dict[str, Any]]:
                rows = await conn.execute(text(sql), {**params, **extra})
                return [dict(r._mapping) for r in rows]

            out["nodes"] = await fetch(
                f"SELECT {_NODE_COLUMNS} FROM derived.graph_nodes "
                "WHERE company_id = :company_id ORDER BY kind, lower(name), id"
            )
            out["names"] = await fetch(
                "SELECT company_id, node_id, name, source, valid_from, valid_to FROM "
                "derived.graph_names WHERE company_id = :company_id "
                "ORDER BY node_id, valid_from NULLS FIRST, lower(name)"
            )
            out["edges"] = await fetch(
                f"SELECT {_EDGE_COLUMNS} FROM derived.graph_edges "
                "WHERE company_id = :company_id ORDER BY predicate, subject_id, object_id"
            )
            if incoming:
                out["edges"] += await fetch(
                    f"SELECT {_EDGE_COLUMNS} FROM derived.graph_edges e "
                    "WHERE e.company_id <> :company_id AND e.object_id IN "
                    "(SELECT id FROM derived.graph_nodes WHERE company_id = :company_id "
                    "AND kind = 'company') ORDER BY company_id, predicate, subject_id"
                )
            own = {n["id"] for n in out["nodes"]}
            # Another company's node an edge names: its company node, or the
            # subject of an incoming edge (a company or one of its segments).
            wanted = sorted(
                {
                    (e["company_id"] if e["company_id"] != company_id else None, node)
                    for e in out["edges"]
                    for node in (e["subject_id"], e["object_id"])
                    if node not in own
                },
                key=lambda k: (k[0] or 0, k[1]),
            )
            ids = [node for _, node in wanted]
            out["linked_nodes"] = (
                await fetch(
                    f"SELECT {_NODE_COLUMNS} FROM derived.graph_nodes "
                    "WHERE id = ANY(:ids) AND company_id <> :company_id "
                    "AND (kind = 'company' OR company_id = ANY(:owners)) "
                    "ORDER BY company_id, kind, lower(name), id",
                    ids=ids,
                    owners=sorted({e["company_id"] for e in out["edges"]}),
                )
                if ids
                else []
            )
            edge_ids = [e["id"] for e in out["edges"]]
            out["evidence"] = (
                await fetch(
                    "SELECT company_id, edge_id, mention_key, source_url, document_type, "
                    "published_date, fiscal_year, quote, method "
                    "FROM derived.graph_edge_evidence WHERE edge_id = ANY(:ids) "
                    "ORDER BY edge_id, published_date, mention_key",
                    ids=edge_ids,
                )
                if edge_ids
                else []
            )
        return out
