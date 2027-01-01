"""Review of the relationship mentions the graph's readers proposed: list
them with their status, and accept, reject or reopen them
(``raw.relationship_mentions``, ``review.relationship_decisions``, through
:mod:`filings.graph.mentions_store`)."""

from __future__ import annotations

from typing import Any, Optional

from sqlalchemy.ext.asyncio import AsyncEngine

from ..graph import mentions_store


class RelationshipReviewOperationsAsync:
    """One company's mentions and their decisions."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def mentions(
        self,
        company_id: int,
        status: Optional[str] = None,
        predicate: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        """The company's mentions, oldest first; with ``status``, only those."""
        async with self.engine.connect() as conn:
            raw = await conn.get_raw_connection()
            rows = await mentions_store.load(
                raw.driver_connection, [company_id], predicate
            )
        return [r for r in rows if status is None or r["status"] == status]

    async def decide(
        self,
        company_id: int,
        ids: list[int],
        status: str,
        decided_by: str = "reader",
        reason: str = "",
    ) -> int:
        """Accept, reject or reopen the company's mentions with these ids;
        the count decided."""
        async with self.engine.begin() as conn:
            raw = await conn.get_raw_connection()
            return await mentions_store.decide(
                raw.driver_connection,
                ids,
                status,
                decided_by,
                reason,
                company_id=company_id,
            )
