"""Review of the entity linker's proposals: list them with their status,
and accept, reject or reopen them (``raw.entity_link_proposals``,
``review.entity_link_decisions``, through
:mod:`filings.graph.links_store`)."""

from __future__ import annotations

from typing import Any, Callable, Optional

from sqlalchemy.ext.asyncio import AsyncEngine

from ..graph import links_store


class EntityLinkReviewOperationsAsync:
    """One company's link proposals and their decisions."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def proposals(
        self, company_id: int, status: Optional[str] = None
    ) -> list[dict[str, Any]]:
        """The company's proposals, oldest first; with ``status``, only those."""
        async with self.engine.connect() as conn:
            raw = await conn.get_raw_connection()
            return await links_store.load(raw.driver_connection, [company_id], status)

    async def decide(
        self,
        company_id: int,
        ids: list[int],
        status: str,
        decided_by: str = "reader",
        reason: str = "",
    ) -> int:
        """Accept, reject or reopen the company's proposals with these ids;
        the count decided."""
        async with self.engine.begin() as conn:
            raw = await conn.get_raw_connection()
            return await links_store.decide(
                raw.driver_connection,
                ids,
                status,
                decided_by,
                reason,
                company_id=company_id,
            )

    async def choose(
        self,
        company_id: int,
        proposal_id: int,
        key: Callable[[int, str, str, str], str],
        entity: str,
        entity_name: str,
        member: str = "",
    ) -> Optional[int]:
        """A reader's choice for one of the company's proposals, accepted
        as a proposal of its own; its id, or None where the proposal is not
        the company's."""
        async with self.engine.begin() as conn:
            raw = await conn.get_raw_connection()
            return await links_store.choose(
                raw.driver_connection,
                proposal_id,
                key,
                entity,
                entity_name,
                member,
                company_id=company_id,
            )
