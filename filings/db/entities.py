"""Entities' identifiers: ``core.entity_identifiers``.

Written by ``make entities-ingest`` and ``make ingest``
(:mod:`filings.scripts.entities`), from the SEC's list of listed issuers,
the registrants' submissions files and GLEIF's records of pinned LEIs
(:mod:`filings.entities.identifiers`); read by the entity graph's refresh,
which matches the names documents print against them.
"""

from __future__ import annotations

from typing import Any, Mapping, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

COLUMNS = (
    "entity",
    "scheme",
    "value",
    "company_id",
    "source",
    "valid_from",
    "valid_to",
    "read_on",
)


class EntityOperationsAsync:
    """Store and read entities' identifiers."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def replace(
        self,
        source: str,
        rows: Sequence[Mapping[str, Any]],
        entities: Optional[Sequence[str]] = None,
    ) -> int:
        """Replace one source's identifiers, of ``entities`` only when given
        (else every entity's), with ``rows``, in one transaction; the count
        written."""
        where = "source = :source"
        params: dict[str, Any] = {"source": source}
        if entities is not None:
            where += " AND entity = ANY(:entities)"
            params["entities"] = list(entities)
        async with self.engine.begin() as conn:
            await conn.execute(
                text(f"DELETE FROM core.entity_identifiers WHERE {where}"), params
            )
            if rows:
                await conn.execute(
                    text(
                        f"INSERT INTO core.entity_identifiers ({', '.join(COLUMNS)}) "
                        f"VALUES ({', '.join(':' + c for c in COLUMNS)}) "
                        "ON CONFLICT (entity, scheme, value, source) DO NOTHING"
                    ),
                    [{c: r.get(c) for c in COLUMNS} for r in rows],
                )
        return len(rows)

    async def companies_by_cik(self) -> dict[int, int]:
        """The onboarded company each SEC registry number files for."""
        async with self.engine.connect() as conn:
            rows = await conn.execute(
                text(
                    "SELECT number, company_id FROM core.filing_entities "
                    "WHERE registry = 'SEC'"
                )
            )
            return {int(number): int(company) for number, company in rows}

    async def pinned_leis(self) -> list[tuple[str, str]]:
        """``(entity key, LEI)`` of each pinned entity with an LEI."""
        async with self.engine.connect() as conn:
            rows = await conn.execute(
                text(
                    "SELECT key, lei FROM config.entities "
                    "WHERE lei IS NOT NULL AND lei <> '' ORDER BY key"
                )
            )
            return [(str(k), str(lei)) for k, lei in rows]
