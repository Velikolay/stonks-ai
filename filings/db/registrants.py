"""Registrants' profiles: ``core.registrants`` and ``core.registrant_names``.

Written by ``make entities-ingest`` and ``make ingest``
(:mod:`filings.scripts.entities`), from EDGAR's submissions file
(:mod:`filings.entities.submissions`); read by the entity graph's refresh.
"""

from __future__ import annotations

from datetime import date
from typing import Any, Mapping, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

#: A profile's columns, as ``core.registrants`` holds them.
PROFILE = (
    "registry",
    "number",
    "name",
    "entity_type",
    "sic",
    "sic_description",
    "state_of_incorporation",
    "fiscal_year_end",
    "category",
)
#: A name's columns, after ``registry`` and ``number``.
NAME = ("name", "is_current", "from_date", "to_date")


class RegistrantOperationsAsync:
    """Store and read registrants' profiles."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def filers(
        self, company_ids: Optional[Sequence[int]] = None, registry: str = "SEC"
    ) -> list[tuple[int, str, str]]:
        """``(company_id, registry, number)`` of each registry number the
        companies file under (every company's when ``company_ids`` is None),
        in company and number order."""
        sql = (
            "SELECT company_id, registry, number FROM core.filing_entities "
            "WHERE registry = :registry"
        )
        params: dict[str, Any] = {"registry": registry}
        if company_ids is not None:
            sql += " AND company_id = ANY(:ids)"
            params["ids"] = list(company_ids)
        sql += " ORDER BY company_id, number::bigint"
        async with self.engine.connect() as conn:
            rows = await conn.execute(text(sql), params)
            return [(int(c), str(r), str(n)) for c, r, n in rows]

    async def store(
        self,
        profile: Mapping[str, Any],
        names: Sequence[Mapping[str, Any]],
        fetched_on: date,
    ) -> bool:
        """Upsert ``profile`` and replace its names, in one transaction.

        Returns whether the stored profile or names changed (a new
        registrant counts), so a caller refreshes only what moved.
        """
        key = {"registry": profile["registry"], "number": profile["number"]}
        where = "registry = :registry AND number = :number"
        async with self.engine.begin() as conn:
            before = (
                await conn.execute(
                    text(
                        f"SELECT {', '.join(PROFILE)} FROM core.registrants WHERE {where}"
                    ),
                    key,
                )
            ).first()
            before_names = {
                tuple(r)
                for r in await conn.execute(
                    text(
                        f"SELECT {', '.join(NAME)} FROM core.registrant_names "
                        f"WHERE {where}"
                    ),
                    key,
                )
            }
            row = {c: profile.get(c) for c in PROFILE}
            changed = before is None or tuple(before) != tuple(row[c] for c in PROFILE)
            new_names = {tuple(n.get(c) for c in NAME) for n in names}
            changed = changed or before_names != new_names
            updates = ", ".join(f"{c} = EXCLUDED.{c}" for c in PROFILE[2:])
            await conn.execute(
                text(
                    f"INSERT INTO core.registrants ({', '.join(PROFILE)}, fetched_on) "
                    f"VALUES ({', '.join(':' + c for c in PROFILE)}, :fetched_on) "
                    f"ON CONFLICT (registry, number) DO UPDATE SET {updates}, "
                    "fetched_on = EXCLUDED.fetched_on"
                ),
                {**row, "fetched_on": fetched_on},
            )
            await conn.execute(
                text(f"DELETE FROM core.registrant_names WHERE {where}"), key
            )
            for name in names:
                await conn.execute(
                    text(
                        "INSERT INTO core.registrant_names "
                        f"(registry, number, {', '.join(NAME)}) VALUES "
                        f"(:registry, :number, {', '.join(':' + c for c in NAME)})"
                    ),
                    {**key, **{c: name.get(c) for c in NAME}},
                )
        return changed
