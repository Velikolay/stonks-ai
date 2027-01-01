"""The entity linker's proposals and the decisions on them.

``raw.entity_link_proposals`` holds, for a name no rule of the resolver
resolves, the entity the model chose among the candidates it was shown,
or ``none``: written once by ``make graph-link``, never edited. Whether
it is used is a decision, in ``review.entity_link_decisions``:
``accepted`` or ``rejected``, by a reader or a rule, with the reason for
a rejection. A proposal with no decision is ``proposed``. The refresh
reads neither table: an accepted link is exported as a row of
``entity-aliases.csv`` or ``entities.csv`` (``make graph-links-export``),
which the resolver reads.

A proposal is keyed by its ``proposal_key``, a hash of the mentioning
company, the name as printed (case and spacing aside), the entity chosen
and its line, so the same answer to the same name keeps its decision,
and another answer is decided again.

Neither table is rebuilt by the refresh: ``make review-backup`` dumps
both, as it does the relationship mentions
(:mod:`filings.graph.mentions_store`).
"""

from __future__ import annotations

import json
from typing import Any, Callable, Iterable, Optional, Sequence

import asyncpg

PROPOSALS = "raw.entity_link_proposals"
DECISIONS = "review.entity_link_decisions"

#: Columns a proposal is inserted with; ``id`` comes from the table.
COLUMNS = (
    "proposal_key",
    "company_id",
    "name",
    "predicate",
    "fiscal_year",
    "source_url",
    "quote",
    "entity",
    "entity_name",
    "member",
    "is_company",
    "candidates",
    "method",
)
#: The columns a decision repeats of its proposal.
_DECIDED_COLUMNS = ("company_id", "name", "entity", "member")

DECIDED = ("accepted", "rejected")
STATUSES = ("proposed", *DECIDED)

#: Why a link is rejected.
REASONS = (
    # The name is a company, and not the one chosen (or it is one the
    # candidates lack, where the model chose none).
    "another entity",
    # The name is no company: a product, a fragment of a list, a heading.
    "not a company",
    "other",
)


def _values(row: dict[str, Any]) -> tuple:
    out = []
    for column in COLUMNS:
        value = row.get(column)
        if column == "candidates" and not isinstance(value, str):
            value = json.dumps(list(value or ()), sort_keys=True)
        elif column in ("entity_name", "member"):
            value = value or ""
        out.append(value)
    return tuple(out)


async def insert(conn: asyncpg.Connection, rows: Sequence[dict[str, Any]]) -> int:
    """Insert proposals not yet stored; the count that were new."""
    if not rows:
        return 0
    placeholders = ", ".join(f"${i}" for i in range(1, len(COLUMNS) + 1))
    sql = (
        f"INSERT INTO {PROPOSALS} ({', '.join(COLUMNS)}) VALUES ({placeholders}) "
        "ON CONFLICT (proposal_key) DO NOTHING"
    )
    count = f"SELECT count(*) FROM {PROPOSALS}"
    async with conn.transaction():
        before = int(await conn.fetchval(count) or 0)
        await conn.executemany(sql, [_values(r) for r in rows])
        return int(await conn.fetchval(count) or 0) - before


def _row(record: asyncpg.Record) -> dict[str, Any]:
    row = dict(record)
    row["candidates"] = json.loads(row["candidates"] or "[]")
    return row


async def load(
    conn: asyncpg.Connection,
    company_ids: Optional[Iterable[int]] = None,
    status: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Every proposal of these companies (of all, with none given) with
    its status, oldest id first; with ``status``, only those."""
    sql = (
        f"SELECT p.id, {', '.join('p.' + c for c in COLUMNS)}, p.created_at, "
        "COALESCE(d.status, 'proposed') AS status, "
        "COALESCE(d.reason, '') AS reason, d.decided_by "
        f"FROM {PROPOSALS} p LEFT JOIN {DECISIONS} d "
        "ON d.proposal_key = p.proposal_key WHERE TRUE"
    )
    args: list[Any] = []
    if company_ids is not None:
        args.append(list(company_ids))
        sql += f" AND p.company_id = ANY(${len(args)}::int[])"
    if status is not None:
        if status not in STATUSES:
            raise ValueError(f"status must be one of {STATUSES}")
        args.append(status)
        sql += f" AND COALESCE(d.status, 'proposed') = ${len(args)}"
    rows = await conn.fetch(sql + " ORDER BY p.id", *args)
    return [_row(r) for r in rows]


async def asked(
    conn: asyncpg.Connection, company_ids: Iterable[int]
) -> set[tuple[int, str]]:
    """(company, name casefolded) of every name a proposal was made for."""
    rows = await conn.fetch(
        f"SELECT DISTINCT company_id, name FROM {PROPOSALS} "
        "WHERE company_id = ANY($1::int[])",
        list(company_ids),
    )
    return {
        (int(r["company_id"]), " ".join(r["name"].split()).casefold()) for r in rows
    }


async def delete_undecided(conn: asyncpg.Connection, company_ids: Iterable[int]) -> int:
    """Delete the undecided proposals of these companies, which a run asks
    anew; a decided one stays whatever the run finds."""
    result = await conn.execute(
        f"DELETE FROM {PROPOSALS} p WHERE p.company_id = ANY($1::int[]) "
        f"AND NOT EXISTS (SELECT 1 FROM {DECISIONS} d "
        "WHERE d.proposal_key = p.proposal_key)",
        list(company_ids),
    )
    return int(result.split()[-1])


async def decide(
    conn: asyncpg.Connection,
    ids: Sequence[int],
    status: str,
    decided_by: str,
    reason: str = "",
    company_id: Optional[int] = None,
) -> int:
    """Accept, reject or reopen proposals by id; the count decided.

    ``proposed`` reopens a proposal by removing its decision. A rule decides
    only what nobody has, so a rule run after a reader's rejection does not
    turn it into an accept. ``company_id`` limits the ids to one company's
    proposals.
    """
    if status not in STATUSES:
        raise ValueError(f"status must be one of {STATUSES}")
    if not ids:
        return 0
    scope = "p.id = ANY($1::int[])"
    args: list[Any] = [list(ids)]
    if company_id is not None:
        scope += " AND p.company_id = $2"
        args.append(company_id)
    if status == "proposed":
        result = await conn.execute(
            f"DELETE FROM {DECISIONS} d USING {PROPOSALS} p "
            f"WHERE d.proposal_key = p.proposal_key AND {scope}",
            *args,
        )
        return int(result.split()[-1])
    n = len(args)
    columns = ", ".join(_DECIDED_COLUMNS)
    on_conflict = (
        "DO NOTHING"
        if decided_by.startswith("rule:")
        else "DO UPDATE SET status = EXCLUDED.status, "
        "decided_by = EXCLUDED.decided_by, reason = EXCLUDED.reason, "
        "decided_at = now()"
    )
    result = await conn.execute(
        f"INSERT INTO {DECISIONS} (proposal_key, {columns}, status, decided_by, reason) "
        f"SELECT p.proposal_key, {', '.join('p.' + c for c in _DECIDED_COLUMNS)}, "
        f"${n + 1}, ${n + 2}, ${n + 3} FROM {PROPOSALS} p WHERE {scope} "
        f"ON CONFLICT (proposal_key) {on_conflict}",
        *args,
        status,
        decided_by,
        reason,
    )
    return int(result.split()[-1])


async def choose(
    conn: asyncpg.Connection,
    proposal_id: int,
    key: Callable[[int, str, str, str], str],
    entity: str,
    entity_name: str,
    member: str = "",
    company_id: Optional[int] = None,
    decided_by: str = "reader",
) -> Optional[int]:
    """A reader's link for a proposal's name, where the model chose another
    entity or none: a proposal of the reader's (``method`` ``reader``) with
    the same name, sentence and candidates, the chosen entity among them,
    accepted, and the model's proposal rejected as ``another entity`` (as
    ``not a company`` where the reader chose none), as is any other link of
    the name the company had accepted. ``key`` is the
    linker's :func:`filings.graph.link.proposal_key`. The new proposal's
    id, or None where the proposal is not the company's."""
    scope = "id = $1" + (" AND company_id = $2" if company_id is not None else "")
    args: list[Any] = [proposal_id] + ([company_id] if company_id is not None else [])
    async with conn.transaction():
        record = await conn.fetchrow(
            f"SELECT {', '.join(COLUMNS)} FROM {PROPOSALS} WHERE {scope}", *args
        )
        if record is None:
            return None
        row = _row(record)
        candidates = list(row["candidates"])
        if not any(
            (c["entity"], c.get("member", "")) == (entity, member) for c in candidates
        ):
            candidates.append(
                dict(
                    entity=entity,
                    member=member,
                    name=entity_name,
                    source="reader",
                    detail="",
                    how="reader",
                )
            )
        none = entity == "none"
        new = dict(
            row,
            proposal_key=key(row["company_id"], row["name"], entity, member),
            entity=entity,
            entity_name="" if none else entity_name,
            member=member,
            is_company=not none,
            candidates=candidates,
            method="reader",
        )
        if new["proposal_key"] != row["proposal_key"]:
            await insert(conn, [new])
            await decide(
                conn,
                [proposal_id],
                "rejected",
                decided_by,
                "not a company" if none else "another entity",
            )
        new_id = int(
            await conn.fetchval(
                f"SELECT id FROM {PROPOSALS} WHERE proposal_key = $1",
                new["proposal_key"],
            )
        )
        await decide(conn, [new_id], "accepted", decided_by)
        # One link a name: the reader's choice rejects any other accepted.
        others = [
            int(r["id"])
            for r in await conn.fetch(
                f"SELECT p.id FROM {PROPOSALS} p JOIN {DECISIONS} d USING (proposal_key) "
                "WHERE p.company_id = $1 AND d.status = 'accepted' AND p.id <> $2 "
                "AND lower(regexp_replace(p.name, '\\s+', ' ', 'g')) = "
                "lower(regexp_replace($3, '\\s+', ' ', 'g'))",
                row["company_id"],
                new_id,
                row["name"],
            )
        ]
        await decide(conn, others, "rejected", decided_by, "another entity")
        return new_id
