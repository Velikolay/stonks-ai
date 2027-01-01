"""Relationship mentions and the decisions on them.

``raw.relationship_mentions`` holds what a document says of the company's
relationships: a competitor it names, a company of its peer group, an
activity it describes its business as. A row is written once, by a rule
(``rule:peer-group``) or the model (``llm:<model>:<prompt version>``), and
never edited. Whether it is used is a decision, in
``review.relationship_decisions``: ``accepted`` or ``rejected``, by a
reader or a rule, with the reason for a rejection. A mention with no
decision is ``proposed``; the graph reads accepted mentions only.

A decision is keyed by the mention's ``mention_key``, a hash of its
company, predicate, subject, the name or activity as printed, its ticker
and its document. A mention read again from the same document keeps its
decision, whatever its quote.

Neither table is rebuilt by the refresh: ``make review-backup`` dumps both,
as it does the prose facts (:mod:`filings.kpis.facts_store`).
"""

from __future__ import annotations

import hashlib
from datetime import date
from typing import Any, Iterable, Optional, Sequence

import asyncpg

MENTIONS = "raw.relationship_mentions"
DECISIONS = "review.relationship_decisions"

#: What a mention states and where: the columns its key is made of.
KEY_COLUMNS = ("company_id", "predicate", "subject", "object", "ticker", "source_url")
#: Columns a mention is inserted with; ``id`` comes from the table.
COLUMNS = (
    *KEY_COLUMNS,
    "detail",
    "document_type",
    "published_date",
    "fiscal_year",
    "quote",
    "method",
    "mention_key",
)
#: The columns a decision repeats of its mention.
_DECIDED_COLUMNS = ("company_id", "predicate", "subject", "object", "source_url")

DECIDED = ("accepted", "rejected")
STATUSES = ("proposed", *DECIDED)

#: Why a mention is rejected.
REASONS = (
    # No company, or not the one named: a product, a standard, a customer.
    "not a competitor",
    # The name of another line: a segment, a product, an index.
    "not an entity",
    # The company's own business described, not the activity tagged.
    "another activity",
    # The sentence speaks of a line of the company, not the whole, or the
    # reverse.
    "subject",
    # The rule that read it no longer does: a heading or half a name its
    # reader now reads whole, or passes over.
    "not read",
    "other",
)
#: The reason a rule gives what it no longer reads.
NOT_READ = "not read"


def mention_key(row: dict[str, Any]) -> str:
    """The hash that makes a mention the same mention, whatever run read it."""
    parts = ["" if row.get(c) is None else str(row.get(c)) for c in KEY_COLUMNS]
    return hashlib.md5("\x1f".join(parts).encode()).hexdigest()


def _values(row: dict[str, Any]) -> tuple:
    out = []
    for column in COLUMNS:
        value = row.get(column)
        if column in ("subject", "ticker", "detail"):
            value = value or ""
        elif column == "published_date" and isinstance(value, str):
            value = date.fromisoformat(value)
        elif column == "mention_key":
            value = value or mention_key(row)
        out.append(value)
    return tuple(out)


async def insert(conn: asyncpg.Connection, rows: Sequence[dict[str, Any]]) -> int:
    """Insert mentions not yet stored; the count that were new."""
    if not rows:
        return 0
    placeholders = ", ".join(f"${i}" for i in range(1, len(COLUMNS) + 1))
    sql = (
        f"INSERT INTO {MENTIONS} ({', '.join(COLUMNS)}) VALUES ({placeholders}) "
        "ON CONFLICT (mention_key) DO NOTHING"
    )
    count = f"SELECT count(*) FROM {MENTIONS}"
    async with conn.transaction():
        before = int(await conn.fetchval(count) or 0)
        await conn.executemany(sql, [_values(r) for r in rows])
        return int(await conn.fetchval(count) or 0) - before


async def load(
    conn: asyncpg.Connection,
    company_ids: Iterable[int],
    predicate: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Every mention of these companies with its status, oldest id first."""
    sql = (
        f"SELECT m.id, {', '.join('m.' + c for c in COLUMNS)}, "
        "COALESCE(d.status, 'proposed') AS status, "
        "COALESCE(d.reason, '') AS reason, d.decided_by "
        f"FROM {MENTIONS} m LEFT JOIN {DECISIONS} d ON d.mention_key = m.mention_key "
        "WHERE m.company_id = ANY($1::int[])"
    )
    args: list[Any] = [list(company_ids)]
    if predicate:
        sql += " AND m.predicate = $2"
        args.append(predicate)
    rows = await conn.fetch(sql + " ORDER BY m.id", *args)
    return [dict(r) for r in rows]


async def delete_undecided(
    conn: asyncpg.Connection,
    company_ids: Iterable[int],
    predicates: Sequence[str],
    method_prefix: str = "llm:",
) -> int:
    """Delete the undecided mentions of these predicates a run proposes
    anew; a decided one stays whatever the run finds."""
    result = await conn.execute(
        f"DELETE FROM {MENTIONS} m WHERE m.company_id = ANY($1::int[]) "
        "AND m.predicate = ANY($2::text[]) AND m.method LIKE $3 "
        f"AND NOT EXISTS (SELECT 1 FROM {DECISIONS} d "
        "WHERE d.mention_key = m.mention_key)",
        list(company_ids),
        list(predicates),
        method_prefix + "%",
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
    """Accept, reject or reopen mentions by id; the count decided.

    ``proposed`` reopens a mention by removing its decision. A rule decides
    only what nobody has, so a rule run after a reader's rejection does
    not turn it into an accept. ``company_id`` limits the ids to one
    company's mentions.
    """
    if status not in STATUSES:
        raise ValueError(f"status must be one of {STATUSES}")
    if not ids:
        return 0
    scope = "m.id = ANY($1::int[])"
    args: list[Any] = [list(ids)]
    if company_id is not None:
        scope += " AND m.company_id = $2"
        args.append(company_id)
    if status == "proposed":
        result = await conn.execute(
            f"DELETE FROM {DECISIONS} d USING {MENTIONS} m "
            f"WHERE d.mention_key = m.mention_key AND {scope}",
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
        f"INSERT INTO {DECISIONS} (mention_key, {columns}, status, decided_by, reason) "
        f"SELECT m.mention_key, {', '.join('m.' + c for c in _DECIDED_COLUMNS)}, "
        f"${n + 1}, ${n + 2}, ${n + 3} FROM {MENTIONS} m WHERE {scope} "
        f"ON CONFLICT (mention_key) {on_conflict}",
        *args,
        status,
        decided_by,
        reason,
    )
    return int(result.split()[-1])


async def settle_by_rule(
    conn: asyncpg.Connection,
    company_id: int,
    method: str,
    source_urls: Sequence[str],
    read_keys: Iterable[str],
) -> tuple[int, int]:
    """Decide again what the rule itself decided in these documents, after
    reading them again: reject (:data:`NOT_READ`) what it accepted and no
    longer reads, and accept again what it had so rejected and reads now.
    A reader's decision stays as it is. (rejected, accepted again)."""
    keys = list(read_keys)
    scope = (
        f"FROM {MENTIONS} m WHERE d.mention_key = m.mention_key "
        "AND m.company_id = $1 AND m.method = $2 AND d.decided_by = $2 "
        "AND m.source_url = ANY($3::text[])"
    )
    rejected = await conn.execute(
        f"UPDATE {DECISIONS} d SET status = 'rejected', reason = $5, decided_at = now() "
        f"{scope} AND d.status = 'accepted' AND NOT (m.mention_key = ANY($4::text[]))",
        company_id,
        method,
        list(source_urls),
        keys,
        NOT_READ,
    )
    again = await conn.execute(
        f"UPDATE {DECISIONS} d SET status = 'accepted', reason = '', decided_at = now() "
        f"{scope} AND d.status = 'rejected' AND d.reason = $5 "
        "AND m.mention_key = ANY($4::text[])",
        company_id,
        method,
        list(source_urls),
        keys,
        NOT_READ,
    )
    return int(rejected.split()[-1]), int(again.split()[-1])


async def accept_by_rule(
    conn: asyncpg.Connection, company_ids: Iterable[int], method: str
) -> int:
    """Accept every undecided mention a rule read (``method``), as that
    rule; the count accepted."""
    ids = [
        int(r["id"])
        for r in await conn.fetch(
            f"SELECT m.id FROM {MENTIONS} m WHERE m.company_id = ANY($1::int[]) "
            f"AND m.method = $2 AND NOT EXISTS (SELECT 1 FROM {DECISIONS} d "
            "WHERE d.mention_key = m.mention_key)",
            list(company_ids),
            method,
        )
    ]
    return await decide(conn, ids, "accepted", method)
