"""Prose facts and the decisions on them.

``raw.kpi_prose_facts`` holds the figures the model read from prose. A row
is written once by ``kpi-propose`` and never edited. Whether it is used is
a decision, in ``review.kpi_fact_decisions``: ``accepted`` or ``rejected``,
by a reader or a rule, with the reason for a rejection. A fact with no
decision is ``proposed``. The refresh reads accepted facts only.

A decision is keyed by the fact's ``fact_key``, a hash of its KPI, cut,
kind, period, issue date, source and amounts. A fact proposed again with
the same key keeps its decision; one proposed at another value has a new
key and is decided again, so a wrong figure that was rejected does not
keep the right one out.

Neither table is rebuilt by the refresh: ``make review-backup`` dumps both.
"""

from __future__ import annotations

import hashlib
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Optional, Sequence

import asyncpg

FACTS = "raw.kpi_prose_facts"
DECISIONS = "review.kpi_fact_decisions"

#: What a fact states and where: the columns its key is made of, in order.
KEY_COLUMNS = (
    "company_id",
    "kpi",
    "axis",
    "member",
    "kind",
    "fiscal_year",
    "fiscal_quarter",
    "period_months",
    "value",
    "low",
    "high",
    "issued_date",
    "source_url",
)
#: Columns a fact is inserted with; ``id`` comes from the table.
COLUMNS = (*KEY_COLUMNS, "quote", "method", "fact_key")

DECIDED = ("accepted", "rejected")
STATUSES = ("proposed", *DECIDED)

#: Why a fact is rejected, in the error names ``kpi-eval`` prints.
REASONS = (
    "second value",
    "not a fact",
    "period",
    "kind",
    "sign",
    "another kpi",
    "part",
    "other basis",
    # The figure of another member of its axis, filed on a member that
    # shares its name (Microsoft's fiscal 2014-2015 Devices and Consumer
    # filed on the fiscal 2027 segment); kpi-eval counts it a "cut" too.
    "member",
)


def _amount(value: Any) -> str:
    """An amount as one spelling: 3130000000.00 and 3.13E+9 are the same."""
    if value is None or value == "":
        return ""
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return str(value)
    return "0" if number == 0 else format(number.normalize(), "f")


def fact_key(row: dict[str, Any]) -> str:
    """The hash that makes a fact the same fact, whatever run proposed it."""
    parts = []
    for column in KEY_COLUMNS:
        value = row.get(column)
        if column in ("value", "low", "high"):
            parts.append(_amount(value))
        else:
            parts.append("" if value is None else str(value))
    return hashlib.md5("\x1f".join(parts).encode()).hexdigest()


async def load(
    conn: asyncpg.Connection,
    company_ids: Iterable[int],
    kind: Optional[str] = None,
) -> list[dict[str, Any]]:
    """Every fact of these companies with its status, oldest id first."""
    sql = (
        f"SELECT f.id, {', '.join('f.' + c for c in COLUMNS)}, "
        "COALESCE(d.status, 'proposed') AS status "
        f"FROM {FACTS} f LEFT JOIN {DECISIONS} d ON d.fact_key = f.fact_key "
        "WHERE f.company_id = ANY($1::int[])"
    )
    args: list[Any] = [list(company_ids)]
    if kind:
        sql += " AND f.kind = $2"
        args.append(kind)
    rows = await conn.fetch(sql + " ORDER BY f.id", *args)
    return [dict(r) for r in rows]


def _values(row: dict[str, Any]) -> tuple:
    out = []
    for column in COLUMNS:
        value = row.get(column)
        if column in ("axis", "member"):
            value = value or ""
        elif column == "issued_date" and isinstance(value, str):
            value = date.fromisoformat(value)
        elif column == "fact_key":
            value = value or fact_key(row)
        out.append(value)
    return tuple(out)


async def insert(conn: asyncpg.Connection, rows: Sequence[dict[str, Any]]) -> int:
    """Insert facts not yet stored; the count that were new."""
    if not rows:
        return 0
    placeholders = ", ".join(f"${i}" for i in range(1, len(COLUMNS) + 1))
    sql = (
        f"INSERT INTO {FACTS} ({', '.join(COLUMNS)}) VALUES ({placeholders}) "
        "ON CONFLICT (fact_key) DO NOTHING"
    )
    count = f"SELECT count(*) FROM {FACTS}"
    async with conn.transaction():
        before = int(await conn.fetchval(count) or 0)
        await conn.executemany(sql, [_values(r) for r in rows])
        return int(await conn.fetchval(count) or 0) - before


async def delete_undecided(
    conn: asyncpg.Connection,
    company_ids: Iterable[int],
    document_types: Sequence[str],
    since: date,
    until: date,
    kpis: Optional[Sequence[str]] = None,
) -> int:
    """Delete the undecided model facts a run over this scope proposes anew.

    A fact with a decision stays whatever the run finds: an accepted one
    feeds the KPI tables.
    """
    sql = (
        f"DELETE FROM {FACTS} f WHERE f.company_id = ANY($1::int[]) "
        "AND f.method LIKE 'llm:%' AND f.issued_date BETWEEN $2 AND $3 "
        f"AND NOT EXISTS (SELECT 1 FROM {DECISIONS} d WHERE d.fact_key = f.fact_key) "
        "AND EXISTS (SELECT 1 FROM docs.source_documents s "
        "WHERE s.company_id = f.company_id AND s.url = f.source_url "
        "AND s.document_type = ANY($4::text[]))"
    )
    args: list[Any] = [list(company_ids), since, until, list(document_types)]
    if kpis:
        sql += " AND f.kpi = ANY($5::text[])"
        args.append(list(kpis))
    return int((await conn.execute(sql, *args)).split()[-1])


async def decide(
    conn: asyncpg.Connection,
    ids: Sequence[int],
    status: str,
    decided_by: str,
    reason: str = "",
    company_id: Optional[int] = None,
) -> int:
    """Accept, reject or reopen facts by id; the count decided.

    ``proposed`` reopens a fact by removing its decision. ``company_id``
    limits the ids to one company's facts.
    """
    if status not in STATUSES:
        raise ValueError(f"status must be one of {STATUSES}")
    if not ids:
        return 0
    scope = "f.id = ANY($1::int[])"
    args: list[Any] = [list(ids)]
    if company_id is not None:
        scope += " AND f.company_id = $2"
        args.append(company_id)
    if status == "proposed":
        result = await conn.execute(
            f"DELETE FROM {DECISIONS} d USING {FACTS} f "
            f"WHERE d.fact_key = f.fact_key AND {scope}",
            *args,
        )
        return int(result.split()[-1])
    n = len(args)
    columns = ", ".join(KEY_COLUMNS)
    # A rule decides only what nobody has: one that read the statuses before
    # a reader rejected a fact must not turn the rejection into an accept.
    on_conflict = (
        "DO NOTHING"
        if decided_by.startswith("rule:")
        else "DO UPDATE SET status = EXCLUDED.status, "
        "decided_by = EXCLUDED.decided_by, reason = EXCLUDED.reason, "
        "decided_at = now()"
    )
    result = await conn.execute(
        f"INSERT INTO {DECISIONS} (fact_key, {columns}, status, decided_by, reason) "
        f"SELECT f.fact_key, {', '.join('f.' + c for c in KEY_COLUMNS)}, "
        f"${n + 1}, ${n + 2}, ${n + 3} FROM {FACTS} f WHERE {scope} "
        f"ON CONFLICT (fact_key) {on_conflict}",
        *args,
        status,
        decided_by,
        reason,
    )
    return int(result.split()[-1])
