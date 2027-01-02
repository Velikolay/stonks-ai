"""Restore a ``make review-backup`` dump into an empty review schema.

The review schema (decisions on prose facts, on relationship mentions and
on entity links, reported data issues) and the prose facts, mentions and
link proposals they were taken on are the only tables nothing rebuilds. A dump
from ``make review-backup`` holds their rows; this loads them back::

    python -m filings.scripts.review_restore backups/review-20261212-180000.dump

It refuses when any of those tables holds rows, since a restore on top of
them would collide on keys or duplicate the decisions, and loads the dump in
one transaction, so a failure (a company the rows name that is not ingested
yet) leaves the tables as they were. Each table's id sequence is then set
past its highest id, so the next decision or issue does not reuse one.
"""

from __future__ import annotations

import argparse
import asyncio
import os
import subprocess
import sys
from datetime import datetime
from pathlib import Path
from typing import Optional, Sequence
from urllib.parse import quote, unquote, urlsplit, urlunsplit

import asyncpg

from filings.core import db
from filings.pg_schemas import SCHEMAS

#: What ``make review-backup`` dumps: the review schema and the raw rows its
#: decisions were taken on, the prose facts, the relationship mentions and
#: the entity link proposals, which no run writes again once decided.
TABLES = [
    "raw.kpi_prose_facts",
    "raw.relationship_mentions",
    "raw.entity_link_proposals",
] + [f"review.{t}" for t in SCHEMAS["review"]]


class RestoreError(Exception):
    """The dump cannot be restored here."""


def pg_env(dsn: str) -> tuple[str, dict[str, str]]:
    """``dsn`` without its password, and an environment that carries it.

    pg_dump and pg_restore read ``PGPASSWORD``; on their command line the
    password would show in the process list.
    """
    parts = urlsplit(dsn)
    env = dict(os.environ)
    if parts.password is None:
        return dsn, env
    env["PGPASSWORD"] = unquote(parts.password)
    host = parts.hostname or ""
    if ":" in host:
        host = f"[{host}]"
    netloc = quote(unquote(parts.username), safe="") + "@" if parts.username else ""
    netloc += host + (f":{parts.port}" if parts.port else "")
    return urlunsplit(parts._replace(netloc=netloc)), env


async def _counts(conn: asyncpg.Connection) -> dict[str, int]:
    return {t: await conn.fetchval(f"SELECT count(*) FROM {t}") for t in TABLES}


async def _reset_sequences(conn: asyncpg.Connection) -> None:
    for table in TABLES:
        # kpi_fact_decisions is keyed by fact_key and has no id.
        sequence = await conn.fetchval(
            "SELECT pg_get_serial_sequence($1, 'id') FROM information_schema.columns"
            " WHERE table_schema || '.' || table_name = $1 AND column_name = 'id'",
            table,
        )
        if sequence:
            await conn.execute(
                f"SELECT setval($1, COALESCE((SELECT max(id) FROM {table}), 0) + 1,"
                " false)",
                sequence,
            )


async def restore(dump: Path, database_url: str) -> dict[str, int]:
    """Load ``dump`` into the empty tables; return their row counts after."""
    if not dump.is_file():
        raise RestoreError(f"{dump} is not a file")
    dsn = db.to_dsn(database_url)
    conn = await asyncpg.connect(dsn)
    try:
        held = {t: n for t, n in (await _counts(conn)).items() if n}
        if held:
            raise RestoreError(
                "the review tables are not empty ("
                + ", ".join(f"{t} {n}" for t, n in held.items())
                + "); restore only into a fresh database"
            )
        bare, env = pg_env(dsn)
        done = subprocess.run(
            [
                "pg_restore",
                "--data-only",
                "--single-transaction",
                "--exit-on-error",
                "-d",
                bare,
                str(dump),
            ],
            capture_output=True,
            text=True,
            env=env,
        )
        if done.returncode:
            raise RestoreError(f"pg_restore failed, nothing loaded:\n{done.stderr}")
        await _reset_sequences(conn)
        return await _counts(conn)
    finally:
        await conn.close()


def backup(dest: Path, database_url: str) -> Path:
    """Dump the review tables to a new file in ``dest``; return its path.

    What ``make review-backup`` runs. pg_dump drops ``-n`` when given
    ``-t``, so the tables are named one by one.
    """
    dest.mkdir(parents=True, exist_ok=True)
    path = dest / f"review-{datetime.now():%Y%m%d-%H%M%S}.dump"
    bare, env = pg_env(db.to_dsn(database_url))
    tables = [arg for t in TABLES for arg in ("-t", t)]
    done = subprocess.run(
        ["pg_dump", bare, "-Fc", *tables, "-f", str(path)],
        capture_output=True,
        text=True,
        env=env,
    )
    if done.returncode:
        raise RestoreError(f"pg_dump failed:\n{done.stderr}")
    return path


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument(
        "dump",
        type=Path,
        help="A file make review-backup wrote, or with --backup a directory",
    )
    parser.add_argument(
        "--backup", action="store_true", help="Dump the review tables into DUMP"
    )
    args = parser.parse_args(argv)
    if args.backup:
        try:
            path = backup(args.dump, db.database_url_from_env())
        except RestoreError as error:
            print(f"review-backup: {error}", file=sys.stderr)
            return 2
        print(f"wrote {path}")
        return 0
    try:
        counts = asyncio.run(restore(args.dump, db.database_url_from_env()))
    except RestoreError as error:
        print(f"review-restore: {error}", file=sys.stderr)
        return 2
    for table, n in counts.items():
        print(f"{table}: {n} rows restored")
    return 0


if __name__ == "__main__":
    sys.exit(main())
