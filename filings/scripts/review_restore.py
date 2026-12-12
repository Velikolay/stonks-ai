"""Restore a ``make review-backup`` dump into an empty review schema.

The review schema (decisions on prose facts, reported data issues) and the
prose facts they were taken on are the only tables nothing rebuilds. A dump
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
import subprocess
import sys
from pathlib import Path
from typing import Optional, Sequence

import asyncpg

from filings.pg_schemas import SCHEMAS
from filings.refresh.io import db

#: What ``make review-backup`` dumps (its REVIEW_TABLES).
TABLES = ["raw.kpi_prose_facts"] + [f"review.{t}" for t in SCHEMAS["review"]]


class RestoreError(Exception):
    """The dump cannot be restored here."""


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
        done = subprocess.run(
            [
                "pg_restore",
                "--data-only",
                "--single-transaction",
                "--exit-on-error",
                "-d",
                dsn,
                str(dump),
            ],
            capture_output=True,
            text=True,
        )
        if done.returncode:
            raise RestoreError(f"pg_restore failed, nothing loaded:\n{done.stderr}")
        await _reset_sequences(conn)
        return await _counts(conn)
    finally:
        await conn.close()


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("dump", type=Path, help="A file make review-backup wrote")
    args = parser.parse_args(argv)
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
