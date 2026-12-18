"""Run the diagnostics for some companies only, every section without LIMIT.

``make diagnose`` prints the first page of every query over all companies,
which on a populated database belongs to other filers. This runs each
section of ``sql/diagnostics/*.sql`` filtered to ``--companies`` and prints
only sections that return rows::

    python -m filings.refresh.parity.diagnose --companies 4
    python -m filings.refresh.parity.diagnose --companies 2,4 --files 14,16

``--files`` names files by number (``1`` is ``01_coverage.sql`` alone, not
``10`` to ``19``) or by the start of their name; one that names no file is
an error, so a typo does not read as a clean company. A section with no
``company_id`` column cannot be filtered and is printed for every company,
marked "(all companies)".
"""

from __future__ import annotations

import argparse
import asyncio
from typing import Optional, Sequence

import asyncpg
import polars as pl

from filings.core import db

from .snapshot import diagnostic_queries


def selected(file: str, selectors: Optional[Sequence[str]]) -> bool:
    """Whether ``--files`` picks ``file``: by its number, or its name's start."""
    if not selectors:
        return True
    number = file.split("_", 1)[0]
    for selector in selectors:
        if selector.isdigit():
            if number.isdigit() and int(number) == int(selector):
                return True
        elif file.startswith(selector):
            return True
    return False


def unmatched(files: Sequence[str], selectors: Sequence[str]) -> list[str]:
    """The ``--files`` selectors that pick no file.

    An empty selector (``14,``) is one: as a name prefix it would pick every
    file.
    """
    return [
        s or "''"
        for s in selectors
        if not s or not any(selected(f, [s]) for f in files)
    ]


def _ids(text: str) -> list[int]:
    """Comma-separated company ids; a blank or other entry is an error."""
    parts = [part.strip() for part in text.split(",")]
    if not all(part.isdigit() for part in parts):
        raise SystemExit(f"--companies {text!r}: give comma-separated ids")
    return [int(part) for part in parts]


async def run(
    database_url: str,
    companies: list[int],
    files: Optional[list[str]] = None,
    limit: int = 200,
    search_path: Optional[str] = None,
) -> tuple[int, list[str]]:
    """Print every non-empty section; return how many printed and which failed.

    A section that fails is reported and skipped, so one broken query does
    not hide the others, and the run still ends in failure.
    """
    settings = {"search_path": search_path} if search_path else None
    conn = await asyncpg.connect(db.to_dsn(database_url), server_settings=settings)
    printed = 0
    failed: list[str] = []
    try:
        # A section whose materialized CTE the filter below cannot reach
        # reads the companies from here (``17``'s row labels).
        await conn.execute(
            "SELECT set_config('diagnose.companies', $1, false)",
            "{" + ",".join(str(c) for c in companies) + "}",
        )
        queries = diagnostic_queries()
        missing = unmatched(sorted({q[0] for q in queries}), files or [])
        if missing:
            raise SystemExit(f"--files {','.join(missing)} names no diagnostic file")
        for file, title, sql in queries:
            if not selected(file, files):
                continue
            try:
                statement = await conn.prepare(f"SELECT * FROM ({sql}) q LIMIT 0")
                names = [a.name for a in statement.get_attributes()]
                scoped = "company_id" in names
                if scoped:
                    rows = await conn.fetch(
                        f"SELECT * FROM ({sql}) q WHERE company_id = ANY($1::int[])"
                        f" LIMIT {limit + 1}",
                        companies,
                    )
                else:
                    rows = await conn.fetch(
                        f"SELECT * FROM ({sql}) q LIMIT {limit + 1}"
                    )
            except asyncpg.PostgresError as error:
                failed.append(f"{file} | {title}: {error}")
                print(f"\n=== {file} | {title} | FAILED: {error}")
                continue
            if not rows:
                continue
            printed += 1
            frame = pl.DataFrame(
                [[_plain(v) for v in r.values()] for r in rows[:limit]],
                schema=names,
                orient="row",
            )
            more = " (more rows not shown)" if len(rows) > limit else ""
            everyone = "" if scoped else " (all companies)"
            print(
                f"\n=== {file} | {title}{everyone} | "
                f"{min(len(rows), limit)} rows{more}"
            )
            with pl.Config(
                tbl_rows=-1,
                tbl_cols=-1,
                tbl_width_chars=400,
                fmt_str_lengths=80,
                tbl_hide_dataframe_shape=True,
                tbl_hide_column_data_types=True,
            ):
                print(frame)
    finally:
        await conn.close()
    return printed, failed


def _plain(value: object) -> Optional[int | float | str]:
    """Every value but numbers and NULL as text, so a column has one type."""
    if value is None or (
        isinstance(value, (int, float)) and not isinstance(value, bool)
    ):
        return value
    if isinstance(value, (list, tuple)):
        return "; ".join(str(v) for v in value)
    return str(value)


def main(argv: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--companies", required=True, help="Comma-separated ids")
    parser.add_argument(
        "--files",
        help="Comma-separated file numbers or name prefixes, e.g. 04,14 (default all)",
    )
    parser.add_argument("--limit", type=int, default=200, help="Rows per section")
    parser.add_argument(
        "--search-path", help="Read derived tables from another schema first"
    )
    args = parser.parse_args(argv)
    printed, failed = asyncio.run(
        run(
            db.database_url_from_env(),
            _ids(args.companies),
            [f.strip() for f in args.files.split(",")] if args.files else None,
            args.limit,
            args.search_path,
        )
    )
    print(f"\n{printed} sections with rows, {len(failed)} failed")
    if failed:
        for line in failed:
            print(f"FAILED {line}")
        raise SystemExit(1)


if __name__ == "__main__":
    main()
