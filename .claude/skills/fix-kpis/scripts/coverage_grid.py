"""A company's KPI coverage as a grid: one character per fiscal year.

The procedure is in ../SKILL.md (fix-kpis, "Completeness pass"). Run from
the repository root with the venv's Python; DATABASE_URL comes from .env.

    coverage_grid.py COMPANY_ID [--kpis a,b] [--since 2009]

For every KPI of the company, one line per series (the company, then each
segment), one character per fiscal year from the earliest year any series
holds to the latest:

    4 3 2 1   quarters the series holds that year
    ·         none
    Y         a row in yearly_kpis (on the "year" line)
    g         guidance issued for that year or one of its quarters

It reads what a reader of the KPI page sees, all at once, so a late start,
an early stop, a gap, a segment that is missing or thinner than its
siblings, a year missing beside four quarters and guidance that stops all
show without a query. Diagnostic 19 lists the same shortfalls as rows.
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import os
import sys
from typing import Optional, Sequence

sys.path.insert(0, os.getcwd())

import asyncpg  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

from filings.core import db  # noqa: E402

FIRST_RELEASE = """
SELECT MIN(published_date)
FROM docs.source_documents
WHERE company_id = $1 AND document_type IN ('release', 'letter')
"""


def _cell(count: int) -> str:
    return str(count) if count else "·"


def _header(years: list[int]) -> str:
    marks = [" "] * len(years)
    for i, year in enumerate(years):
        if year % 5 == 0:
            for j, ch in enumerate(str(year)):
                if i + j < len(marks):
                    marks[i + j] = ch
    return "".join(marks)


async def grid(
    url: str, company: int, kpis: Optional[set[str]], since: Optional[int]
) -> str:
    conn = await asyncpg.connect(db.to_dsn(url))
    try:
        quarters = await conn.fetch(
            "SELECT kpi, axis, member, fiscal_year, COUNT(*) AS n, "
            "string_agg(DISTINCT source, ',') AS sources "
            "FROM derived.quarterly_kpis WHERE company_id = $1 GROUP BY 1, 2, 3, 4",
            company,
        )
        years = await conn.fetch(
            "SELECT kpi, axis, member, fiscal_year FROM derived.yearly_kpis "
            "WHERE company_id = $1",
            company,
        )
        guidance = await conn.fetch(
            "SELECT kpi, axis, member, fiscal_year FROM derived.kpi_guidance "
            "WHERE company_id = $1",
            company,
        )
        first_release = await conn.fetchval(FIRST_RELEASE, company)
    finally:
        await conn.close()

    held: dict = collections.defaultdict(dict)
    sources: dict = collections.defaultdict(set)
    for r in quarters:
        key = (r["kpi"], r["axis"], r["member"])
        held[key][r["fiscal_year"]] = r["n"]
        sources[key].update(r["sources"].split(","))
    yearly: dict = collections.defaultdict(set)
    for r in years:
        yearly[(r["kpi"], r["axis"], r["member"])].add(r["fiscal_year"])
    guided: dict = collections.defaultdict(set)
    for r in guidance:
        guided[(r["kpi"], r["axis"], r["member"])].add(r["fiscal_year"])

    # Guided years count too: a Q4 release guides the next year, and a KPI
    # may have guidance only.
    every = [y for series in held.values() for y in series]
    every += [y for series in yearly.values() for y in series]
    every += [y for series in guided.values() for y in series]
    if not every:
        return f"Company {company} has no KPI rows."
    start = since or min(every)
    end = max(every)
    span = list(range(start, end + 1))

    keys = set(held) | set(yearly) | set(guided)
    by_kpi: dict = collections.defaultdict(list)
    for key in keys:
        if kpis is None or key[0] in kpis:
            by_kpi[key[0]].append(key)

    width = max([len(k[2] or "company") for ks in by_kpi.values() for k in ks] + [10])
    width = min(width, 32)
    lines = [
        f"Company {company}, fiscal years {start}-{end}"
        f" (first stored release: {first_release})",
        f"{'':{width}}  {_header(span)}",
    ]
    for kpi in sorted(by_kpi):
        lines.append(f"\n{kpi}")
        for key in sorted(by_kpi[kpi], key=lambda k: (k[2] != "", k[1], k[2])):
            name = (key[2] or "company")[:width]
            if key in held:
                row = "".join(_cell(held[key].get(y, 0)) for y in span)
                label = ",".join(sorted(sources[key]))
                lines.append(f"{name:{width}}  {row}  q {label}")
            if key in yearly:
                row = "".join("Y" if y in yearly[key] else "·" for y in span)
                lines.append(f"{'  year':{width}}  {row}")
            if key in guided:
                row = "".join("g" if y in guided[key] else "·" for y in span)
                lines.append(f"{'  guidance':{width}}  {row}")
    return "\n".join(lines)


def main(argv: Optional[Sequence[str]] = None) -> None:
    load_dotenv()
    parser = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    parser.add_argument("company", type=int)
    parser.add_argument("--kpis", help="Comma-separated KPI keys (default all)")
    parser.add_argument("--since", type=int, help="First fiscal year shown")
    args = parser.parse_args(argv)
    kpis = {k.strip() for k in args.kpis.split(",")} if args.kpis else None
    print(asyncio.run(grid(db.database_url_from_env(), args.company, kpis, args.since)))


if __name__ == "__main__":
    main()
