"""A company's KPI coverage as a grid: one character per fiscal year.

    make kpi-grid COMPANY_ID=15 [KPIS=a,b] [SINCE=2009]
    python -m filings.scripts.kpi_grid 15 [--kpis a,b] [--since 2009]

For every KPI of the company, one line per series (the company, then each
segment), one character per fiscal year from the earliest year any series
holds or is guided for to the latest:

    4 3 2 1   quarters the series holds that year
    ·         none
    Y         a row in yearly_kpis (on the "year" line)
    g         guidance issued for that year or one of its quarters

It shows what a reader of the KPI page sees, all at once, so a late start,
an early stop, a gap, a segment that is missing or thinner than its
siblings, a year missing beside four quarters and guidance that stops all
show without a query. Diagnostic 19 lists the same shortfalls as rows; the
procedure is the fix-kpis skill's "Completeness pass".
"""

from __future__ import annotations

import argparse
import asyncio
import collections
from typing import Any, Iterable, Mapping, Optional, Sequence

import asyncpg
from dotenv import load_dotenv

from filings.core import db

QUARTERS = """
SELECT kpi, axis, member, fiscal_year, COUNT(*) AS n,
       string_agg(DISTINCT source, ',') AS sources
FROM derived.quarterly_kpis
WHERE company_id = $1
GROUP BY 1, 2, 3, 4
"""

YEARS = """
SELECT kpi, axis, member, fiscal_year FROM derived.yearly_kpis WHERE company_id = $1
"""

GUIDANCE = """
SELECT kpi, axis, member, fiscal_year FROM derived.kpi_guidance WHERE company_id = $1
"""

FIRST_RELEASE = """
SELECT MIN(published_date)
FROM docs.source_documents
WHERE company_id = $1 AND document_type IN ('release', 'letter')
"""

#: The narrowest and widest name column: wide enough for "  guidance".
MIN_WIDTH = 10
MAX_WIDTH = 32

Row = Mapping[str, Any]
Key = tuple[str, str, str]


def _cell(count: int) -> str:
    return str(count) if count else "·"


def _header(years: Sequence[int]) -> str:
    """Every fifth year written out, starting over its own column."""
    marks = [" "] * len(years)
    for i, year in enumerate(years):
        if year % 5 == 0:
            for j, ch in enumerate(str(year)):
                if i + j < len(marks):
                    marks[i + j] = ch
    return "".join(marks)


def _key(row: Row) -> Key:
    return row["kpi"], row["axis"], row["member"]


def render(
    company: int,
    quarters: Iterable[Row],
    years: Iterable[Row],
    guidance: Iterable[Row],
    first_release: Optional[object] = None,
    kpis: Optional[set[str]] = None,
    since: Optional[int] = None,
) -> str:
    """The grid of the rows the three queries return."""
    held: dict[Key, dict[int, int]] = collections.defaultdict(dict)
    sources: dict[Key, set[str]] = collections.defaultdict(set)
    for r in quarters:
        held[_key(r)][r["fiscal_year"]] = r["n"]
        sources[_key(r)].update(r["sources"].split(","))
    yearly: dict[Key, set[int]] = collections.defaultdict(set)
    for r in years:
        yearly[_key(r)].add(r["fiscal_year"])
    guided: dict[Key, set[int]] = collections.defaultdict(set)
    for r in guidance:
        guided[_key(r)].add(r["fiscal_year"])

    # Guided years count too: a Q4 release guides the next year, and a KPI
    # may have guidance only.
    every = [y for table in (held, yearly, guided) for s in table.values() for y in s]
    if not every:
        return f"Company {company} has no KPI rows."
    start = since or min(every)
    end = max(every)
    span = list(range(start, end + 1))

    by_kpi: dict[str, list[Key]] = collections.defaultdict(list)
    for key in set(held) | set(yearly) | set(guided):
        if kpis is None or key[0] in kpis:
            by_kpi[key[0]].append(key)

    names = [len(k[2] or "company") for ks in by_kpi.values() for k in ks]
    width = min(max(names + [MIN_WIDTH]), MAX_WIDTH)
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


async def grid(
    url: str, company: int, kpis: Optional[set[str]], since: Optional[int]
) -> str:
    conn = await asyncpg.connect(db.to_dsn(url))
    try:
        quarters = await conn.fetch(QUARTERS, company)
        years = await conn.fetch(YEARS, company)
        guidance = await conn.fetch(GUIDANCE, company)
        first_release = await conn.fetchval(FIRST_RELEASE, company)
    finally:
        await conn.close()
    return render(company, quarters, years, guidance, first_release, kpis, since)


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
