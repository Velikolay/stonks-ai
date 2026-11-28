"""Propose KPI facts and guidance from prose documents with a local model.

Usage:
    python -m filings.scripts.kpi_propose --companies 6,7 [--types transcript,letter]
        [--since 2023-01-01] [--dry-run]

For each stored transcript, set of prepared remarks, letter, CFO commentary
and release (outlook paragraphs only), the model proposes figures for the
company's KPIs. A proposal is kept only when its quote is in the document
and its numbers are in its quote (:mod:`filings.kpis.grounding`). It is
written to ``migrations/data/kpi-extracted-facts.csv``
as ``proposed``, to be checked at its ``source_url`` and set to ``accepted``
or ``rejected`` by hand. A result that a table cell already prints is
skipped: the table's figure is exact and wins anyway.

Rows already in the CSV (same KPI, kind, period, issue date and source) are
not written twice. Run ``make overrides-load`` and ``make refresh STAGES=kpi``
after reviewing.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import logging
import os
import re
import sys
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional, Sequence

import asyncpg
from dotenv import load_dotenv

from filings.documents.store import BlobStore
from filings.documents.text import document_text
from filings.kpis import llm
from filings.kpis.grounding import grounded, value_in_units
from filings.refresh.io import db
from filings.scripts.seed_overrides import KPI_FACTS_CSV

logger = logging.getLogger(__name__)

PROSE_TYPES = (
    "transcript",
    "remarks",
    "letter",
    "commentary",
    "release",
    "deck",
    "report",
)
COLUMNS = [
    "id",
    "company_id",
    "kpi",
    "axis",
    "member",
    "kind",
    "fiscal_year",
    "fiscal_quarter",
    "value",
    "low",
    "high",
    "issued_date",
    "source_url",
    "quote",
    "status",
    "method",
    "period_months",
]
#: The opening of a release: headline, highlights and the CEO's remarks.
RELEASE_LEAD_CHARS = 9000
_OUTLOOK = re.compile(r"outlook|guidance|expect|anticipate|forecast", re.I)


def outlook_passages(text: str, window: int = 3000) -> str:
    """The parts of a release around outlook words; releases are mostly tables."""
    spans: list[tuple[int, int]] = []
    for m in _OUTLOOK.finditer(text):
        start, end = max(0, m.start() - 500), min(len(text), m.start() + window)
        if spans and start <= spans[-1][1]:
            spans[-1] = (spans[-1][0], max(spans[-1][1], end))
        else:
            spans.append((start, end))
    return "\n...\n".join(text[a:b] for a, b in spans)


def read_rows(path: Path = KPI_FACTS_CSV) -> list[dict[str, str]]:
    if not path.exists():
        return []
    with open(path, encoding="utf-8") as handle:
        return list(csv.DictReader(handle))


def write_rows(rows: list[dict[str, Any]], path: Path = KPI_FACTS_CSV) -> None:
    with open(path, "w", encoding="utf-8", newline="") as handle:
        # "\n" as the other override CSVs end their lines, so a diff shows new rows only.
        writer = csv.DictWriter(handle, fieldnames=COLUMNS, lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {c: ("" if row.get(c) is None else row[c]) for c in COLUMNS}
            )


def _key(row: dict[str, Any]) -> tuple:
    return (
        str(row["company_id"]),
        row["kpi"],
        row["kind"],
        str(row["fiscal_year"]),
        str(row.get("fiscal_quarter") or ""),
        str(row.get("period_months") or ""),
        str(row["issued_date"]),
        row["source_url"],
    )


async def _corroborating(
    conn: asyncpg.Connection, company_id: int
) -> dict[tuple, Decimal]:
    rows = await conn.fetch(
        "SELECT kpi, fiscal_year, fiscal_quarter, period_months, value "
        "FROM kpi_facts_normalized WHERE company_id = $1 AND NOT is_duplicate "
        "AND source = 'table'",
        company_id,
    )
    out = {}
    for r in rows:
        quarter = None if r["period_months"] == 12 else r["fiscal_quarter"]
        out[(r["kpi"], r["fiscal_year"], quarter)] = r["value"]
    return out


async def run(args: argparse.Namespace) -> int:
    conn = await asyncpg.connect(db.to_dsn(db.database_url_from_env()))
    store = BlobStore()
    model = args.model or os.getenv("KPI_LLM_MODEL") or "local"
    ask = llm.CachedAsk(llm.openai_ask(args.base_url, model), model)
    existing = read_rows()
    keys = {_key(r) for r in existing}
    next_id = max((int(r["id"]) for r in existing if r.get("id")), default=0) + 1
    added: list[dict[str, Any]] = []
    dropped = covered = 0
    # Fewer KPIs make a shorter prompt and a faster, more careful answer.
    wanted = set(args.kpis.split(",")) if args.kpis else None
    try:
        companies = [int(c) for c in args.companies.split(",")]
        for company_id in companies:
            name = await conn.fetchval(
                "SELECT name FROM companies WHERE id = $1", company_id
            )
            defs = await conn.fetch(
                "SELECT DISTINCT ON (kpi) kpi, label, unit, aggregation, description "
                "FROM kpi_definitions WHERE company_id IN (0, $1) "
                "ORDER BY kpi, company_id DESC",
                company_id,
            )
            specs = [
                llm.KpiSpec(
                    r["kpi"],
                    r["label"],
                    r["unit"],
                    r["aggregation"],
                    r["description"] or "",
                )
                for r in defs
                if wanted is None or r["kpi"] in wanted
            ]
            if not specs:
                continue
            units = {spec.kpi: spec.unit for spec in specs}
            known = await _corroborating(conn, company_id)
            documents = await conn.fetch(
                "SELECT id, url, sha256, content_type, document_type, published_date, "
                "fiscal_year, fiscal_quarter FROM source_documents "
                "WHERE company_id = $1 AND document_type = ANY($2::text[]) "
                "AND NOT is_image_only AND content_type IN ('html', 'pdf', 'text') "
                "AND published_date >= $3 AND published_date <= $4 "
                "ORDER BY published_date",
                company_id,
                args.types.split(","),
                args.since,
                args.until,
            )
            for doc in documents:
                data = store.get(doc["sha256"])
                if data is None:
                    continue
                text = document_text(data, doc["content_type"])
                if doc["document_type"] in ("release", "deck"):
                    # A release is mostly tables, which the parser reads. Its
                    # prose is the highlights it opens with and its outlook.
                    text = (
                        text[:RELEASE_LEAD_CHARS]
                        + "\n...\n"
                        + outlook_passages(text[RELEASE_LEAD_CHARS:])
                    )
                if len(text) < 200:
                    continue
                period = (
                    f"fiscal {doc['fiscal_year']} Q{doc['fiscal_quarter']}"
                    if doc["fiscal_year"] and doc["fiscal_quarter"]
                    else "the latest fiscal quarter ended before publication"
                )
                full_text = document_text(data, doc["content_type"])
                proposals = await asyncio.to_thread(
                    lambda: list(
                        llm.propose(
                            ask,
                            name,
                            specs,
                            period,
                            doc["published_date"].isoformat(),
                            text,
                        )
                    )
                )
                for p in proposals:
                    percent = units[p.kpi] == "percent"
                    why = grounded(
                        p.quote,
                        full_text,
                        (p.value, p.low, p.high),
                        p.scale,
                        percent,
                    )
                    if why:
                        dropped += 1
                        logger.info("Dropped %s %s: %s", p.kpi, p.quote[:80], why)
                        continue
                    # The quote's own number and scale, not the model's.
                    scaled = {
                        k: (
                            value_in_units(v, p.scale, p.quote, percent)
                            if v is not None
                            else None
                        )
                        for k, v in (
                            ("value", p.value),
                            ("low", p.low),
                            ("high", p.high),
                        )
                    }
                    status = "proposed"
                    if (
                        p.kind == "actual"
                        and (p.kpi, p.fiscal_year, p.fiscal_quarter) in known
                    ):
                        # A table already prints this result, exactly;
                        # prose only repeats it, usually rounded.
                        covered += 1
                        continue
                    row = {
                        "id": next_id,
                        "company_id": company_id,
                        "kpi": p.kpi,
                        "axis": "",
                        "member": "",
                        "kind": p.kind,
                        "fiscal_year": p.fiscal_year,
                        # A half is the six months closing Q2 or Q4.
                        "fiscal_quarter": (
                            2 * p.fiscal_half if p.fiscal_half else p.fiscal_quarter
                        ),
                        "period_months": 6 if p.fiscal_half else None,
                        **scaled,
                        "issued_date": doc["published_date"].isoformat(),
                        "source_url": doc["url"],
                        "quote": p.quote,
                        "status": status,
                        "method": f"llm:{model}:v{llm.PROMPT_VERSION}",
                    }
                    if _key(row) in keys:
                        continue
                    keys.add(_key(row))
                    added.append(row)
                    next_id += 1
    finally:
        await conn.close()
    print(
        f"{len(added)} new rows to review, {dropped} ungrounded proposals "
        f"dropped, {covered} results skipped that a table already prints"
    )
    if args.dry_run:
        for r in added:
            period = f"FY{r['fiscal_year']}" + (
                f" H{r['fiscal_quarter'] // 2}"
                if r["period_months"] == 6
                else f" Q{r['fiscal_quarter']}" if r["fiscal_quarter"] else ""
            )
            amount = (
                f"{r['low']}..{r['high']}" if r["low"] is not None else str(r["value"])
            )
            print(
                f"  [{r['status']}] {r['kind']:8} {r['kpi']:28} {period:10} "
                f"{amount}\n      \"{r['quote']}\"\n      {r['source_url']}"
            )
    elif added:
        write_rows([*existing, *added])
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--companies", required=True)
    parser.add_argument("--types", default=",".join(PROSE_TYPES))
    parser.add_argument("--since", type=date.fromisoformat, default=date(2000, 1, 1))
    parser.add_argument("--until", type=date.fromisoformat, default=date(2100, 1, 1))
    parser.add_argument(
        "--kpis", help="Comma-separated KPI keys to look for (default: all)"
    )
    parser.add_argument("--base-url", help="Default KPI_LLM_BASE_URL")
    parser.add_argument("--model", help="Default KPI_LLM_MODEL")
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING)
    load_dotenv()
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
