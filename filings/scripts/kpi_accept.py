"""Accept proposed KPI facts that need no reader, and leave the rest for review.

    python -m filings.scripts.kpi_accept --companies 4,6 [--kind guidance] [--write]

A proposal from ``kpi-propose`` reaches the KPI tables only once accepted.
Most of a company's guidance is stated plainly in its own releases, and
the hand-checked pilots found the model's mistakes concentrated in call
transcripts, where each speaker covers one segment. So a proposal is
accepted by rule when both hold:

- it was read from a document the company wrote as a whole: a release,
  prepared remarks, a CFO commentary, a shareholder letter or a deck, not
  a transcript;
- its figure is unambiguous: an explicit range ("$37.0 billion to $38.5
  billion"), or the same figure for the same period in two documents.

Every other proposal stays ``proposed`` for a reader, on the KPI page with
``?review=1``. Without ``--write`` the run only reports what it would
accept; with it, each gets an ``accepted`` decision in
``review.kpi_fact_decisions``, marked ``rule:kpi-accept``.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import sys
from collections import defaultdict
from decimal import Decimal, InvalidOperation
from typing import Any, Optional, Sequence

import asyncpg
from dotenv import load_dotenv

from filings.kpis import facts_store
from filings.refresh.io import db

logger = logging.getLogger(__name__)

#: Documents a company writes as a whole; a transcript is people talking.
TRUSTED_TYPES = frozenset({"release", "remarks", "commentary", "letter", "deck"})
#: How the decisions of this rule are marked, so they can be told from a
#: reader's and taken back together if the rule proves wrong.
DECIDED_BY = "rule:kpi-accept"
#: Two prints of one figure agree within this share.
SAME_FIGURE = Decimal("0.005")


def _number(value: Any) -> Optional[Decimal]:
    if value is None or value == "":
        return None
    try:
        return Decimal(str(value))
    except InvalidOperation:
        return None


def _amounts(row: dict[str, Any]) -> tuple[Optional[Decimal], ...]:
    return (_number(row["value"]), _number(row["low"]), _number(row["high"]))


def _close(a: Optional[Decimal], b: Optional[Decimal]) -> bool:
    if a is None or b is None:
        return a is b
    return abs(a - b) <= SAME_FIGURE * max(abs(a), abs(b), Decimal(1))


def _slot(row: dict[str, Any]) -> tuple:
    return (
        int(row["company_id"]),
        row["kpi"],
        row.get("axis") or "",
        row.get("member") or "",
        row["kind"],
        row["fiscal_year"],
        row["fiscal_quarter"] or "",
        row.get("period_months") or "",
    )


def corroborated(rows: Sequence[dict[str, Any]]) -> set[int]:
    """Indexes of rows whose figure another document prints for the same slot.

    A rejected row corroborates nothing: a figure misread twice is not
    confirmed by its own second reading.
    """
    by_slot: dict[tuple, list[int]] = defaultdict(list)
    for i, r in enumerate(rows):
        if r.get("status") != "rejected":
            by_slot[_slot(r)].append(i)
    out = set()
    for members in by_slot.values():
        for i in members:
            mine = _amounts(rows[i])
            for j in members:
                if j == i or rows[j]["source_url"] == rows[i]["source_url"]:
                    continue
                if all(_close(a, b) for a, b in zip(mine, _amounts(rows[j]))):
                    out.add(i)
                    break
    return out


def acceptable(
    rows: Sequence[dict[str, Any]],
    document_type: dict[str, str],
    companies: set[int],
    kind: str,
) -> list[int]:
    """Indexes of proposed rows the rule accepts."""
    agreed = corroborated(rows)
    out = []
    for i, r in enumerate(rows):
        if r["status"] != "proposed" or r["kind"] != kind:
            continue
        if int(r["company_id"]) not in companies:
            continue
        if document_type.get(r["source_url"]) not in TRUSTED_TYPES:
            continue
        ranged = _number(r["low"]) is not None and _number(r["high"]) is not None
        if ranged or i in agreed:
            out.append(i)
    return out


async def _run(companies: set[int], kind: str, write: bool) -> int:
    conn = await asyncpg.connect(db.to_dsn(db.database_url_from_env()))
    try:
        rows = await facts_store.load(conn, companies, kind)
        types = {
            r["url"]: r["document_type"]
            for r in await conn.fetch(
                "SELECT url, document_type FROM docs.source_documents "
                "WHERE company_id = ANY($1::int[])",
                list(companies),
            )
        }
        accepted = acceptable(rows, types, companies, kind)
        by_company: dict[int, int] = defaultdict(int)
        for i in accepted:
            by_company[rows[i]["company_id"]] += 1
        left: dict[int, int] = defaultdict(int)
        for r in rows:
            if r["status"] == "proposed":
                left[r["company_id"]] += 1
        for company in sorted(companies):
            print(
                f"company {company}: {by_company[company]} accepted by rule, "
                f"{left[company] - by_company[company]} left for review"
            )
        if write and accepted:
            count = await facts_store.decide(
                conn, [rows[i]["id"] for i in accepted], "accepted", DECIDED_BY
            )
            print(f"{count} facts accepted")
        elif accepted:
            print("Dry run: pass --write to accept them")
    finally:
        await conn.close()
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--companies", required=True)
    parser.add_argument("--kind", default="guidance", choices=("guidance", "actual"))
    parser.add_argument("--write", action="store_true")
    args = parser.parse_args(argv)
    load_dotenv()
    companies = {int(c) for c in args.companies.split(",")}
    return asyncio.run(_run(companies, args.kind, args.write))


if __name__ == "__main__":
    sys.exit(main())
