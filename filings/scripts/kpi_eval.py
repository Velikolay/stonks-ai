"""Score the model tier against documents whose facts were checked by hand.

Usage:
    python -m filings.scripts.kpi_eval [--model NAME] [--base-url URL] [-v]

``filings/kpis/golden/documents.csv`` lists stored documents and the KPIs
each is asked about; ``facts.csv`` lists every fact those documents state
for those KPIs. Each document goes through the same path as
``kpi_propose`` (:func:`filings.kpis.proposals.candidates`), and what the
checks keep is compared with the golden facts:

- **precision**: kept proposals that are golden facts. A wrong one here is
  a row a reviewer has to catch.
- **recall**: golden facts that were kept.
- **model time** and requests, so a prompt or model that is more careful
  but three times slower shows as that.

Use it to compare prompts (bump ``PROMPT_VERSION``), checks and models: run
it before and after. An ``optional`` golden fact is one a document states
loosely ("nearly 100 billion hours"); finding it or not counts for nothing.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import logging
import os
import sys
from collections import defaultdict
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional, Sequence

import asyncpg
from dotenv import load_dotenv

from filings.documents.store import BlobStore
from filings.documents.text import document_text
from filings.kpis import llm
from filings.kpis.proposals import Candidate, candidates
from filings.refresh.io import db
from filings.scripts.kpi_propose import calendar_of, series_of, specs_of

logger = logging.getLogger(__name__)

GOLDEN = Path(__file__).resolve().parents[1] / "kpis" / "golden"
#: A proposal within this share of a golden amount states the same figure.
TOLERANCE = Decimal("0.005")


def _read(path: Path) -> list[dict[str, str]]:
    with open(path, encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def _number(text: Optional[str]) -> Optional[Decimal]:
    return Decimal(text) if text not in (None, "") else None


def _close(a: Optional[Decimal], b: Optional[Decimal]) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return abs(a - b) <= TOLERANCE * abs(b)


def period_of(candidate: Candidate) -> str:
    p = candidate.proposal
    if p.fiscal_half:
        return f"H{p.fiscal_half}"
    return f"Q{p.fiscal_quarter}" if p.fiscal_quarter else "FY"


def matches(candidate: Candidate, fact: dict[str, str]) -> bool:
    """The kept proposal states the golden fact: KPI, kind, period, amounts."""
    p = candidate.proposal
    return (
        p.kpi == fact["kpi"]
        and p.kind == fact["kind"]
        and p.fiscal_year == int(fact["fiscal_year"])
        and period_of(candidate) == fact["period"]
        and _close(candidate.value, _number(fact["value"]))
        and _close(candidate.low, _number(fact["low"]))
        and _close(candidate.high, _number(fact["high"]))
    )


def score(
    kept: Sequence[Candidate], facts: Sequence[dict[str, str]]
) -> tuple[int, list[Candidate], list[dict[str, str]]]:
    """(right, wrong proposals, missed facts) for one document.

    Two proposals of one fact count once; an optional fact is neither a
    hit nor a miss, and a proposal of it is not wrong.
    """
    found: set[int] = set()
    wrong = []
    for candidate in kept:
        hit = next((i for i, f in enumerate(facts) if matches(candidate, f)), None)
        if hit is None:
            wrong.append(candidate)
        else:
            found.add(hit)
    required = [i for i, f in enumerate(facts) if not f.get("optional")]
    right = sum(1 for i in required if i in found)
    missed = [facts[i] for i in required if i not in found]
    return right, wrong, missed


def _describe(candidate: Candidate) -> str:
    p = candidate.proposal
    amount = (
        f"{candidate.low}..{candidate.high}"
        if candidate.low is not None
        else str(candidate.value)
    )
    return (
        f"{p.kind} {p.kpi} FY{p.fiscal_year} {period_of(candidate)} {amount} "
        f'"{p.quote[:110]}"'
    )


async def run(args: argparse.Namespace) -> int:
    documents = _read(GOLDEN / "documents.csv")
    facts_by_url: dict[str, list[dict[str, str]]] = defaultdict(list)
    for fact in _read(GOLDEN / "facts.csv"):
        facts_by_url[fact["source_url"]].append(fact)
    if args.only:
        documents = [d for d in documents if args.only in d["set"]]
    conn = await asyncpg.connect(db.to_dsn(db.database_url_from_env()))
    store = BlobStore()
    model = args.model or os.getenv("KPI_LLM_MODEL") or "local"
    ask = llm.CachedAsk(llm.openai_ask(args.base_url, model), model)
    totals: dict[str, dict[str, Any]] = defaultdict(lambda: defaultdict(int))
    stats: dict[str, int] = {}
    try:
        for doc in documents:
            company_id = int(doc["company_id"])
            row = await conn.fetchrow(
                "SELECT sha256, content_type, document_type, published_date "
                "FROM source_documents WHERE company_id = $1 AND url = $2",
                company_id,
                doc["source_url"],
            )
            data = store.get(row["sha256"]) if row else None
            if row is None or data is None:
                print(f"NOT STORED: {doc['source_url']}", file=sys.stderr)
                continue
            name = await conn.fetchval(
                "SELECT name FROM companies WHERE id = $1", company_id
            )
            wanted = set(doc["kpis"].split(";")) if doc["kpis"] else None
            specs = await specs_of(conn, company_id, wanted)
            calendar = await calendar_of(conn, company_id)
            series = await series_of(conn, company_id)
            full_text = document_text(data, row["content_type"])
            found = await asyncio.to_thread(
                candidates,
                ask,
                name,
                specs,
                row["published_date"],
                full_text,
                calendar,
                stats,
                frozenset(),
                series,
            )
            kept = [c for c in found if not c.dropped]
            facts = facts_by_url.get(doc["source_url"], [])
            right, wrong, missed = score(kept, facts)
            # Proposals the checks dropped that were in fact golden: what
            # the checks cost in recall.
            lost = sum(
                1
                for c in found
                if c.dropped and any(_loose(c, f) for f in facts if not f["optional"])
            )
            for key in (doc["set"], "ALL"):
                t = totals[key]
                t["documents"] += 1
                t["proposed"] += len(found)
                t["kept"] += len(kept)
                t["wrong"] += len(wrong)
                t["right"] += right
                t["golden"] += right + len(missed)
                t["lost"] += lost
            if args.verbose:
                print(f"\n{row['published_date']} {doc['source_url']}")
                for c in found:
                    mark = (
                        "DROP " + (c.dropped or "")
                        if c.dropped
                        else ("WRONG" if c in wrong else "ok")
                    )
                    print(f"   [{mark}] {_describe(c)}")
                for f in missed:
                    print(
                        f"   [MISSED] {f['kind']} {f['kpi']} FY{f['fiscal_year']} "
                        f"{f['period']} {f['value'] or f['low'] + '..' + f['high']}"
                    )
    finally:
        await conn.close()
    print(
        f"\nmodel {model}, prompt v{llm.PROMPT_VERSION}: "
        f"{stats.get('sentences', 0)} candidate sentences in "
        f"{stats.get('requests', 0)} requests, "
        f"{stats.get('unusable', 0)} unusable facts, {stats.get('failed', 0)} failed"
    )
    if ask.misses:
        print(
            f"{ask.misses} answered now in {ask.seconds:.0f}s of model time "
            f"({ask.seconds / ask.misses:.1f}s each); {ask.hits} from the cache"
        )
    else:
        print(f"all {ask.hits} answers from the cache (no timing)")
    header = (
        f"{'set':<22}{'docs':>5}{'proposed':>9}{'kept':>6}{'right':>6}"
        f"{'wrong':>6}{'golden':>7}{'precision':>10}{'recall':>8}{'lost':>6}"
    )
    print(header)
    for key in sorted(totals, key=lambda k: (k == "ALL", k)):
        t = totals[key]
        precision = (t["kept"] - t["wrong"]) / t["kept"] if t["kept"] else None
        recall = t["right"] / t["golden"] if t["golden"] else None
        print(
            f"{key:<22}{t['documents']:>5}{t['proposed']:>9}{t['kept']:>6}"
            f"{t['right']:>6}{t['wrong']:>6}{t['golden']:>7}"
            f"{_percent(precision):>10}{_percent(recall):>8}{t['lost']:>6}"
        )
    return 0


def _loose(candidate: Candidate, fact: dict[str, str]) -> bool:
    """A dropped proposal that names a golden fact's KPI, kind and period."""
    p = candidate.proposal
    return (
        p.kpi == fact["kpi"]
        and p.kind == fact["kind"]
        and p.fiscal_year == int(fact["fiscal_year"])
        and period_of(candidate) == fact["period"]
    )


def _percent(value: Optional[float]) -> str:
    return "-" if value is None else f"{100 * value:.0f}%"


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--only", help="Run the golden sets whose name contains this")
    parser.add_argument("--base-url", help="Default KPI_LLM_BASE_URL")
    parser.add_argument("--model", help="Default KPI_LLM_MODEL")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.WARNING)
    load_dotenv()
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
