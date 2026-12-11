"""Bulk review of a company's prose facts (raw.kpi_prose_facts).

The procedure is in ../SKILL.md (review-kpi-proposals). Run from the repository
root with the venv's Python; DATABASE_URL comes from .env.

    review_facts.py triage --companies 7,11 --out DIR [--all]
        Every undecided fact (--all: decided ones too) with its evidence, to
        DIR/facts.jsonl: is the quote in the stored document, what the
        tables and the statements print for the slot, what other prose
        facts say for it. Prints counts by company and by evidence.

    review_facts.py group DIR [--batch 400]
        Groups the facts that make the same claim (company, KPI, cut, kind,
        period, value, sentence) into DIR/groups.jsonl, and splits the groups
        into DIR/batch-NN.jsonl for reviewers, one company's KPIs together.

    review_facts.py doc FACT_ID [--before 1500] [--after 300]
        A fact's quote in its document, with the text before it: the heading,
        the paragraph's label, the bullet it hangs from.

    review_facts.py apply DIR DECISIONS.jsonl [--by agent:review] [--write]
        Reads reviewer decisions, one JSON object a line:
        {"group": "g00012", "status": "rejected", "reason": "part", "why": "..."}
        or {"ids": [8152, 8154], "status": "accepted"}. Checks every reason
        against facts_store.REASONS and every group against DIR/groups.jsonl,
        prints what would be decided, and decides only with --write.
"""

from __future__ import annotations

import argparse
import asyncio
import collections
import json
import os
import re
import sys
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional

sys.path.insert(0, os.getcwd())

import asyncpg  # noqa: E402
from dotenv import load_dotenv  # noqa: E402

from filings.documents.store import BlobStore  # noqa: E402
from filings.documents.text import document_text  # noqa: E402
from filings.kpis import facts_store  # noqa: E402
from filings.refresh.io import db  # noqa: E402

#: Two figures within this share of each other are the same figure: a
#: release's "$3.2 billion" beside a table's 3,213 million.
SAME = Decimal("0.01")


def _close(a: Optional[Decimal], b: Optional[Decimal], share: Decimal = SAME) -> bool:
    if a is None or b is None:
        return False
    return abs(a - b) <= abs(b) * share + Decimal("0.006")


def _flat(text: str) -> str:
    return " ".join(text.replace("’", "'").replace("“", '"').replace("”", '"').split())


async def _connect() -> asyncpg.Connection:
    load_dotenv()
    return await asyncpg.connect(db.to_dsn(db.database_url_from_env()))


def _slot(r: Any) -> tuple:
    months = r["period_months"] or (12 if r["fiscal_quarter"] is None else 3)
    return (r["kpi"], r["member"] or "", r["fiscal_year"], r["fiscal_quarter"], months)


async def triage(companies: list[int], out: Path, everything: bool) -> None:
    conn = await _connect()
    status = "" if everything else "AND d.status IS NULL"
    facts = await conn.fetch(
        "SELECT p.*, coalesce(d.status, 'proposed') AS status, d.reason, "
        "s.sha256, s.content_type, s.document_type, s.published_date "
        "FROM raw.kpi_prose_facts p "
        "LEFT JOIN review.kpi_fact_decisions d ON d.fact_key = p.fact_key "
        "LEFT JOIN docs.source_documents s "
        "ON s.company_id = p.company_id AND s.url = p.source_url "
        f"WHERE p.company_id = ANY($1::int[]) {status} "
        "ORDER BY p.company_id, p.kpi, p.fiscal_year, p.fiscal_quarter",
        companies,
    )
    # What the tables print for each slot: undimensioned rows are the
    # company's figure, member rows a segment's.
    tables = collections.defaultdict(list)
    for r in await conn.fetch(
        "SELECT company_id, kpi, member, fiscal_year, fiscal_quarter, period_months, "
        "value, source_url FROM derived.kpi_facts_normalized "
        "WHERE source IN ('table', 'company_facts') AND company_id = ANY($1::int[])",
        companies,
    ):
        tables[(r["company_id"], *_slot(r))].append(r["value"])
    # The statement tables' figure for the KPIs they supply (revenue, margins,
    # operating and net income, EPS, operating cash flow), quarters and years.
    anchors = {}
    for r in await conn.fetch(
        "SELECT company_id, kpi, fiscal_year, "
        "CASE WHEN period_months = 3 THEN fiscal_quarter END AS fiscal_quarter, value "
        "FROM derived.kpi_facts_normalized WHERE source = 'statement' "
        "AND source_type = 'reported' AND axis = '' "
        "AND period_months IN (3, 12) AND company_id = ANY($1::int[])",
        companies,
    ):
        anchors[(r["company_id"], r["kpi"], r["fiscal_year"], r["fiscal_quarter"])] = r[
            "value"
        ]
    await conn.close()

    peers = collections.defaultdict(list)
    for f in facts:
        peers[(f["company_id"], *_slot(f), f["kind"])].append(f)
    store = BlobStore()
    texts: dict[str, str] = {}
    out.mkdir(parents=True, exist_ok=True)
    counts: collections.Counter = collections.Counter()
    with open(out / "facts.jsonl", "w") as fh:
        for f in facts:
            sha = f["sha256"]
            if sha and sha not in texts:
                try:
                    texts[sha] = _flat(document_text(store.get(sha), f["content_type"]))
                except Exception as e:  # a document the store lost
                    texts[sha] = ""
                    print(f"document {f['source_url']}: {e}", file=sys.stderr)
            text = texts.get(sha, "")
            grounded = bool(text) and _flat(f["quote"])[:120] in text
            value = f["value"] if f["value"] is not None else f["low"]
            table = (
                tables.get((f["company_id"], *_slot(f)))
                if f["kind"] == "actual"
                else None
            )
            anchor = (
                anchors.get(
                    (f["company_id"], f["kpi"], f["fiscal_year"], f["fiscal_quarter"])
                )
                if f["kind"] == "actual" and not f["member"]
                else None
            )
            others = [
                p
                for p in peers[(f["company_id"], *_slot(f), f["kind"])]
                if p["id"] != f["id"]
            ]
            agree = sum(
                1
                for p in others
                if _close(p["value"] if p["value"] is not None else p["low"], value)
            )
            evidence = {
                "grounded": grounded,
                "table": [float(v) for v in table[:3]] if table else None,
                "table_agrees": any(_close(value, v) for v in table) if table else None,
                "xbrl": float(anchor) if anchor is not None else None,
                "xbrl_agrees": (
                    _close(value, anchor, Decimal("0.02"))
                    if anchor is not None
                    else None
                ),
                "peers_agree": agree,
                "peers_disagree": len(others) - agree,
            }
            if not grounded:
                verdict = "quote not found"
            elif evidence["table_agrees"] or evidence["xbrl_agrees"]:
                verdict = "backed"
            elif evidence["table"] or evidence["xbrl"] is not None:
                verdict = "contradicted"
            elif agree:
                verdict = "peers agree"
            else:
                verdict = "unbacked"
            counts[(f["company_id"], verdict)] += 1
            row = {
                "id": f["id"],
                "company_id": f["company_id"],
                "kpi": f["kpi"],
                "member": f["member"],
                "kind": f["kind"],
                "fiscal_year": f["fiscal_year"],
                "fiscal_quarter": f["fiscal_quarter"],
                "period_months": f["period_months"],
                "value": str(f["value"]) if f["value"] is not None else None,
                "low": str(f["low"]) if f["low"] is not None else None,
                "high": str(f["high"]) if f["high"] is not None else None,
                "issued_date": str(f["issued_date"]),
                "document_type": f["document_type"],
                "source_url": f["source_url"],
                "quote": f["quote"],
                "status": f["status"],
                "reason": f["reason"],
                "evidence": evidence,
                "verdict": verdict,
            }
            fh.write(json.dumps(row) + "\n")
    print(f"{len(facts)} facts -> {out / 'facts.jsonl'}")
    for (company, verdict), n in sorted(counts.items()):
        print(f"  company {company:>3}  {verdict:<16} {n}")


def _claim(f: dict) -> tuple:
    amount = f["value"] or f"{f['low']}..{f['high']}"
    return (
        f["company_id"],
        f["kpi"],
        f["member"] or "",
        f["kind"],
        f["fiscal_year"],
        f["fiscal_quarter"],
        f["period_months"],
        amount,
        _flat(f["quote"]).lower(),
    )


def group(folder: Path, batch: int) -> None:
    facts = [json.loads(line) for line in open(folder / "facts.jsonl")]
    claims: dict[tuple, list[dict]] = collections.defaultdict(list)
    for f in facts:
        claims[_claim(f)].append(f)
    groups = []
    for n, (_, members) in enumerate(
        sorted(
            claims.items(), key=lambda kv: (kv[0][0], kv[0][1], kv[0][4], str(kv[0][5]))
        ),
        1,
    ):
        first = members[0]
        groups.append(
            {
                "group": f"g{n:05d}",
                "ids": [m["id"] for m in members],
                **{
                    k: first[k]
                    for k in (
                        "company_id",
                        "kpi",
                        "member",
                        "kind",
                        "fiscal_year",
                        "fiscal_quarter",
                        "period_months",
                        "value",
                        "low",
                        "high",
                        "quote",
                        "verdict",
                        "evidence",
                    )
                },
                "documents": sorted({m["source_url"] for m in members}),
                "status": sorted({m["status"] for m in members}),
            }
        )
    with open(folder / "groups.jsonl", "w") as fh:
        for g in groups:
            fh.write(json.dumps(g) + "\n")
    # Batches keep a company's KPI together, so one reviewer sees a series.
    batches: list[list[dict]] = [[]]
    for (company, kpi), items in _by(groups, ("company_id", "kpi")).items():
        if batches[-1] and len(batches[-1]) + len(items) > batch:
            batches.append([])
        batches[-1].extend(items)
    for i, items in enumerate(batches, 1):
        with open(folder / f"batch-{i:02d}.jsonl", "w") as fh:
            for g in items:
                fh.write(json.dumps(g) + "\n")
    verdicts = collections.Counter(g["verdict"] for g in groups)
    print(
        f"{len(facts)} facts in {len(groups)} groups, {len(batches)} batches in {folder}"
    )
    print("  " + ", ".join(f"{v} {n}" for v, n in verdicts.most_common()))


def _by(rows: list[dict], keys: tuple) -> dict:
    out: dict = collections.defaultdict(list)
    for r in rows:
        out[tuple(r[k] for k in keys)].append(r)
    return out


async def show(fact_id: int, before: int, after: int) -> None:
    conn = await _connect()
    r = await conn.fetchrow(
        "SELECT p.*, s.sha256, s.content_type, s.document_type, s.published_date "
        "FROM raw.kpi_prose_facts p JOIN docs.source_documents s "
        "ON s.company_id = p.company_id AND s.url = p.source_url WHERE p.id = $1",
        fact_id,
    )
    await conn.close()
    if r is None:
        sys.exit(f"no fact {fact_id} with a stored document")
    text = " ".join(
        document_text(BlobStore().get(r["sha256"]), r["content_type"]).split()
    )
    quote = " ".join(r["quote"].split())
    print(
        f"{r['kpi']} {r['member'] or ''} {r['kind']} FY{r['fiscal_year']} "
        f"Q{r['fiscal_quarter']} = {r['value'] if r['value'] is not None else (r['low'], r['high'])}"
    )
    print(f"{r['document_type']} {r['published_date']} {r['source_url']}")
    # The whole quote first: a company and a segment sentence often open
    # alike ("Google revenues ...", "Paid Clicks - ..."), and the first 60
    # characters found the wrong one.
    at = text.find(quote)
    if at < 0:
        at = text.find(quote[:60])
    if at < 0:
        print("QUOTE NOT FOUND verbatim; quote:", quote)
        return
    print(
        text[max(0, at - before) : at]
        + " >>>"
        + text[at : at + len(quote)]
        + "<<< "
        + text[at + len(quote) : at + len(quote) + after]
    )


async def apply(folder: Path, decisions: Path, by: str, write: bool) -> None:
    groups = {
        g["group"]: g for g in (json.loads(x) for x in open(folder / "groups.jsonl"))
    }
    plan: dict[tuple[str, str], list[int]] = collections.defaultdict(list)
    errors = []
    for n, line in enumerate(open(decisions), 1):
        if not line.strip():
            continue
        d = json.loads(line)
        status, reason = d.get("status"), d.get("reason") or ""
        if status not in facts_store.DECIDED:
            errors.append(f"line {n}: status {status!r}")
            continue
        if status == "rejected" and reason not in facts_store.REASONS:
            errors.append(
                f"line {n}: reason {reason!r} is not one of {facts_store.REASONS}"
            )
            continue
        if "group" in d:
            if d["group"] not in groups:
                errors.append(f"line {n}: no group {d['group']}")
                continue
            ids = groups[d["group"]]["ids"]
        else:
            ids = d.get("ids") or []
        plan[(status, reason if status == "rejected" else "")].extend(ids)
    if errors:
        sys.exit("\n".join(errors))
    seen: collections.Counter = collections.Counter(
        i for ids in plan.values() for i in ids
    )
    twice = [i for i, n in seen.items() if n > 1]
    if twice:
        sys.exit(f"facts decided twice: {twice[:20]}")
    for (status, reason), ids in sorted(plan.items()):
        print(f"{status:<9} {reason:<12} {len(ids)} facts")
    if not write:
        print("dry run: pass --write to decide")
        return
    conn = await _connect()
    for (status, reason), ids in plan.items():
        done = await facts_store.decide(conn, ids, status, by, reason)
        print(f"decided {done} {status} {reason}".rstrip())
    await conn.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = parser.add_subparsers(dest="command", required=True)
    t = sub.add_parser("triage")
    t.add_argument("--companies", required=True)
    t.add_argument("--out", required=True, type=Path)
    t.add_argument("--all", action="store_true", help="decided facts too")
    g = sub.add_parser("group")
    g.add_argument("folder", type=Path)
    g.add_argument("--batch", type=int, default=400, help="groups a batch")
    d = sub.add_parser("doc")
    d.add_argument("fact_id", type=int)
    d.add_argument("--before", type=int, default=1500)
    d.add_argument("--after", type=int, default=300)
    a = sub.add_parser("apply")
    a.add_argument("folder", type=Path)
    a.add_argument("decisions", type=Path)
    a.add_argument("--by", default="agent:review")
    a.add_argument("--write", action="store_true")
    args = parser.parse_args()
    if args.command == "triage":
        ids = [int(c) for c in re.split(r"[,\s]+", args.companies) if c]
        asyncio.run(triage(ids, args.out, args.all))
    elif args.command == "group":
        group(args.folder, args.batch)
    elif args.command == "doc":
        asyncio.run(show(args.fact_id, args.before, args.after))
    else:
        asyncio.run(apply(args.folder, args.decisions, args.by, args.write))


if __name__ == "__main__":
    main()
