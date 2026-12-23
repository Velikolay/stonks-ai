"""Whether the extractor finds the facts of kpi-manual-facts.csv now.

A manual row is a gap in the extractor until shown otherwise. For each one:

--offline   is its sentence a candidate the model is shown (free)?
(default)   run the production ``candidates()`` path on its document, with
            the whole catalog, and say whether the fact is found, dropped by
            a check (and why), skipped by the model, or found at another
            value. ``--count`` answers from the cache only, to count the
            requests a live run needs.

A fact found at its slot and value can be deleted from the CSV; then
``kpi-propose`` (which skips slots a manual row holds) proposes it.
The slot here ignores axis and member: a manual fact on an axis the
model cannot write (Alphabet's paid clicks on ``Property``) reads "found"
when the model finds the company's figure, so check the member first.

    PYTHONPATH=. venv/bin/python .claude/skills/fix-kpis/scripts/manual_facts_audit.py \
        --offline [--companies 2,15] [--kpis employees] [--methods manual,pattern] [--out f.json]
"""

from __future__ import annotations

import argparse
import asyncio
import json
import re
from collections import Counter, defaultdict
from decimal import Decimal

import asyncpg
from dotenv import load_dotenv

from filings.core import db
from filings.documents.store import BlobStore
from filings.documents.text import document_text
from filings.kpis import llm
from filings.kpis.proposals import (
    annual_report,
    candidates,
    covered_kpis,
    in_years,
    reported_period,
)
from filings.kpis.segments import company_segments
from filings.scripts.kpi_propose import (
    PROSE_TYPES,
    calendar_of,
    names_of,
    series_of,
    specs_of,
    table_forecasts,
    table_results,
    table_values,
)


def norm(s: str) -> str:
    return re.sub(r"\s+", " ", s).strip().lower()


def overlaps(quote: str, text: str) -> bool:
    q, t = norm(quote), norm(text)
    if not q or not t:
        return False
    if q in t or t in q:
        return True
    # A long sentence is cut into windows: share a 60-character run.
    probe = q[: min(60, len(q))]
    return probe in t or q[-60:] in t


def same_value(target: dict, c) -> bool:
    def close(a, b):
        if a is None or b is None:
            return False
        a, b = Decimal(a), Decimal(b)
        return abs(a - b) <= max(abs(b) * Decimal("0.005"), Decimal("0.0001"))

    if target["value"] is not None:
        return close(c.value, target["value"]) or close(c.low, target["value"])
    return close(c.low, target["low"]) and close(c.high, target["high"])


def same_slot(target: dict, p) -> bool:
    if p.kpi != target["kpi"] or p.kind != target["kind"]:
        return False
    if p.fiscal_year != target["fiscal_year"]:
        return False
    tq = target["fiscal_quarter"]
    if target.get("period_months") == 6:
        return p.fiscal_half == tq // 2
    if target.get("period_months") == 9:
        return p.months == 9 and p.fiscal_quarter == tq
    return p.fiscal_quarter == tq and not p.months


async def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--offline", action="store_true")
    ap.add_argument("--companies")
    ap.add_argument("--kpis")
    ap.add_argument("--out")
    ap.add_argument(
        "--count", action="store_true", help="cache only: count uncached requests"
    )
    ap.add_argument("--methods")
    args = ap.parse_args()
    load_dotenv()
    store = BlobStore()
    conn = await asyncpg.connect(db.to_dsn(db.database_url_from_env()))
    rows = [
        dict(r)
        for r in await conn.fetch(
            "SELECT company_id, kpi, kind, fiscal_year, fiscal_quarter, period_months, value, low, high, "
            "issued_date::text, source_url, quote, method FROM config.kpi_manual_facts"
        )
    ]
    if args.companies:
        keep = {int(c) for c in args.companies.split(",")}
        rows = [r for r in rows if r["company_id"] in keep]
    if args.methods:
        keep_m = set(args.methods.split(","))
        rows = [r for r in rows if r["method"] in keep_m]
    if args.kpis:
        keep_k = set(args.kpis.split(","))
        rows = [r for r in rows if r["kpi"] in keep_k]
    by_doc = defaultdict(list)
    for r in rows:
        by_doc[(r["company_id"], r["source_url"])].append(r)

    ask = None
    verify_ask = None
    if not args.offline:
        import os

        model = os.getenv("KPI_LLM_MODEL") or ""
        if args.count:

            def offline(prompt, schema):
                raise RuntimeError("not cached")

            ask = llm.CachedAsk(offline, model)
        else:
            ask = llm.CachedAsk(llm.openai_ask(None, model), model)
        verify_ask = llm.verifier_ask(ask, None)

    results = []
    ctx = {}
    total: Counter = Counter()
    for (cid, url), targets in sorted(
        by_doc.items(), key=lambda kv: (kv[0][0], kv[1][0]["issued_date"])
    ):
        if cid not in ctx:
            name, aliases = await names_of(conn, cid)
            known = await table_values(conn, cid)
            ctx[cid] = dict(
                name=name,
                aliases=aliases,
                specs=await specs_of(conn, cid),
                calendar=await calendar_of(conn, cid),
                known=known,
                quarters=table_results(known),
                forecasts=await table_forecasts(conn, cid),
                series=await series_of(conn, cid),
                known_segments=await company_segments(conn, cid),
            )
        c = ctx[cid]
        doc = await conn.fetchrow(
            "SELECT sha256, content_type, published_date, document_type, form_type "
            "FROM docs.source_documents "
            "WHERE company_id=$1 AND url=$2",
            cid,
            url,
        )
        text = document_text(store.get(doc["sha256"]), doc["content_type"])
        published = doc["published_date"]
        reported = reported_period(c["calendar"], published)
        specs_in = in_years(c["specs"], reported[0] if reported else published.year)
        covered = covered_kpis(c["calendar"], published, c["quarters"])
        segs = c["known_segments"].of_year(reported[0] if reported else published.year)
        found_snips = llm.snippets(text, specs_in, covered, segs)
        in_text = {}
        for t in targets:
            in_text[id(t)] = overlaps(t["quote"], text)
        cands = []
        if not args.offline:
            tally: dict[str, int] = {}
            cands = await asyncio.to_thread(
                candidates,
                ask,
                c["name"],
                c["specs"],
                published,
                text,
                c["calendar"],
                tally,
                c["quarters"],
                c["series"],
                aliases=c["aliases"],
                printed=c["known"].keys(),
                forecast=c["forecasts"].get(url, frozenset()),
                verify_ask=verify_ask,
                segments=segs,
                lines=c["known_segments"].lines,
                segment_names=c["known_segments"].names,
                annual=annual_report(doc["form_type"], doc["document_type"]),
            )
            total.update(tally)
        for t in targets:
            shown_any = [s for s in found_snips if overlaps(t["quote"], s.text)]
            shown_kpi = [s for s in shown_any if t["kpi"] in s.kpis]
            outcome = None
            detail = ""
            if not in_text[id(t)]:
                outcome, detail = "quote not in text", ""
            elif not shown_kpi:
                outcome = "not shown"
                detail = (
                    (
                        "shown for "
                        + ",".join(sorted({k for s in shown_any for k in s.kpis}))
                    )
                    if shown_any
                    else ("kpi covered by table" if t["kpi"] in covered else "")
                )
            if not args.offline and outcome is None:
                slot = [x for x in cands if same_slot(t, x.proposal)]
                good = [x for x in slot if x.dropped is None and same_value(t, x)]
                if good:
                    outcome = "found"
                elif [x for x in slot if x.dropped and same_value(t, x)]:
                    x = [x for x in slot if x.dropped and same_value(t, x)][0]
                    outcome, detail = "dropped", x.dropped
                elif slot:
                    outcome = "other value"
                    detail = "; ".join(
                        f"{x.value or x.low}-{x.high} {x.dropped or 'kept'}"
                        for x in slot
                    )
                else:
                    same_q = [
                        x for x in cands if overlaps(t["quote"], x.proposal.quote)
                    ]
                    outcome = "skipped"
                    detail = "; ".join(
                        f"{x.proposal.kpi} {x.proposal.kind} {x.proposal.fiscal_year}Q{x.proposal.fiscal_quarter} "
                        f"{x.value or x.low} {x.dropped or 'kept'}"
                        for x in same_q
                    )
            if outcome is None:
                outcome = "shown"
            if doc["document_type"] not in PROSE_TYPES:
                # A default kpi-propose run never reads this document: only
                # one with TYPES= naming its type finds the fact.
                detail = "; ".join(
                    filter(None, [detail, f"TYPES={doc['document_type']} only"])
                )
            results.append(
                dict(
                    company_id=cid,
                    kpi=t["kpi"],
                    kind=t["kind"],
                    year=t["fiscal_year"],
                    quarter=t["fiscal_quarter"],
                    method=t["method"],
                    date=t["issued_date"],
                    outcome=outcome,
                    detail=detail,
                    quote=t["quote"][:160],
                    url=url,
                )
            )
    await conn.close()
    cnt = Counter((r["company_id"], r["kpi"], r["outcome"]) for r in results)
    for k, v in sorted(cnt.items()):
        print(*k, v, sep=" | ")
    if args.out:
        json.dump(results, open(args.out, "w"), indent=1, default=str)
    if ask is not None:
        print("extraction cache hits", ask.hits, "misses", ask.misses, dict(total))
        for line in llm.usage_lines(ask, verify_ask):
            print(line)


if __name__ == "__main__":
    asyncio.run(main())
