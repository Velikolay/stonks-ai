"""Whole-system score on the golden documents (production mode).

Recall: a required golden fact is recovered when the model keeps it (the
production kpi-eval run) or the KPI tables show that slot from a table or a
calculation, not a prose fact, at its value (guidance: a table of the golden
document itself). Precision: the model's kept facts (kpi-eval's counts) plus
the table values read from the golden documents that land on a labelled slot.
Usage (repository root): python .claude/skills/improve-kpi-extraction/scripts/whole_system.py dev|test RUN.json
RUN.json is a `kpi-eval --production --out` file of the same split.
"""

import collections
import csv
import json
import math
import os
import sys

import psycopg2

split, run = sys.argv[1], sys.argv[2]
docs = {
    r["source_url"]: r
    for r in csv.DictReader(open("filings/kpis/golden/documents.csv"))
    if r["split"] == split
}
conn = psycopg2.connect(os.environ["DATABASE_URL"].replace("+psycopg", ""))
cur = conn.cursor()
cur.execute(
    "select url, published_date, company_id from docs.source_documents where url = any(%s)",
    (list(docs),),
)
pub = {u: (d, c) for u, d, c in cur.fetchall()}
urls = [u for u in docs if u in pub and pub[u][0].year >= 2008]
cur.execute("select distinct kpi from config.kpi_definitions where aggregation='stock'")
stock = {k for (k,) in cur.fetchall()}


def per(fq, months):
    return {3: f"Q{fq}", 12: "FY", 6: f"H{1 if fq == 2 else 2}"}.get(months)


def norm(k, p):
    return "FY" if k in stock and p == "Q4" else p


def same(a, b):
    return abs(a - b) <= max(abs(b) * 0.01, 0.006)


def matches(table, label):
    if same(table, label):
        return True
    if table == 0:
        return False
    e = math.floor(math.log10(abs(table)))
    return any(
        abs(round(table / 10 ** (e - d + 1)) * 10 ** (e - d + 1) - label)
        <= abs(label) * 1e-9
        for d in range(1, 5)
    )


gold = collections.defaultdict(list)
for f in csv.DictReader(open("filings/kpis/golden/facts.csv")):
    if f["source_url"] in urls:
        gold[f["source_url"]].append(f)
companies = sorted({pub[u][1] for u in urls})
from_doc = collections.defaultdict(list)
cur.execute(
    """select company_id, kpi, member, fiscal_year, fiscal_quarter, period_months, value, source_url from derived.kpi_facts_normalized
  where source in ('table', 'company_facts') and not is_duplicate and company_id = any(%s)""",
    (companies,),
)
for c, k, mem, fy, fq, m, v, u in cur.fetchall():
    p = per(fq, m)
    if p and u in gold:
        from_doc[u].append((k, mem, "actual", fy, norm(k, p), float(v), None))
cur.execute(
    """select company_id, kpi, member, fiscal_year, fiscal_quarter, period_months from derived.kpi_facts_normalized
  where source='extracted' and not is_duplicate and company_id = any(%s)""",
    (companies,),
)
prose = {
    (c, k, mem, fy, norm(k, per(fq, m)))
    for c, k, mem, fy, fq, m in cur.fetchall()
    if per(fq, m)
}
shown = {}
for sql, period in [
    (
        "select company_id, kpi, member, fiscal_year, fiscal_quarter, value from derived.quarterly_kpis",
        lambda q: f"Q{q}",
    ),
    (
        "select company_id, kpi, member, fiscal_year, fiscal_half, value from derived.half_yearly_kpis",
        lambda h: f"H{h}",
    ),
    (
        "select company_id, kpi, member, fiscal_year, 0, value from derived.yearly_kpis",
        lambda _: "FY",
    ),
]:
    cur.execute(sql + " where company_id = any(%s)", (companies,))
    for c, k, mem, fy, q, v in cur.fetchall():
        key = (c, k, mem, fy, norm(k, period(q)))
        if key not in prose and key not in shown:
            shown[key] = float(v)
cur.execute(
    """select source_url, kpi, member, fiscal_year, fiscal_quarter, low, high, point from derived.kpi_guidance
  where source='table' and source_url = any(%s)""",
    (urls,),
)
for u, k, mem, fy, fq, lo, hi, pt in cur.fetchall():
    v = float(lo if lo is not None else pt)
    h = float(hi if hi is not None else v)
    from_doc[u].append((k, mem, "guidance", fy, f"Q{fq}" if fq else "FY", v, h))
out = json.load(open(run))
model = {(o["url"], o["key"]): o["status"] for o in out["outcomes"]}


def okey(f):
    cut = f" [{f['member']}]" if f.get("member") else ""
    return f"{f['kpi']}{cut} {f['kind']} FY{f['fiscal_year']} {f['period']} {f['value'] or f['low'] + '..' + f['high']}"


def gmatch(f, kind, v, h):
    if kind == "actual":
        return bool(f["value"]) and matches(v, float(f["value"]))
    if f["low"]:
        return same(v, float(f["low"])) and same(h, float(f["high"]))
    return bool(f["value"]) and same(v, float(f["value"]))


R = collections.Counter()
T = collections.Counter()
groups = collections.defaultdict(collections.Counter)
for u in urls:
    c = pub[u][1]
    slots = collections.defaultdict(list)
    for f in gold[u]:
        slots[
            (
                f["kpi"],
                f.get("member") or "",
                f["kind"],
                int(f["fiscal_year"]),
                norm(f["kpi"], f["period"]),
            )
        ].append(f)
    doc_guid = {
        (k, mem, fy, p): (v, h)
        for (k, mem, kind, fy, p, v, h) in from_doc[u]
        if kind == "guidance"
    }
    for k, mem, kind, fy, p, v, h in from_doc[u]:
        fs = slots.get((k, mem, kind, fy, p))
        if not fs:
            T["unlabelled"] += 1
        elif any(gmatch(f, kind, v, h) for f in fs):
            T["right"] += 1
        else:
            T["wrong"] += 1
    for f in gold[u]:
        if (f["optional"] or "").lower() in ("1", "true", "yes"):
            continue
        mem = f.get("member") or ""
        key = (f["kpi"], mem, int(f["fiscal_year"]), norm(f["kpi"], f["period"]))
        by_model = model.get((u, okey(f))) == "right"
        if f["kind"] == "actual":
            v = shown.get((c,) + key)
            by_table = v is not None and gmatch(f, "actual", v, None)
        else:
            g = doc_guid.get(key)
            by_table = g is not None and gmatch(f, "guidance", *g)
        grp = (
            "segments"
            if mem
            else (
                "guidance"
                if f["kind"] == "guidance"
                else (
                    "GAAP anchors"
                    if f["kpi"] in ("revenue", "operating_income", "net_income")
                    else "other results"
                )
            )
        )
        for g_ in ("ALL", grp):
            groups[g_]["required"] += 1
            groups[g_]["either"] += by_model or by_table
            groups[g_]["model"] += by_model
            groups[g_]["table"] += by_table
t = out["totals"]["ALL"]
kept, wrong = t["kept"], t["wrong"]
prec = (kept - wrong + T["right"]) / (kept + T["right"] + T["wrong"])
print(f"{split}: {len(urls)} documents")
for g_, n in sorted(groups.items(), key=lambda x: x[0] != "ALL"):
    print(
        f"  {g_:<14} recall {n['either']/n['required']:6.1%} of {n['required']:>5}  (model {n['model']}, tables {n['table']})"
    )
print(
    f"  precision {prec:.1%}  (model kept {kept}, wrong {wrong}; table values on labelled slots right {T['right']}, wrong {T['wrong']}, unlabelled {T['unlabelled']})"
)
