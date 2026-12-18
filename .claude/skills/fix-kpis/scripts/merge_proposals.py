"""Validate per-company KPI catalog proposals and merge them into the repo CSVs.

    python merge_proposals.py <proposals-dir> check   # validate only
    python merge_proposals.py <proposals-dir> write   # validate, then merge

Run from the repository root. The proposals directory holds, per company:
company-<id>-definitions.csv, -mappings.csv (id blank), -golden-facts.csv,
optionally -golden-facts-remove.csv (facts.csv rows to delete) and
-mapping-edits.csv (existing mapping rows by id), plus definition-edits-*.csv
(existing definition rows, replaced by company and key). See
references/catalog-building.md.

Rows are written back with the csv module, which round-trips these files
byte for byte, so the diff shows only real changes. Each company's rows go
to its own folder (migrations/data/companies/<ticker>/), and only the
companies a proposal touches are rewritten; a new mapping takes the next
id of its company's block.
"""

import csv
import re
import sys
from collections import defaultdict
from pathlib import Path

REPO = Path.cwd()
sys.path.insert(0, str(REPO))
from filings.core import override_files  # noqa: E402

GOLDEN = REPO / "filings/kpis/golden"
PROPOSALS = Path(sys.argv[1]) if len(sys.argv) > 1 else Path("proposals")

DEF_COLS = [
    "company_id",
    "kpi",
    "label",
    "category",
    "unit",
    "aggregation",
    "check_prints",
    "quote_pattern",
    "description",
    "from_year",
    "to_year",
    "statement",
    "statement_label",
    "display_order",
]
MAP_COLS = [
    "id",
    "company_id",
    "kpi",
    "row_pattern",
    "path_pattern",
    "document_type",
    "axis",
    "member",
    "scale",
    "weight",
    "from_period",
    "to_period",
    "column_kind",
    "description",
    "column_pattern",
]
FACT_COLS = [
    "source_url",
    "kpi",
    "kind",
    "fiscal_year",
    "period",
    "value",
    "low",
    "high",
    "optional",
    "quote",
    "member",
]
CATEGORIES = {"operating", "engagement", "retention", "non_gaap", "anchor"}
AGGREGATIONS = {"flow", "stock", "rate", "average"}
# Units in use; a new one is a warning, not an error. Only percent and usd are
# special-cased by the KPI stage.
UNITS = {
    "usd",
    "percent",
    "count",
    "usd_per_share",
    "hours",
    "ratio",
    "days",
    "gwh",
    "mw",
}


def read(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def norm(row, cols):
    return {c: (row.get(c) or "").strip() for c in cols}


def main(mode):
    defs = override_files.read_rows("kpi-definitions.csv")
    maps = override_files.read_rows("kpi-mappings.csv")
    facts = read(GOLDEN / "facts.csv")
    golden_docs = {
        (r["source_url"], r["company_id"]) for r in read(GOLDEN / "documents.csv")
    }
    globals_ = {r["kpi"] for r in defs if r["company_id"] == "0"}
    existing = {(r["company_id"], r["kpi"]) for r in defs}
    errors, warnings = [], []
    new_defs, new_maps, new_facts = [], [], []

    for path in sorted(PROPOSALS.glob("company-*-definitions.csv")) + sorted(
        PROPOSALS.glob("definition-edits-*.csv")
    ):
        rows = [norm(r, DEF_COLS) for r in read(path)]
        m = re.search(r"company-(\d+)-", path.name)
        cid = m.group(1) if m else None
        keys = set()
        for r in rows:
            cid_row = r["company_id"]
            where = f"{path.name}:{r['kpi']}"
            if cid and r["company_id"] != cid:
                errors.append(f"{where}: company_id {r['company_id']} != {cid}")
            cid_row = r["company_id"]
            if not re.fullmatch(r"[a-z][a-z0-9_]*", r["kpi"]):
                errors.append(f"{where}: key not snake_case")
            if r["kpi"] in keys:
                errors.append(f"{where}: duplicate key")
            keys.add(r["kpi"])
            if (cid_row, r["kpi"]) in existing:
                warnings.append(f"{where}: replaces an existing company row")
            if r["kpi"] in globals_:
                warnings.append(
                    f"{where}: overrides the global definition for this company"
                )
            if r["category"] not in CATEGORIES:
                errors.append(f"{where}: category {r['category']}")
            if r["aggregation"] not in AGGREGATIONS:
                errors.append(f"{where}: aggregation {r['aggregation']}")
            if r["unit"] not in UNITS:
                warnings.append(f"{where}: unit {r['unit']} is new")
            for field in ("label", "description"):
                if not r[field]:
                    errors.append(f"{where}: {field} empty")
            try:
                re.compile(r["quote_pattern"], re.I)
            except re.error as e:
                errors.append(f"{where}: quote_pattern {e}")
        new_defs += rows

    mapped = {
        (re.search(r"company-(\d+)-", p.name).group(1), r["kpi"])
        for p in PROPOSALS.glob("company-*-mappings.csv")
        for r in read(p)
    }
    mapped |= {(r["company_id"], r["kpi"]) for r in maps}
    for r in new_defs:
        if not r["quote_pattern"] and (r["company_id"], r["kpi"]) not in mapped:
            errors.append(
                f"{r['company_id']}:{r['kpi']}: no quote_pattern and no mapping, so nothing reads it"
            )
    defined = {(r["company_id"], r["kpi"]) for r in defs + new_defs} | {
        ("*", k) for k in globals_
    }
    for path in sorted(PROPOSALS.glob("company-*-mappings.csv")):
        cid = re.search(r"company-(\d+)-", path.name).group(1)
        for r in (norm(r, MAP_COLS) for r in read(path)):
            where = f"{path.name}:{r['kpi']}:{r['row_pattern']}"
            if r["company_id"] != cid:
                errors.append(f"{where}: company_id")
            if (
                r["kpi"] != "ignore"
                and (cid, r["kpi"]) not in defined
                and ("*", r["kpi"]) not in defined
            ):
                errors.append(f"{where}: kpi not defined")
            for field in ("row_pattern", "path_pattern"):
                try:
                    re.compile(r[field], re.I)
                except re.error as e:
                    errors.append(f"{where}: {field} {e}")
            if r["column_kind"] not in ("", "period", "yoy"):
                errors.append(f"{where}: column_kind")
            if bool(r["axis"]) != bool(r["member"]):
                errors.append(f"{where}: axis and member go together")
            new_maps.append(r)

    new_keys = {
        (r["company_id"], r["kpi"])
        for r in new_defs
        if (r["company_id"], r["kpi"]) not in existing
    }
    for path in sorted(PROPOSALS.glob("company-*-golden-facts.csv")):
        cid = re.search(r"company-(\d+)-", path.name).group(1)
        for r in (norm(r, FACT_COLS) for r in read(path)):
            where = f"{path.name}:{r['kpi']}:{r['fiscal_year']}{r['period']}"
            if (r["source_url"], cid) not in golden_docs:
                errors.append(f"{where}: not a golden document of company {cid}")
            if (cid, r["kpi"]) not in new_keys:
                warnings.append(f"{where}: not a new company key")
            if r["kind"] not in ("actual", "guidance"):
                errors.append(f"{where}: kind")
            if r["period"] not in ("Q1", "Q2", "Q3", "Q4", "FY", "H1", "H2"):
                errors.append(f"{where}: period")
            if not (r["value"] or (r["low"] and r["high"])):
                errors.append(f"{where}: no value")
            if not r["quote"]:
                errors.append(f"{where}: no quote")
            new_facts.append(r)

    edits = {}
    ids = {r["id"] for r in maps}
    for path in sorted(PROPOSALS.glob("company-*-mapping-edits.csv")):
        for r in read(path):
            if r["id"] not in ids:
                errors.append(f"{path.name}: id {r['id']} not in kpi-mappings.csv")
            edits[r["id"]] = norm(r, MAP_COLS)
    removals = set()
    for path in sorted(PROPOSALS.glob("company-*-golden-facts-remove.csv")):
        for r in read(path):
            removals.add(fact_key(r))
    present = {fact_key(r) for r in facts}
    already = [f for f in new_facts if fact_key(f) in present]
    if already and len(already) == len(new_facts):
        errors.append(
            "every proposed golden fact is already in facts.csv: this set was merged before"
        )
    elif already:
        errors.append(f"{len(already)} proposed golden facts are already in facts.csv")
    for k in removals - present:
        errors.append(f"removal not found in facts.csv: {k[:5]}")
    print(f"mapping edits {len(edits)}, golden removals {len(removals)}")
    print(
        f"definitions {len(new_defs)}, mappings {len(new_maps)}, golden facts {len(new_facts)}"
    )
    for w in warnings:
        print("warn ", w)
    for e in errors:
        print("ERROR", e)
    if errors or mode != "write":
        return 1 if errors else 0

    taken = [int(r["id"]) for r in maps]
    for r in new_maps:
        r["id"] = str(override_files.next_id(int(r["company_id"]), taken))
        taken.append(int(r["id"]))
    replaced = {(r["company_id"], r["kpi"]) for r in new_defs}
    defs = [r for r in defs if (r["company_id"], r["kpi"]) not in replaced] + new_defs
    maps = [edits.get(r["id"], r) for r in maps] + new_maps
    touched = (
        {r["company_id"] for r in new_defs}
        | {r["company_id"] for r in new_maps}
        | {r["company_id"] for r in edits.values()}
    )
    for name, cols, rows in (
        ("kpi-definitions.csv", DEF_COLS, defs),
        ("kpi-mappings.csv", MAP_COLS, maps),
    ):
        by_company = defaultdict(list)
        for r in rows:
            by_company[r["company_id"]].append(r)
        for company in sorted(touched, key=int):
            if by_company[company]:
                target = override_files.path(name, int(company))
                target.parent.mkdir(parents=True, exist_ok=True)
                write(target, cols, by_company[company])
    facts = [r for r in facts if fact_key(r) not in removals]
    write(GOLDEN / "facts.csv", FACT_COLS, facts + new_facts)
    print("written")
    return 0


def fact_key(row):
    """A golden fact's identity: every column but optional and quote."""
    return tuple((row.get(c) or "").strip() for c in FACT_COLS[:8])


def write(path, cols, rows):
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols, lineterminator="\n")
        w.writeheader()
        for r in rows:
            w.writerow({c: r.get(c, "") for c in cols})


if __name__ == "__main__":
    sys.exit(main(sys.argv[2] if len(sys.argv) > 2 else "check"))
