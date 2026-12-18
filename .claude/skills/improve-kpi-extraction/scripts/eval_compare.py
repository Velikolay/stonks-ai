"""Compare `make kpi-eval` runs (their --out files) the way a tuning round needs.

Run from the repository root:

    eval_compare.py totals RUN...            kpi-eval's own precision and recall
    eval_compare.py diff BASE NEW            every fact fixed and broken, and the
                                             net per company
    eval_compare.py split RUN --since REV    company KPIs added after git REV
                                             apart from the rest
    eval_compare.py stages RUN [BASE]        errors counted by stage, company and
                                             KPI, with no sentence text: safe for
                                             the held-out test split

Precision in `totals` is kpi-eval's: (kept - wrong) / kept, which credits a kept
fact that matches an optional label. `split` can only count required facts,
right / (right + wrong), so its precision reads lower; compare slices with
slices and totals with totals, never one with the other.
"""

from __future__ import annotations

import argparse
import collections
import csv
import io
import json
import re
import subprocess
import sys
from pathlib import Path

GOLDEN = Path("filings/kpis/golden/documents.csv")
#: The catalog before December 2026 was one file; since, one per company.
DEFINITIONS = "migrations/data/kpi-definitions.csv"
DEFINITION_FILES = "migrations/data/companies/*/kpi-definitions.csv"


def _load(path: str) -> dict:
    return json.loads(Path(path).read_text())


def _company() -> dict[str, str]:
    return {r["source_url"]: r["company_id"] for r in csv.DictReader(GOLDEN.open())}


def _outcomes(path: str) -> dict[tuple[str, str], str]:
    return {(o["url"], o["key"]): o["status"] for o in _load(path)["outcomes"]}


def totals(runs: list[str]) -> None:
    for run in runs:
        t = _load(run)["totals"]["ALL"]
        kept, wrong, right, golden = t["kept"], t["wrong"], t["right"], t["golden"]
        precision = (kept - wrong) / kept if kept else float("nan")
        recall = right / golden if golden else float("nan")
        print(
            f"{Path(run).stem:<32} precision {precision:6.1%}  recall {recall:6.1%}"
            f"  right {right:>5}  wrong {wrong:>4}  golden {golden:>5}"
        )


def _moved(before: str, after: str) -> str:
    """'fixed', 'broken' or '' for one fact between two runs."""
    if after == "right" and before != "right":
        return "fixed"
    if before.startswith("wrong") and not after.startswith("wrong"):
        return "fixed"
    if before == "right" and after != "right":
        return "broken"
    if after.startswith("wrong") and not before.startswith("wrong"):
        return "broken"
    return ""


def diff(base: str, new: str) -> None:
    company = _company()
    a, b = _outcomes(base), _outcomes(new)
    net: collections.Counter = collections.Counter()
    lines = []
    for key in sorted(set(a) | set(b)):
        before, after = a.get(key, "-"), b.get(key, "-")
        moved = _moved(before, after)
        if not moved:
            continue
        who = company.get(key[0], "?")
        net[(who, moved)] += 1
        sign = "+" if moved == "fixed" else "-"
        lines.append(
            f"  {sign} {who:>3} {key[1][:60]:<60} {before[:30]} -> {after[:50]}"
        )
    print("\n".join(lines))
    fixed = sum(v for (_, m), v in net.items() if m == "fixed")
    broken = sum(v for (_, m), v in net.items() if m == "broken")
    print(f"fixed {fixed}, broken {broken}")
    for who in sorted({w for w, _ in net}, key=lambda w: (len(w), w)):
        print(
            f"  company {who:>3}: fixed {net[(who, 'fixed')]}, broken {net[(who, 'broken')]}"
        )


def _company_keys(text: str) -> set[tuple[str, str]]:
    rows = csv.DictReader(io.StringIO(text))
    return {(r["company_id"], r["kpi"]) for r in rows if r["company_id"] != "0"}


def _definitions_at(commit: str) -> str:
    """Every company's catalog rows at ``commit``, header once per file."""
    names = subprocess.run(
        ["git", "ls-tree", "-r", "--name-only", commit, "migrations/data"],
        capture_output=True,
        text=True,
        check=True,
    ).stdout.split()
    paths = [n for n in names if Path(n).match(DEFINITION_FILES)] or [DEFINITIONS]
    texts = [
        subprocess.run(
            ["git", "show", f"{commit}:{p}"], capture_output=True, text=True, check=True
        ).stdout
        for p in paths
    ]
    return _joined(texts)


def _definitions_now() -> str:
    paths = sorted(Path().glob(DEFINITION_FILES)) or [Path(DEFINITIONS)]
    return _joined([p.read_text() for p in paths])


def _joined(texts: list) -> str:
    """One CSV of several files of one header: the header once, each file
    ended by a newline, so a file without one does not run into the next."""
    if not texts:
        return ""
    ended = [t if t.endswith("\n") or not t else t + "\n" for t in texts]
    return ended[0] + "".join(
        t.split("\n", 1)[1] if "\n" in t else "" for t in ended[1:]
    )


def split(run: str, since: str) -> None:
    old = _definitions_at(since)
    added = _company_keys(_definitions_now()) - _company_keys(old)
    company = _company()
    sides = {"new": collections.Counter(), "existing": collections.Counter()}
    for o in _load(run)["outcomes"]:
        side = (
            "new"
            if (company.get(o["url"]), o["key"].split()[0]) in added
            else "existing"
        )
        sides[side][o["status"].split(":")[0]] += 1
    for side, c in sides.items():
        right, wrong, missed = c["right"], c["wrong"], c["missed"]
        p = right / (right + wrong) if right + wrong else float("nan")
        r = right / (right + missed) if right + missed else float("nan")
        print(
            f"{side:<9} right {right:>5} wrong {wrong:>4} missed {missed:>4}  "
            f"required-only precision {p:6.1%}  recall {r:6.1%}"
        )


def _stage(status: str) -> str:
    """An error's stage with every quoted text and number stripped."""
    s = re.sub(r'"[^"]*"?', "", status)
    s = re.sub(r"(verifier: [a-z ]+):.*", r"\1", s)
    s = re.sub(r"[-\d.,]+ not printed.*", "value not printed", s)
    s = re.sub(r"(under the heading|in the paragraph labelled|labelled).*", r"\1", s)
    return s.strip()[:60]


def stages(run: str, base: str | None) -> None:
    company = _company()

    def count(path: str) -> collections.Counter:
        c: collections.Counter = collections.Counter()
        for o in _load(path)["outcomes"]:
            if o["status"] != "right":
                c[
                    (
                        _stage(o["status"]),
                        company.get(o["url"], "?"),
                        o["key"].split()[0],
                    )
                ] += 1
        return c

    now = count(run)
    then = count(base) if base else collections.Counter()
    by_stage: collections.Counter = collections.Counter()
    by_stage_then: collections.Counter = collections.Counter()
    for (stage, _, _), v in now.items():
        by_stage[stage] += v
    for (stage, _, _), v in then.items():
        by_stage_then[stage] += v
    print("by stage" + (" (base -> run)" if base else ""))
    for stage in sorted(set(by_stage) | set(by_stage_then), key=lambda s: -by_stage[s]):
        before = f"{by_stage_then[stage]:>4} -> " if base else ""
        print(f"  {before}{by_stage[stage]:>4}  {stage}")
    print("by stage, company and KPI (2 or more)")
    for (stage, who, kpi), v in sorted(now.items(), key=lambda x: -x[1]):
        if v >= 2:
            print(f"  {v:>3}  {stage}  company {who}  {kpi}")


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("totals").add_argument("runs", nargs="+")
    d = sub.add_parser("diff")
    d.add_argument("base")
    d.add_argument("new")
    s = sub.add_parser("split")
    s.add_argument("run")
    s.add_argument(
        "--since", required=True, help="git rev before the company KPIs were added"
    )
    st = sub.add_parser("stages")
    st.add_argument("run")
    st.add_argument("base", nargs="?")
    args = parser.parse_args()
    if args.command == "totals":
        totals(args.runs)
    elif args.command == "diff":
        diff(args.base, args.new)
    elif args.command == "split":
        split(args.run, args.since)
    else:
        stages(args.run, args.base)
    return 0


if __name__ == "__main__":
    sys.exit(main())
