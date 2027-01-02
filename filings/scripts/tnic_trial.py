"""The one-year trial of business-description similarity.

Phase 3 scores every pair of companies by the words of their 10-K business
descriptions, the method of Hoberg and Phillips' TNIC
(:mod:`filings.graph.similarity`). Among the onboarded companies alone the
common-word rule and TNIC-3's threshold mean little, so the trial reads one
fiscal year of every 10-K filer first (docs/entity-graph.md, Description
similarity). No table and no migration hold it until the owner decides on
the results: its files are in a directory of their own (``--dir``, default
``~/.edgar/_tnic_trial/fy<year>``), and each Item 1 it reads is kept in the
blob store.

    python -m filings.scripts.tnic_trial list     # the filers and their primary documents
    python -m filings.scripts.tnic_trial fetch    # each filer's Item 1, one request at a time
    python -m filings.scripts.tnic_trial score    # the report, beside the graph's own evidence

**The filers.** EDGAR's financial statement data sets list every filing
with XBRL each quarter (``sub.txt``): its filer, SIC code, form, period,
and the name of its instance, which for an inline filing is the primary
document's (``brt-20251231_htm.xml`` is ``brt-20251231.htm``). Their
``fy`` is no guide: Walmart's year to January 2025 reads 2024 and its
year to January 2026 reads 2026. The year is Compustat's and TNIC's
instead, the period's: June of the year to May of the next, so fiscal
2025 is Apple's year to September 2025 and Walmart's to January 2026. A
filer's one 10-K is its latest period in the year, amendments left out.
Blank checks (SIC 6770) describe a trust account in one template and are
counted and not read.

**The section** is :func:`filings.documents.business.section_html`'s,
the rule the ``business`` documents are stored by, and its words
:func:`filings.graph.similarity.words`. ``fetch`` resumes where it
stopped: a filing in ``sections.csv`` is not asked again, unless it
failed, and a filer that ``list`` finds a later 10-K of the year for is
read again for it.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import io
import json
import logging
import os
import random
import sys
import time
import zipfile
from collections import Counter, defaultdict
from concurrent.futures import Future, ProcessPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Iterable, Iterator, Mapping, Optional, Sequence

from dotenv import load_dotenv

logger = logging.getLogger(__name__)

DATA_SETS = "https://www.sec.gov/files/dera/data/financial-statement-data-sets"
ARCHIVES = "https://www.sec.gov/Archives/edgar/data"
BLANK_CHECKS = "6770"
INLINE_SUFFIX = "_htm.xml"

FILERS = ("cik", "name", "sic", "adsh", "period", "filed", "url")
# The accepted mentions a year's descriptions are measured against: the
# year's and the two before, the years the competitor readers read, so a
# proxy's peer group of 2010 is not taken for a peer of a 2025 section.
EVIDENCE_YEARS = 3
SECTIONS = (
    "cik",
    "adsh",
    "status",
    "downloaded_bytes",
    "section_bytes",
    "sha256",
    "words",
    "seconds",
)


def default_dir(year: int) -> Path:
    return Path.home() / ".edgar" / "_tnic_trial" / f"fy{year}"


def quarters(year: int) -> list[str]:
    """The data sets a fiscal year's 10-Ks are filed in: from the third
    quarter of the year, when June year ends are filed, to the third of
    the next, when May year ends and late filers are."""
    return [f"{year}q3", f"{year}q4"] + [f"{year + 1}q{q}" for q in (1, 2, 3)]


def in_year(period: str, year: int) -> bool:
    """Compustat's fiscal year: a period from June of the year to May of
    the next."""
    return f"{year}0601" <= period <= f"{year + 1}0531"


def primary_url(cik: str, adsh: str, instance: str) -> str:
    """An inline filing's primary document, from its instance's name, or
    "" where the instance is a separate XML file."""
    if not instance.endswith(INLINE_SUFFIX):
        return ""
    document = instance[: -len(INLINE_SUFFIX)] + ".htm"
    return f"{ARCHIVES}/{int(cik)}/{adsh.replace('-', '')}/{document}"


@dataclass(frozen=True)
class Filer:
    cik: str
    name: str
    sic: str
    adsh: str
    period: str
    filed: str
    url: str


def filers(
    submissions: Iterable[dict[str, str]], year: int
) -> tuple[list[Filer], Counter[str]]:
    """Each filer's 10-K for the fiscal year, and what was left out."""
    best: dict[str, dict[str, str]] = {}
    left: Counter[str] = Counter()
    for row in submissions:
        if row.get("form") != "10-K" or not in_year(row.get("period", ""), year):
            continue
        cik = row["cik"]
        key = (row["period"], row["filed"], row["adsh"])
        if cik not in best or key > (
            best[cik]["period"],
            best[cik]["filed"],
            best[cik]["adsh"],
        ):
            best[cik] = row
    out = []
    for cik, row in sorted(best.items(), key=lambda kv: int(kv[0])):
        if row.get("sic") == BLANK_CHECKS:
            left["blank check"] += 1
            continue
        url = primary_url(cik, row["adsh"], row.get("instance", ""))
        if not url:
            left["no inline document"] += 1
            continue
        out.append(
            Filer(
                cik,
                row["name"],
                row.get("sic", ""),
                row["adsh"],
                row["period"],
                row["filed"],
                url,
            )
        )
    return out, left


def read_submissions(path: Path) -> Iterator[dict[str, str]]:
    with path.open(newline="", encoding="utf-8", errors="replace") as f:
        yield from csv.DictReader(f, delimiter="\t", quoting=csv.QUOTE_NONE)


def _download(url: str) -> bytes:
    from filings.documents import edgar

    return edgar.download(url)


def _not_found(error: BaseException) -> bool:
    """Whether a download failed on a 404, which edgartools wraps in its
    own transport error with the HTTP error as its cause."""
    seen: Optional[BaseException] = error
    while seen is not None:
        response = getattr(seen, "response", None)
        if getattr(response, "status_code", None) == 404:
            return True
        seen = seen.__cause__
    return False


def list_filers(directory: Path, year: int) -> int:
    data_sets = directory.parent / "fsds"
    data_sets.mkdir(parents=True, exist_ok=True)
    rows: list[dict[str, str]] = []
    missing: list[str] = []
    for quarter in quarters(year):
        sub = data_sets / quarter / "sub.txt"
        if not sub.exists():
            try:
                data = _download(f"{DATA_SETS}/{quarter}.zip")
            except Exception as error:  # noqa: BLE001
                # Only a quarter not yet published is passed over: any other
                # failure would list a universe short of that quarter's filers.
                if not _not_found(error):
                    raise
                logger.warning("No data set for %s yet", quarter)
                missing.append(quarter)
                continue
            with zipfile.ZipFile(io.BytesIO(data)) as archive:
                sub.parent.mkdir(parents=True, exist_ok=True)
                sub.write_bytes(archive.read("sub.txt"))
        rows.extend(read_submissions(sub))
    found, left = filers(rows, year)
    directory.mkdir(parents=True, exist_ok=True)
    with (directory / "filers.csv").open("w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(FILERS)
        for filer in found:
            writer.writerow([getattr(filer, c) for c in FILERS])
    print(f"fiscal {year}: {len(found)} filers to read", end="")
    print("".join(f", {n} left out as {why}" for why, n in sorted(left.items())))
    if missing:
        print(f"not yet published, so not listed: {', '.join(missing)}")
    return 0


def _section(data: bytes) -> tuple[Optional[bytes], dict[str, int]]:
    """The Item 1 of a primary document and its words; run in a worker."""
    from filings.documents import business
    from filings.documents.text import document_text
    from filings.graph.similarity import words

    section = business.section_html(data, "10-K")
    if section is None:
        return None, {}
    return section, dict(words(document_text(section, "html")))


def _read_filers(directory: Path) -> list[Filer]:
    with (directory / "filers.csv").open(newline="") as f:
        return [Filer(**row) for row in csv.DictReader(f)]


def _done(directory: Path) -> set[str]:
    """The filings read already, by accession number. A failed one is not
    done, so the next run asks it again, and a filer ``list`` now lists with
    a later 10-K is read again for that one."""
    path = directory / "sections.csv"
    if not path.exists():
        return set()
    with path.open(newline="") as f:
        return {row["adsh"] for row in csv.DictReader(f) if row["status"] != "failed"}


def fetch(directory: Path, limit: Optional[int], workers: int) -> int:
    from filings.documents.store import BlobStore

    store = BlobStore()
    done = _done(directory)
    todo = [f for f in _read_filers(directory) if f.adsh not in done]
    if limit is not None:
        todo = todo[:limit]
    sections_path = directory / "sections.csv"
    new_file = not sections_path.exists()
    sections = sections_path.open("a", newline="")
    writer = csv.writer(sections)
    if new_file:
        writer.writerow(SECTIONS)
    words_file = (directory / "words.jsonl").open("a")
    pending: list[tuple[Filer, int, float, Future[Any]]] = []
    counts: Counter[str] = Counter()
    started = time.monotonic()

    def settle(block: bool) -> None:
        while pending and (block or pending[0][3].done()):
            filer, size, began, future = pending.pop(0)
            try:
                section, found = future.result()
            except (
                Exception
            ):  # noqa: BLE001 - one document failing must not stop the run
                logger.warning("Reading %s failed", filer.url, exc_info=True)
                section, found, status = None, {}, "failed"
            else:
                status = "section" if section is not None else "none"
            sha = store.put(section) if section is not None else ""
            if section is not None:
                line = {"cik": filer.cik, "adsh": filer.adsh, "words": found}
                words_file.write(json.dumps(line) + "\n")
            writer.writerow(
                [
                    filer.cik,
                    filer.adsh,
                    status,
                    size,
                    len(section or b""),
                    sha,
                    len(found),
                    round(time.monotonic() - began, 2),
                ]
            )
            counts[status] += 1
            total = sum(counts.values())
            if total % 100 == 0:
                sections.flush()
                words_file.flush()
                rate = total / (time.monotonic() - started)
                print(
                    f"{total} of {len(todo)} read ({dict(counts)}), "
                    f"{rate:.2f} a second",
                    flush=True,
                )

    with ProcessPoolExecutor(max_workers=workers) as pool:
        for filer in todo:
            began = time.monotonic()
            try:
                data = _download(filer.url)
            except (
                Exception
            ):  # noqa: BLE001 - one document failing must not stop the run
                logger.warning("Download of %s failed", filer.url, exc_info=True)
                writer.writerow(
                    [
                        filer.cik,
                        filer.adsh,
                        "failed",
                        0,
                        0,
                        "",
                        0,
                        round(time.monotonic() - began, 2),
                    ]
                )
                counts["failed"] += 1
                continue
            pending.append((filer, len(data), began, pool.submit(_section, data)))
            settle(block=len(pending) >= workers * 2)
        settle(block=True)
    sections.close()
    words_file.close()
    seconds = time.monotonic() - started
    # A filer's own seconds overlap the others' (its parse runs while the
    # next one downloads), so the run's time is kept apart, run by run.
    with (directory / "runs.jsonl").open("a") as runs:
        runs.write(
            json.dumps({"filers": sum(counts.values()), "seconds": round(seconds)})
            + "\n"
        )
    print(f"read {sum(counts.values())}: {dict(counts)}, {seconds:.0f} seconds")
    return 0


def load_words(
    directory: Path, filings: Optional[Mapping[str, str]] = None
) -> dict[str, Counter[str]]:
    """Each filer's words, the last read of it. ``filings`` names the
    accession number each CIK's words must come from; a line written
    before lines carried one counts for its CIK."""
    out: dict[str, Counter[str]] = {}
    with (directory / "words.jsonl").open() as f:
        for line in f:
            row = json.loads(line)
            adsh = row.get("adsh")
            if filings is not None and adsh is not None:
                if filings.get(row["cik"]) != adsh:
                    continue
            out[row["cik"]] = Counter(row["words"])
    return out


async def _graph_evidence(url: str) -> tuple[dict[str, int], list[dict[str, Any]]]:
    """The onboarded companies' filers, and the accepted competitor and
    peer mentions with an SEC filer's number, read from the database."""
    import asyncpg

    conn = await asyncpg.connect(url)
    try:
        ciks = {
            str(r["number"]): r["company_id"]
            for r in await conn.fetch(
                "select number, company_id from core.filing_entities"
                " where registry = 'SEC'"
            )
        }
        mentions = [
            dict(r)
            for r in await conn.fetch(
                """
                select m.company_id, m.predicate, m.subject, m.object,
                       m.entity, m.entity_company_id, m.fiscal_year
                from derived.graph_mentions m
                join review.relationship_decisions d using (mention_key)
                where d.status = 'accepted'
                  and m.predicate in ('competes_with', 'benchmarks_against')
                """
            )
        ]
    finally:
        await conn.close()
    return ciks, mentions


def _division(sic: str) -> str:
    """The SIC division a code falls in."""
    if not sic.isdigit():
        return "none"
    code = int(sic)
    for upper, name in (
        (999, "agriculture"),
        (1499, "mining"),
        (1799, "construction"),
        (3999, "manufacturing"),
        (4999, "transportation and utilities"),
        (5199, "wholesale"),
        (5999, "retail"),
        (6799, "finance, insurance and real estate"),
        (8999, "services"),
    ):
        if code <= upper:
            return name
    return "public administration"


def of_years(mentions: Iterable[dict[str, Any]], year: int) -> list[dict[str, Any]]:
    """The mentions of the fiscal year and the ``EVIDENCE_YEARS - 1``
    before it."""
    return [
        m
        for m in mentions
        if m["fiscal_year"] is not None
        and year - EVIDENCE_YEARS < int(m["fiscal_year"]) <= year
    ]


def pair_auc(rows: Sequence[dict[str, Any]], key: str, value: str) -> float:
    """The AUC of the pairs marked ``key`` by ``value``. Proxy peers only
    are measured against the pairs that are neither, since the named
    competitors, which score highest, are no negatives of theirs."""
    from filings.graph import similarity

    sample = [r for r in rows if key == "named" or not r["named"]]
    return similarity.auc([float(r[value]) for r in sample], [r[key] for r in sample])


def score_report(directory: Path, year: int, sample: int) -> int:
    from filings.graph import similarity

    filer_rows = {f.cik: f for f in _read_filers(directory)}
    with (directory / "sections.csv").open(newline="") as f:
        attempts = list(csv.DictReader(f))
    # Each filer's last read of the 10-K filers.csv lists for it: a failed
    # read asked again, or an earlier 10-K of a filer listed again, is left
    # out, and so is a filer no longer listed.
    latest: dict[str, dict[str, str]] = {}
    for r in attempts:
        listed = filer_rows.get(r["cik"])
        if listed is not None and r["adsh"] == listed.adsh:
            latest[r["cik"]] = r
    sections = list(latest.values())
    read = {cik for cik, r in latest.items() if r["status"] == "section"}
    descriptions = {
        cik: found
        for cik, found in load_words(
            directory, {cik: f.adsh for cik, f in filer_rows.items()}
        ).items()
        if cik in read
    }
    report: dict[str, Any] = {"year": year}

    # 1. How many filers the rule reads, and what its misses look like.
    status = Counter(r["status"] for r in sections)
    by_division: dict[str, Counter[str]] = defaultdict(Counter)
    for r in sections:
        by_division[_division(filer_rows[r["cik"]].sic)][r["status"]] += 1
    print(f"== 1. Coverage: {len(filer_rows)} filers listed, {len(sections)} read")
    for key, n in status.most_common():
        print(f"   {key}: {n} ({n / len(sections):.1%})")
    for division, tally in sorted(by_division.items()):
        total = sum(tally.values())
        print(f"   {division}: {tally['section'] / total:.1%} of {total}")
    misses = [r for r in sections if r["status"] == "none"]
    random.Random(0).shuffle(misses)
    for r in misses[:sample]:
        filer = filer_rows[r["cik"]]
        print(f"   miss: {filer.name} (SIC {filer.sic}) {filer.url}")
    report["coverage"] = dict(status)

    # 2. The onboarded companies' pairs, scored in the universe.
    from filings.core.db import database_url_from_env, to_dsn

    database = to_dsn(database_url_from_env())
    ciks, every_mention = asyncio.run(_graph_evidence(database))
    mentions = of_years(every_mention, year)
    onboarded = {cik: company for cik, company in ciks.items() if cik in descriptions}
    company_cik = {company: cik for cik, company in onboarded.items()}
    named: set[tuple[int, int]] = set()
    peers: set[tuple[int, int]] = set()
    for m in mentions:
        other = m["entity_company_id"]
        if other is None and m["entity"].startswith("cik:"):
            other = ciks.get(m["entity"][4:])
        if other is None or other == m["company_id"]:
            continue
        a, b = sorted((int(m["company_id"]), int(other)))
        (named if m["predicate"] == "competes_with" else peers).add((a, b))
    binary = similarity.score(descriptions)
    weighted = similarity.score(descriptions, weighted=True)
    print(
        f"\n== 2. The universe: {len(binary.firms)} descriptions, "
        f"{len(binary.vocabulary)} words count "
        f"(a word is common above {similarity.COMMON_SHARE:.0%} of firms)"
    )
    for label, scores in (("binary", binary), ("tf-idf", weighted)):
        print(f"   {label}: TNIC-3 threshold {scores.threshold():.4f}")
    companies = sorted(company_cik)
    pairs = [(a, b) for i, a in enumerate(companies) for b in companies[i + 1 :]]
    sic3 = {c: filer_rows[company_cik[c]].sic[:3] for c in companies}
    rows: list[dict[str, Any]] = []
    for a, b in pairs:
        rows.append(
            {
                "pair": (a, b),
                "binary": binary.score(company_cik[a], company_cik[b]),
                "tfidf": weighted.score(company_cik[a], company_cik[b]),
                "named": (a, b) in named,
                "peer": (a, b) in peers and (a, b) not in named,
                "sic3": sic3[a] == sic3[b],
            }
        )
    print(
        f"   accepted mentions of fiscal {year - EVIDENCE_YEARS + 1} to {year}: "
        f"{len(mentions)} of {len(every_mention)}"
    )
    for label, key in (
        ("named competitors", "named"),
        ("proxy peers only, against pairs that are neither", "peer"),
    ):
        print(
            f"   {label} ({sum(r[key] for r in rows)} of "
            f"{sum(key == 'named' or not r['named'] for r in rows)} pairs): "
            f"binary {pair_auc(rows, key, 'binary'):.2f}, "
            f"tf-idf {pair_auc(rows, key, 'tfidf'):.2f}, "
            f"same SIC-3 {pair_auc(rows, key, 'sic3'):.2f}"
        )
    for label, scores, key in (
        ("binary", binary, "binary"),
        ("tf-idf", weighted, "tfidf"),
    ):
        cut = scores.threshold()
        above = [r for r in rows if r[key] > cut]
        print(
            f"   {label}: {len(above)} onboarded pairs above the threshold, "
            f"{sum(r['named'] for r in above)} of them named competitors "
            f"(of {sum(r['named'] for r in rows)})"
        )
    report["pairs"] = [
        {**r, "pair": list(r["pair"])} for r in sorted(rows, key=lambda r: -r["tfidf"])
    ]

    # 3. Candidate proposal: each company's nearest filers. A named
    # competitor or a proxy peer counts where it is a filer of the
    # universe, onboarded or not.
    print("\n== 3. Candidates: each company's nearest filers (tf-idf)")
    cut = weighted.threshold()
    known: dict[str, dict[int, set[str]]] = {
        "named": defaultdict(set),
        "proxy": defaultdict(set),
    }
    for m in mentions:
        target = None
        if m["entity_company_id"] is not None:
            target = company_cik.get(int(m["entity_company_id"]))
        elif m["entity"].startswith("cik:"):
            target = m["entity"][4:]
        if target is None or target not in descriptions:
            continue
        if ciks.get(target) == m["company_id"]:
            continue
        kind = "named" if m["predicate"] == "competes_with" else "proxy"
        known[kind][m["company_id"]].add(target)
    for company in companies:
        known["proxy"][company] -= known["named"][company]
    reach = (10, 20, 50)
    totals: Counter[tuple[str, Any]] = Counter()
    candidates = {}
    for company in companies:
        cik = company_cik[company]
        nearest = weighted.nearest(cik, len(weighted.firms))
        place = {c: i + 1 for i, (c, _) in enumerate(nearest)}
        related = [c for c, v in nearest if v > cut]
        for kind, groups in known.items():
            group = groups[company]
            totals[(kind, "all")] += len(group)
            totals[(kind, "line")] += sum(place[c] <= len(related) for c in group)
            for n in reach:
                totals[(kind, n)] += sum(place[c] <= n for c in group)
        places = sorted(place[c] for c in known["named"][company])
        either = known["named"][company] | known["proxy"][company]
        new = [c for c, _ in nearest[:20] if c not in either][:10]
        print(
            f"   {company} ({filer_rows[cik].name}): {len(related)} above the line; "
            f"named competitors at {places or 'none'}"
        )
        for c in new:
            print(
                f"      new: {filer_rows[c].name} (SIC {filer_rows[c].sic}) "
                f"{weighted.score(cik, c):.3f}, "
                f"{', '.join(weighted.shared_words(cik, c, descriptions, 6))}"
            )
        candidates[company] = {
            "above_line": len(related),
            "named_places": places,
            "new": [[c, filer_rows[c].name, filer_rows[c].sic] for c in new],
        }
    for kind in known:
        print(
            f"   {kind} ({totals[(kind, 'all')]} filers): "
            + ", ".join(f"{totals[(kind, n)]} in the nearest {n}" for n in reach)
            + f", {totals[(kind, 'line')]} above the line"
        )
    report["candidates"] = candidates
    report["reach"] = {f"{k}:{n}": v for (k, n), v in totals.items()}

    # 5. The cost: every request made, a read asked again included.
    downloaded = sum(int(r["downloaded_bytes"]) for r in attempts)
    kept = sum(int(r["section_bytes"]) for r in attempts)
    stored = sum(r["status"] == "section" for r in attempts)
    runs_path = directory / "runs.jsonl"
    runs = [json.loads(line) for line in runs_path.open()] if runs_path.exists() else []
    seconds = sum(float(r["seconds"]) for r in runs)
    print(
        f"\n== 5. Cost: {len(attempts)} requests, {downloaded / 1e9:.1f} GB downloaded, "
        f"{kept / 1e6:.0f} MB kept ({kept / max(stored, 1) / 1e3:.0f} KB "
        f"a section), {seconds / 60:.0f} minutes over {len(runs)} fetch run(s)"
    )
    report["cost"] = {
        "requests": len(attempts),
        "downloaded": downloaded,
        "kept": kept,
        "seconds": seconds,
    }
    (directory / "report.json").write_text(json.dumps(report, indent=1, default=str))
    return 0


def _parse_args(argv: Optional[Sequence[str]]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("command", choices=("list", "fetch", "score"))
    parser.add_argument("--year", type=int, default=2025)
    parser.add_argument("--dir", type=Path, default=None)
    parser.add_argument(
        "--limit", type=int, default=None, help="fetch: read at most this many filers"
    )
    parser.add_argument(
        "--workers", type=int, default=3, help="fetch: processes that read the sections"
    )
    parser.add_argument("--sample", type=int, default=15, help="score: misses to print")
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    args = _parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    # EDGAR_IDENTITY, DATABASE_URL and DOCUMENT_STORE from the environment
    # or .env, as the other scripts read them.
    load_dotenv()
    directory = args.dir or default_dir(args.year)
    if args.command in ("list", "fetch"):
        identity = os.getenv("EDGAR_IDENTITY")
        if not identity:
            print("EDGAR_IDENTITY is not set (see AGENTS.md)", file=sys.stderr)
            return 2
        from edgar import set_identity

        set_identity(identity)
    if args.command == "list":
        return list_filers(directory, args.year)
    if args.command == "fetch":
        return fetch(directory, args.limit, args.workers)
    return score_report(directory, args.year, args.sample)


if __name__ == "__main__":
    sys.exit(main())
