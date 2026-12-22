"""Score the model tier against documents whose facts were checked by hand.

Usage:
    python -m filings.scripts.kpi_eval [--split dev] [--only SET] [--out run.json]
        [--base earlier.json] [-v]

``filings/kpis/golden/documents.csv`` lists stored documents and the KPIs
each is asked about; ``facts.csv`` lists every fact those documents state
for those KPIs. Each document goes through the same path as ``kpi_propose``
(:func:`filings.kpis.proposals.candidates`), and what the checks keep is
compared with the golden facts:

- **precision**: kept proposals that are golden facts. A wrong one here is
  a row a reviewer has to catch.
- **recall**: golden facts that were kept.
- **model time** and requests, so a prompt or model that is more careful
  but three times slower shows as that.

This is the loop the model tier is improved by:

1. **Two splits.** ``dev`` documents are what a change is tuned on; ``test``
   documents, from other companies, are only scored. A change that helps
   dev and not test has learnt the dev documents.
2. **Every error is named**, and the name says which layer to fix:

   ============== ============================================== ===========
   error          what happened                                  fix in
   ============== ============================================== ===========
   not shown      no candidate sentence held the fact            quote_pattern,
                                                                 sentence rules
   skipped        the model saw the sentence and passed          prompt, example
   dropped        a check dropped a right proposal               that check
   second value   another number for a period that has its fact  example
   period         right number, wrong period or year             example, calendar
   kind           a result called guidance or the reverse        example
   sign           right number, wrong sign                       example
   other kpi      the number is another KPI's fact               quote_pattern
   not a fact     a part, a rate, a hypothetical, a run rate     example, check
   ============== ============================================== ===========

3. **Runs are compared.** ``--out`` saves a run; ``--base`` lists what a
   later run fixed and what it broke, fact by fact.
4. **Two modes.** By default the model is asked about every KPI, which
   measures the model. ``--production`` runs as ``kpi_propose`` does: a KPI
   a table already prints for the quarter a document reports on is asked
   about in forward-looking sentences only, and that quarter's results of
   it are left out of the score, since the table's figure wins anyway. A
   result a table prints for any other period is dropped before the
   verifier and left out of the score the same way, and so is guidance the
   document's own forecast column prints ("Q4'21 Forecast").

5. **Scores are sliced.** One blended number hides where the tier fails,
   so the run also prints each **group** of facts and each document type:

   - *GAAP results*: revenue, operating income, net income and operating
     margin, which the statements already hold. A model's figure for one
     adds nothing where XBRL has it.
   - *non-GAAP results* and *operating results*: what only documents state.
   - *guidance*: forecasts, of any KPI.

   ``shown`` is candidate recall: the share of golden facts some candidate
   sentence held, whatever the model then did with it. ``auto`` is the share
   of kept facts a table of the company's documents prints for the same KPI
   and period, within 1% (:func:`corroborated`): the facts that need no
   review. ``auto prec`` is the precision of those alone.

An ``optional`` golden fact is one a document states loosely ("nearly 100
billion hours") or one whose measure is debatable (an adjusted free cash
flow); finding it or not counts for nothing.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import json
import logging
import os
import sys
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from pathlib import Path
from typing import Any, Collection, NamedTuple, Optional, Sequence, cast

import asyncpg
from dotenv import load_dotenv

from filings.core import db
from filings.documents.store import BlobStore
from filings.documents.text import document_text
from filings.fiscal_periods import FiscalCalendar
from filings.kpis import llm
from filings.kpis.grounding import SCALES, value_in_units
from filings.kpis.proposals import (
    Candidate,
    Series,
    annual_report,
    candidates,
    covered_kpis,
    open_years,
    reported_period,
    same_slots,
)
from filings.kpis.segments import CompanySegments, company_segments
from filings.scripts.kpi_propose import (
    calendar_of,
    names_of,
    series_of,
    specs_of,
    table_forecasts,
    table_results,
    table_values,
)

logger = logging.getLogger(__name__)

GOLDEN = Path(__file__).resolve().parents[1] / "kpis" / "golden"
#: A proposal within this share of a golden amount states the same figure.
TOLERANCE = Decimal("0.005")
#: Prose rounds what a table prints: "$3.2 billion" beside 3,213 million.
CORROBORATION = Decimal("0.01")

Fact = dict[str, str]

#: Results the statements hold: the anchors, and what follows from them.
STATEMENT_CATEGORIES = frozenset({"anchor"})
DERIVED_FROM_STATEMENTS = frozenset({"operating_margin"})
GROUPS = (
    "GAAP results",
    "non-GAAP results",
    "operating results",
    "guidance",
    "segments",
)


def group_of(kpi: str, kind: str, categories: dict[str, str]) -> str:
    """The slice a fact is scored in."""
    if kind == "guidance":
        return "guidance"
    category = categories.get(kpi, "")
    if category in STATEMENT_CATEGORIES or kpi in DERIVED_FROM_STATEMENTS:
        return "GAAP results"
    return "non-GAAP results" if category == "non_gaap" else "operating results"


def _read(path: Path) -> list[dict[str, str]]:
    with open(path, encoding="utf-8", newline="") as handle:
        return list(csv.DictReader(handle))


def _number(text: Optional[str]) -> Optional[Decimal]:
    return Decimal(text) if text is not None and text != "" else None


def _close(a: Optional[Decimal], b: Optional[Decimal]) -> bool:
    if a is None or b is None:
        return a is None and b is None
    return abs(a - b) <= TOLERANCE * abs(b)


#: A golden fact's periods: the model's, and the nine months a check moves
#: a flow's figure onto (:func:`filings.kpis.proposals.on_own_span`).
PERIODS = (*llm.PERIODS, "9M")


def period_of(candidate: Candidate) -> str:
    p = candidate.proposal
    if p.months:
        return f"{p.months}M"
    if p.fiscal_half:
        return f"H{p.fiscal_half}"
    return f"Q{p.fiscal_quarter}" if p.fiscal_quarter else "FY"


def _same_slot(candidate: Candidate, fact: Fact) -> bool:
    p = candidate.proposal
    periods = {period_of(candidate), fact["period"]}
    return (
        p.kpi == fact["kpi"]
        and p.member == (fact.get("member") or "")
        and p.kind == fact["kind"]
        and p.fiscal_year == int(fact["fiscal_year"])
        # A stock's fourth quarter and its year are one balance, at year end.
        and (len(periods) == 1 or (bool(fact.get("stock")) and periods == {"Q4", "FY"}))
    )


def _same_amount(candidate: Candidate, fact: Fact, sign: int = 1) -> bool:
    value = None if candidate.value is None else sign * candidate.value
    return (
        _close(value, _number(fact["value"]))
        and _close(candidate.low, _number(fact["low"]))
        and _close(candidate.high, _number(fact["high"]))
    )


#: The slice a segment's fact is scored in, apart from the company's.
SEGMENTS = "segments"


def golden_key(fact: Fact) -> Optional[tuple[str, int, Optional[int]]]:
    """A golden fact's (KPI, fiscal year, quarter or None for the year), as
    tables are keyed; None for a half year, which no table key stands for.
    The nine months are keyed by their quarter, as
    :func:`filings.kpis.proposals.printed_by_table` reads them."""
    period = fact["period"]
    if period == "FY":
        return fact["kpi"], int(fact["fiscal_year"]), None
    if period == "9M":
        return fact["kpi"], int(fact["fiscal_year"]), 3
    if period.startswith("Q"):
        return fact["kpi"], int(fact["fiscal_year"]), int(period[1:])
    return None


def corroborated(candidate: Candidate, known: dict[tuple, Decimal]) -> bool:
    """A table prints this result for the same KPI and period, within 1%."""
    p = candidate.proposal
    if p.kind != "actual" or candidate.value is None or p.fiscal_half or p.months:
        return False
    table = known.get((p.kpi, p.fiscal_year, p.fiscal_quarter))
    if table is None or table == 0:
        return False
    return abs(candidate.value - table) <= CORROBORATION * abs(table)


def matches(candidate: Candidate, fact: Fact) -> bool:
    """The kept proposal states the golden fact: KPI, kind, period, amounts."""
    return _same_slot(candidate, fact) and _same_amount(candidate, fact)


def scorable(
    kept: Sequence[Candidate], facts: Sequence[Fact]
) -> tuple[list[Candidate], int]:
    """(the kept proposals the document's labels can judge, how many
    segment proposals were set aside).

    A document labelled for the company alone does not say whether a
    segment's figure is right: its segment proposals are counted, not
    scored. One golden fact with a member makes the document labelled for
    segments, and every proposal in it is scored.
    """
    if any(f.get("member") for f in facts):
        return list(kept), 0
    company = [c for c in kept if not c.proposal.member]
    return company, len(kept) - len(company)


def score(
    kept: Sequence[Candidate], facts: Sequence[Fact]
) -> tuple[int, list[Candidate], list[Fact]]:
    """(right, wrong proposals, missed facts) for one document.

    Two proposals of one fact count once; an optional fact is neither a
    hit nor a miss, and a proposal of it is not wrong. A proposal that
    states several facts (a stock's balance listed for Q4 and for the year)
    finds a required one it has not found yet before any other, whatever
    order the golden file lists them in.
    """
    found: set[int] = set()
    wrong = []
    for candidate in kept:
        hits = [i for i, f in enumerate(facts) if matches(candidate, f)]
        if not hits:
            wrong.append(candidate)
            continue
        found.add(
            min(hits, key=lambda i: (i in found, bool(facts[i].get("optional")), i))
        )
    required = [i for i, f in enumerate(facts) if not f.get("optional")]
    right = sum(1 for i in required if i in found)
    missed = [facts[i] for i in required if i not in found]
    return right, wrong, missed


def wrong_kind(candidate: Candidate, facts: Sequence[Fact]) -> str:
    """Why a kept proposal is wrong, by the golden fact it comes nearest to."""
    p = candidate.proposal
    for fact in facts:
        if _same_slot(candidate, fact):
            if _same_amount(candidate, fact, sign=-1):
                return "sign"
            return "second value"
    for fact in facts:
        if (
            p.kpi == fact["kpi"]
            and p.member != (fact.get("member") or "")
            and _same_amount(candidate, fact)
        ):
            # A segment's figure filed as the company's, or another segment's.
            return "cut"
    for fact in facts:
        if p.kpi == fact["kpi"] and _same_amount(candidate, fact):
            return "kind" if p.kind != fact["kind"] else "period"
    for fact in facts:
        if p.kpi != fact["kpi"] and _same_amount(candidate, fact):
            return "other kpi"
    return "not a fact"


def missed_kind(
    fact: Fact,
    found: Sequence[Candidate],
    shown: Sequence[llm.Snippet],
    percent: bool,
) -> str:
    """Why a golden fact was not kept: never shown, passed over, or dropped."""
    amount = _number(fact["value"]) or _number(fact["low"])
    for candidate in found:
        # Only a dropped proposal of this fact's amount was this fact.
        p = candidate.proposal
        if (
            candidate.dropped
            and _same_slot(candidate, fact)
            and amount is not None
            and any(
                _close(abs(a) * m, abs(amount))
                for a in (p.value, p.low)
                if a is not None
                for m in SCALES.values()
            )
        ):
            return f"dropped: {candidate.dropped.split(' (')[0][:48]}"
    amounts = [a for a in map(_number, (fact["value"], fact["low"], fact["high"])) if a]
    for snippet in shown:
        if fact["kpi"] in snippet.kpis and all(
            value_in_units(a, "units", snippet.text, percent) is not None
            for a in amounts
        ):
            return "skipped"
    return "not shown"


def _key(
    kpi: str, kind: str, year: Any, period: str, amount: str, member: str = ""
) -> str:
    # A segment's fact names its member; the company's keeps the old key.
    cut = f" [{member}]" if member else ""
    return f"{kpi}{cut} {kind} FY{year} {period} {amount}"


def _amount(candidate: Candidate) -> str:
    if candidate.low is not None:
        return f"{candidate.low:f}..{candidate.high:f}"
    return f"{candidate.value:f}" if candidate.value is not None else "?"


def _fact_amount(fact: Fact) -> str:
    return fact["value"] or f"{fact['low']}..{fact['high']}"


def compare(base: dict[str, Any], run: dict[str, Any]) -> list[str]:
    """What ``run`` fixed and broke against ``base``, one line a fact."""
    lines = []
    before = {(o["url"], o["key"]): o for o in base["outcomes"]}
    after = {(o["url"], o["key"]): o for o in run["outcomes"]}
    for key in sorted(set(before) | set(after)):
        was = before.get(key, {}).get("status", "absent")
        now = after.get(key, {}).get("status", "absent")
        if was == now:
            continue
        if now == "right":
            verdict = "FIXED "
        elif was == "right":
            verdict = "BROKEN"
        elif now == "absent":
            verdict = "FIXED "  # a wrong proposal that is no longer made
        elif was == "absent":
            verdict = "BROKEN"  # a wrong proposal that was not made before
        else:
            verdict = "moved "
        doc = key[0].rsplit("/", 1)[-1][:34]
        lines.append(f"  {verdict} {doc:<34} {key[1]}  ({was} -> {now})")
    return lines


@dataclass(frozen=True)
class Company:
    """What every document of one company is scored with, read once."""

    name: Optional[str]
    aliases: list[str]
    specs: list[llm.KpiSpec]
    categories: dict[str, str]
    calendar: Optional[FiscalCalendar]
    series: Series
    #: The results tables print (:func:`table_values`).
    known: dict[tuple, Decimal]
    #: Per document URL, the guidance its forecast columns print.
    forecasts: dict[str, frozenset[tuple[str, int, Optional[int]]]]
    #: Its segments, line names and members' other names
    #: (:func:`filings.kpis.segments.company_segments`).
    known_segments: CompanySegments = CompanySegments()

    @property
    def segments(self) -> tuple:
        return self.known_segments.segments


class Loaded(NamedTuple):
    """A golden document read for scoring, with what its company knows."""

    doc: dict[str, str]
    row: Any
    company: Company
    specs: list[llm.KpiSpec]
    published: date
    full_text: str
    tables: frozenset
    covered: frozenset
    printed: Collection[tuple] = frozenset()
    forecast: Collection[tuple] = frozenset()


async def company_of(conn: asyncpg.Connection, company_id: int) -> Company:
    name, aliases = await names_of(conn, company_id)
    categories = {
        r["kpi"]: r["category"]
        for r in await conn.fetch(
            "SELECT DISTINCT ON (kpi) kpi, category FROM config.kpi_definitions "
            "WHERE company_id IN (0, $1) ORDER BY kpi, company_id DESC",
            company_id,
        )
    }
    return Company(
        name,
        aliases,
        await specs_of(conn, company_id),
        categories,
        await calendar_of(conn, company_id),
        await series_of(conn, company_id),
        await table_values(conn, company_id),
        await table_forecasts(conn, company_id),
        await company_segments(conn, company_id),
    )


def _excluded(
    fact: Fact,
    covered: frozenset[str],
    printed: Collection[tuple],
    forecast: Collection[tuple],
    years: Collection[tuple[str, int]] = frozenset(),
) -> bool:
    """A golden fact production never keeps: a table's result or guidance.
    A segment's fact is never one: the tables' keys are the company's.

    These mirror what :func:`filings.kpis.proposals.candidates` drops as
    :data:`~filings.kpis.proposals.TABLE_PRINTS`.
    """
    if fact.get("member"):
        return False
    key = golden_key(fact)
    keys = same_slots(key, bool(fact.get("stock"))) if key else ()
    if fact["kind"] == "actual":
        # A year a fourth quarter's tables leave to prose (open_years).
        left = (
            fact["period"] == "FY" and (fact["kpi"], int(fact["fiscal_year"])) in years
        )
        return (fact["kpi"] in covered and not left) or any(k in printed for k in keys)
    return fact["kind"] == "guidance" and any(k in forecast for k in keys)


async def run(args: argparse.Namespace) -> int:
    documents = _read(GOLDEN / "documents.csv")
    facts_by_url: dict[str, list[Fact]] = defaultdict(list)
    for fact in _read(GOLDEN / "facts.csv"):
        facts_by_url[fact["source_url"]].append(fact)
    if args.split:
        documents = [d for d in documents if d["split"] == args.split]
    if args.only:
        documents = [d for d in documents if args.only in d["set"]]
    # One company's documents after another, as kpi_propose reads them: its
    # requests share their opening, which the server can then reuse.
    documents.sort(key=lambda d: int(d["company_id"]))
    store = BlobStore()
    model = args.model or os.getenv("KPI_LLM_MODEL") or ""
    ask = llm.CachedAsk(llm.openai_ask(args.base_url, model), model)
    verify_ask = llm.verifier_ask(ask, args.base_url)
    totals: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    sliced: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
    errors: dict[str, Counter[str]] = defaultdict(Counter)
    outcomes: list[dict[str, str]] = []
    stats: dict[str, int] = {}
    unscored_facts: list[dict[str, str]] = []
    companies: dict[int, Company] = {}
    conn = await asyncpg.connect(db.to_dsn(db.database_url_from_env()))
    try:
        loaded = []
        for doc in documents:
            company_id = int(doc["company_id"])
            row = await conn.fetchrow(
                "SELECT sha256, content_type, published_date, document_type, "
                "form_type FROM docs.source_documents "
                "WHERE company_id = $1 AND url = $2",
                company_id,
                doc["source_url"],
            )
            if row is not None and not (
                (args.since or 0) <= row["published_date"].year <= (args.until or 9999)
            ):
                continue
            data = store.get(row["sha256"]) if row else None
            if row is None or data is None:
                print(f"NOT STORED: {doc['source_url']}", file=sys.stderr)
                continue
            if company_id not in companies:
                companies[company_id] = await company_of(conn, company_id)
            company = companies[company_id]
            wanted = set(doc["kpis"].split(";")) if doc["kpis"] else None
            specs = [s for s in company.specs if wanted is None or s.kpi in wanted]
            published: date = row["published_date"]
            tables: frozenset[tuple[str, int, int]] = frozenset()
            covered: frozenset[str] = frozenset()
            printed: Collection[tuple] = frozenset()
            forecast: Collection[tuple] = frozenset()
            if args.production:
                printed = company.known.keys()
                forecast = company.forecasts.get(doc["source_url"], frozenset())
                tables = table_results(company.known)
                covered = covered_kpis(company.calendar, published, tables)
            full_text = document_text(data, row["content_type"])
            loaded.append(
                Loaded(
                    doc,
                    row,
                    company,
                    specs,
                    published,
                    full_text,
                    tables,
                    covered,
                    printed,
                    forecast,
                )
            )
    finally:
        await conn.close()

    # Documents are asked about several at a time (--jobs): a hosted model
    # answers many requests at once, and one document holds only a few.
    # Each keeps its own counts, and all are scored in order below, so the
    # result is the same as one at a time.
    jobs = max(1, args.jobs)
    gate = asyncio.Semaphore(jobs)
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(jobs))

    async def ask_about(item: Loaded) -> tuple[list, dict[str, int]]:
        counts: dict[str, int] = {}
        async with gate:
            found = await asyncio.to_thread(
                candidates,
                ask,
                # A golden document's company is in the database: named.
                cast(str, item.company.name),
                item.specs,
                item.published,
                item.full_text,
                item.company.calendar,
                counts,
                item.tables,
                item.company.series,
                aliases=item.company.aliases,
                verify=not args.no_verify,
                printed=item.printed,
                forecast=item.forecast,
                verify_ask=verify_ask,
                segments=item.company.segments,
                segments_of_year=item.company.known_segments.of_year,
                lines=item.company.known_segments.lines,
                segment_names=item.company.known_segments.names,
                annual=annual_report(item.row["form_type"], item.row["document_type"]),
            )
        return found, counts

    answered = await asyncio.gather(*(ask_about(item) for item in loaded))
    for item, (found, counts) in zip(loaded, answered):
        doc, row, company, specs = item.doc, item.row, item.company, item.specs
        covered, printed, forecast = item.covered, item.printed, item.forecast
        categories = company.categories
        units = {spec.kpi: spec.unit for spec in specs}
        for name, n in counts.items():
            stats[name] = stats.get(name, 0) + n
        kept = [c for c in found if not c.dropped]
        stocks = {spec.kpi for spec in specs if spec.aggregation == "stock"}
        flagged = [
            {**f, "stock": "1" if f["kpi"] in stocks else ""}
            for f in facts_by_url.get(doc["source_url"], [])
        ]
        # A result a table prints is the table's: production never asks
        # for it, or drops it before the verifier. So is guidance the
        # document's own forecast column prints.
        years = open_years(company.calendar, item.published, covered, printed, specs)
        facts = [
            f for f in flagged if not _excluded(f, covered, printed, forecast, years)
        ]
        before_scoring = kept
        kept, unscored = scorable(kept, flagged)
        stats["segment facts unscored"] = (
            stats.get("segment facts unscored", 0) + unscored
        )
        # The segment facts set aside, kept in the --out file so a run
        # shows which KPIs the model put on a segment in unlabelled documents.
        unscored_facts.extend(
            {
                "url": doc["source_url"],
                "key": _key(
                    c.proposal.kpi,
                    c.proposal.kind,
                    c.proposal.fiscal_year,
                    period_of(c),
                    _amount(c),
                    c.proposal.member,
                ),
                "quote": c.proposal.quote[:300],
            }
            for c in before_scoring
            if c.proposal.member and c not in kept
        )
        right, wrong, missed = score(kept, facts)
        # What the model was shown, read only to tell why a fact was missed.
        reported = reported_period(company.calendar, item.published)
        shown = (
            llm.snippets(
                item.full_text,
                specs,
                covered,
                company.known_segments.of_year(
                    reported[0] if reported else item.published.year
                ),
                frozenset(kpi for kpi, _ in years),
            )
            if missed
            else []
        )
        why_missed = [
            missed_kind(f, found, shown, units.get(f["kpi"]) == "percent")
            for f in missed
        ]
        url = doc["source_url"]
        doc_type = f"type: {row['document_type']}"
        slices: dict[str, dict[str, int]] = defaultdict(lambda: defaultdict(int))
        for c in kept:
            group = (
                SEGMENTS
                if c.proposal.member
                else group_of(c.proposal.kpi, c.proposal.kind, categories)
            )
            slices[group]["kept"] += 1
            slices[group]["wrong"] += c in wrong
            if corroborated(c, company.known):
                slices[group]["auto"] += 1
                slices[group]["auto_wrong"] += c in wrong
        for c in wrong:
            p = c.proposal
            kind = wrong_kind(c, facts)
            errors[doc["split"]][f"wrong: {kind}"] += 1
            outcomes.append(
                {
                    "url": url,
                    "key": _key(
                        p.kpi, p.kind, p.fiscal_year, period_of(c), _amount(c), p.member
                    ),
                    "status": f"wrong: {kind}",
                    "group": (
                        SEGMENTS if p.member else group_of(p.kpi, p.kind, categories)
                    ),
                    "type": row["document_type"],
                }
            )
        for f in facts:
            if f.get("optional"):
                continue
            key = _key(
                f["kpi"],
                f["kind"],
                f["fiscal_year"],
                f["period"],
                _fact_amount(f),
                f.get("member") or "",
            )
            status = "right"
            group = (
                SEGMENTS
                if f.get("member")
                else group_of(f["kpi"], f["kind"], categories)
            )
            slices[group]["golden"] += 1
            if f in missed:
                kind = why_missed[missed.index(f)]
                errors[doc["split"]][f"missed: {kind.split(':')[0]}"] += 1
                status = f"missed: {kind}"
                slices[group]["unshown"] += kind == "not shown"
            else:
                slices[group]["right"] += 1
            outcomes.append(
                {
                    "url": url,
                    "key": key,
                    "status": status,
                    "group": group,
                    "type": row["document_type"],
                }
            )
        for key in (doc["set"], f"ALL {doc['split']}", "ALL"):
            t = totals[key]
            t["documents"] += 1
            t["proposed"] += len(found)
            t["kept"] += len(kept)
            t["wrong"] += len(wrong)
            t["right"] += right
            t["golden"] += right + len(missed)
        sliced[doc_type]["documents"] += 1
        for group, counts in slices.items():
            names = [group, doc_type]
            if group != "GAAP results":
                names.append("all but GAAP results")
            for name in names:
                for field, n in counts.items():
                    sliced[name][field] += n
        if args.verbose:
            print(f"\n{row['published_date']} {doc['set']} {url}")
            for c in found:
                p = c.proposal
                mark = (
                    f"DROP {c.dropped}"
                    if c.dropped
                    else (f"WRONG: {wrong_kind(c, facts)}" if c in wrong else "ok")
                )
                amount = _amount(c) if not c.dropped else str(p.value or p.low)
                print(
                    f"   [{mark}] {p.kind} {p.kpi} FY{p.fiscal_year} "
                    f'{period_of(c)} {amount} <{p.measure}> "{p.quote[:100]}"'
                )
            for f, kind in zip(missed, why_missed):
                print(
                    f"   [MISSED: {kind}] {f['kind']} {f['kpi']} "
                    f"FY{f['fiscal_year']} {f['period']} {_fact_amount(f)}"
                )

    examples = os.getenv("KPI_LLM_EXAMPLES") or llm.EXAMPLES_CSV.name
    mode = "production" if args.production else "model only"
    print(
        f"\nmodel {model}, prompt v{llm.PROMPT_VERSION}, examples {examples}, "
        f"{mode}, {llm.batch_size()} sentences a request: "
        f"{stats.get('sentences', 0)} candidate sentences in "
        f"{stats.get('requests', 0)} requests, "
        f"{stats.get('verified', 0)} kept facts asked about again, "
        f"{stats.get('unusable', 0)} unusable facts, {stats.get('failed', 0)} failed, "
        f"{stats.get('segment facts unscored', 0)} segment facts in documents "
        "not labelled for segments"
    )
    if ask.misses:
        print(
            f"{ask.misses} answered now in {ask.seconds:.0f}s of model time "
            f"({ask.seconds / ask.misses:.1f}s each); {ask.hits} from the cache; "
            f"server primed with {getattr(ask.ask, 'warmups', 0)} openings"
        )
    else:
        print(f"all {ask.hits} answers from the cache (no timing)")
    for line in llm.usage_lines(ask, verify_ask):
        print(line)
    print(
        f"{'set':<22}{'docs':>5}{'proposed':>9}{'kept':>6}{'right':>6}"
        f"{'wrong':>6}{'golden':>7}{'precision':>10}{'recall':>8}"
    )
    for key in sorted(totals, key=lambda k: (k.startswith("ALL"), k)):
        t = totals[key]
        precision = (t["kept"] - t["wrong"]) / t["kept"] if t["kept"] else None
        recall = t["right"] / t["golden"] if t["golden"] else None
        print(
            f"{key:<22}{t['documents']:>5}{t['proposed']:>9}{t['kept']:>6}"
            f"{t['right']:>6}{t['wrong']:>6}{t['golden']:>7}"
            f"{_percent(precision):>10}{_percent(recall):>8}"
        )
    print(
        f"\n{'slice':<24}{'docs':>5}{'kept':>6}{'right':>6}{'wrong':>6}"
        f"{'golden':>7}{'precision':>10}{'recall':>8}{'shown':>7}"
        f"{'auto':>6}{'auto prec':>10}"
    )
    order = [*GROUPS, "all but GAAP results", *sorted(k for k in sliced if ":" in k)]
    for key in order:
        if key not in sliced:
            continue
        t = sliced[key]
        precision = (t["kept"] - t["wrong"]) / t["kept"] if t["kept"] else None
        recall = t["right"] / t["golden"] if t["golden"] else None
        shown_share = (
            (t["golden"] - t["unshown"]) / t["golden"] if t["golden"] else None
        )
        auto = t["auto"] / t["kept"] if t["kept"] else None
        auto_precision = (
            (t["auto"] - t["auto_wrong"]) / t["auto"] if t["auto"] else None
        )
        print(
            f"{key:<24}{t['documents'] or '':>5}{t['kept']:>6}{t['right']:>6}"
            f"{t['wrong']:>6}{t['golden']:>7}{_percent(precision):>10}"
            f"{_percent(recall):>8}{_percent(shown_share):>7}"
            f"{_percent(auto):>6}{_percent(auto_precision):>10}"
        )
    for split in sorted(errors):
        listed = ", ".join(f"{n} {kind}" for kind, n in errors[split].most_common())
        print(f"errors in {split}: {listed}")
    result = {
        "model": model,
        "prompt": llm.PROMPT_VERSION,
        "examples": examples,
        "batch": llm.batch_size(),
        "totals": {k: dict(v) for k, v in totals.items()},
        "slices": {k: dict(v) for k, v in sliced.items()},
        "outcomes": outcomes,
        "unscored_segment_facts": unscored_facts,
    }
    if args.out:
        Path(args.out).write_text(json.dumps(result, indent=1))
    if args.base:
        lines = compare(json.loads(Path(args.base).read_text()), result)
        print(f"\nagainst {args.base}: {len(lines)} facts changed")
        print("\n".join(lines))
    return 0


def _percent(value: Optional[float]) -> str:
    return "-" if value is None else f"{100 * value:.0f}%"


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--split", choices=("dev", "test"), help="Only this split")
    parser.add_argument("--only", help="Run the golden sets whose name contains this")
    parser.add_argument(
        "--since", type=int, help="Only documents published in this year or later"
    )
    parser.add_argument(
        "--until", type=int, help="Only documents published in this year or earlier"
    )
    parser.add_argument(
        "--production",
        action="store_true",
        help="Run as kpi_propose does: tables win where they print the result",
    )
    parser.add_argument(
        "--no-verify",
        action="store_true",
        help="Skip the second question about each kept proposal",
    )
    parser.add_argument(
        "--jobs",
        type=int,
        default=int(os.getenv("KPI_EVAL_JOBS") or 1),
        help="Documents asked about at once (KPI_EVAL_JOBS); each also sends "
        "KPI_LLM_PARALLEL requests at once",
    )
    parser.add_argument("--out", help="Save this run's outcome, fact by fact")
    parser.add_argument("--base", help="An earlier --out file to compare with")
    parser.add_argument("--base-url", help="Default KPI_LLM_BASE_URL")
    parser.add_argument("--model", help="Default KPI_LLM_MODEL")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.WARNING)
    load_dotenv()
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
