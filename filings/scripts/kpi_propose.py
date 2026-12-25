"""Propose KPI facts and guidance from prose documents with a local model.

Usage:
    python -m filings.scripts.kpi_propose --companies 6,7 [--types transcript,letter]
        [--since 2023-01-01] [--dry-run] [--replace]

For each stored transcript, set of prepared remarks, letter, CFO commentary,
release, deck and report, the model proposes figures for the company's KPIs
from the sentences that name one. A proposal is kept only when it passes the
checks of :mod:`filings.kpis.proposals`: its quote is in the document, prints
its number and names the KPI, its period is possible, the sentence's own
words allow it, and the verifier does not object. It is inserted into
``raw.kpi_prose_facts``, where it is a proposal until it is decided
(:mod:`filings.kpis.facts_store`): by ``make kpi-accept`` where a rule
allows, else on the KPI page with ``?review=1``, after a look at its
``source_url``. A result that a table cell already prints is skipped: the
table's figure is exact and wins anyway.

A fact already stored (same KPI, kind, period, issue date, source and
amounts) is not inserted twice, and one a manual fact already states for
that period and source is skipped. A run after a change to the prompt or the
checks leaves the earlier run's proposals beside its own; ``--replace``
first deletes the undecided model facts of the run's own scope (companies,
document types, dates, KPIs), and does nothing when a request failed. Facts
with a decision are never deleted. Run ``make refresh STAGES=kpi`` after
reviewing.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import os
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from decimal import Decimal
from typing import Any, Optional, Sequence

import asyncpg
from dotenv import load_dotenv

from filings.core import db
from filings.core.inputs import CompanyData
from filings.documents.store import BlobStore
from filings.documents.text import document_text
from filings.fiscal_periods import PERIODIC_FORMS, FiscalCalendar, calendar_from_db
from filings.kpis import facts_store, llm
from filings.kpis.proposals import (
    HALVES,
    PRINTS,
    QUARTERS,
    STATEMENT_GROWTH,
    STATEMENT_QUARTERS,
    STATEMENT_YEARS,
    TABLE_PRINTS,
    Candidate,
    Series,
    annual_report,
    candidates,
)
from filings.kpis.segments import company_segments
from filings.kpis.stages import KPIS, guidance
from filings.kpis.stages.statements import RATE_BASES, REPRINTED
from filings.refresh import pipeline, published

logger = logging.getLogger(__name__)

#: The document types the model is asked about by default. MD&A sections
#: joined once a year to date stated through a quarter was read as its own
#: span, not the quarter (decision 12co D1 B).
PROSE_TYPES = (
    "transcript",
    "remarks",
    "letter",
    "commentary",
    "release",
    "deck",
    "report",
    "mdna",
    "employees",
)

#: Document types asked about some KPIs only: an annual report's headcount
#: section (:mod:`filings.documents.employees`) states the headcount and
#: little else a KPI could take.
TYPE_KPIS = {"employees": frozenset({"employees"})}
#: The guidance stage, whose reading of the forecast columns says which
#: guidance a document's own table prints (:func:`table_forecasts`).
GUIDANCE = next(stage for stage in KPIS.stages if stage.name == "kpi_guidance")


def own_specs(specs: list[llm.KpiSpec], document_type: str) -> list[llm.KpiSpec]:
    """The KPIs a document of this type is asked about (``TYPE_KPIS``)."""
    scope = TYPE_KPIS.get(document_type)
    return specs if scope is None else [s for s in specs if s.kpi in scope]


async def table_values(
    conn: asyncpg.Connection, company_id: int
) -> dict[tuple, Decimal]:
    """Each result a table of the period's own documents prints, by (KPI,
    fiscal year, quarter or None for the year), with its value.

    A later document's print of the period does not count: it ranks after
    the period's own prints (``_with_own_period`` in
    :mod:`filings.kpis.stages.normalized`), so prose of the period's own
    documents is still the period's figure there, and the model is shown
    it. ASML's Q1 2003 release states its backlog of 87 units in a
    sentence, and a 2004 table's reprint of 93 had kept the sentence from
    the model. A document is the period's own where the company's next
    fiscal quarter had not ended at its publication, a quarter ending on
    the date most of its quarter and year rows print, as the stage reads
    it."""
    rows = await conn.fetch(
        "WITH k AS ("
        "  SELECT * FROM derived.kpi_facts_normalized WHERE company_id = $1"
        "), quarter_end AS ("
        "  SELECT fiscal_year, fiscal_quarter, "
        "         mode() WITHIN GROUP (ORDER BY period_end) AS quarter_end "
        "  FROM k WHERE period_months IN (3, 12) AND period_end IS NOT NULL "
        "  GROUP BY fiscal_year, fiscal_quarter"
        # The next fiscal quarter's end: its rows', else its filing's, else
        # three months after the quarter's own end (the stage asks the
        # fiscal calendar), else the next end a later quarter's rows print.
        # A quarter of balances only (ASML's Q2 2003) is no reason to run on.
        "), next_end AS ("
        "  SELECT q.fiscal_year, q.fiscal_quarter, coalesce("
        "    n.quarter_end, "
        "    (SELECT min(fl.fiscal_period_end) FROM core.filings fl "
        "     WHERE fl.company_id = $1 AND fl.id > 0 "
        "       AND fl.form_type = ANY($4::text[]) "
        "       AND fl.fiscal_year = q.next_year "
        "       AND fl.fiscal_quarter = q.next_quarter), "
        "    (e.quarter_end + interval '3 months')::date, "
        "    min(e.quarter_end) OVER ("
        "      ORDER BY q.fiscal_year, q.fiscal_quarter "
        "      ROWS BETWEEN 1 FOLLOWING AND UNBOUNDED FOLLOWING)"
        "  ) AS next_end "
        "  FROM (SELECT DISTINCT fiscal_year, fiscal_quarter, "
        "    CASE WHEN fiscal_quarter < 4 THEN fiscal_year "
        "      ELSE fiscal_year + 1 END AS next_year, "
        "    CASE WHEN fiscal_quarter < 4 THEN fiscal_quarter + 1 "
        "      ELSE 1 END AS next_quarter FROM k) q "
        "  LEFT JOIN quarter_end e USING (fiscal_year, fiscal_quarter) "
        "  LEFT JOIN quarter_end n "
        "    ON n.fiscal_year = q.next_year AND n.fiscal_quarter = q.next_quarter"
        ") "
        "SELECT f.kpi, f.fiscal_year, f.fiscal_quarter, f.period_months, f.value "
        "FROM k f "
        "JOIN next_end n USING (fiscal_year, fiscal_quarter) "
        "LEFT JOIN LATERAL (SELECT d.statement_label FROM config.kpi_definitions d "
        "  WHERE d.kpi = f.kpi AND d.company_id IN (0, f.company_id) "
        "  ORDER BY d.company_id DESC LIMIT 1) d ON true "
        "WHERE NOT f.is_duplicate "
        # The company's own figures: a segment's row is not the KPI's total.
        # A figure the statement tables hold wins its slot over the release's
        # table print, and covers it just the same.
        "AND f.source IN ('statement', 'company_facts', 'table') AND f.axis = '' "
        # A print of a later document than the period's own covers nothing,
        # nor does a statement figure only a later filing reprinted
        # (.statements.is_reprint).
        "AND (f.source = 'statement' OR n.next_end IS NULL "
        "  OR n.next_end >= f.published_date) "
        "AND strpos(coalesce(f.source_quote, ''), $3) = 0 "
        # A rate the statements divide out only fills a slot no document
        # prints, so it covers nothing: prose may still state it
        # (.statements.RATE_BASES).
        "AND NOT (f.source = 'statement' "
        "  AND coalesce(d.statement_label = ANY($2::text[]), false))",
        company_id,
        [published.LINES[line].label for line in RATE_BASES],
        REPRINTED,
        list(PERIODIC_FORMS),
    )
    out = {}
    for r in rows:
        quarter = None if r["period_months"] == 12 else r["fiscal_quarter"]
        out[(r["kpi"], r["fiscal_year"], quarter)] = r["value"]
    return out


async def table_forecasts(
    conn: asyncpg.Connection, company_id: int
) -> dict[str, frozenset[tuple[str, int, Optional[int]]]]:
    """Per document URL, the guidance its forecast columns print: the
    guidance stage's own reading of the cells, from the inputs a refresh
    would give it (:func:`.guidance.table_forecasts`). ``kpi_guidance``
    keeps one issue of an outlook repeated in a report cycle, so it no
    longer says every document whose table prints one."""
    data = CompanyData(company_id, views=published.VIEWS)
    stages = [GUIDANCE]
    await pipeline.load_inputs(
        conn, data, stages, await pipeline.load_overrides(conn, stages)
    )
    return guidance.table_forecasts(data)


async def series_of(conn: asyncpg.Connection, company_id: int) -> Series:
    """Each KPI's values by quarter order, undimensioned, for the plausibility check."""
    rows = await conn.fetch(
        "SELECT kpi, fiscal_year * 4 + fiscal_quarter - 1 AS at, value "
        "FROM derived.quarterly_kpis WHERE company_id = $1 AND axis = '' "
        "UNION ALL SELECT kpi, fiscal_year * 4 + fiscal_half * 2 - 1, value "
        "FROM derived.half_yearly_kpis WHERE company_id = $1 AND axis = ''",
        company_id,
    )
    out: Series = {}
    for r in rows:
        out.setdefault(r["kpi"], []).append((r["at"], r["value"]))
    # The quarters each KPI holds, printed or calculated, which make its
    # years quarterly (``half_of_quarterly``).
    quarters = await conn.fetch(
        "SELECT kpi, fiscal_year * 4 + fiscal_quarter - 1 AS at, "
        "  bool_or(source_type <> 'calculated') AS printed "
        "FROM derived.quarterly_kpis WHERE company_id = $1 AND axis = '' "
        "GROUP BY 1, 2",
        company_id,
    )
    for r in quarters:
        out.setdefault(f"{r['kpi']}{QUARTERS}", []).append(
            (r["at"], Decimal(int(r["printed"])))
        )
    # The years each KPI holds halves in, where its six-month rates stay.
    halves = await conn.fetch(
        "SELECT DISTINCT kpi, fiscal_year FROM derived.half_yearly_kpis "
        "WHERE company_id = $1 AND axis = ''",
        company_id,
    )
    for r in halves:
        out.setdefault(f"{r['kpi']}{HALVES}", []).append((r["fiscal_year"], Decimal(1)))
    # Every print of the lines whose growth the statements decide, a later
    # filing's restatement included (``statement_growth``).
    lines = sorted(set(STATEMENT_GROWTH.values()))
    prints = await conn.fetch(
        "SELECT kpi, fiscal_year * 4 + fiscal_quarter - 1 AS at, value "
        "FROM derived.kpi_facts_normalized WHERE company_id = $1 AND axis = '' "
        "AND period_months = 3 AND kpi = ANY($2::text[])",
        company_id,
        lines,
    )
    for r in prints:
        out.setdefault(f"{r['kpi']}{PRINTS}", []).append((r["at"], r["value"]))
    # The statement figures of the KPIs whose prints are checked
    # (``off_anchor``), as the refresh read them (net income the parent's
    # share): quarters the filings print, not a fourth quarter they derive,
    # and years, at the order of the year's last quarter.
    statements = await conn.fetch(
        "SELECT f.kpi, f.period_months AS months, "
        "  f.fiscal_year * 4 + f.fiscal_quarter - 1 AS at, f.value "
        "FROM derived.kpi_facts_normalized f "
        "JOIN LATERAL (SELECT d.check_prints FROM config.kpi_definitions d "
        "  WHERE d.kpi = f.kpi AND d.company_id IN (0, f.company_id) "
        "  ORDER BY d.company_id DESC LIMIT 1) d ON d.check_prints "
        "WHERE f.company_id = $1 AND f.source = 'statement' "
        "  AND f.source_type = 'reported' AND f.axis = '' "
        "  AND f.period_months IN (3, 12)",
        company_id,
    )
    for r in statements:
        key = f"{r['kpi']}{STATEMENT_QUARTERS if r['months'] == 3 else STATEMENT_YEARS}"
        out.setdefault(key, []).append((r["at"], r["value"]))
    return out


def table_results(known: dict[tuple, Decimal]) -> frozenset[tuple[str, int, int]]:
    """The quarterly results tables already print, as ``candidates`` takes them."""
    return frozenset(key for key in known if key[2] is not None)


async def specs_of(
    conn: asyncpg.Connection, company_id: int, wanted: Optional[set[str]] = None
) -> list[llm.KpiSpec]:
    """The company's KPIs as the model is asked about them.

    A KPI defined without a ``quote_pattern`` is read from tables only
    (dividends per share, from each filing's XBRL): no sentence is a
    candidate for it, and the model's catalog leaves it out.
    """
    defs = await conn.fetch(
        "SELECT DISTINCT ON (kpi) kpi, label, unit, aggregation, description, "
        "quote_pattern, from_year, to_year FROM config.kpi_definitions "
        "WHERE company_id IN (0, $1) "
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
            r["quote_pattern"] or "",
            from_year=r["from_year"],
            to_year=r["to_year"],
        )
        for r in defs
        if r["quote_pattern"]
    ]
    # A non-GAAP KPI's GAAP line gives its pattern even when only the
    # non-GAAP one is wanted.
    return [
        spec for spec in llm.with_twins(specs) if wanted is None or spec.kpi in wanted
    ]


async def calendar_of(
    conn: asyncpg.Connection, company_id: int
) -> Optional[FiscalCalendar]:
    return await calendar_from_db(conn, company_id)


async def names_of(
    conn: asyncpg.Connection, company_id: int
) -> tuple[Optional[str], list[str]]:
    """The company's name, None when there is no such company, and its
    tickers ("MCO revenue" is Moody's own)."""
    name = await conn.fetchval(
        "SELECT name FROM core.companies WHERE id = $1", company_id
    )
    tickers = await conn.fetch(
        "SELECT ticker FROM core.tickers WHERE company_id = $1", company_id
    )
    return name, [r["ticker"] for r in tickers]


def _row(
    company_id: int,
    candidate: Candidate,
    doc: Any,
    method: str,
) -> dict[str, Any]:
    """A kept candidate as a ``proposed`` row of the table."""
    p = candidate.proposal
    return {
        "company_id": company_id,
        "kpi": p.kpi,
        "axis": p.axis,
        "member": p.member,
        "kind": p.kind,
        "fiscal_year": p.fiscal_year,
        # A half is the six months closing Q2 or Q4, and a year to date the
        # months closing its quarter.
        "fiscal_quarter": 2 * p.fiscal_half if p.fiscal_half else p.fiscal_quarter,
        "period_months": 6 if p.fiscal_half else p.months,
        "value": candidate.value,
        "low": candidate.low,
        "high": candidate.high,
        "issued_date": doc["published_date"].isoformat(),
        "source_url": doc["url"],
        "quote": p.quote,
        "method": method,
    }


def _slot(row: dict[str, Any]) -> tuple:
    """The period of a KPI one document states: a fact's key less its amounts."""
    return (
        int(row["company_id"]),
        row["kpi"],
        # A segment's figure is its own slot beside the company's.
        row.get("axis") or "",
        row.get("member") or "",
        row["kind"],
        int(row["fiscal_year"]),
        int(row["fiscal_quarter"]) if row.get("fiscal_quarter") else None,
        int(row["period_months"]) if row.get("period_months") else None,
        str(row["issued_date"]),
        row["source_url"],
    )


def _print_rows(rows: Sequence[dict[str, Any]]) -> None:
    for r in rows:
        period = f"FY{r['fiscal_year']}" + (
            f" H{r['fiscal_quarter'] // 2}"
            if r["period_months"] == 6
            else (
                f" {r['period_months']}M"
                if r["period_months"]
                else f" Q{r['fiscal_quarter']}" if r["fiscal_quarter"] else ""
            )
        )
        amount = f"{r['low']}..{r['high']}" if r["low"] is not None else str(r["value"])
        cut = f" [{r['member']}]" if r.get("member") else ""
        print(
            f"  {r['kind']:8} {r['kpi'] + cut:28} {period:10} "
            f"{amount}\n      \"{r['quote']}\"\n      {r['source_url']}"
        )


async def run(args: argparse.Namespace) -> int:
    store = BlobStore()
    model = args.model or os.getenv("KPI_LLM_MODEL") or ""
    method = f"llm:{model}:v{llm.PROMPT_VERSION}"
    ask = llm.CachedAsk(llm.openai_ask(args.base_url, model), model)
    verify_ask = llm.verifier_ask(ask, args.base_url)
    added: list[dict[str, Any]] = []
    #: Every fact this run proposes, stored already or not.
    proposed: set[str] = set()
    rerun: dict[str, dict[str, Any]] = {}
    dropped = covered = 0
    stats: dict[str, int] = {}
    # Fewer KPIs make a shorter prompt and a faster, more careful answer.
    wanted = set(args.kpis.split(",")) if args.kpis else None
    companies = [int(c) for c in args.companies.split(",")]
    # Each document also sends KPI_LLM_PARALLEL requests at once.
    jobs = max(1, args.jobs)
    asyncio.get_running_loop().set_default_executor(ThreadPoolExecutor(jobs * 2))
    conn = await asyncpg.connect(db.to_dsn(db.database_url_from_env()))
    try:
        keys = {r["fact_key"] for r in await facts_store.load(conn, companies)}
        manual = {
            _slot(dict(r))
            for r in await conn.fetch(
                "SELECT company_id, kpi, axis, member, kind, fiscal_year, fiscal_quarter, "
                "period_months, issued_date, source_url "
                "FROM config.kpi_manual_facts WHERE company_id = ANY($1::int[])",
                companies,
            )
        }
        for company_id in companies:
            name, aliases = await names_of(conn, company_id)
            if name is None:
                logger.warning("No company %s", company_id)
                continue
            specs = await specs_of(conn, company_id, wanted)
            if not specs:
                continue
            calendar = await calendar_of(conn, company_id)
            known = await table_values(conn, company_id)
            quarters = table_results(known)
            forecasts = await table_forecasts(conn, company_id)
            series = await series_of(conn, company_id)
            known_segments = await company_segments(conn, company_id)
            documents = await conn.fetch(
                "SELECT id, url, sha256, content_type, document_type, published_date, "
                "fiscal_year, fiscal_quarter, form_type FROM docs.source_documents "
                "WHERE company_id = $1 AND document_type = ANY($2::text[]) "
                "AND NOT is_image_only AND content_type IN ('html', 'pdf', 'text') "
                "AND published_date >= $3 AND published_date <= $4 "
                "ORDER BY published_date",
                company_id,
                args.types.split(","),
                args.since,
                args.until,
            )
            documents = [d for d in documents if own_specs(specs, d["document_type"])]
            gate = asyncio.Semaphore(jobs)

            async def propose_for(
                doc: asyncpg.Record,
            ) -> tuple[list[Candidate], dict[str, int]]:
                """One document's checked proposals and its own tally."""
                tally: dict[str, int] = {}
                async with gate:
                    # Read inside the gate: every document's task starts at
                    # once, and only ``jobs`` of them should hold their bytes.
                    data = await asyncio.to_thread(store.get, doc["sha256"])
                    if data is None:
                        # Its facts cannot be proposed again, so a --replace
                        # run must not delete them.
                        return [], {"missing": 1}
                    full_text = await asyncio.to_thread(
                        document_text, data, doc["content_type"]
                    )
                    found = await asyncio.to_thread(
                        candidates,
                        ask,
                        name,
                        own_specs(specs, doc["document_type"]),
                        doc["published_date"],
                        full_text,
                        calendar,
                        tally,
                        quarters,
                        series,
                        aliases=aliases,
                        # A table already prints these results, exactly;
                        # prose only repeats them, usually rounded, so the
                        # verifier is not asked about them.
                        printed=known.keys(),
                        forecast=forecasts.get(doc["url"], frozenset()),
                        verify_ask=verify_ask,
                        segments=known_segments.segments,
                        segments_of_year=known_segments.of_year,
                        lines=known_segments.lines,
                        segment_names=known_segments.names,
                        annual=annual_report(doc["form_type"], doc["document_type"]),
                    )
                return found, tally

            # Documents are asked about ``jobs`` at a time; rows are numbered
            # after, in publication order, so a run writes what a sequential
            # one would.
            results = await asyncio.gather(*(propose_for(doc) for doc in documents))
            for doc, (found, tally) in zip(documents, results):
                for key, n in tally.items():
                    stats[key] = stats.get(key, 0) + n
                for c in found:
                    if c.dropped == TABLE_PRINTS:
                        covered += 1
                        continue
                    if c.dropped:
                        dropped += 1
                        logger.info(
                            "Dropped %s %s: %s",
                            c.proposal.kpi,
                            c.proposal.quote[:80],
                            c.dropped,
                        )
                        continue
                    row = _row(company_id, c, doc, method)
                    row["fact_key"] = facts_store.fact_key(row)
                    if _slot(row) in manual:
                        continue
                    if row["fact_key"] in proposed:
                        continue
                    proposed.add(row["fact_key"])
                    rerun[row["fact_key"]] = row
                    if row["fact_key"] not in keys:
                        added.append(row)
        if args.replace and not args.dry_run:
            if stats.get("failed", 0) or stats.get("missing", 0):
                print(
                    "--replace skipped: a request failed or a document was missing "
                    "from the store, so the run is not whole"
                )
            else:
                async with conn.transaction():
                    replaced = await facts_store.delete_undecided(
                        conn,
                        companies,
                        args.types.split(","),
                        args.since,
                        args.until,
                        sorted(wanted) if wanted else None,
                    )
                    # What the run proposed again goes back in with the rest.
                    kept = await facts_store.insert(conn, list(rerun.values()))
                print(
                    f"--replace: {replaced} undecided facts deleted, "
                    f"{kept} proposed again"
                )
        if added and not args.dry_run:
            await facts_store.insert(conn, added)
    finally:
        await conn.close()
    print(
        f"{len(added)} new rows to review, {dropped} proposals dropped by the "
        f"checks, {covered} results skipped that a table already prints"
    )
    print(
        f"{stats.get('sentences', 0)} candidate sentences in "
        f"{stats.get('requests', 0)} requests ({ask.misses} answered now in "
        f"{ask.seconds:.0f}s of model time, {ask.hits} from the cache), "
        f"{stats.get('unusable', 0)} unusable facts, "
        f"{stats.get('failed', 0)} requests failed"
    )
    for line in llm.usage_lines(ask, verify_ask):
        print(line)
    if args.dry_run:
        _print_rows(added)
    # The facts that did arrive are written, but the run is not whole. A
    # failed request is asked again by a re-run (the rest is cached), so it
    # fails the run. A document missing from the blob store stays missing
    # until its documents are ingested again: a warning, or every later run
    # would fail for it.
    if stats.get("missing", 0):
        print(
            f"warning: {stats['missing']} documents missing from the store were "
            "not read; run make documents-ingest for the company to fetch them"
        )
    if stats.get("failed", 0):
        print(f"incomplete: {stats['failed']} requests failed; re-run to ask them")
        return 1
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
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Delete the undecided model facts of this run's scope first",
    )
    parser.add_argument(
        "--jobs",
        type=int,
        default=int(os.getenv("KPI_PROPOSE_JOBS") or 4),
        help="Documents asked about at once (KPI_PROPOSE_JOBS, default 4)",
    )
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING)
    load_dotenv()
    return asyncio.run(run(args))


if __name__ == "__main__":
    sys.exit(main())
