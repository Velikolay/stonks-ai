"""Read the entity graph's mentions from the stored business, risk factors and
proxy sections.

Usage:
    python -m filings.scripts.graph_propose --companies 1,2 [--rules-only]
        [--years 3] [--sections business,risk_factors] [--dry-run] [--replace]
        [--no-verify]

Two readers, each writing ``raw.relationship_mentions`` once
(docs/entity-graph.md, phase 2):

- The rule: each stored proxy's compensation peer group
  (:mod:`filings.graph.peers`), every name a ``benchmarks_against``
  mention, accepted by the rule as it is written. No model. A mention the
  rule accepted before and no longer reads from its proxy (a heading, half
  a wrapped name, after a change to the reader) is rejected by the rule as
  ``not read``, and accepted again if it reads it again; a reader's
  decision is never changed.
- The model (unless ``--rules-only``): each stored business section of the
  company's latest ``--years`` fiscal years, the competitors it names
  (``competes_with``) and the activities it describes the company's and
  its segments' business as (``engaged_in``), and each stored risk factors
  section of its latest ``--years``, the competitors they name; checked
  and verified (:mod:`filings.graph.propose`). ``--sections`` narrows the
  sections read. These stay proposed until a reader decides them.

``--dry-run`` writes nothing and asks the model nothing: it counts the
peer group mentions and the requests the model part would send with
their prompt characters, for an estimate before a run is approved. ``--replace`` first deletes the company's undecided
model mentions, so a run after a prompt change leaves no old proposal
beside its own. The model's settings are the KPI tier's (``KPI_LLM_*``,
env.example), and its answers are cached as that tier's are. Then ``make
refresh STAGES=graph`` builds the edges of the accepted mentions.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import re
import sys
from dataclasses import dataclass, field
from typing import Any, Optional, Sequence

import asyncpg
import polars as pl
from dotenv import load_dotenv

from filings.core import db
from filings.documents.peer_groups import peer_lists
from filings.documents.store import BlobStore
from filings.documents.text import document_text
from filings.entities import identifiers as identifiers_module
from filings.graph import mentions_store, peers, propose
from filings.graph.mentions import BENCHMARKS_AGAINST, COMPETES_WITH, ENGAGED_IN
from filings.graph.resolve import Index, index

logger = logging.getLogger(__name__)

#: Segment names that are no business to ask about.
_NO_BUSINESS = re.compile(r"^(?:all\s+)?other(?:s)?$", re.I)
#: The characters a token stands for, for the estimate.
CHARS_PER_TOKEN = 4


@dataclass
class Estimate:
    """What a dry run would have sent."""

    requests: int = 0
    prompt_chars: int = 0
    by_company: dict[int, tuple[int, int]] = field(default_factory=dict)

    def add(self, company_id: int, prompts: Sequence[str]) -> None:
        requests, chars = self.by_company.get(company_id, (0, 0))
        n = sum(len(p) for p in prompts)
        self.by_company[company_id] = (requests + len(prompts), chars + n)
        self.requests += len(prompts)
        self.prompt_chars += n


async def name_index(
    conn: asyncpg.Connection, company_id: int, curated: bool = True
) -> Index:
    """The name index the graph refresh builds for the company. With
    ``curated`` false, the index of filed data alone: no ``entities.csv``
    or ``entity-aliases.csv`` row and no name GLEIF gives a pinned entity,
    so the links eval asks about its golden names as the linker first did,
    and not with the answers its accepted links exported."""

    async def frame(sql: str, *args: Any) -> pl.DataFrame:
        rows = [dict(r) for r in await conn.fetch(sql, *args)]
        return pl.DataFrame(rows) if rows else pl.DataFrame()

    identifiers = await frame(
        "SELECT entity, scheme, value, company_id, source, valid_from, valid_to "
        "FROM core.entity_identifiers WHERE $1 OR source <> $2",
        curated,
        identifiers_module.GLEIF,
    )
    entities, aliases = pl.DataFrame(), pl.DataFrame()
    if curated:
        entities = await frame("SELECT key, name, kind FROM config.entities")
        aliases = await frame(
            "SELECT company_id, name, entity, member, from_year, to_year "
            "FROM config.entity_aliases "
            "WHERE company_id IN (0, $1)",
            company_id,
        )
    if identifiers.is_empty():
        identifiers = pl.DataFrame(
            schema={
                "entity": pl.String,
                "scheme": pl.String,
                "value": pl.String,
                "company_id": pl.Int64,
                "source": pl.String,
                "valid_from": pl.Date,
                "valid_to": pl.Date,
            }
        )
    if entities.is_empty():
        entities = pl.DataFrame(
            schema={"key": pl.String, "name": pl.String, "kind": pl.String}
        )
    if aliases.is_empty():
        aliases = pl.DataFrame(
            schema={
                "company_id": pl.Int64,
                "name": pl.String,
                "entity": pl.String,
                "member": pl.String,
                "from_year": pl.Int64,
                "to_year": pl.Int64,
            }
        )
    return index(identifiers, entities, aliases)


async def stored_documents(
    conn: asyncpg.Connection, company_id: int, document_type: str
) -> list[asyncpg.Record]:
    return list(
        await conn.fetch(
            "SELECT id, url, sha256, form_type, published_date, fiscal_year, "
            "document_type "
            "FROM docs.source_documents WHERE company_id = $1 AND document_type = $2 "
            "ORDER BY published_date, id",
            company_id,
            document_type,
        )
    )


def peer_group_rows(
    company_id: int, docs: Sequence[Any], store: BlobStore, idx: Index
) -> list[dict[str, Any]]:
    """The mentions the peer groups of ``docs`` (stored proxies) give."""
    rows: list[dict[str, Any]] = []
    for doc in docs:
        data = store.get(doc["sha256"])
        if data is None:
            logger.warning("Document %s is not in the blob store", doc["url"])
            continue
        found = peers.peer_mentions(
            peer_lists(data), idx, company_id, doc["fiscal_year"]
        )
        for m in found:
            rows.append(
                dict(
                    company_id=company_id,
                    predicate=BENCHMARKS_AGAINST,
                    subject="",
                    object=m.name,
                    ticker=m.ticker,
                    detail="",
                    source_url=doc["url"],
                    document_type="proxy",
                    published_date=doc["published_date"],
                    fiscal_year=doc["fiscal_year"],
                    quote=m.quote,
                    method=peers.RULE,
                )
            )
    return rows


@dataclass
class PeerGroupsRead:
    """What reading a company's stored proxies gave: the mentions found
    (or new, where written), those the rule accepted, and those it decided
    again (rejected as no longer read, accepted again)."""

    found: int
    accepted: int = 0
    withdrawn: int = 0
    restored: int = 0


async def read_peer_groups(
    conn: asyncpg.Connection,
    company_id: int,
    store: BlobStore,
    idx: Index,
    write: bool = True,
) -> PeerGroupsRead:
    """The peer groups of the company's stored proxies as mentions, each
    accepted by the rule, and the rule's earlier decisions in those
    proxies settled by what it reads now. Without ``write``, the mentions
    found, and nothing is written."""
    docs = await stored_documents(conn, company_id, "proxy")
    readable = [d for d in docs if d["sha256"] in store]
    for doc in docs:
        if doc["sha256"] not in store:
            logger.warning("Document %s is not in the blob store", doc["url"])
    rows = peer_group_rows(company_id, readable, store, idx)
    if not write:
        return PeerGroupsRead(len(rows))
    async with conn.transaction():
        new = await mentions_store.insert(conn, rows)
        accepted = await mentions_store.accept_by_rule(conn, [company_id], peers.RULE)
        withdrawn, restored = await mentions_store.settle_by_rule(
            conn,
            company_id,
            peers.RULE,
            [d["url"] for d in readable],
            {mentions_store.mention_key(r) for r in rows},
        )
    return PeerGroupsRead(new, accepted, withdrawn, restored)


async def company_names(
    conn: asyncpg.Connection, company_id: int
) -> tuple[str, list[str]]:
    """The company's name as its graph shows it, and every name its graph
    gives it."""
    node = await conn.fetchrow(
        "SELECT id, name FROM derived.graph_nodes WHERE company_id = $1 "
        "AND kind = 'company'",
        company_id,
    )
    if node is None:
        raise RuntimeError(
            f"company {company_id} has no graph: run make refresh STAGES=graph"
        )
    names = [
        r["name"]
        for r in await conn.fetch(
            "SELECT DISTINCT name FROM derived.graph_names WHERE company_id = $1 "
            "AND node_id = $2",
            company_id,
            node["id"],
        )
    ]
    return str(node["name"]), sorted({str(node["name"]), *names})


async def year_segments(
    conn: asyncpg.Connection, company_id: int, year: int
) -> list[str]:
    """The company's segments of the fiscal year (or the year beside it)."""
    rows = await conn.fetch(
        "SELECT DISTINCT name FROM derived.graph_nodes WHERE company_id = $1 "
        "AND kind = 'segment' AND first_year <= $2 + 1 AND last_year >= $2 - 1 "
        "ORDER BY name",
        company_id,
        year,
    )
    return [r["name"] for r in rows if not _NO_BUSINESS.match(r["name"])]


async def segment_words(
    conn: asyncpg.Connection,
    company_id: int,
    segments: Sequence[str],
    activities: Sequence[propose.Activity],
    tagged: Optional[dict[str, set[str]]] = None,
) -> dict[str, propose.SegmentWords]:
    """What names each listed segment in a sentence: its names in the graph,
    and the patterns of the activities it is tagged with, by a mention no
    reader rejected or by this run's business sections (``tagged``)."""
    if not segments:
        return {}
    names: dict[str, set[str]] = {s: {s} for s in segments}
    for r in await conn.fetch(
        "SELECT n.name AS segment, g.name FROM derived.graph_nodes n "
        "JOIN derived.graph_names g ON g.company_id = n.company_id "
        "AND g.node_id = n.id WHERE n.company_id = $1 AND n.kind = 'segment' "
        "AND n.name = ANY($2::text[])",
        company_id,
        list(segments),
    ):
        names[r["segment"]].add(r["name"])
    keys: dict[str, set[str]] = {s: set((tagged or {}).get(s, ())) for s in segments}
    for r in await conn.fetch(
        "SELECT DISTINCT m.subject, m.object FROM raw.relationship_mentions m "
        "LEFT JOIN review.relationship_decisions d USING (mention_key) "
        "WHERE m.company_id = $1 AND m.predicate = $2 "
        "AND m.subject = ANY($3::text[]) AND coalesce(d.status, '') <> 'rejected'",
        company_id,
        ENGAGED_IN,
        list(segments),
    ):
        keys[r["subject"]].add(r["object"])
    patterns = {a.key: a.pattern for a in activities}
    return {
        s: propose.SegmentWords(
            tuple(sorted(names[s], key=lambda n: (-len(n), n))),
            tuple(patterns[k] for k in sorted(keys[s]) if k in patterns),
        )
        for s in segments
    }


async def stored_activities(conn: asyncpg.Connection) -> list[propose.Activity]:
    rows = await conn.fetch(
        "SELECT key, name, description, pattern FROM config.activities ORDER BY key"
    )
    return propose.activities_of(dict(r) for r in rows)


@dataclass
class SectionRead:
    """What one business section or risk factors section gave: the kept
    proposals by predicate, the candidate sentences' text, and the prompts
    (asked, or only counted)."""

    proposals: dict[str, list[propose.Proposal]]
    shown: str
    prompts: list[str]


async def read_section(
    conn: asyncpg.Connection,
    company_id: int,
    doc: Any,
    text: str,
    ask: Optional[propose.Ask],
    verify: Optional[propose.Ask],
    activities: Sequence[propose.Activity],
    company: str,
    own_names: Sequence[str],
    tagged: Optional[dict[str, set[str]]] = None,
) -> SectionRead:
    """The model's competitors of one stored business section or risk
    factors section, and a business section's activities; without ``ask``,
    only the prompts it would send. A risk factors section's competitor
    stays on its segment only where its sentence names the segment
    (:func:`segment_words`, with the activities this run's business
    sections tagged, ``tagged``)."""
    year = int(doc["fiscal_year"])
    segments = await year_segments(conn, company_id, year)
    form = str(doc["form_type"] or "10-K")
    kind = str(doc["document_type"])
    section = propose.SECTIONS[kind]
    rivals = propose.competitor_sentences(text)
    described = (
        propose.activity_sentences(text, activities)
        if kind in propose.ACTIVITY_SECTIONS
        else []
    )
    shown = "\n".join([*(r.text for r in rivals), *(d.text for d, _ in described)])
    prompts = [
        propose.competitor_prompt(company, form, year, segments, b, section)
        for b in propose.batches(rivals)
    ] + [
        propose.activity_prompt(company, form, year, segments, activities, b)
        for b in propose.batches(described)
    ]
    if ask is None:
        return SectionRead({}, shown, prompts)
    words = (
        await segment_words(conn, company_id, segments, activities, tagged)
        if kind in propose.NAMED_SEGMENT_SECTIONS
        else None
    )
    found = propose.propose_competitors(
        ask, company, form, year, segments, own_names, rivals, verify, section, words
    )
    engaged = propose.propose_activities(
        ask, company, form, year, segments, activities, described, verify
    )
    return SectionRead({COMPETES_WITH: found, ENGAGED_IN: engaged}, shown, prompts)


async def read_sections(
    conn: asyncpg.Connection,
    company_id: int,
    store: BlobStore,
    ask: Optional[propose.Ask],
    verify: Optional[propose.Ask],
    method: str,
    years: int,
    estimate: Estimate,
    kinds: Sequence[str] = tuple(propose.SECTIONS),
) -> int:
    """The model's mentions of the company's latest ``years`` business
    sections and risk factors sections (``kinds``), each kind counted back
    from its own latest year; the count new. Without ``ask``, only counts
    what would be asked. Business sections are read first, so the risk
    factors' segment check reads the activities they tag."""
    documents = []
    for kind in [k for k in propose.SECTIONS if k in kinds]:
        stored = await stored_documents(conn, company_id, kind)
        latest = max(
            (d["fiscal_year"] for d in stored if d["fiscal_year"]), default=None
        )
        if latest is not None:
            documents += [
                d
                for d in stored
                if d["fiscal_year"] is not None and d["fiscal_year"] > latest - years
            ]
    if not documents:
        return 0
    company, own_names = await company_names(conn, company_id)
    activities = await stored_activities(conn)
    rows: list[dict[str, Any]] = []
    tagged: dict[str, set[str]] = {}
    for doc in documents:
        year = doc["fiscal_year"]
        data = store.get(doc["sha256"])
        if data is None:
            logger.warning("Document %s is not in the blob store", doc["url"])
            continue
        read = await read_section(
            conn,
            company_id,
            doc,
            document_text(data, "html"),
            ask,
            verify,
            activities,
            company,
            own_names,
            tagged,
        )
        for p in read.proposals.get(ENGAGED_IN, []):
            if p.segment:
                tagged.setdefault(p.segment, set()).add(p.name)
        if ask is None:
            estimate.add(company_id, read.prompts)
            continue
        for predicate, proposals in read.proposals.items():
            for p in proposals:
                rows.append(
                    dict(
                        company_id=company_id,
                        predicate=predicate,
                        subject=p.segment,
                        object=p.name,
                        ticker="",
                        detail=p.detail,
                        source_url=doc["url"],
                        document_type=doc["document_type"],
                        published_date=doc["published_date"],
                        fiscal_year=year,
                        quote=p.sentence.text,
                        method=method,
                    )
                )
    return await mentions_store.insert(conn, rows)


def model_ask(base_url: Optional[str]) -> tuple[Any, Any, str]:
    """The KPI tier's client and cache, and the model's name."""
    import os

    from filings.kpis import llm

    model = os.getenv("KPI_LLM_MODEL") or ""
    if not model:
        raise llm.ConfigError("KPI_LLM_MODEL is not set (env.example)")
    ask = llm.CachedAsk(llm.openai_ask(base_url, model), model)
    return ask, llm.verifier_ask(ask, base_url), model


async def _run(args: argparse.Namespace) -> int:
    dsn = db.to_dsn(db.database_url_from_env())
    conn = await asyncpg.connect(dsn)
    store = BlobStore()
    estimate = Estimate()
    ask = verify = None
    method = ""
    if not args.rules_only and not args.dry_run:
        ask, verify, model = model_ask(args.base_url)
        method = f"llm:{model}:{propose.PROMPT_VERSION}"
        if args.no_verify:
            verify = None
    failed = False
    try:
        ids = [int(i) for i in args.companies.split(",")]
        for company_id in ids:
            try:
                idx = await name_index(conn, company_id)
                read = await read_peer_groups(
                    conn, company_id, store, idx, write=not args.dry_run
                )
                if args.dry_run:
                    print(
                        f"company {company_id}: {read.found} peer group mentions found"
                    )
                else:
                    print(
                        f"company {company_id}: {read.found} peer group mentions new, "
                        f"{read.accepted} accepted by {peers.RULE}, "
                        f"{read.withdrawn} no longer read, {read.restored} read again"
                    )
                if args.rules_only:
                    continue
                if args.replace and not args.dry_run:
                    gone = await mentions_store.delete_undecided(
                        conn, [company_id], [COMPETES_WITH, ENGAGED_IN]
                    )
                    print(
                        f"company {company_id}: {gone} undecided model mentions deleted"
                    )
                written = await read_sections(
                    conn,
                    company_id,
                    store,
                    ask,
                    verify,
                    method,
                    args.years,
                    estimate,
                    args.sections.split(","),
                )
                if not args.dry_run:
                    print(f"company {company_id}: {written} model mentions new")
            except Exception:  # noqa: BLE001 - one company must not stop the run
                logger.exception("graph-propose of company %s failed", company_id)
                failed = True
    finally:
        await conn.close()
    if args.dry_run:
        for company_id, (requests, chars) in sorted(estimate.by_company.items()):
            print(
                f"company {company_id}: {requests} requests, "
                f"~{chars // CHARS_PER_TOKEN:,} prompt tokens"
            )
        print(
            f"would send {estimate.requests} requests, "
            f"~{estimate.prompt_chars // CHARS_PER_TOKEN:,} prompt tokens "
            "(the verifier's questions, one per competitor found, come on top)"
        )
    elif ask is not None:
        from filings.kpis import llm

        for line in llm.usage_lines(ask, verify or ask):
            print(line)
    return 1 if failed else 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument(
        "--companies", required=True, help="Comma-separated company ids"
    )
    parser.add_argument(
        "--rules-only", action="store_true", help="Read the peer groups only; no model"
    )
    parser.add_argument(
        "--years", type=int, default=3, help="The latest fiscal years the model reads"
    )
    parser.add_argument(
        "--sections",
        default=",".join(propose.SECTIONS),
        help="The sections the model reads: business, risk_factors",
    )
    parser.add_argument(
        "--dry-run", action="store_true", help="Count the model's requests; ask nothing"
    )
    parser.add_argument(
        "--replace",
        action="store_true",
        help="Delete the company's undecided model mentions first",
    )
    parser.add_argument(
        "--no-verify", action="store_true", help="Leave the verifier's questions out"
    )
    parser.add_argument("--base-url", default=None, help="Default KPI_LLM_BASE_URL")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    unknown = set(args.sections.split(",")) - set(propose.SECTIONS)
    if unknown:
        parser.error(f"unknown section(s): {', '.join(sorted(unknown))}")
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(levelname)s %(name)s: %(message)s",
    )
    load_dotenv()
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
