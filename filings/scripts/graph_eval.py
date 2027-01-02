"""Score the entity graph's readers against documents labelled by hand.

Usage:
    python -m filings.scripts.graph_eval [--split dev] [--only SET]
        [--rules-only] [--out run.json] [--base earlier.json] [-v]
    python -m filings.scripts.graph_eval --links [--split dev] [-v]

Each document of ``filings/graph/golden/documents.csv`` goes through the
path ``graph_propose`` takes: a proxy through the peer group rule, a
business section through the model's competitor and activity prompts,
checks and verifier, and a risk factors section through the competitor
prompt alone. What they keep is scored against ``mentions.csv``
(:mod:`filings.graph.evaluation`): precision, recall and each error by
name. ``--rules-only`` scores the proxies alone and asks the model
nothing; a run of the sections asks the model, whose answers are cached as the
KPI tier's are, so a second run of the same prompts is free. ``--out``
saves the run and ``--base`` lists what it fixed and broke against an
earlier one. Nothing is written to the database.

``--links`` scores the entity linker instead, on
``filings/graph/golden/links.csv``: each name, at its latest mention in
``derived.graph_mentions``, gets the candidates and the model's choice
``graph_link`` would give it (:mod:`filings.scripts.graph_link`), and the
choice is scored against the entity labelled (:class:`LinkScore`): right,
no candidate, another entity, missed or not golden, and the rule's
accepts apart, since they reach the alias file unread. Names are
looked up in filed data alone (no ``entities.csv`` or
``entity-aliases.csv`` row), as when the golden set was labelled, so the
links the linker exported do not answer its own questions.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import sys
from collections import Counter
from pathlib import Path
from typing import Any, Optional, Sequence

import asyncpg
from dotenv import load_dotenv

from filings.core import db
from filings.documents.peer_groups import peer_lists
from filings.documents.store import BlobStore
from filings.documents.text import document_text
from filings.entities import sec_names
from filings.graph import evaluation, link
from filings.graph.evaluation import Document, GoldenLink, LinkScore, Mention, Score
from filings.graph.mentions import BENCHMARKS_AGAINST
from filings.scripts import graph_link, graph_propose

logger = logging.getLogger(__name__)


def _pct(value: Optional[float]) -> str:
    return "-" if value is None else f"{value:.1%}"


async def _stored(conn: asyncpg.Connection, url: str) -> Optional[asyncpg.Record]:
    return await conn.fetchrow(
        "SELECT id, url, sha256, form_type, published_date, fiscal_year, document_type "
        "FROM docs.source_documents WHERE url = $1",
        url,
    )


async def read_document(
    conn: asyncpg.Connection,
    document: Document,
    store: BlobStore,
    ask: Any,
    verify: Any,
) -> tuple[Optional[list[Mention]], str]:
    """What the readers keep of one golden document, and the text they were
    shown; None where it is not stored."""
    doc = await _stored(conn, document.source_url)
    data = None if doc is None else store.get(doc["sha256"])
    if doc is None or data is None:
        return None, ""
    if doc["document_type"] == "proxy":
        idx = await graph_propose.name_index(conn, document.company_id)
        rows = graph_propose.peer_group_rows(document.company_id, [doc], store, idx)
        shown = "\n".join(
            line for found in peer_lists(data) for cell in found.cells for line in cell
        )
        return [
            Mention(r["source_url"], BENCHMARKS_AGAINST, "", r["object"], r["quote"])
            for r in rows
        ], shown
    if ask is None:
        return [], ""
    company, own_names = await graph_propose.company_names(conn, document.company_id)
    read = await graph_propose.read_section(
        conn,
        document.company_id,
        doc,
        document_text(data, "html"),
        ask,
        verify,
        await graph_propose.stored_activities(conn),
        company,
        own_names,
    )
    return [
        Mention(document.source_url, predicate, p.segment, p.name, p.sentence.text)
        for predicate, proposals in read.proposals.items()
        for p in proposals
    ], read.shown


def _print(label: str, score: Score) -> None:
    errors = ", ".join(f"{n} {reason}" for reason, n in score.errors().most_common())
    print(
        f"{label}: {len(score.right)} right, {len(score.wrong)} wrong, "
        f"{len(score.missed)} missed; precision {_pct(score.precision)}, "
        f"recall {_pct(score.recall)}" + (f" ({errors})" if errors else "")
    )


async def _mention_of(
    conn: asyncpg.Connection, golden: GoldenLink
) -> Optional[link.Unmatched]:
    """The golden name's latest mention, as graph-link asks about it,
    whatever it resolves to now."""
    rows = await conn.fetch(
        "SELECT m.company_id, c.name AS company, m.predicate, m.object, m.fiscal_year, "
        "m.quote, m.source_url FROM derived.graph_mentions m "
        "JOIN core.companies c ON c.id = m.company_id "
        "WHERE m.company_id = $1 AND lower(regexp_replace(btrim(m.object), '\\s+', ' ', 'g')) "
        "= lower($2) AND m.predicate = ANY($3::text[]) "
        "ORDER BY m.fiscal_year DESC NULLS LAST, m.published_date DESC, "
        "(m.predicate = 'competes_with') DESC, m.mention_key DESC LIMIT 1",
        golden.company_id,
        " ".join(golden.name.split()),
        list(graph_link.ENTITY_PREDICATES),
    )
    if not rows:
        return None
    r = rows[0]
    return link.Unmatched(
        company_id=int(r["company_id"]),
        company=r["company"],
        predicate=r["predicate"],
        name=" ".join(r["object"].split()),
        fiscal_year=r["fiscal_year"],
        quote=r["quote"],
        source_url=r["source_url"],
    )


async def _run_links(args: argparse.Namespace) -> int:
    golden = [
        g for g in evaluation.load_links() if not args.split or g.split == args.split
    ]
    ask, _, model = graph_propose.model_ask(args.base_url)
    method = f"llm:{model}:{link.PROMPT_VERSION}"
    path = await asyncio.to_thread(sec_names.fetch)
    names = await asyncio.to_thread(lambda: link.NameList.of(sec_names.read(path)))
    conn = await asyncpg.connect(db.to_dsn(db.database_url_from_env()))
    score = LinkScore()
    unknown = []
    try:
        entities = await graph_link.company_entities(conn)
        by_line = await graph_link.lines(conn, entities)
        lookups = graph_link.Lookups(root=graph_link._cache_root())
        idxs: dict[int, Any] = {}
        for g in golden:
            u = await _mention_of(conn, g)
            if u is None:
                unknown.append(g)
                continue
            if g.company_id not in idxs:
                idxs[g.company_id] = await graph_propose.name_index(
                    conn, g.company_id, curated=False
                )
            shown = await asyncio.to_thread(
                graph_link.candidates_of,
                u,
                idxs[g.company_id],
                names,
                by_line,
                entities.get(g.company_id, []),
                lookups,
            )
            if shown is None:
                unknown.append(g)
                continue
            if shown:
                answer = await asyncio.to_thread(
                    ask, link.question(u, shown), link.LINK_SCHEMA
                )
                p = link.proposal(u, shown, answer, method)
                chosen, by_rule = (p.entity, p.member), link.rule_accepts(p)
            else:
                chosen, by_rule = ("none", ""), False
            score.add(g, chosen, [c.ident for c in shown], by_rule)
            if args.verbose and chosen not in g.idents:
                print(
                    f"    {g.company_id} {g.name!r}: chose {chosen[0]} {chosen[1]}".rstrip()
                    + f", labelled {g.entity} {g.member}".rstrip()
                    + f" ({len(shown)} candidates)"
                )
    finally:
        await conn.close()
    counts = ", ".join(f"{n} {reason}" for reason, n in score.counts().most_common())
    print(
        f"links: {len(score.right)} right of {len(score.right) + len(score.errors)}, "
        f"accuracy {_pct(score.accuracy)}" + (f" ({counts})" if counts else "")
    )
    print(
        f"accepted by {graph_link.RULE}: {score.rule_right} right, "
        f"{len(score.rule_wrong)} wrong"
        + (
            " (" + ", ".join(f"{g.company_id} {g.name}" for g in score.rule_wrong) + ")"
            if score.rule_wrong
            else ""
        )
    )
    if unknown:
        print(
            f"{len(unknown)} golden names with no mention: "
            + ", ".join(f"{g.company_id} {g.name}" for g in unknown)
        )
    from filings.kpis import llm

    for line in llm.usage_lines(ask, ask):
        print(line)
    return 0


async def _run(args: argparse.Namespace) -> int:
    if args.links:
        return await _run_links(args)
    documents = [
        d
        for d in evaluation.load_documents()
        if (not args.split or d.split == args.split)
        and (not args.only or d.set == args.only)
        and (not args.rules_only or d.predicates == (BENCHMARKS_AGAINST,))
    ]
    golden = evaluation.load_mentions()
    ask = verify = None
    if not args.rules_only and any(
        d.predicates != (BENCHMARKS_AGAINST,) for d in documents
    ):
        ask, verify, _ = graph_propose.model_ask(args.base_url)
    conn = await asyncpg.connect(db.to_dsn(db.database_url_from_env()))
    store = BlobStore()
    total = Score()
    by_predicate: dict[str, Score] = {}
    try:
        for document in documents:
            found, shown = await read_document(conn, document, store, ask, verify)
            result = evaluation.score(document, golden, found, shown)
            total.extend(result)
            for m in [
                *result.right,
                *(m for m, _ in result.wrong),
                *(m for m, _ in result.missed),
            ]:
                by_predicate.setdefault(m.predicate, Score())
            for m in result.right:
                by_predicate[m.predicate].right.append(m)
            for m, reason in result.wrong:
                by_predicate[m.predicate].wrong.append((m, reason))
            for m, reason in result.missed:
                by_predicate[m.predicate].missed.append((m, reason))
            if args.verbose:
                _print(f"{document.set} {document.source_url}", result)
                for m, reason in [*result.wrong, *result.missed]:
                    segment = f" [{m.subject}]" if m.subject else ""
                    print(f"    {reason}: {m.predicate} {m.object}{segment}")
    finally:
        await conn.close()
    for predicate, result in sorted(by_predicate.items()):
        _print(predicate, result)
    _print(f"all ({len(documents)} documents)", total)
    run: dict[str, Any] = {
        "right": evaluation.as_keys(total.right),
        "wrong": evaluation.as_keys(m for m, _ in total.wrong),
        "errors": dict(Counter(total.errors())),
    }
    if args.out:
        Path(args.out).write_text(json.dumps(run, indent=1))
    if args.base:
        changes = evaluation.compared(json.loads(Path(args.base).read_text()), run)
        for part, keys in changes.items():
            print(f"{part}: {len(keys)}")
            for key in keys:
                print("    " + " | ".join(key))
    if ask is not None:
        from filings.kpis import llm

        for line in llm.usage_lines(ask, verify or ask):
            print(line)
    return 0


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--split", choices=("dev", "test"), default=None)
    parser.add_argument("--only", default=None, help="One set of documents.csv")
    parser.add_argument(
        "--rules-only",
        action="store_true",
        help="Score the peer groups alone; no model",
    )
    parser.add_argument(
        "--links", action="store_true", help="Score the entity linker on links.csv"
    )
    parser.add_argument("--out", default=None, help="Save the run to this JSON file")
    parser.add_argument("--base", default=None, help="Compare with a saved run")
    parser.add_argument("--base-url", default=None, help="Default KPI_LLM_BASE_URL")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(levelname)s %(name)s: %(message)s",
    )
    load_dotenv()
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
