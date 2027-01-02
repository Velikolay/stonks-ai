"""Link the names no rule resolves to an entity, and export the links decided.

Usage:
    python -m filings.scripts.graph_link --companies 1,2 [--dry-run]
        [--replace] [--no-gleif]
    python -m filings.scripts.graph_link --export [--companies 1,2]

A competitor or a peer whose name the resolver leaves unmatched
(``derived.graph_mentions`` with no entity) is asked about once per
company and name, at its latest mention (docs/entity-graph.md, Entity
linking):

1. its candidates (:func:`filings.graph.link.candidates`): the entities
   of the resolver's index, the CIKs of EDGAR's full list of filer names
   (:mod:`filings.entities.sec_names`, downloaded a week at a time) each
   described by its submissions file, the onboarded companies' lines of
   that name, and GLEIF's matches (reference data only; ``--no-gleif``
   leaves them out): for a competitor always, since one is often foreign
   or private (Uber's Bolt), for a peer only where no filer's key is the
   name's. The submissions files and GLEIF's answers are kept on disk a
   week (:class:`Lookups`), so a second run or the eval reads them again
   for free; a name whose lookup failed is not asked, and the next run
   asks it;
2. the model chooses one of them or none (``KPI_LLM_*``, as the KPI tier;
   answers cached as that tier's are);
3. each answer is written once to ``raw.entity_link_proposals``, and the
   rule ``rule:one-candidate`` accepts it where the candidates were one,
   an SEC filer or an entity the index holds, and the model chose it.
   Every other proposal waits for a reader (``/admin/graph-review/links``).

A name with no candidate at all is not asked and is counted; a name
already asked is not asked again, unless ``--replace``, which first
deletes the company's undecided proposals. ``--dry-run`` gathers the
candidates (reading EDGAR and GLEIF) and asks the model nothing, for the
estimate a run is approved on.

``--export`` writes every accepted link (of ``--companies``, or all) to
the CSVs the resolver reads: a row of ``entity-aliases.csv``, the
mentioning company's own where the name is ambiguous, no entity or a
line, else the global file's; and for a GLEIF record an ``entities.csv``
row with its LEI (global). A name the file already holds for that
company is left as it is, so a row written by hand stays. Then ``make
overrides-load`` and ``make refresh STAGES=graph``.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import dataclasses
import hashlib
import json
import logging
import sys
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, Sequence

import asyncpg
from dotenv import load_dotenv

from filings.core import db, override_files
from filings.entities import gleif, sec_names, submissions
from filings.entities.gleif import LeiRecord
from filings.entities.submissions import Registrant
from filings.graph import link, links_store
from filings.graph.link import Candidate, Line, NameList, Proposal, Unmatched
from filings.graph.mentions import COMPETES_WITH, ENTITY_PREDICATES
from filings.graph.resolve import Index, legal_key, name_key
from filings.scripts import graph_propose

logger = logging.getLogger(__name__)

#: The rule that accepts a link of one candidate the model chose.
RULE = "rule:one-candidate"
ENTITY_ALIASES_CSV = "entity-aliases.csv"
ENTITIES_CSV = "entities.csv"
#: The line nodes a name may be: another onboarded company's.
LINE_KINDS = ("segment", "product", "region")


# --- Reading the database ---------------------------------------------


async def unmatched(
    conn: asyncpg.Connection, company_ids: Sequence[int]
) -> list[Unmatched]:
    """Each company's names no rule resolves, once per name (case and
    spacing aside), at its latest mention: the latest fiscal year, then the
    latest published, then the mention key."""
    rows = await conn.fetch(
        "SELECT m.company_id, c.name AS company, m.predicate, m.object, "
        "m.fiscal_year, m.quote, m.source_url, m.published_date, m.mention_key "
        "FROM derived.graph_mentions m JOIN core.companies c ON c.id = m.company_id "
        "WHERE m.company_id = ANY($1::int[]) AND m.entity = '' "
        "AND m.predicate = ANY($2::text[])",
        list(company_ids),
        list(ENTITY_PREDICATES),
    )
    grouped: dict[tuple[int, str], list[asyncpg.Record]] = {}
    for r in rows:
        key = (int(r["company_id"]), " ".join(r["object"].split()).casefold())
        grouped.setdefault(key, []).append(r)
    out = []
    for (company_id, _), group in sorted(grouped.items()):
        latest = max(
            group,
            key=lambda r: (
                r["fiscal_year"] or 0,
                r["published_date"],
                # A competitor's sentence says more than a peer list's line.
                r["predicate"] == "competes_with",
                r["mention_key"],
            ),
        )
        out.append(
            Unmatched(
                company_id=company_id,
                company=latest["company"],
                predicate=latest["predicate"],
                name=" ".join(latest["object"].split()),
                fiscal_year=latest["fiscal_year"],
                quote=latest["quote"],
                source_url=latest["source_url"],
                mentions=len(group),
            )
        )
    return out


async def company_entities(conn: asyncpg.Connection) -> dict[int, list[str]]:
    """Each onboarded company's entities, its current filer first."""
    rows = await conn.fetch(
        "SELECT company_id, entity, bool_or(scheme = 'name' AND valid_to IS NULL "
        "AND source = 'registrant') AS current, max(valid_from) AS since "
        "FROM core.entity_identifiers WHERE company_id IS NOT NULL "
        "GROUP BY company_id, entity"
    )
    by: dict[int, list[tuple[bool, Any, str]]] = {}
    for r in rows:
        by.setdefault(int(r["company_id"]), []).append(
            (bool(r["current"]), r["since"], r["entity"])
        )
    return {
        company: [
            e
            for _, _, e in sorted(
                found,
                key=lambda t: (not t[0], -(t[1].toordinal() if t[1] else 0), t[2]),
            )
        ]
        for company, found in by.items()
    }


async def lines(
    conn: asyncpg.Connection, entities: dict[int, list[str]]
) -> dict[str, list[Line]]:
    """Every onboarded company's segments, product lines and regions, by
    each name their nodes go by (:func:`filings.graph.resolve.name_key`)."""
    rows = await conn.fetch(
        "SELECT n.company_id, c.name AS company, n.kind, n.member, g.name "
        "FROM derived.graph_nodes n JOIN core.companies c ON c.id = n.company_id "
        "JOIN derived.graph_names g ON g.company_id = n.company_id AND g.node_id = n.id "
        "WHERE n.kind = ANY($1::text[]) AND n.member <> '' "
        "ORDER BY n.company_id, n.member, g.name",
        list(LINE_KINDS),
    )
    out: dict[str, list[Line]] = {}
    for r in rows:
        owned = entities.get(int(r["company_id"]))
        key = name_key(r["name"])
        if not owned or not key:
            continue
        line = Line(owned[0], r["company"], r["kind"], r["member"])
        if line not in out.setdefault(key, []):
            out[key].append(line)
    return out


# --- Lookups, remembered within a run ---------------------------------


#: How long a submissions file or a GLEIF answer is read from disk.
CACHE_DAYS = 7


def _cache_root() -> Path:
    return sec_names.cached_path().parent


@dataclass
class Lookups:
    """The submissions files and GLEIF searches a run reads, each once, and
    kept on disk :data:`CACHE_DAYS` under ``root`` (beside the filer
    list), so the next run and the eval read the same answers."""

    gleif_search: bool = True
    root: Optional[Path] = None
    profiles: dict[int, Optional[Registrant]] = field(default_factory=dict)
    searches: dict[str, list[LeiRecord]] = field(default_factory=dict)
    failures: Counter = field(default_factory=Counter)

    def _path(self, *parts: str) -> Optional[Path]:
        return None if self.root is None else self.root.joinpath(*parts)

    def _cached(self, path: Optional[Path]) -> Optional[Any]:
        if path is None or not path.exists():
            return None
        if time.time() - path.stat().st_mtime > CACHE_DAYS * 86400:
            return None
        return json.loads(path.read_text())

    def _keep(self, path: Optional[Path], value: Any) -> None:
        if path is None:
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        partial = path.with_suffix(".partial")
        partial.write_text(json.dumps(value))
        partial.replace(path)

    def profile(self, cik: int) -> Optional[Registrant]:
        if cik in self.profiles:
            return self.profiles[cik]
        path = self._path("submissions", f"{cik}.json")
        cached = self._cached(path)
        if cached is not None:
            self.profiles[cik] = None if cached == {} else submissions.of_json(cached)
            return self.profiles[cik]
        try:
            found: Optional[Registrant] = submissions.fetch(cik)
        except LookupError:
            found = None
        except Exception:  # noqa: BLE001 - one filer must not stop the run
            logger.warning("submissions of CIK %s failed", cik, exc_info=True)
            self.failures["submissions"] += 1
            return None
        self.profiles[cik] = found
        self._keep(path, {} if found is None else submissions.as_json(found))
        return found

    def search(self, name: str) -> list[LeiRecord]:
        """GLEIF's records for the name, else for its legal key, the legal
        form left out: GLEIF matches "Realtek Semiconductor" and not
        "Realtek Semiconductor Corp."."""
        key = name_key(name)
        if key in self.searches:
            return self.searches[key]
        path = self._path("gleif", hashlib.md5(key.encode()).hexdigest() + ".json")
        cached = self._cached(path)
        if cached is not None:
            self.searches[key] = [
                LeiRecord(**{**r, "other_names": tuple(r["other_names"])})
                for r in cached
            ]
            return self.searches[key]
        try:
            found = gleif.search(name)
            bare = legal_key(name)
            if not found and bare and bare != name.casefold():
                found = gleif.search(bare)
        except Exception:  # noqa: BLE001 - GLEIF is reference data only
            logger.warning("GLEIF search for %r failed", name, exc_info=True)
            self.failures["gleif"] += 1
            return []
        self.searches[key] = found
        self._keep(path, [dataclasses.asdict(r) for r in found])
        return found


# --- Asking -------------------------------------------------------------


@dataclass
class Run:
    asked: int = 0
    prompt_chars: int = 0
    no_candidates: list[Unmatched] = field(default_factory=list)
    proposals: list[Proposal] = field(default_factory=list)


def candidates_of(
    name: Unmatched,
    idx: Index,
    names: NameList,
    by_line: dict[str, list[Line]],
    own: Iterable[str],
    lookups: Lookups,
) -> Optional[list[Candidate]]:
    """The name's candidates, or None where a lookup failed: a proposal is
    never made on a part of them."""
    failed = sum(lookups.failures.values())
    found = link.candidates(
        name.name,
        idx,
        names,
        lookups.profile,
        by_line,
        lookups.search if lookups.gleif_search else None,
        own,
        gleif_always=name.predicate == COMPETES_WITH,
        year=name.fiscal_year,
    )
    return None if sum(lookups.failures.values()) > failed else found


def ask_all(
    items: Sequence[tuple[Unmatched, list[Candidate]]],
    ask: Optional[Callable[[str, dict[str, Any]], dict[str, Any]]],
    method: str,
    jobs: int,
    run: Run,
) -> None:
    """The model's answer for each name with candidates, ``jobs`` at a time;
    with no ``ask``, only the count and size of the questions."""
    questions = [(u, shown, link.question(u, shown)) for u, shown in items if shown]
    run.no_candidates += [u for u, shown in items if not shown]
    run.asked += len(questions)
    run.prompt_chars += sum(len(q) for _, _, q in questions)
    if ask is None or not questions:
        return
    answer = ask

    def one(item: tuple[Unmatched, list[Candidate], str]) -> Proposal:
        u, shown, text = item
        return link.proposal(u, shown, answer(text, link.LINK_SCHEMA), method)

    with ThreadPoolExecutor(max(1, jobs)) as pool:
        run.proposals += list(pool.map(one, questions))


async def _link(args: argparse.Namespace, conn: asyncpg.Connection) -> int:
    ids = [int(i) for i in args.companies.split(",")]
    path = await asyncio.to_thread(sec_names.fetch)
    names = await asyncio.to_thread(lambda: NameList.of(sec_names.read(path)))
    entities = await company_entities(conn)
    by_line = await lines(conn, entities)
    lookups = Lookups(gleif_search=not args.no_gleif, root=_cache_root())
    ask = None
    method = ""
    jobs = 1
    if not args.dry_run:
        from filings.kpis import llm

        ask, _, model = graph_propose.model_ask(args.base_url)
        method = f"llm:{model}:{link.PROMPT_VERSION}"
        jobs = llm.parallel()
    failed = False
    run = Run()
    for company_id in ids:
        try:
            if args.replace and not args.dry_run:
                gone = await links_store.delete_undecided(conn, [company_id])
                print(f"company {company_id}: {gone} undecided link proposals deleted")
            asked = await links_store.asked(conn, [company_id])
            todo = [
                u
                for u in await unmatched(conn, [company_id])
                if (company_id, u.name.casefold()) not in asked
            ]
            idx = await graph_propose.name_index(conn, company_id)
            own = entities.get(company_id, [])
            items = []
            unread = 0
            for u in todo:
                shown = await asyncio.to_thread(
                    candidates_of, u, idx, names, by_line, own, lookups
                )
                if shown is None:
                    unread += 1
                else:
                    items.append((u, shown))
            if unread:
                print(
                    f"company {company_id}: {unread} names not asked, a lookup failed"
                )
            before = len(run.proposals)
            await asyncio.to_thread(ask_all, items, ask, method, jobs, run)
            made = run.proposals[before:]
            if args.dry_run:
                print(
                    f"company {company_id}: {sum(1 for _, s in items if s)} names to ask, "
                    f"{sum(1 for _, s in items if not s)} with no candidate"
                )
                continue
            new = await links_store.insert(conn, [link.proposal_row(p) for p in made])
            accepted = await accept_by_rule(conn, made)
            print(
                f"company {company_id}: {len(made)} names asked, {new} proposals new, "
                f"{accepted} accepted by {RULE}, "
                f"{sum(1 for _, s in items if not s)} with no candidate"
            )
        except Exception:  # noqa: BLE001 - one company must not stop the run
            logger.exception("graph-link of company %s failed", company_id)
            failed = True
    if run.no_candidates:
        listed = ", ".join(f"{u.name} ({u.company_id})" for u in run.no_candidates[:40])
        more = len(run.no_candidates) - 40
        print(
            f"{len(run.no_candidates)} names with no candidate: {listed}"
            + (f" and {more} more" if more > 0 else "")
        )
    for source, count in sorted(lookups.failures.items()):
        print(f"{count} {source} lookups failed (logged)")
    if args.dry_run:
        print(
            f"would send {run.asked} requests, "
            f"~{run.prompt_chars // graph_propose.CHARS_PER_TOKEN:,} prompt tokens"
        )
    elif ask is not None:
        from filings.kpis import llm

        for line in llm.usage_lines(ask, ask):
            print(line)
    return 1 if failed else 0


async def accept_by_rule(conn: asyncpg.Connection, made: Sequence[Proposal]) -> int:
    """Accept, as :data:`RULE`, the proposals of one candidate the model
    chose that nobody has decided."""
    keys = [p.key for p in made if link.rule_accepts(p)]
    if not keys:
        return 0
    ids = [
        int(r["id"])
        for r in await conn.fetch(
            f"SELECT id FROM {links_store.PROPOSALS} WHERE proposal_key = ANY($1::text[])",
            keys,
        )
    ]
    return await links_store.decide(conn, ids, "accepted", RULE)


# --- Export -------------------------------------------------------------


def _read(path: Path) -> tuple[list[str], list[dict[str, str]]]:
    with path.open(newline="", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        return list(reader.fieldnames or ()), list(reader)


def _write(path: Path, header: Sequence[str], rows: Sequence[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=list(header), lineterminator="\n")
        writer.writeheader()
        for row in rows:
            writer.writerow(
                {c: "" if row.get(c) is None else row.get(c) for c in header}
            )


def _alias_key(row: dict[str, Any]) -> tuple[str, str, str]:
    """(company, name, from year) as the loader keys an alias: a blank
    ``from_year`` and 0 alike."""
    year = str(row.get("from_year") or "").strip()
    return (
        str(row["company_id"]).strip(),
        _name_key(row["name"]),
        "" if year in ("", "0") else year,
    )


def _name_key(name: Any) -> str:
    """A name as the loader compares two: spaces collapsed, case ignored."""
    return " ".join(str(name).split()).casefold()


@dataclass
class Exported:
    aliases: dict[Path, list[dict[str, Any]]] = field(default_factory=dict)
    entities: list[dict[str, Any]] = field(default_factory=list)
    kept: int = 0


def export_rows(
    accepted: Sequence[Proposal],
    decided_by: dict[str, str],
    alias_files: dict[int, tuple[list[str], list[dict[str, str]]]],
    entity_rows: Sequence[dict[str, str]],
    lei_record: Callable[[str], Optional[LeiRecord]],
) -> Exported:
    """The rows each accepted link adds, beside what the files hold: a
    name a file holds already for the company (or every company) is left
    as it is; an LEI already pinned is aliased to its key, unless the
    pinned entity bears the name as printed, which resolves to it already
    (the row the first export of the link wrote), so a second export adds
    nothing."""
    out = Exported()
    held = {_alias_key(r) for _, rows in alias_files.values() for r in rows}
    pinned = {r["lei"]: r["key"] for r in entity_rows if r.get("lei")}
    keys = {r["key"] for r in entity_rows}
    named = {r["key"]: _name_key(r["name"]) for r in entity_rows}
    for p in sorted(accepted, key=lambda p: (p.company_id, p.name.casefold(), p.key)):
        row = link.alias_row(p, decided_by.get(p.key, "reader"))
        if p.entity.startswith(link.LEI):
            lei = p.entity[len(link.LEI) :]
            if lei in pinned:
                if named.get(pinned[lei]) == _name_key(p.name):
                    out.kept += 1
                    continue
                row["entity"] = pinned[lei]
            else:
                entity = link.entity_row(p, lei_record(lei))
                if entity["key"] in keys:
                    logger.warning(
                        "entities.csv holds key %r already; %r not pinned",
                        entity["key"],
                        p.name,
                    )
                    continue
                out.entities.append(entity)
                keys.add(entity["key"])
                pinned[lei] = entity["key"]
                named[entity["key"]] = _name_key(entity["name"])
                # The pinned name is the name as printed: no alias needed.
                continue
        owner = int(row["company_id"])
        mine = {(str(owner), _alias_key(row)[1], ""), ("0", _alias_key(row)[1], "")}
        if held & mine:
            out.kept += 1
            continue
        out.aliases.setdefault(
            override_files.path(ENTITY_ALIASES_CSV, owner), []
        ).append(row)
        held.add(_alias_key(row))
    return out


async def _export(args: argparse.Namespace, conn: asyncpg.Connection) -> int:
    ids = [int(i) for i in args.companies.split(",")] if args.companies else None
    stored = await links_store.load(conn, ids, status="accepted")
    accepted = [link.proposal_of(r) for r in stored]
    decided_by = {r["proposal_key"]: r["decided_by"] or "reader" for r in stored}
    owners = {0} | {p.company_id for p in accepted}
    alias_files = {}
    for owner in sorted(owners):
        path = override_files.path(ENTITY_ALIASES_CSV, owner)
        alias_files[owner] = _read(path) if path.exists() else ([], [])
    global_aliases = override_files.path(ENTITY_ALIASES_CSV, 0)
    header = _read(global_aliases)[0]
    entities_path = override_files.path(ENTITIES_CSV, 0)
    entity_header, entity_rows = _read(entities_path)

    def lei_record(lei: str) -> Optional[LeiRecord]:
        try:
            return gleif.fetch(lei)
        except Exception:  # noqa: BLE001 - the country is a detail
            logger.warning("GLEIF record %s failed", lei, exc_info=True)
            return None

    rows = await asyncio.to_thread(
        export_rows, accepted, decided_by, alias_files, entity_rows, lei_record
    )
    for path, new in sorted(rows.aliases.items()):
        owner = next(
            o for o in owners if override_files.path(ENTITY_ALIASES_CSV, o) == path
        )
        old = alias_files[owner][1]
        merged = sorted(
            [*old, *new], key=lambda r: (str(r["name"]).casefold(), str(r["name"]))
        )
        _write(path, header, merged)
        print(f"{path}: {len(new)} aliases added")
    if rows.entities:
        merged = sorted([*entity_rows, *rows.entities], key=lambda r: str(r["key"]))
        _write(entities_path, entity_header, merged)
        print(f"{entities_path}: {len(rows.entities)} entities added")
    print(
        f"{len(accepted)} accepted links, {rows.kept} names the files held already; "
        "then make overrides-load and make refresh STAGES=graph"
    )
    return 0


async def _run(args: argparse.Namespace) -> int:
    conn = await asyncpg.connect(db.to_dsn(db.database_url_from_env()))
    try:
        if args.export:
            return await _export(args, conn)
        return await _link(args, conn)
    finally:
        await conn.close()


def main(argv: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(description=(__doc__ or "").split("\n\n")[0])
    parser.add_argument("--companies", default=None, help="Comma-separated company ids")
    parser.add_argument(
        "--dry-run", action="store_true", help="Gather the candidates; ask nothing"
    )
    parser.add_argument(
        "--replace", action="store_true", help="Delete the undecided proposals first"
    )
    parser.add_argument(
        "--no-gleif", action="store_true", help="Leave GLEIF's candidates out"
    )
    parser.add_argument(
        "--export", action="store_true", help="Write the accepted links to the CSVs"
    )
    parser.add_argument("--base-url", default=None, help="Default KPI_LLM_BASE_URL")
    parser.add_argument("-v", "--verbose", action="store_true")
    args = parser.parse_args(argv)
    if not args.export and not args.companies:
        parser.error("--companies is required, except with --export")
    load_dotenv()
    logging.basicConfig(
        level=logging.INFO if args.verbose else logging.WARNING,
        format="%(levelname)s %(name)s: %(message)s",
    )
    return asyncio.run(_run(args))


if __name__ == "__main__":
    sys.exit(main())
