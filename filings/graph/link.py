"""The entity linker: which entity a name no rule resolves means.

A competitor or a peer is printed by name, and the resolver
(:mod:`filings.graph.resolve`) matches a name on filed data alone. A name
it leaves unmatched is of a few kinds: a filer the SEC's list of listed
issuers no longer holds (EMC, Symantec, Yahoo!, Splunk), a short or brand
form of a listed issuer ("Costco", "Disney"), a company with no SEC number
(OpenAI, Huawei), another onboarded company's segment ("Sam's Club"), a
name several issuers share ("Target"), or no company at all (a peer
reader's fragment, "Foods"). The linker settles them in three steps:

1. **Candidates** (:func:`candidates`), from filed data and reference data
   only: the entities of the resolver's own index and the CIKs of EDGAR's
   full list of filer names (:mod:`filings.entities.sec_names`) whose key
   is the name's, with or without spaces, or, where none is, whose key
   the name opens ("Costco" opens Costco Wholesale's), each CIK described
   by its submissions file (its name now, former names with their years,
   SIC code, state), a CIK with no SIC code (a person, most funds) left
   out; the onboarded companies' segments, product lines and regions of
   that name; and, where neither gives an exact match, GLEIF's matches
   for it (:func:`filings.entities.gleif.search`, reference data only).
2. **The model** is shown the mention's sentence, the mentioning company
   and the numbered candidates, and answers one of them or none, and
   whether the name is a company at all (:func:`question`,
   :data:`LINK_SCHEMA`). It cannot name an entity the candidates do not
   hold. Its answer is a link proposal (:func:`proposal`).
3. **The decision.** A rule accepts a proposal only where the candidates
   were one and the model chose it (:func:`rule_accepts`); every other
   proposal waits for a reader. An accepted link becomes a row of
   ``entity-aliases.csv`` or ``entities.csv`` (:func:`alias_row`,
   :func:`entity_row`), which is all the resolver reads: a refresh never
   reads the model.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Mapping, Optional, Sequence

from filings.entities.gleif import LeiRecord
from filings.entities.sec_names import FiledName
from filings.entities.submissions import Registrant, RegistrantName

from . import resolve
from .resolve import CIK, NONE, Index

#: The version of the question: a proposal's method names it.
PROMPT_VERSION = 1
#: The candidates shown at most, of each source.
MAX_SEC = 8
MAX_GLEIF = 6
#: The CIKs looked up at most before the profile filter, per name: a name
#: that only opens others' keys opens trusts and funds first ("Discover"
#: opens Discover Bank, Discover Card Master Trust and a dozen more before
#: Discover Financial Services), so it is given more.
MAX_LOOKED_UP = 14
MAX_LOOKED_UP_OPENED = 30
#: SIC codes of filers no document names as a company: asset-backed
#: issuers (Discover Bank's card trusts) and blank checks (EMC Group Inc.).
NOT_NAMED_SIC = frozenset({"6189", "6770"})
#: GLEIF's category of a fund: an ETF named after a company is not it.
FUND = "FUND"
#: A listed name that ends in the printed one, at most this many words
#: before it ("Walt Disney" for "Disney").
MAX_WORDS_BEFORE = 2
#: The key prefix of an entity GLEIF names.
LEI = "lei:"

SEC, INDEX, GLEIF, LINE = "sec", "index", "gleif", "line"

#: Why a reader rejects a link proposal.
REASONS = (
    # The name is a company, and not the one chosen.
    "another entity",
    # The name is no company: a product, a fragment of a list, a segment.
    "not a company",
    "other",
)

LINK_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "choice": {"type": "integer"},
        "is_company": {"type": "boolean"},
    },
    "required": ["choice", "is_company"],
    "additionalProperties": False,
}


@dataclass(frozen=True)
class Candidate:
    """An entity a name may mean, as its source describes it."""

    #: ``cik:<number>``, ``lei:<LEI>``, or an ``entities.csv`` key.
    entity: str
    name: str
    source: str
    #: What tells it apart: SIC code, state, former names; country and
    #: status for GLEIF; the company for a line.
    detail: str = ""
    #: How it was found: ``key``, ``legal key``, ``compact key``,
    #: ``prefix``, ``line``, ``gleif``.
    how: str = ""
    #: The onboarded company's line the name is, for a line candidate:
    #: its member as its graph's node names it ("Sam's Club").
    member: str = ""

    @property
    def ident(self) -> tuple[str, str]:
        return self.entity, self.member


@dataclass(frozen=True)
class Unmatched:
    """One company's name that no rule resolves, with its latest mention."""

    company_id: int
    company: str
    predicate: str
    name: str
    fiscal_year: Optional[int]
    quote: str
    source_url: str
    mentions: int = 1


@dataclass(frozen=True)
class Proposal:
    company_id: int
    name: str
    predicate: str
    fiscal_year: Optional[int]
    source_url: str
    quote: str
    #: The chosen candidate's entity, or ``none``, and its line, if one.
    entity: str
    entity_name: str
    member: str
    is_company: bool
    candidates: tuple[Candidate, ...]
    method: str

    @property
    def key(self) -> str:
        return proposal_key(self.company_id, self.name, self.entity, self.member)

    @property
    def picked(self) -> Optional[Candidate]:
        return next(
            (c for c in self.candidates if c.ident == (self.entity, self.member)), None
        )


def proposal_key(company_id: int, name: str, entity: str, member: str = "") -> str:
    """The hash that makes a proposal the same proposal, whatever run made
    it: the company, the name as printed (case and spacing aside), the
    entity and its line."""
    parts = (str(company_id), " ".join(name.split()).casefold(), entity, member)
    return hashlib.md5("\x1f".join(parts).encode()).hexdigest()


# --- Candidates -------------------------------------------------------


@dataclass
class NameList:
    """EDGAR's full list of filer names, by the resolver's keys."""

    by_key: dict[str, set[int]] = field(default_factory=dict)
    by_legal_key: dict[str, set[int]] = field(default_factory=dict)
    by_compact_key: dict[str, set[int]] = field(default_factory=dict)
    keys_by_first_word: dict[str, set[str]] = field(default_factory=dict)
    names: dict[int, list[str]] = field(default_factory=dict)

    @classmethod
    def of(cls, rows: Iterable[FiledName]) -> "NameList":
        out = cls()
        for row in rows:
            key = resolve.name_key(row.name)
            if not key:
                continue
            out.by_key.setdefault(key, set()).add(row.cik)
            out.by_legal_key.setdefault(resolve.legal_key(row.name), set()).add(row.cik)
            out.by_compact_key.setdefault(key.replace(" ", ""), set()).add(row.cik)
            out.keys_by_first_word.setdefault(key.split()[0], set()).add(key)
            out.names.setdefault(row.cik, []).append(row.name)
        return out

    def matches(self, name: str) -> list[tuple[int, str]]:
        """(CIK, how) of the names whose key is the name's (its legal key,
        its key, its key without spaces), each CIK once, in that order;
        then of those whose legal key is the name's with one word moved to
        the front, as EDGAR files a company named after a person, surname
        first ("SCHWAB CHARLES CORP", "PRICE T ROWE GROUP INC"). Those come
        whatever the name matched, since what it matched may be no company
        a document names (a fund "CHARLES SCHWAB ...")."""
        key = resolve.name_key(name)
        if not key:
            return []
        found: dict[int, str] = {}
        for how, keys, value in (
            ("legal key", self.by_legal_key, resolve.legal_key(name)),
            ("key", self.by_key, key),
            ("compact key", self.by_compact_key, key.replace(" ", "")),
        ):
            for cik in sorted(keys.get(value, ())):
                found.setdefault(cik, how)
        for value in inverted(resolve.legal_key(name)):
            for cik in sorted(self.by_legal_key.get(value, ())):
                found.setdefault(cik, "inverted")
        return list(found.items())

    def opened(self, name: str) -> list[tuple[int, str]]:
        """(CIK, ``prefix``) of the names whose key the name's opens, a word
        after it, shortest first, each CIK once."""
        key = resolve.name_key(name)
        if not key:
            return []
        keys = sorted(
            (
                k
                for k in self.keys_by_first_word.get(key.split()[0], ())
                if k.startswith(key + " ")
            ),
            key=lambda k: (len(k), k),
        )
        found: dict[int, str] = {}
        for other in keys:
            for cik in sorted(self.by_key.get(other, ())):
                found.setdefault(cik, "prefix")
        return list(found.items())


NOT_HELD = ", a name it did not hold then"
_POSSESSIVE = re.compile(r"[\'\u2019]s$")


def held(registrant: Registrant, name: str, year: Optional[int]) -> Optional[bool]:
    """Whether the registrant held, in the year or the one either side of
    it, a name of the printed name's keys; None where no name it filed
    under has them (the full list's names are not all in its submissions)
    or no year is known."""
    if year is None:
        return None
    keys = {resolve.legal_key(name), resolve.name_key(name)}
    keys |= {k.replace(" ", "") for k in list(keys)}
    dated = [
        n
        for n in (*registrant.names, RegistrantName(registrant.name, True))
        if {
            resolve.legal_key(n.name),
            resolve.name_key(n.name),
            resolve.name_key(n.name).replace(" ", ""),
        }
        & keys
    ]
    if not dated:
        return None
    for n in dated:
        start = n.from_date.year if n.from_date else None
        end = None if n.is_current or n.to_date is None else n.to_date.year
        if (start is None or start <= year + 1) and (end is None or end >= year - 1):
            return True
    return False


def inverted(key: str) -> list[str]:
    """The key with each of its words but the first moved to the front:
    "charles schwab" gives "schwab charles", "t rowe price group" gives
    "rowe t price group", "price t rowe group" and "group t rowe price"."""
    words = key.split()
    return [
        " ".join([w, *words[:i], *words[i + 1 :]]) for i, w in enumerate(words) if i
    ]


_LATIN = re.compile(r"[a-z]")


def shares_word(record: LeiRecord, name: str) -> bool:
    """Whether a GLEIF record is about the name: one of its names shares a
    word with it, legal forms aside, or it has a name in another script,
    which a search reaches by a transliteration it does not return. A
    search for "Qorvo, Inc." also returns "Gazelle.ia Inc." and "TAXHAWK,
    INC", on "Inc" alone."""
    words = set(resolve.legal_key(name).split())
    for other in (record.legal_name, *record.other_names):
        key = resolve.legal_key(other)
        if not _LATIN.search(key):
            return True
        if words & set(key.split()):
            return True
    return False


def _years(registrant: Registrant) -> str:
    """The former names with the years EDGAR dates them to."""
    parts = []
    for n in registrant.names:
        if n.is_current:
            continue
        start = n.from_date.year if n.from_date else ""
        end = n.to_date.year if n.to_date else ""
        parts.append(f"{n.name} ({start}-{end})")
    return "; formerly " + ", ".join(parts[:4]) if parts else ""


def is_named(registrant: Registrant) -> bool:
    """Whether a filer may be the company a document names: one with a SIC
    code of a business (not an asset-backed issuer or a blank check), or
    one EDGAR types ``operating`` with none (Altaba, Yahoo!'s number after
    2017). A person or a fund has neither."""
    if registrant.sic:
        return registrant.sic not in NOT_NAMED_SIC
    return (registrant.entity_type or "").casefold() == "operating"


def describe(registrant: Registrant) -> str:
    sic = (
        f"SIC {registrant.sic} {registrant.sic_description or ''}".strip()
        if registrant.sic
        else "no SIC code"
    )
    state = (
        f"; {registrant.state_of_incorporation}"
        if registrant.state_of_incorporation
        else ""
    )
    return f"CIK {registrant.number}; {sic}{state}{_years(registrant)}"


def describe_lei(record: LeiRecord) -> str:
    others = f"; also {', '.join(record.other_names[:2])}" if record.other_names else ""
    return f"LEI {record.lei}; {record.country or 'no country'}; {record.status or ''}{others}"


def index_matches(idx: Index, name: str) -> list[tuple[str, str]]:
    """(entity, how) of the resolver's index for the name, in any year:
    the entities its keys name."""
    printed = resolve.without_former_note(resolve.split_ticker(name)[0])
    found: dict[str, str] = {}
    key = resolve.name_key(printed)
    for how, keys, value in (
        ("legal key", idx.by_legal_key, resolve.legal_key(printed)),
        ("key", idx.by_key, key),
        ("compact key", idx.by_compact_key, key.replace(" ", "")),
    ):
        for named in sorted(keys.get(value, ()), key=lambda n: n.entity):
            found.setdefault(named.entity, how)
    return list(found.items())


def index_opened(idx: Index, name: str) -> list[tuple[str, str]]:
    """(entity, ``prefix``) of the index's entities whose key the name
    opens (:func:`filings.graph.resolve.prefixed`)."""
    printed = resolve.without_former_note(resolve.split_ticker(name)[0])
    return [(e, "prefix") for e in sorted(resolve.prefixed(idx, printed))]


def index_ended(idx: Index, name: str) -> list[tuple[str, str]]:
    """(entity, ``suffix``) of the index's entities whose key ends in the
    name's, a word boundary before it and at most
    :data:`MAX_WORDS_BEFORE` words: "Disney" is The Walt Disney Company's
    last word. The index holds the listed issuers and the onboarded
    companies' names, so a short name finds the company a reader means
    where the full list of filers holds only a namesake (Disney
    Enterprises, a subsidiary)."""
    printed = resolve.without_former_note(resolve.split_ticker(name)[0])
    key = resolve.name_key(printed)
    if not key:
        return []
    found: set[str] = set()
    for other, named in idx.by_key.items():
        if (
            other.endswith(" " + key)
            and len(other.split()) - len(key.split()) <= MAX_WORDS_BEFORE
        ):
            found |= {n.entity for n in named}
    return [(e, "suffix") for e in sorted(found)]


@dataclass(frozen=True)
class Line:
    """A line of an onboarded company, as its graph names it."""

    entity: str
    company: str
    kind: str
    member: str


def line_matches(name: str, lines: Mapping[str, Sequence[Line]]) -> list[Candidate]:
    """The onboarded companies' lines of the name: ``lines`` maps each name
    of a line (:func:`filings.graph.resolve.name_key`) to its lines."""
    key = resolve.name_key(resolve.split_ticker(name)[0])
    return [
        Candidate(
            line.entity,
            f"{line.member} ({line.company})",
            LINE,
            f"a {line.kind} of {line.company}",
            "line",
            line.member,
        )
        for line in lines.get(key, ())
    ]


def candidates(
    name: str,
    idx: Index,
    names: NameList,
    profile: Callable[[int], Optional[Registrant]],
    lines: Optional[Mapping[str, Sequence[Line]]] = None,
    search: Optional[Callable[[str], Sequence[LeiRecord]]] = None,
    own: Iterable[str] = (),
    gleif_always: bool = False,
    year: Optional[int] = None,
) -> list[Candidate]:
    """Every entity the name may mean: the entities of the resolver's index
    and the full list's filers a document may name (:func:`is_named`)
    whose key is the name's, or, where none is, whose key the name opens,
    and the index's entities whose key ends in it, where the index holds
    none of the name's own; the onboarded companies' lines of the name;
    and GLEIF's matches, all of them with ``gleif_always``, else where
    nothing matched exactly, less funds and the records whose legal key
    is an SEC candidate's. ``own`` are the mentioning company's entities,
    which it never names as another. A name with another in parentheses
    after it is looked up by the outer one ("Costco (Kirkland)"), and one
    that matches nothing exactly also without a possessive ("Tiffany's").
    A filer whose submissions date the name it was found by to other years
    than ``year`` is marked ``NOT_HELD`` in ``how``, which the rule never
    accepts: Fidelity Southern was Fidelity National Corp. until 1998, and
    "Fidelity National" in 2009 is FIS."""
    mine = set(own)
    out: dict[tuple[str, str], Candidate] = {}
    printed = resolve.without_former_note(resolve.split_ticker(name)[0])
    outer = resolve.outer_name(printed)[0]

    def add(
        found: Sequence[tuple[str, str]],
        listed: Sequence[tuple[int, str]],
        most: int = MAX_LOOKED_UP,
    ) -> None:
        looked: list[tuple[int, str]] = []
        for entity, how in found:
            if entity in mine:
                continue
            if entity.startswith(CIK):
                looked.append((int(entity[len(CIK) :]), how))
            else:
                shown = idx.display.get(entity, entity)
                out[(entity, "")] = Candidate(entity, shown, INDEX, "", how)
        seen: set[int] = set()
        sec = 0
        for cik, how in [*looked, *listed]:
            entity = f"{CIK}{cik}"
            if cik in seen or entity in mine or (entity, "") in out:
                continue
            seen.add(cik)
            if len(seen) > most or sec >= MAX_SEC:
                break
            registrant = profile(cik)
            if registrant is None or not is_named(registrant):
                continue
            if held(registrant, outer, year) is False:
                how = f"{how}{NOT_HELD}"
            out[(entity, "")] = Candidate(
                entity, registrant.name, SEC, describe(registrant), how
            )
            sec += 1

    own_keys = index_matches(idx, outer)
    add(own_keys, names.matches(outer))
    exact = bool(out)
    bare = _POSSESSIVE.sub("", outer)
    if not exact and bare != outer:
        own_keys = index_matches(idx, bare)
        add(own_keys, names.matches(bare))
        exact = bool(out)
        outer = bare if exact else outer
    if not own_keys:
        add(index_ended(idx, outer), [])
    if not exact:
        add(index_opened(idx, outer), names.opened(outer), MAX_LOOKED_UP_OPENED)
    for line in line_matches(outer, lines or {}):
        if line.entity not in mine:
            out.setdefault(line.ident, line)
            exact = True
    if search is not None and (gleif_always or not exact):
        sec_keys = {resolve.legal_key(c.name) for c in out.values() if c.source != LINE}
        shown = 0
        for record in search(outer):
            if shown >= MAX_GLEIF:
                break
            if (record.category or "").upper() == FUND or not shares_word(
                record, outer
            ):
                continue
            if resolve.legal_key(record.legal_name) in sec_keys or any(
                resolve.legal_key(n) in sec_keys for n in record.other_names
            ):
                continue
            # A record of a filer is the filer: its LEI alone would make a
            # second node of a company the SEC numbers ("WARNER BROS.
            # DISCOVERY, INC." for "Bros. Discovery").
            before = len(out)
            add(
                [],
                [(cik, "gleif name") for cik, _ in names.matches(record.legal_name)],
                3,
            )
            if len(out) > before:
                sec_keys.update(
                    resolve.legal_key(c.name) for c in list(out.values())[before:]
                )
                shown += 1
                continue
            entity = f"{LEI}{record.lei}"
            if (entity, "") in out:
                continue
            out[(entity, "")] = Candidate(
                entity, record.legal_name, GLEIF, describe_lei(record), "gleif"
            )
            shown += 1
    return list(out.values())


# --- The question -----------------------------------------------------

_RELATION = {
    "competes_with": "names as a competitor",
    "benchmarks_against": "lists in its compensation peer group",
}


def question(unmatched: Unmatched, shown: Sequence[Candidate]) -> str:
    """The question for one name and its numbered candidates."""
    year = f" for fiscal {unmatched.fiscal_year}" if unmatched.fiscal_year else ""
    relation = _RELATION.get(unmatched.predicate, "names")
    lines = [
        f"A filing of {unmatched.company}{year} {relation} a company it prints as "
        f'"{unmatched.name}". The sentence:',
        f'"{" ".join(unmatched.quote.split())[:1200]}"',
        "",
        "Which entity below is the one it means, as of that year? Candidates:",
    ]
    for number, c in enumerate(shown, 1):
        detail = f" ({c.detail})" if c.detail else ""
        lines.append(f"{number}. {c.name}{detail}")
    lines += [
        "",
        "Answer with the candidate's number in choice, or 0 where none of "
        "them is the company meant (a namesake, another company of the same "
        "group, a fund or an index named after it is not). A parent company "
        "is not its subsidiary, nor a subsidiary its parent. Set is_company "
        "false where the printed name is no company at all (a product, a "
        "heading, part of a list or of another name).",
    ]
    return "\n".join(lines)


def proposal(
    unmatched: Unmatched,
    shown: Sequence[Candidate],
    answer: Mapping[str, Any],
    method: str,
) -> Proposal:
    """The model's answer as a proposal; a number outside the list is none."""
    choice = answer.get("choice")
    picked: Optional[Candidate] = None
    if isinstance(choice, int) and 1 <= choice <= len(shown):
        picked = shown[choice - 1]
    is_company = bool(answer.get("is_company", True))
    return Proposal(
        company_id=unmatched.company_id,
        name=unmatched.name,
        predicate=unmatched.predicate,
        fiscal_year=unmatched.fiscal_year,
        source_url=unmatched.source_url,
        quote=unmatched.quote,
        entity=picked.entity if picked and is_company else NONE,
        entity_name=picked.name if picked and is_company else "",
        member=picked.member if picked and is_company else "",
        is_company=is_company,
        candidates=tuple(shown),
        method=method,
    )


def rule_accepts(p: Proposal) -> bool:
    """A link the rule accepts: the candidates were one, the model chose it,
    and it is an SEC filer or an entity the index holds. A choice among
    several, a line, a GLEIF record and a none wait for a reader."""
    return (
        len(p.candidates) == 1
        and p.entity != NONE
        and p.picked is p.candidates[0]
        and p.candidates[0].source in (SEC, INDEX)
        and NOT_HELD not in p.candidates[0].how
    )


# --- The record ---------------------------------------------------------


def proposal_row(p: Proposal) -> dict[str, Any]:
    """The ``raw.entity_link_proposals`` row of a proposal
    (:mod:`filings.graph.links_store`)."""
    return dict(
        proposal_key=p.key,
        company_id=p.company_id,
        name=p.name,
        predicate=p.predicate,
        fiscal_year=p.fiscal_year,
        source_url=p.source_url,
        quote=p.quote,
        entity=p.entity,
        entity_name=p.entity_name,
        member=p.member,
        is_company=p.is_company,
        candidates=[
            dict(
                entity=c.entity,
                member=c.member,
                name=c.name,
                source=c.source,
                detail=c.detail,
                how=c.how,
            )
            for c in p.candidates
        ],
        method=p.method,
    )


def proposal_of(row: Mapping[str, Any]) -> Proposal:
    """A stored proposal (:func:`proposal_row`) as the linker made it."""
    return Proposal(
        company_id=int(row["company_id"]),
        name=row["name"],
        predicate=row["predicate"],
        fiscal_year=row["fiscal_year"],
        source_url=row["source_url"],
        quote=row["quote"],
        entity=row["entity"],
        entity_name=row.get("entity_name") or "",
        member=row.get("member") or "",
        is_company=bool(row["is_company"]),
        candidates=tuple(
            Candidate(
                c["entity"],
                c["name"],
                c["source"],
                c.get("detail", ""),
                c.get("how", ""),
                c.get("member", ""),
            )
            for c in row["candidates"]
        ),
        method=row["method"],
    )


_SLUG = re.compile(r"[^a-z0-9]+")


def entity_key(name: str) -> str:
    """The ``entities.csv`` key of a counterparty with no SEC number:
    "OpenAI" is ``openai``, "Delivery Hero" ``delivery-hero``."""
    return _SLUG.sub("-", resolve.name_key(name)).strip("-")


def entity_of(p: Proposal) -> str:
    """What the resolver will find: a CIK (a line's company's), an
    ``entities.csv`` key, or the key a GLEIF record is pinned under."""
    if p.entity.startswith(LEI):
        return entity_key(p.name)
    return p.entity


def is_ambiguous(p: Proposal) -> bool:
    """A name of several candidates, or no entity: its alias holds for the
    company that printed it, not every company."""
    return len(p.candidates) != 1 or p.entity == NONE


def alias_row(p: Proposal, decided_by: str) -> dict[str, Any]:
    """The ``entity-aliases.csv`` row of an accepted link: the company's
    own where the name is ambiguous, or no entity, or a line, whose name
    means that line only where a company of its market prints it; else
    every company's."""
    picked = p.picked
    if picked is None:
        why = "no entity"
    elif picked.detail:
        why = f"{picked.name} ({picked.detail})"
    else:
        why = picked.name
    year = f" {p.fiscal_year}" if p.fiscal_year else ""
    return dict(
        company_id=p.company_id if is_ambiguous(p) or p.member else 0,
        name=p.name,
        entity=entity_of(p),
        member=p.member,
        from_year="",
        to_year="",
        note=f"linker: {why}; as printed in company {p.company_id}'s{year} "
        f"document, {decided_by}",
    )


def entity_row(p: Proposal, record: Optional[LeiRecord] = None) -> dict[str, Any]:
    """The ``entities.csv`` row of an accepted GLEIF link: the name as
    printed, pinned with its LEI."""
    lei = p.entity[len(LEI) :] if p.entity.startswith(LEI) else ""
    picked = p.picked
    return dict(
        company_id=0,
        key=entity_key(p.name),
        name=p.name,
        kind="company",
        country=(record.country if record else "") or "",
        lei=lei,
        note=f"linker: {picked.name if picked else ''}, GLEIF",
    )
