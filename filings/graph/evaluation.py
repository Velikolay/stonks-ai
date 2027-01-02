"""Scoring the graph's readers against documents labelled by hand.

``filings/graph/golden/documents.csv`` lists stored documents, each with the
predicates it is scored on; ``mentions.csv`` lists every mention those
documents state for those predicates, labelled from the document alone:

- ``benchmarks_against``: each company of a proxy's compensation peer group;
- ``competes_with``: each company a business section names as a
  competitor, with the segment it competes with where the sentence names
  one (``subject``, a segment's name as the graph shows it, else blank);
- ``engaged_in``: each activity of ``activities.csv`` the section describes
  the company's or a segment's business as (``object`` is the key).

A found mention is right where a golden row of its document has the same
predicate, subject and object, the object compared by
:func:`~filings.graph.resolve.name_key` ("Advanced Micro Devices, Inc." is
"Advanced Micro Devices"); an ``optional`` golden row counts neither way.
Every error is named, and the name says which layer to fix:

============== =================================================== ==============
error          what happened                                       fix in
============== =================================================== ==============
not stored     the golden document is not in ``source_documents``  documents-ingest
not shown      no candidate sentence or peer list held the name    the sentence or
                                                                   list rules
missed         the name was shown and nothing kept it              prompt, checks
wrong segment  the name was kept under another segment             prompt, checks
not golden     a mention no golden row states                      prompt, checks,
                                                                   or the label
============== =================================================== ==============
"""

from __future__ import annotations

import csv
from collections import Counter
from dataclasses import dataclass, field
from pathlib import Path
from typing import Iterable, Mapping, Optional, Sequence

from .mentions import ENGAGED_IN
from .resolve import name_key

GOLDEN = Path(__file__).with_name("golden")
NOT_STORED = "not stored"
NOT_SHOWN = "not shown"
MISSED = "missed"
WRONG_SEGMENT = "wrong segment"
NOT_GOLDEN = "not golden"


@dataclass(frozen=True)
class Document:
    set: str
    split: str
    company_id: int
    source_url: str
    predicates: tuple[str, ...]
    note: str = ""


@dataclass(frozen=True)
class Mention:
    """A golden or a found mention."""

    source_url: str
    predicate: str
    subject: str
    object: str
    quote: str = ""
    optional: bool = False

    @property
    def key(self) -> tuple[str, str, str, str]:
        obj = self.object if self.predicate == ENGAGED_IN else name_key(self.object)
        return (self.source_url, self.predicate, self.subject.casefold(), obj)

    @property
    def unsegmented(self) -> tuple[str, str, str]:
        url, predicate, _, obj = self.key
        return (url, predicate, obj)


def load_documents(path: Path = GOLDEN / "documents.csv") -> list[Document]:
    with path.open(newline="") as f:
        return [
            Document(
                set=r["set"],
                split=r["split"],
                company_id=int(r["company_id"]),
                source_url=r["source_url"],
                predicates=tuple(p for p in r["predicates"].split(";") if p),
                note=r.get("note") or "",
            )
            for r in csv.DictReader(f)
        ]


def load_mentions(path: Path = GOLDEN / "mentions.csv") -> list[Mention]:
    with path.open(newline="") as f:
        return [
            Mention(
                source_url=r["source_url"],
                predicate=r["predicate"],
                subject=r.get("subject") or "",
                object=r["object"],
                quote=r.get("quote") or "",
                optional=(r.get("optional") or "").strip().lower()
                in ("1", "true", "yes"),
            )
            for r in csv.DictReader(f)
        ]


@dataclass
class Score:
    right: list[Mention] = field(default_factory=list)
    wrong: list[tuple[Mention, str]] = field(default_factory=list)
    missed: list[tuple[Mention, str]] = field(default_factory=list)

    @property
    def precision(self) -> Optional[float]:
        kept = len(self.right) + len(self.wrong)
        return len(self.right) / kept if kept else None

    @property
    def recall(self) -> Optional[float]:
        due = len(self.right) + len(self.missed)
        return len(self.right) / due if due else None

    def errors(self) -> Counter:
        return Counter(reason for _, reason in [*self.wrong, *self.missed])

    def extend(self, other: "Score") -> None:
        self.right += other.right
        self.wrong += other.wrong
        self.missed += other.missed


def is_shown(name: str, shown: str) -> bool:
    """Whether ``name`` is in the text the reader was shown."""
    return f" {name_key(name)} " in f" {name_key(shown)} "


def score(
    document: Document,
    golden: Sequence[Mention],
    found: Optional[Sequence[Mention]],
    shown: str = "",
) -> Score:
    """One document's score; ``found`` None where it is not stored."""
    due = [
        g
        for g in golden
        if g.source_url == document.source_url and g.predicate in document.predicates
    ]
    out = Score()
    if found is None:
        out.missed = [(g, NOT_STORED) for g in due if not g.optional]
        return out
    found = [f for f in found if f.predicate in document.predicates]
    by_key = {g.key: g for g in due}
    found_keys = {f.key for f in found}
    found_unsegmented = {f.unsegmented for f in found}
    golden_unsegmented = {g.unsegmented for g in due}
    seen: set[tuple[str, str, str, str]] = set()
    for f in found:
        if f.key in seen:
            continue
        seen.add(f.key)
        g = by_key.get(f.key)
        if g is not None:
            if not g.optional:
                out.right.append(f)
        elif f.unsegmented in golden_unsegmented:
            out.wrong.append((f, WRONG_SEGMENT))
        else:
            out.wrong.append((f, NOT_GOLDEN))
    for g in due:
        if g.optional or g.key in found_keys:
            continue
        if g.unsegmented in found_unsegmented:
            out.missed.append((g, WRONG_SEGMENT))
        elif g.predicate != ENGAGED_IN and not is_shown(g.object, shown):
            out.missed.append((g, NOT_SHOWN))
        else:
            out.missed.append((g, MISSED))
    return out


def as_keys(mentions: Iterable[Mention]) -> list[list[str]]:
    return [list(m.key) for m in mentions]


def compared(base: Mapping[str, list], now: Mapping[str, list]) -> dict[str, list]:
    """What a run fixed and broke against an earlier one, by key: ``right``
    and ``wrong`` of each run as :func:`as_keys` gives them."""

    def keys(run: Mapping[str, list], part: str) -> set[tuple[str, ...]]:
        return {tuple(k) for k in run.get(part) or []}

    return {
        "fixed": sorted(keys(now, "right") - keys(base, "right")),
        "broken": sorted(keys(base, "right") - keys(now, "right")),
        "wrong_new": sorted(keys(now, "wrong") - keys(base, "wrong")),
        "wrong_gone": sorted(keys(base, "wrong") - keys(now, "wrong")),
    }


# --- Entity links ---------------------------------------------------------

#: The entity linker's errors, and the layer each says to fix.
#: ``no candidate``: the entity meant is not among the candidates (the
#: candidate rules, the name list, GLEIF's search); ``another entity``: the
#: model chose another candidate; ``missed``: it chose none where one is
#: meant; ``not golden``: it chose one where the name is no entity.
NO_CANDIDATE = "no candidate"
ANOTHER_ENTITY = "another entity"
INVENTED = "not golden"


@dataclass(frozen=True)
class GoldenLink:
    """A name as one company prints it, and the entity it is: ``cik:<n>``,
    ``lei:<LEI>``, an ``entities.csv`` key, or ``none`` for no entity; with
    the line of an onboarded company it is, if one. ``entity`` may list
    several, separated by ";", where each is right: two LEIs of one
    company (OpenAI Group PBC and OpenAI Global, LLC), or its number and
    its LEI."""

    split: str
    company_id: int
    name: str
    entity: str
    member: str = ""
    note: str = ""

    @property
    def idents(self) -> tuple[tuple[str, str], ...]:
        return tuple(
            (e.strip(), self.member) for e in self.entity.split(";") if e.strip()
        )


def load_links(path: Path = GOLDEN / "links.csv") -> list[GoldenLink]:
    with path.open(newline="") as f:
        return [
            GoldenLink(
                split=r["split"],
                company_id=int(r["company_id"]),
                name=r["name"],
                entity=r["entity"],
                member=r.get("member") or "",
                note=r.get("note") or "",
            )
            for r in csv.DictReader(f)
        ]


@dataclass
class LinkScore:
    """Each golden name's outcome: right, or the error that names the layer
    to fix; and the rule's accepts, right or not."""

    right: list[GoldenLink] = field(default_factory=list)
    errors: list[tuple[GoldenLink, str, str]] = field(default_factory=list)
    rule_right: int = 0
    rule_wrong: list[GoldenLink] = field(default_factory=list)

    def add(
        self,
        golden: GoldenLink,
        chosen: tuple[str, str],
        shown: Sequence[tuple[str, str]],
        by_rule: bool,
    ) -> None:
        """Score one name: the candidate chosen (``none`` for none), the
        candidates shown, and whether the rule accepts the choice."""
        none = ("none", "")
        right = chosen in golden.idents
        is_none = golden.idents == (none,)
        if right:
            self.right.append(golden)
        elif not is_none and not any(i in shown for i in golden.idents):
            self.errors.append((golden, NO_CANDIDATE, chosen[0]))
        elif chosen == none:
            self.errors.append((golden, MISSED, chosen[0]))
        elif is_none:
            self.errors.append((golden, INVENTED, chosen[0]))
        else:
            self.errors.append((golden, ANOTHER_ENTITY, chosen[0]))
        if by_rule:
            if right:
                self.rule_right += 1
            else:
                self.rule_wrong.append(golden)

    @property
    def accuracy(self) -> Optional[float]:
        n = len(self.right) + len(self.errors)
        return len(self.right) / n if n else None

    def counts(self) -> Counter:
        return Counter(reason for _, reason, _ in self.errors)
