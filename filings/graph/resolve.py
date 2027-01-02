"""Which entity a name printed in a document means.

A competitor, a peer or a counterparty is printed by name, in the
document's own words: "Cisco Systems, Inc. (CSCO)" in NVIDIA's proxy,
"Cisco" in Apple's, "Advanced Micro Devices, Inc." in a 10-K. An entity is
an SEC registrant, keyed ``cik:<number>``, or a counterparty no SEC number
names, keyed as ``entities.csv`` pins it (``huawei``). A name resolves,
first rule first:

1. An alias of ``entity-aliases.csv``: the company's own rows for the
   document's fiscal year, then the global ones. An alias may say a name is
   no entity at all (``none``), or that it is a line of an onboarded
   company, its ``member`` (Costco's "Sam's Club" is Walmart's segment):
   :func:`line_of` gives it.
2. A ticker printed beside the name, where one entity lists it.
3. The name's key (:func:`name_key`: case, punctuation, a leading "The",
   corporate suffixes, EDGAR's state of incorporation ("QUALCOMM INC/DE",
   "COSTCO WHOLESALE CORP /NEW") and generic last words aside), where one
   entity goes by a name of that key: an SEC-listed issuer's name, a
   registrant's name now or before, a pinned entity's name or GLEIF's
   names for its LEI (``core.entity_identifiers``); a former name only in
   the fiscal years EDGAR dates it to and the year after
   (:data:`FORMER_NAME_YEARS`), so Moody's proxies' "Dun & Bradstreet
   Corp." of 2014 is not Moody's, which filed under that name from 1998 to
   2000; and no name of a registrant before the year its first name
   begins, so AMD's 2011 "Broadcom" is not Broadcom Inc., first filed in
   2018. A name printed with
   its legal form ("Target Corporation", "Qualcomm Incorporated") is
   matched on its legal key first (:func:`legal_key`, the generic words
   kept), so "Target Corporation" is TARGET CORP, not Target Group Inc.,
   which a bare "Target" would leave to neither.
4. The name's key with its spaces left out (:func:`compact_key`), where
   one entity's is the same: "Service Now" is ServiceNow, "Abb Vie Inc."
   AbbVie, "UI Path" UiPath.
5. A name printed in capitals alone, two to five letters ("AMD", "IBM"),
   or with a legal form alone after them ("IBM Corporation"), as a ticker,
   where one entity lists it.

A former name the document notes after the name ("Meta Platforms, Inc.
(previously Facebook, Inc.)") is read past: the name before it is the one
matched. So is another name in parentheses after it, where the whole
matches nothing: "Alphabet (Waymo)" and "Amazon (Zoox)" name the parent,
"Google (now Alphabet)" the company by its name then.

A name that opens another's key is no match: "Tencent" opens only Tencent
Music Entertainment Group's among the listed issuers, and "Costco" only
Costco Wholesale's. :func:`prefixed` gives those entities as candidates to
the linker (:mod:`filings.graph.link`), where the model and a rule or a
reader decide, and an alias records what they decided.

A name two entities share resolves to neither: "Meta" is no rule's to
settle where another listed issuer is also keyed "meta", and an alias
does it. Nothing is guessed from size or likeness.
"""

from __future__ import annotations

import re
import unicodedata
from dataclasses import dataclass, field
from typing import Any, Optional

import polars as pl

#: An alias's entity for a name that is no entity.
NONE = "none"
#: The prefix of an SEC registrant's entity key.
CIK = "cik:"

#: Words that close a company's legal name and do not tell two apart.
_SUFFIXES = frozenset(
    (
        "inc incorporated corp corporation co company cos companies ltd limited "
        "plc llc lp llp lllp sa sas spa ag nv bv se ab asa oyj kk gmbh "
        "com the"
    ).split()
)
#: Generic last words a printed short name leaves out ("Cisco" for Cisco
#: Systems, "Meta" for Meta Platforms), dropped from the end while another
#: word is left.
_TAIL = frozenset(
    (
        "holdings holding group technologies technology systems platforms "
        "international worldwide global communications enterprises"
    ).split()
)
#: EDGAR's conformed names end on the state or country of incorporation,
#: or "NEW" for a successor ("BANK OF AMERICA CORP /DE/", "QUALCOMM
#: INC/DE", "THOMSON REUTERS CORP /CAN/"); no printed name does.
_STATE_SUFFIX = re.compile(r"\s*[/\\]\s*[a-z]{2,4}\s*[/\\]?\s*$")
_TICKER_IN_PARENTHESES = re.compile(
    r"^(?P<name>.*?\S)\s*\(\s*(?:(?:NYSE|NASDAQ|Nasdaq|NYSE American)\s*:\s*)?"
    r"(?P<ticker>[A-Z][A-Z0-9]{0,5}(?:[.\-][A-Z])?)"
    # A second class's ticker after it: "Alphabet (GOOG, GOOGL)".
    r"(?:\s*,\s*[A-Z][A-Z0-9]{0,5}(?:[.\-][A-Z])?)*\s*\)\s*$"
)
_BARE_TICKER = re.compile(r"^[A-Z]{2,5}$")
#: Capitals and a legal form alone: "IBM Corporation".
_TICKER_AND_FORM = re.compile(
    r"^(?P<ticker>[A-Z]{2,5}),?\s+(?:Inc|Incorporated|Corp|Corporation|Co|Company|"
    r"Ltd|Limited|plc|PLC|SE|AG|N\.V|S\.A)\.?$"
)
#: A former name noted after the name: "Meta Platforms, Inc. (previously
#: Facebook, Inc.)", "Block, Inc. (fka Square)".
_FORMER_NOTE = re.compile(
    r"^(?P<name>.*?\S)\s*\(\s*(?:previously|formerly|fka|f/k/a|f\.k\.a\.)\s[^()]*\)\s*$",
    re.I,
)
#: Another name in parentheses after the name: "Alphabet (Waymo)",
#: "Google (now Alphabet)".
_IN_PARENTHESES = re.compile(r"^(?P<name>[^()]*?\S)\s*\((?P<inner>[^()]+)\)\s*$")


def _words(name: str) -> list[str]:
    """The name's words, casefolded, accents, punctuation and EDGAR's state
    of incorporation aside."""
    text = unicodedata.normalize("NFKD", name)
    text = "".join(c for c in text if not unicodedata.combining(c)).casefold()
    while True:
        cut = _STATE_SUFFIX.sub("", text)
        if cut == text:
            break
        text = cut
    text = text.replace("&", " and ").replace("’", "'").replace("'s", "s")
    text = re.sub(r"\.com\b", " com", text)
    # "AT&T" and "A.T. & T." alike, before punctuation becomes spaces.
    text = re.sub(r"(?<=\b[a-z])\.(?=[a-z]\b)", "", text)
    words = re.sub(r"[^0-9a-z]+", " ", text).split()
    if words and words[0] == "the":
        words = words[1:]
    return words


def _without_suffixes(words: list[str]) -> list[str]:
    # The "and" of "& Co." goes with it ("Merck & Co., Inc." is "merck").
    while len(words) > 1 and (words[-1] in _SUFFIXES or words[-1] == "and"):
        words.pop()
    return words


def legal_key(name: str) -> str:
    """The key of a name with its legal form and nothing else aside:
    "Target Corporation" and "TARGET CORP" are ``target``, "Target Group
    Inc." ``target group``."""
    return " ".join(_without_suffixes(_words(name)))


def has_legal_form(name: str) -> bool:
    """Whether the name is printed with its legal form ("Target
    Corporation", "Qualcomm Inc."), which makes it a legal name."""
    words = _words(name)
    return len(words) > 1 and words[-1] in _SUFFIXES - {"com", "the"}


def name_key(name: str) -> str:
    """The key two printings of one name share: "Amazon.com, Inc." and
    "Amazon" are ``amazon``, "The Walt Disney Company" ``walt disney``,
    "Cisco Systems, Inc." ``cisco``."""
    words = _without_suffixes(_words(name))
    while len(words) > 1 and words[-1] in _TAIL:
        words.pop()
    return " ".join(_without_suffixes(words))


def compact_key(name: str) -> str:
    """The name's key with its spaces left out: "Service Now" and
    "ServiceNow, Inc." are ``servicenow``."""
    return name_key(name).replace(" ", "")


def outer_name(name: str) -> tuple[str, str]:
    """The name before a name in parentheses and the one inside:
    "Alphabet (Waymo)" is ("Alphabet", "Waymo"); a name with none is itself
    and ""."""
    found = _IN_PARENTHESES.match(name.strip())
    if found is None:
        return name.strip(), ""
    return found.group("name"), found.group("inner").strip()


def split_ticker(name: str) -> tuple[str, str]:
    """The name and the ticker printed after it in parentheses, if any:
    "Cisco Systems, Inc. (CSCO)" is ("Cisco Systems, Inc.", "CSCO")."""
    found = _TICKER_IN_PARENTHESES.match(name.strip())
    if found is None:
        return name.strip(), ""
    return found.group("name"), found.group("ticker")


def without_former_note(name: str) -> str:
    """The name without a former name noted after it: "Block, Inc. (fka
    Square)" is "Block, Inc."."""
    found = _FORMER_NOTE.match(name.strip())
    return name.strip() if found is None else found.group("name")


@dataclass(frozen=True)
class Alias:
    entity: str
    from_year: int
    to_year: Optional[int]
    #: The line of the entity the name is, where it is one.
    member: str = ""

    def holds(self, year: Optional[int]) -> bool:
        if year is None:
            return self.from_year == 0 and self.to_year is None
        return self.from_year <= year and (self.to_year is None or year <= self.to_year)


#: A document prints a former name through the year after EDGAR dates its
#: end: a proxy's peer group is chosen before the year it reports on
#: (NVIDIA's fiscal 2018 proxy lists "Tesla Motors, Inc.", renamed in
#: January 2017; Costco's fiscal 2019 one "Wal-Mart Stores, Inc.", renamed
#: in January 2018).
FORMER_NAME_YEARS = 1


@dataclass(frozen=True)
class Named:
    """An entity a name is found by, in the fiscal years the name was its
    (a registrant's former name, dated by EDGAR); open ends are blank."""

    entity: str
    from_year: Optional[int] = None
    to_year: Optional[int] = None

    def holds(self, year: Optional[int]) -> bool:
        if year is None:
            return True
        return (self.from_year is None or self.from_year <= year) and (
            self.to_year is None or year <= self.to_year + FORMER_NAME_YEARS
        )


@dataclass
class Index:
    """Every name, ticker and alias an entity can be found by."""

    by_ticker: dict[str, set[str]] = field(default_factory=dict)
    by_key: dict[str, set[Named]] = field(default_factory=dict)
    by_legal_key: dict[str, set[Named]] = field(default_factory=dict)
    by_compact_key: dict[str, set[Named]] = field(default_factory=dict)
    #: Each key by its first word, for :func:`prefixed`.
    keys_by_first_word: dict[str, set[str]] = field(default_factory=dict)
    aliases: dict[tuple[int, str], list[Alias]] = field(default_factory=dict)
    #: The onboarded company an entity is.
    company_of: dict[str, int] = field(default_factory=dict)
    #: The name an entity's node shows: its pinned name, its registrant
    #: name now, else its listed name.
    display: dict[str, str] = field(default_factory=dict)
    kind_of: dict[str, str] = field(default_factory=dict)


_DISPLAY_RANK = {"entities": 0, "registrant": 1, "sec_tickers": 2, "gleif": 3}


def _add_name(out: Index, named: Named, name: str) -> None:
    key = name_key(name)
    for keys, value in (
        (out.by_key, key),
        (out.by_legal_key, legal_key(name)),
        (out.by_compact_key, key.replace(" ", "")),
    ):
        if value:
            keys.setdefault(value, set()).add(named)
    if key:
        out.keys_by_first_word.setdefault(key.split()[0], set()).add(key)


def _year(day: Any) -> Optional[int]:
    return None if day is None else int(day.year)


def _held(found: Optional[set[Named]], year: Optional[int]) -> set[str]:
    return {n.entity for n in found or () if n.holds(year)}


def index(
    identifiers: pl.DataFrame, entities: pl.DataFrame, aliases: pl.DataFrame
) -> Index:
    """The index of ``core.entity_identifiers``, ``entities.csv`` and
    ``entity-aliases.csv`` (a company's rows and the global ones)."""
    out = Index()
    shown: dict[str, tuple[int, str]] = {}

    def show(entity: str, name: str, rank: int) -> None:
        # The best-ranked name; of two, the order of text, so a refresh
        # shows the same one whatever order the rows came in.
        best = shown.get(entity)
        candidate = (rank, name.casefold() + "\x00" + name)
        if best is None or candidate < best:
            shown[entity] = candidate
            out.display[entity] = name

    # A registrant is named from the year its first name begins: nothing
    # before it can mean it (Broadcom Inc. first filed in 2018, and AMD's
    # 2011 peer "Broadcom" is the Broadcom Corporation Avago bought).
    first: dict[str, int] = {}
    for row in identifiers.iter_rows(named=True):
        start = _year(row["valid_from"]) if row["scheme"] == "name" else None
        if start is not None:
            first[row["entity"]] = min(start, first.get(row["entity"], start))
    for row in identifiers.iter_rows(named=True):
        entity, value = row["entity"], row["value"]
        if row["company_id"] is not None:
            out.company_of[entity] = int(row["company_id"])
        if row["scheme"] == "ticker":
            out.by_ticker.setdefault(value.upper(), set()).add(entity)
        elif row["scheme"] == "name":
            start = _year(row["valid_from"])
            held = Named(
                entity,
                first.get(entity) if start is None else start,
                _year(row["valid_to"]),
            )
            _add_name(out, held, value)
            # A former name is no name to show.
            if row["valid_to"] is None:
                show(entity, value, _DISPLAY_RANK.get(row["source"], 9))
    for row in entities.iter_rows(named=True):
        _add_name(out, Named(row["key"]), row["name"])
        show(row["key"], row["name"], _DISPLAY_RANK["entities"])
        out.kind_of[row["key"]] = row["kind"]
    for row in aliases.iter_rows(named=True):
        out.aliases.setdefault(
            (int(row["company_id"]), row["name"].strip().casefold()), []
        ).append(
            Alias(
                row["entity"],
                int(row["from_year"] or 0),
                row["to_year"],
                row.get("member") or "",
            )
        )
    return out


def _held_alias(
    idx: Index, company_id: int, name: str, year: Optional[int]
) -> Optional[Alias]:
    folded = name.strip().casefold()
    for owner in (company_id, 0):
        for alias in idx.aliases.get((owner, folded), []):
            if alias.holds(year):
                return alias
    return None


def _alias(
    idx: Index, company_id: int, name: str, year: Optional[int]
) -> Optional[str]:
    held = _held_alias(idx, company_id, name, year)
    return None if held is None else held.entity


def line_of(idx: Index, company_id: int, name: str, year: Optional[int] = None) -> str:
    """The line of an onboarded company the alias that resolves the name
    says it is ("Sam's Club"), or "": the name's own, its name without a
    ticker, or without a former name, as :func:`resolve` reads them."""
    printed = split_ticker(name)[0]
    for candidate in dict.fromkeys((name, printed, without_former_note(printed))):
        held = _held_alias(idx, company_id, candidate, year)
        if held is not None:
            return held.member
    return ""


def _one(idx: Index, found: Optional[set[str]]) -> Optional[str]:
    """The one entity of ``found``. Entities of one onboarded company are
    one (Alphabet's own number and Google Inc.'s): the first of them."""
    if not found:
        return None
    if len(found) == 1:
        return next(iter(found))
    companies = {idx.company_of.get(e) for e in found}
    if len(companies) == 1 and None not in companies:
        return min(found)
    return None


def prefixed(idx: Index, name: str, year: Optional[int] = None) -> set[str]:
    """The entities whose key the name's key opens, a word after it:
    "Costco" opens "costco wholesale", "Target" "target group" and "target
    hospitality". Candidates for the linker, never a match."""
    key = name_key(name)
    if not key:
        return set()
    found: set[str] = set()
    for other in idx.keys_by_first_word.get(key.split()[0], ()):
        if other.startswith(key + " "):
            found |= _held(idx.by_key.get(other), year)
    return found


def resolve(
    idx: Index,
    company_id: int,
    name: str,
    ticker: str = "",
    year: Optional[int] = None,
) -> tuple[str, str]:
    """(entity, rule) for a printed name; ("", "") where no rule finds one
    entity. An alias that says the name is no entity gives (``none``,
    ``alias``)."""
    found = _resolve(idx, company_id, name, ticker, year)
    if found[0]:
        return found
    outer, inner = outer_name(without_former_note(name))
    if inner and not split_ticker(name)[1]:
        return _resolve(idx, company_id, outer, ticker, year)
    return found


def _resolve(
    idx: Index,
    company_id: int,
    name: str,
    ticker: str,
    year: Optional[int],
) -> tuple[str, str]:
    printed, in_parentheses = split_ticker(name)
    ticker = (ticker or in_parentheses).strip().upper()
    noted, printed = printed, without_former_note(printed)
    for candidate in dict.fromkeys((name, noted, printed)):
        aliased = _alias(idx, company_id, candidate, year)
        if aliased is not None:
            return aliased, "alias"
    if ticker:
        entity = _one(idx, idx.by_ticker.get(ticker))
        if entity is not None:
            return entity, "ticker"
    if has_legal_form(printed):
        entity = _one(idx, _held(idx.by_legal_key.get(legal_key(printed)), year))
        if entity is not None:
            return entity, "name"
    entity = _one(idx, _held(idx.by_key.get(name_key(printed)), year))
    if entity is not None:
        return entity, "name"
    entity = _one(idx, _held(idx.by_compact_key.get(compact_key(printed)), year))
    if entity is not None:
        return entity, "name"
    capitals = _TICKER_AND_FORM.match(printed)
    bare = capitals.group("ticker") if capitals else printed
    if _BARE_TICKER.match(bare):
        entity = _one(idx, idx.by_ticker.get(bare))
        if entity is not None:
            return entity, "ticker"
    return "", ""
