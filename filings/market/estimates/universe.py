"""The listings the capture asks for (docs/estimates.md, section 18).

``migrations/data/estimates-universe.csv`` is the reviewed list, in git:
the first build's members and the owner's hand edits. One row a listing,
one listing a company (its CIK), never deleted:

    symbol,cik,name,exchange,filer,tier,added_on,removed_on,note

- ``filer`` is the annual report the company files: ``10-K``, ``20-F`` or
  ``40-F`` (a foreign private issuer's, with its 6-Ks).
- ``tier`` is ``large``, ``mid`` or ``small`` (a 10-K filer by market
  cap), ``foreign`` (a 20-F or 40-F filer), ``onboarded`` (a company of
  ``company-ids.csv`` no rank admitted), ``pinned`` (asked for whatever
  the rules say) or ``excluded`` (never asked for). A pin and an
  exclusion say why in ``note``.
- ``removed_on`` is the last day a listing is asked for: a delisting. A
  listing is never removed for falling in rank, so a series once begun
  is not cut where the company shrank.

The first build (:func:`select`) ranks every US-listed company by its
three months' average dollar volume, the best free measure of how widely
a listing is followed, within tiers of fixed size (:data:`SIZES`), and
records the floor each tier's last member stood at (:data:`FLOORS`), the
bar later admissions are held to.
"""

from __future__ import annotations

import csv
import io
import re
from dataclasses import dataclass, replace
from datetime import date
from pathlib import Path
from typing import Iterable, Mapping, Optional, Sequence

from filings.core.override_files import DATA_DIR

SEED_FILE = "estimates-universe.csv"
SEED_PATH = DATA_DIR / SEED_FILE

COLUMNS = (
    "symbol",
    "cik",
    "name",
    "exchange",
    "filer",
    "tier",
    "added_on",
    "removed_on",
    "note",
)

LARGE, MID, SMALL, FOREIGN = "large", "mid", "small", "foreign"
ONBOARDED, PINNED, EXCLUDED = "onboarded", "pinned", "excluded"
#: Tiers in the order the file lists them.
TIERS = (LARGE, MID, SMALL, FOREIGN, ONBOARDED, PINNED, EXCLUDED)
RANKED = (LARGE, MID, SMALL, FOREIGN)

TEN_K, TWENTY_F, FORTY_F = "10-K", "20-F", "40-F"
FILERS = (TEN_K, TWENTY_F, FORTY_F)

#: The exchanges a member lists on.
EXCHANGES = ("NYSE", "Nasdaq", "CBOE")

#: Members each ranked tier takes at the first build.
SIZES: dict[str, int] = {LARGE: 450, MID: 250, SMALL: 150, FOREIGN: 150}

#: The least market cap (US dollars) of each ranked tier; a 10-K filer
#: below the small tier's is no candidate.
MIN_MARKET_CAP: dict[str, float] = {
    LARGE: 10e9,
    MID: 2e9,
    SMALL: 300e6,
    FOREIGN: 1e9,
}

#: A small company needs this many analysts for a consensus worth keeping.
MIN_ANALYSTS = 3

#: Ticker endings of a listing that is not the common stock: preferreds,
#: warrants, units, rights.
NOT_COMMON = re.compile(r"-(P[A-Z]?|WT|WS|W|U|UN|R|RT)$")

#: A blank check company's SIC: a SPAC before its merger.
BLANK_CHECK_SIC = "6770"

_SYMBOL = re.compile(r"[A-Z0-9][A-Z0-9.\-]*")


@dataclass(frozen=True)
class Floor:
    """The bar a ranked tier's members cleared at the first build."""

    market_cap: float
    dollar_volume: float


#: Each ranked tier's floor at the first build of 2027-01-01, which
#: :func:`select` printed: the bar later admissions are held to.
FLOORS_BUILT = date(2027, 1, 1)
FLOORS: dict[str, Floor] = {
    LARGE: Floor(market_cap=10e9, dollar_volume=227.0e6),
    MID: Floor(market_cap=2e9, dollar_volume=83.4e6),
    SMALL: Floor(market_cap=300e6, dollar_volume=23.9e6),
    FOREIGN: Floor(market_cap=1e9, dollar_volume=60.1e6),
}


@dataclass(frozen=True)
class Member:
    """One row of the universe."""

    symbol: str
    cik: int
    name: str
    exchange: str
    filer: str
    tier: str
    added_on: date
    removed_on: Optional[date] = None
    note: str = ""

    def asked_on(self, day: date) -> bool:
        """Whether the capture asks for the listing on ``day``."""
        return (
            self.tier != EXCLUDED
            and self.added_on <= day
            and (self.removed_on is None or day <= self.removed_on)
        )


def same_symbol(a: str, b: str) -> bool:
    """Two spellings of one ticker: ``BRK.B`` and ``BRK-B``."""
    return a.strip().upper().replace(".", "-") == b.strip().upper().replace(".", "-")


def _date(text: str) -> Optional[date]:
    try:
        return date.fromisoformat(text.strip())
    except ValueError:
        return None


def _rows(text: str) -> tuple[list[str], list[tuple[int, dict[str, str]]]]:
    reader = csv.DictReader(io.StringIO(text))
    header = list(reader.fieldnames or [])
    return header, [(n, row) for n, row in enumerate(reader, start=2)]


def errors(
    text: str,
    first_tickers: Mapping[int, str],
    where: str = SEED_FILE,
) -> list[str]:
    """What is wrong with a universe file's text, one message a problem:

    - the header is :data:`COLUMNS`;
    - a symbol, a CIK, a name, a listed exchange, a filer and a tier on
      every row, a pin or an exclusion saying why;
    - ``added_on`` a date, ``removed_on`` blank or a date not before it;
    - one listing a company and one row a symbol among the rows asked
      for (not excluded, not removed);
    - every company of ``company-ids.csv`` asked for, by its first ticker.
    """
    header, rows = _rows(text)
    problems: list[str] = []
    if tuple(header) != COLUMNS:
        return [f"{where}: header is {','.join(header)}; expected {','.join(COLUMNS)}"]
    ciks: dict[int, int] = {}
    symbols: dict[str, int] = {}
    asked: set[str] = set()
    for number, row in rows:
        at = f"{where} row {number}"
        symbol = (row.get("symbol") or "").strip().upper()
        if not _SYMBOL.fullmatch(symbol):
            problems.append(f"{at}: symbol {symbol!r} is not a ticker symbol")
        cik_text = (row.get("cik") or "").strip()
        cik = int(cik_text) if cik_text.isdigit() and int(cik_text) > 0 else None
        if cik is None:
            problems.append(f"{at}: cik {cik_text!r} is not an SEC CIK")
        if not (row.get("name") or "").strip():
            problems.append(f"{at}: name is blank")
        exchange = (row.get("exchange") or "").strip()
        if exchange not in EXCHANGES:
            problems.append(
                f"{at}: exchange {exchange!r} is not one of {', '.join(EXCHANGES)}"
            )
        filer = (row.get("filer") or "").strip()
        if filer not in FILERS:
            problems.append(f"{at}: filer {filer!r} is not one of {', '.join(FILERS)}")
        tier = (row.get("tier") or "").strip()
        if tier not in TIERS:
            problems.append(f"{at}: tier {tier!r} is not one of {', '.join(TIERS)}")
        note = (row.get("note") or "").strip()
        if tier in (PINNED, EXCLUDED) and not note:
            problems.append(f"{at}: a {tier} row says why in note")
        added = _date(row.get("added_on") or "")
        if added is None:
            problems.append(f"{at}: added_on {row.get('added_on')!r} is not a date")
        removed_text = (row.get("removed_on") or "").strip()
        removed = _date(removed_text) if removed_text else None
        if removed_text and removed is None:
            problems.append(f"{at}: removed_on {removed_text!r} is not a date")
        elif removed and added and removed < added:
            problems.append(f"{at}: removed_on {removed} is before added_on {added}")
        if tier == EXCLUDED or removed_text:
            continue
        asked.add(symbol.replace(".", "-"))
        if cik is not None:
            if cik in ciks:
                problems.append(
                    f"{at}: CIK {cik} is asked for on row {ciks[cik]} too; one "
                    "listing a company"
                )
            ciks.setdefault(cik, number)
        if symbol in symbols:
            problems.append(f"{at}: {symbol} repeats row {symbols[symbol]}")
        symbols.setdefault(symbol, number)
    for company_id, ticker in sorted(first_tickers.items()):
        if ticker.upper().replace(".", "-") not in asked:
            problems.append(
                f"{where}: company {company_id}'s ticker {ticker} (company-ids.csv) "
                "is not asked for; add it as onboarded"
            )
    return problems


def parse(text: str) -> list[Member]:
    """A universe file's rows; raises ValueError on a row :func:`errors`
    refuses, which CI keeps out of the repository."""
    header, rows = _rows(text)
    if tuple(header) != COLUMNS:
        raise ValueError(f"not a universe file: header {','.join(header)}")
    members = []
    for number, row in rows:
        added = _date(row.get("added_on") or "")
        removed_text = (row.get("removed_on") or "").strip()
        if added is None:
            raise ValueError(f"row {number}: added_on is not a date")
        members.append(
            Member(
                symbol=row["symbol"].strip().upper(),
                cik=int(row["cik"]),
                name=row["name"].strip(),
                exchange=row["exchange"].strip(),
                filer=row["filer"].strip(),
                tier=row["tier"].strip(),
                added_on=added,
                removed_on=_date(removed_text) if removed_text else None,
                note=(row.get("note") or "").strip(),
            )
        )
    return members


def read(path: Path = SEED_PATH) -> list[Member]:
    return parse(path.read_text(encoding="utf-8"))


def render(members: Iterable[Member]) -> str:
    """Members as a universe file, in :data:`TIERS` order then as given."""
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(COLUMNS)
    order = {t: n for n, t in enumerate(TIERS)}
    for m in sorted(members, key=lambda m: order.get(m.tier, len(order))):
        writer.writerow(
            (
                m.symbol,
                m.cik,
                m.name,
                m.exchange,
                m.filer,
                m.tier,
                m.added_on.isoformat(),
                m.removed_on.isoformat() if m.removed_on else "",
                m.note,
            )
        )
    return out.getvalue()


def asked_on(members: Iterable[Member], day: date) -> list[Member]:
    """The members the capture asks for on ``day``, in file order."""
    return [m for m in members if m.asked_on(day)]


def is_excluded(m: Member, excluded: Sequence[Member]) -> bool:
    """Whether the git file's exclusions name ``m``, by symbol or CIK."""
    return any(m.cik == x.cik or same_symbol(m.symbol, x.symbol) for x in excluded)


def seeded(live: Sequence[Member], seed: Sequence[Member]) -> list[Member]:
    """The git file's rows asked beside the live list: a pin while no live
    row of its company is asked for, and every row of a company the live
    list has no row of at all (one added by hand, an onboarded company, a
    rename's old and new symbol alike). They are read from the git file
    each time and never written into the live list, so a row taken out of
    the git file stops being asked."""
    excluded = [m for m in seed if m.tier == EXCLUDED]
    kept = [m for m in live if not is_excluded(m, excluded)]
    # Against the live rows alone: a company the live list lacks keeps
    # every row the git file has of it.
    in_live = {m.cik for m in kept}
    asked = {m.cik for m in kept if m.removed_on is None}
    found: list[Member] = []
    for x in seed:
        if x.tier == EXCLUDED:
            continue
        if x.tier == PINNED and x.removed_on is None:
            if x.cik not in asked:
                found.append(x)
                asked.add(x.cik)
        elif x.cik not in in_live:
            found.append(x)
            if x.removed_on is None:
                asked.add(x.cik)
    return found


def with_seed(live: Sequence[Member], seed: Sequence[Member]) -> list[Member]:
    """The live membership with the reviewed file's word on top: an
    excluded listing is out, by symbol or CIK, and the git file's rows of
    :func:`seeded` are in."""
    excluded = [m for m in seed if m.tier == EXCLUDED]
    return [m for m in live if not is_excluded(m, excluded)] + seeded(live, seed)


# --- The first build -------------------------------------------------------


@dataclass(frozen=True)
class Candidate:
    """A listed company as the first build reads it: the SEC's tickers
    file, its submissions, and the provider's quote."""

    symbol: str
    cik: int
    name: str
    exchange: str
    filer: Optional[str] = None
    sic: Optional[str] = None
    quote_type: Optional[str] = None
    market_cap: Optional[float] = None
    price: Optional[float] = None
    volume: Optional[float] = None
    analysts: Optional[int] = None
    #: Yahoo's forward EPS in the batch quote, which it gives only where
    #: it has a consensus (a bullion trust has none).
    forward_eps: Optional[float] = None

    @property
    def dollar_volume(self) -> float:
        """Three months' average daily volume times the price."""
        return (self.price or 0.0) * (self.volume or 0.0)


def is_common(c: Candidate) -> bool:
    """A listing of a company's common stock or ADSs, on a US exchange,
    that analysts follow: the provider's equity with a forward EPS, not a
    blank check, not a preferred, warrant, unit or right, with an annual
    report the SEC has."""
    return (
        c.exchange in EXCHANGES
        and c.quote_type == "EQUITY"
        and c.forward_eps is not None
        and c.sic != BLANK_CHECK_SIC
        and c.filer in FILERS
        and not NOT_COMMON.search(c.symbol)
        and bool(c.market_cap)
        and c.dollar_volume > 0
    )


def tier_of(c: Candidate) -> Optional[str]:
    """The ranked tier a candidate falls in, by filer and market cap; a
    small company without its analysts is none yet."""
    cap = c.market_cap or 0.0
    if c.filer in (TWENTY_F, FORTY_F):
        return FOREIGN if cap >= MIN_MARKET_CAP[FOREIGN] else None
    if c.filer != TEN_K:
        return None
    if cap >= MIN_MARKET_CAP[LARGE]:
        return LARGE
    if cap >= MIN_MARKET_CAP[MID]:
        return MID
    if cap >= MIN_MARKET_CAP[SMALL] and (c.analysts or 0) >= MIN_ANALYSTS:
        return SMALL
    return None


def _member(c: Candidate, tier: str, day: date, note: str = "") -> Member:
    return Member(
        symbol=c.symbol,
        cik=c.cik,
        name=c.name,
        exchange=c.exchange,
        filer=c.filer or TEN_K,
        tier=tier,
        added_on=day,
        note=note,
    )


@dataclass(frozen=True)
class Selection:
    members: tuple[Member, ...]
    floors: dict[str, Floor]
    #: Companies of company-ids.csv no candidate names.
    missing: tuple[str, ...]


def select(
    candidates: Iterable[Candidate],
    day: date,
    onboarded: Iterable[str] = (),
    sizes: Mapping[str, int] = SIZES,
) -> Selection:
    """The first build's members, admitted on ``day``:

    1. the common listings (:func:`is_common`), one a company: the one
       ``onboarded`` names, else the one with the most dollar volume;
    2. each ranked tier's ``sizes`` most traded by dollar volume;
    3. every ``onboarded`` ticker (``company-ids.csv``'s first ones) no
       tier took, in the tier it falls in or as ``onboarded``.

    Each tier's floor is its market cap bound and its last member's
    dollar volume.
    """
    everyone = list(candidates)
    wanted = {s.upper().replace(".", "-") for s in onboarded}
    best: dict[int, Candidate] = {}
    for c in everyone:
        if not is_common(c):
            continue
        held = best.get(c.cik)
        mine = c.symbol.replace(".", "-") in wanted
        theirs = held is not None and held.symbol.replace(".", "-") in wanted
        if (
            held is None
            or (mine and not theirs)
            or (mine == theirs and c.dollar_volume > held.dollar_volume)
        ):
            best[c.cik] = c
    by_tier: dict[str, list[Candidate]] = {t: [] for t in RANKED}
    for c in best.values():
        tier = tier_of(c)
        if tier is not None:
            by_tier[tier].append(c)
    members: list[Member] = []
    floors: dict[str, Floor] = {}
    taken: set[int] = set()
    for tier in RANKED:
        ranked = sorted(by_tier[tier], key=lambda c: (-c.dollar_volume, c.symbol))
        chosen = ranked[: sizes.get(tier, 0)]
        members += [_member(c, tier, day) for c in chosen]
        taken |= {c.cik for c in chosen}
        if chosen:
            floors[tier] = Floor(MIN_MARKET_CAP[tier], chosen[-1].dollar_volume)
    missing = []
    for symbol in sorted(wanted):
        named = [c for c in everyone if c.symbol.replace(".", "-") == symbol]
        if not named:
            missing.append(symbol)
            continue
        c = named[0]
        if c.cik in taken:
            continue
        members.append(
            _member(
                replace(c, filer=c.filer or TEN_K),
                tier_of(c) or ONBOARDED,
                day,
                "onboarded (company-ids.csv)",
            )
        )
        taken.add(c.cik)
    return Selection(tuple(members), floors, tuple(missing))
