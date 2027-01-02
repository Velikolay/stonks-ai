"""The capture's live membership and its weekly update (docs/estimates.md,
section 18.5).

The reviewed list is ``migrations/data/estimates-universe.csv``, in git.
The list the capture asks from is the latest file of
``<root>/universe/members/``, which only the weekly update writes, a new
file each time the list changes, so every earlier list is kept:

    <root>/universe/members/<stamp>-<host>.csv        the list after an update that changed it
    <root>/universe/changes/<stamp>-<host>.json       what that update changed, and its evidence
    <root>/universe/sec-tickers/<stamp>-<host>.json.gz  the SEC's tickers file each update read
    <root>/universe/asked/<stamp>-<host>.csv          the listings a capture asked, each time they changed

``<stamp>`` is the run's start in UTC (``20270103T020000Z``), so the names
sort by time and two hosts never take one name. The git file's word is
on top of the live list each time it is read (:func:`~.universe.with_seed`):
an exclusion is out, a pin in, and a row added by hand for a company the
live list lacks is taken. The live list holds only the rows the rules
made, never a git row, so a row taken out of the git file stops being
asked the next night.

The update (:func:`update`) is pure: the script reads the sources and
writes the files. What it decides:

- **Admissions**, with no cap on the total. A company is *new* for eight
  weeks after its first tickers file copy lists it on NYSE, Nasdaq or Cboe
  (an IPO, a spin-off, a direct listing, an uplisting), and is admitted at
  $1 billion or more with no volume or analyst test: its first estimates,
  once the quiet period ends, are the history worth having. Any other
  listed company is admitted where it clears its tier's floors
  (:data:`~.universe.FLOORS`), its small-cap analysts included: a de-SPAC
  once its SIC leaves 6770.
- **Removals**, on evidence only, never for size or rank: the provider has
  not known the symbol for :data:`UNKNOWN_NIGHTS` nights, or the SEC's
  tickers file has not listed the company on an exchange for
  :data:`DELISTED_FOR`. A delisting or deregistration filing (Forms 25,
  25-NSE, 15-12B, 15-12G) is evidence the changes file keeps, and removes
  nothing by itself: companies file them for a class of notes, or on
  moving between exchanges. ``removed_on`` is the last day the provider
  answered. An onboarded member, a company of ``company-ids.csv`` and a
  company the git file pins are never removed by a rule; their evidence
  is reported as ``held``.
- **Renames**: a member's symbol no longer in the tickers file for its
  CIK, where the CIK lists another common ticker the provider quotes. The
  old row ends the day before, and a row of the new symbol begins.
- **Moves**: a member listed on another exchange than its row says.

A row of the git file is asked, and the rules read it, but only report:
a rename, a move or the evidence on it is ``held``, and a person edits
the file.
"""

from __future__ import annotations

import gzip
import json
import re
from collections import defaultdict
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional, Sequence

from filings.models.estimates import QUOTE_SUMMARY

from . import capture
from .listings import Filing, Listing
from .universe import (
    BLANK_CHECK_SIC,
    EXCHANGES,
    EXCLUDED,
    FILERS,
    FLOORS,
    FOREIGN,
    FORTY_F,
    LARGE,
    MID,
    MIN_MARKET_CAP,
    NOT_COMMON,
    ONBOARDED,
    PINNED,
    SMALL,
    TEN_K,
    TWENTY_F,
    Candidate,
    Floor,
    Member,
    is_common,
    is_excluded,
    parse,
    render,
    same_symbol,
    tier_of,
)
from .yahoo import NAME, NEW_YORK

UNIVERSE = "universe"
MEMBERS, CHANGES, TICKERS, ASKED = "members", "changes", "sec-tickers", "asked"

#: The tag of the update's batch quotes, which the nightly batch does not
#: count as its own.
UNIVERSE_TAG = "universe"

#: A new listing's least market cap, with no other test.
NEW_LISTING_CAP = 1e9
#: How long after its first listed copy a company counts as new.
NEW_FOR = timedelta(weeks=8)
#: Nights in a row the provider did not know a symbol before it leaves.
UNKNOWN_NIGHTS = 10
#: How long the SEC's tickers file has not listed a company on an
#: exchange before it leaves.
DELISTED_FOR = timedelta(days=30)
#: Days of the capture's lines read for what the provider answered.
SERVED_WINDOW = timedelta(days=60)

ADMITTED, REMOVED, RENAMED, MOVED = "admitted", "removed", "renamed", "moved"
#: Evidence that changed nothing (yet): a filing, a company not listed,
#: a pinned member a rule would have removed.
EVIDENCE, HELD = "evidence", "held"

_NAME = re.compile(r"^(?P<stamp>\d{8}T\d{6}Z)-(?P<host>[a-z0-9-]+)\.(?P<ext>.+)$")


def stamp_of(moment: datetime) -> str:
    """A run's start as the file names spell it."""
    return moment.astimezone(timezone.utc).strftime("%Y%m%dT%H%M%SZ")


def day_of(stamp: str) -> date:
    """The day in New York a stamp falls on: the day its run stood for
    (the provider's ``today``). The server's update starts at 21:00 in New
    York, which is already the next day in UTC."""
    moment = datetime.strptime(stamp[:16], "%Y%m%dT%H%M%SZ").replace(
        tzinfo=timezone.utc
    )
    return moment.astimezone(NEW_YORK).date()


# --- The files -------------------------------------------------------------


def folder(root: Path, name: str) -> Path:
    return root / UNIVERSE / name


def files(root: Path, name: str, ext: str) -> list[Path]:
    """The files of one folder, oldest first."""
    found = []
    base = folder(root, name)
    if base.is_dir():
        for path in base.iterdir():
            match = _NAME.match(path.name)
            if match and match["ext"] == ext:
                found.append(path)
    return sorted(found, key=lambda p: p.name)


def path_for(root: Path, name: str, stamp: str, host: str, ext: str) -> Path:
    path = folder(root, name) / f"{stamp}-{host}.{ext}"
    if not _NAME.match(path.name):
        raise ValueError(f"{path.name} is no <stamp>-<host> name")
    return path


def latest_members(root: Path) -> Optional[Path]:
    found = files(root, MEMBERS, "csv")
    return found[-1] if found else None


def read_members(root: Path) -> Optional[list[Member]]:
    """The live list, None where no update has written one."""
    path = latest_members(root)
    return parse(path.read_text(encoding="utf-8")) if path else None


def every_row(root: Path) -> list[Member]:
    """Every row any list under ``<root>/universe/`` ever held: the live
    lists, the lists the capture asked, and the first night's. The import
    joins a company's symbols by its CIK from them (docs/estimates.md,
    section 18.7)."""
    paths = files(root, MEMBERS, "csv") + files(root, ASKED, "csv")
    base = root / UNIVERSE
    if base.is_dir():
        paths += sorted(base.glob("*.csv"))
    rows: list[Member] = []
    for path in paths:
        rows += parse(path.read_text(encoding="utf-8"))
    return rows


def write_members(root: Path, stamp: str, host: str, members: Sequence[Member]) -> Path:
    path = path_for(root, MEMBERS, stamp, host, "csv")
    capture.write_new(path, render(members).encode())
    return path


def write_changes(
    root: Path, stamp: str, host: str, payload: Mapping[str, Any]
) -> Path:
    path = path_for(root, CHANGES, stamp, host, "json")
    capture.write_new(path, json.dumps(payload, indent=1).encode() + b"\n")
    return path


def changes_since(root: Path, start: date) -> list[dict[str, Any]]:
    """The changes files of updates from ``start`` on, oldest first."""
    found = []
    for path in files(root, CHANGES, "json"):
        if day_of(path.name) >= start:
            found.append(json.loads(path.read_bytes()))
    return found


def write_tickers(root: Path, stamp: str, host: str, body: Any) -> Path:
    path = path_for(root, TICKERS, stamp, host, "json.gz")
    data = json.dumps(body, separators=(",", ":")).encode()
    capture.write_new(path, gzip.compress(data, 9, mtime=0))
    return path


def read_tickers(path: Path) -> Any:
    return json.loads(gzip.decompress(path.read_bytes()))


def tickers_copies(root: Path) -> list[tuple[date, Path]]:
    """Each kept tickers file by the day it was read, oldest first."""
    return [(day_of(p.name), p) for p in files(root, TICKERS, "json.gz")]


# --- What the sources say --------------------------------------------------


def listed(found: Iterable[Listing]) -> dict[int, list[Listing]]:
    """The common tickers each company lists on NYSE, Nasdaq or Cboe."""
    by_cik: dict[int, list[Listing]] = defaultdict(list)
    for x in found:
        if x.exchange in EXCHANGES and not NOT_COMMON.search(x.ticker):
            by_cik[x.cik].append(x)
    return dict(by_cik)


def baseline(copies: Sequence[tuple[date, Path]], day: date) -> Optional[Path]:
    """The copy new listings are read against: the latest one at least
    :data:`NEW_FOR` old, else the earliest; None with no copy at all."""
    if not copies:
        return None
    old = [path for when, path in copies if when <= day - NEW_FOR]
    return old[-1] if old else copies[0][1]


def unlisted_since(
    copies: Sequence[tuple[date, set[int]]], ciks: Iterable[int]
) -> dict[int, date]:
    """For each of ``ciks`` the last copies (oldest first, today's last)
    do not list, the day of the first copy of that run."""
    since: dict[int, date] = {}
    for cik in ciks:
        start: Optional[date] = None
        for when, companies in reversed(copies):
            if cik in companies:
                break
            start = when
        if start is not None:
            since[cik] = start
    return since


@dataclass(frozen=True)
class Served:
    """What the capture's lines of a symbol say: the last day the provider
    answered, and the nights in a row, up to the latest, it did not know
    the symbol (a failure of another kind neither counts nor breaks it)."""

    last_ok: Optional[date] = None
    unknown_nights: int = 0


def served(
    root: Path, symbols: Iterable[str], day: date, window: timedelta = SERVED_WINDOW
) -> dict[str, Served]:
    """Each symbol's :class:`Served`, from the quoteSummary lines of the
    ``window`` before ``day``."""
    wanted = set(symbols)
    statuses: dict[str, dict[date, str]] = defaultdict(dict)
    for part in capture.parts(root, NAME, QUOTE_SUMMARY, day - window, day):
        for entry in capture.entries(part):
            symbol = entry.get("symbol")
            if symbol not in wanted:
                continue
            days = statuses[symbol]
            if days.get(part.as_of) != capture.OK:
                days[part.as_of] = entry.get("status", capture.ERROR)
    found = {}
    for symbol, days in statuses.items():
        ok = [d for d, status in days.items() if status == capture.OK]
        nights = 0
        for d in sorted(days, reverse=True):
            if days[d] == capture.OK:
                break
            if days[d] == capture.UNKNOWN:
                nights += 1
        found[symbol] = Served(max(ok) if ok else None, nights)
    return found


# --- The rules -------------------------------------------------------------


def worth_reading(
    c: Candidate, new: bool, floors: Mapping[str, Floor] = FLOORS
) -> bool:
    """Whether a company's quote could admit it, so its submissions are
    read (its filer and SIC): a new listing of $1 billion, else a followed
    equity over the least floor of any tier."""
    if c.quote_type != "EQUITY" or NOT_COMMON.search(c.symbol):
        return False
    cap = c.market_cap or 0.0
    if new and cap >= NEW_LISTING_CAP:
        return True
    least = min(floors.values(), key=lambda f: f.dollar_volume)
    return (
        c.forward_eps is not None
        and cap >= min(f.market_cap for f in floors.values())
        and c.dollar_volume >= least.dollar_volume
    )


def needs_analysts(c: Candidate, floors: Mapping[str, Floor] = FLOORS) -> bool:
    """Whether the analysts decide a company (a small 10-K filer over the
    small tier's floor)."""
    floor = floors[SMALL]
    return (
        c.filer == TEN_K
        and is_common(c)
        and floor.market_cap <= (c.market_cap or 0.0) < MIN_MARKET_CAP[MID]
        and c.dollar_volume >= floor.dollar_volume
        and c.analysts is None
    )


def new_listing_tier(c: Candidate) -> Optional[str]:
    """A new listing's tier, where it is one to admit: a US-listed equity
    of $1 billion or more that is no blank check, whatever its volume and
    analysts."""
    cap = c.market_cap or 0.0
    if not (
        c.exchange in EXCHANGES
        and c.quote_type == "EQUITY"
        and c.sic != BLANK_CHECK_SIC
        and c.filer in FILERS
        and not NOT_COMMON.search(c.symbol)
        and cap >= NEW_LISTING_CAP
    ):
        return None
    if c.filer in (TWENTY_F, FORTY_F):
        return FOREIGN
    if cap >= MIN_MARKET_CAP[LARGE]:
        return LARGE
    return MID if cap >= MIN_MARKET_CAP[MID] else SMALL


def eligible_tier(c: Candidate, floors: Mapping[str, Floor] = FLOORS) -> Optional[str]:
    """The tier whose floors a followed listing clears, else None."""
    if not is_common(c):
        return None
    tier = tier_of(c)
    if tier is None or tier not in floors:
        return None
    floor = floors[tier]
    if (
        c.market_cap or 0.0
    ) < floor.market_cap or c.dollar_volume < floor.dollar_volume:
        return None
    return tier


@dataclass(frozen=True)
class Change:
    """One thing the update changed or saw."""

    action: str
    symbol: str
    cik: int
    rule: str
    detail: str
    tier: Optional[str] = None
    #: A rename's new symbol.
    to: Optional[str] = None

    def json(self) -> dict[str, Any]:
        found: dict[str, Any] = {
            "action": self.action,
            "symbol": self.symbol,
            "cik": self.cik,
            "rule": self.rule,
            "detail": self.detail,
        }
        if self.tier:
            found["tier"] = self.tier
        if self.to:
            found["to"] = self.to
        return found


@dataclass(frozen=True)
class Outcome:
    members: tuple[Member, ...]
    changes: tuple[Change, ...]

    @property
    def changed(self) -> bool:
        return any(c.action not in (EVIDENCE, HELD) for c in self.changes)

    def of(self, *actions: str) -> list[Change]:
        return [c for c in self.changes if c.action in actions]


def _money(value: Optional[float]) -> str:
    value = value or 0.0
    return f"${value / 1e9:.1f}B" if value >= 1e9 else f"${value / 1e6:.0f}M"


def _rank(c: Candidate) -> tuple[float, str]:
    return (c.dollar_volume, c.symbol)


def _best(quoted: Iterable[Candidate]) -> Optional[Candidate]:
    """The most traded of ``quoted``."""
    found = list(quoted)
    return max(found, key=_rank) if found else None


def _last_day(m: Member, seen: Served, day: date) -> date:
    """The last day a leaving member is asked: the provider's last answer,
    at most yesterday, never before its first day."""
    last = day - timedelta(days=1)
    if seen.last_ok is not None:
        last = min(last, seen.last_ok)
    return max(last, m.added_on)


def first_list(seed: Sequence[Member]) -> list[Member]:
    """The live list before the first update: the git file's rows but its
    pins and exclusions, which stay the git file's own."""
    return [m for m in seed if m.tier not in (PINNED, EXCLUDED)]


def _judge(
    m: Member,
    day: date,
    *,
    safe: bool,
    filings: Sequence[Filing],
    listings: Mapping[int, Sequence[Listing]],
    candidates: Mapping[str, Candidate],
    unlisted: Mapping[int, date],
    seen: Served,
) -> tuple[Member, Optional[Member], list[Change]]:
    """One asked member under the rules: its row after them, the row of a
    new symbol it was renamed to, and what was seen."""
    changes: list[Change] = []
    for f in sorted(filings, key=lambda f: f.filed):
        changes.append(
            Change(
                EVIDENCE,
                m.symbol,
                m.cik,
                "filing",
                f"Form {f.form} filed {f.filed} ({f.accession})",
            )
        )
    tickers = listings.get(m.cik, ())
    mine = next((t for t in tickers if same_symbol(t.ticker, m.symbol)), None)
    if mine is not None:
        if mine.exchange and mine.exchange != m.exchange:
            m = replace(m, exchange=mine.exchange)
            changes.append(
                Change(MOVED, m.symbol, m.cik, "exchange", f"now on {mine.exchange}")
            )
    elif tickers:
        quoted = [
            candidates[t.ticker.replace(".", "-")]
            for t in tickers
            if t.ticker.replace(".", "-") in candidates
        ]
        successor = _best(
            c for c in quoted if c.quote_type == "EQUITY" and c.market_cap
        )
        if successor is not None:
            last = max(m.added_on, day - timedelta(days=1))
            renamed = replace(
                m,
                symbol=successor.symbol,
                name=successor.name or m.name,
                exchange=successor.exchange or m.exchange,
                added_on=day,
                removed_on=None,
                note=f"renamed from {m.symbol}",
            )
            changes.append(
                Change(
                    RENAMED,
                    m.symbol,
                    m.cik,
                    "tickers",
                    f"the tickers file lists {successor.symbol}, not {m.symbol}",
                    tier=m.tier,
                    to=successor.symbol,
                )
            )
            ended = replace(
                m,
                removed_on=last,
                note=_noted(m.note, f"renamed to {successor.symbol}"),
            )
            return ended, renamed, changes
    else:
        since = unlisted.get(m.cik, day)
        gone = day - since >= DELISTED_FOR
        detail = f"not on an exchange in the SEC's tickers file since {since}"
        if gone and not safe:
            changes.append(
                Change(REMOVED, m.symbol, m.cik, "not_listed", detail, tier=m.tier)
            )
            left = replace(
                m,
                removed_on=_last_day(m, seen, day),
                note=_noted(m.note, f"delisted: {detail}"),
            )
            return left, None, changes
        changes.append(
            Change(HELD if gone else EVIDENCE, m.symbol, m.cik, "not_listed", detail)
        )
    if seen.unknown_nights >= UNKNOWN_NIGHTS:
        detail = f"unknown to the provider {seen.unknown_nights} nights in a row" + (
            f", last answered {seen.last_ok}" if seen.last_ok else ""
        )
        if safe:
            changes.append(Change(HELD, m.symbol, m.cik, "unknown", detail))
            return m, None, changes
        changes.append(Change(REMOVED, m.symbol, m.cik, "unknown", detail, tier=m.tier))
        left = replace(
            m,
            removed_on=_last_day(m, seen, day),
            note=_noted(m.note, f"left: {detail}"),
        )
        return left, None, changes
    return m, None, changes


def _held_in_git(c: Change) -> Change:
    """What the rules would change on a row of the git file, which no rule
    changes: a person edits the file."""
    if c.action in (EVIDENCE, HELD):
        return c
    return replace(
        c,
        action=HELD,
        detail=f"{c.detail} (would be {c.action}; the git file's row is left "
        "to a person)",
    )


def update(
    members: Sequence[Member],
    day: date,
    *,
    listings: Mapping[int, Sequence[Listing]],
    candidates: Mapping[str, Candidate],
    new_ciks: Iterable[int] = (),
    unlisted: Mapping[int, date] = {},
    filings: Sequence[Filing] = (),
    served: Mapping[str, Served] = {},
    excluded: Sequence[Member] = (),
    seeded: Sequence[Member] = (),
    protected: Iterable[str] = (),
    protected_ciks: Iterable[int] = (),
    floors: Mapping[str, Floor] = FLOORS,
) -> Outcome:
    """The live list after ``day``'s update.

    ``members`` is the live list alone, the rows the rules made (before
    the first update, the first build's: :func:`first_list`); ``seeded``
    the git file's rows asked beside it (:func:`~.universe.seeded`), which
    the rules only report on and never write into the live list, so a pin
    taken out of the git file stops being asked. ``listings`` is the common
    tickers each CIK lists on an exchange today; ``candidates`` each listed
    ticker the provider quoted, by symbol, with the filer, SIC and analysts
    where they were read; ``new_ciks`` the companies new since the baseline
    copy; ``unlisted`` the day each member's company was first seen
    unlisted; ``filings`` the delisting forms filed since the last update;
    ``served`` the capture's answers; ``excluded`` the git file's
    exclusions, whose live rows are left as they are and not asked;
    ``protected`` the symbols (``company-ids.csv``'s) and
    ``protected_ciks`` the companies (the git file's pins) no rule removes.
    """
    changes: list[Change] = []
    rows = list(members)
    keep_symbols = {s.upper().replace(".", "-") for s in protected}
    keep_ciks = set(protected_ciks)
    by_cik_filings: dict[int, list[Filing]] = defaultdict(list)
    for f in filings:
        by_cik_filings[f.cik].append(f)

    def judged(m: Member, safe: bool) -> tuple[Member, Optional[Member], list[Change]]:
        return _judge(
            m,
            day,
            safe=safe,
            filings=by_cik_filings.get(m.cik, ()),
            listings=listings,
            candidates=candidates,
            unlisted=unlisted,
            seen=served.get(m.symbol, Served()),
        )

    added: list[Member] = []
    for n, m in enumerate(rows):
        if m.removed_on is not None or is_excluded(m, excluded):
            continue
        safe = (
            m.tier == ONBOARDED
            or m.symbol.replace(".", "-") in keep_symbols
            or m.cik in keep_ciks
        )
        rows[n], renamed, found = judged(m, safe)
        if renamed is not None:
            added.append(renamed)
        changes += found
    for m in seeded:
        if m.removed_on is None:
            changes += [_held_in_git(c) for c in judged(m, True)[2]]
    rows += added
    active = {
        m.cik
        for m in [*rows, *seeded]
        if m.removed_on is None and not is_excluded(m, excluded)
    }
    out_ciks = {x.cik for x in excluded}
    new = set(new_ciks)
    for cik in sorted(listings):
        if cik in active or cik in out_ciks:
            continue
        quoted = [
            candidates[t.ticker.replace(".", "-")]
            for t in listings[cik]
            if t.ticker.replace(".", "-") in candidates
        ]
        # A symbol Yahoo has not known for the nights that remove a member
        # is not admitted, or the rule that removed it would undo itself.
        quoted = [
            c
            for c in quoted
            if not any(same_symbol(c.symbol, x.symbol) for x in excluded)
            and served.get(c.symbol, Served()).unknown_nights < UNKNOWN_NIGHTS
        ]
        if not quoted:
            continue
        rule, detail, tier, c = "", "", None, None
        if cik in new:
            c = _best(x for x in quoted if new_listing_tier(x))
            if c is not None:
                rule, tier = "new_listing", new_listing_tier(c)
                detail = f"new listing, market cap {_money(c.market_cap)}"
        if tier is None:
            c = _best(x for x in quoted if eligible_tier(x, floors))
            if c is not None:
                rule, tier = "eligible", eligible_tier(c, floors)
                detail = (
                    f"clears the {tier} floors: market cap {_money(c.market_cap)}, "
                    f"dollar volume {_money(c.dollar_volume)} a day"
                    + (f", {c.analysts} analysts" if c.analysts is not None else "")
                )
        if tier is None or c is None:
            continue
        rows.append(
            Member(
                symbol=c.symbol,
                cik=c.cik,
                name=c.name,
                exchange=c.exchange,
                filer=c.filer or TEN_K,
                tier=tier,
                added_on=day,
                note=detail,
            )
        )
        active.add(cik)
        changes.append(Change(ADMITTED, c.symbol, cik, rule, detail, tier=tier))
    return Outcome(tuple(rows), tuple(changes))


def _noted(note: str, more: str) -> str:
    return f"{note}; {more}" if note else more


def folded(live: Sequence[Member], seed: Sequence[Member]) -> list[Member]:
    """The live list as the git file keeps it: every live row, the git
    file's exclusions, its pins, and its rows of companies the live list
    lacks. A pin stays on its listing where the live list asks for it
    under another tier, and stays a row of its own where the live list
    asks for none of its company's (:func:`~.universe.with_seed`)."""
    pins = [x for x in seed if x.tier == PINNED and x.removed_on is None]

    def pinned(m: Member) -> Member:
        if m.removed_on is not None or m.tier == PINNED:
            return m
        pin = next(
            (x for x in pins if x.cik == m.cik and same_symbol(x.symbol, m.symbol)),
            None,
        )
        return replace(m, tier=PINNED, note=pin.note) if pin is not None else m

    have = {m.cik for m in live}
    kept = [pinned(m) for m in live]
    for x in seed:
        unasked_pin = x in pins and not any(
            m.cik == x.cik and m.removed_on is None for m in kept
        )
        if x.tier == EXCLUDED or x.cik not in have or unasked_pin:
            if not any(
                x.cik == m.cik and x.symbol == m.symbol and x.tier == m.tier
                for m in kept
            ):
                kept.append(x)
                have.add(x.cik)
    return kept
