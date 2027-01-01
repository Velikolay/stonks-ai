"""The capture's weekly membership update (docs/estimates.md, section 18.5):
admissions with no cap, removals on evidence only, renames, the files it
keeps, and the bucket's sync."""

from __future__ import annotations

import gzip
import json
import subprocess
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, List, Optional, Sequence

import pytest

from filings.market.estimates import capture, membership, universe
from filings.market.estimates.listings import (
    Filing,
    Listing,
    Submissions,
    parse_form_index,
)
from filings.market.estimates.membership import Served
from filings.market.estimates.provider import CrumbRefused
from filings.market.estimates.universe import Candidate, Member
from filings.market.estimates.yahoo import NAME, canonical
from filings.scripts import estimate_capture

DAY = date(2027, 1, 10)
MOMENT = datetime(2027, 1, 11, 2, 0, tzinfo=timezone.utc)  # 21:00 in New York


def _member(symbol: str, cik: int, tier: str = universe.LARGE, **kwargs: Any) -> Member:
    return Member(
        symbol=symbol,
        cik=cik,
        name=kwargs.pop("name", symbol),
        exchange=kwargs.pop("exchange", "NYSE"),
        filer=kwargs.pop("filer", universe.TEN_K),
        tier=tier,
        added_on=kwargs.pop("added_on", date(2027, 1, 1)),
        **kwargs,
    )


def _listing(ticker: str, cik: int, exchange: Optional[str] = "NYSE") -> Listing:
    return Listing(cik=cik, name=ticker, ticker=ticker, exchange=exchange)


def _candidate(symbol: str, cik: int, **kwargs: Any) -> Candidate:
    kwargs.setdefault("name", symbol)
    kwargs.setdefault("exchange", "NYSE")
    kwargs.setdefault("filer", universe.TEN_K)
    kwargs.setdefault("quote_type", "EQUITY")
    kwargs.setdefault("forward_eps", 1.0)
    return Candidate(symbol=symbol, cik=cik, **kwargs)


def _listings(*found: Listing) -> dict[int, List[Listing]]:
    return membership.listed(found)


def _update(members: Sequence[Member], **kwargs: Any) -> membership.Outcome:
    kwargs.setdefault("listings", {})
    kwargs.setdefault("candidates", {})
    return membership.update(members, DAY, **kwargs)


# --- Admissions --------------------------------------------------------------


def test_a_new_listing_of_a_billion_is_admitted_at_once_and_a_smaller_one_waits():
    ipo = _candidate("NEWB", 10, market_cap=3e9, price=20, volume=1e5, forward_eps=None)
    small = _candidate("TINY", 11, market_cap=4e8, price=10, volume=1e5)
    foreign = _candidate("ADRX", 12, market_cap=1.5e9, filer=universe.TWENTY_F)
    outcome = _update(
        [_member("AAPL", 1)],
        listings=_listings(
            _listing("AAPL", 1),
            _listing("NEWB", 10),
            _listing("TINY", 11),
            _listing("ADRX", 12, "Nasdaq"),
        ),
        candidates={c.symbol: c for c in (ipo, small, foreign)},
        new_ciks={10, 11, 12},
    )
    admitted = {c.symbol: c for c in outcome.of(membership.ADMITTED)}
    assert set(admitted) == {"NEWB", "ADRX"}
    assert (admitted["NEWB"].tier, admitted["NEWB"].rule) == (
        universe.MID,
        "new_listing",
    )
    assert admitted["ADRX"].tier == universe.FOREIGN
    newb = next(m for m in outcome.members if m.symbol == "NEWB")
    assert newb.added_on == DAY and newb.asked_on(DAY) and "new listing" in newb.note


def test_a_company_clearing_its_floors_is_admitted_whatever_the_lists_size():
    floor = universe.FLOORS[universe.MID]
    # Twenty companies over the mid floor: all admitted, no quota.
    found = [
        _candidate(
            f"M{n:02d}",
            100 + n,
            market_cap=5e9,
            price=100,
            volume=floor.dollar_volume / 100 + 1,
        )
        for n in range(20)
    ]
    outcome = _update(
        [_member("AAPL", 1)],
        listings=_listings(
            _listing("AAPL", 1), *(_listing(c.symbol, c.cik) for c in found)
        ),
        candidates={c.symbol: c for c in found},
    )
    assert len(outcome.of(membership.ADMITTED)) == 20
    assert len([m for m in outcome.members if m.asked_on(DAY)]) == 21


def test_a_blank_check_a_warrant_and_an_unfollowed_listing_stay_out():
    rich = dict(market_cap=5e10, price=100, volume=1e7)
    spac = _candidate("SPAC", 20, sic="6770", **rich)
    warrant = _candidate("DEAL-WT", 21, **rich)
    trust = _candidate("GOLD", 22, forward_eps=None, **rich)
    fund = _candidate("FUND", 23, filer=None, **rich)
    outcome = _update(
        [],
        listings=_listings(
            *(_listing(c.symbol, c.cik) for c in (spac, warrant, trust, fund))
        ),
        candidates={c.symbol: c for c in (spac, warrant, trust, fund)},
        # A new blank check, warrant or fund (no 10-K, 20-F or 40-F) stays
        # out; the trust, no new listing, has no consensus.
        new_ciks={20, 21, 23},
    )
    assert [c.symbol for c in outcome.of(membership.ADMITTED)] == []
    # The de-SPAC, its SIC no longer a blank check's, clears the floors.
    merged = _update(
        [],
        listings=_listings(_listing("SPAC", 20)),
        candidates={"SPAC": _candidate("SPAC", 20, sic="3711", **rich)},
    )
    assert [c.symbol for c in merged.of(membership.ADMITTED)] == ["SPAC"]


def test_a_small_company_needs_its_analysts_and_an_excluded_one_never_enters():
    floor = universe.FLOORS[universe.SMALL]
    volume = floor.dollar_volume / 10 + 1
    followed = _candidate(
        "SMAL", 30, market_cap=1e9, price=10, volume=volume, analysts=5
    )
    unfollowed = _candidate(
        "LONE", 31, market_cap=1e9, price=10, volume=volume, analysts=1
    )
    shunned = _candidate("NOPE", 32, market_cap=5e10, price=100, volume=1e7)
    outcome = _update(
        [],
        listings=_listings(
            *(_listing(c.symbol, c.cik) for c in (followed, unfollowed, shunned))
        ),
        candidates={c.symbol: c for c in (followed, unfollowed, shunned)},
        excluded=[_member("NOPE", 32, universe.EXCLUDED, note="a test")],
    )
    assert [(c.symbol, c.tier) for c in outcome.of(membership.ADMITTED)] == [
        ("SMAL", universe.SMALL)
    ]
    assert membership.needs_analysts(replace_analysts(followed))
    assert not membership.needs_analysts(followed)


def replace_analysts(c: Candidate) -> Candidate:
    from dataclasses import replace

    return replace(c, analysts=None)


# --- Removals ----------------------------------------------------------------


def test_a_filing_alone_removes_nothing():
    # Sysco's 15-12G of December 2026 withdrew a class of notes: still listed
    # and served, the member stays, and the filing is kept as evidence.
    filing = Filing(
        "15-12G", "SYSCO CORP", 96021, date(2026, 12, 30), "0001104659-26-141709"
    )
    outcome = _update(
        [_member("SYY", 96021)],
        listings=_listings(_listing("SYY", 96021)),
        filings=[filing],
        served={"SYY": Served(last_ok=DAY - timedelta(days=1))},
    )
    assert not outcome.changed
    (evidence,) = outcome.changes
    assert (evidence.action, evidence.rule) == (membership.EVIDENCE, "filing")
    assert "0001104659-26-141709" in evidence.detail


def test_a_member_unknown_for_ten_nights_leaves_on_its_last_day_served():
    last = DAY - timedelta(days=11)
    gone = Served(last_ok=last, unknown_nights=10)
    early = date(2026, 12, 1)
    outcome = _update(
        [_member("GONE", 40, added_on=early), _member("SOON", 41, added_on=early)],
        listings=_listings(_listing("GONE", 40), _listing("SOON", 41)),
        served={"GONE": gone, "SOON": Served(last_ok=last, unknown_nights=9)},
    )
    (removed,) = outcome.of(membership.REMOVED)
    assert (removed.symbol, removed.rule) == ("GONE", "unknown")
    row = next(m for m in outcome.members if m.symbol == "GONE")
    assert row.removed_on == last and not row.asked_on(DAY)
    assert next(m for m in outcome.members if m.symbol == "SOON").removed_on is None


def test_a_symbol_the_provider_does_not_know_is_not_admitted_again():
    # Yahoo's quote still prices it at $3 billion, a new listing: without
    # the nights served, the update would remove it and admit it back.
    gone = Served(last_ok=DAY - timedelta(days=11), unknown_nights=10)
    ipo = _candidate("GONE", 40, market_cap=3e9, price=20, volume=1e5)
    outcome = _update(
        [_member("GONE", 40, added_on=date(2026, 12, 1))],
        listings=_listings(_listing("GONE", 40)),
        candidates={"GONE": ipo},
        new_ciks={40},
        served={"GONE": gone},
    )
    assert [c.action for c in outcome.changes] == [membership.REMOVED]
    assert not any(m.asked_on(DAY) for m in outcome.members)
    # A week on, the row is removed, and the nights still say unknown.
    again = _update(
        outcome.members,
        listings=_listings(_listing("GONE", 40)),
        candidates={"GONE": ipo},
        new_ciks={40},
        served={"GONE": gone},
    )
    assert not again.of(membership.ADMITTED)


def test_a_company_off_every_exchange_for_thirty_days_leaves():
    served = {
        "OLD": Served(last_ok=DAY - timedelta(days=1)),
        "NEWER": Served(last_ok=DAY - timedelta(days=1)),
    }
    outcome = _update(
        [_member("OLD", 50), _member("NEWER", 51)],
        listings=_listings(_listing("OLD", 50, "OTC"), _listing("NEWER", 51, None)),
        unlisted={50: DAY - timedelta(days=30), 51: DAY - timedelta(days=7)},
        served=served,
    )
    (removed,) = outcome.of(membership.REMOVED)
    assert (removed.symbol, removed.rule) == ("OLD", "not_listed")
    old = next(m for m in outcome.members if m.symbol == "OLD")
    assert old.removed_on == DAY - timedelta(days=1)
    (evidence,) = [c for c in outcome.changes if c.symbol == "NEWER"]
    assert evidence.action == membership.EVIDENCE


def test_a_pinned_or_onboarded_member_is_held_not_removed():
    gone = Served(last_ok=DAY - timedelta(days=20), unknown_nights=12)
    live = [
        _member("PIN", 60),
        _member("NFLX", 61),
        _member("ONB", 62, universe.ONBOARDED),
    ]
    found = _listings(_listing("PIN", 60), _listing("NFLX", 61), _listing("ONB", 62))
    served = {"PIN": gone, "NFLX": gone, "ONB": gone}
    # PIN's company is pinned in the git file, NFLX is a company-ids.csv
    # ticker, ONB was onboarded.
    outcome = _update(
        live, listings=found, served=served, protected=["NFLX"], protected_ciks=[60]
    )
    assert not outcome.changed
    assert [c.action for c in outcome.changes] == [membership.HELD] * 3
    # With the pin gone from the git file, the rules remove the live row.
    unpinned = _update(live, listings=found, served=served, protected=["NFLX"])
    assert [c.symbol for c in unpinned.of(membership.REMOVED)] == ["PIN"]


def test_a_git_row_is_asked_and_reported_but_never_written_into_the_live_list():
    pin = _member("FB", 1326801, universe.PINNED, exchange="Nasdaq", note="keep it")
    outcome = _update(
        [_member("AAPL", 1)],
        listings=_listings(_listing("AAPL", 1), _listing("META", 1326801, "Nasdaq")),
        candidates={
            "META": _candidate("META", 1326801, market_cap=5e11, price=1, volume=1)
        },
        seeded=[pin],
    )
    # The rename is the git file's to make: held, and no new live list.
    assert not outcome.changed
    (held,) = outcome.changes
    assert (held.action, held.symbol, held.to) == (membership.HELD, "FB", "META")
    assert "would be renamed" in held.detail
    # Its company counts as asked, so it is not admitted as a live row.
    assert [m.symbol for m in outcome.members] == ["AAPL"]


def test_the_first_live_list_is_the_git_files_rows_but_its_pins_and_exclusions():
    seed = [
        _member("AAPL", 1),
        _member("HAND", 3, universe.ONBOARDED, note="onboarded by hand"),
        _member("PIN", 2, universe.PINNED, note="keep it"),
        _member("BAD", 4, universe.EXCLUDED, note="a fund"),
    ]
    assert [m.symbol for m in membership.first_list(seed)] == ["AAPL", "HAND"]


def test_a_member_below_every_floor_stays():
    shrunk = _candidate("FELL", 70, market_cap=1e8, price=1, volume=1e3)
    outcome = _update(
        [_member("FELL", 70)],
        listings=_listings(_listing("FELL", 70)),
        candidates={"FELL": shrunk},
        served={"FELL": Served(last_ok=DAY - timedelta(days=1))},
    )
    assert not outcome.changed and outcome.changes == ()


# --- Renames and moves -------------------------------------------------------


def test_a_rename_keeps_the_company_and_adds_the_symbol():
    # Meta's ticker change of June 2022: the tickers file lists META under
    # the CIK that was FB's.
    outcome = _update(
        [_member("FB", 1326801, exchange="Nasdaq")],
        listings=_listings(_listing("META", 1326801, "Nasdaq")),
        candidates={
            "META": _candidate("META", 1326801, market_cap=5e11, price=1, volume=1)
        },
    )
    (renamed,) = outcome.of(membership.RENAMED)
    assert (renamed.symbol, renamed.to) == ("FB", "META")
    old, new = outcome.members
    assert (old.symbol, old.removed_on, new.symbol, new.added_on) == (
        "FB",
        DAY - timedelta(days=1),
        "META",
        DAY,
    )
    assert new.cik == old.cik and new.tier == old.tier
    text = universe.render(outcome.members)
    assert universe.errors(text, {}) == []


def test_an_exchange_move_rewrites_the_row():
    outcome = _update(
        [_member("MOVE", 80, exchange="NYSE")],
        listings=_listings(_listing("MOVE", 80, "Nasdaq")),
    )
    (moved,) = outcome.of(membership.MOVED)
    assert outcome.members[0].exchange == "Nasdaq" and outcome.changed


# --- What the sources say ----------------------------------------------------

INDEX = """Description:           Daily Index of EDGAR Dissemination Feed by Form Type
Last Data Received:    Dec 30, 2026

Form Type   Company Name                                                  CIK         Date Filed  File Name
---------------------------------------------------------------------------------------------------------------------------------------------
10-K             SOME CORP                                                     1234567     20261230    edgar/data/1234567/0001234567-26-000001.txt
15-12G           SYSCO CORP                                                    96021       20261230    edgar/data/96021/0001104659-26-141709.txt
25-NSE           NEW YORK STOCK EXCHANGE LLC                                   876661      20261230    edgar/data/876661/0000876661-26-001047.txt
25-NSE           ETF Series Solutions                                          1540305     20261230    edgar/data/1540305/0000876661-26-001047.txt
25/A             jermond davis life estate & trust                             2147192     20261230    edgar/data/2147192/0002147192-26-000022.txt
SC 13G/A         OTHER CORP                                                    7654321     20261230    edgar/data/7654321/0007654321-26-000009.txt
"""


def test_the_form_index_gives_the_delisting_forms_by_company():
    found = parse_form_index(INDEX)
    assert [(f.form, f.cik) for f in found] == [
        ("15-12G", 96021),
        ("25-NSE", 876661),
        ("25-NSE", 1540305),
        ("25/A", 2147192),
    ]
    assert found[0].filed == date(2026, 12, 30)
    assert found[2].accession == "0000876661-26-001047"


def test_a_company_is_new_for_eight_weeks_after_its_first_listed_copy():
    copies = [
        (date(2026, 11, 1), Path("a")),
        (date(2026, 11, 8), Path("b")),
        (date(2027, 1, 3), Path("c")),
    ]
    # The latest copy at least eight weeks old, else the earliest.
    assert membership.baseline(copies, DAY) == Path("b")
    assert membership.baseline(copies, date(2027, 1, 2)) == Path("a")
    assert membership.baseline(copies[2:], DAY) == Path("c")
    assert membership.baseline([], DAY) is None
    assert membership.unlisted_since(
        [
            (date(2026, 12, 20), {1, 2}),
            (date(2026, 12, 27), {1}),
            (date(2027, 1, 3), {1}),
            (DAY, {1, 3}),
        ],
        [1, 2, 3],
    ) == {2: date(2026, 12, 27)}


def _night(root: Path, day: date, statuses: dict[str, str]) -> None:
    writer = capture.PartWriter(
        root, NAME, capture.QUOTE_SUMMARY, day.strftime("%Y%m%dT020000Z"), "test-host"
    )
    for symbol, status in statuses.items():
        writer.add(
            capture.Line(
                symbol=symbol,
                as_of=day,
                fetched_at=MOMENT,
                kind=capture.QUOTE_SUMMARY,
                status=status,
                body=canonical({"s": symbol}) if status == capture.OK else None,
            )
        )
    writer.seal()


def test_served_counts_the_nights_in_a_row_the_provider_did_not_know_a_symbol(tmp_path):
    start = DAY - timedelta(days=14)
    for n in range(14):
        day = start + timedelta(days=n)
        gone = capture.OK if n < 3 else capture.UNKNOWN
        # A failure of another kind neither counts nor breaks the run.
        if n == 8:
            gone = capture.ERROR
        _night(tmp_path, day, {"GONE": gone, "FINE": capture.OK})
    seen = membership.served(tmp_path, ["GONE", "FINE", "NONE"], DAY)
    assert seen["GONE"] == Served(last_ok=start + timedelta(days=2), unknown_nights=10)
    assert seen["FINE"] == Served(last_ok=DAY - timedelta(days=1), unknown_nights=0)
    assert "NONE" not in seen


# --- The git file's word -----------------------------------------------------


def test_the_git_file_adds_a_row_by_hand_and_keeps_a_pin_asked():
    live = [
        _member("AAPL", 1),
        _member("LEFT", 2, removed_on=date(2027, 1, 5)),
    ]
    seed = [
        _member("AAPL", 1),
        _member("HAND", 3, universe.ONBOARDED, note="onboarded by hand"),
        _member("LEFT", 2, universe.PINNED, note="keep it"),
        _member("BAD", 4, universe.EXCLUDED, note="a fund"),
    ]
    merged = universe.with_seed(live, seed)
    assert [(m.symbol, m.tier, m.removed_on) for m in merged] == [
        ("AAPL", universe.LARGE, None),
        ("LEFT", universe.LARGE, date(2027, 1, 5)),
        ("HAND", universe.ONBOARDED, None),
        ("LEFT", universe.PINNED, None),
    ]
    # The fold keeps the pin the live list no longer asks for, so the git
    # file still asks it.
    folded = membership.folded(live, seed)
    assert [(m.symbol, m.tier) for m in folded] == [
        ("AAPL", universe.LARGE),
        ("LEFT", universe.LARGE),
        ("HAND", universe.ONBOARDED),
        ("LEFT", universe.PINNED),
        ("BAD", universe.EXCLUDED),
    ]
    assert [
        m.symbol for m in universe.with_seed(folded, folded) if m.asked_on(DAY)
    ] == [
        "AAPL",
        "HAND",
        "LEFT",
    ]
    # A pin on a listing the live list asks under another tier stays a pin.
    (aapl,) = [
        m
        for m in membership.folded(
            [_member("AAPL", 1)], [_member("AAPL", 1, universe.PINNED, note="keep")]
        )
    ]
    assert (aapl.tier, aapl.note) == (universe.PINNED, "keep")


# --- A whole update ----------------------------------------------------------


class _Sec:
    def __init__(self, rows: Sequence[Sequence[Any]], indexes: Optional[dict] = None):
        self.rows = rows
        self.indexes = indexes or {}
        self.read: List[int] = []

    def tickers_body(self) -> Any:
        return {
            "fields": ["cik", "name", "ticker", "exchange"],
            "data": list(self.rows),
        }

    def submissions(self, cik: int) -> Submissions:
        self.read.append(cik)
        return Submissions(cik=cik, name=str(cik), sic="3571", filer=universe.TEN_K)

    def form_index(self, day: date) -> Optional[str]:
        return self.indexes.get(day)


class _Yahoo:
    def __init__(self, quotes: dict[str, dict[str, Any]]):
        self.quotes = quotes
        self.moment = MOMENT
        self.asked: List[Any] = []

    def clock(self) -> datetime:
        self.moment += timedelta(seconds=1)
        return self.moment

    def today(self) -> date:
        return DAY

    def symbol_for(self, ticker: str) -> str:
        return ticker.replace(".", "-")

    def batch_quote(self, symbols: Sequence[str]) -> tuple[Any, str]:
        self.asked.append(("batch", tuple(symbols)))
        rows = [dict(self.quotes[s], symbol=s) for s in symbols if s in self.quotes]
        return {"quoteResponse": {"result": rows, "error": None}}, "https://y/quote"

    def summary(self, symbol: str, modules: str) -> tuple[Any, str]:
        self.asked.append(("summary", symbol))
        body = {"financialData": {"numberOfAnalystOpinions": {"raw": 4}}}
        return {"quoteSummary": {"result": [body], "error": None}}, "https://y/s"


def _quote(cap: float, volume: float, price: float = 100.0, eps: Optional[float] = 2.0):
    found = {
        "quoteType": "EQUITY",
        "marketCap": cap,
        "regularMarketPrice": price,
        "averageDailyVolume3Month": volume,
    }
    if eps is not None:
        found["epsForward"] = eps
    return found


def _seed(path: Path, *members: Member) -> Path:
    path.write_text(universe.render(members), encoding="utf-8")
    return path


def test_an_update_writes_the_list_its_changes_and_what_it_read(tmp_path):
    root = tmp_path / "capture"
    seed = _seed(
        tmp_path / "universe.csv",
        _member("AAPL", 1, exchange="Nasdaq"),
        _member("GONE", 2),
    )
    # Last week's copy, from the update of Sunday 2027-01-03 at 21:00 in
    # New York, already Monday in UTC: AAPL and GONE.
    membership.write_tickers(
        root,
        "20270104T020000Z",
        "test-host",
        {
            "fields": ["cik", "name", "ticker", "exchange"],
            "data": [[1, "Apple", "AAPL", "Nasdaq"], [2, "Gone", "GONE", "NYSE"]],
        },
    )
    for n in range(10):
        _night(
            root,
            DAY - timedelta(days=10 - n),
            {"AAPL": capture.OK, "GONE": capture.UNKNOWN},
        )
    sec = _Sec(
        [
            [1, "Apple", "AAPL", "Nasdaq"],
            [2, "Gone", "GONE", "NYSE"],
            [3, "Newco", "NEWC", "NYSE"],
            [4, "Quiet", "QUIE", "Nasdaq"],
        ],
        indexes={DAY - timedelta(days=3): INDEX.replace("96021 ", "2     ")},
    )
    yahoo = _Yahoo(
        {
            "AAPL": _quote(3e12, 5e7),
            "GONE": _quote(2e10, 1e6),
            "NEWC": _quote(4e9, 1e4, eps=None),
            "QUIE": _quote(5e8, 10),
        }
    )
    status = estimate_capture.run_universe_update(
        root, seed_path=seed, sec=sec, provider=yahoo, protected=["AAPL"]  # type: ignore[arg-type]
    )
    assert status == 0
    live = membership.read_members(root)
    assert live is not None
    asked = {m.symbol for m in live if m.asked_on(DAY)}
    assert asked == {"AAPL", "NEWC"}
    # Only a company that could be admitted had its submissions read.
    assert sec.read == [3]
    (changes_path,) = membership.files(root, membership.CHANGES, "json")
    changes = json.loads(changes_path.read_bytes())
    assert {(c["action"], c["symbol"]) for c in changes["changes"]} == {
        ("admitted", "NEWC"),
        ("removed", "GONE"),
        ("evidence", "GONE"),
    }
    # From last week's update's day, which it left unread, to yesterday:
    # Monday the 4th, a day of filings, included.
    assert changes["read"]["form_index_days"] == [
        (date(2027, 1, 3) + timedelta(days=n)).isoformat() for n in range(7)
    ]
    # The update's quotes are kept, tagged, and the night still asks its own.
    (batch,) = capture.parts(root, NAME, capture.QUOTE_BATCH, DAY, DAY)
    assert batch.manifest["lines"][0]["tags"] == [membership.UNIVERSE_TAG]
    assert capture.answered(root, NAME, capture.QUOTE_BATCH, DAY) == {
        "AAPL",
        "GONE",
        "NEWC",
        "QUIE",
    }
    assert (
        capture.answered(
            root, NAME, capture.QUOTE_BATCH, DAY, without=membership.UNIVERSE_TAG
        )
        == set()
    )
    # The capture asks the live list.
    members = estimate_capture.members_for(root, DAY, seed)
    assert [m.symbol for m in members] == ["AAPL", "NEWC"]
    # A second update that finds nothing new writes no list and no changes.
    again = estimate_capture.run_universe_update(
        root, seed_path=seed, sec=_Sec(sec.rows), provider=yahoo, protected=["AAPL"]  # type: ignore[arg-type]
    )
    assert again == 0
    assert len(membership.files(root, membership.MEMBERS, "csv")) == 1
    assert len(membership.files(root, membership.CHANGES, "json")) == 1
    assert len(membership.tickers_copies(root)) == 3


def test_a_pin_is_asked_from_the_git_file_and_stops_when_taken_out(tmp_path):
    root = tmp_path / "capture"
    apple = _member("AAPL", 1, exchange="Nasdaq")
    seed = _seed(
        tmp_path / "universe.csv",
        apple,
        _member("PIN", 7, universe.PINNED, note="keep it"),
    )
    sec = _Sec([[1, "Apple", "AAPL", "Nasdaq"], [7, "Pinned", "PIN", "NYSE"]])
    yahoo = _Yahoo({"AAPL": _quote(3e12, 5e7), "PIN": _quote(5e8, 10)})
    status = estimate_capture.run_universe_update(
        root, seed_path=seed, sec=sec, provider=yahoo, protected=["AAPL"]  # type: ignore[arg-type]
    )
    assert status == 0
    live = membership.read_members(root)
    assert live is not None and [m.symbol for m in live] == ["AAPL"]
    asked = estimate_capture.members_for(root, DAY, seed)
    assert [(m.symbol, m.tier) for m in asked] == [
        ("AAPL", universe.LARGE),
        ("PIN", universe.PINNED),
    ]
    # Taken out of the git file, the pin is asked no more from the next night.
    _seed(seed, apple)
    assert [m.symbol for m in estimate_capture.members_for(root, DAY, seed)] == ["AAPL"]


class _Refusing(_Yahoo):
    def summary(self, symbol: str, modules: str) -> tuple[Any, str]:
        raise CrumbRefused("the crumb was refused")


def test_a_refused_analyst_count_stops_the_update_and_keeps_no_copy(tmp_path):
    root = tmp_path / "capture"
    seed = _seed(tmp_path / "universe.csv", _member("AAPL", 1, exchange="Nasdaq"))
    # A small company over the small tier's floor, whose analysts decide it.
    sec = _Sec([[1, "Apple", "AAPL", "Nasdaq"], [5, "Smallco", "SMAL", "NYSE"]])
    yahoo = _Refusing({"AAPL": _quote(3e12, 5e7), "SMAL": _quote(8e8, 1e6, price=50)})
    status = estimate_capture.run_universe_update(
        root, seed_path=seed, sec=sec, provider=yahoo, protected=["AAPL"]  # type: ignore[arg-type]
    )
    assert status == estimate_capture.THROTTLED
    assert membership.read_members(root) is None
    # The next update reads the form index from the last complete one.
    assert membership.tickers_copies(root) == []


def test_verify_checks_the_live_list_as_the_capture_reads_it(tmp_path, monkeypatch):
    monkeypatch.setattr(
        estimate_capture, "first_tickers", lambda: {1: "AAPL", 9: "NEWO"}
    )
    root = tmp_path / "capture"
    # Onboarded in git after the last update that wrote the live list.
    seed = _seed(
        tmp_path / "universe.csv",
        _member("AAPL", 1),
        _member("NEWO", 9, universe.ONBOARDED),
    )
    membership.write_members(
        root, "20270111T020000Z", "test-host", [_member("AAPL", 1)]
    )
    report = estimate_capture.verify(root, days=3, today=DAY, seed_path=seed)
    assert report.problems == []


def test_the_live_list_folds_back_into_the_git_file(tmp_path, monkeypatch):
    monkeypatch.setattr(estimate_capture, "first_tickers", lambda: {1: "AAPL"})
    root = tmp_path / "capture"
    seed = _seed(
        tmp_path / "universe.csv",
        _member("AAPL", 1),
        _member("BAD", 4, universe.EXCLUDED, note="a fund"),
    )
    membership.write_members(
        root, "20270111T020000Z", "test-host", [_member("AAPL", 1), _member("NEWC", 3)]
    )
    assert estimate_capture.run_fold(root, seed) == 0
    assert [m.symbol for m in universe.read(seed)] == ["AAPL", "NEWC", "BAD"]
    with pytest.raises(estimate_capture.CaptureError, match="no live list"):
        estimate_capture.run_fold(tmp_path / "empty", seed)


# --- The bucket --------------------------------------------------------------


class _Runner:
    def __init__(self, stdout: str = "", returncode: int = 0):
        self.calls: List[List[str]] = []
        self.env: List[dict] = []
        self.stdout = stdout
        self.returncode = returncode

    def __call__(self, command: List[str], **kwargs: Any) -> Any:
        self.calls.append(command)
        self.env.append(kwargs.get("env") or {})
        return subprocess.CompletedProcess(command, self.returncode, self.stdout, "")


@pytest.fixture
def bucket_env(monkeypatch):
    monkeypatch.setenv("CAPTURE_S3_BUCKET", "stonks-capture")
    monkeypatch.setenv("CAPTURE_S3_ENDPOINT", "https://nyc3.digitaloceanspaces.com")
    monkeypatch.delenv("CAPTURE_S3_PREFIX", raising=False)
    monkeypatch.delenv("CAPTURE_S3_BACKUPS", raising=False)
    monkeypatch.delenv("AWS_REQUEST_CHECKSUM_CALCULATION", raising=False)


def test_a_sync_sends_by_size_never_deletes_and_leaves_locks_and_partials(
    tmp_path, bucket_env
):
    runner = _Runner()
    assert estimate_capture.run_sync(tmp_path, runner=runner, today=DAY) == 0
    (command,) = runner.calls
    assert command[:5] == [
        "aws",
        "s3",
        "sync",
        str(tmp_path),
        "s3://stonks-capture/estimates-capture/",
    ]
    assert "--size-only" in command and "--delete" not in command
    assert command[-2:] == ["--endpoint-url", "https://nyc3.digitaloceanspaces.com"]
    excluded = [command[n + 1] for n, a in enumerate(command) if a == "--exclude"]
    assert {"*.partial", ".lock", ".universe.lock"} <= set(excluded)
    assert runner.env[0]["AWS_REQUEST_CHECKSUM_CALCULATION"] == "when_required"
    estimate_capture.run_sync(tmp_path, pull=True, runner=runner)
    assert runner.calls[1][3:5] == [
        "s3://stonks-capture/estimates-capture/",
        str(tmp_path),
    ]


def test_a_damaged_part_is_never_sent(tmp_path, bucket_env):
    _night(tmp_path, DAY, {"AAPL": capture.OK})
    (part,) = capture.parts(tmp_path, NAME, capture.QUOTE_SUMMARY)
    part.path.write_bytes(gzip.compress(b"{}\n"))
    runner = _Runner()
    assert estimate_capture.run_sync(tmp_path, runner=runner, today=DAY) == 1
    assert runner.calls == []


def test_a_run_sends_to_the_bucket_only_where_one_is_configured(
    tmp_path, monkeypatch, bucket_env
):
    runner = _Runner()
    assert estimate_capture.sync_after(tmp_path, 1, runner=runner) == 1
    assert len(runner.calls) == 1
    failing = _Runner(returncode=2)
    assert estimate_capture.sync_after(tmp_path, 0, runner=failing) == 2
    assert estimate_capture.sync_after(tmp_path, 3, runner=failing) == 3
    monkeypatch.delenv("CAPTURE_S3_BUCKET")
    quiet = _Runner()
    assert estimate_capture.sync_after(tmp_path, 0, runner=quiet) == 0
    assert quiet.calls == []


def test_the_backups_sent_are_the_estimates_dumps_alone(tmp_path, bucket_env):
    runner = _Runner()
    assert estimate_capture.run_upload_backups(tmp_path, runner=runner) == 0
    (command,) = runner.calls
    assert command[3:5] == [str(tmp_path), "s3://stonks-capture/backups/estimates/"]
    assert command[command.index("--exclude") + 1] == "*"
    assert command[command.index("--include") + 1] == "estimates-*.jsonl.gz"
    assert "--delete" not in command


def test_no_bucket_is_an_error_that_says_which_variable(tmp_path, monkeypatch):
    monkeypatch.delenv("CAPTURE_S3_BUCKET", raising=False)
    with pytest.raises(estimate_capture.CaptureError, match="CAPTURE_S3_BUCKET"):
        estimate_capture.run_sync(tmp_path, runner=_Runner())


def test_the_bucket_is_compared_with_this_copy(tmp_path, bucket_env):
    _night(tmp_path, DAY, {"AAPL": capture.OK})
    local = estimate_capture.local_files(tmp_path)
    (key,) = [k for k in local if k.endswith(".jsonl.gz")]
    manifest = key[: -len(".jsonl.gz")] + ".json"
    listing = "\n".join(
        [
            f"estimates-capture/{key}\t{local[key] + 1}",
            f"estimates-capture/{manifest}\t{local[manifest]}",
            "estimates-capture/universe/members/20270111T020000Z-droplet.csv\t10",
        ]
    )
    remote = estimate_capture.remote_files(
        estimate_capture.Bucket.from_env(), runner=_Runner(listing)
    )
    report = estimate_capture.Report()
    estimate_capture.compare_remote(local, remote, report)
    assert report.problems == [
        f"bucket: {key} is {local[key] + 1} bytes there, {local[key]} here"
    ]
    assert "1 not pulled" in report.notes[0]
    assert (
        estimate_capture.remote_files(
            estimate_capture.Bucket.from_env(), runner=_Runner("None\n")
        )
        == {}
    )
