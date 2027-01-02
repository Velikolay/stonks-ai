"""The capture's universe (docs/estimates.md, section 18): the reviewed
file's checks, the first build's tiers, and the SEC's listings read."""

from __future__ import annotations

from datetime import date
from typing import Any

from filings.market.estimates import universe
from filings.market.estimates.listings import (
    filer_of,
    parse_submissions,
    parse_tickers,
)
from filings.market.estimates.universe import Candidate, Member

DAY = date(2027, 1, 1)
HEADER = ",".join(universe.COLUMNS)


def _member(symbol: str, cik: int, tier: str = universe.LARGE, **kwargs: Any) -> Member:
    return Member(
        symbol,
        cik,
        symbol,
        "NYSE",
        universe.TEN_K,
        tier,
        kwargs.pop("added_on", DAY),
        **kwargs,
    )


def test_the_file_reads_back_as_written():
    members = [
        _member("AAPL", 320193),
        _member("BRK-B", 1067983, universe.PINNED, note="widely held"),
        _member("OLD", 7, removed_on=date(2027, 3, 1)),
    ]
    text = universe.render(members)
    assert text.splitlines()[0] == HEADER
    # Rows go by tier: the ranked ones first, pins after.
    assert universe.parse(text) == [members[0], members[2], members[1]]
    assert universe.errors(text, {1: "AAPL"}) == []


def test_the_checks_name_every_problem():
    text = "\n".join(
        [
            HEADER,
            "AAPL,320193,Apple,NYSE,10-K,large,2027-01-01,,",
            "AAPL,320193,Apple again,NYSE,10-K,large,2027-01-01,,",
            "KO,21344,Coca-Cola,OTC,8-K,giant,2027-13-01,,",
            "X,1,X,NYSE,10-K,pinned,2027-01-02,2027-01-01,",
        ]
    )
    problems = "\n".join(universe.errors(text, {1: "AAPL", 2: "GOOGL"}))
    assert "CIK 320193 is asked for on row 2 too" in problems
    assert "AAPL repeats row 2" in problems
    assert "exchange 'OTC'" in problems
    assert "filer '8-K'" in problems and "tier 'giant'" in problems
    assert "added_on '2027-13-01' is not a date" in problems
    assert "a pinned row says why in note" in problems
    assert "removed_on 2027-01-01 is before added_on 2027-01-02" in problems
    assert "GOOGL (company-ids.csv) is not asked for" in problems


def test_a_removed_or_excluded_row_may_repeat_a_company():
    text = universe.render(
        [
            _member("FB", 1326801, removed_on=date(2027, 1, 1)),
            _member("META", 1326801),
            _member("META", 1326801, universe.EXCLUDED, note="test"),
        ]
    )
    assert universe.errors(text, {}) == []


def test_a_listing_is_asked_from_its_first_day_to_its_last():
    member = _member("X", 1, added_on=date(2027, 2, 1), removed_on=date(2027, 3, 1))
    assert not member.asked_on(date(2027, 1, 31))
    assert member.asked_on(date(2027, 2, 1)) and member.asked_on(date(2027, 3, 1))
    assert not member.asked_on(date(2027, 3, 2))
    assert not _member("Y", 2, universe.EXCLUDED, note="x").asked_on(DAY)


def test_the_reviewed_file_pins_and_excludes_over_the_live_list():
    live = [_member("AAPL", 1), _member("JUNK", 2)]
    seed = [
        _member("JUNK", 2, universe.EXCLUDED, note="not a company"),
        _member("BRK-B", 3, universe.PINNED, note="held"),
    ]
    assert [m.symbol for m in universe.with_seed(live, seed)] == ["AAPL", "BRK-B"]
    assert universe.same_symbol("BRK.B", "brk-b")


def test_a_company_only_the_reviewed_file_has_keeps_all_its_rows():
    live = [_member("AAPL", 1)]
    seed = [
        _member("FB", 4, added_on=date(2012, 5, 18), removed_on=date(2022, 6, 8)),
        _member("META", 4, added_on=date(2022, 6, 9)),
    ]
    merged = universe.with_seed(live, seed)
    assert [m.symbol for m in merged] == ["AAPL", "FB", "META"]
    assert [m.symbol for m in universe.asked_on(merged, DAY)] == ["AAPL", "META"]


# --- The first build --------------------------------------------------------


def _candidate(
    symbol: str, cik: int, cap: float, dollar_volume: float, **kwargs: Any
) -> Candidate:
    values: dict[str, Any] = dict(
        symbol=symbol,
        cik=cik,
        name=symbol,
        exchange="NYSE",
        filer=universe.TEN_K,
        sic="3571",
        quote_type="EQUITY",
        market_cap=cap,
        price=10.0,
        volume=dollar_volume / 10.0,
        forward_eps=1.0,
    )
    values.update(kwargs)
    return Candidate(**values)


def test_the_build_fills_each_tier_by_dollar_volume():
    candidates = [
        _candidate("BIG1", 1, 50e9, 900e6),
        _candidate("BIG2", 2, 20e9, 800e6),
        _candidate("BIG3", 3, 11e9, 100e6),
        _candidate("MID1", 4, 5e9, 50e6),
        _candidate("SML1", 5, 1e9, 30e6, analysts=5),
        _candidate("SML2", 6, 1e9, 40e6, analysts=2),  # too few analysts
        _candidate("TINY", 7, 100e6, 90e6, analysts=9),  # too small
        _candidate("ADR1", 8, 30e9, 70e6, filer=universe.TWENTY_F),
        _candidate("ADR2", 9, 0.5e9, 70e6, filer=universe.FORTY_F),  # too small
    ]
    sizes = {universe.LARGE: 2, universe.MID: 5, universe.SMALL: 5, universe.FOREIGN: 5}
    chosen = universe.select(candidates, DAY, sizes=sizes)
    tiers = {m.symbol: m.tier for m in chosen.members}
    assert tiers == {
        "BIG1": universe.LARGE,
        "BIG2": universe.LARGE,
        "MID1": universe.MID,
        "SML1": universe.SMALL,
        "ADR1": universe.FOREIGN,
    }
    assert chosen.floors[universe.LARGE] == universe.Floor(10e9, 800e6)
    assert all(m.added_on == DAY for m in chosen.members)


def test_one_listing_a_company_and_no_warrants_funds_or_unfollowed_listings():
    candidates = [
        _candidate("GOOGL", 1652044, 2e12, 5e9),
        _candidate("GOOG", 1652044, 2e12, 6e9),
        _candidate("JPM-PC", 19617, 500e9, 9e9),
        _candidate("SPAC", 11, 3e9, 9e9, sic=universe.BLANK_CHECK_SIC),
        _candidate("SPACW", 12, 3e9, 9e9, quote_type="WARRANT"),
        _candidate("FUND", 13, 30e9, 9e9, quote_type="ETF"),
        _candidate("NOFILER", 14, 30e9, 9e9, filer=None),
        _candidate("PHYS", 15, 10e9, 9e9, filer=universe.FORTY_F, forward_eps=None),
    ]
    chosen = universe.select(candidates, DAY, onboarded=["GOOGL"])
    # The onboarded class, over the more traded one.
    assert [m.symbol for m in chosen.members] == ["GOOGL"]
    assert chosen.missing == ()


def test_an_onboarded_company_no_tier_took_is_kept():
    candidates = [_candidate("BIG", 1, 50e9, 9e9), _candidate("SOFI", 2, 1e9, 1e6)]
    sizes = {universe.LARGE: 1, universe.MID: 0, universe.SMALL: 0, universe.FOREIGN: 0}
    chosen = universe.select(candidates, DAY, onboarded=["SOFI", "GONE"], sizes=sizes)
    sofi = [m for m in chosen.members if m.symbol == "SOFI"]
    assert [(m.tier, m.note) for m in sofi] == [
        (universe.ONBOARDED, "onboarded (company-ids.csv)")
    ]
    assert chosen.missing == ("GONE",)


# --- The SEC's listings -------------------------------------------------------


def test_the_tickers_file_and_a_filer_by_its_annual_report():
    body = {
        "fields": ["cik", "name", "ticker", "exchange"],
        "data": [[320193, "Apple Inc.", "AAPL", "Nasdaq"], [1, "X", "xx", None]],
    }
    (apple, other) = parse_tickers(body)
    assert (apple.cik, apple.ticker, apple.exchange) == (320193, "AAPL", "Nasdaq")
    assert (other.ticker, other.exchange) == ("XX", None)
    assert filer_of(["8-K", "10-Q", "10-K/A", "S-1"]) == (universe.TEN_K, True)
    assert filer_of(["6-K", "20-F"]) == (universe.TWENTY_F, True)
    assert filer_of(["6-K", "40-F"]) == (universe.FORTY_F, True)
    # A new listing has only its registration.
    assert filer_of(["424B4", "F-1/A"]) == (universe.TWENTY_F, False)
    assert filer_of(["8-K"]) == (None, False)


def test_the_older_pages_say_a_bank_files_a_10k():
    body = {
        "cik": "19617",
        "name": "JPMORGAN CHASE & CO",
        "sic": "6021",
        "tickers": ["JPM", "JPM-PC"],
        "exchanges": ["NYSE", "NYSE"],
        "filings": {"recent": {"form": ["424B2"] * 5}},
    }
    assert parse_submissions(body).filer is None
    found = parse_submissions(body, [{"form": ["424B2", "10-K"]}])
    assert (found.cik, found.sic, found.filer) == (19617, "6021", universe.TEN_K)


def test_the_repositorys_universe_passes_its_checks():
    from filings.company_ids import first_tickers

    text = universe.SEED_PATH.read_text(encoding="utf-8")
    assert universe.errors(text, first_tickers()) == []
    asked = universe.asked_on(universe.parse(text), date.today())
    assert len(asked) >= 1000
