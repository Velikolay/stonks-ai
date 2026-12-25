"""Updating listings against an in-memory store and a provider that answers
from a script: what is fetched, what is written, and what is refused."""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from typing import Dict, List, Optional, Sequence

import pytest

from filings.db.prices import SeriesState, Stored, TickerRow
from filings.market.prices.ingest import (
    Listing,
    probe_listings,
    resolve_listings,
    update_listing,
    update_listings,
)
from filings.market.prices.provider import History, UnknownSymbol
from filings.models.prices import DIVIDEND, OVERRIDE, SPLIT, PriceAction, PriceBar

AAPL = Listing(ticker_id=1, company_id=1, ticker="AAPL", exchange="Nasdaq")
NVDA = Listing(ticker_id=8, company_id=8, ticker="NVDA", exchange="Nasdaq")
TODAY = date(2026, 12, 24)


def _bar(day: date, close: str, volume: int = 1000) -> PriceBar:
    price = Decimal(close)
    return PriceBar(day, price, price, price, price, volume)


def _days(start: date, count: int) -> List[date]:
    days, day = [], start
    while len(days) < count:
        if day.weekday() < 5:
            days.append(day)
        day += timedelta(days=1)
    return days


class FakeStore:
    def __init__(self, tickers: Sequence[TickerRow] = ()) -> None:
        self.rows = list(tickers)
        self.series_rows: Dict[int, SeriesState] = {}
        self.bars: Dict[int, Dict[date, PriceBar]] = {}
        self.stored_actions: Dict[int, List[PriceAction]] = {}
        self.stores: List[dict] = []
        self.marks: List[dict] = []

    async def tickers(self) -> list[TickerRow]:
        return self.rows

    async def series(self, ticker_id: int) -> Optional[SeriesState]:
        return self.series_rows.get(ticker_id)

    async def closes(self, ticker_id, start, end):
        return {
            d: b.close
            for d, b in self.bars.get(ticker_id, {}).items()
            if (start is None or d >= start) and d <= end
        }

    async def actions(self, ticker_id: int) -> list[PriceAction]:
        return list(self.stored_actions.get(ticker_id, []))

    async def store(self, ticker_id, *, bars, actions, since, **series) -> Stored:
        self.stores.append(
            dict(ticker_id=ticker_id, bars=bars, actions=actions, since=since, **series)
        )
        stored = self.bars.setdefault(ticker_id, {})
        inserted = sum(b.day not in stored for b in bars)
        updated = sum(b.day in stored and stored[b.day] != b for b in bars)
        stored.update({b.day: b for b in bars})
        kept = [
            a
            for a in self.stored_actions.get(ticker_id, [])
            if since is not None
            and not (a.origin == "provider" and a.ex_date >= since)
            and (a.ex_date, a.kind) not in {(x.ex_date, x.kind) for x in actions}
        ]
        self.stored_actions[ticker_id] = sorted(
            kept + list(actions), key=lambda a: (a.ex_date, a.kind)
        )
        self.series_rows[ticker_id] = SeriesState(
            ticker_id,
            series["source"],
            series["symbol"],
            series["currency"],
            min(stored) if stored else None,
            max(stored) if stored else None,
            series["final_through"],
            datetime(2026, 12, 24, tzinfo=timezone.utc),
            datetime(2026, 12, 24, tzinfo=timezone.utc),
            "ok",
            None,
        )
        return Stored(inserted, updated, len(actions), min(stored), max(stored))

    async def mark(self, ticker_id, *, source, symbol, status, error) -> None:
        self.marks.append(dict(ticker_id=ticker_id, status=status, error=error))


class FakeProvider:
    name = "fake"

    def __init__(self, answers: Dict[str, object]) -> None:
        self.answers = answers
        self.calls: List[tuple] = []

    def symbol_for(self, ticker: str) -> str:
        return ticker.upper()

    def history(self, symbol, start, end, unlisted=()):
        self.calls.append((symbol, start, end, tuple(unlisted)))
        answer = self.answers[symbol]
        if isinstance(answer, Exception):
            raise answer
        assert isinstance(answer, History)
        bars = tuple(
            b for b in answer.bars if (start is None or b.day >= start) and b.day <= end
        )
        return replace(answer, bars=bars)


SPLIT_2020 = PriceAction(
    date(2020, 8, 31), SPLIT, new_shares=Decimal(4), old_shares=Decimal(1)
)
DIVIDEND_2020 = PriceAction(date(2020, 8, 7), DIVIDEND, amount=Decimal("0.82"))


def _history(
    days: Sequence[date],
    closes: Optional[Sequence[str]] = None,
    final: Optional[date] = None,
    actions: Sequence[PriceAction] = (),
    currency: str = "USD",
) -> History:
    closes = closes or [f"{100 + i}.00" for i in range(len(days))]
    return History(
        symbol="AAPL",
        currency=currency,
        bars=tuple(_bar(d, c) for d, c in zip(days, closes)),
        actions=tuple(actions),
        final_through=final if final is not None else days[-1],
    )


async def test_a_listing_never_stored_is_fetched_whole():
    days = _days(date(2026, 12, 1), 10)
    store = FakeStore()
    provider = FakeProvider({"AAPL": _history(days, actions=[DIVIDEND_2020])})

    outcome = await update_listing(store, provider, AAPL, today=TODAY)

    assert provider.calls == [("AAPL", None, TODAY, ())]
    assert (outcome.status, outcome.full, outcome.inserted) == ("ok", True, 10)
    assert store.stores[0]["since"] is None
    assert store.stores[0]["actions"] == [DIVIDEND_2020]
    assert (outcome.first, outcome.last) == (days[0], days[-1])


async def test_an_update_starts_ten_days_before_the_last_bar_and_writes_only_news():
    days = _days(date(2026, 12, 1), 16)
    store = FakeStore()
    provider = FakeProvider({"AAPL": _history(days[:12])})
    await update_listing(store, provider, AAPL, today=TODAY)

    provider.answers["AAPL"] = _history(days)
    outcome = await update_listing(store, provider, AAPL, today=TODAY)

    start = days[11] - timedelta(days=10)
    assert provider.calls[-1][1] == start
    assert store.stores[-1]["since"] == start
    assert (outcome.full, outcome.inserted, outcome.updated) == (False, 4, 0)

    again = await update_listing(store, provider, AAPL, today=TODAY)
    assert (again.inserted, again.updated) == (0, 0)


async def test_a_bar_after_the_final_day_waits_for_the_next_run():
    days = _days(date(2026, 12, 1), 5)
    store = FakeStore()
    provider = FakeProvider({"AAPL": _history(days, final=days[3])})

    outcome = await update_listing(store, provider, AAPL, today=TODAY)

    assert [b.day for b in store.stores[0]["bars"]] == days[:4]
    assert outcome.final_through == days[3]


async def test_a_stored_close_that_moves_is_a_conflict_until_forced():
    days = _days(date(2026, 12, 1), 5)
    store = FakeStore()
    provider = FakeProvider({"AAPL": _history(days)})
    await update_listing(store, provider, AAPL, today=TODAY)

    moved = ["100.00", "101.00", "102.80", "103.00", "104.00"]  # 102 -> 102.80
    provider.answers["AAPL"] = _history(days, moved)
    outcome = await update_listing(store, provider, AAPL, today=TODAY)

    assert outcome.status == "conflict"
    assert "1 stored closes would move" in outcome.message
    assert len(store.stores) == 1
    assert store.marks == [dict(ticker_id=1, status="conflict", error=outcome.message)]

    forced = await update_listing(store, provider, AAPL, force=True, today=TODAY)
    assert (forced.status, forced.updated) == ("ok", 1)
    assert store.bars[1][days[2]].close == Decimal("102.80")


async def test_a_fetch_with_no_final_bar_over_stored_days_writes_nothing():
    days = _days(date(2020, 8, 3), 25)
    store = FakeStore()
    provider = FakeProvider(
        {"AAPL": _history(days, actions=[DIVIDEND_2020, SPLIT_2020])}
    )
    await update_listing(store, provider, AAPL, today=TODAY)

    provider.answers["AAPL"] = History("AAPL", "USD", (), (), None)
    for full in (True, False):
        outcome = await update_listing(store, provider, AAPL, full=full, today=TODAY)

        assert outcome.status == "failed"
        assert "no final bar" in outcome.message
        assert len(store.stores) == 1
        assert store.stored_actions[1] == [DIVIDEND_2020, SPLIT_2020]
    assert [m["status"] for m in store.marks] == ["failed", "failed"]


async def test_a_close_within_the_guard_is_a_correction_and_is_stored():
    days = _days(date(2026, 12, 1), 3)
    store = FakeStore()
    provider = FakeProvider({"AAPL": _history(days)})
    await update_listing(store, provider, AAPL, today=TODAY)

    provider.answers["AAPL"] = _history(days, ["100.00", "101.30", "102.00"])
    outcome = await update_listing(store, provider, AAPL, today=TODAY)
    assert (outcome.status, outcome.updated) == ("ok", 1)


CONSOLIDATION = PriceAction(
    date(2012, 11, 29),
    SPLIT,
    new_shares=Decimal(77),
    old_shares=Decimal(100),
    origin=OVERRIDE,
)


async def test_a_new_split_row_fetches_the_history_again_and_moves_its_prices():
    days = _days(date(2012, 11, 26), 5)
    store = FakeStore()
    provider = FakeProvider({"AAPL": _history(days)})
    await update_listing(store, provider, AAPL, today=TODAY)

    provider.answers["AAPL"] = _history(
        days, ["77.00", "78.00", "80.00", "81.00", "82.00"]
    )
    outcome = await update_listing(store, provider, AAPL, [CONSOLIDATION], today=TODAY)

    assert outcome.full and outcome.status == "ok"
    assert provider.calls[-1] == ("AAPL", None, TODAY, (CONSOLIDATION,))
    assert store.stored_actions[1] == [CONSOLIDATION]
    assert "price-splits.csv changed" in outcome.warnings[0]

    # The next run finds the row stored and fetches the recent days only.
    again = await update_listing(store, provider, AAPL, [CONSOLIDATION], today=TODAY)
    assert not again.full
    assert store.stored_actions[1] == [CONSOLIDATION]


async def test_a_split_row_the_provider_lists_itself_is_dropped_with_a_warning():
    days = _days(date(2020, 8, 27), 4)
    listed = replace(CONSOLIDATION, ex_date=date(2020, 8, 31), origin="provider")
    row = replace(CONSOLIDATION, ex_date=date(2020, 8, 31))
    store = FakeStore()
    provider = FakeProvider({"AAPL": _history(days, actions=[listed])})

    outcome = await update_listing(store, provider, AAPL, [row], today=TODAY)

    assert store.stored_actions[1] == [listed]
    assert any("delete the row" in w for w in outcome.warnings)
    again = await update_listing(store, provider, AAPL, [row], today=TODAY)
    assert not again.full


async def test_another_provider_or_symbol_fetches_the_history_again():
    days = _days(date(2026, 12, 1), 3)
    store = FakeStore()
    provider = FakeProvider({"AAPL": _history(days)})
    await update_listing(store, provider, AAPL, today=TODAY)

    provider.name = "other"
    outcome = await update_listing(store, provider, AAPL, today=TODAY)
    assert outcome.full and provider.calls[-1][1] is None


async def test_bars_with_the_low_above_the_close_are_left_out():
    days = _days(date(2026, 12, 1), 2)
    broken = PriceBar(
        days[1], Decimal(10), Decimal(11), Decimal("10.5"), Decimal(10), 1
    )
    history = replace(_history(days), bars=(_bar(days[0], "10"), broken))
    store = FakeStore()
    outcome = await update_listing(
        store, FakeProvider({"AAPL": history}), AAPL, today=TODAY
    )
    assert [b.day for b in store.stores[0]["bars"]] == days[:1]
    assert "1 bars left out" in outcome.warnings[0]


async def test_closes_off_the_cent_suggest_a_missing_split():
    days = _days(date(2026, 12, 1), 3)
    history = _history(days, ["76.948052", "77.00", "77.005"])
    store = FakeStore()
    outcome = await update_listing(
        store, FakeProvider({"AAPL": history}), AAPL, today=TODAY
    )
    assert any(w.startswith("1 closes off the cent") for w in outcome.warnings)


async def test_a_failing_listing_is_marked_and_the_others_are_stored():
    days = _days(date(2026, 12, 1), 3)
    store = FakeStore()
    provider = FakeProvider({"AAPL": UnknownSymbol("AAPL"), "NVDA": _history(days)})

    outcomes = await update_listings(
        store, provider, [AAPL, NVDA], today=TODAY, unlisted={}
    )

    assert [o.status for o in outcomes] == ["failed", "ok"]
    assert outcomes[0].message.startswith("UnknownSymbol")
    assert store.marks[0]["ticker_id"] == 1 and store.marks[0]["status"] == "failed"
    assert set(store.bars) == {8}


async def test_listings_are_the_priced_tickers_core_tickers_holds():
    store = FakeStore(
        [
            TickerRow(1, 1, "AAPL", "Nasdaq"),
            TickerRow(3, 2, "GOOGL", "Nasdaq"),
            TickerRow(4, 2, "GOOG", "Nasdaq"),
        ]
    )
    priced = {1: ["AAPL"], 2: ["GOOGL"], 3: ["AMZN"]}

    listings, problems = await resolve_listings(store, priced=priced)
    assert [x.ticker for x in listings] == ["AAPL", "GOOGL"]
    assert problems == []

    listings, problems = await resolve_listings(
        store, tickers=["googl", "GOOG", "AMZN"], priced=priced
    )
    assert [x.ticker_id for x in listings] == [3]
    assert problems == [
        "GOOG is not priced: price-listings.csv can add it",
        "AMZN is priced but not in core.tickers",
    ]

    listings, _ = await resolve_listings(store, companies=[2], priced=priced)
    assert [x.ticker for x in listings] == ["GOOGL"]


async def test_the_status_reports_every_priced_ticker_core_tickers_lacks():
    store = FakeStore([TickerRow(1, 1, "AAPL", "Nasdaq")])
    priced = {1: ["AAPL"], 3: ["AMZN"], 7: ["NFLX"]}

    listings, problems = await resolve_listings(
        store, priced=priced, report_unstored=True
    )
    assert [x.ticker for x in listings] == ["AAPL"]
    assert problems == [
        "AMZN is priced but not in core.tickers",
        "NFLX is priced but not in core.tickers",
    ]

    _, problems = await resolve_listings(
        store, tickers=["AMZN"], priced=priced, report_unstored=True
    )
    assert problems == ["AMZN is priced but not in core.tickers"]


@pytest.mark.parametrize("currency", ["EUR", None])
async def test_the_cent_check_is_for_dollars_only(currency):
    days = _days(date(2026, 12, 1), 1)
    history = _history(days, ["1.0001"], currency=currency)  # type: ignore[arg-type]
    store = FakeStore()
    outcome = await update_listing(
        store, FakeProvider({"AAPL": history}), AAPL, today=TODAY
    )
    assert outcome.warnings == []


def _adjusted(history: History, ex_date: date, step: float) -> History:
    """``history`` with adjusted closes that put ``step`` at ``ex_date``."""
    adjusted = {
        b.day: float(b.close) * (step if b.day < ex_date else 1.0) for b in history.bars
    }
    return replace(history, adjusted_closes=adjusted)


async def test_a_whole_history_checks_its_factors_against_the_providers():
    days = _days(date(2026, 12, 1), 6)
    dividend = PriceAction(days[3], DIVIDEND, amount=Decimal("1.02"))
    history = _history(days, actions=[dividend])
    # The close before the ex-date is 102.00: the dividend is 1% of it.
    agreeing = FakeProvider({"AAPL": _adjusted(history, days[3], 0.99)})
    outcome = await update_listing(FakeStore(), agreeing, AAPL, today=TODAY)
    assert not [w for w in outcome.warnings if "adjusted" in w]

    disagreeing = FakeProvider({"AAPL": _adjusted(history, days[3], 0.95)})
    outcome = await update_listing(FakeStore(), disagreeing, AAPL, today=TODAY)
    (warning,) = [w for w in outcome.warnings if "adjusted" in w]
    assert "1 ex-dates" in warning and str(days[3]) in warning
    assert outcome.status == "ok"


async def test_only_a_store_that_wrote_something_has_changed():
    days = _days(date(2026, 12, 1), 6)
    store = FakeStore()
    provider = FakeProvider({"AAPL": _history(days)})
    first = await update_listing(store, provider, AAPL, today=TODAY)
    again = await update_listing(store, provider, AAPL, today=TODAY)
    assert (first.changed, again.changed) == (True, False)


# --probe: one listing per exchange first, the rest only for a new final day.

MSFT = Listing(ticker_id=4, company_id=4, ticker="MSFT", exchange="Nasdaq")
META = Listing(ticker_id=9, company_id=9, ticker="META", exchange="Nasdaq")
GOOGL = Listing(ticker_id=2, company_id=2, ticker="GOOGL", exchange="Nasdaq")
WMT = Listing(ticker_id=15, company_id=15, ticker="WMT", exchange="NYSE")
V = Listing(ticker_id=11, company_id=11, ticker="V", exchange="NYSE")
#: Eighteen weekdays from December 1 to Thursday, December 24.
PROBE_DAYS = _days(date(2026, 12, 1), 18)
STORED_FINAL = date(2026, 12, 23)


def _stored(
    store: FakeStore,
    listing: Listing,
    final=STORED_FINAL,
    status="ok",
    hour=22,
    source="fake",
):
    """``listing`` as a run on ``final`` left it, asked at ``hour``."""
    at = datetime(2026, 12, 23, hour, tzinfo=timezone.utc)
    store.series_rows[listing.ticker_id] = SeriesState(
        listing.ticker_id,
        source,
        listing.ticker,
        "USD",
        PROBE_DAYS[0],
        final,
        final,
        at,
        at,
        status,
        None if status == "ok" else "boom",
    )


def _provider(final: date, *listings: Listing) -> FakeProvider:
    return FakeProvider({x.ticker: _history(PROBE_DAYS, final=final) for x in listings})


def _asked(provider: FakeProvider) -> List[str]:
    return sorted(call[0] for call in provider.calls)


async def test_a_probe_with_no_new_final_day_asks_one_listing_per_exchange():
    store = FakeStore()
    for listing in (AAPL, NVDA, GOOGL, WMT, V):
        _stored(store, listing)
    provider = _provider(STORED_FINAL, AAPL, NVDA, GOOGL, WMT, V)

    outcomes, probes = await probe_listings(
        store, provider, [AAPL, GOOGL, NVDA, V, WMT], today=TODAY, unlisted={}
    )

    assert _asked(provider) == ["AAPL", "V"]
    assert [o.listing.ticker for o in outcomes] == ["AAPL", "V"]
    assert [(p.exchange, p.listing.ticker, p.news) for p in probes] == [
        ("Nasdaq", "AAPL", False),
        ("NYSE", "V", False),
    ]
    assert [x.ticker for x in probes[0].waiting] == ["GOOGL", "NVDA"]
    assert all(o.status == "ok" for o in outcomes)


async def test_a_new_final_day_updates_every_listing_of_its_exchange_only():
    store = FakeStore()
    for listing in (AAPL, NVDA, WMT, V):
        _stored(store, listing)
    friday = PROBE_DAYS[-1]
    provider = FakeProvider(
        {
            "AAPL": _history(PROBE_DAYS, final=friday),
            "NVDA": _history(PROBE_DAYS, final=friday),
            "WMT": _history(PROBE_DAYS, final=STORED_FINAL),
            "V": _history(PROBE_DAYS, final=STORED_FINAL),
        }
    )

    outcomes, probes = await probe_listings(
        store, provider, [AAPL, NVDA, WMT, V], today=TODAY, unlisted={}
    )

    assert _asked(provider) == ["AAPL", "NVDA", "WMT"]
    assert [o.listing.ticker for o in outcomes] == ["AAPL", "NVDA", "WMT"]
    assert [p.news for p in probes] == [True, False]
    assert probes[0].found == friday and probes[0].stored == STORED_FINAL
    assert [o.last for o in outcomes[:2]] == [friday, friday]


async def test_a_listing_behind_failed_or_never_fetched_is_asked_anyway():
    store = FakeStore()
    _stored(store, AAPL)
    _stored(store, NVDA)
    _stored(store, MSFT, final=date(2026, 12, 18))
    _stored(store, META, status="failed")
    provider = _provider(STORED_FINAL, AAPL, NVDA, MSFT, META, GOOGL)

    outcomes, probes = await probe_listings(
        store, provider, [AAPL, GOOGL, MSFT, NVDA, META], today=TODAY, unlisted={}
    )

    assert _asked(provider) == ["AAPL", "GOOGL", "META", "MSFT"]
    assert [o.listing.ticker for o in outcomes] == ["AAPL", "GOOGL", "MSFT", "META"]
    assert [x.ticker for x in probes[0].waiting] == ["NVDA"]
    assert not probes[0].news


async def test_a_failed_probe_asks_the_rest_of_its_exchange():
    store = FakeStore()
    for listing in (AAPL, NVDA):
        _stored(store, listing)
    provider = _provider(STORED_FINAL, NVDA)
    provider.answers["AAPL"] = UnknownSymbol("AAPL: no result")

    outcomes, probes = await probe_listings(
        store, provider, [AAPL, NVDA], today=TODAY, unlisted={}
    )

    assert _asked(provider) == ["AAPL", "NVDA"]
    assert [o.status for o in outcomes] == ["failed", "ok"]
    assert probes[0].found is None and probes[0].news


async def test_an_exchange_with_nothing_stored_is_updated_whole():
    store = FakeStore()
    provider = _provider(STORED_FINAL, WMT, V)

    outcomes, probes = await probe_listings(
        store, provider, [WMT, V], today=TODAY, unlisted={}
    )

    assert probes == []
    assert [(o.listing.ticker, o.full) for o in outcomes] == [
        ("WMT", True),
        ("V", True),
    ]


async def test_a_probe_that_lags_its_exchange_holds_it_back_one_run_only():
    store = FakeStore()
    _stored(store, AAPL, hour=21)
    _stored(store, GOOGL, hour=22)
    _stored(store, NVDA, hour=23)
    friday = PROBE_DAYS[-1]
    provider = FakeProvider(
        {
            # Halted: no final day after the one stored.
            "AAPL": _history(PROBE_DAYS, final=STORED_FINAL),
            "GOOGL": _history(PROBE_DAYS, final=friday),
            "NVDA": _history(PROBE_DAYS, final=friday),
        }
    )

    _, probes = await probe_listings(
        store, provider, [AAPL, GOOGL, NVDA], today=TODAY, unlisted={}
    )
    assert _asked(provider) == ["AAPL"]
    assert (probes[0].listing.ticker, probes[0].news) == ("AAPL", False)

    # AAPL was asked last now, so the next run asks the one asked longest ago.
    provider.calls.clear()
    outcomes, probes = await probe_listings(
        store, provider, [AAPL, GOOGL, NVDA], today=TODAY, unlisted={}
    )
    assert (probes[0].listing.ticker, probes[0].news) == ("GOOGL", True)
    assert _asked(provider) == ["AAPL", "GOOGL", "NVDA"]
    assert [o.last for o in outcomes] == [STORED_FINAL, friday, friday]


async def test_a_listing_whose_history_is_fetched_again_is_asked_anyway():
    store = FakeStore()
    _stored(store, AAPL)
    _stored(store, MSFT, source="other provider")
    _stored(store, NVDA)
    provider = _provider(STORED_FINAL, AAPL, MSFT, NVDA)

    outcomes, probes = await probe_listings(
        store,
        provider,
        [AAPL, MSFT, NVDA],
        today=TODAY,
        unlisted={(8, "NVDA"): [CONSOLIDATION]},
    )

    assert _asked(provider) == ["AAPL", "MSFT", "NVDA"]
    assert [(o.listing.ticker, o.full) for o in outcomes] == [
        ("AAPL", False),
        ("MSFT", True),
        ("NVDA", True),
    ]
    assert (probes[0].listing.ticker, probes[0].waiting) == ("AAPL", ())
    assert store.stored_actions[8] == [CONSOLIDATION]
