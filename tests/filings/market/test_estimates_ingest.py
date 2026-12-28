"""Updating listings against an in-memory store and a provider that answers
from the recorded responses: what is written on a first run, a second run
the same day and the next day, and a failure kept to its listing."""

from __future__ import annotations

import gzip
import json
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path
from typing import Dict, List, Optional

from filings.db.estimates import FAILED, OK, Written
from filings.market.estimates.ingest import gzipped, update_listing, update_listings
from filings.market.estimates.provider import UnknownSymbol
from filings.market.estimates.yahoo import parse
from filings.market.prices.ingest import Listing
from filings.models.estimates import (
    PROVIDER,
    QUOTE_SUMMARY,
    TREND,
    Consensus,
    Payload,
    RowChanges,
    StoredRow,
)

FIXTURES = Path(__file__).parent / "fixtures"
AAPL = Listing(ticker_id=1, company_id=1, ticker="AAPL", exchange="Nasdaq")
TSM = Listing(ticker_id=19, company_id=19, ticker="TSM", exchange="NYSE")
DAY = date(2026, 12, 26)


def _consensus(ticker: str, as_of: date = DAY) -> Consensus:
    body = json.loads(
        (FIXTURES / f"yahoo_estimates_{ticker.lower()}.json").read_bytes()
    )
    return parse(body, ticker, as_of, f"https://example/{ticker}")


class FakeStore:
    """Applies what the ingest writes, as the database store does."""

    def __init__(self) -> None:
        self.rows: Dict[str, List[StoredRow]] = {"snapshots": [], "actuals": []}
        self.payloads: List[Payload] = []
        #: The payload each write names its rows by.
        self.shas: List[Optional[str]] = []
        self.marks: List[dict] = []
        self.next_id = 1

    async def snapshots(self, ticker_id: int, source: str) -> list[StoredRow]:
        return list(self.rows["snapshots"])

    async def actuals(self, ticker_id: int, source: str) -> list[StoredRow]:
        return list(self.rows["actuals"])

    def _apply(self, table: str, changes: RowChanges) -> None:
        rows = {r.id: r for r in self.rows[table]}
        for row_id, day in changes.extended:
            rows[row_id] = replace(rows[row_id], seen_through=day)
        for row_id, values in changes.replaced:
            rows[row_id] = replace(rows[row_id], values=values)
        for new in changes.inserted:
            rows[self.next_id] = StoredRow(
                self.next_id,
                new.origin,
                new.group,
                new.as_of,
                new.seen_through,
                new.values,
            )
            self.next_id += 1
        self.rows[table] = list(rows.values())

    async def store(
        self,
        ticker_id,
        *,
        source,
        symbol,
        snapshots,
        actuals,
        payload,
        next_earnings,
        next_earnings_estimated,
        sha256=None,
    ) -> Written:
        self.shas.append(payload.sha256 if payload else sha256)
        self._apply("snapshots", snapshots)
        self._apply("actuals", actuals)
        if payload is not None:
            self.payloads.append(payload)
        days = [r.as_of for r in self.rows["snapshots"]]
        seen = [r.seen_through for r in self.rows["snapshots"]]
        return Written(
            len(snapshots.inserted),
            len(snapshots.extended),
            len(snapshots.replaced),
            actuals.rows,
            min(days, default=None),
            max(seen, default=None),
        )

    async def mark(self, ticker_id, *, source, symbol, status, error) -> None:
        self.marks.append(dict(ticker_id=ticker_id, status=status, error=error))


class FakeProvider:
    name = "yahoo"

    def __init__(self, answers: Dict[str, object]) -> None:
        self.answers = answers

    def symbol_for(self, ticker: str) -> str:
        return ticker.upper()

    def consensus(self, symbol: str) -> Consensus:
        answer = self.answers[symbol]
        if isinstance(answer, Exception):
            raise answer
        assert isinstance(answer, Consensus)
        return answer


class Blobs:
    def __init__(self) -> None:
        self.data: List[bytes] = []

    def put(self, data: bytes) -> str:
        self.data.append(data)
        return f"sha{len(self.data)}"

    def get(self, sha256: str) -> Optional[bytes]:
        n = int(sha256.removeprefix("sha"))
        return self.data[n - 1] if 0 < n <= len(self.data) else None


async def test_a_first_run_stores_the_estimates_their_trend_and_the_actuals():
    store, blobs = FakeStore(), Blobs()
    outcome = await update_listing(
        store, FakeProvider({"AAPL": _consensus("AAPL")}), AAPL, blobs
    )
    assert outcome.status == OK and outcome.changed
    assert outcome.served == 8
    origins = [r.origin for r in store.rows["snapshots"]]
    assert origins.count(PROVIDER) == 8
    # Sixteen trend points; those equal to the row in effect add nothing.
    assert 0 < origins.count(TREND) <= 16
    assert outcome.inserted == len(origins)
    assert outcome.actuals == 4
    assert outcome.next_earnings == date(2027, 1, 28)
    (payload,) = store.payloads
    assert payload == Payload(QUOTE_SUMMARY, DAY, "https://example/AAPL", "sha1")
    assert gzip.decompress(blobs.data[0]) == _consensus("AAPL").payload


async def test_a_second_run_writes_no_row_and_the_next_day_only_extends():
    store, provider = FakeStore(), FakeProvider({"AAPL": _consensus("AAPL")})
    await update_listing(store, provider, AAPL, Blobs())
    count = len(store.rows["snapshots"])

    again = await update_listing(store, provider, AAPL, Blobs())
    assert (again.inserted, again.extended, again.replaced, again.actuals) == (
        0,
        0,
        0,
        0,
    )
    assert not again.changed

    provider.answers["AAPL"] = _consensus("AAPL", DAY + timedelta(days=1))
    later = await update_listing(store, provider, AAPL, Blobs())
    assert (later.inserted, later.replaced) == (0, 0)
    # The eight estimates and four actuals were seen again. The trend points
    # moved a day, and where their mean is a trend row's, it extends to it.
    provider_rows = [r for r in store.rows["snapshots"] if r.origin == PROVIDER]
    trend_moved = later.extended - len(provider_rows)
    assert len(provider_rows) == 8 and trend_moved > 0
    assert len(store.rows["snapshots"]) == count
    assert {r.seen_through for r in provider_rows + store.rows["actuals"]} == {
        DAY + timedelta(days=1)
    }


async def test_gzipped_payloads_are_the_same_bytes_every_time():
    payload = _consensus("AAPL").payload
    assert gzipped(payload) == gzipped(payload)


async def test_a_failure_is_kept_to_its_listing():
    store = FakeStore()
    provider = FakeProvider(
        {"AAPL": RuntimeError("Yahoo is down"), "TSM": _consensus("TSM")}
    )
    outcomes = await update_listings(store, provider, [AAPL, TSM], Blobs(), jobs=2)
    assert [(o.listing.ticker, o.status) for o in outcomes] == [
        ("AAPL", FAILED),
        ("TSM", OK),
    ]
    assert outcomes[0].message == "RuntimeError: Yahoo is down"
    assert store.marks == [
        dict(ticker_id=1, status=FAILED, error="RuntimeError: Yahoo is down")
    ]


async def test_an_unknown_symbol_is_marked_failed():
    store = FakeStore()
    provider = FakeProvider({"AAPL": UnknownSymbol("AAPL")})
    outcome = await update_listing(store, provider, AAPL)
    assert outcome.status == FAILED
    assert store.marks[0]["error"] == "yahoo has no listing AAPL"


async def test_a_jump_is_stored_and_warned_about():
    store = FakeStore()
    await update_listing(store, FakeProvider({"AAPL": _consensus("AAPL")}), AAPL)
    split = _consensus("AAPL", DAY + timedelta(days=1))
    quartered = replace(
        split,
        estimates=tuple(
            replace(e, mean=e.mean / 4) if e.metric == "eps" else e
            for e in split.estimates
        ),
    )
    outcome = await update_listing(store, FakeProvider({"AAPL": quartered}), AAPL)
    assert outcome.status == OK
    assert outcome.inserted == 4
    assert sum("a split?" in w for w in outcome.warnings) == 4


async def test_no_consensus_is_a_warning_not_a_failure():
    empty = replace(_consensus("AAPL"), estimates=(), trend=())
    outcome = await update_listing(FakeStore(), FakeProvider({"AAPL": empty}), AAPL)
    assert outcome.status == OK
    assert outcome.warnings == ["yahoo serves no consensus for AAPL"]
