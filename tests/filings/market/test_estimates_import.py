"""The capture's files into the raw tables (docs/estimates.md, section
18.7): an import of captured days gives the rows the live ingest would
have written on those days, days before the live ingest began are dated
beside its rows, a second import and a dry run write nothing, the record
adds rows only where it changed, and a company's lines are found by its
CIKs under each symbol it had."""

from __future__ import annotations

import copy
import gzip
import json
from contextlib import asynccontextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, List, Optional

import pytest

from filings.db.estimates import OK, Written
from filings.market.estimates import capture, capture_import
from filings.market.estimates.ingest import update_listing
from filings.market.estimates.snapshots import merge_whole
from filings.market.estimates.universe import LARGE, Member
from filings.market.estimates.yahoo import NAME, canonical, parse
from filings.market.prices.ingest import Listing
from filings.models.estimates import (
    HISTORY,
    HISTORY_PAYLOAD,
    PROVIDER,
    QUOTE_SUMMARY,
    StoredRow,
)

from .test_estimates_ingest import Blobs, FakeProvider, FakeStore

FIXTURES = Path(__file__).parent / "fixtures"
CIKS = {"AAPL": 320193, "TSM": 1046179, "COST": 909832}
START = date(2026, 12, 20)


class ImportStore(FakeStore):
    """The ingest's fake store, with the record, the days of stored
    payloads, the write lock and what each write was."""

    def __init__(self) -> None:
        super().__init__()
        self.rows["reports"] = []
        self.writes: List[dict] = []

    async def reports(self, ticker_id: int, source: str) -> list[StoredRow]:
        return list(self.rows["reports"])

    async def payload_days(self, ticker_id: int, source: str, kind: str) -> set[date]:
        return {p.observed_on for p in self.payloads if p.kind == kind}

    @asynccontextmanager
    async def write_lock(self):
        yield True

    async def store(self, ticker_id, *, reports=None, live=True, **kwargs) -> Written:
        self.writes.append(dict(live=live, next_earnings=kwargs["next_earnings"]))
        written = await super().store(ticker_id, **kwargs)
        if reports is not None:
            self._apply("reports", reports)
        return written


def _listing(ticker: str) -> Listing:
    return Listing(ticker_id=1, company_id=1, ticker=ticker, exchange="NYSE")


def _body(ticker: str, bump: float = 0.0) -> Any:
    """The recorded response, its first period's EPS mean moved by ``bump``."""
    body = json.loads(
        (FIXTURES / f"yahoo_estimates_{ticker.lower()}.json").read_bytes()
    )
    if bump:
        body = copy.deepcopy(body)
        trend = body["quoteSummary"]["result"][0]["earningsTrend"]["trend"]
        trend[0]["earningsEstimate"]["avg"]["raw"] += bump
    return body


def _line(
    symbol: str,
    day: date,
    body: Any,
    *,
    kind: str = QUOTE_SUMMARY,
    cik: Optional[int] = None,
    minute: int = 0,
) -> capture.Line:
    return capture.Line(
        symbol=symbol,
        as_of=day,
        fetched_at=datetime(
            day.year, day.month, day.day, 2, minute, tzinfo=timezone.utc
        ),
        kind=kind,
        status=capture.OK,
        url=f"https://example/{symbol}",
        cik=cik if cik is not None else CIKS.get(symbol),
        body=canonical(body),
    )


#: Seven days, the fourth missed, with the mean moving on the third and
#: the sixth.
DAYS = {
    START: 0.0,
    START + timedelta(days=1): 0.0,
    START + timedelta(days=2): 0.05,
    START + timedelta(days=4): 0.05,
    START + timedelta(days=5): 0.11,
    START + timedelta(days=6): 0.11,
}


def _rows(store: FakeStore, table: str) -> list[tuple]:
    return sorted(
        (r.origin, str(r.group), r.as_of, r.seen_through, r.values)
        for r in store.rows[table]
    )


@pytest.mark.parametrize("ticker", ["AAPL", "TSM", "COST"])
async def test_an_import_stores_the_rows_the_live_ingest_would_have(ticker):
    live, live_blobs = FakeStore(), Blobs()
    for day, bump in DAYS.items():
        consensus = parse(_body(ticker, bump), ticker, day, f"https://example/{ticker}")
        await update_listing(
            live, FakeProvider({ticker: consensus}), _listing(ticker), live_blobs
        )

    imported, blobs = ImportStore(), Blobs()
    lines = {day: _line(ticker, day, _body(ticker, bump)) for day, bump in DAYS.items()}
    outcome = await capture_import.import_listing(
        imported, _listing(ticker), lines, payloads=blobs
    )
    assert outcome.status == OK and outcome.changed
    assert (outcome.days, outcome.skipped) == (len(DAYS), 0)
    assert (outcome.first, outcome.last) == (min(DAYS), max(DAYS))
    for table in ("snapshots", "actuals"):
        assert _rows(imported, table) == _rows(live, table)
    assert imported.payloads == live.payloads
    assert [gzip.decompress(b) for b in blobs.data] == [
        gzip.decompress(b) for b in live_blobs.data
    ]
    # The newest day alone is a live observation, with the next earnings.
    assert [w["live"] for w in imported.writes] == [False] * (len(DAYS) - 1) + [True]
    assert imported.writes[-1]["next_earnings"] is not None


async def test_days_before_the_first_live_day_are_dated_beside_its_rows():
    store, first_live = ImportStore(), START + timedelta(days=5)
    for day in (first_live, first_live + timedelta(days=1)):
        consensus = parse(_body("AAPL"), "AAPL", day, "https://example/AAPL")
        await update_listing(
            store, FakeProvider({"AAPL": consensus}), _listing("AAPL"), Blobs()
        )
    before = {r.id: r for r in store.rows["snapshots"]}
    lines = {
        START: _line("AAPL", START, _body("AAPL", 0.2)),
        START
        + timedelta(days=1): _line(
            "AAPL", START + timedelta(days=1), _body("AAPL", 0.2)
        ),
        START
        + timedelta(days=2): _line("AAPL", START + timedelta(days=2), _body("AAPL")),
        # A day the live ingest saw is not read again.
        first_live: _line("AAPL", first_live, _body("AAPL", 9.0)),
    }
    outcome = await capture_import.import_listing(
        store, _listing("AAPL"), lines, payloads=Blobs()
    )
    assert (outcome.days, outcome.skipped) == (4, 1)
    assert outcome.replaced == 0
    # No stored row changed.
    after = {r.id: r for r in store.rows["snapshots"]}
    assert all(after[i] == row for i, row in before.items())
    # The moved period has a row from the first day through the second,
    # then the live values from the third; the others one row from the first.
    first_period = ("eps", "quarter", date(2026, 12, 31))
    rows = sorted(
        (r.as_of, r.seen_through, r.values[0])
        for r in store.rows["snapshots"]
        if r.group == first_period and r.origin == PROVIDER
    )
    assert [(a, s) for a, s, _ in rows] == [
        (START, START + timedelta(days=1)),
        (START + timedelta(days=2), START + timedelta(days=2)),
        (first_live, first_live + timedelta(days=1)),
    ]
    assert float(rows[0][2] - rows[1][2]) == pytest.approx(0.2)
    assert all(not w["live"] for w in store.writes[2:])


async def test_a_second_import_and_a_dry_run_write_nothing():
    lines = {day: _line("AAPL", day, _body("AAPL", bump)) for day, bump in DAYS.items()}
    dry, blobs = ImportStore(), Blobs()
    counted = await capture_import.import_listing(
        dry, _listing("AAPL"), lines, payloads=blobs, dry_run=True
    )
    assert dry.writes == [] and blobs.data == [] and dry.rows["snapshots"] == []

    store = ImportStore()
    done = await capture_import.import_listing(
        store, _listing("AAPL"), lines, payloads=Blobs()
    )
    assert (counted.inserted, counted.extended, counted.replaced, counted.actuals) == (
        done.inserted,
        done.extended,
        done.replaced,
        done.actuals,
    )
    writes = len(store.writes)
    again = await capture_import.import_listing(
        store, _listing("AAPL"), lines, payloads=Blobs()
    )
    assert (again.skipped, again.inserted, again.changed) == (len(DAYS), 0, False)
    assert len(store.writes) == writes


async def test_the_record_read_each_month_adds_rows_only_where_it_changed():
    page = json.loads((FIXTURES / "yahoo_record_aapl.json").read_text())
    changed = copy.deepcopy(page)
    document = changed["finance"]["result"][0]["documents"][0]
    columns = [c["id"] for c in document["columns"]]
    actual, estimated = columns.index("epsactual"), columns.index("dateisestimate")
    row = next(
        r for r in document["rows"] if r[actual] is not None and r[estimated] is False
    )
    row[actual] = 9.99
    days = [START, START + timedelta(days=30), START + timedelta(days=60)]
    records = {
        days[0]: _line("AAPL", days[0], {"pages": [page]}, kind=capture.RECORD),
        days[1]: _line("AAPL", days[1], {"pages": [page]}, kind=capture.RECORD),
        days[2]: _line("AAPL", days[2], {"pages": [changed]}, kind=capture.RECORD),
    }
    store = ImportStore()
    outcome = await capture_import.import_listing(
        store, _listing("AAPL"), {}, records, payloads=Blobs()
    )
    reports = store.rows["reports"]
    quarters = len({r.group for r in reports})
    assert quarters >= 5 and outcome.records == 3
    # One row a quarter, seen through the second reading, and one more where
    # the third reading changed a figure.
    assert len(reports) == quarters + 1 == outcome.reports
    assert {r.origin for r in reports} == {HISTORY}
    assert sorted({r.seen_through for r in reports})[-2:] == [days[1], days[2]]
    assert [p.kind for p in store.payloads] == [HISTORY_PAYLOAD] * 3


def test_a_whole_view_extends_however_long_since_and_leaves_later_rows():
    row = StoredRow(1, HISTORY, ("eps", date(2026, 1, 29)), START, START, (1, 2))
    later = StoredRow(
        2,
        HISTORY,
        ("eps", date(2026, 4, 30)),
        START + timedelta(days=90),
        START + timedelta(days=90),
        (3, 4),
    )
    changes = merge_whole(
        [row, later],
        [
            (row.group, (1, 2)),
            (later.group, (5, 6)),
            (("eps", date(2026, 7, 30)), (7, 8)),
        ],
        START + timedelta(days=60),
        HISTORY,
    )
    assert changes.extended == [(1, START + timedelta(days=60))]
    assert changes.replaced == []
    assert [r.group for r in changes.inserted] == [("eps", date(2026, 7, 30))]


def test_a_company_is_found_by_its_ciks_under_each_symbol_it_had(tmp_path):
    meta = 1326801
    rows = [
        Member(
            "FB",
            meta,
            "Meta",
            "Nasdaq",
            "10-K",
            LARGE,
            date(2027, 1, 1),
            removed_on=date(2027, 1, 2),
        ),
        Member("META", meta, "Meta", "Nasdaq", "10-K", LARGE, date(2027, 1, 3)),
        Member("AAPL", 320193, "Apple", "Nasdaq", "10-K", LARGE, date(2027, 1, 1)),
    ]
    assert capture_import.symbols_of(rows, {meta}) == {"FB", "META"}
    body = _body("AAPL")
    found = [
        # META was another issuer's symbol before the company took it.
        _line("META", date(2027, 1, 1), body, cik=999),
        _line("FB", date(2027, 1, 1), body, cik=meta),
        _line("FB", date(2027, 1, 2), body, cik=meta),
        _line("META", date(2027, 1, 3), body, cik=meta),
        _line("META", date(2027, 1, 3), body, cik=meta, minute=30),
        _line("AAPL", date(2027, 1, 3), body),
    ]
    for n, line in enumerate(found):
        writer = capture.PartWriter(
            tmp_path, NAME, QUOTE_SUMMARY, f"20270101T02{n:02d}00Z", "host"
        )
        writer.add(line)
        writer.seal()
    lines = capture_import.captured(tmp_path, QUOTE_SUMMARY, {"FB", "META"})
    days = capture_import.of_company(lines, {meta})
    assert [(d, x.symbol, x.fetched_at.minute) for d, x in sorted(days.items())] == [
        (date(2027, 1, 1), "FB", 0),
        (date(2027, 1, 2), "FB", 0),
        (date(2027, 1, 3), "META", 30),
    ]


def test_a_part_that_names_none_of_the_symbols_is_not_opened(tmp_path, monkeypatch):
    writer = capture.PartWriter(
        tmp_path, NAME, QUOTE_SUMMARY, "20270101T020000Z", "host"
    )
    writer.add(_line("AAPL", date(2027, 1, 1), _body("AAPL")))
    writer.seal()
    opened: List[Any] = []
    monkeypatch.setattr(
        capture, "lines", lambda part, symbols=None: opened.append(part) or iter(())
    )
    assert capture_import.captured(tmp_path, QUOTE_SUMMARY, {"MSFT"}) == {}
    assert opened == []


def test_a_listing_with_no_symbol_reads_nothing(tmp_path):
    assert capture_import.captured(tmp_path, QUOTE_SUMMARY, set()) == {}
