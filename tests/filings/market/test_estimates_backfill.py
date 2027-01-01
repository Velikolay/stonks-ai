"""A listing's backfill against an in-memory store (docs/estimates.md,
section 10): the provider's quarterly record, then the archive's copies of
its page, a week at a time, only before the first live day, and a week
read once never asked again."""

from __future__ import annotations

import json
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Dict, List, Optional

import pytest

from filings.db.estimates import Written
from filings.market.estimates import yahoo_archive
from filings.market.estimates.ingest import (
    Backfill,
    backfill_archive,
    backfill_record,
    reread_archive,
)
from filings.market.estimates.provider import ProviderError
from filings.market.estimates.symbols import FormerSymbol
from filings.market.estimates.yahoo import parse_record
from filings.models.estimates import (
    ARCHIVE,
    ARCHIVE_PAYLOAD,
    ARCHIVE_TREND,
    ARCHIVE_UNREAD,
    EPS,
    HISTORY,
    HISTORY_PAYLOAD,
    PROVIDER,
    YEAR,
    Capture,
    RowChanges,
    StoredRow,
)

from .test_estimates_ingest import AAPL, Blobs, FakeStore

FIXTURES = Path(__file__).parent / "fixtures"
FIRST_LIVE = date(2026, 12, 26)


class BackfillStore(FakeStore):
    """The ingest's fake store, with the quarterly record, the days of
    stored payloads and the write lock."""

    def __init__(self) -> None:
        super().__init__()
        self.rows["reports"] = []
        self.locked: List[str] = []

    async def reports(self, ticker_id: int, source: str) -> list[StoredRow]:
        return list(self.rows["reports"])

    async def payload_days(self, ticker_id: int, source: str, kind: str) -> list[date]:
        return [p.observed_on for p in self.payloads if p.kind == kind]

    async def payloads_of(self, ticker_id: int, source: str, kind: str):
        found = [p for p in self.payloads if p.kind == kind]
        return sorted(found, key=lambda p: p.observed_on)

    @asynccontextmanager
    async def write_lock(self):
        self.locked.append("held")
        yield True

    async def store(self, ticker_id, *, reports=None, live=True, **kwargs) -> Written:
        assert not live
        written = await super().store(ticker_id, **kwargs)
        if reports is not None:
            self._apply("reports", reports)
            written = replace(
                written, reports=len(reports.inserted) + len(reports.replaced)
            )
        return written


def _live_year(end: date) -> StoredRow:
    return StoredRow(
        900,
        PROVIDER,
        (EPS, YEAR, end),
        FIRST_LIVE,
        FIRST_LIVE,
        (Decimal("9.43"), None, None, 40, None, "USD"),
    )


class FakeRecord:
    name = "yahoo"

    def __init__(self) -> None:
        self.asked: List[tuple] = []

    def symbol_for(self, ticker: str) -> str:
        return ticker

    def record(self, symbol: str, currency: Optional[str] = None):
        self.asked.append((symbol, currency))
        page = json.loads((FIXTURES / "yahoo_record_aapl.json").read_text())
        return parse_record([page], symbol, FIRST_LIVE, "https://record", currency)


class FakeArchive:
    """Serves the recorded 2023 and 2025 pages for whatever copies it lists."""

    name = "yahoo"
    per_week = 3
    origin = ARCHIVE
    recalled_origin = ARCHIVE_TREND

    def __init__(self, captures: Dict[str, str]) -> None:
        #: Timestamp to fixture name ("" for a page with no consensus,
        #: "!" for a copy that fails).
        self.listed = captures
        self.fetched: List[str] = []

    def day_of(self, capture: Capture) -> date:
        return yahoo_archive.day_of(capture)

    def unread(self, capture: Capture, body: bytes) -> bytes:
        return yahoo_archive.unread(capture, body)

    def captures(self, symbol: str) -> list[Capture]:
        url = f"https://finance.yahoo.com/quote/{symbol}/analysis"
        return [Capture(t, url) for t in sorted(self.listed)]

    def page(self, capture: Capture, symbol: str, year_end_month: Optional[int]):
        self.fetched.append(capture.timestamp)
        name = self.listed[capture.timestamp]
        if name == "!":
            raise TimeoutError("the archive took too long")
        body = (
            (FIXTURES / f"yahoo_archive_{name}.html").read_bytes()
            if name
            else b"<html><body>Oops</body></html>"
        )
        return body, yahoo_archive.read_page(capture, body, symbol, year_end_month)

    def reread(self, data: bytes, symbol: str, as_of: date, year_end_month=None):
        return yahoo_archive.read_payload(data, symbol, as_of, year_end_month)

    def recall(self, data: bytes, symbol: str, as_of: date, year_end_month=None):
        return yahoo_archive.recall_payload(data, symbol, as_of, year_end_month)


async def test_the_record_is_stored_once_and_read_again_unchanged():
    store, blobs, provider = BackfillStore(), Blobs(), FakeRecord()
    store.rows["snapshots"].append(_live_year(date(2027, 9, 30)))
    outcome = Backfill(AAPL)
    await backfill_record(store, provider, AAPL, blobs, outcome)
    # The EPS currency of the live rows labels the record's figures.
    assert provider.asked == [("AAPL", "USD")]
    assert outcome.reports == 6 and outcome.changed
    days = sorted(r.group[1] for r in store.rows["reports"])
    assert days[-1] == date(2025, 5, 1)
    assert {r.origin for r in store.rows["reports"]} == {HISTORY}
    assert [p.kind for p in store.payloads] == [HISTORY_PAYLOAD]

    again = Backfill(AAPL)
    await backfill_record(store, provider, AAPL, blobs, again)
    assert again.reports == 0 and not again.changed
    assert len(store.rows["reports"]) == 6


async def test_the_archive_is_read_a_week_at_a_time_before_the_first_live_day():
    store, blobs = BackfillStore(), Blobs()
    store.rows["snapshots"].append(_live_year(date(2027, 9, 30)))
    archive = FakeArchive(
        {
            "20230109160642": "!",  # fails: the next copy of its week is read
            "20230111160642": "aapl_2023",
            "20230112160642": "aapl_2023",  # its week is read already
            "20250112150805": "aapl_2025",
            "20250113150805": "",  # a page of no consensus, the next week
            "20261227150805": "aapl_2025",  # on or after the first live day
        }
    )
    outcome = Backfill(AAPL)
    await backfill_archive(store, archive, AAPL, "AAPL", blobs, outcome)
    assert archive.fetched == [
        "20230109160642",
        "20230111160642",
        "20250112150805",
        "20250113150805",
    ]
    assert (outcome.weeks, outcome.pages, outcome.read) == (3, 3, 2)
    assert outcome.warnings and "TimeoutError" in outcome.warnings[0]
    archived = [r for r in store.rows["snapshots"] if r.origin == ARCHIVE]
    assert {r.as_of for r in archived} == {date(2023, 1, 11), date(2025, 1, 12)}
    assert [p.observed_on for p in store.payloads if p.kind == ARCHIVE_PAYLOAD] == [
        date(2023, 1, 11),
        date(2025, 1, 12),
    ]
    # A page that gave nothing is kept too, so its week is not asked again.
    assert [p.observed_on for p in store.payloads if p.kind == ARCHIVE_UNREAD] == [
        date(2025, 1, 13),
    ]

    again = Backfill(AAPL)
    archive.fetched.clear()
    await backfill_archive(store, archive, AAPL, "AAPL", blobs, again)
    assert archive.fetched == [] and again.weeks == 0 and not again.changed


async def test_a_limited_backfill_reads_the_latest_weeks():
    store, blobs = BackfillStore(), Blobs()
    archive = FakeArchive(
        {"20230111160642": "aapl_2023", "20250112150805": "aapl_2025"}
    )
    outcome = Backfill(AAPL)
    await backfill_archive(store, archive, AAPL, "AAPL", blobs, outcome, weeks=1)
    assert archive.fetched == ["20250112150805"]
    assert outcome.weeks == 2 and outcome.read == 1


async def test_a_week_that_repeats_the_week_before_extends_its_row():
    store, blobs = BackfillStore(), Blobs()
    archive = FakeArchive(
        {"20250105150805": "aapl_2025", "20250112150805": "aapl_2025"}
    )
    outcome = Backfill(AAPL)
    await backfill_archive(store, archive, AAPL, "AAPL", blobs, outcome)
    archived = [r for r in store.rows["snapshots"] if r.origin == ARCHIVE]
    assert archived and {(r.as_of, r.seen_through) for r in archived} == {
        (date(2025, 1, 5), date(2025, 1, 12))
    }
    assert all(r.as_of == date(2025, 1, 5) for r in archived)
    assert timedelta(days=7) == archived[0].seen_through - archived[0].as_of
    # The summary counts the rows the pages wrote once, their EPS trend's
    # among them, and the extensions apart.
    recalled = [r for r in store.rows["snapshots"] if r.origin == ARCHIVE_TREND]
    assert recalled and all(r.as_of < date(2025, 1, 12) for r in recalled)
    assert outcome.snapshots == len(archived) + len(recalled)
    assert outcome.extended >= len(archived)


async def test_the_archives_rows_carry_the_page_and_the_text_they_were_read_from():
    store, blobs = BackfillStore(), Blobs()
    captured: List[RowChanges] = []
    original = store.store

    async def keep(ticker_id, **kwargs):
        captured.append(kwargs["snapshots"])
        return await original(ticker_id, **kwargs)

    store.store = keep  # type: ignore[method-assign]
    # The live rows say Apple's years end in September, which the page's
    # "Current Year (2023)" needs.
    store.rows["snapshots"].append(_live_year(date(2027, 9, 30)))
    archive = FakeArchive({"20230111160642": "aapl_2023"})
    await backfill_archive(store, archive, AAPL, "AAPL", blobs, Backfill(AAPL))
    (changes,) = captured
    row = [r for r in changes.inserted if r.group[:2] == (EPS, YEAR)][0]
    assert row.source_url == (
        "https://web.archive.org/web/20230111160642/"
        "https://finance.yahoo.com/quote/AAPL/analysis"
    )
    assert row.quote and row.quote.startswith("Earnings Estimate | Current Year")


async def test_stored_copies_read_again_add_only_the_periods_their_day_lacked():
    store, blobs = BackfillStore(), Blobs()
    store.rows["snapshots"].append(_live_year(date(2027, 9, 30)))
    archive = FakeArchive({"20031008222533": "aapl_2003"})
    await backfill_archive(store, archive, AAPL, "AAPL", blobs, Backfill(AAPL))
    # As the parser read the page before: its years were left out.
    store.rows["snapshots"] = [
        r for r in store.rows["snapshots"] if r.origin != ARCHIVE or r.group[1] != YEAR
    ]
    kept = {r.id: r for r in store.rows["snapshots"] if r.origin == ARCHIVE}
    archive.fetched.clear()
    outcome = Backfill(AAPL)
    await reread_archive(store, archive, AAPL, "AAPL", blobs, outcome)
    assert archive.fetched == []  # nothing downloaded
    assert (outcome.pages, outcome.read) == (1, 1) and outcome.changed
    years = sorted(
        (r.group[0], r.group[2])
        for r in store.rows["snapshots"]
        if r.origin == ARCHIVE and r.group[1] == YEAR
    )
    assert years == [
        (EPS, date(2003, 9, 30)),
        (EPS, date(2004, 9, 30)),
        ("revenue", date(2003, 9, 30)),
        ("revenue", date(2004, 9, 30)),
    ]
    assert outcome.snapshots == 4
    # The rows stored before stay as they were, and the new ones name the
    # stored payload.
    assert all(kept[i] == r for r in store.rows["snapshots"] if (i := r.id) in kept)
    assert store.shas[-1] == store.payloads[-1].sha256

    again = Backfill(AAPL)
    await reread_archive(store, archive, AAPL, "AAPL", blobs, again)
    assert again.snapshots == 0 and not again.changed


async def test_a_copys_eps_trend_is_kept_beside_its_figures_and_read_again():
    store, blobs = BackfillStore(), Blobs()
    captured: List[RowChanges] = []
    original = store.store

    async def keep(ticker_id, **kwargs):
        captured.append(kwargs["snapshots"])
        return await original(ticker_id, **kwargs)

    store.store = keep  # type: ignore[method-assign]
    store.rows["snapshots"].append(_live_year(date(2027, 9, 30)))
    archive = FakeArchive({"20230111160642": "aapl_2023"})
    await backfill_archive(store, archive, AAPL, "AAPL", blobs, Backfill(AAPL))
    (changes,) = captured
    next_year = sorted(
        (
            r
            for r in changes.inserted
            if r.origin == ARCHIVE_TREND and r.group == (EPS, YEAR, date(2024, 9, 30))
        ),
        key=lambda r: r.as_of,
    )
    assert [(r.as_of, r.values[0]) for r in next_year] == [
        (date(2022, 10, 13), Decimal("6.89")),
        (date(2022, 11, 12), Decimal("6.81")),
        (date(2022, 12, 12), Decimal("6.8")),
        (date(2023, 1, 4), Decimal("6.75")),
    ]
    assert next_year[0].source_url == (
        "https://web.archive.org/web/20230111160642/"
        "https://finance.yahoo.com/quote/AAPL/analysis"
    )
    assert next_year[0].quote == "EPS Trend | Next Year 2024: 90 Days Ago 6.89"
    recalled = {
        (r.group, r.as_of, r.seen_through, r.values)
        for r in store.rows["snapshots"]
        if r.origin == ARCHIVE_TREND
    }

    # A copy stored before its trend was read: the re-read adds the trend,
    # and nothing else, from the payload alone.
    store.rows["snapshots"] = [
        r for r in store.rows["snapshots"] if r.origin != ARCHIVE_TREND
    ]
    archive.fetched.clear()
    outcome = Backfill(AAPL)
    await reread_archive(store, archive, AAPL, "AAPL", blobs, outcome)
    assert archive.fetched == [] and outcome.snapshots == len(recalled)
    assert recalled == {
        (r.group, r.as_of, r.seen_through, r.values)
        for r in store.rows["snapshots"]
        if r.origin == ARCHIVE_TREND
    }
    again = Backfill(AAPL)
    await reread_archive(store, archive, AAPL, "AAPL", blobs, again)
    assert again.snapshots == 0 and not again.changed


class SymbolArchive(FakeArchive):
    """Lists each symbol's own copies; a symbol in ``failing`` is refused."""

    def __init__(self, by_symbol: Dict[str, Dict[str, str]], failing=()) -> None:
        super().__init__(
            {t: n for listed in by_symbol.values() for t, n in listed.items()}
        )
        self.by_symbol = by_symbol
        self.failing = set(failing)
        self.asked: List[tuple] = []

    def captures(self, symbol: str) -> list[Capture]:
        if symbol in self.failing:
            raise TimeoutError(f"the archive did not list {symbol}")
        url = f"https://finance.yahoo.com/quote/{symbol}/analysis"
        return [Capture(t, url) for t in sorted(self.by_symbol.get(symbol, {}))]

    def page(self, capture: Capture, symbol: str, year_end_month: Optional[int]):
        self.asked.append((capture.timestamp, symbol))
        return super().page(capture, symbol, year_end_month)


#: The listing traded as OLD from 2020 to mid 2024.
OLD = FormerSymbol("OLD", date(2020, 1, 1), date(2024, 6, 30))


async def test_a_former_symbols_pages_stand_for_the_listing_inside_its_dates():
    store, blobs = BackfillStore(), Blobs()
    store.rows["snapshots"].append(_live_year(date(2027, 9, 30)))
    archive = SymbolArchive(
        {
            # The listing's own symbol was someone else's before mid 2024.
            "AAPL": {"20230104160642": "aapl_2023", "20250112150805": "aapl_2025"},
            # The former symbol is read inside its dates only.
            "OLD": {"20230111160642": "aapl_2023", "20250119150805": "aapl_2025"},
        }
    )
    outcome = Backfill(AAPL)
    await backfill_archive(store, archive, AAPL, "AAPL", blobs, outcome, formers=[OLD])
    assert archive.asked == [("20230111160642", "OLD"), ("20250112150805", "AAPL")]
    assert outcome.status == "ok" and outcome.read == 2
    archived = [r for r in store.rows["snapshots"] if r.origin == ARCHIVE]
    assert {r.as_of for r in archived} == {date(2023, 1, 11), date(2025, 1, 12)}
    assert [p.url for p in store.payloads if p.kind == ARCHIVE_PAYLOAD] == [
        "https://web.archive.org/web/20230111160642/"
        "https://finance.yahoo.com/quote/OLD/analysis",
        "https://web.archive.org/web/20250112150805/"
        "https://finance.yahoo.com/quote/AAPL/analysis",
    ]

    # Read again, a stored copy of the former symbol's day is its page.
    asked: List[str] = []
    reread = archive.reread

    def keep(data, symbol, as_of, year_end_month=None):
        asked.append(symbol)
        return reread(data, symbol, as_of, year_end_month)

    archive.reread = keep  # type: ignore[method-assign]
    await reread_archive(
        store, archive, AAPL, "AAPL", blobs, Backfill(AAPL), formers=[OLD]
    )
    assert asked == ["OLD", "AAPL"]


async def test_a_former_symbol_the_archive_does_not_list_fails_the_listing_only_after_the_rest():
    store, blobs = BackfillStore(), Blobs()
    archive = SymbolArchive({"AAPL": {"20250112150805": "aapl_2025"}}, failing={"OLD"})
    outcome = Backfill(AAPL)
    await backfill_archive(store, archive, AAPL, "AAPL", blobs, outcome, formers=[OLD])
    # The listing's own weeks are read, and the run says the rest was not.
    assert archive.asked == [("20250112150805", "AAPL")] and outcome.read == 1
    assert outcome.status == "failed" and "OLD" in outcome.message
    assert outcome.warnings and "TimeoutError" in outcome.warnings[0]


async def test_a_listing_whose_own_symbol_is_not_listed_still_reads_its_former_one():
    store, blobs = BackfillStore(), Blobs()
    store.rows["snapshots"].append(_live_year(date(2027, 9, 30)))
    archive = SymbolArchive({"OLD": {"20230111160642": "aapl_2023"}}, failing={"AAPL"})
    outcome = Backfill(AAPL)
    await backfill_archive(store, archive, AAPL, "AAPL", blobs, outcome, formers=[OLD])
    assert archive.asked == [("20230111160642", "OLD")] and outcome.read == 1
    assert outcome.status == "failed" and "AAPL" in outcome.message


async def test_a_listing_none_of_whose_symbols_is_listed_fails_its_archive_step():
    store, blobs = BackfillStore(), Blobs()
    archive = SymbolArchive({}, failing={"AAPL", "OLD"})
    outcome = Backfill(AAPL)
    with pytest.raises(ProviderError, match="listed no copies"):
        await backfill_archive(
            store, archive, AAPL, "AAPL", blobs, outcome, formers=[OLD]
        )
    assert archive.asked == []
