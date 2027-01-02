"""The estimates store: ``raw.estimate_series``, ``raw.estimate_snapshots``,
``raw.estimate_actuals``, ``raw.estimate_reports`` and
``raw.estimate_payloads`` (docs/estimates.md).

A listing's observation is written in one transaction with its series row:
the rows the merge rules insert, the ones they extend or replace, and the
day's payload. Rows are never deleted here.

A backup (:meth:`EstimateOperationsAsync.dump`) gives every row with its
listing's company id and ticker in place of ``ticker_id``, which a fresh
database numbers again; :meth:`~EstimateOperationsAsync.load` puts such
rows back, merging with what is stored.

A run of ``make estimates-ingest`` or ``estimates-restore`` holds
:meth:`EstimateOperationsAsync.run_lock`, so two never write at once; a
backfill holds it for each page it writes (:meth:`~EstimateOperationsAsync
.write_lock`), so a day's ingest waits seconds, not hours.
"""

from __future__ import annotations

import asyncio
import re
import time
from contextlib import AbstractAsyncContextManager, asynccontextmanager
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any, AsyncIterator, Iterable, Mapping, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ..core.locks import ESTIMATES_LOCK
from ..models.estimates import (
    ACTUAL_VALUES,
    OTHER_SITE,
    REPORT_VALUES,
    SNAPSHOT_VALUES,
    STALE_DAYS,
    Payload,
    RowChanges,
    StoredRow,
)
from ..pg_schemas import qualified

SERIES = qualified("estimate_series")
SNAPSHOTS = qualified("estimate_snapshots")
ACTUALS = qualified("estimate_actuals")
REPORTS = qualified("estimate_reports")
PAYLOADS = qualified("estimate_payloads")
TICKERS = qualified("tickers")
FILING_ENTITIES = qualified("filing_entities")
CONSENSUS = qualified("consensus_estimates")
SURPRISES = qualified("estimate_surprises")
FORWARD_BASES = qualified("forward_bases")
PERIOD_PRICES = qualified("period_prices")

#: What the API serves of a placed snapshot.
_CONSENSUS_COLUMNS = (
    "metric, period, fiscal_year, fiscal_quarter, period_end, "
    "provider_period_end, as_of, seen_through, mean, low, high, analysts, "
    "year_ago, currency, origin, source, split_factor, reported_on, "
    "source_url, quote"
)

#: The section of diagnostic ``22`` that lists the listings the agent tier
#: should read pages for next (docs/estimates.md, section 11): ``make
#: estimates-due`` and ``GET /admin/estimates/status`` run it as the
#: diagnostic does, so its rule is written once.
DUE_FILE = (
    Path(__file__).resolve().parents[2] / "sql" / "diagnostics" / "22_estimates.sql"
)
DUE_TITLE = "Listings the agent should source (make estimates-due)"
_SECTION = re.compile(r"^\\echo\s+'---\s*(?P<title>[^']*?)\s*---'\s*$", re.MULTILINE)


def due_query(path: Path = DUE_FILE) -> str:
    """The SQL of the due section of diagnostic ``22``."""
    text_ = path.read_text(encoding="utf-8")
    marks = list(_SECTION.finditer(text_))
    for i, mark in enumerate(marks):
        if mark.group("title") == DUE_TITLE:
            end = marks[i + 1].start() if i + 1 < len(marks) else len(text_)
            return text_[mark.end() : end].strip().rstrip(";")
    raise LookupError(f"{path.name} has no section titled {DUE_TITLE!r}")


#: How long a run waits for the lock another holds, and how often it asks.
LOCK_WAIT = 900.0
LOCK_POLL = 2.0

#: A series' state after its last fetch.
OK = "ok"
FAILED = "failed"

#: Each table's own columns, as a backup writes them: ``ticker_id`` is
#: written as ``company_id`` and ``ticker``, and an id is not written.
COLUMNS: dict[str, tuple[str, ...]] = {
    "estimate_series": (
        "source",
        "symbol",
        "first_as_of",
        "last_as_of",
        "next_earnings",
        "next_earnings_estimated",
        "fetched_at",
        "checked_at",
        "status",
        "error",
    ),
    "estimate_snapshots": (
        "source",
        "origin",
        "metric",
        "period",
        "period_end",
        "as_of",
        "seen_through",
        *SNAPSHOT_VALUES,
        "source_url",
        "quote",
        "payload_sha256",
    ),
    "estimate_actuals": (
        "source",
        "origin",
        "metric",
        "period_end",
        "as_of",
        "seen_through",
        *ACTUAL_VALUES,
        "payload_sha256",
    ),
    "estimate_reports": (
        "source",
        "origin",
        "metric",
        "reported_on",
        "as_of",
        "seen_through",
        *REPORT_VALUES,
        "payload_sha256",
    ),
    "estimate_payloads": (
        "source",
        "kind",
        "observed_on",
        "fetched_at",
        "url",
        "sha256",
    ),
}

#: The order a backup writes and a restore loads the tables in: the series
#: first, since the others refer to it.
TABLE_ORDER = tuple(COLUMNS)

_DUMP_ORDER = {
    "estimate_series": "e.source",
    "estimate_snapshots": "e.id",
    "estimate_actuals": "e.id",
    "estimate_reports": "e.id",
    "estimate_payloads": "e.source, e.kind, e.observed_on",
}

#: How a backup writes the columns that JSON has no type for.
_DATES = frozenset(
    {
        "first_as_of",
        "last_as_of",
        "next_earnings",
        "period_end",
        "as_of",
        "seen_through",
        "reported_on",
        "observed_on",
    }
)
_TIMES = frozenset({"fetched_at", "checked_at"})
_FIGURES = frozenset({"mean", "low", "high", "year_ago", "actual", "estimate"})

_SNAPSHOT_GROUP = ("metric", "period", "period_end")
_ACTUAL_GROUP = ("metric", "period_end")
_REPORT_GROUP = ("metric", "reported_on")
#: Per table loaded with a merge: its day's unique constraint and values.
_MERGED = {
    "estimate_snapshots": ("uq_estimate_snapshots_day", SNAPSHOT_VALUES),
    "estimate_actuals": ("uq_estimate_actuals_day", ACTUAL_VALUES),
    "estimate_reports": ("uq_estimate_reports_day", REPORT_VALUES),
}


def to_json(row: Mapping[str, Any]) -> dict[str, Any]:
    """A dumped row as JSON can hold it: dates and times in ISO form,
    figures as their digits."""
    out: dict[str, Any] = {}
    for column, value in row.items():
        if value is None or isinstance(value, (bool, int, str)):
            out[column] = value
        elif isinstance(value, (date, datetime)):
            out[column] = value.isoformat()
        elif isinstance(value, Decimal):
            out[column] = str(value)
        else:
            raise TypeError(f"{column}: cannot write {type(value).__name__}")
    return out


def from_json(row: Mapping[str, Any]) -> dict[str, Any]:
    """:func:`to_json`'s row back with the types the tables take."""
    out = dict(row)
    for column, value in row.items():
        if value is None:
            continue
        if column in _DATES:
            out[column] = date.fromisoformat(value)
        elif column in _TIMES:
            out[column] = datetime.fromisoformat(value)
        elif column in _FIGURES:
            out[column] = Decimal(value)
    return out


@dataclass(frozen=True)
class SeriesState:
    """A ``raw.estimate_series`` row."""

    ticker_id: int
    source: str
    symbol: str
    first_as_of: Optional[date]
    last_as_of: Optional[date]
    next_earnings: Optional[date]
    next_earnings_estimated: Optional[bool]
    fetched_at: Optional[datetime]
    checked_at: datetime
    status: str
    error: Optional[str]


@dataclass(frozen=True)
class Listed:
    """The listing a ticker's estimates are read from."""

    ticker_id: int
    company_id: int
    ticker: str


@dataclass(frozen=True)
class Written:
    """What one store wrote."""

    inserted: int
    extended: int
    replaced: int
    actuals: int
    first_as_of: Optional[date]
    last_as_of: Optional[date]
    #: Reports of the quarterly record inserted or given new values.
    reports: int = 0

    @property
    def changed(self) -> bool:
        """A row is new, or holds a day or values it did not."""
        return bool(
            self.inserted
            or self.extended
            or self.replaced
            or self.actuals
            or self.reports
        )


def _stored(rows: Iterable[Any], group: Sequence[str], values: Sequence[str]) -> list:
    return [
        StoredRow(
            id=r["id"],
            origin=r["origin"],
            group=tuple(r[c] for c in group),
            as_of=r["as_of"],
            seen_through=r["seen_through"],
            values=tuple(r[c] for c in values),
        )
        for r in rows
    ]


class EstimateOperationsAsync:
    """Read and write one listing's estimates at a time."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def _all(self, sql: str, **params: Any) -> list[Any]:
        async with self.engine.connect() as conn:
            return list((await conn.execute(text(sql), params)).mappings())

    async def ciks(self, company_ids: Sequence[int]) -> dict[int, set[int]]:
        """Each company's SEC registry numbers (CIKs), by which the import
        finds its captured lines (docs/estimates.md, section 18.7)."""
        if not company_ids:
            return {}
        rows = await self._all(
            f"SELECT company_id, number FROM {FILING_ENTITIES} "
            "WHERE registry = 'SEC' AND company_id = ANY(:ids)",
            ids=list(company_ids),
        )
        found: dict[int, set[int]] = {}
        for r in rows:
            if str(r["number"]).isdigit():
                found.setdefault(r["company_id"], set()).add(int(r["number"]))
        return found

    async def ratio_reads(self, company_ids: Sequence[int]) -> dict[int, str]:
        """A hash per company of what its ratios read of the estimates: the
        forward base in effect on each closed period's close day, of each
        of its listings. The ratio inputs read the forward figures there
        alone (the daily ratios read the bases in their query), so a day's
        new consensus, in effect from the next day, moves none of them,
        while a backfill, a re-read or a restore may: ``make
        estimates-ingest`` refreshes the ratios of a company whose hash
        moved, and of no other."""
        if not company_ids:
            return {}
        rows = await self._all(
            "SELECT t.company_id, md5(string_agg(concat_ws('|', p.ticker_id, "
            "p.close_date, b::text), ',' ORDER BY p.ticker_id, p.close_date)) "
            f"FROM {TICKERS} t JOIN {PERIOD_PRICES} p ON p.ticker_id = t.id "
            "CROSS JOIN LATERAL (SELECT * FROM "
            f"{FORWARD_BASES} f WHERE f.ticker_id = p.ticker_id "
            "AND f.effective_date <= p.close_date "
            "ORDER BY f.effective_date DESC LIMIT 1) b "
            "WHERE t.company_id = ANY(:ids) GROUP BY t.company_id",
            ids=list(company_ids),
        )
        return {r["company_id"]: r["md5"] for r in rows}

    async def series(self, ticker_id: int, source: str) -> Optional[SeriesState]:
        """The listing's series row of ``source``, if it was ever fetched."""
        rows = await self._all(
            f"SELECT * FROM {SERIES} WHERE ticker_id = :t AND source = :s",
            t=ticker_id,
            s=source,
        )
        return SeriesState(**rows[0]) if rows else None

    async def all_series(self) -> list[SeriesState]:
        """Every series row."""
        rows = await self._all(f"SELECT * FROM {SERIES} ORDER BY ticker_id, source")
        return [SeriesState(**r) for r in rows]

    async def listing_of(self, ticker: str) -> Optional[Listed]:
        """The listing a ticker's estimates are read from: the ticker's own
        where it has a series, else its company's first that has one."""
        rows = await self._all(
            f"SELECT t.id AS ticker_id, t.company_id, t.ticker FROM {TICKERS} t "
            f"JOIN {TICKERS} r ON r.company_id = t.company_id "
            "WHERE upper(r.ticker) = upper(:ticker) "
            f"AND EXISTS (SELECT 1 FROM {SERIES} s WHERE s.ticker_id = t.id) "
            "ORDER BY t.id = r.id DESC, t.id LIMIT 1",
            ticker=ticker,
        )
        return Listed(**rows[0]) if rows else None

    async def due(self, companies: Sequence[int] = ()) -> list[dict[str, Any]]:
        """The listings the agent tier should read pages for, with why
        (:func:`due_query`), of ``companies`` or of every company."""
        sql = f"SELECT * FROM ({due_query()}) q"
        if companies:
            sql += " WHERE company_id = ANY(:companies)"
        rows = await self._all(
            sql + " ORDER BY company_id, ticker", companies=list(companies)
        )
        return [dict(r) for r in rows]

    async def consensus(self, ticker_id: int, day: date) -> list[dict[str, Any]]:
        """Each fiscal period's consensus as it stood on ``day``: its latest
        placed snapshot from that day or before, seen within
        :data:`STALE_DAYS` of it, of a period not yet reported on it, another
        site's only where no other is (the forward bases' rule); and the
        latest long-term rate the same way."""
        rows = await self._all(
            f"SELECT DISTINCT ON (metric, period, fiscal_year, fiscal_quarter) "
            f"{_CONSENSUS_COLUMNS} FROM {CONSENSUS} "
            "WHERE ticker_id = :t AND as_of <= :d "
            "AND seen_through >= :since "
            "AND (reported_on IS NULL OR reported_on > :d) "
            "ORDER BY metric, period, fiscal_year, fiscal_quarter, "
            f"origin = '{OTHER_SITE}', as_of DESC, snapshot_id DESC",
            t=ticker_id,
            d=day,
            since=day - timedelta(days=STALE_DAYS),
        )
        return [dict(r) for r in rows]

    async def last_reported_quarter(
        self, ticker_id: int, day: date
    ) -> Optional[tuple[int, int]]:
        """The latest fiscal quarter whose results were out by ``day``, by
        the provider's actuals as the surprises place them: the store may
        hold no consensus of the quarter itself (Microsoft's first quarter
        of fiscal 2027, reported before the first run)."""
        rows = await self._all(
            f"SELECT fiscal_year, fiscal_quarter FROM {SURPRISES} "
            "WHERE ticker_id = :t AND reported_on <= :d "
            "ORDER BY fiscal_year DESC, fiscal_quarter DESC LIMIT 1",
            t=ticker_id,
            d=day,
        )
        return (rows[0]["fiscal_year"], rows[0]["fiscal_quarter"]) if rows else None

    async def history(
        self,
        ticker_id: int,
        metric: str,
        fiscal_year: Optional[int],
        fiscal_quarter: Optional[int],
    ) -> list[dict[str, Any]]:
        """Every placed snapshot of one period, by day: a long-term rate's
        with no fiscal year or quarter."""
        rows = await self._all(
            f"SELECT {_CONSENSUS_COLUMNS} FROM {CONSENSUS} "
            "WHERE ticker_id = :t AND metric = :m "
            "AND fiscal_year IS NOT DISTINCT FROM CAST(:y AS integer) "
            "AND fiscal_quarter IS NOT DISTINCT FROM CAST(:q AS integer) "
            "ORDER BY as_of, snapshot_id",
            t=ticker_id,
            m=metric,
            y=fiscal_year,
            q=fiscal_quarter,
        )
        return [dict(r) for r in rows]

    async def surprises(
        self,
        ticker_id: int,
        fiscal_year: Optional[int] = None,
        fiscal_quarter: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        """The listing's quarters with the provider's final consensus and
        actual, oldest first; one quarter's where both are given."""
        rows = await self._all(
            f"SELECT * FROM {SURPRISES} WHERE ticker_id = :t "
            "AND (CAST(:y AS integer) IS NULL OR fiscal_year = :y) "
            "AND (CAST(:q AS integer) IS NULL OR fiscal_quarter = :q) "
            "ORDER BY fiscal_year, fiscal_quarter, source, metric",
            t=ticker_id,
            y=fiscal_year,
            q=fiscal_quarter,
        )
        return [dict(r) for r in rows]

    async def snapshots(self, ticker_id: int, source: str) -> list[StoredRow]:
        """The listing's stored snapshots of ``source``, every origin."""
        rows = await self._all(
            f"SELECT id, origin, {', '.join(_SNAPSHOT_GROUP)}, as_of, seen_through, "
            f"{', '.join(SNAPSHOT_VALUES)} FROM {SNAPSHOTS} "
            "WHERE ticker_id = :t AND source = :s ORDER BY id",
            t=ticker_id,
            s=source,
        )
        return _stored(rows, _SNAPSHOT_GROUP, SNAPSHOT_VALUES)

    async def actuals(self, ticker_id: int, source: str) -> list[StoredRow]:
        """The listing's stored actuals of ``source``."""
        rows = await self._all(
            f"SELECT id, origin, {', '.join(_ACTUAL_GROUP)}, as_of, seen_through, "
            f"{', '.join(ACTUAL_VALUES)} FROM {ACTUALS} "
            "WHERE ticker_id = :t AND source = :s ORDER BY id",
            t=ticker_id,
            s=source,
        )
        return _stored(rows, _ACTUAL_GROUP, ACTUAL_VALUES)

    async def reports(self, ticker_id: int, source: str) -> list[StoredRow]:
        """The listing's stored reports of ``source``'s quarterly record."""
        rows = await self._all(
            f"SELECT id, origin, {', '.join(_REPORT_GROUP)}, as_of, seen_through, "
            f"{', '.join(REPORT_VALUES)} FROM {REPORTS} "
            "WHERE ticker_id = :t AND source = :s ORDER BY id",
            t=ticker_id,
            s=source,
        )
        return _stored(rows, _REPORT_GROUP, REPORT_VALUES)

    async def payload_days(self, ticker_id: int, source: str, kind: str) -> set[date]:
        """The days the listing has a payload of ``kind`` for."""
        rows = await self._all(
            f"SELECT observed_on FROM {PAYLOADS} "
            "WHERE ticker_id = :t AND source = :s AND kind = :k",
            t=ticker_id,
            s=source,
            k=kind,
        )
        return {r["observed_on"] for r in rows}

    async def payloads_of(
        self, ticker_id: int, source: str, kind: str
    ) -> list[Payload]:
        """The listing's stored payloads of ``kind``, oldest day first."""
        rows = await self._all(
            f"SELECT kind, observed_on, url, sha256 FROM {PAYLOADS} "
            "WHERE ticker_id = :t AND source = :s AND kind = :k "
            "ORDER BY observed_on",
            t=ticker_id,
            s=source,
            k=kind,
        )
        return [
            Payload(r["kind"], r["observed_on"], r["url"], r["sha256"]) for r in rows
        ]

    @asynccontextmanager
    async def run_lock(self, wait: float = 0.0) -> AsyncIterator[bool]:
        """Hold :data:`~filings.core.locks.ESTIMATES_LOCK` for the block
        where no other run holds it, asking again every :data:`LOCK_POLL`
        seconds for up to ``wait``; yields whether this one does."""
        async with self.engine.connect() as conn:
            give_up = time.monotonic() + wait
            while True:
                held = bool(
                    await conn.scalar(
                        text("SELECT pg_try_advisory_lock(:key)"),
                        {"key": ESTIMATES_LOCK},
                    )
                )
                await conn.commit()
                if held or time.monotonic() >= give_up:
                    break
                await asyncio.sleep(LOCK_POLL)
            try:
                yield held
            finally:
                if held:
                    await conn.execute(
                        text("SELECT pg_advisory_unlock(:key)"),
                        {"key": ESTIMATES_LOCK},
                    )
                    await conn.commit()

    def write_lock(self) -> AbstractAsyncContextManager[bool]:
        """The lock for one write of a backfill: waited for up to
        :data:`LOCK_WAIT`, as a day's run waits for it."""
        return self.run_lock(wait=LOCK_WAIT)

    async def store(
        self,
        ticker_id: int,
        *,
        source: str,
        symbol: str,
        snapshots: RowChanges,
        actuals: RowChanges,
        payload: Optional[Payload],
        next_earnings: Optional[date],
        next_earnings_estimated: Optional[bool],
        reports: Optional[RowChanges] = None,
        live: bool = True,
        sha256: Optional[str] = None,
    ) -> Written:
        """Write one observation of the listing, in one transaction.

        ``fetched_at`` moves only when a row changed; ``checked_at``, the
        status and the next earnings date only on a ``live`` observation
        (the day's response), not on history read beside it. The series'
        first and last days are those its snapshots hold. ``sha256`` names
        the payload of rows read again from one stored before, which
        ``payload`` would name anew.
        """
        sha = payload.sha256 if payload else sha256
        reports = reports or RowChanges()
        async with self.engine.connect() as conn:
            pg: Any = (await conn.get_raw_connection()).driver_connection
            async with pg.transaction():
                if live:
                    await pg.execute(
                        f"INSERT INTO {SERIES} AS s (ticker_id, source, symbol, "
                        "next_earnings, next_earnings_estimated, checked_at, status, "
                        "error) VALUES ($1, $2, $3, $4, $5, now(), $6, NULL) "
                        "ON CONFLICT (ticker_id, source) DO UPDATE SET "
                        "symbol = EXCLUDED.symbol, "
                        "next_earnings = EXCLUDED.next_earnings, "
                        "next_earnings_estimated = EXCLUDED.next_earnings_estimated, "
                        "checked_at = now(), status = EXCLUDED.status, error = NULL",
                        ticker_id,
                        source,
                        symbol,
                        next_earnings,
                        next_earnings_estimated,
                        OK,
                    )
                else:
                    # History read before any day's response still needs its
                    # series row; one stored keeps its state.
                    await pg.execute(
                        f"INSERT INTO {SERIES} (ticker_id, source, symbol, "
                        "checked_at, status) VALUES ($1, $2, $3, now(), $4) "
                        "ON CONFLICT (ticker_id, source) DO NOTHING",
                        ticker_id,
                        source,
                        symbol,
                        OK,
                    )
                if payload is not None:
                    await pg.execute(
                        f"INSERT INTO {PAYLOADS} (ticker_id, source, kind, "
                        "observed_on, fetched_at, url, sha256) "
                        "VALUES ($1, $2, $3, $4, now(), $5, $6) "
                        "ON CONFLICT (ticker_id, source, kind, observed_on) DO "
                        "UPDATE SET fetched_at = now(), url = EXCLUDED.url, "
                        "sha256 = EXCLUDED.sha256",
                        ticker_id,
                        source,
                        payload.kind,
                        payload.observed_on,
                        payload.url,
                        payload.sha256,
                    )
                await self._write(
                    pg,
                    SNAPSHOTS,
                    _SNAPSHOT_GROUP,
                    SNAPSHOT_VALUES,
                    ticker_id,
                    source,
                    snapshots,
                    sha,
                    described=True,
                )
                await self._write(
                    pg,
                    ACTUALS,
                    _ACTUAL_GROUP,
                    ACTUAL_VALUES,
                    ticker_id,
                    source,
                    actuals,
                    sha,
                )
                await self._write(
                    pg,
                    REPORTS,
                    _REPORT_GROUP,
                    REPORT_VALUES,
                    ticker_id,
                    source,
                    reports,
                    sha,
                )
                changed = bool(snapshots or actuals or reports)
                span = await pg.fetchrow(
                    f"UPDATE {SERIES} s SET first_as_of = n.first, "
                    "last_as_of = n.last, "
                    "fetched_at = CASE WHEN $3 THEN now() ELSE s.fetched_at END "
                    "FROM (SELECT min(as_of) AS first, max(seen_through) AS last "
                    f"FROM {SNAPSHOTS} WHERE ticker_id = $1 AND source = $2) n "
                    "WHERE s.ticker_id = $1 AND s.source = $2 "
                    "RETURNING s.first_as_of, s.last_as_of",
                    ticker_id,
                    source,
                    changed,
                )
        return Written(
            inserted=len(snapshots.inserted),
            extended=len(snapshots.extended),
            replaced=len(snapshots.replaced),
            actuals=actuals.rows,
            first_as_of=span[0],
            last_as_of=span[1],
            reports=reports.rows,
        )

    @staticmethod
    async def _write(
        pg: Any,
        table: str,
        group: Sequence[str],
        values: Sequence[str],
        ticker_id: int,
        source: str,
        changes: RowChanges,
        sha: Optional[str],
        described: bool = False,
    ) -> None:
        """``described``: the table keeps a row's source URL and quote."""
        about = ("source_url", "quote") if described else ()
        columns = (
            "ticker_id",
            "source",
            "origin",
            *group,
            "as_of",
            "seen_through",
            *values,
            *about,
            "payload_sha256",
        )
        if changes.inserted:
            marks = ", ".join(f"${i}" for i in range(1, len(columns) + 1))
            await pg.executemany(
                f"INSERT INTO {table} ({', '.join(columns)}) VALUES ({marks})",
                [
                    (
                        ticker_id,
                        source,
                        row.origin,
                        *row.group,
                        row.as_of,
                        row.seen_through,
                        *row.values,
                        *((row.source_url, row.quote) if described else ()),
                        sha,
                    )
                    for row in changes.inserted
                ],
            )
        if changes.extended:
            await pg.executemany(
                f"UPDATE {table} SET seen_through = $2 WHERE id = $1 "
                "AND seen_through < $2",
                changes.extended,
            )
        if changes.replaced:
            sets = ", ".join(f"{c} = ${i}" for i, c in enumerate(values, start=2))
            await pg.executemany(
                f"UPDATE {table} SET {sets}, payload_sha256 = ${len(values) + 2} "
                "WHERE id = $1",
                [(row_id, *vals, sha) for row_id, vals in changes.replaced],
            )

    async def mark(
        self, ticker_id: int, *, source: str, symbol: str, status: str, error: str
    ) -> None:
        """Record a fetch that stored nothing. The rows stored before stay."""
        async with self.engine.begin() as conn:
            await conn.execute(
                text(
                    f"INSERT INTO {SERIES} AS s (ticker_id, source, symbol, "
                    "checked_at, status, error) VALUES (:ticker_id, :source, "
                    ":symbol, now(), :status, :error) "
                    "ON CONFLICT (ticker_id, source) DO UPDATE SET "
                    "checked_at = now(), status = EXCLUDED.status, "
                    "error = EXCLUDED.error"
                ),
                dict(
                    ticker_id=ticker_id,
                    source=source,
                    symbol=symbol,
                    status=status,
                    error=error,
                ),
            )

    # --- Backup and restore ------------------------------------------------

    async def exists(self) -> bool:
        """Whether the estimates tables are there (a database before
        migration 0013 has none to back up)."""
        async with self.engine.connect() as conn:
            return bool(
                await conn.scalar(
                    text("SELECT to_regclass(:t) IS NOT NULL"), {"t": SERIES}
                )
            )

    async def dump(self) -> dict[str, list[dict[str, Any]]]:
        """Every row of every estimates table, by table, each with its
        listing's ``company_id`` and ``ticker`` in place of ``ticker_id``.

        The tables are read in one transaction, on one snapshot: a backup
        takes no lock, and an ingest that stored a listing's first series
        between two reads would leave snapshots whose series row the backup
        lacks, which no restore could load."""
        out: dict[str, list[dict[str, Any]]] = {}
        async with self.engine.connect() as conn:
            conn = await conn.execution_options(isolation_level="REPEATABLE READ")
            async with conn.begin():
                for name in TABLE_ORDER:
                    table = qualified(name)
                    columns = ", ".join(f"e.{c}" for c in COLUMNS[name])
                    order = _DUMP_ORDER[name]
                    rows = await conn.execute(
                        text(
                            f"SELECT t.company_id, t.ticker, {columns} FROM {table} e "
                            f"JOIN {TICKERS} t ON t.id = e.ticker_id "
                            f"ORDER BY t.company_id, t.ticker, {order}"
                        )
                    )
                    out[name] = [dict(r) for r in rows.mappings()]
        return out

    async def load(self, tables: Mapping[str, Sequence[Mapping[str, Any]]]) -> dict:
        """Put a :meth:`dump`'s rows back, in one transaction, and return how
        many each table gained.

        A stored row keeps its values; where a row of the dump has the same
        key and the same values, the later ``seen_through`` of the two is
        kept. A series row already stored stays. A listing ``core.tickers``
        does not hold fails the whole load.

        Raises:
            LookupError: The listings the dump names that are not stored.
        """
        async with self.engine.connect() as conn:
            pg: Any = (await conn.get_raw_connection()).driver_connection
            async with pg.transaction():
                ids = {
                    (r["company_id"], r["ticker"]): r["id"]
                    for r in await pg.fetch(
                        f"SELECT id, company_id, ticker FROM {TICKERS}"
                    )
                }
                wanted = {
                    (row["company_id"], row["ticker"])
                    for rows in tables.values()
                    for row in rows
                }
                missing = sorted(wanted - set(ids), key=str)
                if missing:
                    raise LookupError(
                        "not in core.tickers (ingest these companies first): "
                        + ", ".join(f"{t} (company {c})" for c, t in missing)
                    )
                gained = {}
                for name in TABLE_ORDER:
                    rows = tables.get(name) or []
                    gained[name] = await self._load_table(pg, name, rows, ids)
                await pg.execute(
                    f"UPDATE {SERIES} s SET first_as_of = n.first, last_as_of = n.last "
                    "FROM (SELECT ticker_id, source, min(as_of) AS first, "
                    f"max(seen_through) AS last FROM {SNAPSHOTS} "
                    "GROUP BY ticker_id, source) n "
                    "WHERE s.ticker_id = n.ticker_id AND s.source = n.source"
                )
        return gained

    @staticmethod
    async def _load_table(
        pg: Any,
        name: str,
        rows: Sequence[Mapping[str, Any]],
        ids: Mapping[tuple, int],
    ) -> int:
        if not rows:
            return 0
        columns = ("ticker_id", *COLUMNS[name])
        marks = ", ".join(f"${i}" for i in range(1, len(columns) + 1))
        insert = f"INSERT INTO {qualified(name)} AS e ({', '.join(columns)}) VALUES ({marks})"
        if name == "estimate_series":
            conflict = " ON CONFLICT (ticker_id, source) DO NOTHING"
        elif name == "estimate_payloads":
            conflict = " ON CONFLICT (ticker_id, source, kind, observed_on) DO NOTHING"
        else:
            constraint, values = _MERGED[name]
            same = " AND ".join(
                f"e.{c} IS NOT DISTINCT FROM EXCLUDED.{c}" for c in values
            )
            conflict = (
                f" ON CONFLICT ON CONSTRAINT {constraint} DO UPDATE SET "
                "seen_through = greatest(e.seen_through, EXCLUDED.seen_through) "
                f"WHERE {same} AND EXCLUDED.seen_through > e.seen_through"
            )
        gained = 0
        for row in rows:
            key = (row["company_id"], row["ticker"])
            result = await pg.fetch(
                insert + conflict + " RETURNING xmax = 0 AS inserted",
                ids[key],
                *(row[c] for c in COLUMNS[name]),
            )
            gained += sum(1 for r in result if r["inserted"])
        return gained
