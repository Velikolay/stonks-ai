"""The price store: ``raw.price_series``, ``raw.price_bars`` and
``raw.price_actions``, and the charts' reads of them with
``derived.price_adjustments`` (docs/market-data.md).

A listing's bars and actions are written in one transaction with its
series row: a bar copied into a temporary table and upserted, so the same
statement stores twelve thousand bars or one, and a bar that did not
change is not rewritten.

A chart's bars are sampled in one statement: each daily bar takes its
factor from the listing's adjustments, found by binary search over their
ex-dates, and the bars are rolled up by week, month, quarter or year. So a
bar is on the chart once its transaction commits, and nothing is stored
per interval.

The fiscal link reads ``derived.period_prices``, and the events a price
chart marks: the listing's splits and dividends, the company's periodic
filings, and the EDGAR documents its earnings releases are dated by.

A run of ``make prices-ingest`` holds :meth:`PriceOperationsAsync.run_lock`,
so two scheduled runs never write at once.
"""

from __future__ import annotations

import hashlib
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, AsyncIterator, Dict, Mapping, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ..core.locks import PRICES_LOCK
from ..core.releases import QuarterPrint, by_day, prints_sql
from ..exchange_rates import LOOKBACK_DAYS
from ..fiscal_periods import PERIODIC_FORMS, FiscalCalendar, calendar_from_db
from ..models.prices import PROVIDER, PriceAction, PriceBar
from ..pg_schemas import qualified

SERIES = qualified("price_series")
BARS = qualified("price_bars")
ACTIONS = qualified("price_actions")
ADJUSTMENTS = qualified("price_adjustments")
PERIOD_PRICES = qualified("period_prices")
TICKERS = qualified("tickers")
FILINGS = qualified("filings")
DOCUMENTS = qualified("source_documents")
RATES = qualified("usd_exchange_rates")
RATIO_INPUTS = qualified("ratio_inputs")

#: The bases a price is served on: as traded, on today's share count, and
#: with every dividend since reinvested too.
NONE = "none"
SPLIT_BASIS = "split"
TOTAL = "total"
BASES = (SPLIT_BASIS, TOTAL, NONE)
_FACTOR_COLUMN = {SPLIT_BASIS: "split_factor", TOTAL: "total_factor"}

#: What a chart's bars roll up by (``date_trunc``'s units).
UNITS = ("day", "week", "month", "quarter", "year")

#: A series' state after its last fetch.
OK = "ok"
FAILED = "failed"
#: The provider's history disagrees with the bars stored; nothing written.
CONFLICT = "conflict"

_BAR_COLUMNS = ("trade_date", "open", "high", "low", "close", "volume")


@dataclass(frozen=True)
class TickerRow:
    """A ``core.tickers`` row: a listing a series can price."""

    id: int
    company_id: int
    ticker: str
    exchange: str


@dataclass(frozen=True)
class SeriesState:
    """A ``raw.price_series`` row."""

    ticker_id: int
    source: str
    symbol: str
    currency: Optional[str]
    first_bar_date: Optional[date]
    last_bar_date: Optional[date]
    final_through: Optional[date]
    fetched_at: Optional[datetime]
    checked_at: datetime
    status: str
    error: Optional[str]


@dataclass(frozen=True)
class Stored:
    """What one store wrote."""

    inserted: int
    updated: int
    actions: int
    first_bar_date: Optional[date]
    last_bar_date: Optional[date]
    #: The stored actions, or the series' source, symbol, currency or last
    #: final day, are not what they were.
    others_changed: bool = False

    @property
    def changed(self) -> bool:
        """Anything a reader of the listing's prices sees is new."""
        return bool(self.inserted or self.updated or self.others_changed)


@dataclass(frozen=True)
class PricedListing:
    """The listing a ticker's prices are served from: its own, or, for a
    ticker with no bars of its own (GOOGM), its company's first listing
    that has some."""

    requested: str
    ticker_id: int
    company_id: int
    ticker: str
    exchange: str
    source: str
    currency: Optional[str]
    first_bar_date: date
    last_bar_date: date
    final_through: Optional[date]
    fetched_at: Optional[datetime]
    #: A digest of the listing's factors, which the refresh rewrites after
    #: the fetch that brought a split or a dividend.
    adjustments: Optional[str]
    #: The company's shares one traded unit stands for, which the daily
    #: ratios divide each close by: what their responses are cached by too.
    ordinary_per_unit: Decimal = Decimal(1)

    @property
    def version(self) -> str:
        """Changes whenever a bar, an action or a factor of the listing
        does: what a response built from it can be cached by."""
        parts = (
            self.ticker_id,
            self.fetched_at.isoformat() if self.fetched_at else "",
            self.last_bar_date,
            self.final_through,
            self.adjustments or "",
        )
        return hashlib.sha1("|".join(map(str, parts)).encode()).hexdigest()[:16]


@dataclass(frozen=True)
class SampledBar:
    """A chart's bar: one trading day, or a week, month, quarter or year
    of them dated by its last trading day."""

    day: date
    open: float
    high: float
    low: float
    close: float
    volume: int


@dataclass(frozen=True)
class LatestClose:
    """A listing's last close, and the one before it on the same share
    count."""

    ticker_id: int
    day: date
    close: float
    previous_day: Optional[date]
    previous_close: Optional[float]


@dataclass(frozen=True)
class PeriodPrice:
    """A ``derived.period_prices`` row: a fiscal quarter, or a year
    (``fiscal_quarter`` 0)."""

    fiscal_year: int
    fiscal_quarter: int
    period_start: date
    period_end: date
    close_date: date
    close: Decimal
    average_close: float
    high: float
    low: float
    volume: int
    trading_days: int
    split_factor: float
    total_factor: float


@dataclass(frozen=True)
class FilingEvent:
    """A periodic report the company filed, as ``core.filings`` holds it."""

    form_type: str
    filing_date: date
    fiscal_period_end: date
    fiscal_year: int
    fiscal_quarter: Optional[int]
    url: Optional[str]


def _factor_column(basis: str) -> Optional[str]:
    if basis not in BASES:
        raise ValueError(f"unknown basis {basis!r}; choose from {BASES}")
    return _FACTOR_COLUMN.get(basis)


def _factor_after(column: str, ticker: str, day: str) -> str:
    """SQL for the factor of a bar on ``day``: the first adjustment of the
    listing dated after it, else 1."""
    return (
        f"coalesce((SELECT a.{column} FROM {ADJUSTMENTS} a WHERE a.ticker_id = "
        f"{ticker} AND a.ex_date > {day} ORDER BY a.ex_date LIMIT 1), 1)"
    )


class PriceOperationsAsync:
    """Read and write one listing's prices at a time."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def _all(self, sql: str, **params: Any) -> list[Any]:
        async with self.engine.connect() as conn:
            return list(await conn.execute(text(sql), params))

    async def tickers(self) -> list[TickerRow]:
        """Every ``core.tickers`` row."""
        rows = await self._all(
            f"SELECT id, company_id, ticker, exchange FROM {TICKERS} "
            "ORDER BY company_id, id"
        )
        return [TickerRow(r.id, r.company_id, r.ticker, r.exchange) for r in rows]

    async def series(self, ticker_id: int) -> Optional[SeriesState]:
        """The listing's series row, if it was ever fetched."""
        rows = await self._all(
            "SELECT ticker_id, source, symbol, currency, first_bar_date, "
            "last_bar_date, final_through, fetched_at, checked_at, status, error "
            f"FROM {SERIES} WHERE ticker_id = :ticker_id",
            ticker_id=ticker_id,
        )
        return SeriesState(*rows[0]) if rows else None

    async def all_series(self) -> dict[int, SeriesState]:
        """Every series row, by ticker id."""
        rows = await self._all(
            "SELECT ticker_id, source, symbol, currency, first_bar_date, "
            "last_bar_date, final_through, fetched_at, checked_at, status, error "
            f"FROM {SERIES} ORDER BY ticker_id"
        )
        return {r.ticker_id: SeriesState(*r) for r in rows}

    @asynccontextmanager
    async def run_lock(self) -> AsyncIterator[bool]:
        """Hold :data:`~filings.core.locks.PRICES_LOCK` for the block where no
        other run holds it; yields whether this one does. A session lock, on
        a connection kept for the block and unlocked before it goes back to
        the pool."""
        async with self.engine.connect() as conn:
            held = bool(
                await conn.scalar(
                    text("SELECT pg_try_advisory_lock(:key)"), {"key": PRICES_LOCK}
                )
            )
            await conn.commit()
            try:
                yield held
            finally:
                if held:
                    await conn.execute(
                        text("SELECT pg_advisory_unlock(:key)"), {"key": PRICES_LOCK}
                    )
                    await conn.commit()

    async def closes(
        self, ticker_id: int, start: Optional[date], end: date
    ) -> dict[date, Decimal]:
        """The stored closes from ``start`` (None: the first) through ``end``."""
        rows = await self._all(
            f"SELECT trade_date, close FROM {BARS} WHERE ticker_id = :ticker_id "
            "AND trade_date >= :start AND trade_date <= :end",
            ticker_id=ticker_id,
            start=start or date.min,
            end=end,
        )
        return {r.trade_date: r.close for r in rows}

    async def actions(self, ticker_id: int) -> list[PriceAction]:
        """The listing's stored splits and dividends, in date order."""
        rows = await self._all(
            "SELECT ex_date, kind, new_shares, old_shares, amount, origin "
            f"FROM {ACTIONS} WHERE ticker_id = :ticker_id ORDER BY ex_date, kind",
            ticker_id=ticker_id,
        )
        return [PriceAction(*r) for r in rows]

    async def store(
        self,
        ticker_id: int,
        *,
        source: str,
        symbol: str,
        currency: Optional[str],
        final_through: Optional[date],
        bars: Sequence[PriceBar],
        actions: Sequence[PriceAction],
        since: Optional[date],
    ) -> Stored:
        """Write a fetch of the listing, in one transaction.

        Bars are inserted or, where they differ, updated; none is deleted.
        ``since`` None is a whole history: ``actions`` replace every stored
        action, the overrides too. A date replaces the provider's actions
        from that day on and keeps the overrides, except one on the day and
        kind of an action written, which the provider now lists itself.

        ``fetched_at`` moves only when the store changed something a reader
        sees (:attr:`Stored.changed`), so it versions the listing's prices;
        ``checked_at`` moves every time.
        """
        async with self.engine.connect() as conn:
            pg: Any = (await conn.get_raw_connection()).driver_connection
            async with pg.transaction():
                state = (
                    "SELECT source, symbol, currency, final_through "
                    f"FROM {SERIES} WHERE ticker_id = $1"
                )
                listed = (
                    "SELECT ex_date, kind, new_shares, old_shares, amount, origin "
                    f"FROM {ACTIONS} WHERE ticker_id = $1"
                )
                state_before = await pg.fetchrow(state, ticker_id)
                actions_before = {tuple(r) for r in await pg.fetch(listed, ticker_id)}
                await pg.execute(
                    f"INSERT INTO {SERIES} AS s (ticker_id, source, symbol, currency, "
                    "final_through, checked_at, status, error) "
                    "VALUES ($1, $2, $3, $4, $5, now(), $6, NULL) "
                    "ON CONFLICT (ticker_id) DO UPDATE SET source = EXCLUDED.source, "
                    "symbol = EXCLUDED.symbol, "
                    "currency = coalesce(EXCLUDED.currency, s.currency), "
                    "final_through = coalesce(EXCLUDED.final_through, s.final_through), "
                    "checked_at = now(), status = EXCLUDED.status, error = NULL",
                    ticker_id,
                    source,
                    symbol,
                    currency,
                    final_through,
                    OK,
                )
                inserted = updated = 0
                if bars:
                    await pg.execute(
                        "CREATE TEMPORARY TABLE price_bars_in (trade_date date, "
                        "open numeric(18,6), high numeric(18,6), low numeric(18,6), "
                        "close numeric(18,6), volume bigint) ON COMMIT DROP"
                    )
                    await pg.copy_records_to_table(
                        "price_bars_in",
                        records=[
                            (b.day, b.open, b.high, b.low, b.close, b.volume)
                            for b in bars
                        ],
                        columns=_BAR_COLUMNS,
                    )
                    written = await pg.fetch(
                        f"INSERT INTO {BARS} AS b (ticker_id, trade_date, open, high, "
                        "low, close, volume) SELECT $1, trade_date, open, high, low, "
                        "close, volume FROM price_bars_in "
                        "ON CONFLICT (ticker_id, trade_date) DO UPDATE SET "
                        "open = EXCLUDED.open, high = EXCLUDED.high, "
                        "low = EXCLUDED.low, close = EXCLUDED.close, "
                        "volume = EXCLUDED.volume "
                        "WHERE (b.open, b.high, b.low, b.close, b.volume) "
                        "IS DISTINCT FROM (EXCLUDED.open, EXCLUDED.high, "
                        "EXCLUDED.low, EXCLUDED.close, EXCLUDED.volume) "
                        "RETURNING xmax = 0 AS inserted",
                        ticker_id,
                    )
                    inserted = sum(1 for r in written if r["inserted"])
                    updated = len(written) - inserted
                if since is None:
                    await pg.execute(
                        f"DELETE FROM {ACTIONS} WHERE ticker_id = $1", ticker_id
                    )
                else:
                    await pg.execute(
                        f"DELETE FROM {ACTIONS} WHERE ticker_id = $1 AND "
                        "((origin = $2 AND ex_date >= $3) OR (ex_date, kind) IN "
                        "(SELECT * FROM unnest($4::date[], $5::text[])))",
                        ticker_id,
                        PROVIDER,
                        since,
                        [a.ex_date for a in actions],
                        [a.kind for a in actions],
                    )
                if actions:
                    await pg.executemany(
                        f"INSERT INTO {ACTIONS} (ticker_id, ex_date, kind, new_shares, "
                        "old_shares, amount, origin) VALUES ($1, $2, $3, $4, $5, $6, $7)",
                        [
                            (
                                ticker_id,
                                a.ex_date,
                                a.kind,
                                a.new_shares,
                                a.old_shares,
                                a.amount,
                                a.origin,
                            )
                            for a in actions
                        ],
                    )
                others_changed = state_before is None or tuple(state_before) != tuple(
                    await pg.fetchrow(state, ticker_id)
                )
                others_changed |= actions_before != {
                    tuple(r) for r in await pg.fetch(listed, ticker_id)
                }
                changed = bool(inserted or updated or others_changed)
                span = await pg.fetchrow(
                    f"UPDATE {SERIES} s SET first_bar_date = b.first, "
                    "last_bar_date = b.last, "
                    "fetched_at = CASE WHEN $2 THEN now() ELSE s.fetched_at END "
                    "FROM (SELECT min(trade_date) AS first, "
                    f"max(trade_date) AS last FROM {BARS} WHERE ticker_id = $1) b "
                    "WHERE s.ticker_id = $1 "
                    "RETURNING s.first_bar_date, s.last_bar_date",
                    ticker_id,
                    changed,
                )
        return Stored(inserted, updated, len(actions), span[0], span[1], others_changed)

    async def mark(
        self, ticker_id: int, *, source: str, symbol: str, status: str, error: str
    ) -> None:
        """Record a fetch that stored nothing: ``failed`` or ``conflict``.
        The bars stored before stay."""
        async with self.engine.begin() as conn:
            await conn.execute(
                text(
                    f"INSERT INTO {SERIES} AS s (ticker_id, source, symbol, "
                    "checked_at, status, error) VALUES (:ticker_id, :source, "
                    ":symbol, now(), :status, :error) "
                    "ON CONFLICT (ticker_id) DO UPDATE SET checked_at = now(), "
                    "status = EXCLUDED.status, error = EXCLUDED.error"
                ),
                dict(
                    ticker_id=ticker_id,
                    source=source,
                    symbol=symbol,
                    status=status,
                    error=error,
                ),
            )

    # --- The charts' reads -------------------------------------------------

    async def listings(self, tickers: Sequence[str]) -> Dict[str, PricedListing]:
        """The listing each of ``tickers`` is served from, by the ticker as
        asked (in capitals); a ticker no company lists, or whose company
        has no bars, is left out."""
        wanted = list(dict.fromkeys(t.strip().upper() for t in tickers if t.strip()))
        if not wanted:
            return {}
        rows = await self._all(
            "SELECT q.requested, l.* FROM unnest(CAST(:tickers AS text[])) "
            "AS q(requested) CROSS JOIN LATERAL (SELECT t.id AS ticker_id, "
            "t.company_id, t.ticker, t.exchange, s.source, s.currency, "
            "s.first_bar_date, s.last_bar_date, s.final_through, s.fetched_at, "
            "(SELECT md5(string_agg(concat_ws(':', a.ex_date, a.split_factor, "
            "a.total_factor), ',' ORDER BY a.ex_date)) "
            f"FROM {ADJUSTMENTS} a WHERE a.ticker_id = t.id) AS adjustments, "
            "s.ordinary_per_unit "
            f"FROM {TICKERS} t JOIN {SERIES} s ON s.ticker_id = t.id "
            "WHERE s.last_bar_date IS NOT NULL AND t.company_id = "
            f"(SELECT company_id FROM {TICKERS} WHERE upper(ticker) = q.requested "
            "ORDER BY id LIMIT 1) "
            "ORDER BY upper(t.ticker) = q.requested DESC, t.id LIMIT 1) l",
            tickers=wanted,
        )
        return {r.requested: PricedListing(*r) for r in rows}

    async def bars(
        self, ticker_id: int, start: date, end: date, unit: str, basis: str
    ) -> list[SampledBar]:
        """The listing's bars from ``start`` through ``end`` on ``basis``,
        one per ``unit``: a day's bar as traded times its factor, rolled up
        to the first open, the highest high, the lowest low, the last close
        and the volume summed, the volume on today's share count."""
        if unit not in UNITS:
            raise ValueError(f"unknown unit {unit!r}; choose from {UNITS}")
        column = _factor_column(basis)
        if column is None:
            factor = split = "1::float8"
        else:
            # Each bar's factor is looked up once, by binary search over the
            # ex-dates; materialized, so the roll-up does not repeat it.
            at = "[width_bucket(b.trade_date, f.bounds) + 1], 1)"
            factor, split = f"coalesce(f.k{at}", f"coalesce(f.s{at}"
        rows = await self._all(
            "WITH f AS MATERIALIZED (SELECT array_agg(ex_date ORDER BY ex_date) "
            "AS bounds, array_agg(split_factor ORDER BY ex_date) AS s, "
            f"array_agg({column or 'split_factor'} ORDER BY ex_date) AS k "
            f"FROM {ADJUSTMENTS} WHERE ticker_id = :ticker_id), "
            "b AS MATERIALIZED (SELECT b.trade_date, "
            "date_trunc(CAST(:unit AS text), b.trade_date::timestamp)::date "
            "AS bucket, b.open::float8 AS open, b.high::float8 AS high, "
            "b.low::float8 AS low, b.close::float8 AS close, b.volume, "
            f"{factor} AS k, {split} AS s FROM {BARS} b, f "
            "WHERE b.ticker_id = :ticker_id "
            "AND b.trade_date BETWEEN :start AND :end) "
            + (
                "SELECT trade_date, open * k, high * k, low * k, close * k, "
                "round(volume / s)::bigint FROM b ORDER BY trade_date"
                if unit == "day"
                else "SELECT max(trade_date), "
                "(array_agg(open * k ORDER BY trade_date))[1], max(high * k), "
                "min(low * k), (array_agg(close * k ORDER BY trade_date DESC))[1], "
                "round(sum(volume / s))::bigint FROM b GROUP BY bucket "
                "ORDER BY bucket"
            ),
            ticker_id=ticker_id,
            start=start,
            end=end,
            unit=unit,
        )
        return [SampledBar(*r) for r in rows]

    async def previous_close(
        self, ticker_id: int, before: date, basis: str
    ) -> Optional[float]:
        """The close of the listing's last bar before ``before``, on
        ``basis``: what a chart's change over its window is measured from."""
        column = _factor_column(basis)
        factor = (
            "1"
            if column is None
            else _factor_after(column, "b.ticker_id", "b.trade_date")
        )
        rows = await self._all(
            f"SELECT b.close::float8 * {factor} FROM {BARS} b "
            "WHERE b.ticker_id = :ticker_id AND b.trade_date < :before "
            "ORDER BY b.trade_date DESC LIMIT 1",
            ticker_id=ticker_id,
            before=before,
        )
        return rows[0][0] if rows else None

    async def latest(self, ticker_ids: Sequence[int]) -> Dict[int, LatestClose]:
        """Each listing's last close as traded, and the close before it on
        the last one's share count, so a split between them is no change."""
        ids = list(dict.fromkeys(ticker_ids))
        if not ids:
            return {}
        previous = _factor_after("split_factor", "l.ticker_id", "prev.trade_date")
        last = _factor_after("split_factor", "l.ticker_id", "last.trade_date")
        rows = await self._all(
            "SELECT l.ticker_id, last.trade_date, last.close::float8, "
            f"prev.trade_date, prev.close::float8 * {previous} / {last} "
            "FROM unnest(CAST(:ids AS int[])) AS l(ticker_id) "
            "CROSS JOIN LATERAL (SELECT trade_date, close "
            f"FROM {BARS} b WHERE b.ticker_id = l.ticker_id "
            "ORDER BY trade_date DESC LIMIT 1) last "
            "LEFT JOIN LATERAL (SELECT trade_date, close "
            f"FROM {BARS} b WHERE b.ticker_id = l.ticker_id "
            "AND b.trade_date < last.trade_date "
            "ORDER BY trade_date DESC LIMIT 1) prev ON true",
            ids=ids,
        )
        return {r[0]: LatestClose(*r) for r in rows}

    async def set_units(self, units: Mapping[int, Decimal]) -> set[int]:
        """Set each listing's ``ordinary_per_unit`` (ticker id to the
        company's shares one traded unit stands for), where its series row
        exists and holds another; returns the ticker ids changed."""
        if not units:
            return set()
        ids = sorted(units)
        async with self.engine.begin() as conn:
            rows = await conn.execute(
                text(
                    f"UPDATE {SERIES} AS s SET ordinary_per_unit = u.units "
                    "FROM unnest(CAST(:ids AS integer[]), CAST(:units AS numeric[])) "
                    "AS u(ticker_id, units) "
                    "WHERE s.ticker_id = u.ticker_id "
                    "AND s.ordinary_per_unit <> u.units RETURNING s.ticker_id"
                ),
                {"ids": ids, "units": [units[i] for i in ids]},
            )
            return {r[0] for r in rows}

    async def ratio_reads(self, company_ids: Sequence[int]) -> Dict[int, str]:
        """A hash per company of what its ratios read of the prices: its
        listings' symbols, currencies and shares per unit, actions, split
        factors and period prices, and the exchange rates its ratio inputs
        convert them by on the days they read (a period's close, a
        dividend's ex-date). ``make prices-ingest`` refreshes the ratios
        of a company whose hash a run moved, and of no other: a new bar or
        rate inside an open fiscal period changes none of them
        (docs/ratios.md, section 8)."""
        if not company_ids:
            return {}
        rows = await self._all(
            "WITH listing AS (SELECT t.company_id, t.id, t.ticker, s.currency, "
            "s.ordinary_per_unit "
            f"FROM {TICKERS} t LEFT JOIN {SERIES} s ON s.ticker_id = t.id "
            "WHERE t.company_id = ANY(:ids)), "
            # The currencies the company's inputs are in, beside the listings'.
            "currencies AS (SELECT DISTINCT company_id, currency "
            f"FROM {RATIO_INPUTS} WHERE company_id = ANY(:ids) "
            "AND currency IS NOT NULL AND currency <> 'USD' "
            "UNION SELECT company_id, currency FROM listing "
            "WHERE currency IS NOT NULL AND currency <> 'USD'), "
            "read_days AS (SELECT l.company_id, p.close_date AS day "
            f"FROM listing l JOIN {PERIOD_PRICES} p ON p.ticker_id = l.id "
            "UNION SELECT l.company_id, a.ex_date "
            f"FROM listing l JOIN {ACTIONS} a ON a.ticker_id = l.id "
            "WHERE a.kind = 'dividend'), "
            "parts AS ("
            "SELECT l.company_id, concat_ws('|', 'l', l.id, l.ticker, l.currency, "
            "l.ordinary_per_unit) AS part "
            "FROM listing l "
            "UNION ALL SELECT c.company_id, concat_ws('|', 'r', c.currency, d.day, "
            "r.rate_date, r.units_per_usd) "
            "FROM currencies c JOIN read_days d ON d.company_id = c.company_id "
            "CROSS JOIN LATERAL (SELECT rate_date, units_per_usd "
            f"FROM {RATES} WHERE currency = c.currency AND rate_date <= d.day "
            f"AND rate_date >= d.day - {LOOKBACK_DAYS} "
            "ORDER BY rate_date DESC LIMIT 1) r "
            "UNION ALL SELECT l.company_id, concat_ws('|', 'a', a.ticker_id, a.ex_date, "
            "a.kind, a.new_shares, a.old_shares, a.amount, a.origin) "
            f"FROM listing l JOIN {ACTIONS} a ON a.ticker_id = l.id "
            "UNION ALL SELECT l.company_id, concat_ws('|', 'f', f.ticker_id, f.ex_date, "
            "f.split_factor) "
            f"FROM listing l JOIN {ADJUSTMENTS} f ON f.ticker_id = l.id "
            "UNION ALL SELECT l.company_id, concat_ws('|', 'p', p.ticker_id, "
            "p.fiscal_year, p.fiscal_quarter, p.period_start, p.period_end, "
            "p.close_date, p.close, p.split_factor) "
            f"FROM listing l JOIN {PERIOD_PRICES} p ON p.ticker_id = l.id) "
            "SELECT company_id, md5(string_agg(part, ',' ORDER BY part)) "
            "FROM parts GROUP BY company_id",
            ids=list(company_ids),
        )
        return {r[0]: r[1] for r in rows}

    # --- The fiscal link ---------------------------------------------------

    async def periods(self, ticker_id: int, yearly: bool) -> list[PeriodPrice]:
        """The listing's prices per closed fiscal quarter, or per year."""
        rows = await self._all(
            "SELECT fiscal_year, fiscal_quarter, period_start, period_end, "
            "close_date, close, average_close, high, low, volume, trading_days, "
            f"split_factor, total_factor FROM {PERIOD_PRICES} "
            "WHERE ticker_id = :ticker_id AND (fiscal_quarter = 0) = :yearly "
            "ORDER BY fiscal_year, fiscal_quarter",
            ticker_id=ticker_id,
            yearly=yearly,
        )
        return [PeriodPrice(*r) for r in rows]

    async def calendar(self, company_id: int) -> Optional[FiscalCalendar]:
        """The company's fiscal calendar, from its periodic reports."""
        async with self.engine.connect() as conn:
            pg: Any = (await conn.get_raw_connection()).driver_connection
            return await calendar_from_db(pg, company_id)

    async def filings(self, company_id: int) -> list[FilingEvent]:
        """The company's periodic reports, a shell's left out, by date."""
        rows = await self._all(
            "SELECT form_type, filing_date, fiscal_period_end, fiscal_year, "
            f"fiscal_quarter, public_url FROM {FILINGS} "
            "WHERE company_id = :company_id AND NOT is_shell "
            "AND form_type = ANY(:forms) ORDER BY filing_date, id",
            company_id=company_id,
            forms=list(PERIODIC_FORMS),
        )
        return [FilingEvent(*r) for r in rows]

    async def release_documents(self, company_id: int) -> dict[date, str]:
        """The URL of the company's first EDGAR 8-K or 6-K document of each
        day, a release or letter before its exhibits: what its earnings
        releases are dated by."""
        rows = await self._all(
            "SELECT DISTINCT ON (published_date) published_date, url "
            f"FROM {DOCUMENTS} WHERE company_id = :company_id AND source = 'edgar' "
            "AND (form_type LIKE '8-K%' OR form_type LIKE '6-K%') "
            "ORDER BY published_date, document_type NOT IN ('release', 'letter'), id",
            company_id=company_id,
        )
        return {r.published_date: r.url for r in rows}

    async def release_prints(
        self, company_id: int
    ) -> dict[date, frozenset[QuarterPrint]]:
        """The columns of a quarter the company's EDGAR 8-K and 6-K
        documents print, by day: what tells its results release from the
        other releases filed after a quarter's end."""
        rows = await self._all(prints_sql(":company_id"), company_id=company_id)
        return by_day([tuple(r) for r in rows])
