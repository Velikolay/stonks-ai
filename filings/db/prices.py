"""The price store: ``raw.price_series``, ``raw.price_bars`` and
``raw.price_actions`` (docs/market-data.md).

A listing's bars and actions are written in one transaction with its
series row: a bar copied into a temporary table and upserted, so the same
statement stores twelve thousand bars or one, and a bar that did not
change is not rewritten.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from typing import Any, Optional, Sequence

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

from ..models.prices import PROVIDER, PriceAction, PriceBar
from ..pg_schemas import qualified

SERIES = qualified("price_series")
BARS = qualified("price_bars")
ACTIONS = qualified("price_actions")
TICKERS = qualified("tickers")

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
        """
        async with self.engine.connect() as conn:
            pg: Any = (await conn.get_raw_connection()).driver_connection
            async with pg.transaction():
                await pg.execute(
                    f"INSERT INTO {SERIES} AS s (ticker_id, source, symbol, currency, "
                    "final_through, fetched_at, checked_at, status, error) "
                    "VALUES ($1, $2, $3, $4, $5, now(), now(), $6, NULL) "
                    "ON CONFLICT (ticker_id) DO UPDATE SET source = EXCLUDED.source, "
                    "symbol = EXCLUDED.symbol, "
                    "currency = coalesce(EXCLUDED.currency, s.currency), "
                    "final_through = coalesce(EXCLUDED.final_through, s.final_through), "
                    "fetched_at = now(), checked_at = now(), "
                    "status = EXCLUDED.status, error = NULL",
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
                span = await pg.fetchrow(
                    f"UPDATE {SERIES} s SET first_bar_date = b.first, "
                    "last_bar_date = b.last FROM (SELECT min(trade_date) AS first, "
                    f"max(trade_date) AS last FROM {BARS} WHERE ticker_id = $1) b "
                    "WHERE s.ticker_id = $1 "
                    "RETURNING s.first_bar_date, s.last_bar_date",
                    ticker_id,
                )
        return Stored(inserted, updated, len(actions), span[0], span[1])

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
