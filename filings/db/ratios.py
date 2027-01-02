"""Read the period ratios and the inputs they are computed from, and the
daily market ratios, for the API (docs/ratios.md, section 9).

A daily ratio is computed in the query, as ``/prices`` computes a bar: each
bar takes the base in effect that day, the latest ``valuation_bases`` row
on or before it, found by binary search over their days; its close is put
on today's share count by that row's ``split_factor`` and divided by the
row's bases. The factor is the bases' own splits (``stock_splits``, on the
provider's ex-dates), not the price charts' ``price_adjustments``, whose
list can hold what is no share count (a spin-off). A close is also
divided by the shares one traded unit stands for (``ordinary_per_unit``)
and, where the bases are in another currency than the listing's (TSMC's
ADS beside its statements in TWD), converted by the USD rates of its own
day, the latest within ``LOOKBACK_DAYS`` (:func:`_price`): a day the rates
do not reach has no value. The forward ratios take the forward base in
effect that day the same way, the latest ``forward_bases`` row on or
before it (:func:`_forward`): the close on the estimates' share count by
its own ``split_factor``, over the consensus, its twelve months blended
by the share of the next fiscal year still ahead on the bar's day (docs/
estimates.md, section 12). Only the ratios asked for are selected, each
from the SQL expression the catalog holds beside its formula
(``Ratio.daily``), over the close ``p``, the base's columns and the
forward ones; the caller passes them in, since the storage layer does not
read the catalog. Nothing is stored per day.
"""

from __future__ import annotations

import re
from datetime import date
from typing import Any, Callable, Optional, Sequence

from sqlalchemy import bindparam, text
from sqlalchemy.ext.asyncio import AsyncEngine

from ..exchange_rates import LOOKBACK_DAYS
from ..pg_schemas import qualified

PERIOD_RATIOS = qualified("period_ratios")
RATIO_INPUTS = qualified("ratio_inputs")
VALUATION_BASES = qualified("valuation_bases")
FORWARD_BASES = qualified("forward_bases")
BARS = qualified("price_bars")
SERIES = qualified("price_series")
RATES = qualified("usd_exchange_rates")

#: The columns of a base a daily expression may name, beside the close ``p``.
BASE_COLUMNS = (
    "shares",
    "eps_ttm",
    "dividends_ttm",
    "revenue_ttm",
    "net_income_ttm",
    "ebit_ttm",
    "ebitda_ttm",
    "fcf_ttm",
    "ocf_ttm",
    "repurchases_ttm",
    "equity",
    "tangible_equity",
    "total_debt",
    "cash_and_investments",
    "noncontrolling_interest",
)
#: The forward columns a daily expression may name, from the forward base
#: in effect that day (``derived.forward_bases``, :func:`_forward`): ``pf``
#: the close on the estimates' share count; the consensus EPS of ``fy1``,
#: ``fy2``, the year before and the next twelve months, in the listing's
#: currency per traded unit; the same of revenue, in the bases' currency;
#: and the expected EPS growth, a fraction.
FORWARD_COLUMNS = (
    "pf",
    "eps_fy1",
    "eps_fy2",
    "eps_year_ago",
    "eps_ntm",
    "revenue_fy1",
    "revenue_fy2",
    "revenue_year_ago",
    "revenue_ntm",
    "eps_growth",
)
#: The forward base's columns the query reads, as arrays by day.
_FORWARD_FIELDS = (
    "split_factor",
    "fy1_start",
    "fy1_end",
    "eps_currency",
    "eps_fy1",
    "eps_fy2",
    "eps_year_ago",
    "eps_growth_far",
    "eps_growth_long_term",
    "revenue_currency",
    "revenue_fy1",
    "revenue_fy2",
    "revenue_year_ago",
)
#: What a roll-up may be by (``date_trunc``'s units).
UNITS = ("day", "week", "month", "quarter", "year")
#: The names a daily expression may hold: the close, a base's columns,
#: SQL's own words and numbers.
_ALLOWED = frozenset(
    {"p", *BASE_COLUMNS, *FORWARD_COLUMNS, "case", "when", "then", "end", "else", "and"}
)


def _checked(expressions: Sequence[tuple[str, str]]) -> list[tuple[str, str]]:
    """The (key, SQL) pairs, refused where a key is no identifier or an
    expression names anything but the close and a base's columns."""
    out = []
    for key, sql in expressions:
        if not re.fullmatch(r"[a-z][a-z0-9_]*", key):
            raise ValueError(f"not a ratio key: {key!r}")
        names = {w.lower() for w in re.findall(r"[A-Za-z_][A-Za-z0-9_]*", sql)}
        if names - _ALLOWED or ";" in sql or "--" in sql:
            raise ValueError(f"{key}: the expression names {sorted(names - _ALLOWED)}")
        out.append((key, sql))
    return out


def _rate(currency: str, day: str) -> str:
    """SQL for the USD rate of ``currency`` on ``day``: 1 for the dollar,
    else the latest stored on or before it within ``LOOKBACK_DAYS``."""
    return (
        f"(CASE WHEN {currency} = 'USD' THEN 1.0 ELSE (SELECT units_per_usd::float8 "
        f"FROM {RATES} WHERE currency = {currency} AND rate_date <= {day} "
        f"AND rate_date >= {day} - {LOOKBACK_DAYS} "
        "ORDER BY rate_date DESC LIMIT 1) END)"
    )


def _price(close: str, factor: str, currency: str, day: str) -> str:
    """SQL for ``p``: a close on today's share count (``factor``), per share
    the statements count (``s.units``) and in the bases' ``currency``
    (``s.currency`` is the listing's)."""
    return (
        f"{close} * {factor}::float8 / s.units * (CASE WHEN {currency} IS NULL "
        f"OR {currency} = s.currency THEN 1.0 ELSE {_rate(currency, day)} "
        f"/ {_rate('s.currency', day)} END)"
    )


def _forward(col: Callable[[str], str], close: str, day: str, target: str) -> str:
    """SQL for the forward columns (:data:`FORWARD_COLUMNS`) of a bar, where
    ``col`` names a column of the forward base in effect, ``close`` and
    ``day`` the bar's, and ``target`` the bases' currency.

    An estimate that names no currency is in the listing's (``s``). EPS is
    put in the listing's currency, so a forward P/E divides two figures per
    traded unit; revenue in the bases', which market capitalisation is in;
    each at the rates of the bar's day. The next twelve months blend
    ``fy1`` and ``fy2`` by the share of ``fy1`` still ahead that day, as
    :func:`filings.market.estimates.forward.ahead_share` does."""
    eps_in = f"coalesce({col('eps_currency')}, s.currency)"
    revenue_in = f"coalesce({col('revenue_currency')}, s.currency)"
    revenue_to = f"coalesce({target}, {revenue_in})"
    eps = (
        f"(CASE WHEN {eps_in} = s.currency THEN 1.0 ELSE "
        f"{_rate('s.currency', day)} / {_rate(eps_in, day)} END)"
    )
    revenue = (
        f"(CASE WHEN {revenue_in} = {revenue_to} THEN 1.0 ELSE "
        f"{_rate(revenue_to, day)} / {_rate(revenue_in, day)} END)"
    )
    length = f"coalesce(nullif({col('fy1_end')} - {col('fy1_start')}, 0), 365)"
    share = f"greatest(0.0, least(1.0, ({col('fy1_end')} - {day})::float8 / {length}))"

    def figure(name: str) -> str:
        return f"{col(name)}::float8"

    def ntm(first: str, second: str) -> str:
        return (
            f"(CASE WHEN {share} >= 1 THEN {figure(first)} WHEN {share} <= 0 "
            f"THEN {figure(second)} ELSE {figure(first)} * {share} "
            f"+ {figure(second)} * (1 - {share}) END)"
        )

    return ", ".join(
        (
            f"{close} * {figure('split_factor')} AS pf",
            f"{figure('eps_fy1')} * {eps} AS eps_fy1",
            f"{figure('eps_fy2')} * {eps} AS eps_fy2",
            f"{figure('eps_year_ago')} * {eps} AS eps_year_ago",
            f"{ntm('eps_fy1', 'eps_fy2')} * {eps} AS eps_ntm",
            f"{figure('revenue_fy1')} * {revenue} AS revenue_fy1",
            f"{figure('revenue_fy2')} * {revenue} AS revenue_fy2",
            f"{figure('revenue_year_ago')} * {revenue} AS revenue_year_ago",
            f"{ntm('revenue_fy1', 'revenue_fy2')} * {revenue} AS revenue_ntm",
            f"coalesce({figure('eps_growth_far')}, "
            f"{figure('eps_growth_long_term')}) AS eps_growth",
        )
    )


def _listing(ticker: str) -> str:
    """SQL for ``s``: the listing's currency and shares per unit."""
    return (
        "(SELECT upper(coalesce(currency, 'USD')) AS currency, "
        f"ordinary_per_unit::float8 AS units FROM {SERIES} WHERE ticker_id = {ticker})"
    )


def _on_a_day(ticker: str, day: str, basis: str) -> str:
    """SQL for the close ``p`` of each bar, the base in effect that day and
    the forward base in effect that day, as a FROM item named ``x``: ``v``
    the bases and ``f`` the forward bases as arrays, ``d`` each bar with
    the index of its base and of its forward base (0 before the first,
    where their columns are null)."""
    bases = ", ".join(
        f"array_agg({c} ORDER BY effective_date) AS {c}"
        for c in ("split_factor", "currency", *BASE_COLUMNS)
    )
    forward = ", ".join(
        f"array_agg({c} ORDER BY effective_date) AS {c}" for c in _FORWARD_FIELDS
    )
    columns = ", ".join(f"v.{c}[d.i]::float8 AS {c}" for c in BASE_COLUMNS)
    price = _price("d.close", "v.split_factor[d.i]", "v.currency[d.i]", "d.trade_date")
    ahead = _forward(
        lambda c: f"f.{c}[d.j]", "d.close", "d.trade_date", "v.currency[d.i]"
    )
    return (
        "(WITH v AS MATERIALIZED (SELECT array_agg(effective_date ORDER BY "
        f"effective_date) AS bounds, {bases} FROM {VALUATION_BASES} "
        f"WHERE ticker_id = {ticker} AND basis = {basis}), "
        "f AS MATERIALIZED (SELECT array_agg(effective_date ORDER BY "
        f"effective_date) AS bounds, {forward} FROM {FORWARD_BASES} "
        f"WHERE ticker_id = {ticker}), "
        f"s AS MATERIALIZED {_listing(ticker)}, "
        "d AS MATERIALIZED (SELECT b.trade_date, b.close::float8 AS close, "
        "width_bucket(b.trade_date, v.bounds) AS i, "
        "width_bucket(b.trade_date, f.bounds) AS j "
        f"FROM {BARS} b, v, f WHERE b.ticker_id = {ticker} AND {day}) "
        f"SELECT d.trade_date, {price} AS p, "
        f"{columns}, {ahead} FROM d, v, f, s) x"
    )


def _years(
    clauses: list[str],
    params: dict[str, Any],
    start: Optional[int],
    end: Optional[int],
) -> None:
    if start is not None:
        clauses.append("fiscal_year >= :start")
        params["start"] = start
    if end is not None:
        clauses.append("fiscal_year <= :end")
        params["end"] = end


class RatiosOperationsAsync:
    """``period_ratios`` and ``ratio_inputs`` for one company."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def get_period_ratios(
        self,
        company_id: int,
        granularity: str,
        ratios: Sequence[str],
        fiscal_year_start: Optional[int] = None,
        fiscal_year_end: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        """The company's rows of these ratios at one granularity, by ratio
        and period."""
        clauses = [
            "company_id = :company_id",
            "granularity = :granularity",
            "ratio IN :ratios",
        ]
        params: dict[str, Any] = {
            "company_id": company_id,
            "granularity": granularity,
            "ratios": list(ratios),
        }
        _years(clauses, params, fiscal_year_start, fiscal_year_end)
        sql = text(
            "SELECT ratio, fiscal_year, fiscal_quarter, period_end, value, "
            "original_value, numerator, denominator, original_numerator, "
            "original_denominator, currency, approximate "
            f"FROM {PERIOD_RATIOS} WHERE {' AND '.join(clauses)} "
            "ORDER BY ratio, fiscal_year, fiscal_quarter"
        ).bindparams(bindparam("ratios", expanding=True))
        async with self.engine.connect() as conn:
            result = await conn.execute(sql, params)
            return [dict(r._mapping) for r in result]

    async def rates_version(
        self, currencies: Sequence[str], start: date, end: date
    ) -> str:
        """A digest of the stored USD rates of ``currencies`` the daily
        ratios from ``start`` through ``end`` convert by, for the ETag: H.10
        replaces a week's Yahoo rates without a new bar."""
        codes = sorted({c for c in currencies if c and c != "USD"})
        if not codes:
            return ""
        sql = text(
            "SELECT coalesce(md5(string_agg(concat_ws('|', currency, rate_date, "
            "units_per_usd), ',' ORDER BY currency, rate_date)), '') "
            f"FROM {RATES} WHERE currency = ANY(:codes) "
            f"AND rate_date BETWEEN CAST(:start AS date) - {LOOKBACK_DAYS} AND :end"
        )
        async with self.engine.connect() as conn:
            return str(
                await conn.scalar(sql, {"codes": codes, "start": start, "end": end})
            )

    async def forward_bases(self, ticker_id: int) -> list[dict[str, Any]]:
        """The listing's forward bases by day: what its ETag digests, since
        a consensus moves the forward ratios without a new bar."""
        sql = text(
            f"SELECT effective_date, as_of, {', '.join(_FORWARD_FIELDS)} "
            f"FROM {FORWARD_BASES} WHERE ticker_id = :ticker_id "
            "ORDER BY effective_date"
        )
        async with self.engine.connect() as conn:
            result = await conn.execute(sql, {"ticker_id": ticker_id})
            return [dict(r._mapping) for r in result]

    async def bases(self, ticker_id: int, basis: str) -> list[dict[str, Any]]:
        """The listing's valuation bases on ``basis``, by day: the steps a
        daily chart marks, and what its ETag digests."""
        sql = text(
            "SELECT effective_date, fiscal_year, fiscal_quarter, currency, "
            f"split_factor, approximate_fields, {', '.join(BASE_COLUMNS)} "
            f"FROM {VALUATION_BASES} "
            "WHERE ticker_id = :ticker_id AND basis = :basis "
            "ORDER BY effective_date"
        )
        async with self.engine.connect() as conn:
            result = await conn.execute(sql, {"ticker_id": ticker_id, "basis": basis})
            return [dict(r._mapping) for r in result]

    async def daily(
        self,
        ticker_id: int,
        basis: str,
        start: date,
        end: date,
        unit: str,
        expressions: Sequence[tuple[str, str]],
    ) -> list[tuple[Any, ...]]:
        """The listing's ratios from ``start`` through ``end``, one row per
        ``unit``: the day, then each expression's value on the last bar of
        the unit, as ``/prices`` dates a rolled-up bar. A day before the
        first base, or whose denominator is not positive, is null."""
        if unit not in UNITS:
            raise ValueError(f"unknown unit {unit!r}; choose from {UNITS}")
        pairs = _checked(expressions)
        if not pairs:
            return []
        source = _on_a_day(
            ":ticker_id", "b.trade_date BETWEEN :start AND :end", ":basis"
        )
        if unit == "day":
            values = ", ".join(f"{sql} AS {key}" for key, sql in pairs)
            sql = f"SELECT trade_date, {values} FROM {source} ORDER BY trade_date"
        else:
            values = ", ".join(
                f"(array_agg({sql} ORDER BY trade_date DESC))[1] AS {key}"
                for key, sql in pairs
            )
            sql = (
                f"SELECT max(trade_date), {values} FROM {source} "
                "GROUP BY date_trunc(CAST(:unit AS text), trade_date::timestamp) "
                "ORDER BY 1"
            )
        params = {
            "ticker_id": ticker_id,
            "basis": basis,
            "start": start,
            "end": end,
            "unit": unit,
        }
        async with self.engine.connect() as conn:
            result = await conn.execute(text(sql), params)
            return [tuple(r) for r in result]

    async def daily_stats(
        self,
        ticker_id: int,
        basis: str,
        start: date,
        end: date,
        expressions: Sequence[tuple[str, str]],
    ) -> dict[str, dict[str, Optional[float]]]:
        """Each ratio's minimum, maximum, mean, median and first and third
        quartiles over the window's days, and the percentile of its last
        value among them: the share of the window's days on which it was no
        higher. The quartiles bound the middle half of the days, which a
        spike (a P/E whose earnings neared zero) moves no more than the
        median."""
        pairs = _checked(expressions)
        if not pairs:
            return {}
        source = _on_a_day(
            ":ticker_id", "b.trade_date BETWEEN :start AND :end", ":basis"
        )
        values = ", ".join(f"{sql} AS {key}" for key, sql in pairs)
        last = ", ".join(
            f"(array_agg({k} ORDER BY trade_date DESC) FILTER "
            f"(WHERE {k} IS NOT NULL))[1] AS {k}"
            for k, _ in pairs
        )
        aggregates = ", ".join(
            f"min(y.{k}), max(y.{k}), avg(y.{k}), "
            f"percentile_cont(0.5) WITHIN GROUP (ORDER BY y.{k}), "
            f"percentile_cont(0.25) WITHIN GROUP (ORDER BY y.{k}), "
            f"percentile_cont(0.75) WITHIN GROUP (ORDER BY y.{k}), "
            f"100.0 * count(*) FILTER (WHERE y.{k} <= l.{k}) "
            f"/ nullif(count(y.{k}), 0)"
            for k, _ in pairs
        )
        sql = (
            f"WITH y AS MATERIALIZED (SELECT trade_date, {values} FROM {source}), "
            f"l AS (SELECT {last} FROM y) "
            f"SELECT {aggregates} FROM y, l"
        )
        params = {"ticker_id": ticker_id, "basis": basis, "start": start, "end": end}
        async with self.engine.connect() as conn:
            row = (await conn.execute(text(sql), params)).one()
        names = ("min", "max", "mean", "median", "p25", "p75", "percentile")
        width = len(names)
        return {
            key: {
                name: None if v is None else float(v)
                for name, v in zip(names, row[n * width : (n + 1) * width])
            }
            for n, (key, _) in enumerate(pairs)
        }

    async def latest(
        self,
        ticker_ids: Sequence[int],
        basis: str,
        expressions: Sequence[tuple[str, str]],
    ) -> dict[int, dict[str, Any]]:
        """Each listing's ratios on its last bar: the day, the base's period
        and the fields of it read from a stand-in (``approximate_fields``),
        and each expression's value."""
        ids = list(dict.fromkeys(ticker_ids))
        pairs = _checked(expressions)
        if not ids:
            return {}
        values = "".join(f", {sql} AS {key}" for key, sql in pairs)
        columns = ", ".join(f"v.{c}::float8 AS {c}" for c in BASE_COLUMNS)
        ahead = _forward(
            lambda c: f"fb.{c}", "last.close::float8", "last.trade_date", "v.currency"
        )
        sql = (
            "SELECT ticker_id, trade_date, fiscal_year, fiscal_quarter, "
            f"currency, approximate_fields{values} FROM (SELECT l.ticker_id, "
            "last.trade_date, "
            f"{_price('last.close::float8', 'v.split_factor', 'v.currency', 'last.trade_date')} "
            "AS p, coalesce(v.currency, s.currency) AS currency, "
            "v.fiscal_year, v.fiscal_quarter, "
            "coalesce(v.approximate_fields, CAST('{}' AS text[])) "
            f"AS approximate_fields, {columns}, {ahead} "
            "FROM unnest(CAST(:ids AS int[])) AS l(ticker_id) "
            "CROSS JOIN LATERAL (SELECT trade_date, close "
            f"FROM {BARS} b WHERE b.ticker_id = l.ticker_id "
            "ORDER BY trade_date DESC LIMIT 1) last "
            f"CROSS JOIN LATERAL {_listing('l.ticker_id')} s "
            f"LEFT JOIN LATERAL (SELECT * FROM {VALUATION_BASES} vb "
            "WHERE vb.ticker_id = l.ticker_id AND vb.basis = :basis "
            "AND vb.effective_date <= last.trade_date "
            "ORDER BY vb.effective_date DESC LIMIT 1) v ON true "
            f"LEFT JOIN LATERAL (SELECT * FROM {FORWARD_BASES} f "
            "WHERE f.ticker_id = l.ticker_id "
            "AND f.effective_date <= last.trade_date "
            "ORDER BY f.effective_date DESC LIMIT 1) fb ON true) x"
        )
        async with self.engine.connect() as conn:
            result = await conn.execute(text(sql), {"ids": ids, "basis": basis})
            return {r[0]: dict(r._mapping) for r in result}

    async def latest_period_ratios(
        self, company_ids: Sequence[int], granularity: str, ratios: Sequence[str]
    ) -> list[dict[str, Any]]:
        """Each company's last period with a value of each ratio at one
        granularity."""
        ids = list(dict.fromkeys(company_ids))
        if not ids or not ratios:
            return []
        sql = text(
            "SELECT DISTINCT ON (company_id, ratio) company_id, ratio, "
            "fiscal_year, fiscal_quarter, period_end, value, original_value, "
            f"currency, approximate FROM {PERIOD_RATIOS} "
            "WHERE company_id IN :ids AND granularity = :granularity "
            "AND ratio IN :ratios AND value IS NOT NULL "
            "ORDER BY company_id, ratio, fiscal_year DESC, fiscal_quarter DESC"
        ).bindparams(
            bindparam("ids", expanding=True), bindparam("ratios", expanding=True)
        )
        async with self.engine.connect() as conn:
            result = await conn.execute(
                sql, {"ids": ids, "granularity": granularity, "ratios": list(ratios)}
            )
            return [dict(r._mapping) for r in result]

    async def get_inputs(
        self,
        company_id: int,
        inputs: Sequence[str],
        fiscal_year_start: Optional[int] = None,
        fiscal_year_end: Optional[int] = None,
    ) -> list[dict[str, Any]]:
        """The company's rows of these inputs, every granularity: what a
        ratio's components are read from."""
        clauses = ["company_id = :company_id", "input IN :inputs"]
        params: dict[str, Any] = {"company_id": company_id, "inputs": list(inputs)}
        _years(clauses, params, fiscal_year_start, fiscal_year_end)
        sql = text(
            "SELECT input, granularity, fiscal_year, fiscal_quarter, period_end, "
            "value, original_value, currency, source, original_source, "
            "source_url, source_quote, approximate "
            f"FROM {RATIO_INPUTS} WHERE {' AND '.join(clauses)}"
        ).bindparams(bindparam("inputs", expanding=True))
        async with self.engine.connect() as conn:
            result = await conn.execute(sql, params)
            return [dict(r._mapping) for r in result]
