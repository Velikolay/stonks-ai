"""The market inputs: what a ratio reads of the company's prices
(docs/ratios.md, section 3, Market ratios).

They are read from the company's first priced listing (the lowest ticker
id among its period prices), for every priced company, and never from
``ratio-input-sources.csv``:

- ``price``: the close on the period's last trading day, on today's share
  count, at each fiscal quarter's end and year's end.
- ``market_cap``: that close times shares outstanding at the period's end,
  on each basis the share count has.
- ``dividends_per_share``: the cash dividends per share the listing went
  ex in the period, each on today's share count, with its trailing twelve
  months. A dividend is per share of the day before its ex-date, so it is
  put on today's count by that day's split factor, a split of the same day
  included (filings/market/prices/adjust.py).

"Today's share count" is the one the bases divide by, the splits the
splits pipeline applies (``stock_splits``), each on the day the provider
lists it (:func:`valuation_splits`): a close as traded and a dividend as
paid are put on it as the inputs' per-share figures are (section 5), so a
P/E is as traded on every day. The provider's own factors are the price
charts', for returns, and can hold what is no share count: S&P Global's
2026 spin-off of Mobility, which it lists as a 1057:1000 split and which
put every earlier close 5.4% low beside its EPS.

A price is put on one share the statements count, in the currency they
report in: a close is divided by the shares one traded unit stands for
(``ordinary_per_unit``, five for TSMC's ADS) and converted by the USD
rates of its day (:class:`Rates`), so TSMC's ADS close in US dollars is a
share's price in TWD beside its EPS in TWD, and a dividend is converted
on its ex-date. A day the rates do not reach within ``LOOKBACK_DAYS``
keeps the listing's currency, where a ratio across two currencies has no
value (docs/ratios.md, section 5).
"""

from __future__ import annotations

from bisect import bisect_right
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from fractions import Fraction
from typing import Mapping, Optional, Sequence

import polars as pl

from filings.exchange_rates import LOOKBACK_DAYS
from filings.splits.listing import DIVIDEND, PriceSplit

from .catalog import INPUTS
from .formulas import QUARTERLY, YEARLY
from .inputs import YEAR, Figure, Period, Split, trailing_twelve_months


def first_listing(period_prices: pl.DataFrame) -> Optional[int]:
    """The ticker id the company's market inputs are read from."""
    first = period_prices["ticker_id"].min()
    return None if first is None else int(str(first))


def provider_splits(splits: Sequence[PriceSplit]) -> list[Split]:
    """The splits the provider alone lists before the company's first
    fiscal period, as the inputs' per-share figures and share counts are
    put on today's count by (``count_factor`` in inputs.py): a figure
    printed before such a split is on the count before it, as a close of
    that day is. TSMC's releases printed its EPS before each of its stock
    dividends of 2000 to 2009, which no filing of its own shows."""
    out = []
    for s in splits:
        if not s.provider_only:
            continue
        ratio = s.new_shares / s.old_shares
        out.append(Split(s.ex_date, ratio.numerator, ratio.denominator))
    return out


class SplitFactors:
    """A listing's split factor on any day, by :func:`valuation_splits`:
    what a close of that day is multiplied by to be on today's share count,
    the product of old over new shares of every split after it, times new
    over old of every pending split (today's count is still the one before
    those)."""

    def __init__(self, splits: Sequence[PriceSplit]):
        ordered = sorted(splits, key=lambda s: s.ex_date)
        self.days = [s.ex_date for s in ordered]
        self.factors: list[Decimal] = []
        factor = Fraction(1)
        for s in ordered:
            if s.pending:
                factor *= Fraction(s.new_shares) / Fraction(s.old_shares)
        self.last = _exactly(factor)
        for s in reversed(ordered):
            factor *= Fraction(s.old_shares) / Fraction(s.new_shares)
            self.factors.append(_exactly(factor))
        self.factors.reverse()

    def on(self, day: date) -> Decimal:
        i = bisect_right(self.days, day)
        return self.factors[i] if i < len(self.factors) else self.last


def _exactly(factor: Fraction) -> Decimal:
    return Decimal(factor.numerator) / Decimal(factor.denominator)


class Rates:
    """The stored USD rates by currency (``core.usd_exchange_rates``): a
    currency's rate on a day is the latest on or before it within
    ``LOOKBACK_DAYS``, as the API converts by (filings/exchange_rates.py),
    and the US dollar's is 1."""

    def __init__(self, rates: Optional[pl.DataFrame] = None):
        self._days: dict[str, list[date]] = {}
        self._values: dict[str, list[Decimal]] = {}
        if rates is None or rates.is_empty():
            return
        for currency, day, value in rates.sort("currency", "rate_date").iter_rows():
            code = str(currency).upper()
            self._days.setdefault(code, []).append(day)
            self._values.setdefault(code, []).append(Decimal(str(value)))

    def has(self, currency: str) -> bool:
        """Whether any rate of the currency is stored."""
        return currency == "USD" or currency in self._days

    def on(self, currency: str, day: date) -> Optional[tuple[date, Decimal]]:
        """The rate in effect on ``day`` and its own date: units per USD."""
        if currency == "USD":
            return day, Decimal(1)
        days = self._days.get(currency)
        if not days:
            return None
        i = bisect_right(days, day) - 1
        if i < 0 or (day - days[i]).days > LOOKBACK_DAYS:
            return None
        return days[i], self._values[currency][i]


@dataclass(frozen=True)
class Conversion:
    """What an amount in one currency is multiplied by to be in another on
    a day, and the rates it is from, for the quote."""

    factor: Decimal
    quote: str


def conversion(
    rates: Rates, source: str, target: str, day: date
) -> Optional[Conversion]:
    """From ``source`` into ``target`` at the rates of ``day``; None where
    one of them is not stored that close to it."""
    if source == target:
        return Conversion(Decimal(1), "")
    to, of = rates.on(target, day), rates.on(source, day)
    if to is None or of is None:
        return None
    parts = [
        f"{_plain(rate)} {code} per USD ({rate_day})"
        for code, (rate_day, rate) in ((target, to), (source, of))
        if code != "USD"
    ]
    if source == "USD":
        quote = f", times {parts[0]}"
    elif target == "USD":
        quote = f", over {parts[0]}"
    else:
        quote = f", times {parts[0]} over {parts[1]}"
    return Conversion(to[1] / of[1], quote)


def dividends(
    actions: pl.DataFrame, factors: SplitFactors
) -> list[tuple[date, Decimal]]:
    """The listing's cash dividends by ex-date, each per share on today's
    share count."""
    rows = (
        actions.filter((pl.col("kind") == DIVIDEND) & pl.col("amount").is_not_null())
        .sort("ex_date")
        .select("ex_date", "amount")
        .rows()
    )
    return [
        (day, Decimal(str(amount)) * factors.on(day - timedelta(days=1)))
        for day, amount in rows
    ]


def _period(row: dict) -> Period:
    quarter = row["fiscal_quarter"]
    return (
        (YEARLY, row["fiscal_year"], YEAR)
        if quarter == YEAR
        else (QUARTERLY, row["fiscal_year"], quarter)
    )


def _decimal(value: object) -> Decimal:
    return Decimal(str(value))


def _plain(amount: Decimal) -> str:
    """An amount as a quote prints it: no trailing zeros, no exponent."""
    return format(amount.normalize(), "f")


#: The inputs whose currency is the company's reporting currency, in the
#: order they are read.
_REPORTED = ("revenue", "net_income", "total_assets")


def reporting_currencies(
    resolved: Mapping[str, Mapping[Period, Figure]],
) -> dict[Period, str]:
    """The currency the company's statements report each period in: its
    revenue's, else its net income's or total assets'."""
    out: dict[Period, str] = {}
    for key in reversed(_REPORTED):
        for period, figure in resolved.get(key, {}).items():
            if figure.currency:
                out[period] = figure.currency
    return out


def market_figures(
    period_prices: pl.DataFrame,
    actions: pl.DataFrame,
    splits: Sequence[PriceSplit],
    symbol: Optional[str],
    currency: Optional[str],
    shares: Mapping[Period, Figure],
    reporting: Optional[Mapping[Period, str]] = None,
    rates: Optional[Rates] = None,
    units: Decimal = Decimal(1),
) -> dict[str, dict[Period, Figure]]:
    """The market inputs of the listing ``period_prices`` holds, per fiscal
    quarter and year it has a close for (:data:`MARKET_INPUTS`).

    Each is per share the statements count, ``units`` of them to a traded
    unit, and in the period's reporting currency (where it has none, the
    latest period's), converted from the listing's by ``rates`` on the
    close's day (a dividend's, on its ex-date). A period they do not
    convert has no market input, so no series mixes two currencies: TSMC's
    closes before H.10's first rate of January 2000."""
    if period_prices.is_empty():
        return {}
    name = symbol or "the listing"
    rates = rates or Rates()
    latest = reporting[max(reporting, key=lambda p: p[1:])] if reporting else None
    factors = SplitFactors(splits)
    paid = dividends(actions, factors)
    paid_days = [day for day, _ in paid]
    price: dict[Period, Figure] = {}
    cap: dict[Period, Figure] = {}
    per_share: dict[Period, Figure] = {}
    for r in period_prices.sort("fiscal_year", "fiscal_quarter").iter_rows(named=True):
        period = _period(r)
        factor = factors.on(r["close_date"])
        close = _decimal(r["close"]) * factor / units
        quote = f"close of {name} on {r['close_date']}: {_plain(_decimal(r['close']))}"
        if factor != 1:
            quote += f", times {_plain(factor)} for the splits since"
        if units != 1:
            quote += f", over {_plain(units)} shares a unit"
        reported = (reporting or {}).get(period, latest)
        target = currency
        if reported is not None and currency is not None and reported != currency:
            converted = conversion(rates, currency, reported, r["close_date"])
            if converted is None:
                continue
            close *= converted.factor
            quote += converted.quote
            target = reported
        price[period] = Figure(
            period=period,
            period_end=r["period_end"],
            value=close,
            original_value=close,
            currency=target,
            source="price",
            concept=None,
            filing_id=None,
            original_filing_id=None,
            source_url=None,
            source_quote=quote,
            printed_on=r["close_date"],
            original_source="price",
        )
        count = shares.get(period)
        if count is not None:
            amounts = {
                basis: (
                    close * _decimal(getattr(count, basis))
                    if getattr(count, basis) is not None
                    else None
                )
                for basis in ("value", "original_value")
            }
            if amounts["value"] is not None or amounts["original_value"] is not None:
                cap[period] = Figure(
                    period=period,
                    period_end=r["period_end"],
                    value=amounts["value"],
                    original_value=amounts["original_value"],
                    currency=target,
                    source="calculated",
                    concept=None,
                    filing_id=None,
                    original_filing_id=None,
                    source_url=count.source_url,
                    source_quote=f"= {_plain(close)} ({quote}) x shares outstanding",
                    printed_on=r["close_date"],
                    original_source=(
                        "calculated" if amounts["original_value"] is not None else None
                    ),
                    approximate=count.approximate,
                )
        start, end = r["period_start"], r["period_end"]
        lo = bisect_right(paid_days, start - timedelta(days=1))
        hi = bisect_right(paid_days, end)
        within = [(day, amount / units) for day, amount in paid[lo:hi]]
        if target != currency:
            each = [
                conversion(rates, currency or "", target or "", d) for d, _ in within
            ]
            if any(c is None for c in each):
                continue
            within = [
                (d, a * c.factor) for (d, a), c in zip(within, each) if c is not None
            ]
        total = sum((amount for _, amount in within), Decimal(0))
        per_share[period] = Figure(
            period=period,
            period_end=end,
            value=total,
            original_value=total,
            currency=target,
            source="price",
            concept=None,
            filing_id=None,
            original_filing_id=None,
            source_url=None,
            source_quote=(
                f"dividends of {name} ex {start} to {end}"
                + (
                    f", per share at {_plain(units)} shares a unit"
                    if units != 1
                    else ""
                )
                + (
                    f", in {target} at each ex-date's rate"
                    if target != currency
                    else ""
                )
                + ": "
                + (
                    " + ".join(f"{_plain(a)} ({d})" for d, a in within)
                    if within
                    else "none"
                )
            ),
            printed_on=end,
            original_source="price",
        )
    per_share.update(trailing_twelve_months(INPUTS["dividends_per_share"], per_share))
    return {"price": price, "market_cap": cap, "dividends_per_share": per_share}


def listing_of(
    tickers: pl.DataFrame, series: pl.DataFrame, ticker_id: Optional[int]
) -> tuple[Optional[str], Optional[str]]:
    """The listing's symbol and currency."""
    if ticker_id is None:
        return None, None
    symbol = tickers.filter(pl.col("id") == ticker_id)["ticker"].to_list()
    currency = series.filter(pl.col("ticker_id") == ticker_id)["currency"].to_list()
    return (
        symbol[0] if symbol else None,
        currency[0].upper() if currency and currency[0] else None,
    )


def units_of(series: pl.DataFrame, ticker_id: Optional[int]) -> Decimal:
    """The company's shares one traded unit of the listing stands for
    (``price-listings.csv``, which the price ingest copies)."""
    if ticker_id is None or "ordinary_per_unit" not in series.columns:
        return Decimal(1)
    units = series.filter(pl.col("ticker_id") == ticker_id)[
        "ordinary_per_unit"
    ].to_list()
    return Decimal(str(units[0])) if units and units[0] is not None else Decimal(1)


def own_rows(frame: pl.DataFrame, ticker_id: Optional[int]) -> pl.DataFrame:
    """The rows of one listing."""
    if ticker_id is None or frame.is_empty():
        return frame.clear()
    return frame.filter(pl.col("ticker_id") == ticker_id)
