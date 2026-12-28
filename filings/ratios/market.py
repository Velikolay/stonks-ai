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

from .catalog import INPUTS
from .formulas import QUARTERLY, YEARLY
from .inputs import YEAR, Figure, Period, Split, trailing_twelve_months

#: The kinds of price action a cash dividend and a split are.
DIVIDEND = "dividend"
SPLIT = "split"
#: A split in one list is the provider's of the same ratio dated inside the
#: filings' window (after_date, by_date], or within this many days of the
#: filings' date: diagnostic 20's rule.
MATCH_DAYS = 30


def first_period_end(filings: pl.DataFrame) -> Optional[date]:
    """The end of the first fiscal period the company's filings report on
    (shell filings are not loaded): from it the filings should show every
    split (:func:`valuation_splits`)."""
    if filings.is_empty():
        return None
    first = filings["fiscal_period_end"].min()
    return first if isinstance(first, date) else None


#: The periodic reports a split's reprints first show in.
_REPORTS = ("10-Q", "10-K", "20-F")


def last_filing_date(filings: pl.DataFrame) -> Optional[date]:
    """The day the company's latest periodic report was filed: a split the
    provider lists after it no filing can show yet (:func:`valuation_splits`)."""
    if filings.is_empty():
        return None
    last = filings.filter(pl.col("form_type").is_in(_REPORTS))["filing_date"].max()
    return last if isinstance(last, date) else None


def first_listing(period_prices: pl.DataFrame) -> Optional[int]:
    """The ticker id the company's market inputs are read from."""
    first = period_prices["ticker_id"].min()
    return None if first is None else int(str(first))


@dataclass(frozen=True)
class PriceSplit:
    """A split as the market inputs read it: ``new_shares`` for
    ``old_shares`` from ``ex_date``, the first day traded on the new
    count. The provider's counts need not be whole (``_number`` in
    filings/market/prices/yahoo.py keeps 1.5 as 1.5), so they are exact
    fractions. A ``pending`` split is one the provider lists after the
    company's last periodic report, which no filing can show yet: today's
    share count, the one the bases divide by, is still the count before
    it."""

    ex_date: date
    new_shares: Fraction
    old_shares: Fraction
    pending: bool = False
    #: Listed by the provider alone, before the company's first fiscal
    #: period: the filings could not show it, so the per-share figures
    #: printed before it are put on today's count by it too
    #: (:func:`provider_splits`).
    provider_only: bool = False


def _shares(value: object) -> Fraction:
    """A split's share count, exactly: a whole number or a decimal."""
    return Fraction(str(value))


@dataclass(frozen=True)
class _Filed:
    effective: date
    new_shares: Fraction
    old_shares: Fraction
    after: Optional[date]
    by: Optional[date]

    def near(self, day: date) -> bool:
        if (
            self.after is not None
            and self.by is not None
            and self.after < day <= self.by
        ):
            return True
        return abs((day - self.effective).days) <= MATCH_DAYS


def _same_ratio(
    new: Fraction, old: Fraction, other_new: Fraction, other_old: Fraction
) -> bool:
    return new * other_old == old * other_new


def valuation_splits(
    actions: pl.DataFrame,
    stock_splits: pl.DataFrame,
    first_period_end: Optional[date],
    last_filed: Optional[date] = None,
) -> list[PriceSplit]:
    """The splits a listing's closes and dividends are put on today's count
    by: the applied splits of ``stock_splits``, each on the provider's
    ex-date where the provider lists it, since a split's ``effective_date``
    may be the day after its last print on the old count (Apple's 2005
    split is dated January 13, the provider's ex-date February 28).

    - A provider split of the same ratio inside the filings' window, or
      within :data:`MATCH_DAYS` of its date, is that split.
    - Else a provider split of another ratio near it is that split at the
      filings' ratio: Alphabet's 2014 Class C dividend, 2:1 in the filings,
      1998:1000 for GOOGL, whose two classes traded apart that day.
    - Else the filings' split stands on its own date.
    - A provider split none of them is, after the company's first fiscal
      period end, is no share count the filings show and is left out: S&P
      Global's 2026 spin-off, ASML's 2012 consolidation with a capital
      repayment, which IFRS does not restate EPS for. Before it the
      filings cannot show a split, and the provider's stands
      (``provider_only``): TSMC's stock dividends of 1998 to 2009.
    - Wherever it falls, a provider's consolidation (fewer new shares than
      old) on the ex-date of a cash dividend is a repayment of capital,
      which IAS 33.29 counts as a repurchase at fair value from that day,
      never restating earlier EPS: ASML's 8-for-9 of October 2007 beside
      its 2.84 dividend, and its 77-for-100 of 2012
      (:func:`_is_capital_repayment`).
    - Nor can they show one after the company's last periodic report
      (``last_filed``): until the next 10-Q prints on the new count, the
      bases' EPS and shares are on the count before it, so the provider's
      split is ``pending`` and puts the closes after it back on that
      count, where leaving it out would divide a close as traded since
      by EPS on ten times fewer shares (Netflix's 10-for-1 of November
      17, 2025, which no filing showed until its 10-K of January 23)."""
    provider = [
        (r["ex_date"], _shares(r["new_shares"]), _shares(r["old_shares"]))
        for r in actions.filter(
            (pl.col("kind") == SPLIT)
            & (pl.col("new_shares") > 0)
            & (pl.col("old_shares") > 0)
        )
        .sort("ex_date")
        .iter_rows(named=True)
    ]
    filed = (
        []
        if stock_splits.is_empty()
        else [
            _Filed(
                r["effective_date"],
                _shares(r["new_shares"]),
                _shares(r["old_shares"]),
                r.get("after_date"),
                r.get("by_date"),
            )
            for r in stock_splits.filter(
                pl.col("is_applied").fill_null(False)
                & pl.col("effective_date").is_not_null()
                & (pl.col("new_shares") > 0)
                & (pl.col("old_shares") > 0)
            )
            .sort("effective_date", "new_shares", "old_shares")
            .iter_rows(named=True)
        ]
    )
    taken: set[int] = set()
    out: list[PriceSplit] = []
    unmatched: list[_Filed] = []
    for s in filed:
        same = next(
            (
                i
                for i, (day, new, old) in enumerate(provider)
                if i not in taken
                and _same_ratio(new, old, s.new_shares, s.old_shares)
                and s.near(day)
            ),
            None,
        )
        if same is None:
            unmatched.append(s)
            continue
        taken.add(same)
        out.append(PriceSplit(*provider[same]))
    for s in unmatched:
        other = next(
            (
                i
                for i, (day, _, _) in enumerate(provider)
                if i not in taken and s.near(day)
            ),
            None,
        )
        if other is None:
            out.append(PriceSplit(s.effective, s.new_shares, s.old_shares))
            continue
        taken.add(other)
        out.append(PriceSplit(provider[other][0], s.new_shares, s.old_shares))
    paid_on = _dividend_days(actions)
    for i, (day, new, old) in enumerate(provider):
        if i in taken or _is_capital_repayment(day, new, old, paid_on):
            continue
        if first_period_end is None or day <= first_period_end:
            out.append(PriceSplit(day, new, old, provider_only=True))
        elif last_filed is not None and day > last_filed:
            out.append(PriceSplit(day, new, old, pending=True))
    return sorted(out, key=lambda s: (s.ex_date, s.new_shares, s.old_shares))


def _dividend_days(actions: pl.DataFrame) -> set[date]:
    return set(
        actions.filter(
            (pl.col("kind") == DIVIDEND)
            & pl.col("amount").is_not_null()
            & (pl.col("amount") > 0)
        )["ex_date"].to_list()
    )


def _is_capital_repayment(
    day: date, new: Fraction, old: Fraction, dividend_days: set[date]
) -> bool:
    """A consolidation on a cash dividend's ex-date: shares given up for
    cash at fair value, not a share count (:func:`valuation_splits`)."""
    return new < old and day in dividend_days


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
