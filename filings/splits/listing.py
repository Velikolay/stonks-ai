"""The splits a listing's per-share figures and closes are put on today's
share count by (docs/ratios.md, section 5; docs/estimates.md, section 7):
the splits the filings show (``stock_splits``), each on the price
provider's ex-date where the provider lists it, and the provider's own
only where the filings could not show one (before the company's first
fiscal period, or after its last periodic report). The ratios put a close
on today's count by them, and the estimates a consensus, an actual and
the company's own EPS, so a forward P/E reads both on one count and the
estimates page shows each figure on the count the filings use. A split
the provider lists that the filings never show is no share count: S&P
Global's 2026 spin-off of Mobility, which it lists as a 1057:1000 split
and which put every earlier figure 5.4% low.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from fractions import Fraction
from typing import Optional

import polars as pl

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
