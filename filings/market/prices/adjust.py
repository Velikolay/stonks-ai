"""Split and dividend arithmetic shared by the providers and the derived
prices (docs/market-data.md, section 7).

An action dated ``ex_date`` is effective from that day's open: a bar on
``ex_date`` is on the new share count, one the day before on the old. A
price as traded on day ``t`` times the product of ``old / new`` over the
splits after ``t`` is that price on today's count (the split factor);
dividing by it goes back. Times the product of ``1 - amount / close`` over
the dividends after ``t``, each against the close before its ex-date, it
is the price with every dividend since reinvested (the total factor).

A dividend is paid per share of the day before its ex-date, so it is set
against that day's close with no split between them, also where a split
takes effect the same day: ASML's capital repayments of 2007 and 2012 are
per share before the consolidation beside them (EUR 9.18 a share in 2012,
11.87 dollars), and TSMC's cash dividends of 2004 to 2009 per share before
the stock dividend of their day.
"""

from __future__ import annotations

from bisect import bisect_left, bisect_right
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Iterable, Mapping, Sequence

from filings.models.prices import DIVIDEND, SPLIT, PriceAction

#: How far a provider's adjusted close may stand from ours at one ex-date
#: (:func:`disagreements`).
AGREEMENT = 0.002
#: Half the last of the six decimals a provider rounds adjusted closes to.
_ROUNDED = 5e-7


def later_split_factors(
    days: Sequence[date], splits: Iterable[PriceAction]
) -> list[Decimal]:
    """For each of ``days``, ascending, the product of the ratios (new
    shares per old) of the splits dated after it: a price on today's share
    count times it is the price on that day's count."""
    ordered = sorted((s for s in splits if s.kind == SPLIT), key=lambda s: s.ex_date)
    factors = [Decimal(1)] * len(days)
    factor = Decimal(1)
    pending = len(ordered)
    for i in range(len(days) - 1, -1, -1):
        while pending and ordered[pending - 1].ex_date > days[i]:
            pending -= 1
            factor *= ordered[pending].ratio
        factors[i] = factor
    return factors


def with_unlisted(
    listed: Sequence[PriceAction], unlisted: Sequence[PriceAction]
) -> tuple[list[PriceAction], list[PriceAction]]:
    """The splits to un-adjust by, and the unlisted ones left out.

    An unlisted split on a day the provider lists a split itself is left
    out: the provider lists it now, so applying both would count it twice.
    """
    listed_days = {s.ex_date for s in listed if s.kind == SPLIT}
    kept = [s for s in unlisted if s.kind == SPLIT and s.ex_date not in listed_days]
    redundant = [s for s in unlisted if s.kind == SPLIT and s.ex_date in listed_days]
    splits = sorted(
        [s for s in listed if s.kind == SPLIT] + kept, key=lambda s: s.ex_date
    )
    return splits, redundant


@dataclass(frozen=True)
class Step:
    """What the actions of one ex-date do to the bars before it."""

    ex_date: date
    #: ``old / new`` over the day's splits.
    split: float
    #: ``1 - amount / close`` over the day's dividends, against the close
    #: of the last bar before ``ex_date``.
    dividend: float
    #: A dividend and a split on one day (see the module's docstring).
    with_split_and_dividend: bool = False


@dataclass(frozen=True)
class Factor:
    """The factors of the bars dated before ``ex_date``, and on or after
    the ex-date of the factor before it: a price as traded times
    ``split`` is on today's share count, times ``total`` also has every
    dividend since reinvested."""

    ex_date: date
    split: float
    total: float


def steps(
    closes: Sequence[tuple[date, Decimal]], actions: Iterable[PriceAction]
) -> list[Step]:
    """Each ex-date's step, ascending, from the closes as traded (ascending
    by day) and the actions. A dividend with no bar before it, or at least
    as large as the close before it, changes nothing."""
    days = [day for day, _ in closes]
    by_day: dict[date, list[PriceAction]] = {}
    for action in actions:
        by_day.setdefault(action.ex_date, []).append(action)
    out = []
    for ex_date in sorted(by_day):
        split = dividend = 1.0
        kinds = set()
        for action in by_day[ex_date]:
            kinds.add(action.kind)
            if action.kind == SPLIT:
                split /= float(action.ratio)
            elif action.kind == DIVIDEND and action.amount:
                before = bisect_left(days, ex_date) - 1
                if before >= 0 and closes[before][1] > 0:
                    share = float(action.amount) / float(closes[before][1])
                    if 0 < share < 1:
                        dividend *= 1 - share
        out.append(Step(ex_date, split, dividend, kinds == {SPLIT, DIVIDEND}))
    return out


def factors(found: Sequence[Step]) -> list[Factor]:
    """The cumulative factors of ``found`` (ascending): each ex-date's
    factor is the product of its own step and every later one."""
    out: list[Factor] = []
    split = total = 1.0
    for step in reversed(found):
        split *= step.split
        total *= step.split * step.dividend
        out.append(Factor(step.ex_date, split, total))
    return out[::-1]


def factor_on(day: date, table: Sequence[Factor]) -> Factor:
    """The factor of a bar on ``day``: the first of ``table`` (ascending)
    dated after it, or none at all after the last ex-date."""
    i = bisect_right([f.ex_date for f in table], day)
    return table[i] if i < len(table) else Factor(day, 1.0, 1.0)


def disagreements(
    closes: Sequence[tuple[date, Decimal]],
    found: Sequence[Step],
    adjusted: Mapping[date, float],
) -> list[tuple[date, float, float]]:
    """The ex-dates where a provider's adjusted closes step otherwise than
    ``found``: each with our step and the provider's.

    The provider's step at an ex-date is how much its factor (adjusted
    close over close as traded) changes from the last bar before the
    ex-date to the first on or after it. A step that holds a split and a
    dividend is left out: providers differ on which count such a dividend
    is on (Yahoo sets it against the close on the new count).
    """
    days = [day for day, _ in closes]
    close_of = dict(closes)
    out = []
    for step in found:
        if step.with_split_and_dividend:
            continue
        i = bisect_left(days, step.ex_date)
        if i == 0 or i == len(days):
            continue
        before, on = days[i - 1], days[i]
        if before not in adjusted or on not in adjusted:
            continue
        if not adjusted[before] > 0 or not adjusted[on] > 0:
            continue
        theirs = (adjusted[before] / float(close_of[before])) / (
            adjusted[on] / float(close_of[on])
        )
        ours = step.split * step.dividend
        # The provider's six decimals weigh on small adjusted closes.
        slack = AGREEMENT + 2 * (_ROUNDED / adjusted[before] + _ROUNDED / adjusted[on])
        if abs(theirs / ours - 1) > slack:
            out.append((step.ex_date, ours, theirs))
    return out
