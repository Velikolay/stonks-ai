"""Split arithmetic shared by the providers and the derived prices.

A split dated ``ex_date`` is effective from that day's open: a bar on
``ex_date`` is on the new share count, one the day before on the old. A
price as traded on day ``t`` times the product of ``old / new`` over the
splits after ``t`` is that price on today's count; dividing by it goes
back.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Iterable, Sequence

from filings.models.prices import SPLIT, PriceAction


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
