"""A per-share figure on today's share count (docs/ratios.md, section 5).

A figure stands on the share count of the day it was given. Every split
whose new count took over after that day puts it on today's count by
``old / new``: Apple's fiscal 2013 diluted EPS of 39.75, printed before its
7-for-1 split of 2014 and its 4-for-1 of 2020, is 39.75 / 7 / 4 = 1.42. A
share count moves the other way, by ``new / old``. When the new count
took over is the reader's to say: the first print on it for a filing
(``stock_splits.by_date``), the day a provider moved its estimates for a
consensus.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from fractions import Fraction
from typing import Iterable


@dataclass(frozen=True)
class Switch:
    """A split, and the first day the figures read stand on its new count."""

    day: date
    new_shares: int
    old_shares: int

    @property
    def ratio(self) -> Fraction:
        """New shares per old: 3 for a 3-for-1 split, 1/10 for 1-for-10."""
        return Fraction(self.new_shares, self.old_shares)


def per_share_factor(day: date, switches: Iterable[Switch]) -> Fraction:
    """What a per-share figure on the count of ``day`` is multiplied by to
    stand on today's: ``old / new`` of every split whose count took over
    after ``day``."""
    factor = Fraction(1)
    for switch in switches:
        if switch.day > day:
            factor /= switch.ratio
    return factor
