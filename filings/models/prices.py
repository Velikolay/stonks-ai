"""A listing's daily prices and corporate actions, as traded.

The provider adapters return these and the price store writes them; the
adjusted prices a chart shows are derived from them, never stored
(docs/market-data.md).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Literal, Optional

SPLIT: Literal["split"] = "split"
DIVIDEND: Literal["dividend"] = "dividend"
ActionKind = Literal["split", "dividend"]

#: Where a stored action comes from: the provider's own list, or a
#: company's ``price-splits.csv`` for a split the provider leaves out.
PROVIDER: Literal["provider"] = "provider"
OVERRIDE: Literal["override"] = "override"
ActionOrigin = Literal["provider", "override"]


@dataclass(frozen=True)
class PriceBar:
    """One trading day of a listing, at the prices and volume printed that
    day, on that day's own share count."""

    day: date
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: int

    @property
    def is_consistent(self) -> bool:
        """Positive prices, the low and high around the open and close."""
        return (
            Decimal(0) < self.low <= min(self.open, self.close)
            and self.high >= max(self.open, self.close)
            and self.volume >= 0
        )


@dataclass(frozen=True)
class PriceAction:
    """A split or a cash dividend, effective from the open of ``ex_date``.

    A split gives ``new_shares`` for every ``old_shares`` (4 for 1; 77 for
    100 in a consolidation). A dividend pays ``amount`` per share, on the
    share count of the day before ``ex_date``.
    """

    ex_date: date
    kind: ActionKind
    new_shares: Optional[Decimal] = None
    old_shares: Optional[Decimal] = None
    amount: Optional[Decimal] = None
    origin: ActionOrigin = PROVIDER

    @property
    def ratio(self) -> Decimal:
        """A split's new shares per old share."""
        if self.kind != SPLIT or not self.new_shares or not self.old_shares:
            raise ValueError(f"{self} is no split")
        return self.new_shares / self.old_shares
