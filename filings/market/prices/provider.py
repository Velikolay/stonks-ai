"""What a source of daily prices must give: one listing's history, as traded.

Every implementation meets one contract, which
``tests/filings/market/test_providers.py`` holds for each:

- bars ascending, one per trading day, dated by the exchange's own
  calendar, at the prices and volume printed that day (a provider that
  serves split-adjusted prices un-adjusts them with the splits of the same
  response, and with ``unlisted``);
- the splits and cash dividends dated in the window, dividends per share
  of their own day;
- ``final_through``: the last day whose bar is final, its session closed
  and its close published. Later bars are provisional.

A network or provider error raises; the caller retries and keeps it to
the one listing.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Mapping, Optional, Protocol, Sequence

from filings.models.prices import PriceAction, PriceBar


class ProviderError(Exception):
    """The provider answered, but not with a history."""


class UnknownSymbol(ProviderError):
    """The provider has no listing under that symbol."""


@dataclass(frozen=True)
class History:
    """A listing's bars and actions over one window."""

    symbol: str
    currency: Optional[str]
    bars: tuple[PriceBar, ...]
    actions: tuple[PriceAction, ...]
    final_through: Optional[date]
    #: The provider's own close adjusted for splits and dividends, by day,
    #: where it gives one: only to check the factors derived from the
    #: actions against (:func:`~.adjust.disagreements`), never stored.
    adjusted_closes: Mapping[date, float] = field(default_factory=dict)


class PriceProvider(Protocol):
    """A source of daily bars."""

    #: Stored with the series: one series comes from one provider.
    name: str

    def symbol_for(self, ticker: str) -> str:
        """The provider's symbol for a ticker of ``core.tickers``."""
        ...

    def history(
        self,
        symbol: str,
        start: Optional[date],
        end: date,
        unlisted: Sequence[PriceAction] = (),
    ) -> History:
        """Bars and actions from ``start`` (None: the first trading day)
        through ``end``.

        ``unlisted`` are splits known from a company's ``price-splits.csv``
        that the provider applies to its prices without listing them; a
        provider whose prices are as traded has no use for them. They are
        not among the returned actions.
        """
        ...
