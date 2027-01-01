"""What a source of analyst consensus must give: one listing's consensus
as it stands today (docs/estimates.md, section 5).

Every implementation meets one contract, which
``tests/filings/market/test_estimates_yahoo.py`` holds for Yahoo's:

- ``as_of`` is the day the response stands for, the date in New York when
  it was read;
- each estimate is one metric for one period, dated by the provider's own
  period end, in the currency the provider gives for that metric; a
  period with no mean or no analysts is left out;
- trend points are the provider's own record of a period's mean on an
  earlier day, for a period it serves today;
- actuals are the provider's reported figures, on its basis, with the
  consensus it set each against;
- ``payload`` is the response as received, so a parser fix can read it
  again.

A network or provider error raises; the caller keeps it to the one
listing. An unknown symbol raises :class:`UnknownSymbol`.
"""

from __future__ import annotations

from typing import Protocol

from filings.models.estimates import Consensus


class ProviderError(Exception):
    """The provider answered, but not with a consensus."""


class UnknownSymbol(ProviderError):
    """The provider has no listing under that symbol."""


class CrumbRefused(ProviderError):
    """The provider refused the session itself (a cookie or token), so no
    listing can be asked until it is fixed."""


class EstimatesProvider(Protocol):
    """A source of today's consensus."""

    #: Stored with every row: one series comes from one provider.
    name: str

    def symbol_for(self, ticker: str) -> str:
        """The provider's symbol for a ticker of ``core.tickers``."""
        ...

    def consensus(self, symbol: str) -> Consensus:
        """The listing's consensus as the provider serves it now."""
        ...
