"""Daily prices: one interface over the providers, and the ingest that
stores each listing's bars as traded (docs/market-data.md).

``provider()`` picks the implementation, by name or ``PRICE_PROVIDER``
(default ``yahoo``); storage, the refresh and the API never see which.
"""

from __future__ import annotations

import os
from typing import Callable, Optional

from .provider import History, PriceProvider, ProviderError, UnknownSymbol
from .yahoo import YahooChart

#: Each provider by the name ``PRICE_PROVIDER`` and ``--provider`` take.
PROVIDERS: dict[str, Callable[[], PriceProvider]] = {YahooChart.name: YahooChart}
DEFAULT = YahooChart.name


def provider(name: Optional[str] = None) -> PriceProvider:
    """The provider ``name`` names, else ``PRICE_PROVIDER``'s, else Yahoo."""
    chosen = (name or os.getenv("PRICE_PROVIDER") or DEFAULT).strip().lower()
    if chosen not in PROVIDERS:
        raise ValueError(
            f"price provider {chosen!r} is not one of {', '.join(sorted(PROVIDERS))}"
        )
    return PROVIDERS[chosen]()


__all__ = [
    "History",
    "PriceProvider",
    "ProviderError",
    "UnknownSymbol",
    "PROVIDERS",
    "provider",
]
