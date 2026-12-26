"""Analyst consensus: one interface over the providers, and the ingest that
keeps each listing's consensus day by day (docs/estimates.md).

``provider()`` picks the implementation, by name or ``ESTIMATES_PROVIDER``
(default ``yahoo``); storage and the refresh never see which.
"""

from __future__ import annotations

import os
from typing import Callable, Optional

from .provider import EstimatesProvider, ProviderError, UnknownSymbol
from .yahoo import YahooEstimates

#: Each provider by the name ``ESTIMATES_PROVIDER`` and ``--provider`` take.
PROVIDERS: dict[str, Callable[[], EstimatesProvider]] = {
    YahooEstimates.name: YahooEstimates
}
DEFAULT = YahooEstimates.name


def provider(name: Optional[str] = None) -> EstimatesProvider:
    """The provider ``name`` names, else ``ESTIMATES_PROVIDER``'s, else Yahoo."""
    chosen = (name or os.getenv("ESTIMATES_PROVIDER") or DEFAULT).strip().lower()
    if chosen not in PROVIDERS:
        raise ValueError(
            f"estimates provider {chosen!r} is not one of "
            f"{', '.join(sorted(PROVIDERS))}"
        )
    return PROVIDERS[chosen]()


__all__ = [
    "EstimatesProvider",
    "ProviderError",
    "UnknownSymbol",
    "PROVIDERS",
    "provider",
]
