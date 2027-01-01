"""Analyst consensus: one interface over the providers, and the ingest that
keeps each listing's consensus day by day (docs/estimates.md).

``provider()`` picks the implementation, by name or ``ESTIMATES_PROVIDER``
(default ``yahoo``); storage and the refresh never see which.
``archive()`` gives the archive of the same provider's pages, where one is
read (``make estimates-ingest BACKFILL=1``), and ``site_archives()`` the
archives of other sites' pages the backfill reads after it, for the days
no copy of the provider's page was kept (docs/estimates.md, section 10).
"""

from __future__ import annotations

import os
from typing import Callable, Optional

from .ingest import ArchiveProvider
from .provider import EstimatesProvider, ProviderError, UnknownSymbol
from .site_archive import SiteArchive, site_archives
from .yahoo import YahooEstimates
from .yahoo_archive import YahooArchive

#: Each provider by the name ``ESTIMATES_PROVIDER`` and ``--provider`` take.
PROVIDERS: dict[str, Callable[[], EstimatesProvider]] = {
    YahooEstimates.name: YahooEstimates
}
DEFAULT = YahooEstimates.name
#: Each provider's archived pages, by the provider's name.
ARCHIVES: dict[str, Callable[[], ArchiveProvider]] = {YahooArchive.name: YahooArchive}


def provider(name: Optional[str] = None) -> EstimatesProvider:
    """The provider ``name`` names, else ``ESTIMATES_PROVIDER``'s, else Yahoo."""
    chosen = (name or os.getenv("ESTIMATES_PROVIDER") or DEFAULT).strip().lower()
    if chosen not in PROVIDERS:
        raise ValueError(
            f"estimates provider {chosen!r} is not one of "
            f"{', '.join(sorted(PROVIDERS))}"
        )
    return PROVIDERS[chosen]()


def archive(name: str) -> Optional[ArchiveProvider]:
    """The archive of provider ``name``'s pages, if one is read."""
    make = ARCHIVES.get(name)
    return make() if make else None


__all__ = [
    "EstimatesProvider",
    "ProviderError",
    "UnknownSymbol",
    "PROVIDERS",
    "ARCHIVES",
    "SiteArchive",
    "archive",
    "provider",
    "site_archives",
]
