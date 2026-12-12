"""Recompute the derived financial tables from raw facts and override tables.

``refresh_companies`` runs every stage (or a chosen subset) for a list of
companies and writes each company's groups of tables (financials, kpi,
splits) in one transaction each, and reports every failure. See
``filings/refresh/README.md`` for the package layout and debugging tools.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import Optional, Sequence

from .pipeline import (
    STAGE_NAMES,
    STAGES,
    RefreshError,
    RefreshFailure,
    RefreshReport,
    StageResult,
    refresh_companies,
)

__all__ = [
    "STAGES",
    "RefreshError",
    "RefreshFailure",
    "RefreshReport",
    "STAGE_NAMES",
    "StageResult",
    "refresh_companies",
    "refresh_companies_sync",
]


def refresh_companies_sync(
    company_ids: Sequence[int],
    database_url: Optional[str] = None,
    stages: Optional[Sequence[str]] = None,
    jobs: int = 4,
    dump_dir: Optional[Path] = None,
) -> list[StageResult]:
    """:func:`refresh_companies` for synchronous callers such as tests.

    Raises :class:`RefreshError` when any company or group failed.
    """
    report = asyncio.run(
        refresh_companies(
            company_ids,
            database_url=database_url,
            stages=stages,
            jobs=jobs,
            dump_dir=dump_dir,
        )
    )
    report.raise_for_failures()
    return report.results
