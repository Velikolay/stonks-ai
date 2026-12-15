"""Recompute the derived financial tables from raw facts and override tables.

``refresh_companies`` runs every stage (or a chosen subset) for a list of
companies and writes each company's groups of tables (financials, kpi,
splits) in one transaction each, and reports every failure. See
``filings/refresh/README.md`` for the package layout and debugging tools.

The names below load :mod:`filings.refresh.pipeline` on first use, not on
import. The statements' own modules (``published``, the stages) live in
this package, and the pipeline imports every pipeline's stages: loading it
here would load a KPI stage that reads ``published`` half way through its
own import.
"""

from __future__ import annotations

import asyncio
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional, Sequence

if TYPE_CHECKING:
    from .pipeline import (
        STAGE_NAMES,
        STAGES,
        RefreshError,
        RefreshFailure,
        RefreshReport,
        StageResult,
        refresh_companies,
    )

#: The names :mod:`filings.refresh.pipeline` defines, served from there.
_FROM_PIPELINE = (
    "STAGES",
    "STAGE_NAMES",
    "RefreshError",
    "RefreshFailure",
    "RefreshReport",
    "StageResult",
    "refresh_companies",
)

__all__ = [*_FROM_PIPELINE, "refresh_companies_sync"]


def __getattr__(name: str) -> Any:
    if name in _FROM_PIPELINE:
        from . import pipeline

        return getattr(pipeline, name)
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")


def __dir__() -> list[str]:
    return sorted({*globals(), *__all__})


def refresh_companies_sync(
    company_ids: Sequence[int],
    database_url: Optional[str] = None,
    stages: Optional[Sequence[str]] = None,
    jobs: int = 4,
    dump_dir: Optional[Path] = None,
) -> list["StageResult"]:
    """:func:`refresh_companies` for synchronous callers such as tests.

    Raises :class:`RefreshError` when any company or group failed.
    """
    from . import pipeline

    report = asyncio.run(
        pipeline.refresh_companies(
            company_ids,
            database_url=database_url,
            stages=stages,
            jobs=jobs,
            dump_dir=dump_dir,
        )
    )
    report.raise_for_failures()
    return report.results
