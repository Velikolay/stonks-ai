"""Rows of the split tables, shared by the stages that write them.

The statements' ``filing_splits`` and the splits pipeline's
``stock_splits`` both resolve evidence against the company's overrides and
its first filing, and write :class:`~.resolve.Split` rows the same way.
The stages read the tables; these helpers take frames, so the library
knows no stage's inputs.
"""

from __future__ import annotations

from datetime import date
from typing import Iterable, Optional

import polars as pl

from .evidence import Evidence
from .resolve import PIN, Override, Split


def first_filed(filings: pl.DataFrame, company_id: int) -> dict[int, date]:
    """The date of the company's first filing, which no split may precede."""
    if filings.is_empty():
        return {}
    return {company_id: filings["filing_date"].min()}  # type: ignore[dict-item]


def overrides(rows: pl.DataFrame, company_id: int) -> list[Override]:
    """The company's rows of ``stock_split_overrides``."""
    return [
        Override(
            id=r["id"],
            company_id=r["company_id"],
            effective_date=r["effective_date"],
            new_shares=r["new_shares"],
            old_shares=r["old_shares"],
            action=r["action"] or PIN,
            source_url=r["source_url"] or "",
            quote=r["quote"],
        )
        for r in rows.filter(pl.col("company_id") == company_id).iter_rows(named=True)
    ]


def split_frame(schema: pl.Schema, splits: Iterable[Split]) -> pl.DataFrame:
    """One row per date and ratio of ``splits``, in a split table's schema."""
    rows = []
    for s in splits:
        if s.effective_date is None:
            continue
        own: Optional[Evidence] = s.quoted() if s.evidence else None
        rows.append(
            (
                s.company_id,
                s.effective_date,
                s.new_shares,
                s.old_shares,
                s.after,
                s.by,
                s.sources,
                s.reprints,
                s.periods,
                s.is_confirmed,
                s.is_applied,
                s.override.id if s.override else None,
                s.conflict,
                s.source_url,
                s.quote,
                own.source_url if own else "",
                own.quote if own else "",
            )
        )
    # One row per date and ratio: an applied split over evidence that
    # happens to land on the same day.
    return (
        pl.DataFrame(rows, schema=schema, orient="row")
        .sort("is_applied", "is_confirmed", descending=True, maintain_order=True)
        .unique(
            ["company_id", "effective_date", "new_shares", "old_shares"],
            keep="first",
            maintain_order=True,
        )
        .sort("company_id", "effective_date", "new_shares", "old_shares")
    )
