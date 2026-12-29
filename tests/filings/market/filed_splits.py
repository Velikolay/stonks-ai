"""The splits the filings show, for an estimates test: one per split the
provider lists, on its ex-date, as ``derived.stock_splits`` holds them. The
estimates put a per-share figure on today's count only by a split the
filings show (``split_lists`` in filings/market/estimates/stages.py), so a
test of a split the provider and the filings agree on puts both."""

from __future__ import annotations

import polars as pl

from filings.core.schemas import STOCK_SPLITS


def filed_splits(actions: pl.DataFrame, company_id: int) -> pl.DataFrame:
    """``derived.stock_splits`` rows for every split in ``actions``."""
    schema = STOCK_SPLITS.schema
    rows = [
        {
            "company_id": company_id,
            "effective_date": r["ex_date"],
            "new_shares": r["new_shares"],
            "old_shares": r["old_shares"],
            "is_applied": True,
        }
        for r in actions.filter(pl.col("kind") == "split").iter_rows(named=True)
        if r["new_shares"] and r["old_shares"]
    ]
    return pl.DataFrame(
        [{c: r.get(c) for c in schema.names()} for r in rows], schema=schema
    )
