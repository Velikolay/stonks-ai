"""Stock splits: which share count a per-share amount was filed on.

A filing restates every per-share amount for a split effective before it is
filed, even one after the period's end, and none for a split after it. Two
filings' per-share amounts are comparable once each is put on the count
before every split (:meth:`ShareBasis.on_first_count`), and one is put back
on a filing's count by dividing by :func:`splits_before` (Tesla's 2022 10-Qs
filed Q1 and Q2 before its August 3-for-1 split, its 10-K the year after it).
Multiplying first keeps the arithmetic exact where no split intervenes.

A line is per-share when any of its facts is, since a filer's units can
differ between filings: S&P Global's 10-Qs tag dividends per share in
``usd`` and its 10-Ks in ``usdPerShare``. Section headers do not count: an
``EarningsPerShareBasicAbstract`` header shares AMD's "Basic" label with its
share count.

A Q4 on a 10-K's count after a split is a repeating decimal (Tesla's 2022,
1.0666...), so a per-share remainder is kept to :data:`PER_SHARE_DECIMALS`
places, more than any filer prints.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional, Sequence

import polars as pl

from .rounding import decimal
from .units import is_per_share

_PER_SHARE = "_per_share_line"
PER_SHARE_DECIMALS = 4


def company_splits(splits: Optional[pl.DataFrame], company_id: int) -> pl.DataFrame:
    """One company's rows of ``stock_splits``; none when the table is absent."""
    if splits is None:
        splits = pl.DataFrame(
            schema={
                "company_id": pl.Int32,
                "effective_date": pl.Date,
                "new_shares": pl.Int32,
                "old_shares": pl.Int32,
            }
        )
    return splits.filter(pl.col("company_id") == company_id)


def splits_before(splits: pl.DataFrame, filed: pl.Expr) -> pl.Expr:
    """Shares per share before every split, by the count of a filing filed on ``filed``.

    The splits effective by then: whole numbers, so the arithmetic is exact.
    """
    factor = decimal(1)
    for effective, new, old in splits.select(
        "effective_date", "new_shares", "old_shares"
    ).iter_rows():
        factor = factor * (
            pl.when(filed >= effective)
            .then(decimal(new) / decimal(old))
            .otherwise(decimal(1))
        )
    return factor


@dataclass(frozen=True)
class ShareBasis:
    """One company's splits and the lines they apply to."""

    splits: pl.DataFrame
    #: The ``keys`` of every line one of whose facts is per-share.
    per_share: pl.DataFrame
    keys: tuple[str, ...]

    @classmethod
    def of(
        cls,
        splits: Optional[pl.DataFrame],
        company_id: int,
        facts: pl.DataFrame,
        keys: Sequence[str],
    ) -> "ShareBasis":
        splits = company_splits(splits, company_id)
        per_share = (
            facts.filter(is_per_share() & ~pl.col("is_abstract")).select(keys).unique()
        )
        return cls(splits, per_share, tuple(keys))

    def flag(self, frame: pl.DataFrame, name: str) -> pl.DataFrame:
        """``frame`` with ``name``: whether the row's line is per-share."""
        return frame.join(
            self.per_share.with_columns(pl.lit(True).alias(name)),
            on=list(self.keys),
            how="left",
            nulls_equal=True,
        ).with_columns(pl.col(name).fill_null(False))

    def factor(self, frame: pl.DataFrame, filed: str, name: str) -> pl.DataFrame:
        """``frame`` with ``name``: :func:`splits_before` its ``filed`` date on
        a per-share line, 1 elsewhere."""
        if self.splits.is_empty():
            return frame.with_columns(decimal(1).alias(name))
        return (
            self.flag(frame, _PER_SHARE)
            .with_columns(
                pl.when(pl.col(_PER_SHARE))
                .then(splits_before(self.splits, pl.col(filed)))
                .otherwise(decimal(1))
                .alias(name)
            )
            .drop(_PER_SHARE)
        )

    def rounded(self, frame: pl.DataFrame, column: str) -> pl.DataFrame:
        """``frame`` with ``column`` of per-share lines to
        :data:`PER_SHARE_DECIMALS` places."""
        return (
            self.flag(frame, _PER_SHARE)
            .with_columns(
                pl.when(pl.col(_PER_SHARE))
                .then(pl.col(column).round(PER_SHARE_DECIMALS))
                .otherwise(pl.col(column))
                .alias(column)
            )
            .drop(_PER_SHARE)
        )

    def on_first_count(
        self, frame: pl.DataFrame, filed: str, columns: Sequence[str]
    ) -> pl.DataFrame:
        """``frame`` with the ``columns`` of per-share lines on the count before
        every split; ``filed`` names the column with each row's filing date."""
        if self.splits.is_empty():
            return frame
        factor = "_splits_before"
        return (
            self.factor(frame, filed, factor)
            .with_columns(
                (pl.col(c) * pl.col(factor)).cast(frame.schema[c]).alias(c)
                for c in columns
            )
            .drop(factor)
        )
