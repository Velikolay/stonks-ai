"""The amounts a breakdown is searched over, and the tolerance it must meet.

10-K and 20-F amounts, and the printed quarters of 10-Qs filed since the
latest annual report (:func:`interim_rows`).

Only rows that survive dedup take part, so a breakdown holds on the values
the presentation tables show. Per-share amounts are not additive.
"""

from __future__ import annotations

from decimal import Decimal

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of

from ...rules.periods import (
    DOMESTIC_ANNUAL_FORMS,
    FOREIGN_ANNUAL_FORMS,
    QUARTERLY_FORMS,
    fiscal_year_of,
    on_own_fiscal_period,
)
from ...rules.prior_periods import filings_with_prior
from ...rules.rounding import is_multiple_of

PERIOD = ["company_id", "statement", "normalized_label", "period_end"]
AXIS_PERIOD = ["company_id", "statement", "normalized_label", "axis", "period_end"]
BREAKDOWN = [
    "company_id",
    "statement",
    "normalized_label",
    "axis",
    "parent_member",
    "members",
]
#: :data:`BREAKDOWN` with the member list as one string, for grouping.
BREAKDOWN_KEY = [*BREAKDOWN[:-1], "members_key"]


def with_members_key(frame: pl.DataFrame) -> pl.DataFrame:
    """Add ``members_key``: the member list joined, since lists cannot be grouped on."""
    return frame.with_columns(pl.col("members").list.join("\x1f").alias("members_key"))


def rounding(value: pl.Expr) -> pl.Expr:
    """The unit a value looks rounded to: 1,000,000, 1,000, or 1 (also for 0)."""
    return (
        pl.when(value == 0)
        .then(1)
        .when(is_multiple_of(value, 1_000_000))
        .then(1_000_000)
        .when(is_multiple_of(value, 1_000))
        .then(1_000)
        .otherwise(1)
        .cast(pl.Int64)
    )


def within_tolerance(
    parent_value: Decimal,
    parent_rounding: int,
    members_total: Decimal,
    members_rounding: int,
    count: int,
) -> bool:
    """Members add up to the parent, allowing for members printed coarser.

    Members rounded coarser than their parent (millions a later 10-K
    reprinted beside a total in thousands) may miss it by half a unit each,
    up to 0.1%. Otherwise the sum must be exact.
    """
    gap = abs(parent_value - members_total)
    if members_rounding > parent_rounding:
        return gap <= min(
            Decimal(count * members_rounding) / 2, abs(parent_value) / 1000
        )
    return gap == 0


def within_tolerance_expr(
    parent_value: pl.Expr,
    parent_rounding: pl.Expr,
    members_total: pl.Expr,
    members_rounding: pl.Expr,
    count: pl.Expr,
) -> pl.Expr:
    """:func:`within_tolerance` as a polars expression."""
    gap = (parent_value - members_total).abs()
    allowed = pl.min_horizontal(
        (count * members_rounding).cast(pl.Decimal(38, 10)) / 2,
        parent_value.abs() / 1000,
    )
    return (
        pl.when(members_rounding > parent_rounding)
        .then(gap <= allowed)
        .otherwise(gap == 0)
    )


def _amounts() -> pl.Expr:
    """Shown, non-per-share amounts: the rows a breakdown can add up."""
    return (
        ~pl.col("is_duplicate")
        & ~pl.col("is_abstract")
        & pl.col("value").is_not_null()
        & ~pl.col("unit").fill_null("").str.to_lowercase().str.contains("pershare")
    )


def _with_fiscal_year(rows: pl.DataFrame, data: CompanyData) -> pl.DataFrame:
    """The breakdown columns, with each row's fiscal year from its filing's.

    A column printed for another period takes the year its own filing
    declared (:func:`on_own_fiscal_period`), as the yearly rows do.
    """
    dated = rows.with_columns(
        fiscal_year_of(
            pl.col("filing_fiscal_year"),
            pl.col("filing_period_end"),
            pl.col("period_end"),
        ).alias("fiscal_year")
    )
    placed = on_own_fiscal_period(
        dated, calendar_of(data.table("filings")), quarter=False
    )
    return placed.select(
        "id",
        "company_id",
        "statement",
        "normalized_label",
        "axis",
        "member",
        "period_end",
        "fiscal_year",
        "value",
        rounding(pl.col("value")).alias("rounding"),
    )


def _filing_years(filings: pl.DataFrame, key: str) -> pl.DataFrame:
    return filings.select(
        pl.col("id").alias(key),
        pl.col("fiscal_year").alias("filing_fiscal_year"),
        pl.col("fiscal_period_end").alias("filing_period_end"),
    )


def breakdown_rows(data: CompanyData) -> pl.DataFrame:
    """Non-duplicate, non-per-share 10-K and 20-F amounts with their fiscal year."""
    rows = data.table("financial_facts_normalized").filter(
        pl.col("form_type").is_in([*DOMESTIC_ANNUAL_FORMS, *FOREIGN_ANNUAL_FORMS])
        & _amounts()
    )
    filings = _filing_years(filings_with_prior(data), "fiscal_filing_id")
    return _with_fiscal_year(
        rows.join(filings, on="fiscal_filing_id", how="inner"), data
    )


def interim_rows(data: CompanyData) -> pl.DataFrame:
    """Printed quarters of the 10-Qs filed after the latest annual report.

    A filer that moves to new segments in a 10-Q has no 10-K on them until
    the year ends, so until then the quarter and the prior-year quarter it
    reprints on the new split are the only years that split holds in.
    Microsoft's fiscal 2027 first-quarter 10-Q: Agents and Infra and Devices
    and Consumer, 23,887 + 5,833 = 29,720 of cost of revenue.
    """
    filings = data.table("filings")
    annual = filings.filter(
        pl.col("form_type").is_in([*DOMESTIC_ANNUAL_FORMS, *FOREIGN_ANNUAL_FORMS])
    )
    if annual.is_empty():
        return breakdown_rows(data).clear()
    pending = filings.filter(
        pl.col("form_type").is_in(QUARTERLY_FORMS)
        & (pl.col("fiscal_period_end") > annual["fiscal_period_end"].max())
    )
    rows = data.table("financial_facts_normalized").filter(
        (pl.col("period") == "Q") & _amounts()
    )
    return _with_fiscal_year(
        rows.join(_filing_years(pending, "filing_id"), on="filing_id", how="inner"),
        data,
    )


def real_dimensions(data: CompanyData, rows: pl.DataFrame) -> pl.DataFrame:
    """Each row's stored XBRL dimensions, without the axis defaults."""
    return (
        data.table("financial_fact_dimensions")
        .filter(~pl.col("is_default"))
        .join(rows.select(pl.col("id").alias("fact_id")), on="fact_id", how="semi")
    )
