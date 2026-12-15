"""Q4 earnings per share as the year's own 10-K tagged it.

Until the SEC dropped selected quarterly data from the 10-K (fiscal years
ending in 2021), a 10-K printed each quarter of the year, and its XBRL tags
the fourth quarter's EPS for the three months to the year's end. No fiscal
year bounds it: a 10-K after 2021 that still tags the quarter is used the
same way. That is
the filer's figure, so it replaces the Q4 the quarterly stage derived
(:mod:`.eps`, :mod:`.q4`): Mastercard's fourth quarter of 2011 earned 19
million, 0.15 a share, where the year less nine months gave 20 million and
0.16, and Broadcom's fiscal 2015 fourth quarter 1.49, on a diluted count its
convertible notes raised to 288 million, where both derivations gave 1.55.

The figure is read from EDGAR's company facts for that 10-K (document type
``xbrl``, :mod:`filings.documents.xbrl_facts`), which the KPI tables read
too. Only the 10-K that closed the year counts: a later 10-K reprints the
quarter on its own share count (Mastercard's FY2013 10-K, after its 10-for-1
split, gives 2011's diluted EPS as 1.48 for the year). A year that moved
onto next year's comparatives is the exception: its Q4 stands on the next
10-K's basis, and that 10-K's tag is checked against it
(:func:`.restated_eps.with_restated_q4`).

A filer can tag its quarterly table on the wrong dates: Amazon's FY2012
10-K gives 2012's quarters 2011's figures (Q4 0.38, against the 0.21 it
earned). So the tagged figure stands only within :data:`TOLERANCE` (10
cents) or :data:`RELATIVE` (10%) of the derived one, whichever is wider.
Of 491 tagged fourth quarters, 15 differed from the derivation by more
than a cent, all within 5% (Broadcom's fiscal 2018, 2.64 against 2.72,
the widest) but Amazon's.
"""

from __future__ import annotations

from decimal import Decimal
from typing import TYPE_CHECKING, Any, Mapping

import polars as pl

from ...rules.periods import YEAR_GAP_DAYS, days_between, within
from ...rules.prior_periods import is_prior_filing
from .eps import EPS, as_filed, with_q4s

if TYPE_CHECKING:
    from polars._typing import PolarsDataType

TOLERANCE = Decimal("0.10")
RELATIVE = Decimal("0.10")
SCHEMA: Mapping[Any, PolarsDataType] = {
    "concept": pl.Utf8,
    "period_end": pl.Date,
    "tagged_value": pl.Decimal(38, 10),
    "tagged_filing_id": pl.Int64,
}


def tagged_q4(
    filings: pl.DataFrame,
    documents: pl.DataFrame,
    cells: pl.DataFrame,
    year_back: bool = False,
) -> pl.DataFrame:
    """Each 10-K's own three-month EPS for the quarter ending on its year end,
    or with ``year_back`` on the year end before its own.

    Columns ``concept``, ``period_end``, ``tagged_value`` and
    ``tagged_filing_id``; one row per concept and period, from the 10-K
    filed first where two share a year end.
    """
    if cells.is_empty() or documents.is_empty():
        return pl.DataFrame(schema=SCHEMA)
    # A prior filing copies its source's accession: the later 10-K that
    # printed the year, whose tag of it is a reprint.
    annual = filings.filter(
        (pl.col("form_type") == "10-K") & ~is_prior_filing(pl.col("id"))
    ).select(
        pl.col("id").alias("tagged_filing_id"),
        pl.col("number").alias("accession"),
        pl.col("fiscal_period_end").alias("_own_end"),
        "filing_date",
    )
    gap = days_between(pl.col("_own_end"), pl.col("period_end"))
    own_year = within(gap, YEAR_GAP_DAYS) if year_back else gap == 0
    docs = documents.filter(
        (pl.col("document_type") == "xbrl") & (pl.col("form_type") == "10-K")
    ).select(pl.col("id").alias("document_id"), "accession")
    found = (
        cells.filter(
            (pl.col("period_months") == 3)
            & (pl.col("unit") == "per_share")
            & pl.col("row_label").str.contains(EPS.pattern)
            & pl.col("value").is_not_null()
        )
        .select(
            "document_id",
            pl.col("row_label").alias("concept"),
            "period_end",
            pl.col("value").round(6).cast(SCHEMA["tagged_value"]).alias("tagged_value"),
        )
        .join(docs, on="document_id")
        .join(annual, on="accession")
        .filter(own_year)
        .sort("filing_date", "tagged_filing_id", "document_id")
        .unique(subset=["concept", "period_end"], keep="first", maintain_order=True)
    )
    return found.select(list(SCHEMA)).cast(SCHEMA)


def with_tagged_q4(
    table: pl.DataFrame,
    filings: pl.DataFrame,
    documents: pl.DataFrame,
    cells: pl.DataFrame,
) -> pl.DataFrame:
    """``table`` with each derived undimensioned Q4 EPS its 10-K tagged
    replaced by that figure, reported by that 10-K, where it lies near the
    derived one (as filed)."""
    tagged = tagged_q4(filings, documents, cells)
    if tagged.is_empty():
        return table
    derived = as_filed()
    near = (pl.col("tagged_value") - derived).abs() <= pl.max_horizontal(
        pl.lit(TOLERANCE), derived.abs() * pl.lit(RELATIVE)
    )
    q4s = (
        table.filter(
            (pl.col("fiscal_quarter") == 4)
            & (pl.col("source_type") == "calculated")
            & (pl.col("axis").fill_null("") == "")
            & (pl.col("statement") == "Income Statement")
        )
        .join(tagged, on=["concept", "period_end"])
        .filter(near.fill_null(False))
        .select(
            "id",
            pl.col("tagged_value").alias("q4"),
            pl.col("tagged_filing_id").alias("q4_filing_id"),
            pl.lit("10-K").alias("q4_source_type"),
        )
    )
    return with_q4s(table, q4s)
