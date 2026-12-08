"""Q4 earnings per share as the year's own 10-K tagged it.

Until the SEC dropped selected quarterly data from the 10-K (fiscal years
ending in 2021), a 10-K printed each quarter of the year, and its XBRL tags
the fourth quarter's EPS for the three months to the year's end. That is
the filer's figure, so it replaces the Q4 the quarterly stage derived
(:mod:`.eps`, :mod:`.q4`): Mastercard's fourth quarter of 2011 earned 19
million, 0.15 a share, where the year less nine months gave 20 million and
0.16, and Broadcom's fiscal 2015 fourth quarter 1.49, on a diluted count its
convertible notes raised to 288 million, where both derivations gave 1.55.

The figure is read from EDGAR's company facts for that 10-K (document type
``xbrl``, :mod:`filings.documents.xbrl_facts`), which the KPI tables read
too. Only the 10-K that closed the year counts: a later 10-K reprints the
quarter on its own share count (Mastercard's FY2013 10-K, after its 10-for-1
split, gives 2011's diluted EPS as 1.48 for the year).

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

import polars as pl

from .eps import EPS

TOLERANCE = Decimal("0.10")
RELATIVE = Decimal("0.10")


def tagged_q4(
    filings: pl.DataFrame, documents: pl.DataFrame, cells: pl.DataFrame
) -> pl.DataFrame:
    """Each 10-K's own three-month EPS for the quarter ending on its year end.

    Columns ``concept``, ``period_end``, ``tagged_value`` and ``tagged_filing_id``.
    """
    schema = {
        "concept": pl.Utf8,
        "period_end": pl.Date,
        "tagged_value": pl.Decimal(38, 10),
        "tagged_filing_id": pl.Int64,
    }
    if cells.is_empty() or documents.is_empty():
        return pl.DataFrame(schema=schema)
    annual = filings.filter(pl.col("form_type") == "10-K").select(
        pl.col("id").alias("tagged_filing_id"),
        pl.col("number").alias("accession"),
        pl.col("fiscal_period_end").alias("period_end"),
    )
    docs = documents.filter(
        (pl.col("document_type") == "xbrl") & (pl.col("form_type") == "10-K")
    ).select(pl.col("id").alias("document_id"), "accession")
    found = (
        cells.filter(
            (pl.col("period_months") == 3)
            & pl.col("row_label").str.contains(EPS.pattern)
            & pl.col("value").is_not_null()
        )
        .select(
            "document_id",
            pl.col("row_label").alias("concept"),
            "period_end",
            pl.col("value").round(6).cast(schema["tagged_value"]).alias("tagged_value"),
        )
        .join(docs, on="document_id")
        # The 10-K whose own year ends on the quarter's end.
        .join(annual, on=["accession", "period_end"])
        .unique(subset=["concept", "period_end"], keep="first", maintain_order=True)
    )
    return found.select(list(schema)).cast(schema)


def with_tagged_q4(
    table: pl.DataFrame,
    filings: pl.DataFrame,
    documents: pl.DataFrame,
    cells: pl.DataFrame,
) -> pl.DataFrame:
    """``table`` with each derived undimensioned Q4 EPS its 10-K tagged
    replaced by that figure, as reported by that 10-K."""
    tagged = tagged_q4(filings, documents, cells)
    if tagged.is_empty():
        return table
    derived = (
        (pl.col("fiscal_quarter") == 4)
        & (pl.col("source_type") == "calculated")
        & (pl.col("axis").fill_null("") == "")
        & (pl.col("statement") == "Income Statement")
    )
    joined = table.join(tagged, on=["concept", "period_end"], how="left")
    gap = (pl.col("tagged_value") - pl.col("value")).abs()
    near = gap <= pl.max_horizontal(
        pl.lit(TOLERANCE), pl.col("value").abs() * pl.lit(RELATIVE)
    )
    hit = (derived & pl.col("tagged_value").is_not_null() & near).fill_null(False)
    same = (pl.col("value") == pl.col("original_value")).fill_null(True)
    value_type = table.schema["value"]
    return joined.with_columns(
        pl.when(hit & same)
        .then(pl.col("tagged_value").cast(value_type))
        .otherwise(pl.col("value"))
        .alias("value"),
        pl.when(hit)
        .then(pl.col("tagged_value").cast(value_type))
        .otherwise(pl.col("original_value"))
        .alias("original_value"),
        pl.when(hit)
        .then(pl.lit("10-K"))
        .otherwise(pl.col("source_type"))
        .alias("source_type"),
        pl.when(hit & same)
        .then(pl.col("tagged_filing_id").cast(table.schema["filing_id"]))
        .otherwise(pl.col("filing_id"))
        .alias("filing_id"),
        pl.when(hit)
        .then(pl.col("tagged_filing_id").cast(table.schema["original_filing_id"]))
        .otherwise(pl.col("original_filing_id"))
        .alias("original_filing_id"),
    ).drop("tagged_value", "tagged_filing_id")
