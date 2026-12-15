"""Stock splits the filings' reprints show, with the split overrides.

``filing_splits`` (financials) is the only split table the statements
read, so a document never changes a financial figure. The splits pipeline
(:mod:`filings.splits.stages`) adds the documents' evidence for the KPI
charts. The detection and the rules are in :mod:`filings.splits`.
"""

from __future__ import annotations

from decimal import Decimal

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.schemas import FILING_SPLITS
from filings.splits.evidence import Evidence, from_filings
from filings.splits.reprints import Print, detect, is_split_concept
from filings.splits.resolve import resolve
from filings.splits.rows import first_filed, overrides, split_frame


def filing_prints(facts: pl.DataFrame, filings: pl.DataFrame) -> list[Print]:
    """Each EPS and share-count fact as filed, and its comparative."""
    concepts = [
        c for c in facts["concept"].unique().to_list() if c and is_split_concept(c)
    ]
    rows = facts.filter(
        pl.col("concept").is_in(concepts) & ~pl.col("is_abstract").fill_null(False)
    ).join(
        filings.select(pl.col("id").alias("filing_id"), "filing_date"),
        on="filing_id",
        how="inner",
    )
    out = []
    for r in rows.iter_rows(named=True):
        base = dict(
            company_id=r["company_id"],
            filing_id=r["filing_id"],
            filed=r["filing_date"],
            concept=r["concept"],
            axis=r["axis"] or "",
            member=r["member"] or "",
            period=r["period"] or "",
        )
        if r["value"] is not None and r["period_end"] is not None:
            out.append(
                Print(period_end=r["period_end"], value=Decimal(r["value"]), **base)
            )
        if r["comparative_value"] is not None and r["comparative_period_end"]:
            out.append(
                Print(
                    period_end=r["comparative_period_end"],
                    value=Decimal(r["comparative_value"]),
                    **base,
                )
            )
    return out


def filing_evidence(data: CompanyData) -> list[Evidence]:
    filings = data.table("filings")
    urls = dict(zip(filings["id"].to_list(), filings["public_url"].to_list()))
    proposals = detect(filing_prints(data.table("financial_facts"), filings))
    return from_filings(proposals, lambda fid: urls.get(fid) or "")


def run_filing_splits(data: CompanyData) -> pl.DataFrame:
    splits = resolve(
        filing_evidence(data),
        [],
        overrides(data.table("stock_split_overrides"), data.company_id),
        first_filed(data.table("filings"), data.company_id),
    )
    return split_frame(FILING_SPLITS.schema, splits)
