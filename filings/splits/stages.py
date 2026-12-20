"""The splits pipeline: stock splits from the documents, then from every
source.

- ``document_splits``: the releases' reprints and the sentences
  ``make documents-extract`` found, with no filing.
- ``stock_splits``: those, the filings' evidence the statements published
  in ``filing_splits``, and the overrides, which the KPI charts read and
  diagnostic ``11`` lists the conflicts of.

The detection and the rules are in :mod:`filings.splits`.
"""

from __future__ import annotations

from decimal import Decimal
from fractions import Fraction

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.pipelines import Pipeline, Stage
from filings.core.schemas import (
    DOCUMENT_SPLITS,
    STOCK_SPLIT_OVERRIDES,
    STOCK_SPLITS,
)

from .evidence import FILINGS, Evidence, from_documents
from .releases import release_print
from .reprints import Print, detect
from .resolve import resolve
from .rows import first_filed, overrides, split_frame
from .text import Mention

#: Documents that are a filing's own content: its tagged facts from EDGAR's
#: company facts, its MD&A and its headcount section. Read as documents they
#: would confirm the filings with the filings' own figures.
FILING_DOCUMENTS = ("xbrl", "mdna", "employees")

#: Words of a cell that make it a weighted share count or EPS row.
_EPS_OR_SHARES = r"(?i)(dilut|basic)"


def release_prints(cells: pl.DataFrame, documents: pl.DataFrame) -> list[Print]:
    """The releases' EPS and share-count cells as prints."""
    rows = cells.filter(
        pl.col("period_end").is_not_null()
        & pl.col("value").is_not_null()
        & ~pl.col("column_kind").fill_null("").is_in(["yoy", "forecast"])
        & pl.col("unit").is_in(["per_share", "count"])
        & (
            pl.col("row_label").fill_null("") + " " + pl.col("row_path").fill_null("")
        ).str.contains(_EPS_OR_SHARES)
    ).join(
        documents.filter(~pl.col("document_type").is_in(FILING_DOCUMENTS)).select(
            pl.col("id").alias("document_id"), "published_date"
        ),
        on="document_id",
        how="inner",
    )
    out = []
    for r in rows.iter_rows(named=True):
        p = release_print(
            r["company_id"],
            r["document_id"],
            r["published_date"],
            r["row_path"] or "",
            r["row_label"] or "",
            r["column_header"] or "",
            r["unit"],
            r["period_end"],
            r["period_months"],
            Decimal(r["value"]),
            Decimal(r["scale"] if r["scale"] is not None else 1),
        )
        if p is not None:
            out.append(p)
    return out


def mentions(found: pl.DataFrame, documents: pl.DataFrame) -> list[Mention]:
    """The sentences, in order of publication, then of the text: of two a
    document gives, the first is quoted."""
    rows = found.join(
        documents.select(pl.col("id").alias("document_id"), "published_date", "url"),
        on="document_id",
        how="inner",
    ).sort("published_date", "document_id", "id")
    return [
        Mention(
            company_id=r["company_id"],
            published=r["published_date"],
            url=r["url"],
            ratio=Fraction(r["new_shares"], r["old_shares"]),
            effective=r["effective_date"],
            month=(
                (r["month_start"], r["month_end"])
                if r["month_start"] is not None
                else None
            ),
            quote=r["quote"],
        )
        for r in rows.iter_rows(named=True)
    ]


def document_evidence(data: CompanyData) -> list[Evidence]:
    documents = data.table("source_documents")
    urls = dict(zip(documents["id"].to_list(), documents["url"].to_list()))
    return from_documents(
        detect(release_prints(data.table("document_cells"), documents)),
        mentions(data.table("document_split_mentions"), documents),
        lambda did: urls.get(did) or "",
    )


def _evidence_row(e: Evidence) -> dict:
    """A ``document_splits`` row."""
    return dict(
        company_id=e.company_id,
        source=e.source,
        new_shares=e.ratio.numerator,
        old_shares=e.ratio.denominator,
        after_date=e.after,
        by_date=e.by,
        stated_date=e.stated,
        month_start=e.month[0] if e.month else None,
        month_end=e.month[1] if e.month else None,
        first_published=e.first_published,
        last_published=e.last_published,
        is_confirmed=e.is_confirmed,
        reprints=e.reprints,
        periods=e.periods,
        source_url=e.source_url,
        quote=e.quote,
    )


def _evidence(r: dict, url: str = "source_url", quote: str = "quote") -> Evidence:
    """A row of ``document_splits``, or the filings' evidence in a row of
    ``filing_splits``, whose own URL and quote are ``evidence_url`` and
    ``evidence_quote`` and which has no sentence's dates."""
    start = r.get("month_start")
    return Evidence(
        company_id=r["company_id"],
        source=r.get("source", FILINGS),
        ratio=Fraction(r["new_shares"], r["old_shares"]),
        after=r["after_date"],
        by=r["by_date"],
        stated=r.get("stated_date"),
        month=(start, r["month_end"]) if start is not None else None,
        first_published=r.get("first_published"),
        last_published=r.get("last_published"),
        is_confirmed=r["is_confirmed"],
        reprints=r["reprints"],
        periods=r["periods"],
        source_url=r[url],
        quote=r[quote],
    )


def run_document_splits(data: CompanyData) -> pl.DataFrame:
    rows = [_evidence_row(e) for e in document_evidence(data)]
    return pl.DataFrame(rows, schema=DOCUMENT_SPLITS.schema)


def run_stock_splits(data: CompanyData) -> pl.DataFrame:
    splits = resolve(
        [
            _evidence(r, url="evidence_url", quote="evidence_quote")
            for r in data.table("filing_splits").iter_rows(named=True)
            if FILINGS in r["sources"].split("+")
        ],
        [_evidence(r) for r in data.table("document_splits").iter_rows(named=True)],
        overrides(data.table("stock_split_overrides"), data.company_id),
        first_filed(data.table("filings"), data.company_id),
    )
    return split_frame(STOCK_SPLITS.schema, splits)


SPLITS = Pipeline(
    "splits",
    (
        Stage(
            "document_splits",
            DOCUMENT_SPLITS,
            ("document_cells", "source_documents", "document_split_mentions"),
            run_document_splits,
        ),
        Stage(
            "stock_splits",
            STOCK_SPLITS,
            ("filing_splits", "document_splits", "filings"),
            run_stock_splits,
        ),
    ),
    config=(STOCK_SPLIT_OVERRIDES,),
    publishes=("stock_splits",),
)
