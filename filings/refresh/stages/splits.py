"""Stock splits, from each source on its own, then from all of them.

- ``filing_splits`` (financials): the filings' reprints and the overrides.
  The statements read its applied rows and nothing else, so a document
  never changes a financial figure.
- ``document_splits`` (splits): the releases' reprints and the sentences
  ``make documents-extract`` found, with no filing.
- ``stock_splits`` (splits): both and the overrides, which the KPI charts
  read and diagnostic ``11`` lists the conflicts of.

The detection and the rules are in :mod:`filings.splits`.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from fractions import Fraction
from typing import Iterable, Optional

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.schemas import DOCUMENT_SPLITS, FILING_SPLITS, STOCK_SPLITS, Table

from ...splits.evidence import FILINGS, Evidence, from_documents, from_filings
from ...splits.releases import release_print
from ...splits.reprints import Print, detect, is_split_concept
from ...splits.resolve import PIN, Override, Split, resolve
from ...splits.text import Mention


def _first_filed(data: CompanyData) -> dict[int, date]:
    filings = data.table("filings")
    if filings.is_empty():
        return {}
    return {data.company_id: filings["filing_date"].min()}  # type: ignore[dict-item]


def overrides(data: CompanyData) -> list[Override]:
    """The company's rows of ``stock_split_overrides``."""
    frame = data.table("stock_split_overrides").filter(
        pl.col("company_id") == data.company_id
    )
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
        for r in frame.iter_rows(named=True)
    ]


# --- Filings ----------------------------------------------------------------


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
        overrides(data),
        _first_filed(data),
    )
    return frame(FILING_SPLITS, splits)


# --- Documents --------------------------------------------------------------

#: Documents that are a filing's own content: its tagged facts from EDGAR's
#: company facts and its MD&A. Read as documents they would confirm the
#: filings with the filings' own figures.
FILING_DOCUMENTS = ("xbrl", "mdna")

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


# --- Every source -------------------------------------------------------------


def run_stock_splits(data: CompanyData) -> pl.DataFrame:
    splits = resolve(
        [
            _evidence(r, url="evidence_url", quote="evidence_quote")
            for r in data.table("filing_splits").iter_rows(named=True)
            if FILINGS in r["sources"].split("+")
        ],
        [_evidence(r) for r in data.table("document_splits").iter_rows(named=True)],
        overrides(data),
        _first_filed(data),
    )
    return frame(STOCK_SPLITS, splits)


def frame(table: Table, splits: Iterable[Split]) -> pl.DataFrame:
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
        pl.DataFrame(rows, schema=table.schema, orient="row")
        .sort("is_applied", "is_confirmed", descending=True, maintain_order=True)
        .unique(
            ["company_id", "effective_date", "new_shares", "old_shares"],
            keep="first",
            maintain_order=True,
        )
        .sort("company_id", "effective_date", "new_shares", "old_shares")
    )
