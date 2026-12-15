"""KPI members under the statements' names.

A KPI's split shares its members with the statement tables: a segment's
figure from prose or a table sits on the same axis and member label as its
revenue line. A filer's own short name for a member, which its XBRL label
gives and a dimension override renames, still reaches the KPI tables: a
mapping written on the release's row ("MIS"), or the model answering with
the name a table printed. Moody's statements read "Moody's Investors
Service" and "Moody's Analytics", relabelled from the filings' MIS and MA,
and its KPI series stood under both names.

A KPI member that is a statement member's label as filed takes that
member's normalized label, on the same axis, where the statements show the
label under that name (:func:`...published.member_renames`).
"""

from __future__ import annotations

import polars as pl

from filings.core.inputs import CompanyData
from filings.kpis import names as naming


def statement_names(data: CompanyData) -> pl.DataFrame:
    """(axis, member as filed) -> the statements' label, as ``member`` and
    ``_name``."""
    return data.table("member_renames").select(
        "axis", pl.col("filed_label").alias("member"), pl.col("member").alias("_name")
    )


def on_statement_names(rows: pl.DataFrame, names: pl.DataFrame) -> pl.DataFrame:
    """``rows`` with each member as filed renamed to the statements' label."""
    if rows.is_empty() or names.is_empty() or "member" not in rows.columns:
        return rows
    renamed = {
        f"{axis}{_SEP}{member}": name for axis, member, name in names.iter_rows()
    }
    key = pl.concat_str(
        [pl.col("axis").fill_null(""), pl.col("member").fill_null("")],
        separator=_SEP,
    )
    return rows.with_columns(
        pl.when(key.is_in(list(renamed)))
        .then(key.replace_strict(renamed, default=None, return_dtype=pl.String))
        .otherwise(pl.col("member"))
        .alias("member")
    )


_SEP = "\x1f"


def on_own_segments(rows: pl.DataFrame, data: CompanyData) -> pl.DataFrame:
    """``rows`` with a segment's figure of a KPI named after that segment
    on the company.

    A KPI that is one segment's measure ("MA Recurring Revenue Share",
    "MIS Rated Issuance Growth") is the company's series. The model filed
    its figures on the segment as often as on the company, and the facts it
    filed on the segment were accepted before the extractor moved them
    (:func:`filings.kpis.proposals.on_own_segment`): the tables read them
    on the company, where the first print of a period wins as for any
    other. A member's names are its statements' label and its labels as
    filed (MA for Moody's Analytics), less those of the company's own
    words alone ("S&P"), read as the extractor reads them
    (:mod:`filings.kpis.names`). Runs on members already under the
    statements' names (:func:`on_statement_names`).
    """
    if rows.is_empty() or "member" not in rows.columns:
        return rows
    defs = (
        data.table("kpi_definitions")
        .filter(pl.col("company_id").is_in([0, data.company_id]))
        .sort("company_id", descending=True)
        .unique(subset=["kpi"], keep="first")
    )
    labels = dict(defs.select("kpi", "label").iter_rows())
    filed: dict[tuple[str, str], list[str]] = {}
    for axis, member, name in statement_names(data).iter_rows():
        filed.setdefault((axis, name), []).append(member)
    company = " ".join(
        data.table("companies")
        .filter(pl.col("id") == data.company_id)["name"]
        .drop_nulls()
        .to_list()
    )
    moved = [
        f"{kpi}{_SEP}{axis}{_SEP}{member}"
        for kpi, axis, member in rows.filter(pl.col("member").fill_null("") != "")
        .select("kpi", pl.col("axis").fill_null(""), "member")
        .unique()
        .iter_rows()
        if any(
            naming.names_in(labels.get(kpi) or "", n)
            for n in [
                member,
                *naming.segment_names(filed.get((axis, member), ()), company),
            ]
        )
    ]
    if not moved:
        return rows
    key = pl.concat_str(
        [pl.col("kpi"), pl.col("axis").fill_null(""), pl.col("member").fill_null("")],
        separator=_SEP,
    )
    own = key.is_in(moved)
    return rows.with_columns(
        pl.when(own).then(pl.lit("")).otherwise(pl.col("axis")).alias("axis"),
        pl.when(own).then(pl.lit("")).otherwise(pl.col("member")).alias("member"),
    )
