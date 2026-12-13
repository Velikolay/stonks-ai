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

from ...inputs import CompanyData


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
