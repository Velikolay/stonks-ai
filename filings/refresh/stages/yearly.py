"""Stage 8: the annual presentation layer.

Reads ``financial_facts_normalized``, ``filings`` and ``financial_rewrites``;
writes ``yearly_financials``. Every non-duplicate 10-K and 20-F row, placed
in the fiscal year of the filing that closed its period, with the figure the
next annual report reprinted for it where that differs, then the yearly
rewrites. A series takes its header and position from its latest period, so
a line stays put in the tree when the filer reorders statements. The
year before the first filing is its prior filing (see
:mod:`..rules.prior_periods`), the first 10-K's comparative column, and is
on the restated basis only: no report of its own is in XBRL.
"""

from __future__ import annotations

import polars as pl

from filings.core.ids import abs_hash_expr
from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of
from filings.core.schemas import YEARLY_FINANCIALS, dtypes_of

from ..rules import ordering
from ..rules.openings import is_opening_fact, is_opening_line, opening_lines
from ..rules.periods import (
    DOMESTIC_ANNUAL_FORMS,
    FOREIGN_ANNUAL_FORMS,
    fiscal_year_of,
    on_own_fiscal_period,
)
from ..rules.prior_periods import as_reprints, filings_with_prior
from ..rules.rewrites import apply_rewrites

SERIES = ["company_id", "statement", "normalized_label", "axis", "member"]


def with_latest_tree_position(rows: pl.DataFrame) -> pl.DataFrame:
    """Each row's header and position as of its series' latest period.

    A section header and a total can share a label. They are separate series,
    otherwise one takes the other's pointer and a header can point at itself.
    """
    series = [*SERIES, "is_abstract"]
    ordered = ordering.sort(rows, [ordering.desc("period_end"), ordering.asc("id")])
    return ordered.with_columns(
        pl.col("abstract_id").first().over(series).alias("abstract_id"),
        pl.col("position").first().over(series).alias("position"),
    )


def annual_rows(data: CompanyData) -> pl.DataFrame:
    filings = filings_with_prior(data).select(
        pl.col("id").alias("fiscal_filing_id"),
        pl.col("fiscal_year").alias("filing_fiscal_year"),
        pl.col("fiscal_period_end").alias("filing_period_end"),
    )
    facts = data.table("financial_facts_normalized").filter(
        pl.col("form_type").is_in([*DOMESTIC_ANNUAL_FORMS, *FOREIGN_ANNUAL_FORMS])
        & ~pl.col("is_duplicate")
    )
    joined = facts.join(filings, on="fiscal_filing_id", how="inner").with_columns(
        fiscal_year_of(
            pl.col("filing_fiscal_year"),
            pl.col("filing_period_end"),
            pl.col("period_end"),
        ).alias("fiscal_year"),
        pl.when(pl.col("form_type").is_in(FOREIGN_ANNUAL_FORMS))
        .then(pl.lit("20-F"))
        .otherwise(pl.lit("10-K"))
        .alias("source_type"),
    )
    placed = on_own_fiscal_period(
        joined, calendar_of(data.table("filings")), quarter=False
    )
    return with_latest_tree_position(placed)


def later_prints(data: CompanyData) -> pl.DataFrame:
    """Every annual figure a later annual report printed for an earlier year.

    A member's earlier year is a row of the later report, which dedup marked
    a duplicate; a line's is the comparative beside the later year.
    """
    filings = data.table("filings").select(
        pl.col("id").alias("filing_id"),
        pl.col("fiscal_period_end").alias("printed_in"),
    )
    facts = (
        data.table("financial_facts_normalized")
        .filter(
            pl.col("form_type").is_in([*DOMESTIC_ANNUAL_FORMS, *FOREIGN_ANNUAL_FORMS])
            & ~pl.col("is_abstract")
        )
        .join(filings, on="filing_id", how="inner")
    )
    key = ["statement", "normalized_label", "axis", "member"]
    rows = facts.filter(pl.col("value").is_not_null()).select(
        *key,
        "period_end",
        "value",
        "filing_id",
        "printed_in",
        "concept",
        "is_duplicate",
    )
    comparatives = facts.filter(
        pl.col("comparative_value").is_not_null()
        & pl.col("comparative_period_end").is_not_null()
    ).select(
        *key,
        pl.col("comparative_period_end").alias("period_end"),
        pl.col("comparative_value").alias("value"),
        "filing_id",
        "printed_in",
        "concept",
        "is_duplicate",
    )
    return pl.concat([rows, comparatives]).filter(
        pl.col("printed_in") > pl.col("period_end")
    )


def with_both_bases(rows: pl.DataFrame, later: pl.DataFrame) -> pl.DataFrame:
    """Each row's figure as filed, and as the next annual report reprinted it.

    ``value`` stays the figure the year's own report filed. ``restated_value``
    is the first later report's figure for the same line or member when it
    differs by more than rounding: 0.1%, the tolerance a reprint in millions
    of a figure in thousands needs. The same amount with the other sign is a
    change of presentation, not a restatement. A year's quarters cannot
    always follow a restated year (the next 10-K is often on a later basis
    than the next 10-Qs), so the year shown stays as filed.

    That report can print one line at several values: two concepts under
    one caption (Alphabet's basic and diluted Class A EPS, its current and
    non-current deferred income taxes), or the line under a new concept
    beside the old one. A report that prints the figure filed, within
    rounding, under any of them restated nothing. Otherwise the reprint is
    the line dedup kept in that report:
    Tesla's 2019 10-K tags total revenue as ``Revenues`` (2018: 21,461
    million, as filed) beside contract revenue alone (19,187), Microsoft's
    FY2025 10-K moved its repurchase total to another concept (FY2024:
    17,259 as filed) and kept the old one for a part (11,960). Then the
    row's own concept, then the print nearest the figure filed. The order
    the rows arrive in decided it before.
    """
    key = ["statement", "normalized_label", "axis", "member", "period_end"]
    numbered = rows.with_columns(pl.int_range(pl.len()).alias("_row"))
    candidates = numbered.select("_row", *key, "concept", "value").join(
        later.select(
            *key,
            pl.col("value").alias("_later"),
            pl.col("filing_id").alias("_later_filing_id"),
            "printed_in",
            pl.col("concept").alias("_later_concept"),
            pl.col("is_duplicate").alias("_later_duplicate"),
        ),
        on=key,
        how="inner",
    )
    within_rounding = (pl.col("_later") - pl.col("value")).abs() <= pl.max_horizontal(
        pl.col("value").abs() / 1000, pl.lit(1)
    )
    first = ordering.distinct_on(
        candidates,
        ["_row"],
        [
            ordering.asc("printed_in"),
            ordering.asc("_later_filing_id"),
            ordering.asc(~within_rounding),
            ordering.asc("_later_duplicate"),
            ordering.asc(pl.col("_later_concept") != pl.col("concept")),
            ordering.asc((pl.col("_later") - pl.col("value")).abs()),
            ordering.asc("_later"),
        ],
    ).select("_row", "_later", "_later_filing_id")
    joined = numbered.join(first, on="_row", how="left").drop("_row")
    gap = (pl.col("_later") - pl.col("value")).abs()
    restated = (
        ~pl.col("is_abstract")
        & (pl.col("_later_filing_id") != pl.col("filing_id"))
        & (gap > pl.max_horizontal(pl.col("value").abs() / 1000, pl.lit(1)))
        & (pl.col("_later") != -pl.col("value"))
    ).fill_null(False)
    return joined.with_columns(
        pl.when(~pl.col("is_abstract")).then(pl.col("value")).alias("original_value"),
        pl.when(~pl.col("is_abstract"))
        .then(pl.col("filing_id"))
        .alias("original_filing_id"),
        pl.when(restated).then(pl.col("_later")).alias("restated_value"),
        pl.when(restated).then(pl.col("_later_filing_id")).alias("restated_filing_id"),
    ).drop("_later", "_later_filing_id")


def with_year_openings(
    rows: pl.DataFrame, lines: pl.DataFrame, opened: pl.DataFrame
) -> pl.DataFrame:
    """``rows`` with an opening balance for each year its report printed none.

    A year opens where the year before closed. A 10-K prints that, but a
    filer that tags the opening under another concept and gives the row no
    role leaves it out: Uber's FY2019-2023 10-Ks tag the opening as cash
    including the held-for-sale disposal group at the prior year's date,
    which edgartools places in the prior year's column. Such a year opens
    at its line's close the year before, as a calculated row, where the
    line closed that year too, and the year's filings printed the line's
    opening or no opening on the statement at all (``opened``: the opening
    facts' line and ``period_end``). Uber's filings to mid-2021 give their
    cash balances no role. A year whose filings opened another line has
    another balance: Meta's and AMD's cash and cash equivalents stayed in
    the cash flow after restricted cash joined the balance they roll
    forward. A printed opening stays as filed.
    """
    if lines.is_empty():
        return rows
    lines = lines.with_columns(pl.col("company_id").cast(pl.Int32))
    line = ["company_id", "statement", "_opening"]
    plain = rows.filter(~pl.col("is_abstract") & (pl.col("axis") == ""))
    closings = plain.filter(pl.col("value").is_not_null()).join(
        lines.rename({"normalized_label": "_opening"}),
        left_on=["company_id", "statement", "normalized_label"],
        right_on=["company_id", "statement", "closing_label"],
        how="inner",
    )
    printed = plain.filter(is_opening_line(lines)).rename(
        {"normalized_label": "_opening"}
    )
    place = (
        ordering.sort(printed, [ordering.desc("period_end"), ordering.asc("id")])
        .unique(subset=line, keep="first")
        .select(
            *line,
            pl.col("concept").alias("_concept"),
            pl.col("label").alias("_label"),
            pl.col("position").alias("_position"),
            pl.col("abstract_id").alias("_abstract_id"),
        )
    )
    # A year's close is its latest date where a 52/53-week year printed two.
    years = ordering.distinct_on(
        closings.select(*line, "fiscal_year", "period_end"),
        [*line, "fiscal_year"],
        [ordering.desc("period_end")],
    )
    candidates = (
        closings.with_columns(pl.col("fiscal_year") + 1)
        .rename({"period_end": "_closed_on"})
        .join(years, on=[*line, "fiscal_year"], how="inner")
        .join(
            printed.select(*line, "fiscal_year"), on=[*line, "fiscal_year"], how="anti"
        )
    )
    # The openings the year's filings printed on the statement, any line.
    printed_in_year = (
        candidates.select(*line, "fiscal_year", "_closed_on", "period_end")
        .join(
            opened.select(
                pl.col("company_id").cast(pl.Int32),
                "statement",
                pl.col("normalized_label").alias("_printed"),
                pl.col("period_end").alias("_opened_on"),
            ),
            on=["company_id", "statement"],
            how="inner",
        )
        .filter(
            (pl.col("_opened_on") > pl.col("_closed_on"))
            & (pl.col("_opened_on") <= pl.col("period_end"))
        )
        .group_by(*line, "fiscal_year")
        .agg((pl.col("_printed") == pl.col("_opening")).any().alias("_own"))
    )
    derived = (
        candidates.join(printed_in_year, on=[*line, "fiscal_year"], how="left")
        .filter(pl.col("_own").fill_null(True))
        .join(place, on=line, how="left")
        .with_columns(
            abs_hash_expr(
                "opening",
                pl.col("company_id"),
                pl.col("statement"),
                pl.col("_opening"),
                pl.col("period_end"),
            ).alias("id"),
            pl.lit(None).alias("parent_id"),
            pl.coalesce("_concept", "concept").alias("concept"),
            pl.coalesce("_label", "label").alias("label"),
            pl.col("_opening").alias("normalized_label"),
            pl.coalesce("_position", "position").alias("position"),
            pl.col("_abstract_id").alias("abstract_id"),
            pl.lit(False).alias("is_synthetic"),
            pl.lit("calculated").alias("source_type"),
        )
    )
    return pl.concat(
        [rows, derived.select(rows.columns).cast(dtypes_of(rows.schema))],
        how="vertical",
    )


def run(data: CompanyData) -> pl.DataFrame:
    rows = (
        as_reprints(with_both_bases(annual_rows(data), later_prints(data)))
        .select(YEARLY_FINANCIALS.columns)
        .cast(YEARLY_FINANCIALS.dtypes)
    )
    normalized = data.table("financial_facts_normalized")
    opened = normalized.filter(is_opening_fact() & ~pl.col("is_abstract"))
    rows = with_year_openings(rows, opening_lines(normalized), opened)
    return apply_rewrites(
        rows, data.table("financial_rewrites"), "yearly", data.company_id
    )
