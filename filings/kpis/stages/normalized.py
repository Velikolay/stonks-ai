"""Stage: ``kpi_facts_normalized``.

Reads ``document_cells``, ``source_documents``, ``filings``, the lines and
member labels the statements publish (:mod:`...published`) and the KPI
overrides; writes one row per KPI value printed anywhere, and one per
statement figure of a KPI the catalog binds to a statement line
(:mod:`.statements`):

1. A KPI's definition is the company's row, else the global one.
2. A cell maps to the first mapping that matches it: company rows before
   global ones, a row with a path, document-type or column condition before
   one without, then by id. ``row_pattern`` must match the whole row label,
   ``path_pattern`` anywhere in the section path or table title, and
   ``column_pattern`` anywhere in the column header, all ignoring case. A
   table that puts the region in the row and the measure in the column
   ("Visa Inc." under "Total Volume ($ billions)") is read that way.
3. Its column is placed in the fiscal calendar (:mod:`.calendar`); a column
   that cannot be placed is left out, which ``17`` lists.
4. Value = printed value × (mapping scale, else the table's scale) × weight.
5. Actuals read from prose join as further prints: the accepted facts of
   ``kpi_prose_facts`` and every row of ``kpi_manual_facts``.
6. A document whose tables print no scale takes the one its anchors match
   the statements at (``with_unstated_scale``).
7. Dedup per KPI, cut and period: a print of the period's own documents
   before a later document's reprint of it, whatever their sources; then by
   ``source``: the statement figure, a
   tagged fact, a table cell, then an extracted fact (a calculated statement
   quarter every print contradicts after the tables; a tagged fact of a
   period its filing did not report on, a comparative, after every print as
   a statement reprint does); then the earliest
   document (the period's own release), then the release before letters,
   commentary, supplements and decks, then the finer scale, then position
   in the document. A table or prose winner that is another print rounded
   to its own last digit yields to the finest such print (``_finest_print``),
   and a prose figure its sentence hedges ("over", "approximately") to the
   finest exact print within 5% of it on the hedge's side
   (``_exact_for_hedged``). Later prints are kept as duplicates, so ``17`` can compare them.

A mapping bounded by ``from_period``/``to_period`` applies only inside its
bounds, and a cell outside them falls through to the next mapping. A mapping
to the KPI ``ignore`` drops what it matches. A cell whose period had not
ended when its document was published is dropped: it is a forecast column or
an empty workbook column.
"""

from __future__ import annotations

import re
from bisect import bisect_right
from datetime import date
from decimal import ROUND_HALF_UP, Decimal
from functools import lru_cache
from typing import Optional

import polars as pl

from filings.core.ids import abs_hash_expr
from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of
from filings.core.schemas import KPI_FACTS_NORMALIZED
from filings.documents.place_counts import SENTENCE_PATH
from filings.fiscal_periods import FiscalCalendar
from filings.kpis.stages.calendar import resolve
from filings.kpis.stages.facts import accepted_facts
from filings.kpis.stages.members import on_statement_names, statement_names
from filings.kpis.stages.statements import (
    AGREES,
    REPRINTED,
    SOURCE_RANK,
    statement_rows,
)

#: Document types in the order a tie on date is broken.
DOCUMENT_RANK = {
    "release": 0,
    "letter": 1,
    "commentary": 2,
    "supplement": 3,
    "remarks": 4,
    "transcript": 5,
    "deck": 6,
    "mdna": 7,
    # The same filing's headcount section (``filings.documents.employees``).
    "employees": 7,
    "xbrl": 8,
}


def definitions(data: CompanyData) -> pl.DataFrame:
    """The company's KPI definitions: its own rows, else the global ones."""
    defs = data.table("kpi_definitions").filter(
        pl.col("company_id").is_in([0, data.company_id])
    )
    return (
        defs.sort("company_id", descending=True)
        .unique(subset=["kpi"], keep="first", maintain_order=True)
        .sort("kpi")
    )


#: A mapping to this KPI drops the cells it matches: a company row that
#: blocks a global mapping where a table prints something else under the
#: same label.
IGNORE = "ignore"


def _mappings(data: CompanyData, kpis: set[str]) -> list[dict]:
    rows = (
        data.table("kpi_mappings")
        .filter(
            pl.col("company_id").is_in([0, data.company_id])
            & pl.col("kpi").is_in([*kpis, IGNORE])
        )
        .to_dicts()
    )
    rows.sort(
        key=lambda r: (
            r["company_id"] != data.company_id,
            r["path_pattern"] is None
            and r["document_type"] is None
            and r.get("column_pattern") is None,
            r["id"],
        )
    )
    return rows


def _names_sentences(path_pattern: Optional[str]) -> bool:
    """Whether a path pattern finds a sentence's path and no table's: a
    pattern that also finds a table at the top level only rules tables
    out."""
    if not path_pattern:
        return False
    pattern = _compile(path_pattern)
    return bool(pattern.search(SENTENCE_PATH)) and not pattern.search(" > ")


@lru_cache(maxsize=4096)
def _compile(pattern: str) -> re.Pattern[str]:
    return re.compile(pattern, re.I)


#: A row of trailing twelve months: "Free cash flow -- TTM", "Net income
#: attributable to common stockholders – TTM (GAAP)".
_TRAILING = re.compile(
    r"\b(?:ttm|ltm)\b|trailing[\s-]+twelve|last\s+twelve\s+months", re.I
)


def matching_mappings(
    mappings: list[dict],
    row_label: str,
    path: str,
    document_type: str,
    pdf: bool = False,
    sentence: bool = False,
) -> list[dict]:
    """Every mapping a cell's row matches, in precedence order.

    A sentence read as cells (counts listed by place, a negative table
    index, ``row_path`` ``(sentence)``) is read only by a mapping whose
    ``path_pattern`` names that path (``^\\(sentence\\)``): a table mapping,
    its path pattern a table's (``^ >``), one that only rules some tables
    out (``^(?!.*segment)``) or none, never reads one.

    A PDF's table (a data supplement an IR site posts) is read only by a
    mapping that names its document type: its glyphs are placed by where
    they sit, and most such tables repeat an exhibit EDGAR holds as HTML,
    so a company opts in where the PDF is the only copy (Visa's
    operational performance data from fiscal 2018).

    A row of trailing twelve months is read only by a mapping whose own
    pattern names them (Amazon's free cash flow "-- TTM"): under a quarter's
    column it is no quarter's figure, and Tesla's "Net income attributable
    to common stockholders – TTM (GAAP)" had read as its quarterly net
    income. An ``ignore`` row still takes it.
    """
    trailing = bool(_TRAILING.search(row_label))
    found = []
    for m in mappings:
        if not _compile(m["row_pattern"]).fullmatch(row_label.strip()):
            continue
        if trailing and m["kpi"] != IGNORE and not _TRAILING.search(m["row_pattern"]):
            continue
        if m["path_pattern"] and not _compile(m["path_pattern"]).search(path):
            continue
        if m["document_type"] and m["document_type"] != document_type:
            continue
        if pdf and not m["document_type"]:
            continue
        if sentence and not _names_sentences(m["path_pattern"]):
            continue
        found.append(m)
    return found


def _in_columns(candidates: pl.DataFrame, mappings: list[dict]) -> pl.DataFrame:
    """The candidates whose column header their mapping's ``column_pattern``
    finds; a mapping without one takes every column."""
    patterns = {
        m["id"]: m["column_pattern"] for m in mappings if m.get("column_pattern")
    }
    if not patterns or candidates.is_empty():
        return candidates
    pairs = (
        candidates.filter(pl.col("mapping_id").is_in(list(patterns)))
        .select("mapping_id", "column_header")
        .unique()
    )
    kept = [
        (mid, header)
        for mid, header in pairs.iter_rows()
        if _compile(patterns[mid]).search(header or "")
    ]
    allowed = pl.DataFrame(
        kept,
        schema={"mapping_id": pl.Int32, "column_header": pl.String},
        orient="row",
    ).with_columns(pl.lit(True).alias("_column_ok"))
    return (
        candidates.join(
            allowed, on=["mapping_id", "column_header"], how="left", nulls_equal=True
        )
        .filter(
            ~pl.col("mapping_id").is_in(list(patterns))
            | pl.col("_column_ok").is_not_null()
        )
        .drop("_column_ok")
    )


def _bound_ends(data: CompanyData, rows: pl.DataFrame) -> pl.DataFrame:
    """Rows with ``_bound_end``: the period end a mapping's bounds are tested on.

    Resolved as a balance would be, so a column places whenever its date or
    label does, whatever the KPI's aggregation.
    """
    calendar = calendar_of(data.table("filings"))
    keys = rows.select("period_end", "period_months", "fiscal_label").unique()
    ends = []
    for end, months, label in keys.iter_rows():
        found = resolve(calendar, end, months, label, stock=True)
        ends.append((end, months, label, found[3] if found else None))
    lookup = pl.DataFrame(
        ends,
        schema={
            "period_end": pl.Date,
            "period_months": pl.Int32,
            "fiscal_label": pl.String,
            "_bound_end": pl.Date,
        },
        orient="row",
    )
    return rows.join(
        lookup,
        on=["period_end", "period_months", "fiscal_label"],
        how="left",
        nulls_equal=True,
    )


def table_rows(
    data: CompanyData, defs: pl.DataFrame, forecast: bool = False
) -> pl.DataFrame:
    """Mapped, placed table cells, before dedup.

    With ``forecast``, the cells of forecast columns ("Q4'21 Forecast")
    instead: a mapping that reads a row's results reads its forecast too,
    and only a period still to end when the document came out is kept.
    """
    # A filing's tagged facts are its own where they are for the filing's
    # fiscal period as ``filings`` holds it now: a document keeps the period
    # it was stored with, which a later correction of the cover (NVIDIA's
    # fiscal 2021 10-Qs) leaves behind.
    filed = (
        data.table("filings")
        .select(
            pl.col("number").alias("_accession"),
            pl.col("fiscal_year").alias("_filed_year"),
            pl.col("fiscal_quarter").alias("_filed_quarter"),
        )
        .unique("_accession", keep="first")
    )
    docs = (
        data.table("source_documents")
        .with_columns(pl.col("accession").alias("_accession"))
        .join(filed, on="_accession", how="left")
        .select(
            pl.col("id").alias("document_id"),
            "document_type",
            "published_date",
            pl.col("url").alias("source_url"),
            pl.coalesce("_filed_year", "fiscal_year").alias("_doc_year"),
            pl.coalesce("_filed_quarter", "fiscal_quarter").alias("_doc_quarter"),
            pl.col("form_type").alias("_doc_form"),
            (pl.col("content_type") == "pdf").fill_null(False).alias("_pdf"),
        )
    )
    # An ``other`` column (a basis or adjustment its header names:
    # "Adjusted*", "excluding these effects") is read only by a mapping
    # whose ``column_kind`` says so, in the columns its pattern finds.
    kinds = ["forecast"] if forecast else ["period", "yoy", "other"]
    cells = (
        data.table("document_cells")
        .filter(pl.col("value").is_not_null())
        .with_columns(
            # A table that states a scale anywhere: a cell at scale 1 in it
            # is an exception it states ("in thousands, except ARM").
            (pl.col("scale").max().over("document_id", "table_index") > 1).alias(
                "_table_scaled"
            )
        )
    )
    facts = cells.filter(pl.col("column_kind").is_in(kinds))
    if forecast:
        facts = pl.concat(
            [
                facts.with_columns(
                    pl.lit("").alias("_basis"), pl.lit("").alias("_bound")
                ),
                outlook_cells(cells),
            ],
            how="diagonal_relaxed",
        )
    facts = facts.join(docs, on="document_id", how="inner")
    if facts.is_empty() or defs.is_empty():
        return pl.DataFrame()
    mappings = _mappings(data, set(defs["kpi"]))
    facts = facts.with_columns((pl.col("table_index") < 0).alias("_sentence"))
    keys = facts.select(
        "row_label", "row_path", "table_title", "document_type", "_pdf", "_sentence"
    ).unique()
    matched = []
    for label, path, title, doc_type, pdf, sentence in keys.iter_rows():
        found = matching_mappings(
            mappings, label, f"{path} > {title}", doc_type, bool(pdf), bool(sentence)
        )
        for rank, m in enumerate(found):
            matched.append((label, path, title, doc_type, pdf, sentence, m["id"], rank))
    if not matched:
        return pl.DataFrame()
    key_map = pl.DataFrame(
        matched,
        schema={
            "row_label": pl.String,
            "row_path": pl.String,
            "table_title": pl.String,
            "document_type": pl.String,
            "_pdf": pl.Boolean,
            "_sentence": pl.Boolean,
            "mapping_id": pl.Int32,
            "_rank": pl.Int32,
        },
        orient="row",
    )
    by_id = pl.DataFrame(
        [
            {
                "mapping_id": m["id"],
                "kpi": m["kpi"],
                "axis": m["axis"] or "",
                "member": m["member"] or "",
                "mapping_scale": m["scale"],
                "mapping_weight": m["weight"],
                "from_period": m["from_period"],
                "to_period": m["to_period"],
                "_column_kind": m.get("column_kind") or "period",
            }
            for m in mappings
        ],
        schema={
            "mapping_id": pl.Int32,
            "kpi": pl.String,
            "axis": pl.String,
            "member": pl.String,
            "mapping_scale": KPI_FACTS_NORMALIZED.schema["value"],
            "mapping_weight": KPI_FACTS_NORMALIZED.schema["value"],
            "from_period": pl.Date,
            "to_period": pl.Date,
            "_column_kind": pl.String,
        },
    )
    # A mapping written on the release's own name for a member reads it
    # under the statements' name (.members).
    by_id = on_statement_names(by_id, statement_names(data))
    candidates = facts.join(
        key_map,
        on=[
            "row_label",
            "row_path",
            "table_title",
            "document_type",
            "_pdf",
            "_sentence",
        ],
        how="inner",
        nulls_equal=True,
    ).join(by_id, on="mapping_id", how="inner")
    candidates = _in_columns(candidates, mappings)
    # A bounded mapping applies only inside its bounds; outside them the cell
    # falls through to the next mapping that matches it.
    # A mapping reads one kind of column: a growth KPI the year-over-year
    # change columns, a mapping of another basis the ``other`` columns its
    # pattern names, every other KPI the period columns beside them.
    candidates = candidates.filter(
        pl.col("_column_kind") == "period"
        if forecast
        else pl.col("column_kind") == pl.col("_column_kind")
    )
    in_bounds = _bound_ends(data, candidates).filter(
        (pl.col("from_period").is_null() & pl.col("to_period").is_null())
        | (
            pl.col("_bound_end").is_not_null()
            & (
                pl.col("from_period").is_null()
                | (pl.col("_bound_end") >= pl.col("from_period"))
            )
            & (
                pl.col("to_period").is_null()
                | (pl.col("_bound_end") <= pl.col("to_period"))
            )
        )
    )
    rows = (
        _on_column_basis(
            in_bounds.sort("_rank").unique(
                subset=["id"], keep="first", maintain_order=True
            )
        )
        .filter(pl.col("kpi") != IGNORE)
        .join(
            defs.select("kpi", "aggregation", pl.col("unit").alias("_kpi_unit")),
            on="kpi",
            how="inner",
        )
        # A percent KPI takes percent cells only, and no other KPI takes a
        # percent or basis-point cell: releases print "% of revenue" columns
        # under the same row labels and period headers as the amounts. A
        # ratio cell (XBRL tags a tax rate as 0.40) is a percent KPI's when
        # its mapping says how to scale it.
        .filter(
            pl.when(pl.col("_kpi_unit") == "percent")
            .then(
                (pl.col("unit") == "percent")
                # A ratio (XBRL's 0.40) or basis points (Walmart's "~520
                # bps" eCommerce contribution to comp) is a percent KPI's
                # where its mapping says how to scale it.
                | (
                    pl.col("unit").is_in(["ratio", "bps"])
                    & pl.col("mapping_scale").is_not_null()
                )
            )
            .otherwise(~pl.col("unit").is_in(["percent", "bps"]))
        )
    )
    # A period that had not ended when the document came out is a forecast or
    # an empty workbook column, never a result; a forecast of an ended period
    # is a result mislabelled.
    # A tagged fact of a period its filing did not report on is the filing's
    # comparative: a reprint, as a statement figure printed only by a later
    # filing is (Walmart's FY2010 second-quarter 10-Q tags FY2009's half
    # year at 10,164 million, where FY2009's own release printed 9,983).
    comparative = (pl.col("document_type") == "xbrl") & (
        (pl.col("fiscal_year") != pl.col("_doc_year"))
        | (pl.col("fiscal_quarter") != pl.col("_doc_quarter"))
    ).fill_null(False)
    ended = pl.col("period_end").is_null() | (
        pl.col("period_end") <= pl.col("published_date")
    )
    return (
        _placed(data, _on_cover_period(rows))
        .filter(
            (pl.col("period_end") > pl.col("published_date")) if forecast else ended
        )
        .with_columns(
            (
                pl.col("value")
                * pl.coalesce("mapping_scale", "scale")
                * pl.col("mapping_weight").fill_null(1)
            )
            .cast(KPI_FACTS_NORMALIZED.schema["value"])
            .alias("value"),
            pl.coalesce("mapping_scale", "scale").cast(pl.Float64).alias("_scale"),
            (
                pl.col("mapping_scale").is_null()
                & (pl.col("scale") == 1)
                & ~pl.col("_table_scaled").fill_null(False)
                & (pl.col("_kpi_unit") == "usd")
            ).alias("_unscaled"),
            # A fact a 10-Q or 10-K tagged (EDGAR's company facts) is a
            # document of type xbrl: its row label is the concept.
            pl.when(pl.col("document_type") == "xbrl")
            .then(pl.lit("company_facts"))
            .otherwise(pl.lit("table"))
            .alias("source"),
            comparative.alias("_comparative"),
            pl.lit("reported").alias("source_type"),
            pl.col("value").alias("_printed"),
            _printed_decimals().alias("_decimals"),
            pl.col("id").alias("document_cell_id"),
            pl.lit(None, dtype=pl.Int32).alias("prose_fact_id"),
            # A sentence of prose read as cells (a negative table index:
            # counts listed by place) is quoted whole; a table cell as "row
            # label | column header | printed value".
            pl.when(pl.col("table_index") < 0)
            .then(pl.col("table_title"))
            .otherwise(
                pl.concat_str(
                    [pl.col("row_label"), pl.col("column_header"), pl.col("raw_text")],
                    separator=" | ",
                )
            )
            # Quoted as a statement reprint is, which is how the period
            # stage knows it (.statements.is_reprint).
            .add(
                pl.when(comparative)
                .then(
                    pl.concat_str(
                        [
                            pl.lit(REPRINTED),
                            pl.col("_doc_form").fill_null("filing"),
                            pl.lit(" filed "),
                            pl.col("published_date").cast(pl.String),
                        ]
                    )
                )
                .otherwise(pl.lit(""))
            ).alias("source_quote"),
            pl.col("document_type")
            .replace_strict(DOCUMENT_RANK, default=9, return_dtype=pl.Int32)
            .alias("_doc_rank"),
        )
    )


def _printed_decimals() -> pl.Expr:
    """The decimal places of a cell's printed figure, None where it prints
    none ("—", "flat"): "4,000" in millions is exact to the million, where
    its value, 4E+9, says nothing of the zeros printed."""
    raw = pl.col("raw_text").fill_null("")
    return (
        pl.when(raw.str.contains(r"\d"))
        .then(
            raw.str.extract(r"^[^\d]*\d[\d,]*\.(\d+)", 1)
            .str.len_chars()
            .fill_null(0)
            .cast(pl.Int32)
        )
        .otherwise(pl.lit(None, dtype=pl.Int32))
    )


#: A release figure within this share of the statement figure is the same
#: figure.
SAME_FIGURE = 0.005
#: Scales a table may be printed in without saying so.
UNSTATED_SCALES = (1, 1_000, 1_000_000, 1_000_000_000)


def with_unstated_scale(
    defs: pl.DataFrame, rows: pl.DataFrame, statements: pl.DataFrame
) -> pl.DataFrame:
    """Read the scale a document leaves unsaid off its checked prints.

    A table that prints no scale reads at scale 1. A KPI whose catalog row
    sets ``check_prints`` (the anchors: revenue, operating income, net
    income) has its statement figure among ``statements``
    (:mod:`.statements`). When a document's unscaled, undimensioned cells
    of such KPIs match those figures at exactly one of
    :data:`UNSTATED_SCALES`, every unscaled currency cell of that document
    is read at that scale (Alphabet's and Moody's releases, Walmart's).
    Where no unscaled cell is such a print, the scale of the stated-scale
    cells that match is the document's (Moody's releases state millions on
    the income statement and nowhere else). Which print is the value needs
    no check: the statement figure takes its slot.

    A document the statements reach no figure of (a 20-F filer's quarters,
    a release before the first XBRL filing) is checked the same way against
    the prints other documents make of those KPIs at a stated scale: ASML's
    releases print "Net sales | Q3 2011 | 1,459" with no scale, and its
    quarterly summary of the same day 1,458.5 in millions.
    """
    keys = ["kpi", "fiscal_year", "fiscal_quarter", "period_months"]
    checked = defs.filter(pl.col("check_prints").fill_null(False))["kpi"].to_list()
    if rows.is_empty() or not checked:
        return rows
    # The company's own figure: a segment's statement line checks no print.
    xbrl = (
        statements.filter(pl.col("kpi").is_in(checked) & (pl.col("axis") == ""))
        if not statements.is_empty()
        else statements
    )
    figures = (
        xbrl.select(
            *[pl.col(k).cast(rows.schema[k]) for k in keys],
            pl.lit(None, dtype=pl.Int32).alias("_ref_document"),
            pl.col("value").cast(pl.Float64).alias("_xbrl"),
        )
        if not xbrl.is_empty()
        else None
    )
    evidence = _scale_evidence(rows, figures, keys, stated=True)
    # Other documents' prints at a stated scale, for the documents the
    # statements reach none of.
    printed = (
        rows.filter(
            pl.col("kpi").is_in(checked)
            & (pl.col("axis") == "")
            & ~pl.col("_unscaled")
            & (pl.col("value") != 0)
        )
        .select(
            *keys,
            pl.col("document_id").cast(pl.Int32).alias("_ref_document"),
            pl.col("value").cast(pl.Float64).alias("_xbrl"),
        )
        .unique()
    )
    rest = rows.filter(~pl.col("document_id").is_in(evidence["document_id"].implode()))
    evidence = pl.concat([evidence, _scale_evidence(rest, printed, keys, stated=False)])
    apply = (
        pl.when(pl.col("_unscaled") & pl.col("_doc_factor").is_not_null())
        .then(pl.col("_doc_factor"))
        .otherwise(1)
    )
    return (
        rows.join(evidence, on="document_id", how="left")
        .with_columns(
            (pl.col("value") * apply.cast(KPI_FACTS_NORMALIZED.schema["value"]))
            .cast(KPI_FACTS_NORMALIZED.schema["value"])
            .alias("value"),
            (pl.col("_scale") * apply).alias("_scale"),
        )
        .drop("_doc_factor")
    )


def _scale_evidence(
    rows: pl.DataFrame,
    figures: Optional[pl.DataFrame],
    keys: list[str],
    stated: bool,
) -> pl.DataFrame:
    """Each document's one scale its anchor prints match ``figures`` at.

    ``figures`` holds a reference value per KPI and period (``_xbrl``) and
    the document it was printed in (``_ref_document``, null for a statement
    figure), which a document's own prints are never checked against. With
    ``stated``, a print at its table's stated scale that is the figure gives
    the document's scale where no unscaled print says it.
    """
    empty = pl.DataFrame(
        schema={"document_id": rows.schema["document_id"], "_doc_factor": pl.Float64}
    )
    if figures is None or figures.is_empty() or rows.is_empty():
        return empty
    value = pl.col("value").cast(pl.Float64)

    def matches(factor: float) -> pl.Expr:
        return (value * factor - pl.col("_xbrl")).abs() <= (
            SAME_FIGURE * pl.col("_xbrl").abs()
        )

    unstated = pl.lit(None, dtype=pl.Float64)
    for candidate in reversed(UNSTATED_SCALES):
        unstated = pl.when(matches(candidate)).then(candidate).otherwise(unstated)
    # The company's own figure: a segment's cell is not the line.
    cells = (
        rows.filter(pl.col("axis") == "")
        .join(figures, on=keys, how="inner")
        .filter(pl.col("_xbrl") != 0)
        .filter(
            pl.col("_ref_document").is_null()
            | (pl.col("_ref_document") != pl.col("document_id"))
        )
    )
    parts = [
        # An unscaled print, at the scale that makes it the figure.
        cells.filter(pl.col("_unscaled")).select(
            "document_id",
            unstated.alias("_factor"),
            pl.lit(0).alias("_stated"),
        )
    ]
    if stated:
        # A print at its table's stated scale that is the figure: the
        # document's scale where no unscaled print says it (Moody's
        # releases state millions on the income statement only).
        parts.append(
            cells.filter(~pl.col("_unscaled") & matches(1)).select(
                "document_id",
                pl.col("_scale").alias("_factor"),
                pl.lit(1).alias("_stated"),
            )
        )
    return (
        pl.concat(parts)
        .filter(pl.col("_factor").is_not_null())
        .filter(pl.col("_stated") == pl.col("_stated").min().over("document_id"))
        .group_by("document_id")
        .agg(
            pl.col("_factor").n_unique().alias("_factors"),
            pl.col("_factor").first().alias("_doc_factor"),
        )
        .filter(pl.col("_factors") == 1)
        .select("document_id", "_doc_factor")
    )


#: A table that sets out an outlook or guidance: "Third Quarter Fiscal Year
#: 2018 Business Outlook", "Q2 FY2021 Outlook", "Full-Year 2026 Outlook".
_OUTLOOK_TITLE = re.compile(r"\b(?:outlook|guidance)\b", re.I)
#: The columns such a table sets its figures in: a basis, or a range's end.
#: A reconciling-items column, or the guidance an update replaced, is none.
_OUTLOOK_COLUMN = re.compile(
    r"(?:(?P<basis>gaap|non-gaap|adjusted)|(?P<bound>low|high))?\s*(?:\(\d\)|\*)?",
    re.I,
)


def outlook_cells(cells: pl.DataFrame) -> pl.DataFrame:
    """The cells of outlook tables whose columns name no period, as
    forecast cells of the period the title names.

    Broadcom prints "Third Quarter Fiscal Year 2018 Business Outlook" with
    GAAP, Reconciling Items and Non-GAAP columns: its GAAP and Non-GAAP
    cells are forecasts of fiscal 2018 Q3 on those bases (``_basis``). A
    table with Low and High columns gives a range's ends (``_bound``). A
    title that names no period, or any other column, is left out: which
    period or which figure it is cannot be told.
    """
    from filings.parsers.doc_tables.headers import read_period

    other = cells.filter(
        (pl.col("column_kind") == "other")
        & pl.col("table_title").str.contains("(?i)" + _OUTLOOK_TITLE.pattern)
    )
    if other.is_empty():
        return other
    periods = []
    for title in other["table_title"].unique().to_list():
        if not _OUTLOOK_TITLE.search(title or ""):
            continue
        label = read_period(title).fiscal_label
        if label:
            periods.append((title, label, 3 if label.startswith("Q") else 12))
    columns = []
    for header in other["column_header"].unique().to_list():
        segments = [part.strip() for part in (header or "").split("|")]
        # The column's basis and range end are its first segments that name
        # them: a table whose first row the parser took for a header prints
        # "GAAP | Up 3% to 6%" over its GAAP column, and a header of two rows
        # names each apart ("Non-GAAP | Low"). A header that names neither
        # is kept only when its last segment is an outlook column's at all.
        matches = [_OUTLOOK_COLUMN.fullmatch(part) for part in segments]
        bases = [m.group("basis") for m in matches if m and m.group("basis")]
        bounds = [m.group("bound") for m in matches if m and m.group("bound")]
        if not bases and not bounds and not matches[-1]:
            continue
        basis = (bases[0] if bases else "").lower()
        columns.append(
            (
                header,
                "gaap" if basis == "gaap" else "non-gaap" if basis else "",
                (bounds[0] if bounds else "").lower(),
            )
        )
    if not periods or not columns:
        return other.head(0)
    return (
        other.join(
            pl.DataFrame(
                periods,
                schema={
                    "table_title": pl.String,
                    "_label": pl.String,
                    "_months": pl.Int32,
                },
                orient="row",
            ),
            on="table_title",
            how="inner",
        )
        .join(
            pl.DataFrame(
                columns,
                schema={
                    "column_header": pl.String,
                    "_basis": pl.String,
                    "_bound": pl.String,
                },
                orient="row",
            ),
            on="column_header",
            how="inner",
            nulls_equal=True,
        )
        .with_columns(
            pl.lit("forecast").alias("column_kind"),
            pl.lit(None, dtype=pl.Date).alias("period_end"),
            pl.col("_months").alias("period_months"),
            pl.col("_label").alias("fiscal_label"),
        )
        .drop("_label", "_months")
    )


def _on_column_basis(rows: pl.DataFrame) -> pl.DataFrame:
    """An outlook column's basis decides the KPI: a row mapped to a GAAP KPI
    is its ``non_gaap_`` twin in a Non-GAAP or Adjusted column, and a
    non-GAAP KPI's row in a GAAP column is no figure of it."""
    if "_basis" not in rows.columns:
        return rows
    non_gaap = pl.col("kpi").str.starts_with("non_gaap_")
    return rows.with_columns(
        pl.when(
            (pl.col("_basis") == "non-gaap") & ~non_gaap & (pl.col("kpi") != IGNORE)
        )
        .then(pl.lit("non_gaap_") + pl.col("kpi"))
        .when((pl.col("_basis") == "gaap") & non_gaap)
        .then(pl.lit(IGNORE))
        .otherwise(pl.col("kpi"))
        .alias("kpi")
    )


def _on_cover_period(rows: pl.DataFrame) -> pl.DataFrame:
    """A cover page fact (``dei:``) is the filing's own period's.

    The cover dates its share count weeks after the period it reports on,
    the day the count was taken (Apple's FY2023 10-K: October 20, 2023,
    three weeks after its September 30 year end), which no calendar
    places reliably: a date three weeks after a quarter's end is as near
    the next one's start. The filing names its period, so the fact takes
    it (``_doc_year``, ``_doc_quarter``), as a balance of that period; the
    header keeps the cover's date for the quote.
    """
    if rows.is_empty() or "_doc_quarter" not in rows.columns:
        return rows
    cover = (
        (pl.col("document_type") == "xbrl")
        & pl.col("row_label").str.starts_with("dei:")
        & pl.col("_doc_year").is_not_null()
        & pl.col("_doc_quarter").is_not_null()
    ).fill_null(False)
    return rows.with_columns(
        pl.when(cover)
        .then(pl.lit(None, dtype=pl.Date))
        .otherwise(pl.col("period_end"))
        .alias("period_end"),
        pl.when(cover)
        .then(
            pl.format(
                "Q{} {}",
                pl.col("_doc_quarter").cast(pl.Int64),
                pl.col("_doc_year").cast(pl.Int64),
            )
        )
        .otherwise(pl.col("fiscal_label"))
        .alias("fiscal_label"),
    )


def _placed(data: CompanyData, rows: pl.DataFrame) -> pl.DataFrame:
    """Rows with their fiscal year, quarter, months and period end."""
    calendar = calendar_of(data.table("filings"))
    keys = rows.select(
        "period_end", "period_months", "fiscal_label", "aggregation"
    ).unique()
    placed = []
    for end, months, label, aggregation in keys.iter_rows():
        found = resolve(calendar, end, months, label, aggregation == "stock")
        if found is not None:
            placed.append((end, months, label, aggregation, *found))
    lookup = pl.DataFrame(
        placed,
        schema={
            "period_end": pl.Date,
            "period_months": pl.Int32,
            "fiscal_label": pl.String,
            "aggregation": pl.String,
            "fiscal_year": pl.Int32,
            "fiscal_quarter": pl.Int32,
            "_months": pl.Int32,
            "_period_end": pl.Date,
        },
        orient="row",
    )
    return (
        rows.join(
            lookup,
            on=["period_end", "period_months", "fiscal_label", "aggregation"],
            how="inner",
            nulls_equal=True,
        )
        .drop("period_end", "period_months")
        .rename({"_months": "period_months", "_period_end": "period_end"})
    )


def extracted_rows(data: CompanyData, defs: pl.DataFrame) -> pl.DataFrame:
    """Accepted and manual actuals read from prose, placed like table cells."""
    facts = accepted_facts(data).filter(
        (pl.col("kind") == "actual") & pl.col("value").is_not_null()
    )
    if facts.is_empty():
        return pl.DataFrame()
    calendar = calendar_of(data.table("filings"))
    aggregation = dict(defs.select("kpi", "aggregation").iter_rows())
    out = []
    for r in facts.to_dicts():
        if r["kpi"] not in aggregation:
            continue
        stock = aggregation[r["kpi"]] == "stock"
        quarter = r["fiscal_quarter"]
        label = (
            f"Q{quarter} {r['fiscal_year']}" if quarter else f"FY {r['fiscal_year']}"
        )
        found = resolve(calendar, None, r.get("period_months"), label, stock)
        if found is None:
            continue
        year, q, months, end = found
        out.append(
            {
                "kpi": r["kpi"],
                "axis": r["axis"] or "",
                "member": r["member"] or "",
                "value": r["value"],
                "fiscal_year": year,
                "fiscal_quarter": q,
                "period_months": months,
                "period_end": end,
                "published_date": r["issued_date"],
                "source_url": r["source_url"],
                "source_quote": r["quote"],
                "prose_fact_id": r["id"],
                "source": "extracted",
                "source_type": "reported",
            }
        )
    if not out:
        return pl.DataFrame()
    # Every row is read for the types: inferred from the first rows alone, a
    # value column of whole numbers rounds a later 2.35 percent to 2.
    # A fact ranks by its document's type, so a release's print beats a
    # transcript's of the same day: Meta's calls say "approximately 37,700
    # employees" where the release prints the count (tsla C4). A source no
    # stored document has ranks last.
    types = (
        data.table("source_documents")
        .select(
            pl.col("url").alias("source_url"),
            pl.col("document_type")
            .replace_strict(DOCUMENT_RANK, default=9, return_dtype=pl.Int32)
            .alias("_doc_rank"),
        )
        .group_by("source_url")
        .agg(pl.col("_doc_rank").min())
    )
    return (
        pl.DataFrame(
            out,
            schema_overrides={"value": KPI_FACTS_NORMALIZED.schema["value"]},
            infer_schema_length=None,
        )
        .join(types, on="source_url", how="left")
        .with_columns(
            pl.lit(None, dtype=pl.Int32).alias("document_id"),
            pl.lit(None, dtype=pl.Int64).alias("document_cell_id"),
            pl.lit(None, dtype=pl.Int32).alias("mapping_id"),
            pl.col("_doc_rank").fill_null(9),
            pl.lit(1.0).alias("_scale"),
        )
    )


_COMMON = [
    "kpi",
    "axis",
    "member",
    "value",
    "fiscal_year",
    "fiscal_quarter",
    "period_months",
    "period_end",
    "published_date",
    "source_url",
    "source_quote",
    "document_id",
    "document_cell_id",
    "prose_fact_id",
    "mapping_id",
    "source",
    "source_type",
    "_doc_rank",
    "_scale",
]


def _contradicted_calculations(rows: pl.DataFrame, slot: list[str]) -> pl.DataFrame:
    """Rank a calculated statement quarter after the documents' prints when
    every one of them disagrees with it.

    A fourth quarter as the year less nine months is wrong when the year was
    restated and its quarters were not (Apple's fiscal 2009 10-K/A, revenue
    16.2 billion against the 9.9 billion printed; Uber's fourth quarter of
    2020). A print within ``AGREES`` of it, prose included, lets it stand.
    A segment's ranks after prose as well (:data:`.statements.SOURCE_RANK`).

    Only where the period's own documents print the quarter (``_later`` 0,
    :func:`_with_own_period`): a later document's print alone is as often
    recast or rounded (Amazon's Q4 2023 International operating loss, 419
    million, said a year later as "$0.4 billion"; S&P Global's Q4 2009
    operating income, 279.1 million, reprinted in 2011 at 293.0), and it
    ranks after the calculation anyway (12co D6 A). A later print that
    agrees still lets it stand: S&P Global's 2012 quarters, restated to the
    10-K's basis without McGraw-Hill Education, are what its 2013 10-Qs
    reprint.
    """
    if "_calculated" not in rows.columns:
        return rows
    prints = rows.filter(pl.col("source") != "statement").select(
        *slot,
        pl.col("value").cast(pl.Float64).alias("_printed"),
        (pl.col("_later") == 0).alias("_own"),
    )
    if prints.is_empty():
        return rows
    calculated = (
        rows.filter(pl.col("_calculated").fill_null(False))
        .select(*slot, pl.col("value").cast(pl.Float64).alias("_calc"))
        .unique(subset=slot)
    )
    verdict = (
        calculated.join(prints, on=slot, how="inner")
        .group_by(slot)
        .agg(
            (
                (pl.col("_printed") - pl.col("_calc")).abs()
                <= AGREES * pl.col("_printed").abs()
            )
            .any()
            .alias("_agrees"),
            pl.col("_own").any().alias("_own_print"),
        )
        .with_columns(_agrees=pl.col("_agrees") | ~pl.col("_own_print"))
        .drop("_own_print")
    )
    return (
        rows.join(verdict, on=slot, how="left")
        .with_columns(
            pl.when(
                pl.col("_calculated").fill_null(False)
                & ~pl.col("_agrees").fill_null(True)
            )
            # Never raises a reprint, which ranks after every document. A
            # segment's ranks after prose too (.statements).
            .then(
                pl.max_horizontal(
                    pl.when(pl.col("axis") == "")
                    .then(pl.lit(SOURCE_RANK["contradicted"]))
                    .otherwise(pl.lit(SOURCE_RANK["contradicted_segment"])),
                    "_source_rank",
                )
            )
            .otherwise(pl.col("_source_rank"))
            .alias("_source_rank")
        )
        .drop("_agrees")
    )


#: The KPIs a company's income statement prints.
STATEMENT_KPIS = ("revenue", "operating_income", "net_income", "eps_diluted")
_STATEMENT_TITLE = (
    r"(?i)statements? of (consolidated )?(operations|income|earnings)"
    r"|income statements?|results of operations"
)
#: A summary of the statement, which can be on another basis (Visa's "Income
#: Statement Summary" rounds to billions).
_NOT_STATEMENT = r"(?i)summary|highlights|non-gaap|adjusted"


def _from_statement() -> pl.Expr:
    """0 for a statement KPI read from the income statement, else 1."""
    return (
        pl.when(
            pl.col("kpi").is_in(STATEMENT_KPIS)
            & pl.col("table_title").fill_null("").str.contains(_STATEMENT_TITLE)
            & ~pl.col("table_title").fill_null("").str.contains(_NOT_STATEMENT)
        )
        .then(0)
        .otherwise(1)
    )


def _unit(
    value: object, decimals: Optional[int] = None, scale: object = None
) -> Decimal:
    """The place of a figure's last printed digit: 3.36 billion is in
    tens of millions, 0 in ones. A table cell's printed decimals and scale
    give it exactly, trailing zeros included: "4,000" in millions is in
    millions, where its value alone, 4E+9, would say billions."""
    if decimals is not None and scale is not None:
        return Decimal(str(scale)).scaleb(-decimals).normalize()
    exponent = Decimal(str(value)).normalize().as_tuple().exponent
    return Decimal(1).scaleb(exponent if isinstance(exponent, int) else 0)


def _rounds_to(
    finer: object,
    coarser: object,
    finer_unit: Optional[Decimal] = None,
    coarser_unit: Optional[Decimal] = None,
) -> bool:
    """Whether ``coarser`` is ``finer`` rounded to the coarser's last digit.

    Each unit is the place of the figure's last printed digit, its value's
    where not given. A whole number's trailing zeros may be digits printed,
    not rounding: "20%" is no rounding of 15%, nor "$3 billion" of $2.5
    billion. So a figure of 10 or more counts as rounded to its second
    significant digit at the coarsest ("$2.6 trillion" of $2,601 billion),
    while a single digit is rounded to itself ("9%" of 8.7%)."""
    unit = coarser_unit if coarser_unit is not None else _unit(coarser)
    whole = Decimal(str(coarser))
    if abs(whole) >= 10:
        unit = min(unit, Decimal(1).scaleb(whole.adjusted() - 1))
    if (finer_unit if finer_unit is not None else _unit(finer)) >= unit:
        return False
    # A finer print shows more digits than the one it rounds to, but where
    # that is zero: a 2-for-1 split halves -0.10 a share to -0.05, which
    # rounds to -0.1 by coincidence.
    fine = Decimal(str(finer))
    if whole != 0 and _digits(fine) <= _digits(whole):
        return False
    rounded = (fine / unit).quantize(Decimal(1), ROUND_HALF_UP) * unit
    return rounded == whole


def _digits(value: Decimal) -> int:
    """The significant digits a figure shows, trailing zeros not counted."""
    return len(value.normalize().as_tuple().digits)


#: A cell of more decimals is a workbook's stored float, not a figure
#: printed: AMD's IR workbooks hold a gross margin of 44.9349903179732% and
#: non-GAAP diluted EPS of 0.6299999 beside the 45% and $0.63 it reports.
MAX_DECIMALS = 4
#: The prints a slot's winner may yield to when they are finer: the
#: statement figure, a tagged fact, a table cell and prose. A reprint, a
#: calculated quarter every print contradicts and a divided rate keep their
#: place after them.
_PRINT_RANKS = [
    SOURCE_RANK[s] for s in ("statement", "company_facts", "table", "extracted")
]


def _printed_unit(value: object, decimals: Optional[int], scale: object) -> Decimal:
    """A print's unit: a cell's from its printed digits, else its value's."""
    if decimals is None:
        return _unit(value)
    return _unit(value, decimals, scale)


def _with_own_period(
    rows: pl.DataFrame, calendar: Optional[FiscalCalendar] = None
) -> pl.DataFrame:
    """``rows`` with ``_later``: 1 for a print of a later document than the
    period's own, a reprint and a divided rate, 0 for the rest: the
    statement figure as filed and the period's own prints.

    A calculated quarter keeps 0: only the period's own prints contradict
    it (:func:`_contradicted_calculations`, which runs after this).

    A document is the period's own where the company's next fiscal quarter
    had not ended at its publication: the quarter's release, letter, call
    and 10-Q, and for a year its fourth quarter's and its 10-K. A later
    document's print of the period is a reprint and ranks after them,
    whatever its source (12co D6 A): ASML's Q1 2003 release states a backlog
    of EUR 870 million in prose, and a 2004 table's 889 had won as a table.
    A quarter ends on the date most of its quarter and year rows print: a
    column placed by its fiscal label ("Q3 2019") takes the calendar's
    estimate, a day off the date ASML's tables print (September 29), and
    read as a quarter end it made the same day's table a later document.
    A next quarter that no such row closes (one of balances only, a quarter
    before XBRL with few prints) ends where the fiscal calendar puts it, not
    at the next quarter that has an end: ASML's Q2 2003 prints only its
    backlog, and Q3's end had made its July release Q1's own document.
    """
    quarter = ["fiscal_year", "fiscal_quarter"]
    ends = (
        rows.filter(
            pl.col("period_months").is_in([3, 12]) & pl.col("period_end").is_not_null()
        )
        .group_by(quarter)
        .agg(pl.col("period_end").cast(pl.Date).mode().min().alias("_end"))
        .sort(quarter)
    )
    keys = sorted(rows.select(quarter).unique().rows())
    closed = ends.select(*quarter, "_end").rows()
    observed = {(y, q): end for y, q, end in closed}
    following = []
    for year, q in keys:
        end = None
        if year is not None and q is not None:
            nxt = (year, q + 1) if q < 4 else (year + 1, 1)
            end = observed.get(nxt)
            if end is None and calendar is not None:
                end = calendar.period_end_of(*nxt)
        if end is None:
            # No calendar: the next quarter a quarter or year row closes.
            i = bisect_right(closed, (year, q, date.max))
            end = closed[i][2] if i < len(closed) else None
        following.append((year, q, end))
    following_frame = pl.DataFrame(
        following,
        schema={
            "fiscal_year": pl.Int32,
            "fiscal_quarter": pl.Int32,
            "_next_end": pl.Date,
        },
        orient="row",
    )
    own = pl.col("_next_end").is_null() | (
        pl.col("_next_end") >= pl.col("published_date")
    )
    documented = [SOURCE_RANK[s] for s in ("company_facts", "table", "extracted")]
    return (
        rows.join(following_frame, on=quarter, how="left", maintain_order="left")
        .with_columns(
            pl.when(
                (pl.col("_source_rank").is_in(documented) & ~own)
                | pl.col("_source_rank").is_in(
                    [SOURCE_RANK["reprint"], SOURCE_RANK["rate"]]
                )
            )
            .then(1)
            .otherwise(0)
            .cast(pl.Int32)
            .alias("_later")
        )
        .drop("_next_end")
    )


def _finest_print(ranked: pl.DataFrame, slot: list[str]) -> pl.DataFrame:
    """``ranked`` with a slot's winner yielding to a finer print of it.

    Where the winner, a table cell or prose, is another print of the slot
    rounded to its own last digit, the finest such print leads, whatever its
    source or date (12co D5 B): Netflix's letters print 94.36 million paid
    memberships where its 10-Q prints 94.363, Broadcom's 10-Q tables a gross
    margin of 30 where the release said 30.2, and S&P Global's release "$2.6
    trillion" of ETF assets where the slides of its call print "$2,601
    billion". A print that is no rounding of the winner's (Microsoft's call
    says revenue grew 15% where the release prints 16%; its fiscal 2005
    release reprints a half year's "4,000" million as 4,026) leaves the
    winner first. A statement figure and a tagged fact are exact and never
    yield, and a bound ("over 2.1 billion") rounds nothing: it yields to an
    exact print on its side instead (``_exact_for_hedged``).
    """
    rows = ranked.with_row_index("_order")
    winners = (
        rows.group_by(slot, maintain_order=True)
        .first()
        .filter(
            pl.col("source").is_in(["table", "extracted"])
            & pl.col("_source_rank").is_in(_PRINT_RANKS)
        )
        .select(
            *slot,
            pl.col("_order").alias("_w_order"),
            pl.col("value").alias("_w_value"),
            pl.col("_decimals").alias("_w_decimals"),
            pl.col("_scale").alias("_w_scale"),
            pl.col("source_quote").alias("_w_quote"),
        )
    )
    # A bound ("over $2.1 billion") is no rounding of a figure below it.
    bounds = [
        order
        for order, value, quote in winners.select(
            "_w_order", "_w_value", "_w_quote"
        ).iter_rows()
        if _hedge(quote, value) in ("floor", "ceiling")
    ]
    winners = winners.filter(~pl.col("_w_order").is_in(bounds)).drop("_w_quote")
    if winners.is_empty():
        return ranked
    gap = (pl.col("value") - pl.col("_w_value")).cast(pl.Float64).abs()
    # Two significant digits miss a figure by 5% of it at most, a single
    # digit by half a unit.
    reach = pl.max_horizontal(
        0.06 * pl.col("_w_value").cast(pl.Float64).abs(), pl.lit(0.5)
    )
    rivals = (
        rows.filter(pl.col("_source_rank").is_in(_PRINT_RANKS))
        .join(winners, on=slot, how="inner", nulls_equal=True)
        .filter(
            (pl.col("_order") != pl.col("_w_order"))
            & (pl.col("value") != pl.col("_w_value"))
            & (gap <= reach)
        )
    )
    lead: dict[int, tuple[Decimal, int]] = {}
    for (
        order,
        w_order,
        value,
        decimals,
        scale,
        w_value,
        w_decimals,
        w_scale,
    ) in rivals.select(
        "_order",
        "_w_order",
        "value",
        "_decimals",
        "_scale",
        "_w_value",
        "_w_decimals",
        "_w_scale",
    ).iter_rows():
        if value is None or w_value is None or (decimals or 0) > MAX_DECIMALS:
            continue
        finer = _printed_unit(value, decimals, scale)
        if not _rounds_to(
            value, w_value, finer, _printed_unit(w_value, w_decimals, w_scale)
        ):
            continue
        key = (finer, order)
        if w_order not in lead or key < lead[w_order]:
            lead[w_order] = key
    if not lead:
        return ranked
    first = [order for _, order in lead.values()]
    return (
        rows.with_columns(
            pl.when(pl.col("_order").is_in(first)).then(0).otherwise(1).alias("_lead")
        )
        .sort("_lead", maintain_order=True)
        .drop("_order", "_lead")
    )


#: A hedge right before a figure says the figure is not exact: a floor
#: ("over 2.1 billion", "more than 8,400"), a ceiling ("nearly", "under") or
#: an approximation ("approximately 367,500", "about", "~").
_FLOOR = r"over|more than|in excess of|at least|above|upwards of"
_CEILING = r"nearly|almost|under|less than|just under|up to|close to"
_ABOUT = r"approximately|approx\.|about|around|roughly|some|~"
_HEDGE = re.compile(
    rf"(?i)(?:(?<![\w-])({_FLOOR})|(?<![\w-])({_CEILING})|(?<![\w-])({_ABOUT})|(~))"
    r"\s*(?:US\$|NT\$|EUR\s?|€|\$)?\s*(\d[\d,]*(?:\.\d+)?)"
)
#: How far an exact print may sit from the hedged figure it stands for.
HEDGE_REACH = 0.05


def _significant(text: str) -> str:
    """A figure's significant digits, separators and zeros at either end
    left out: "8,400" and 8400.0 are both "84"."""
    return "".join(ch for ch in text if ch.isdigit()).strip("0")


def _hedge(quote: object, value: object) -> Optional[str]:
    """How ``quote`` hedges the figure ``value`` it states: ``floor``,
    ``ceiling`` or ``about``, or None where it states it plainly. The
    hedged figure is the one whose digits are the value's, so "grew 12%
    over 2012" hedges no 12, and a round one: two significant digits at
    most, or a whole number ending in zero ("over 2.1 billion", "more than
    8,400", "approximately 367,500"). A figure printed to its last digit
    is the figure, whatever the word before it: Costco's "approximately
    $271.1 million" of repurchases is the amount it states."""
    if not quote or value is None:
        return None
    digits = _significant(format(Decimal(str(value)).normalize(), "f"))
    for floor, ceiling, about, tilde, figure in _HEDGE.findall(str(quote)):
        if _significant(figure) != digits:
            continue
        whole = figure.replace(",", "")
        if len(digits) <= 2 or ("." not in whole and whole.endswith("0")):
            return "floor" if floor else "ceiling" if ceiling else "about"
    return None


def _exact_for_hedged(
    ranked: pl.DataFrame, slot: list[str], rates: frozenset[str] = frozenset()
) -> pl.DataFrame:
    """``ranked`` with a hedged prose winner yielding to an exact print.

    A figure its sentence hedges ("we have over 2.1 billion cards", "serves
    customers ... at more than 8,400 retail units", "we delivered
    approximately 367,500 vehicles") is no figure of the period, only a
    bound or an estimate of it, and the finer-print rule cannot reach the
    exact one, which does not round to it. Where another print of the slot,
    not hedged itself, sits within ``HEDGE_REACH`` of it on the hedge's
    side (above a floor, below a ceiling, in magnitude, so "a net loss of
    more than $2 billion" is a floor under -2.3 billion), the finest such
    print leads, whatever its source or date: Visa's supplement counts
    2,188 million cards, Walmart's 10-K 8,459 units, Tesla's 10-K 367,656
    deliveries. An estimate of a rate ("approximately 61%") has no side,
    and a later document's rate within 5% of it is as often a restatement
    (59% recast) as its exact figure, so only a print of the period's own
    documents replaces it, which the period's own print outranks otherwise
    (12co D6 A). An amount or a count is recast less often by so little:
    Tesla's 2024 release reprints its 2019 deliveries, 367,656, which its
    own documents gave only as "approximately 367,500".
    """
    rows = ranked.with_row_index("_order")
    winners = (
        rows.group_by(slot, maintain_order=True)
        .first()
        .filter(pl.col("source") == "extracted")
        .select(
            *slot,
            pl.col("_order").alias("_w_order"),
            pl.col("value").alias("_w_value"),
            pl.col("source_quote").alias("_w_quote"),
            pl.col("_later").alias("_w_later"),
        )
    )
    hedges = {
        order: hedge
        for order, value, quote in winners.select(
            "_w_order", "_w_value", "_w_quote"
        ).iter_rows()
        if (hedge := _hedge(quote, value)) is not None
    }
    if not hedges:
        return ranked
    rivals = (
        rows.filter(pl.col("_source_rank").is_in(_PRINT_RANKS))
        .join(
            winners.filter(pl.col("_w_order").is_in(list(hedges))),
            on=slot,
            how="inner",
            nulls_equal=True,
        )
        .filter(
            (pl.col("_order") != pl.col("_w_order"))
            & (pl.col("value") != pl.col("_w_value"))
            & (
                (pl.col("value") - pl.col("_w_value")).cast(pl.Float64).abs()
                <= HEDGE_REACH * pl.col("_w_value").cast(pl.Float64).abs()
            )
        )
    )
    lead: dict[int, tuple[Decimal, int]] = {}
    for (
        order,
        w_order,
        value,
        decimals,
        scale,
        w_value,
        source,
        quote,
        later,
        w_later,
        kpi,
    ) in rivals.select(
        "_order",
        "_w_order",
        "value",
        "_decimals",
        "_scale",
        "_w_value",
        "source",
        "source_quote",
        "_later",
        "_w_later",
        "kpi",
    ).iter_rows():
        if value is None or (decimals or 0) > MAX_DECIMALS:
            continue
        if source == "extracted" and _hedge(quote, value) is not None:
            continue
        hedge = hedges[w_order]
        if (hedge == "floor" and abs(value) < abs(w_value)) or (
            hedge == "ceiling" and abs(value) > abs(w_value)
        ):
            continue
        if hedge == "about" and kpi in rates and later > w_later:
            continue
        key = (_printed_unit(value, decimals, scale), order)
        if w_order not in lead or key < lead[w_order]:
            lead[w_order] = key
    if not lead:
        return ranked
    first = [order for _, order in lead.values()]
    return (
        rows.with_columns(
            pl.when(pl.col("_order").is_in(first)).then(0).otherwise(1).alias("_lead")
        )
        .sort("_lead", maintain_order=True)
        .drop("_order", "_lead")
    )


def run(data: CompanyData) -> pl.DataFrame:
    defs = definitions(data)
    parts = []
    statements = statement_rows(data, defs)
    tables = table_rows(data, defs)
    if not tables.is_empty():
        parts.append(
            with_unstated_scale(defs, tables, statements).select(
                *_COMMON,
                pl.when(pl.col("_comparative"))
                .then(pl.lit(SOURCE_RANK["reprint"], dtype=pl.Int32))
                .otherwise(
                    pl.col("source").replace_strict(SOURCE_RANK, return_dtype=pl.Int32)
                )
                .alias("_source_rank"),
                pl.lit(False).alias("_calculated"),
                _from_statement().alias("_statement"),
                "_decimals",
                pl.col("table_index").alias("_table"),
                pl.col("row_index").alias("_row"),
                pl.col("column_index").alias("_column"),
            )
        )
    extracted = extracted_rows(data, defs)
    if not extracted.is_empty():
        parts.append(
            extracted.select(
                *_COMMON,
                pl.lit(SOURCE_RANK["extracted"]).alias("_source_rank"),
                pl.lit(False).alias("_calculated"),
                pl.lit(1).alias("_statement"),
                pl.lit(None, dtype=pl.Int32).alias("_decimals"),
                pl.col("prose_fact_id").alias("_table"),
                pl.lit(0).alias("_row"),
                pl.lit(0).alias("_column"),
            )
        )
    if not statements.is_empty():
        parts.append(
            statements.with_columns(
                pl.lit(None, dtype=pl.Int32).alias("document_id"),
                pl.lit(None, dtype=pl.Int64).alias("document_cell_id"),
                pl.lit(None, dtype=pl.Int32).alias("prose_fact_id"),
                pl.lit(None, dtype=pl.Int32).alias("mapping_id"),
                pl.lit("statement").alias("source"),
                pl.lit(0, dtype=pl.Int32).alias("_doc_rank"),
                pl.lit(1.0).alias("_scale"),
            ).select(
                *_COMMON,
                "_source_rank",
                "_calculated",
                pl.lit(0).alias("_statement"),
                pl.lit(None, dtype=pl.Int32).alias("_decimals"),
                pl.lit(0).alias("_table"),
                pl.lit(0).alias("_row"),
                pl.lit(0).alias("_column"),
            )
        )
    if not parts:
        return KPI_FACTS_NORMALIZED.empty()
    rows = pl.concat(
        [
            p.cast(
                {
                    "fiscal_year": pl.Int32,
                    "fiscal_quarter": pl.Int32,
                    "period_months": pl.Int32,
                    "document_id": pl.Int32,
                    "prose_fact_id": pl.Int32,
                    "mapping_id": pl.Int32,
                    "_doc_rank": pl.Int32,
                    "_source_rank": pl.Int32,
                    "_statement": pl.Int32,
                    "_decimals": pl.Int32,
                    "_table": pl.Int32,
                    "_row": pl.Int32,
                    "_column": pl.Int32,
                }
            )
            for p in parts
        ],
        how="vertical_relaxed",
    )
    slot = ["kpi", "axis", "member", "fiscal_year", "fiscal_quarter", "period_months"]
    rows = _contradicted_calculations(
        _with_own_period(rows, calendar_of(data.table("filings"))), slot
    )
    ranked = rows.sort(
        [
            # A print of the period's own documents, and the statement
            # figure as filed, before every later reprint (12co D6 A).
            "_later",
            # The statement tables' figure, then a document table's print,
            # then prose (.statements).
            "_source_rank",
            "published_date",
            "_doc_rank",
            pl.col("document_id").fill_null(1 << 30),
            # Within one document a statement line wins over the release's
            # summary tables, which can be non-GAAP without saying so
            # (Avago's fiscal 2009 "Financial Results": net income 147
            # against the statement's loss of 44).
            "_statement",
            # Then the finer print: a statement in thousands before the
            # summary table's rounded millions.
            "_scale",
            # Then position: table, row and column (an extracted fact's id).
            "_table",
            "_row",
            "_column",
        ]
    )
    rates = frozenset(defs.filter(pl.col("unit") == "percent")["kpi"].to_list())
    ranked = _exact_for_hedged(_finest_print(ranked, slot), slot, rates).with_columns(
        (pl.int_range(pl.len()).over(slot) > 0).alias("is_duplicate"),
        abs_hash_expr(
            "kpi-fact",
            pl.col("source"),
            pl.coalesce(
                pl.col("document_cell_id").cast(pl.String),
                pl.col("prose_fact_id").cast(pl.String),
                # A statement figure has no cell: its filing and period are
                # its key.
                pl.concat_str(
                    [
                        pl.col("source_url"),
                        pl.col("fiscal_year").cast(pl.String),
                        pl.col("fiscal_quarter").cast(pl.String),
                        pl.col("period_months").cast(pl.String),
                    ],
                    separator="|",
                ),
            ),
            pl.col("kpi"),
            pl.col("axis"),
            pl.col("member"),
        ).alias("id"),
    )
    out = ranked.join(
        defs.select("kpi", "label", "category", "aggregation", "unit"),
        on="kpi",
        how="inner",
    ).with_columns(pl.lit(data.company_id, dtype=pl.Int32).alias("company_id"))
    return KPI_FACTS_NORMALIZED.conform(
        out.sort(
            [
                "kpi",
                "axis",
                "member",
                "fiscal_year",
                "fiscal_quarter",
                "period_months",
                "is_duplicate",
                "id",
            ]
        )
    )
