"""A stored document's table cells as ``document_cells`` rows.

Pure: bytes in, rows out. Row ids hash the document's URL with the cell's
table, row and column: the same on every machine (serial document ids are
not), distinct for two filings that carry byte-identical exhibits (an 8-K and
its 8-K/A), and unchanged when an unchanged document is re-extracted.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Optional

from filings.core.ids import positive_hash
from filings.parsers.doc_tables import TableCell, document_cells

from . import xbrl_instance
from .place_counts import place_count_cells
from .text import document_text

#: Content types whose tables the parser reads; ``json`` is a filing's
#: tagged facts (xbrl_facts.py, xbrl_instance.py).
TABULAR = ("html", "xlsx", "text", "json")
#: Document types whose PDFs are read for tables too: a data supplement an
#: IR site posts has no HTML twin on EDGAR (Visa's operational performance
#: data from fiscal 2018). Other PDFs are read as prose only.
TABLE_PDFS = ("supplement",)
#: Content types whose prose is read for counts listed by place
#: (place_counts.py): what the company wrote, beside its tables.
PROSE = ("html", "text")


def is_tabular(content_type: str, document_type: str) -> bool:
    """Whether the parser reads a document's tables."""
    return content_type in TABULAR or (
        content_type == "pdf" and document_type in TABLE_PDFS
    )


#: The largest value ``numeric`` holds as the refresh reads it (Decimal(38, 10)).
_MAX_VALUE = Decimal(10) ** 27


def cell_id(url: str, cell: TableCell) -> int:
    # The prefix keeps the table's old name, so a cell keeps its id.
    return positive_hash(
        f"document-fact|{url}|{cell.table_index}|{cell.row_index}|"
        f"{cell.column_index}"
    )


def cell_rows(
    document_id: int,
    company_id: int,
    url: str,
    data: bytes,
    content_type: str,
    document_type: str = "",
) -> list[dict[str, Any]]:
    """Every numeric cell of a document's tables, one row each."""
    if not is_tabular(content_type, document_type):
        return []
    if content_type == "json":
        found = xbrl_instance.cells(data)
    else:
        found = document_cells(data, content_type)
        if content_type in PROSE:
            found += place_count_cells(document_text(data, content_type), found)
    rows = []
    for cell in found:
        value: Optional[Decimal] = cell.value
        if value is not None and abs(value) >= _MAX_VALUE:
            value = None
        rows.append(
            {
                "id": cell_id(url, cell),
                "document_id": document_id,
                "company_id": company_id,
                "table_index": cell.table_index,
                "table_title": cell.table_title[:500],
                "row_index": cell.row_index,
                "row_label": cell.row_label[:500],
                "row_path": cell.row_path[:1000],
                "column_index": cell.column_index,
                "column_header": cell.column_header[:500],
                "column_kind": cell.column_kind,
                "period_end": cell.period_end,
                "period_months": cell.period_months,
                "fiscal_label": cell.fiscal_label,
                "raw_text": cell.raw_text[:200],
                "value": value,
                "unit": cell.unit,
                "currency": cell.currency,
                "scale": cell.scale,
                "footnote": cell.footnote,
            }
        )
    return rows
