"""A stored document's table cells as ``document_facts`` rows.

Pure: bytes in, rows out. Row ids hash the document's URL with the cell's
table, row and column: the same on every machine (serial document ids are
not), distinct for two filings that carry byte-identical exhibits (an 8-K and
its 8-K/A), and unchanged when an unchanged document is re-extracted.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Optional

from filings.parsers.doc_tables import TableCell, document_cells
from filings.refresh.rules.ids import positive_hash

from . import xbrl_facts

#: Content types whose tables the parser reads; ``json`` is a filing's
#: tagged facts (xbrl_facts.py).
TABULAR = ("html", "xlsx", "text", "json")

#: The largest value ``numeric`` holds as the refresh reads it (Decimal(38, 10)).
_MAX_VALUE = Decimal(10) ** 27


def fact_id(url: str, cell: TableCell) -> int:
    return positive_hash(
        f"document-fact|{url}|{cell.table_index}|{cell.row_index}|"
        f"{cell.column_index}"
    )


def document_facts(
    document_id: int, company_id: int, url: str, data: bytes, content_type: str
) -> list[dict[str, Any]]:
    """Every numeric cell of a document's tables, one row each."""
    if content_type not in TABULAR:
        return []
    if content_type == "text" and b"<table" not in data.lower():
        # A pre-2001 plain-text exhibit with ASCII tables: not parsed.
        return []
    if content_type == "json":
        found = xbrl_facts.cells(data)
    else:
        found = document_cells(data, "xlsx" if content_type == "xlsx" else "html")
    rows = []
    for cell in found:
        value: Optional[Decimal] = cell.value
        if value is not None and abs(value) >= _MAX_VALUE:
            value = None
        rows.append(
            {
                "id": fact_id(url, cell),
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
