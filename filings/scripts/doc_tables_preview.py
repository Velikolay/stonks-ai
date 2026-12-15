"""Print a document's tables and the numeric cells the parser reads from them.

    python -m filings.scripts.doc_tables_preview <url-or-path> [--table N]

A URL is fetched through edgartools (cached, with ``EDGAR_IDENTITY`` from the
environment or ``.env``); a path is read from disk. ``.xlsx`` is read as a
workbook, ``.htm`` and ``.html`` as HTML, anything else as an exhibit that is
HTML when it holds a ``<table>`` and space-aligned text otherwise, the way
``make documents-extract`` reads it. A table without header rows takes the
columns of the table it continues, as it does there.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Optional, cast

from filings.parsers.doc_tables import (
    Grid,
    TableCell,
    continued,
    document_grids,
    grid_cells,
)


def _load(source: str) -> bytes:
    if source.startswith("http://") or source.startswith("https://"):
        from dotenv import load_dotenv
        from edgar import set_identity
        from edgar.httprequests import download_file

        load_dotenv()
        identity = os.environ.get("EDGAR_IDENTITY")
        if not identity:
            sys.exit("EDGAR_IDENTITY is not set")
        set_identity(identity)
        content = download_file(source, as_text=not source.endswith(".xlsx"))
        # None only when given a path to save to; without one it is the content.
        return (
            content.encode("utf-8")
            if isinstance(content, str)
            else cast(bytes, content)
        )
    return Path(source).read_bytes()


def _content_type(source: str, data: bytes) -> str:
    name = source.lower()
    if name.endswith(".xlsx") or data[:2] == b"PK":
        return "xlsx"
    if name.endswith((".htm", ".html")):
        return "html"
    return "text"


def _print_grid(grid: Grid, cells: Optional[list[TableCell]]) -> None:
    print(f"=== table {grid.index}: {grid.title!r}")
    if grid.context:
        print(f"    context: {grid.context[:160]!r}")
    for k, row in enumerate(grid.rows):
        indent = grid.indents[k] if k < len(grid.indents) else 0
        print(f"  {k:3d} {'.' * indent}" + " | ".join(row))
    if not cells:
        return
    print("  --- cells")
    for cell in cells:
        period = cell.period_end.isoformat() if cell.period_end else cell.fiscal_label
        path = f"{cell.row_path} > " if cell.row_path else ""
        foot = f" fn={cell.footnote}" if cell.footnote else ""
        print(
            f"  r{cell.row_index:<3d} c{cell.column_index:<2d} {cell.column_kind:<6s} "
            f"{period or '-':<10s} m={cell.period_months!s:<4s} "
            f"{cell.value!s:>14s} {cell.unit:<9s} {cell.currency or '':<3s} "
            f"x{cell.scale:<5} {path}{cell.row_label}{foot}"
        )


def main(argv: Optional[list[str]] = None) -> None:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("source", help="URL or path of an HTML, XLSX or text document")
    parser.add_argument("--table", type=int, help="only this table index")
    parser.add_argument("--grids", action="store_true", help="grids only, no cells")
    args = parser.parse_args(argv)
    data = _load(args.source)
    previous: list[TableCell] = []
    for grid in document_grids(data, _content_type(args.source, data)):
        cells = None
        if not args.grids:
            cells = continued(grid_cells(grid), previous)
            previous = cells or previous
        if args.table is None or grid.index == args.table:
            _print_grid(grid, cells)


if __name__ == "__main__":
    main()
