"""Print a document's tables and the numeric cells the parser reads from them.

    python -m filings.scripts.doc_tables_preview <url-or-path> [--table N]

A URL is fetched through edgartools (cached, with ``EDGAR_IDENTITY`` from the
environment or ``.env``); a path is read from disk. ``.xlsx`` is read as a
workbook, anything else as HTML.
"""

from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from typing import Optional

from filings.parsers.doc_tables import Grid, grid_cells, html_grids, xlsx_grids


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
        return content.encode("utf-8") if isinstance(content, str) else content
    return Path(source).read_bytes()


def _grids(source: str, data: bytes) -> list[Grid]:
    if source.lower().endswith(".xlsx") or data[:2] == b"PK":
        return xlsx_grids(data)
    return html_grids(data)


def _print_grid(grid: Grid, show_cells: bool) -> None:
    print(f"=== table {grid.index}: {grid.title!r}")
    if grid.context:
        print(f"    context: {grid.context[:160]!r}")
    for k, row in enumerate(grid.rows):
        indent = grid.indents[k] if k < len(grid.indents) else 0
        print(f"  {k:3d} {'.' * indent}" + " | ".join(row))
    if not show_cells:
        return
    cells = grid_cells(grid)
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
    parser.add_argument("source", help="URL or path of an HTML or XLSX document")
    parser.add_argument("--table", type=int, help="only this table index")
    parser.add_argument("--grids", action="store_true", help="grids only, no cells")
    args = parser.parse_args(argv)
    data = _load(args.source)
    for grid in _grids(args.source, data):
        if args.table is not None and grid.index != args.table:
            continue
        _print_grid(grid, not args.grids)


if __name__ == "__main__":
    main()
