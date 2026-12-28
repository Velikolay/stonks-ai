"""The symbols a listing traded under before its own, for the archive.

The Internet Archive keeps Yahoo's estimates page under the symbol of the
day it was copied, so a company that changed its ticker has its earlier
copies under the old one: Meta's under FB to June 2022, Alphabet's under
GOOG to April 2014, S&P Global's under MHP and MHFI to April 2016. One
optional file in a company's folder (``migrations/data/companies/
<ticker>/``), read where it is used and checked by ``make
overrides-check``, as ``price-listings.csv`` is:

``archive-symbols.csv`` (``company_id,ticker,symbol,from_date,to_date,
note``): between ``from_date`` (blank: from the start) and ``to_date``,
both included, the archive's pages of ``symbol`` are ``ticker``'s, and the
pages of ``ticker`` itself are not: a symbol before its company took it
belonged to someone else (META was an ETF's until June 2022). A row whose
``company_id`` starts with ``#`` is commented out.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from typing import Dict, List, Optional, Sequence, Tuple

from filings.core import override_files

ARCHIVE_SYMBOLS_CSV = "archive-symbols.csv"
ARCHIVE_SYMBOLS_HEADER = (
    "company_id",
    "ticker",
    "symbol",
    "from_date",
    "to_date",
    "note",
)

Row = Dict[str, str]


@dataclass(frozen=True)
class FormerSymbol:
    """``symbol`` stood for the listing from ``from_date`` (None: from the
    start) to ``to_date``, both included."""

    symbol: str
    from_date: Optional[date]
    to_date: date

    def holds(self, day: date) -> bool:
        return (self.from_date is None or self.from_date <= day) and (
            day <= self.to_date
        )


def _cell(row: Row, column: str) -> str:
    return (row.get(column) or "").strip()


def is_comment(row: Row) -> bool:
    return _cell(row, "company_id").startswith("#")


def former_symbols(
    rows: Optional[Sequence[Row]] = None,
) -> Dict[Tuple[int, str], List[FormerSymbol]]:
    """The ``archive-symbols.csv`` rows by company and ticker, oldest
    first. ``rows`` replaces the repository's files."""
    found = (
        override_files.read_rows(ARCHIVE_SYMBOLS_CSV) if rows is None else list(rows)
    )
    out: Dict[Tuple[int, str], List[FormerSymbol]] = {}
    for row in found:
        if not _cell(row, "company_id") or is_comment(row):
            continue
        start = _cell(row, "from_date")
        key = (int(_cell(row, "company_id")), _cell(row, "ticker").upper())
        out.setdefault(key, []).append(
            FormerSymbol(
                symbol=_cell(row, "symbol").upper(),
                from_date=date.fromisoformat(start) if start else None,
                to_date=date.fromisoformat(_cell(row, "to_date")),
            )
        )
    return {
        key: sorted(v, key=lambda f: (f.from_date or date.min, f.to_date))
        for key, v in out.items()
    }


def symbol_on(day: date, symbol: str, formers: Sequence[FormerSymbol]) -> str:
    """The symbol whose archived page stood for the listing on ``day``."""
    for former in formers:
        if former.holds(day):
            return former.symbol
    return symbol
