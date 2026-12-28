"""Which listings are priced, and the splits their provider leaves out.

Two optional files in a company's folder (``migrations/data/companies/
<ticker>/``), read where they are used and checked by ``make
overrides-check``, as ``ir-sources.csv`` is:

- ``price-listings.csv`` (``company_id,ticker,priced,ordinary_per_unit,
  note``): a company is priced on the first ticker ``company-ids.csv``
  lists for it. ``true`` prices another of its tickers (GOOG beside
  GOOGL), ``false`` the primary not. ``ordinary_per_unit`` is how many of
  the company's shares one traded unit stands for, blank for 1: TSMC's
  ADS is five ordinary shares, so its close over 5 is a share's price
  beside the statements' per-share figures. The ingest copies it to
  ``raw.price_series``, which the ratios read.
- ``price-splits.csv`` (``company_id,ticker,ex_date,new_shares,
  old_shares,source_url,quote,note``): a split the provider applies to its
  prices but does not list, with the document that states it. ASML's
  77-for-100 consolidation of November 2012 is one. These are the price
  store's own: ``stock-split-overrides.csv`` speaks for the statements.

A row whose ``company_id`` starts with ``#`` is commented out.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Dict, List, Optional, Sequence, Tuple

from filings.company_ids import first_tickers
from filings.core import override_files
from filings.models.prices import OVERRIDE, SPLIT, PriceAction

LISTINGS_CSV = "price-listings.csv"
SPLITS_CSV = "price-splits.csv"
LISTINGS_HEADER = ("company_id", "ticker", "priced", "ordinary_per_unit", "note")
SPLITS_HEADER = (
    "company_id",
    "ticker",
    "ex_date",
    "new_shares",
    "old_shares",
    "source_url",
    "quote",
    "note",
)
TRUE, FALSE = "true", "false"

Row = Dict[str, str]


def _cell(row: Row, column: str) -> str:
    return (row.get(column) or "").strip()


def is_comment(row: Row) -> bool:
    return _cell(row, "company_id").startswith("#")


def _rows(file_name: str, rows: Optional[Sequence[Row]]) -> List[Row]:
    found = override_files.read_rows(file_name) if rows is None else list(rows)
    return [r for r in found if _cell(r, "company_id") and not is_comment(r)]


def priced_tickers(rows: Optional[Sequence[Row]] = None) -> Dict[int, List[str]]:
    """Each company's priced tickers, its primary first. ``rows`` replaces
    the repository's ``price-listings.csv`` files."""
    priced = {cid: [ticker] for cid, ticker in first_tickers().items()}
    for row in _rows(LISTINGS_CSV, rows):
        company_id = int(_cell(row, "company_id"))
        ticker = _cell(row, "ticker").upper()
        tickers = priced.setdefault(company_id, [])
        if _cell(row, "priced").lower() == FALSE:
            if ticker in tickers:
                tickers.remove(ticker)
        elif ticker not in tickers:
            tickers.append(ticker)
    return {cid: tickers for cid, tickers in priced.items() if tickers}


def ordinary_per_unit(
    rows: Optional[Sequence[Row]] = None,
) -> Dict[Tuple[int, str], Decimal]:
    """Each listing's shares per traded unit where a ``price-listings.csv``
    row gives other than 1, by company and ticker. ``rows`` replaces the
    repository's files."""
    found: Dict[Tuple[int, str], Decimal] = {}
    for row in _rows(LISTINGS_CSV, rows):
        units = _cell(row, "ordinary_per_unit")
        if units and Decimal(units) != 1:
            found[(int(_cell(row, "company_id")), _cell(row, "ticker").upper())] = (
                Decimal(units)
            )
    return found


def unlisted_splits(
    rows: Optional[Sequence[Row]] = None,
) -> Dict[Tuple[int, str], List[PriceAction]]:
    """The ``price-splits.csv`` rows by company and ticker, in date order.
    ``rows`` replaces the repository's files."""
    found: Dict[Tuple[int, str], List[PriceAction]] = {}
    for row in _rows(SPLITS_CSV, rows):
        key = (int(_cell(row, "company_id")), _cell(row, "ticker").upper())
        found.setdefault(key, []).append(
            PriceAction(
                ex_date=date.fromisoformat(_cell(row, "ex_date")),
                kind=SPLIT,
                new_shares=Decimal(_cell(row, "new_shares")),
                old_shares=Decimal(_cell(row, "old_shares")),
                origin=OVERRIDE,
            )
        )
    return {key: sorted(v, key=lambda a: a.ex_date) for key, v in found.items()}
