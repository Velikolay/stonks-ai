"""The SEC's list of listed issuers: every CIK with a ticker, its name and
exchange.

``https://www.sec.gov/files/company_tickers_exchange.json`` lists each
issuer with an exchange-listed ticker (9,390 on 2027-01-01): its CIK, its
name as EDGAR holds it ("Apple Inc.", "MICROSOFT CORP"), the ticker and the
exchange. An issuer with several classes lists one row per ticker
(Alphabet's GOOGL and GOOG). It is what a peer printed by name or ticker is
matched against (:mod:`filings.graph.resolve`); a company long delisted is
not on it, and an alias names it.

Read through edgartools' throttled client, with ``EDGAR_IDENTITY``.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Any, Iterable

URL = "https://www.sec.gov/files/company_tickers_exchange.json"


@dataclass(frozen=True)
class Listing:
    cik: int
    name: str
    ticker: str
    exchange: str


def listings(payload: Any) -> list[Listing]:
    """The rows of the file's JSON (``{"fields": [...], "data": [[...]]}``),
    each once, a row with no CIK, name or ticker left out."""
    fields = list(payload.get("fields") or [])
    out: dict[tuple[int, str], Listing] = {}
    for row in payload.get("data") or []:
        record = dict(zip(fields, row))
        try:
            cik = int(record.get("cik") or "")
        except (TypeError, ValueError):
            continue
        name = str(record.get("name") or "").strip()
        ticker = str(record.get("ticker") or "").strip().upper()
        if not name or not ticker:
            continue
        out.setdefault(
            (cik, ticker),
            Listing(cik, name, ticker, str(record.get("exchange") or "").strip()),
        )
    return list(out.values())


def fetch() -> list[Listing]:
    """The list as the SEC serves it now (blocking: run it in a thread)."""
    from edgar import httprequests

    response = httprequests.get_with_retry(URL)
    httprequests.inspect_response(response)
    return listings(json.loads(response.content))


def by_cik(rows: Iterable[Listing]) -> dict[int, list[Listing]]:
    found: dict[int, list[Listing]] = {}
    for row in rows:
        found.setdefault(row.cik, []).append(row)
    return found
