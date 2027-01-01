"""The rows of ``core.entity_identifiers``: each name, ticker and number an
entity goes by, from the source that gives it.

An entity is an SEC registrant, keyed ``cik:<number>``, or a counterparty
``entities.csv`` pins under a key of its own. Three sources give its
identifiers, each replaced whole when it is read again:

- ``sec_tickers``: the SEC's list of listed issuers (:mod:`.listed`), a
  name and a ticker per listing;
- ``registrant``: a stored registrant's profile (:mod:`.submissions`), its
  CIK, its names now and before with EDGAR's days, its EIN and tickers;
- ``gleif``: a pinned LEI's record (:mod:`.gleif`), the LEI and its names.

``company_id`` is set on an onboarded company's registrants, so a name
that resolves to one of its numbers is that company's node.
"""

from __future__ import annotations

from datetime import date
from typing import Iterable, Mapping, Optional

from .gleif import LeiRecord
from .listed import Listing
from .submissions import Registrant

SEC_TICKERS = "sec_tickers"
REGISTRANT = "registrant"
GLEIF = "gleif"
#: The prefix of an SEC registrant's entity key.
CIK = "cik:"


def cik_entity(number: object) -> str:
    return f"{CIK}{int(str(number))}"


def _row(
    entity: str,
    scheme: str,
    value: str,
    source: str,
    read_on: date,
    company_id: Optional[int] = None,
    valid_from: Optional[date] = None,
    valid_to: Optional[date] = None,
) -> dict:
    return dict(
        entity=entity,
        scheme=scheme,
        value=value,
        company_id=company_id,
        source=source,
        valid_from=valid_from,
        valid_to=valid_to,
        read_on=read_on,
    )


def of_listings(
    listings: Iterable[Listing], company_of: Mapping[int, int], read_on: date
) -> list[dict]:
    """A name and a ticker per listing; a name once per issuer."""
    rows: dict[tuple[str, str, str], dict] = {}
    for listing in listings:
        entity = cik_entity(listing.cik)
        company = company_of.get(listing.cik)
        for scheme, value in (("name", listing.name), ("ticker", listing.ticker)):
            rows.setdefault(
                (entity, scheme, value),
                _row(entity, scheme, value, SEC_TICKERS, read_on, company),
            )
    return list(rows.values())


def of_registrant(
    registrant: Registrant, company_id: Optional[int], read_on: date
) -> list[dict]:
    """The CIK, every name with its days, the EIN and the tickers."""
    entity = cik_entity(registrant.number)
    rows = [
        _row(
            entity, "cik", str(int(registrant.number)), REGISTRANT, read_on, company_id
        )
    ]
    seen = set()
    for name in registrant.names:
        if name.name.casefold() in seen:
            continue
        seen.add(name.name.casefold())
        rows.append(
            _row(
                entity,
                "name",
                name.name,
                REGISTRANT,
                read_on,
                company_id,
                name.from_date,
                None if name.is_current else (name.to_date or read_on),
            )
        )
    if registrant.ein:
        rows.append(
            _row(entity, "ein", registrant.ein, REGISTRANT, read_on, company_id)
        )
    for ticker in registrant.tickers:
        rows.append(_row(entity, "ticker", ticker, REGISTRANT, read_on, company_id))
    return rows


def of_lei(entity: str, record: LeiRecord, read_on: date) -> list[dict]:
    """The LEI, the legal name and the other names GLEIF gives."""
    rows = [
        _row(entity, "lei", record.lei, GLEIF, read_on),
        _row(entity, "name", record.legal_name, GLEIF, read_on),
    ]
    for name in record.other_names:
        if name.casefold() != record.legal_name.casefold():
            # An other name (a previous legal name, a trading name, a
            # transliteration) finds the entity and is never the one shown.
            rows.append(_row(entity, "name", name, GLEIF, read_on, valid_to=read_on))
    return list({(r["scheme"], r["value"]): r for r in rows}.values())
