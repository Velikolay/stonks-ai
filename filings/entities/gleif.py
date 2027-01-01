"""An LEI's record from GLEIF, as reference data only.

GLEIF publishes every Legal Entity Identifier with its entity's legal name
and other names, at ``https://api.gleif.org/api/v1/lei-records/<LEI>``
(public, no key). The owner allowed it on 2027-01-01 to identify an
entity and match its names, and never as the evidence of a relation
(docs/entity-graph.md, section 2): a counterparty pinned in
``entities.csv`` with its LEI gains the names GLEIF gives it, so a
document that prints its legal name finds it.

A pinned LEI is read by :func:`fetch`. GLEIF's search by name
(:func:`search`, its ``filter[entity.names]``, which reads legal and other
names and their transliterations) is a loose text match: a search for
"OpenAI" returns OpenAI Group PBC, OpenAI Global, LLC and three ETFs named
after it, and one for "Huawei" a dozen national subsidiaries. So it gives
the entity linker candidates only (:mod:`filings.graph.link`), which the
model and a reader choose among; nothing is matched by it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Optional

API = "https://api.gleif.org/api/v1/lei-records/"
#: Records a search returns.
SEARCH_SIZE = 10
#: A plain client name: no personal detail goes to a third party.
USER_AGENT = "stonks-ai entity graph"
_LEI = re.compile(r"^[A-Z0-9]{18}[0-9]{2}$")


@dataclass(frozen=True)
class LeiRecord:
    lei: str
    legal_name: str
    #: Other names and transliterations, previous legal names included.
    other_names: tuple[str, ...] = field(default_factory=tuple)
    country: Optional[str] = None
    status: Optional[str] = None
    #: GLEIF's category: GENERAL, FUND, BRANCH, SOLE_PROPRIETOR.
    category: Optional[str] = None


def is_lei(value: str) -> bool:
    """Twenty characters, the last two check digits (ISO 17442)."""
    return bool(_LEI.match(value or ""))


def record(payload: Any) -> LeiRecord:
    """The fields kept of a ``lei-records/<LEI>`` response."""
    data = payload["data"]
    entity = data["attributes"]["entity"]
    legal = str(entity["legalName"]["name"]).strip()
    others: list[str] = []
    for key in ("otherNames", "transliteratedOtherNames"):
        for entry in entity.get(key) or []:
            name = str(entry.get("name") or "").strip()
            if name and name.casefold() != legal.casefold() and name not in others:
                others.append(name)
    return LeiRecord(
        lei=str(data["id"]),
        legal_name=legal,
        other_names=tuple(others),
        country=(entity.get("legalAddress") or {}).get("country"),
        status=entity.get("status"),
        category=entity.get("category"),
    )


def fetch(lei: str, timeout: float = 30.0) -> LeiRecord:
    """``lei``'s record (blocking: run it in a thread)."""
    import httpx

    if not is_lei(lei):
        raise ValueError(f"not an LEI: {lei!r}")
    response = httpx.get(API + lei, headers={"User-Agent": USER_AGENT}, timeout=timeout)
    response.raise_for_status()
    return record(response.json())


def records(payload: Any) -> list[LeiRecord]:
    """The records of a ``lei-records`` search response."""
    return [record({"data": data}) for data in payload.get("data") or []]


def search(
    name: str, size: int = SEARCH_SIZE, timeout: float = 30.0
) -> list[LeiRecord]:
    """The records whose legal or other names GLEIF matches to ``name``,
    as GLEIF ranks them (blocking: run it in a thread)."""
    import httpx

    response = httpx.get(
        API.rstrip("/"),
        params={"filter[entity.names]": name, "page[size]": str(size)},
        headers={"User-Agent": USER_AGENT},
        timeout=timeout,
    )
    response.raise_for_status()
    return records(response.json())
