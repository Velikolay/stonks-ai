"""An LEI's record from GLEIF, as reference data only.

GLEIF publishes every Legal Entity Identifier with its entity's legal name
and other names, at ``https://api.gleif.org/api/v1/lei-records/<LEI>``
(public, no key). The owner allowed it on 2027-01-01 to identify an
entity and match its names, and never as the evidence of a relation
(docs/entity-graph.md, section 2): a counterparty pinned in
``entities.csv`` with its LEI gains the names GLEIF gives it, so a
document that prints its legal name finds it.

Only a pinned LEI is read. GLEIF's search by name is a loose text match
(a search for Huawei's legal name returns unrelated companies), so no
name is ever looked up there.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Optional

API = "https://api.gleif.org/api/v1/lei-records/"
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
    )


def fetch(lei: str, timeout: float = 30.0) -> LeiRecord:
    """``lei``'s record (blocking: run it in a thread)."""
    import httpx

    if not is_lei(lei):
        raise ValueError(f"not an LEI: {lei!r}")
    response = httpx.get(API + lei, headers={"User-Agent": USER_AGENT}, timeout=timeout)
    response.raise_for_status()
    return record(response.json())
