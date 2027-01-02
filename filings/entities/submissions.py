"""A registrant's profile from EDGAR's submissions file.

EDGAR keeps one submissions file per CIK
(``https://data.sec.gov/submissions/CIK##########.json``): the registrant's
name now, its entity type, its Standard Industrial Classification code and
title, state of incorporation, fiscal year end, filer category, its
employer identification number (EIN) and tickers, and every former name
with the days it was used. edgartools reads it (cached and
throttled, with ``EDGAR_IDENTITY``), and :func:`registrant` keeps those
fields as filed: Meta's file lists "Facebook Inc" from 2005-05-06 to
2021-10-27, S&P Global's three McGraw-Hill names, Google Inc.'s none.

Nothing here is interpreted: a blank field is None, and a former name is
kept as EDGAR spells it.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from typing import Any, Iterable, Optional

#: ``core.filing_entities.registry`` of an SEC filer.
SEC = "SEC"


@dataclass(frozen=True)
class RegistrantName:
    """A name the registrant filed under."""

    name: str
    is_current: bool
    from_date: Optional[date] = None
    to_date: Optional[date] = None


@dataclass(frozen=True)
class Registrant:
    """One registry number's profile."""

    registry: str
    number: str
    name: str
    entity_type: Optional[str] = None
    sic: Optional[str] = None
    sic_description: Optional[str] = None
    state_of_incorporation: Optional[str] = None
    fiscal_year_end: Optional[str] = None
    category: Optional[str] = None
    names: tuple[RegistrantName, ...] = field(default_factory=tuple)
    #: The IRS's employer identification number, nine digits, where filed.
    ein: Optional[str] = None
    tickers: tuple[str, ...] = field(default_factory=tuple)


def _text(value: Any) -> Optional[str]:
    """A field as text, None where it is blank."""
    if value is None:
        return None
    text = str(value).strip()
    return text or None


def _day(value: Any) -> Optional[date]:
    """An ISO day, or the day of an ISO time ("2021-10-27T00:00:00.000Z")."""
    text = _text(value)
    if text is None:
        return None
    try:
        return date.fromisoformat(text[:10])
    except ValueError:
        return None


def _former_names(
    entries: Optional[Iterable[Any]], current: str
) -> list[RegistrantName]:
    """EDGAR's former names, each once, without the current name."""
    seen = {current.casefold()}
    names = []
    for entry in entries or ():
        get = (
            entry.get if isinstance(entry, dict) else lambda k: getattr(entry, k, None)
        )
        name = _text(get("name"))
        if name is None or name.casefold() in seen:
            continue
        seen.add(name.casefold())
        names.append(RegistrantName(name, False, _day(get("from")), _day(get("to"))))
    return names


def _ein(value: Any) -> Optional[str]:
    """An EIN of nine digits; EDGAR's "000000000" for none is none."""
    digits = "".join(c for c in str(value or "") if c.isdigit())
    return digits if len(digits) == 9 and digits.strip("0") else None


def registrant(cik: int, data: Any) -> Registrant:
    """The profile of ``cik`` from edgartools' ``Company(cik).data``."""
    name = _text(getattr(data, "name", None)) or str(cik)
    names = (
        RegistrantName(name, True),
        *_former_names(getattr(data, "former_names", None), name),
    )
    return Registrant(
        registry=SEC,
        number=str(int(cik)),
        name=name,
        entity_type=_text(getattr(data, "entity_type", None)),
        sic=_text(getattr(data, "sic", None)),
        sic_description=_text(getattr(data, "sic_description", None)),
        state_of_incorporation=_text(getattr(data, "state_of_incorporation", None)),
        fiscal_year_end=_text(getattr(data, "fiscal_year_end", None)),
        category=_text(getattr(data, "category", None)),
        names=names,
        ein=_ein(getattr(data, "ein", None)),
        tickers=tuple(
            dict.fromkeys(
                t.upper()
                for t in (_text(v) for v in getattr(data, "tickers", None) or ())
                if t
            )
        ),
    )


def as_json(r: Registrant) -> dict[str, Any]:
    """A profile as JSON, for a cache on disk (:func:`of_json`)."""
    return dict(
        registry=r.registry,
        number=r.number,
        name=r.name,
        entity_type=r.entity_type,
        sic=r.sic,
        sic_description=r.sic_description,
        state_of_incorporation=r.state_of_incorporation,
        fiscal_year_end=r.fiscal_year_end,
        category=r.category,
        names=[
            [
                n.name,
                n.is_current,
                n.from_date.isoformat() if n.from_date else None,
                n.to_date.isoformat() if n.to_date else None,
            ]
            for n in r.names
        ],
        ein=r.ein,
        tickers=list(r.tickers),
    )


def of_json(data: dict[str, Any]) -> Registrant:
    return Registrant(
        **{
            **{k: v for k, v in data.items() if k not in ("names", "tickers")},
            "names": tuple(
                RegistrantName(name, bool(current), _day(start), _day(end))
                for name, current, start, end in data.get("names") or ()
            ),
            "tickers": tuple(data.get("tickers") or ()),
        }
    )


def fetch(cik: int) -> Registrant:
    """``cik``'s profile from EDGAR (blocking: run it in a thread).

    Raises :class:`LookupError` where EDGAR has no submissions file for
    ``cik``: edgartools then gives a placeholder ("Entity 320193", no SIC
    code, no former names), which stored would replace the profile a
    number had.
    """
    from edgar import Company

    company = Company(cik)
    if company.not_found:
        raise LookupError(f"EDGAR has no submissions file for CIK {cik}")
    return registrant(cik, company.data)
