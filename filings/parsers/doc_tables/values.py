"""One printed number: sign, unit suffix, currency and footnote mark.

The grammar is deliberately narrow. A cell is a number only when all of its
text is one: an optional currency symbol, a sign or accounting parentheses,
digits with comma thousands separators, an optional multiplier word and an
optional unit suffix (``%``, ``pts``, ``bps``, ``x``), then footnote marks.
Anything else ("16 Weeks Ended", "Note 3", two numbers in one cell) is text,
so a header or a note is never read as a value.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Optional

#: Unicode superscripts, which :mod:`.html` writes for ``<sup>`` text.
_SUPERSCRIPTS = "⁰¹²³⁴⁵⁶⁷⁸⁹⁽⁾⁺⁻"
_FROM_SUPERSCRIPT = str.maketrans(_SUPERSCRIPTS, "0123456789()+-")

#: Texts that print "no value" in a value cell.
_DASHES = {
    "—",
    "–",
    "-",
    "−",
    "--",
    "---",
    "n/a",
    "na",
    "n.a.",
    "nm",
    "n/m",
    "n.m.",
    "nmf",
    "*",
    "**",
    "nil",
    "none",
}

#: A superscript footnote mark as :mod:`.html` writes it: digits as
#: superscript characters ("¹", "⁽²⁾"), a letter between superscript
#: parentheses ("⁽a⁾", from ``<sup>(a)</sup>`` or ``<sup>a</sup>``).
SUPERSCRIPT_MARK = r"(?:⁽[a-z]{1,2}⁾|[⁰¹²³⁴⁵⁶⁷⁸⁹⁽⁾])+"

#: A footnote mark at the end of a cell: superscripts, "*", "†", "(1)", "(a)".
FOOTNOTE_TAIL = re.compile(
    rf"(?:\s*(?:{SUPERSCRIPT_MARK}|\(\s*[a-z]\s*\)|\(\s*\d{{1,2}}\s*\)|[*†‡§]+))+$",
    re.I,
)

_CURRENCIES = {
    "us$": "usd",
    "usd": "usd",
    "$": "usd",
    "nt$": "twd",
    "ntd": "twd",
    "twd": "twd",
    "€": "eur",
    "eur": "eur",
    "£": "gbp",
    "gbp": "gbp",
    "¥": "jpy",
    "jpy": "jpy",
    "rmb": "cny",
    "cny": "cny",
    "r$": "brl",
    "c$": "cad",
    "a$": "aud",
    "hk$": "hkd",
    "s$": "sgd",
}
_CUR = r"US\$|NT\$|HK\$|R\$|C\$|A\$|S\$|\$|€|£|¥|USD|EUR|TWD|NTD|RMB"
_NUMBER = re.compile(
    rf"""^
    (?P<cur0>{_CUR})?\s*
    (?P<open>\()?\s*
    (?P<sign>[-−–+])?\s*
    (?P<cur>{_CUR})?\s*
    (?P<sign2>[-−–])?\s*
    (?P<num>\d{{1,3}}(?:,\d{{3}})+(?:\.\d+)?|\d+(?:\.\d+)?|\.\d+)\s*
    (?P<mult>billion|million|thousand|bn|mm|mn|[BMK])?\s*
    (?P<suffix>%|pts?\.?|ppts?\.?|pp|bps|bp|basis\s+points?|x)?\s*
    (?P<close>\))?\s*
    (?P<suffix2>%|pts?\.?|ppts?|pp|bps|bp|x)?
    $""",
    re.X | re.I,
)
_MULTIPLIERS = {
    "billion": Decimal(1_000_000_000),
    "bn": Decimal(1_000_000_000),
    "b": Decimal(1_000_000_000),
    "million": Decimal(1_000_000),
    "mm": Decimal(1_000_000),
    "mn": Decimal(1_000_000),
    "m": Decimal(1_000_000),
    "thousand": Decimal(1_000),
    "k": Decimal(1_000),
}
_YEAR = re.compile(r"^(?:19|20)\d\d$")
_LEADING_CUR = re.compile(rf"^({_CUR})\s*")
_LONE_PAREN_DIGIT = re.compile(r"\(\s*\d\s*\)")
_MARK_SEPARATORS = re.compile(r"[()\s]+")
_SPACES = re.compile("[\\s\xa0\u2009\u200b]+")


@dataclass(frozen=True)
class Parsed:
    """What one cell's text says, before row and table context."""

    #: Signed value as printed; None for a dash, "n/a" or "NM".
    value: Optional[Decimal]
    #: ``percent``, ``bps`` or ``ratio`` when the cell prints the unit.
    unit: Optional[str] = None
    currency: Optional[str] = None
    #: A multiplier printed in the cell ("$1.2B"), else None.
    scale: Optional[Decimal] = None
    footnote: Optional[str] = None
    #: The text is exactly "(n)" for a small n: possibly a footnote mark.
    footnote_like: bool = False


def normalize(text: str) -> str:
    """Collapse whitespace, including non-breaking spaces."""
    return _SPACES.sub(" ", text).strip()


def split_footnote(text: str) -> tuple[str, Optional[str]]:
    """Text without its trailing footnote marks, and the marks (plain)."""
    text = normalize(text)
    match = FOOTNOTE_TAIL.search(text)
    if not match or match.start() == 0:
        return text, None
    mark = match.group(0).translate(_FROM_SUPERSCRIPT)
    mark = _MARK_SEPARATORS.sub(",", mark).strip(",")
    return text[: match.start()].rstrip(), mark or None


def is_year(text: str) -> bool:
    return bool(_YEAR.match(normalize(text)))


_ZERO_PERCENT = {"—%", "-%", "–%", "−%", "— %", "- %", "– %"}


def parse_value(text: str) -> Optional[Parsed]:
    """The number a cell prints, or None when the cell is not a number."""
    raw = normalize(text)
    if not raw:
        return None
    if raw in _ZERO_PERCENT:
        # "—%" in a percentage column is a change that rounds to nothing
        # (Alphabet's cost-per-click change for Q2 2022), not a missing value.
        raw = "0%"
    elif raw.lower() in _DASHES:
        return Parsed(value=None)
    lead = _LEADING_CUR.match(raw)
    if lead and raw[lead.end() :].lower() in _DASHES:
        # "$ —": no value, but the column's currency.
        return Parsed(value=None, currency=_CURRENCIES.get(lead.group(1).lower()))
    footnote: Optional[str] = None
    # A cell that is only "(1)" is a candidate footnote, decided by the caller.
    lone = bool(_LONE_PAREN_DIGIT.fullmatch(raw))
    match = _NUMBER.match(raw)
    if not match:
        body, footnote = split_footnote(raw)
        if footnote is None:
            return None
        if body.lower() in _DASHES:
            return Parsed(value=None, footnote=footnote)
        match = _NUMBER.match(body)
        if not match:
            return None
    if bool(match.group("open")) != bool(match.group("close")):
        return None
    if match.group("cur0") and match.group("cur"):
        return None
    try:
        value = Decimal(match.group("num").replace(",", ""))
    except InvalidOperation:
        return None
    negative = bool(match.group("open")) or any(
        (match.group(k) or "") in {"-", "−", "–"} for k in ("sign", "sign2")
    )
    if negative:
        value = -value
    suffix = (match.group("suffix") or match.group("suffix2") or "").lower()
    unit = None
    if suffix == "%" or suffix.startswith("p"):
        unit = "percent"
    elif suffix.startswith("b"):
        unit = "bps"
    elif suffix == "x":
        unit = "ratio"
    cur = (match.group("cur0") or match.group("cur") or "").lower()
    mult = (match.group("mult") or "").lower()
    return Parsed(
        value=value,
        unit=unit,
        currency=_CURRENCIES.get(cur),
        scale=_MULTIPLIERS.get(mult),
        footnote=footnote,
        footnote_like=lone,
    )


def currency_in(text: str) -> Optional[str]:
    """The currency a piece of text names, if any ("$", "NT$", "€", "euros")."""
    lowered = normalize(text).lower()
    for symbol, code in (
        ("nt$", "twd"),
        ("us$", "usd"),
        ("hk$", "hkd"),
        ("€", "eur"),
        ("£", "gbp"),
        ("¥", "jpy"),
    ):
        if symbol in lowered:
            return code
    if "$" in lowered:
        return "usd"
    if re.search(r"\b(?:eur|euros?)\b", lowered):
        return "eur"
    if re.search(r"\b(?:usd|u\.s\. dollars|dollars)\b", lowered):
        return "usd"
    if re.search(r"\b(?:twd|ntd|nt dollars)\b", lowered):
        return "twd"
    if re.search(r"\b(?:rmb|renminbi)\b", lowered):
        return "cny"
    return None
