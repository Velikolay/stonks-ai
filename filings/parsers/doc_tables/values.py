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
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
from typing import Optional, cast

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
    (?P<mult>billion|million|thousand|bn|mm|mn|[BMK](?!p))?\s*
    (?P<suffix>%|pts?\.?|ppts?\.?|pp|bps|bpts?\.?|bp|basis\s+points?|x)?\s*
    (?P<close>\))?\s*
    (?P<mult2>billion|million|thousand|(?-i:[BMK]))?\s*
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


#: Where a range's two ends meet: "5% - 7%", "$285 - $295 million", "7.4% to
#: 8.4%".
_RANGE_SEPARATOR = re.compile(r"\s*(?:-|–|—|\bto\b)\s*")
#: "~$1.11 billion": approximately, as an outlook table prints it.
_ABOUT = re.compile(r"^(?:~|≈|approx(?:imately|\.)?\s+)\s*", re.I)


def parse_value(text: str) -> Optional[Parsed]:
    """The number a cell prints, or None when the cell is not a number.

    A cell that prints a range ("42.5% - 43.5%", "$285 - $295 million")
    reads as its low end, with the unit, currency and scale either end
    prints; the guidance stage reads both ends from the cell's raw text.
    """
    raw = normalize(text)
    if not raw:
        return None
    raw = _ABOUT.sub("", raw)
    single = _parse_single(raw)
    if single is not None:
        return single
    return _parse_range(raw) or _parse_plus_minus(raw) or _parse_pair(raw)


#: A point and its tolerance: "$3,533M +/- $75M", "30.75% +/- 1%", "47.5%
#: plus/minus 100bps" (Broadcom's outlook tables, fiscal 2012-2019).
_PLUS_MINUS = re.compile(
    r"\s*(?:\+\s*/\s*[-−–]|±|plus\s*/\s*minus|plus or minus)\s*", re.I
)


def plus_minus(raw: str) -> Optional[tuple[Parsed, Decimal, Decimal]]:
    """A cell printed as a point plus or minus a tolerance: the point, and
    the range's low and high in the point's own unit and scale, else None.

    A percentage's tolerance is in percent or basis points ("100bps" is a
    point); an amount's in the same currency, at its own scale or the
    point's ("$3,550 +/- $75M" is 3,475 to 3,625 million)."""
    parts = _PLUS_MINUS.split(normalize(raw))
    if len(parts) != 2 or not all(parts):
        return None
    point, width = (_parse_single(part) for part in parts)
    if point is None or width is None or point.value is None or width.value is None:
        return None
    if width.value < 0:
        return None
    if point.unit == "percent":
        if width.unit == "percent":
            tolerance = width.value
        elif width.unit == "bps":
            tolerance = width.value / 100
        else:
            return None
    elif point.unit is None and width.unit is None:
        if point.currency and width.currency and point.currency != width.currency:
            return None
        scale = point.scale or width.scale
        point = replace(point, currency=point.currency or width.currency, scale=scale)
        tolerance = width.value * (width.scale or scale or 1) / (scale or 1)
    else:
        return None
    centre = cast(Decimal, point.value)  # checked above; ``replace`` keeps it
    return point, centre - tolerance, centre + tolerance


def _parse_plus_minus(raw: str) -> Optional[Parsed]:
    """A point plus or minus a tolerance read as its range's low end, as a
    range is; the guidance stage reads both ends from the raw text."""
    found = plus_minus(raw)
    if found is None:
        return None
    point, low, _ = found
    return replace(point, value=low)


#: Two percentages a slash apart: "24% / 22%" (Microsoft's investor metrics,
#: growth as reported and in constant currency).
_PAIR_SEPARATOR = re.compile(r"\s*/\s*")


def _parse_pair(raw: str) -> Optional[Parsed]:
    """The first of two percentages printed as "a% / b%", else None.

    The first is the figure as reported; the raw text keeps both. Only a
    pair of percentages counts, so "1/2" or a date stays text.
    """
    parts = _PAIR_SEPARATOR.split(raw)
    if len(parts) != 2:
        return None
    first, second = (_parse_single(part) for part in parts)
    if first is None or second is None or first.value is None:
        return None
    if first.unit != "percent" or second.unit != "percent":
        return None
    return first


def _parse_range(raw: str) -> Optional[Parsed]:
    for sep in _RANGE_SEPARATOR.finditer(raw):
        if sep.start() == 0 or sep.end() == len(raw):
            continue
        low = _parse_single(raw[: sep.start()])
        high = _parse_single(raw[sep.end() :])
        if low is None or high is None or low.value is None or high.value is None:
            continue
        if is_year(raw[: sep.start()]) and is_year(raw[sep.end() :]):
            # "2024 - 2025": a span of years, not a range of values.
            return None
        if low.unit != high.unit and (
            (low.unit and high.unit) or low.currency or high.currency
        ):
            # "5% - $7": two measures, not one range.
            continue
        scale = low.scale or high.scale
        if (low.value * (scale or 1)) > (high.value * (high.scale or scale or 1)):
            continue
        return Parsed(
            value=low.value,
            unit=low.unit or high.unit,
            currency=low.currency or high.currency,
            scale=scale,
            footnote=high.footnote,
        )
    return None


def _parse_single(raw: str) -> Optional[Parsed]:
    if raw in _ZERO_PERCENT or raw.lower() == "flat":
        # "—%" in a percentage column is a change that rounds to nothing
        # (Alphabet's cost-per-click change for Q2 2022), not a missing value.
        # So is "flat" beside the other changes: Walmart U.S.'s average
        # ticket for Q1 FY2025.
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
    mult = (match.group("mult") or match.group("mult2") or "").lower()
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
