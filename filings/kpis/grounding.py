"""Check a model's proposal against the document it came from.

A proposal is grounded when its quote is a sentence that appears in the
document (ignoring whitespace, case, and typographic quotes and dashes) and
every number it claims is printed in that quote. That catches invented
quotes and misread numbers; it does not catch a right number attached to the
wrong metric or period ("added 18.9M" read as the total), which is why an
ungrounded-by-a-second-source proposal stays ``proposed`` for review.
"""

from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from typing import Iterable, Optional

SCALES = {
    "units": Decimal(1),
    "thousands": Decimal(1_000),
    "millions": Decimal(1_000_000),
    "billions": Decimal(1_000_000_000),
}

_TRANSLATE = str.maketrans(
    {
        "‘": "'",
        "’": "'",
        "“": '"',
        "”": '"',
        "–": "-",
        "—": "-",
        "−": "-",
        "\xa0": " ",
    }
)
_NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?")


def normalize(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").translate(_TRANSLATE)).strip().casefold()


def quote_in_document(quote: str, document: str) -> bool:
    needle = normalize(quote)
    return len(needle) >= 12 and needle in normalize(document)


def numbers_in(text: str) -> list[Decimal]:
    out = []
    for token in _NUMBER.findall(text or ""):
        try:
            out.append(Decimal(token.replace(",", "")))
        except InvalidOperation:
            continue
    return out


#: A scale printed right after a number: "$51.1B", "301.6 million", "$2,884M".
_SUFFIX = re.compile(
    r"\s?(?:(billion|bn|b)\b|(million|mm|m)\b|(thousand|k)\b|(%|percent\b))", re.I
)


def scaled_numbers(text: str) -> list[tuple[Decimal, Optional[Decimal]]]:
    """Each number of ``text`` with the scale printed after it, if any."""
    out = []
    for match in _NUMBER.finditer(text or ""):
        try:
            number = Decimal(match.group().replace(",", ""))
        except InvalidOperation:
            continue
        suffix = _SUFFIX.match(text, match.end())
        scale = None
        if suffix:
            scale = (
                SCALES["billions"]
                if suffix.group(1)
                else (
                    SCALES["millions"]
                    if suffix.group(2)
                    else SCALES["thousands"] if suffix.group(3) else SCALES["units"]
                )
            )
        out.append((number, scale))
    return out


def number_in_quote(value: Decimal, scale: str, quote: str) -> bool:
    """``value`` at ``scale`` is a number the quote prints, to rounding.

    A number the quote prints with its own scale ("$51.1B", "13%") is
    compared in units, so 51,100 "millions" matches "$51.1B" and 13
    "billions" does not match "13%"; a bare number must be the value as the
    model gave it.
    """
    units = abs(value) * SCALES.get(scale, Decimal(1))
    for number, printed_scale in scaled_numbers(quote):
        if number == 0:
            continue
        if printed_scale is not None:
            target, printed = units, number * printed_scale
        else:
            target, printed = abs(value), number
        if abs(printed - target) <= max(Decimal("0.005") * printed, Decimal("0.0001")):
            return True
    return False


def is_prose(quote: str) -> bool:
    """A sentence, not a row of numbers lifted from a table.

    A transcript PDF can carry a page of consensus estimates, and a row of it
    ("Normalized 0.82 0.87 0.73 0.67 3.59") quotes exactly but says nothing
    about which number is what. Prose has several words and more words than
    numbers.
    """
    tokens = (quote or "").split()
    words = [t for t in tokens if re.search(r"[A-Za-z]{2,}", t)]
    numbers = [t for t in tokens if _NUMBER.search(t) and t not in words]
    return len(words) >= 5 and len(numbers) <= len(words) / 2


def grounded(
    quote: str, document: str, values: Iterable[Optional[Decimal]], scale: str
) -> Optional[str]:
    """None when grounded, else why not."""
    if not is_prose(quote):
        return "quote is not a sentence"
    if not quote_in_document(quote, document):
        return "quote not found in the document"
    for value in values:
        if value is not None and not number_in_quote(value, scale, quote):
            return f"{value} not printed in the quote"
    return None
