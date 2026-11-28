"""Check a model's proposal against the document it came from.

A proposal is grounded when its quote appears in the document (ignoring
whitespace, case, and typographic quotes and dashes) and every number it
claims appears in that quote at the stated scale. That catches invented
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


def number_in_quote(value: Decimal, scale: str, quote: str) -> bool:
    """``value`` (in units) is printed in ``quote`` at ``scale``, to rounding."""
    multiplier = SCALES.get(scale, Decimal(1))
    printed = abs(value) / multiplier
    for number in numbers_in(quote):
        if number == 0:
            continue
        if abs(number - printed) <= max(Decimal("0.005") * number, Decimal("0.0001")):
            return True
    return False


def grounded(
    quote: str, document: str, values: Iterable[Optional[Decimal]], scale: str
) -> Optional[str]:
    """None when grounded, else why not."""
    if not quote_in_document(quote, document):
        return "quote not found in the document"
    for value in values:
        if value is not None and not number_in_quote(value, scale, quote):
            return f"{value} not printed in the quote"
    return None
