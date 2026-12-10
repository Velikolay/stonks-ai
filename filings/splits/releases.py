"""The same reprints in the earnings releases' tables.

Before a company's first XBRL filing the only prints of a period are the
releases' tables (``document_cells``): each prints the quarter and the same
quarter a year back. A split between two releases shows as it does between
two filings, and the releases bracket it as the KPI charts place it.
"""

from __future__ import annotations

import re
from datetime import date
from decimal import Decimal
from typing import Optional

from .reprints import Print

#: Words of a row or column that put a figure on another basis or line than
#: the GAAP total: each is its own slot, so two never pair.
_NON_GAAP = re.compile(r"non-?\s?gaap|pro forma|adjusted|excluding|as adjusted", re.I)
_QUALIFIER = re.compile(
    r"before (the )?(cumulative|accounting)|cumulative effect|continuing|"
    r"discontinued|extraordinary",
    re.I,
)
_SHARES_ROW = re.compile(
    r"shares used|weighted[- ]average|average (number of )?shares", re.I
)


#: The XBRL concept of a release row, by unit and by basic or diluted.
_CONCEPTS = {
    "per_share": {
        "Basic": "EarningsPerShareBasic",
        "Diluted": "EarningsPerShareDiluted",
        "BasicAndDiluted": "EarningsPerShareBasicAndDiluted",
    },
    "count": {
        "Basic": "WeightedAverageNumberOfSharesOutstandingBasic",
        "Diluted": "WeightedAverageNumberOfDilutedSharesOutstanding",
        "BasicAndDiluted": "WeightedAverageNumberOfShareOutstandingBasicAndDiluted",
    },
}


def release_concept(
    row_path: str, row_label: str, column_header: str, unit: str
) -> Optional[tuple[str, str]]:
    """The concept and qualifier a release's table cell prints, as XBRL names
    the concept, or None when the cell is not EPS or a weighted share count.

    The basis is read from the column header too: Apple's 2005 releases
    print EPS "As Reported" and "Non-GAAP" under one row label.
    """
    text = f"{row_path} {row_label}"
    words = text.lower()
    if unit != "per_share" and not (unit == "count" and _SHARES_ROW.search(text)):
        return None
    diluted, basic = "dilut" in words, "basic" in words
    if not (diluted or basic):
        return None
    which = (
        "BasicAndDiluted" if diluted and basic else "Diluted" if diluted else "Basic"
    )
    kind = _CONCEPTS[unit][which]
    basis = "nongaap" if _NON_GAAP.search(f"{text} {column_header}") else "release"
    qualifier = _QUALIFIER.search(text)
    return f"{basis}:{kind}", qualifier.group(0).lower() if qualifier else ""


def release_print(
    company_id: int,
    document_id: int,
    published: date,
    row_path: str,
    row_label: str,
    column_header: str,
    unit: str,
    period_end: date,
    period_months: int,
    value: Decimal,
    scale: Decimal,
) -> Optional[Print]:
    """A release's table cell as a print, keyed like a filing's fact."""
    named = release_concept(row_path, row_label, column_header, unit)
    if named is None or value == 0:
        return None
    concept, qualifier = named
    return Print(
        company_id=company_id,
        filing_id=document_id,
        filed=published,
        concept=concept,
        axis="",
        member=qualifier,
        period="Q" if period_months == 3 else f"M{period_months}",
        period_end=period_end,
        value=value * scale,
    )
