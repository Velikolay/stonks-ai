"""A company's fiscal calendar from its ``filings`` rows."""

from __future__ import annotations

import re
from datetime import date
from typing import Optional

from filings.fiscal_periods import FiscalCalendar

_QUARTER_LABEL = re.compile(r"^Q([1-4]) (\d{4})$")
_YEAR_LABEL = re.compile(r"^FY (\d{4})$")
#: The months a 16- or 17-week span is read as.
_LONG_QUARTER = 4


#: (fiscal year, fiscal quarter, months, period end)
Resolved = tuple[int, int, int, Optional[date]]


def resolve(
    calendar: Optional[FiscalCalendar],
    period_end: Optional[date],
    months: Optional[int],
    fiscal_label: Optional[str],
    stock: bool,
) -> Optional[Resolved]:
    """A printed column's fiscal period, or None when it cannot be placed.

    A date places itself through the calendar; a label such as "Q3 2025" or
    "FY 2025" names the fiscal period directly (issuers label their own
    fiscal quarters). A stock KPI is a balance at the period end whatever
    span its column prints, so its months are 0. A flow, rate or average
    needs a span: a date with no span is not placed. Four months closing a
    fiscal year are its fourth quarter.
    """
    if calendar is None:
        return None
    if period_end is not None:
        placed = calendar.period_of(period_end)
        if placed is None:
            return None
        year, quarter = placed
        if stock:
            return year, quarter, 0, period_end
        if months is None or months == 0:
            return None
        if months == _LONG_QUARTER and quarter == 4:
            # A 12-12-12-16 calendar's fourth quarter runs 16 or 17 weeks
            # (Costco's): the column is that quarter.
            months = 3
        return year, quarter, months, period_end
    if not fiscal_label:
        return None
    if m := _QUARTER_LABEL.match(fiscal_label):
        quarter, year = int(m.group(1)), int(m.group(2))
        span = 0 if stock else (months or 3)
    elif m := _YEAR_LABEL.match(fiscal_label):
        quarter, year = 4, int(m.group(1))
        span = 0 if stock else (months or 12)
    else:
        return None
    return year, quarter, span, calendar.period_end_of(year, quarter)
