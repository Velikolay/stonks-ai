"""Each fiscal quarter's final consensus against the provider's actual
(docs/estimates.md, section 10). Pure rules; the ``estimates`` pipeline's
``estimate_surprises`` stage applies them.

- **The quarter.** A live actual names its period end and is placed as a
  snapshot is (:func:`~.placement.place`). The quarterly record names only
  the day the results came out: its quarter is the latest the company's
  calendar ends at least :data:`MIN_LAG` and at most :data:`MAX_LAG` days
  before (:func:`reported_quarter`). A quarter takes the live actual where
  there is one, else the record's, each as last read.
- **Share count.** Both figures stand on the count of the day they were
  read; they are put on today's by every split the provider lists with an
  ex-date after that day. The company's EPS, as first printed, stands on
  the count of the day its results came out.
- **Basis.** The provider's actual is the street's figure, which may be
  the company's GAAP diluted EPS or an adjusted one. It *follows* a series
  where the two are within half a cent of the provider's rounding, half a
  cent of the company's on its own count, and 0.5% (:func:`follows`). It is
  ``gaap`` where it follows the GAAP series alone, or both where those
  agree with each other, ``adjusted`` where it follows the non-GAAP series
  alone, the nearer where it follows both, and ``unknown`` where it follows
  neither. Where the company prints neither in the actual's currency, the
  basis is not read.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from fractions import Fraction
from typing import Optional

from filings.fiscal_periods import FiscalCalendar

#: A report comes out at least this many days after its quarter ends, and
#: at most this many (a 10-K is due 90 days after the year end).
MIN_LAG = 5
MAX_LAG = 100

GAAP = "gaap"
ADJUSTED = "adjusted"
UNKNOWN = "unknown"

#: The company's EPS series an actual is set against, by KPI key.
GAAP_KPI = "eps_diluted"
ADJUSTED_KPI = "non_gaap_eps_diluted"

_HALF_CENT = Decimal("0.005")
_SHARE = Decimal("0.005")


def reported_quarter(
    calendar: FiscalCalendar, day: date
) -> Optional[tuple[int, int, date]]:
    """The fiscal year, quarter and end of the quarter a report out on
    ``day`` is of: the latest quarter end :data:`MIN_LAG` to
    :data:`MAX_LAG` days before it."""
    latest: Optional[tuple[int, int, date]] = None
    for fiscal_year in range(day.year - 2, day.year + 3):
        for quarter in (1, 2, 3, 4):
            end = calendar.period_end_of(fiscal_year, quarter)
            if end is None:
                continue
            if not (
                day - timedelta(days=MAX_LAG) <= end <= day - timedelta(days=MIN_LAG)
            ):
                continue
            if latest is None or end > latest[2]:
                latest = (fiscal_year, quarter, end)
    return latest


def follows(actual: Decimal, company: Decimal, factor: Fraction) -> bool:
    """Whether an actual on today's count is the company's figure, put on
    today's count by ``factor``, within their rounding (module docstring)."""
    allowance = (
        _HALF_CENT
        + _HALF_CENT * Decimal(factor.numerator) / Decimal(factor.denominator)
        + _SHARE * abs(company)
    )
    return abs(actual - company) <= allowance


@dataclass(frozen=True)
class Company:
    """The company's EPS for a quarter on today's count, and the factor that
    put it there."""

    gaap: Optional[Decimal]
    adjusted: Optional[Decimal]
    factor: Fraction


def basis(actual: Optional[Decimal], company: Company) -> Optional[str]:
    """Which of the company's EPS series the provider's actual follows."""
    if actual is None or (company.gaap is None and company.adjusted is None):
        return None
    gaap = company.gaap is not None and follows(actual, company.gaap, company.factor)
    adjusted = company.adjusted is not None and follows(
        actual, company.adjusted, company.factor
    )
    if gaap and adjusted:
        assert company.gaap is not None and company.adjusted is not None
        if follows(company.gaap, company.adjusted, company.factor):
            return GAAP
        nearer = abs(actual - company.gaap) <= abs(actual - company.adjusted)
        return GAAP if nearer else ADJUSTED
    if gaap:
        return GAAP
    if adjusted:
        return ADJUSTED
    return UNKNOWN


def unit_currency(unit: Optional[str]) -> Optional[str]:
    """The currency of a KPI's per-share unit: "usd_per_share" is USD."""
    if not unit or not unit.endswith("_per_share"):
        return None
    code = unit[: -len("_per_share")]
    return code.upper() if len(code) == 3 and code.isalpha() else None
