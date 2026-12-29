"""Each fiscal quarter's final consensus against the provider's actual
(docs/estimates.md, section 10). Pure rules; the ``estimates`` pipeline's
``estimate_surprises`` stage applies them.

- **The quarter.** A live actual names its period end and is placed as a
  snapshot is (:func:`~.placement.place`). The quarterly record names only
  the day the results came out: its quarter is the latest the company's
  calendar ends at least :data:`MIN_LAG` and at most :data:`MAX_LAG` days
  before (:func:`reported_quarter`). A quarter takes the live actual where
  there is one, else the record's, each as last read.
- **Share count.** A live actual stands on the count of the day it was
  read; it is put on today's by every split with an ex-date after that
  day, of the splits the filings show on the provider's ex-dates
  (``split_lists`` in the stage): a split the provider lists and the
  filings never show is no share count (S&P Global's 2026 spin-off). The
  record is read whole on one day, and the
  provider has put most of its history on that day's count, but not all:
  NVIDIA's quarters before its 2024 10-for-1 split, Broadcom's and
  Walmart's before theirs, and every Netflix quarter before its 2025
  10-for-1 split stand on the count of their own day, while every older
  split is applied. So the record's count is read split by split
  (:func:`record_switches`), on the record's actuals between it and the
  split before that the company's EPS on today's count can be set
  against. A split is not applied where at least :data:`MIN_UNAPPLIED` of
  them, and more than half, follow the company's EPS only once divided by
  the split's ratio, and follow it as served not at all: an actual of a
  few cents follows both within the half-cent allowance, and says
  nothing. Every other split is applied, as the record serves it, also
  where the company prints no EPS to set against (a split before its
  first figures, a listing whose EPS is in another currency): the record's
  level alone is not read, since a year's growth can look like a split of
  two-for-one or less (ASML's eight-for-nine of 2007, TSMC's stock
  dividends). A split not applied takes over at its switch
  (:func:`~.placement.switch_day`, the record's consensus by the day its
  results came out), so the quarter reported days before a split is on the
  new count where the record already holds it there (Walmart's fourth
  quarter of fiscal 2024, NVIDIA's first of fiscal 2025). The company's
  EPS, as first printed, stands on the count of the day its results came
  out.
- **Basis.** The provider's actual is the street's figure, which may be
  the company's GAAP diluted EPS or an adjusted one. It *follows* a series
  where the two are within half a cent of the provider's rounding, half a
  cent of the company's on its own count, and 0.5% (:func:`follows`). It is
  ``gaap`` where it follows the GAAP series alone, or both where those
  agree with each other, ``adjusted`` where it follows the non-GAAP series
  alone, the nearer where it follows both, and ``unknown`` where it follows
  neither. Where the company prints neither in the actual's currency, the
  basis is not read.
- **The company's currency.** The KPI tables print the company's EPS in
  the currency its statements report in, whatever the catalog's unit says
  (``usd_per_share`` for every company), so that currency is read from the
  statements' lines (:func:`reporting_currency`), the year's, else the
  one most of them name. TSMC's EPS is in New Taiwan dollars per share
  and Yahoo's actual in US dollars per ADR, so the two are not compared;
  ASML's are both in euros, and are. A company with no statement lines
  falls back to the KPI's unit.
"""

from __future__ import annotations

import re
from collections import Counter, defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from fractions import Fraction
from typing import Optional, Sequence

from filings.fiscal_periods import FiscalCalendar
from filings.splits.counts import Switch, per_share_factor

from .placement import SWITCH_DAYS, Mean, switch_day

#: A report comes out at least this many days after its quarter ends, and
#: at most this many (a 10-K is due 90 days after the year end).
MIN_LAG = 5
MAX_LAG = 100

GAAP = "gaap"
ADJUSTED = "adjusted"
UNKNOWN = "unknown"

#: The fewest record actuals that must follow the company's EPS only once
#: divided by a split's ratio for the split to count as not applied
#: (:func:`record_switches`).
MIN_UNAPPLIED = 3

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


@dataclass(frozen=True)
class RecordRow:
    """One quarter of the provider's record: the day its results came out,
    its consensus and actual as the record holds them, and the company's
    EPS for that quarter on today's count."""

    reported_on: date
    estimate: Optional[Decimal]
    actual: Optional[Decimal]
    company: Company


def _on(value: Decimal, factor: Fraction) -> Decimal:
    return value * Decimal(factor.numerator) / Decimal(factor.denominator)


def _matches(value: Decimal, company: Company) -> bool:
    return any(
        own is not None and follows(value, own, company.factor)
        for own in (company.gaap, company.adjusted)
    )


def _figure(row: RecordRow) -> Optional[Decimal]:
    return row.estimate if row.estimate is not None else row.actual


def _unapplied(
    between: Sequence[RecordRow], ratio: Fraction, later: Sequence[Switch]
) -> bool:
    """Whether the record stands on a split's old count before it (module
    docstring): ``between`` are the rows clearly between the split before
    and this one, ``later`` the switches of the splits after it."""
    compared = moved = 0
    for row in between:
        if row.actual is None or (
            row.company.gaap is None and row.company.adjusted is None
        ):
            continue
        compared += 1
        served = _on(row.actual, per_share_factor(row.reported_on, later))
        as_served = _matches(served, row.company)
        divided = _matches(_on(served, 1 / ratio), row.company)
        moved += divided and not as_served
    return moved >= MIN_UNAPPLIED and 2 * moved > compared


def record_switches(
    rows: Sequence[RecordRow], splits: Sequence[tuple[date, int, int]]
) -> list[Switch]:
    """Each split's switch in the provider's quarterly record (module
    docstring), ``splits`` as ``(ex_date, new_shares, old_shares)``: a split
    the record already applies switches before its first quarter, one it
    does not at its :func:`~.placement.switch_day`. Splits are read from the
    latest back, each on the rows between it and the split before, with the
    later splits' switches applied."""
    ordered = sorted(rows, key=lambda r: r.reported_on)
    listed = sorted(
        (ex, new, old) for ex, new, old in splits if new and old and new != old
    )
    window = timedelta(days=SWITCH_DAYS)
    found: list[Switch] = []
    for index in range(len(listed) - 1, -1, -1):
        ex_date, new, old = listed[index]
        ratio = Fraction(new, old)
        start = listed[index - 1][0] + window if index else date.min
        between = [r for r in ordered if start <= r.reported_on < ex_date - window]
        if not _unapplied(between, ratio, found):
            found.append(Switch(date.min, new, old))
            continue
        means = [
            Mean(r.reported_on, _on(figure, per_share_factor(r.reported_on, found)))
            for r in ordered
            if (figure := _figure(r)) is not None
        ]
        found.append(Switch(switch_day(means, ex_date, float(ratio)), new, old))
    return sorted(found, key=lambda s: s.day)


def unit_currency(unit: Optional[str]) -> Optional[str]:
    """The currency of a KPI's per-share unit: "usd_per_share" is USD."""
    if not unit or not unit.endswith("_per_share"):
        return None
    code = unit[: -len("_per_share")]
    return code.upper() if len(code) == 3 and code.isalpha() else None


#: A statement line's canonical unit that names a currency: ``twd``,
#: ``twdPerShare`` (``canonical_unit`` in filings/refresh/rules/units.py).
_STATEMENT_CURRENCY = re.compile(r"^([a-z]{3})(?:PerShare)?$")


def statement_currency(unit: Optional[str]) -> Optional[str]:
    """The currency a statement line's unit names: ``twdPerShare`` is TWD;
    ``shares`` and units without a currency name none."""
    match = _STATEMENT_CURRENCY.match(unit or "")
    return match.group(1).upper() if match else None


@dataclass(frozen=True)
class ReportingCurrency:
    """The currency a company's statements report in: each fiscal year's,
    and the one most of its lines name over all years, for a year the
    statements do not reach (a quarter before the first XBRL filing)."""

    by_year: dict[int, str]
    overall: Optional[str]

    def of(self, fiscal_year: int) -> Optional[str]:
        return self.by_year.get(fiscal_year, self.overall)


def reporting_currency(
    lines: Sequence[tuple[int, Optional[str]]],
) -> ReportingCurrency:
    """The currency most of the statement lines name, per fiscal year and
    over all years, from ``(fiscal_year, unit)`` pairs; a tie goes to the
    code first in the alphabet. The KPI tables print a company's figures
    in it, whatever the catalog's unit says: TSMC's diluted EPS is in New
    Taiwan dollars under ``usd_per_share``."""
    per_year: dict[int, Counter[str]] = defaultdict(Counter)
    for fiscal_year, unit in lines:
        code = statement_currency(unit)
        if code is not None:
            per_year[fiscal_year][code] += 1

    def most(counts: Counter[str]) -> str:
        return sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]

    overall: Counter[str] = Counter()
    for counts in per_year.values():
        overall.update(counts)
    return ReportingCurrency(
        {year: most(counts) for year, counts in per_year.items()},
        most(overall) if overall else None,
    )
