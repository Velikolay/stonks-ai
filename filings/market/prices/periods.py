"""The fiscal quarters and years a company's prices are placed in
(docs/market-data.md, section 10).

A company's fiscal calendar (:mod:`filings.fiscal_periods`) gives each
fiscal quarter's end: the one its filing declared, else an estimate from
its year ends, before its first filing and after its latest, the same
ends the KPI tables give the quarters they place. A quarter covers the
days after the quarter before it ends, through its own end, and a year
its quarters. So every day the calendar spans is in exactly one quarter
and one year, whatever a 52/53-week year or a 12-12-12-16-week one (Costco)
makes of their lengths.

An earnings release reports the quarter that ended before it: the first
EDGAR 8-K or 6-K after the quarter's end whose tables print the quarter's
figures, by the rule the document ingest, the stock splits and the ratios
date releases by (:mod:`filings.core.releases`).
"""

from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Collection, Mapping, Optional, Sequence, TypeVar

from filings.core.releases import QuarterPrint, release_of
from filings.fiscal_periods import FiscalCalendar

from .sampling import months_before

#: ``fiscal_quarter`` of a whole fiscal year.
YEAR = 0
#: The longest a quarter is taken to run back from its end where the
#: quarter before it is missing: a 16- or 17-week fourth quarter fits.
_LONGEST_QUARTER_MONTHS = 4

T = TypeVar("T")


@dataclass(frozen=True)
class FiscalPeriod:
    """A fiscal quarter (1 to 4) or year (:data:`YEAR`), and its days."""

    fiscal_year: int
    fiscal_quarter: int
    start: date
    end: date


def fiscal_periods(calendar: FiscalCalendar) -> list[FiscalPeriod]:
    """Every quarter the calendar names, in order, then every year whose
    fourth quarter it names.

    A quarter whose end is not after the end of the quarter before it (two
    filings that declare overlapping periods) is left out, so the quarters
    never overlap. The first quarter runs back three months, and one after
    a gap at most four.
    """
    years = sorted(
        {
            period[0]
            for year_end in calendar.year_ends
            if (period := calendar.period_of(year_end)) is not None and period[1] == 4
        }
    )
    quarters: list[FiscalPeriod] = []
    last: Optional[date] = None
    for year in years:
        for quarter in (1, 2, 3, 4):
            end = calendar.period_end_of(year, quarter)
            if end is None or (last is not None and end <= last):
                continue
            if last is None:
                start = months_before(end, 3) + timedelta(days=1)
            else:
                earliest = months_before(end, _LONGEST_QUARTER_MONTHS)
                start = max(last, earliest) + timedelta(days=1)
            quarters.append(FiscalPeriod(year, quarter, start, end))
            last = end
    whole = []
    for year in years:
        own = [q for q in quarters if q.fiscal_year == year]
        if own and own[-1].fiscal_quarter == 4:
            whole.append(FiscalPeriod(year, YEAR, own[0].start, own[-1].end))
    return quarters + whole


def quarter_of(day: date, quarters: Sequence[FiscalPeriod]) -> Optional[FiscalPeriod]:
    """The quarter of ``quarters`` (in order, as :func:`fiscal_periods`
    gives them) that holds ``day``, if the calendar spans it."""
    i = bisect_left([q.end for q in quarters], day)
    if i < len(quarters) and quarters[i].start <= day:
        return quarters[i]
    return None


def releases(
    quarters: Sequence[FiscalPeriod],
    published: Mapping[date, T],
    prints: Optional[Mapping[date, Collection[QuarterPrint]]] = None,
) -> dict[tuple[int, int], tuple[date, T]]:
    """Each quarter's earnings release among ``published`` (a document per
    day), by the columns of a quarter each day's tables print (``prints``;
    none, the first document after the quarter's end): within
    :data:`~filings.core.releases.RELEASE_DAYS` after its end, and no later than the end of the
    quarter after it, since a document published after that reports the
    later quarter and a quarter whose release is missing does not take the
    next one's (NVIDIA's fourth quarter of fiscal 2003 and the first
    quarter release of May 8, 2003). The rule is
    :func:`filings.core.releases.release_of`'s."""
    days = sorted(published)
    found = {}
    for n, quarter in enumerate(quarters):
        day = release_of(
            quarter.end,
            quarter.fiscal_year,
            quarter.fiscal_quarter,
            days,
            prints or {},
            quarters[n + 1].end if n + 1 < len(quarters) else None,
        )
        if day is not None:
            found[(quarter.fiscal_year, quarter.fiscal_quarter)] = (day, published[day])
    return found
