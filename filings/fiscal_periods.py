"""Each filing's fiscal year and quarter, checked against the company's year ends.

A filing's cover declares its fiscal year and quarter, and the cover is
sometimes wrong. Netflix's FY2012 10-K still declares 2011, NVIDIA's first
two 10-Qs of fiscal 2021 declare 2020, and a Broadcom 10-Q for its second
quarter declares Q1. A filing that claims another filing's period hides one
of the two from every fiscal-year lookup.

The company's annual reports give its fiscal year ends, so a filing's
quarter follows from how far its period end sits before the next year end.
The year follows from that year end and the company's naming convention:
most companies name a fiscal year for the calendar year it ends in, while
some retailers name it for the year it starts in. The convention is the
offset most of the company's covers use, so one wrong cover cannot change
it. A filing is corrected only when its period is unambiguous and its cover
disagrees.
"""

from __future__ import annotations

from calendar import monthrange
from collections import Counter
from dataclasses import dataclass, replace
from datetime import date, timedelta
from typing import Any, Iterable, Optional, Sequence

#: The forms that report a fiscal period, amendments included.
PERIODIC_FORMS = ("10-K", "10-K/A", "10-Q", "10-Q/A", "20-F", "20-F/A")
ANNUAL_FORMS = frozenset({"10-K", "10-K/A", "20-F", "20-F/A"})

#: A quarter is a quarter of a year, in days.
QUARTER_DAYS = 365.25 / 4
#: How far a quarter end may sit from a whole number of quarters before the
#: year end. A 52/53-week year moves its quarters by days, and a 12-12-12-16
#: week year (Costco) moves its third quarter by three weeks.
QUARTER_TOLERANCE_DAYS = 30
#: A fiscal year ending this early in January is named for the year before
#: (a 52/53-week year ending on the Saturday nearest December 31).
EARLY_JANUARY_DAYS = 7
#: Year ends are extrapolated this many years past the first and last report.
EXTRAPOLATED_YEARS = 2

#: How far before a company's first annual report its fiscal calendar is
#: extended for untagged documents, at least: EDGAR carries releases from
#: about 2001, so the calendar also reaches back to the year ending in
#: ``HISTORY_FROM``, whose figures they print as comparatives. A foreign
#: filer's first XBRL annual report can be a decade after its first release
#: (TSMC's 20-F for 2015, its 6-Ks from January 2003).
HISTORY_YEARS = 12
HISTORY_FROM = 2000

#: Fiscal year and quarter.
Period = tuple[int, int]


@dataclass(frozen=True)
class FilingPeriod:
    """What a filing declares about its period."""

    id: int
    form_type: str
    period_end: date
    fiscal_year: int
    fiscal_quarter: int


def _shift_years(day: date, years: int) -> date:
    try:
        return day.replace(year=day.year + years)
    except ValueError:  # 29 February
        return day.replace(year=day.year + years, day=28)


def _year_end_candidates(year_ends: list[date]) -> list[date]:
    """The reported year ends, and each one a year or two either side.

    The neighbours stand in for a year whose annual report is missing, and
    for the years before the first report and after the latest one.
    """
    candidates = set(year_ends)
    for end in year_ends:
        for years in range(1, EXTRAPOLATED_YEARS + 1):
            candidates.add(_shift_years(end, years))
            candidates.add(_shift_years(end, -years))
    return sorted(candidates)


def _named_year(year_end: date) -> int:
    """The calendar year a fiscal year ending on ``year_end`` is counted in."""
    return (year_end - timedelta(days=EARLY_JANUARY_DAYS)).year


def _position(
    filing: FilingPeriod, candidates: list[date]
) -> Optional[tuple[date, int]]:
    """The fiscal year end the filing's period falls in, and its quarter."""
    if filing.form_type in ANNUAL_FORMS:
        return filing.period_end, 4
    later = [end for end in candidates if end > filing.period_end]
    if not later:
        return None
    year_end = later[0]
    days = (year_end - filing.period_end).days
    quarters_left = round(days / QUARTER_DAYS)
    quarter = 4 - quarters_left
    if not 1 <= quarter <= 3:
        return None
    if abs(days - quarters_left * QUARTER_DAYS) > QUARTER_TOLERANCE_DAYS:
        return None
    return year_end, quarter


def _positions(
    filings: list[FilingPeriod], candidates: list[date]
) -> dict[int, tuple[date, int]]:
    """Filing id to its year end and quarter, for every filing that has one."""
    return {
        f.id: position
        for f in filings
        if (position := _position(f, candidates)) is not None
    }


def _naming_offset(
    filings: list[FilingPeriod], positions: dict[int, tuple[date, int]]
) -> Optional[int]:
    """The offset most covers use between a fiscal year and the year it ends in.

    None when no filing has a position, or the convention is neither naming a
    year for the year it ends in (0) nor the year it starts in (-1).
    """
    offsets = Counter(
        f.fiscal_year - _named_year(positions[f.id][0])
        for f in filings
        if f.id in positions
    )
    if not offsets:
        return None
    # The most common offset; a tie goes to naming the year it ends in.
    offset = max(offsets, key=lambda o: (offsets[o], o == 0, o))
    return offset if offset in (0, -1) else None


@dataclass(frozen=True)
class FiscalCalendar:
    """A company's fiscal year ends and naming convention, from its filings.

    Untagged documents (earnings releases, IR workbooks) print a period as a
    date and a span, or as a fiscal label such as "Q3 2025". The calendar
    places either in the company's fiscal year and quarter, and gives the
    period end a fiscal quarter closes on.
    """

    year_ends: tuple[date, ...]
    offset: int
    #: (fiscal year, quarter) -> period end, from the company's own filings.
    known_ends: tuple[tuple[Period, date], ...] = ()
    #: Quarter -> weeks its end falls after the year end before, for a
    #: 52/53-week filer: Costco's 12, 24 and 36 (``quarter_weeks``).
    weeks_after_year_end: tuple[tuple[int, int], ...] = ()

    @classmethod
    def of(cls, filings: Iterable[FilingPeriod]) -> Optional["FiscalCalendar"]:
        """The calendar of a company's 10-K, 10-Q and 20-F filings, if it has one.

        Pass filings whose fiscal year and quarter are already corrected
        (the ``filings`` table after ingest), so the known period ends are
        right even where a cover was not.
        """
        filings = list(filings)
        year_ends = sorted(
            {f.period_end for f in filings if f.form_type in ANNUAL_FORMS}
        )
        if not year_ends:
            return None
        candidates = _year_end_candidates(year_ends)
        offset = _naming_offset(filings, _positions(filings, candidates))
        if offset is None:
            return None
        # Releases reach back years before the first XBRL filing; the year
        # ends before it are the earliest one shifted by whole years.
        back = max(HISTORY_YEARS, year_ends[0].year - HISTORY_FROM)
        earlier = {_shift_years(year_ends[0], -years) for years in range(1, back + 1)}
        candidates = sorted(earlier | set(candidates))
        known: dict[Period, date] = {}
        for f in sorted(filings, key=lambda f: (f.period_end, f.id)):
            quarter = 4 if f.form_type in ANNUAL_FORMS else f.fiscal_quarter
            known.setdefault((f.fiscal_year, quarter), f.period_end)
        return cls(
            tuple(candidates),
            offset,
            tuple(sorted(known.items())),
            quarter_weeks(year_ends, known),
        )

    def extended(self, years: int) -> "FiscalCalendar":
        """The calendar with ``years`` more year ends after its last one,
        each the last shifted by whole years.

        A forecast names fiscal years up to five ahead of the latest annual
        report, past the :data:`EXTRAPOLATED_YEARS` the calendar reaches on
        its own. A 52/53-week year end drifts a day a year from its true
        date, well within the tolerance a period end is placed by.
        """
        last = self.year_ends[-1]
        more = tuple(_shift_years(last, n) for n in range(1, years + 1))
        return replace(self, year_ends=self.year_ends + more)

    def filed_period_of(self, period_end: date) -> Optional[Period]:
        """The fiscal period a filing of the company closed on ``period_end``.

        Only the period ends its own 10-Ks, 10-Qs and 20-Fs declared, within
        a week: no estimate from the year ends.
        """
        for (year, quarter), end in self.known_ends:
            if abs((end - period_end).days) <= 7:
                return year, quarter
        return None

    def period_of(self, period_end: date) -> Optional[Period]:
        """The fiscal year and quarter a period ending on ``period_end`` closes.

        A period end within the tolerance of a year end closes the fourth
        quarter; otherwise it must sit a whole number of quarters before the
        next year end, as a 10-Q's would.
        """
        if (filed := self.filed_period_of(period_end)) is not None:
            return filed
        later = [end for end in self.year_ends if end >= period_end - timedelta(7)]
        if not later:
            return None
        year_end = later[0]
        days = (year_end - period_end).days
        quarters_left = max(0, round(days / QUARTER_DAYS))
        quarter = 4 - quarters_left
        if not 1 <= quarter <= 4:
            return None
        if abs(days - quarters_left * QUARTER_DAYS) > QUARTER_TOLERANCE_DAYS:
            return None
        return _named_year(year_end) + self.offset, quarter

    def period_end_of(self, fiscal_year: int, quarter: int) -> Optional[date]:
        """The period end of a fiscal quarter, from a filing or the year end.

        A quarter no filing covers (before the first 10-Q) is estimated as
        whole quarters before its year end; a 52/53-week filer's estimate can
        be a few days off, which only the displayed date shows.
        """
        for (year, q), end in self.known_ends:
            if (year, q) == (fiscal_year, quarter):
                return end
        weeks = dict(self.weeks_after_year_end)
        for i, year_end in enumerate(self.year_ends):
            if _named_year(year_end) + self.offset == fiscal_year:
                before = self.year_ends[i - 1] if i > 0 else None
                if (
                    quarter == 3
                    and quarter in weeks
                    and not _weeks_apart(before, year_end)
                ):
                    # Nearer the year end it closes: the weeks a 52-week
                    # year leaves after it (Costco's 16). A year end shifted
                    # back from the first one sits whole years, not weeks,
                    # after the one before it.
                    return year_end - timedelta(weeks=52 - weeks[quarter])
                if quarter in weeks and before is not None:
                    # A 53-week year's fourth quarter takes the extra week:
                    # Costco's third quarter of fiscal 2006 ended 36 weeks
                    # after August 28, 2005, on May 7, 17 weeks before its
                    # September 3 year end.
                    return before + timedelta(weeks=weeks[quarter])
                return _months_before(year_end, 3 * (4 - quarter))
        return None


def quarter_weeks(
    year_ends: Sequence[date], known: dict[Period, date]
) -> tuple[tuple[int, int], ...]:
    """The weeks each of a 52/53-week filer's first three quarters ends
    after the year end before, as its own 10-Qs show; empty for a filer on
    calendar months.

    Before its first 10-Q a quarter's end is estimated, and months before
    the year end miss a 12/12/12/16-week retailer's by weeks: Costco's third
    quarter of fiscal 2003 ended on May 11, which three months before its
    August 31 year end put on May 31, after the release of May 28, so its
    results read as not yet ended (issue 565). Every 10-Q's period end must
    be whole weeks after the year end before it, and the count of weeks
    the one most of them give.
    """
    ends = sorted(year_ends)
    found: dict[int, Counter[int]] = {}
    for (_, quarter), end in known.items():
        if quarter == 4:
            continue
        before = [e for e in ends if e < end]
        if not before:
            continue
        days = (end - before[-1]).days
        if days % 7:
            return ()
        found.setdefault(quarter, Counter())[days // 7] += 1
    if set(found) != {1, 2, 3}:
        return ()
    return tuple((q, found[q].most_common(1)[0][0]) for q in (1, 2, 3))


def _weeks_apart(before: Optional[date], year_end: date) -> bool:
    """Two year ends a whole number of weeks apart: a 52/53-week filer's,
    as its annual reports give them."""
    return before is not None and (year_end - before).days % 7 == 0


def _months_before(day: date, months: int) -> date:
    """The same day ``months`` earlier, clipped to the month's length.

    A month's last day maps to the earlier month's last day: Microsoft's year
    ends on June 30, so its second quarter ends on December 31, not the 30th.
    """
    index = day.year * 12 + day.month - 1 - months
    year, month = divmod(index, 12)
    month += 1
    last = monthrange(year, month)[1]
    if day.day == monthrange(day.year, day.month)[1]:
        return date(year, month, last)
    return date(year, month, min(day.day, last))


def corrected_periods(filings: Iterable[FilingPeriod]) -> dict[int, Period]:
    """Filing id to the fiscal year and quarter it should carry.

    Only filings whose stored period differs are returned. A company with no
    annual report, or whose covers follow no convention, gets no corrections.
    """
    filings = list(filings)
    year_ends = sorted({f.period_end for f in filings if f.form_type in ANNUAL_FORMS})
    if not year_ends:
        return {}
    positions = _positions(filings, _year_end_candidates(year_ends))
    offset = _naming_offset(filings, positions)
    if offset is None:
        return {}

    changes: dict[int, Period] = {}
    for f in filings:
        if f.id not in positions:
            continue
        year_end, quarter = positions[f.id]
        period = (_named_year(year_end) + offset, quarter)
        if period != (f.fiscal_year, f.fiscal_quarter):
            changes[f.id] = period
    return changes


#: The filings a company's calendar is built from: its periodic reports,
#: shell filings left out (a SPAC's reports are another company's periods).
#: ``$1`` is the company id and ``$2`` the forms, asyncpg's placeholders.
CALENDAR_FILINGS_SQL = (
    "SELECT id, form_type, fiscal_period_end, fiscal_year, fiscal_quarter "
    "FROM core.filings WHERE company_id = $1 AND NOT is_shell "
    "AND form_type = ANY($2::text[])"
)


async def calendar_from_db(conn: Any, company_id: int) -> Optional[FiscalCalendar]:
    """The company's calendar from ``core.filings`` over an asyncpg connection."""
    rows = await conn.fetch(CALENDAR_FILINGS_SQL, company_id, list(PERIODIC_FORMS))
    return FiscalCalendar.of(FilingPeriod(*r.values()) for r in rows)
