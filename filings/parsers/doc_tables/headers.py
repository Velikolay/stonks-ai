"""Column headers: the period they print and the kind of column.

A header is read as printed and nothing is inferred from the company's
calendar: a span ("Three Months Ended", "16 Weeks"), a date ("September 30,
2026", with the year from another header row when it sits there), or a
fiscal label without a date ("Q3'25", "FY2026"). Matching that to a fiscal
period is the refresh's job.

The column kind is decided before the period: a "% change" or "vs" column
prints periods too, and must never be taken for one.
"""

from __future__ import annotations

import calendar
import re
from dataclasses import dataclass
from datetime import date
from typing import Optional

_MONTHS = {
    "jan": 1,
    "feb": 2,
    "mar": 3,
    "apr": 4,
    "may": 5,
    "jun": 6,
    "jul": 7,
    "aug": 8,
    "sep": 9,
    "oct": 10,
    "nov": 11,
    "dec": 12,
}
_MONTH = (
    r"(?P<month>jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|"
    r"july?|aug(?:ust)?|sept?(?:ember)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
)
_MONTH_DAY = re.compile(
    rf"\b{_MONTH}\.?\s+(?P<day>\d{{1,2}})(?:st|nd|rd|th)?\b,?\s*(?P<year>(?:19|20)\d\d)?",
    re.I,
)
_MONTH_YEAR = re.compile(rf"\b{_MONTH}\.?,?\s+(?P<year>(?:19|20)\d\d)\b", re.I)
_NUMERIC_DATE = re.compile(
    r"\b(?P<m>\d{1,2})/(?P<d>\d{1,2})/(?P<y>(?:19|20)?\d\d)\b"
    r"|\b(?P<iy>(?:19|20)\d\d)-(?P<im>\d\d)-(?P<id>\d\d)\b"
)
_YEAR = re.compile(r"(?<![\d$.,/])((?:19|20)\d\d)(?![\d,%])")
#: A second year after a date: "March 31, 2004 and 2003".
_AND_YEAR = re.compile(r"\s+and\s+((?:19|20)\d\d)\b", re.I)

_WORD_MONTHS = {"one": 1, "three": 3, "six": 6, "nine": 9, "twelve": 12}
_MONTHS_SPAN = re.compile(
    r"\b(?P<n>one|three|six|nine|twelve|1|3|6|9|12)[\s-]+months?\b", re.I
)
_WEEK_UNITS = {
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "nine": 9,
    "twelve": 12,
    "thirteen": 13,
    "fourteen": 14,
    "sixteen": 16,
    "seventeen": 17,
}
_WEEK_TENS = {"twenty": 20, "thirty": 30, "forty": 40, "fifty": 50}
_ONES = {
    "one": 1,
    "two": 2,
    "three": 3,
    "four": 4,
    "five": 5,
    "six": 6,
    "seven": 7,
    "eight": 8,
    "nine": 9,
}
#: "13 weeks", and the same spelled out: Walmart's releases head their
#: comparable sales tables "Thirteen Weeks Ended", "Twenty-Six Weeks Ended",
#: "Fifty-Two Weeks Ended".
_WEEKS_SPAN = re.compile(
    r"\b(?P<n>\d{1,2}|(?:(?:twenty|thirty|forty|fifty)(?:[\s-]+"
    r"(?:one|two|three|four|five|six|seven|eight|nine))?)"
    r"|four|five|six|seven|nine|twelve|thirteen|fourteen|sixteen|seventeen)"
    r"[\s-]+weeks?\b",
    re.I,
)


def _week_count(text: str) -> int:
    """The weeks a span names, from digits or words ("Twenty-Six" is 26)."""
    if text.isdigit():
        return int(text)
    words = re.split(r"[\s-]+", text.lower())
    if words[0] in _WEEK_TENS:
        return _WEEK_TENS[words[0]] + (_ONES[words[1]] if len(words) > 1 else 0)
    return _WEEK_UNITS[words[0]]


#: Weeks to months for 4-4-5 and 12-12-12-16 calendars (Costco, Walmart).
_WEEKS = {
    4: 1,
    5: 1,
    12: 3,
    13: 3,
    14: 3,
    16: 4,
    17: 4,
    24: 6,
    25: 6,
    26: 6,
    27: 6,
    36: 9,
    37: 9,
    39: 9,
    40: 9,
    52: 12,
    53: 12,
}


def months_of_weeks(weeks: int) -> Optional[int]:
    """The months a span of whole weeks stands for (24 weeks are a half
    year), or None for a count no calendar uses."""
    return _WEEKS.get(weeks)


_YEAR_SPAN = re.compile(
    r"\b(?:fiscal\s+)?years?\s+(?:ended|ending)\b|\bfull[\s-]+year\b|\bfiscal\s+year\b"
    r"|\btrailing\s+twelve\b|\bttm\b|\bltm\b|\bannual\b",
    re.I,
)
_HALF_SPAN = re.compile(
    r"\b(?:first|second)\s+half\b|\b[12]H\s*'?\d{2}\b|\bH[12]\b|\bhalf[\s-]+year\b",
    re.I,
)
_QUARTER_SPAN = re.compile(r"\bquarters?\b|\bqtr\b", re.I)
_AS_OF = re.compile(r"(?:^|\|)\s*(?:as\s+of|at|balance\s+at)\b", re.I)

_Q_FIRST = re.compile(
    r"\bQ(?P<q>[1-4])\s*(?:[-'’]|FY|F)?\s*(?:FY)?\s*['’]?(?P<y>\d{4}|\d{2})\b", re.I
)
_N_Q = re.compile(r"\b(?P<q>[1-4])Q\s*['’]?\s*(?:FY)?\s*(?P<y>\d{4}|\d{2})\b", re.I)
_FY_Q = re.compile(
    r"\b(?:FY|fiscal(?:\s+year)?)\s*['’]?(?P<y>\d{4}|\d{2})\s*[-,]?\s*Q(?P<q>[1-4])\b",
    re.I,
)
_ORDINAL = {"first": 1, "second": 2, "third": 3, "fourth": 4}
_WORD_Q = re.compile(
    r"\b(?P<w>first|second|third|fourth)\s+quarter(?:\s+of)?"
    r"(?:\s+(?:fiscal(?:\s+year)?|FY))?\s*['’]?(?P<y>\d{4}|\d{2})?\b",
    re.I,
)
_LONE_Q = re.compile(r"\bQ(?P<q>[1-4])\b|\b(?P<q2>[1-4])Q\b", re.I)
_FY = re.compile(
    r"\bFY\s*['’]?(?P<y>\d{4}|\d{2})\b|\bfiscal(?:\s+year)?\s+(?P<y2>(?:19|20)\d\d)\b"
    r"|\bfull[\s-]+year\s+(?P<y3>(?:19|20)\d\d)\b",
    re.I,
)

_YTD = re.compile(r"\bytd\b|\byear[\s-]+to[\s-]+date\b", re.I)
_CHANGE = re.compile(
    r"%\s*change|\bchange\b|\bchg\.?\b|\bgrowth\b|\by/y\b|\byoy\b|\bq/q\b|\bqoq\b"
    r"|\bvs\.?(?=\s|$)|\bversus\b|\bvariance\b|\bvar\.?(?=\s|$)|\bincrease\b"
    r"|\bdecrease\b|\bbps\b|\bbasis\s+points?\b|\bfavou?rable\b|\bunfavou?rable\b"
    r"|\bdelta\b|\bsequential\b|\bover\s+prior\b|(?:^|\|)\s*%\s*(?:\||$)"
    r"|\binc\.?\s*(?:/\s*)?\(\s*dec\b|\binc\.?\s*/\s*dec\b",
    re.I,
)
_OTHER = re.compile(
    r"constant\s+currency|\bcc\b|\bfxn?\b|\bf/x\b|currency\s+impact|foreign\s+exchange"
    r"|exchange\s+rates?|\badjust|\bguidance\b|\boutlook\b|\bforecast\b|\bprojected\b"
    r"|\bestimated?\b|\blow\b|\bhigh\b|\brange\b|\bmidpoint\b|\bpro\s*forma\b"
    r"|%\s+of\b|\bimpact\b|\bexcluding\b",
    re.I,
)


#: A header that names a forecast of its period.
_FORECAST = re.compile(r"\bforecast\b|\boutlook\b|\bguidance\b|\bprojected\b", re.I)


@dataclass(frozen=True)
class Period:
    """What a header prints about its period."""

    period_end: Optional[date] = None
    months: Optional[int] = None
    fiscal_label: Optional[str] = None

    @property
    def found(self) -> bool:
        return (
            self.period_end is not None
            or self.months is not None
            or self.fiscal_label is not None
        )


def _year(text: str) -> int:
    number = int(text)
    return 2000 + number if number < 100 else number


def _month_end(year: int, month: int) -> date:
    return date(year, month, calendar.monthrange(year, month)[1])


def _safe_date(year: int, month: int, day: int) -> Optional[date]:
    try:
        return date(year, month, day)
    except ValueError:
        return None


_QUARTER_COUNT = {"one": 1, "two": 2, "three": 3, "four": 4}
_QUARTERS_SPAN = re.compile(
    r"\b(?:(?P<n>one|two|three|four)\s+)?(?:fiscal\s+)?quarters?\s+(?:ended|ending)\b",
    re.I,
)


def months_of(header: str) -> Optional[int]:
    """The span a header prints: 3, 6, 9, 12; 0 for a balance "as of"."""
    match = _MONTHS_SPAN.search(header)
    if match:
        n = match.group("n").lower()
        return _WORD_MONTHS.get(n) or int(n)
    match = _WEEKS_SPAN.search(header)
    if match:
        return _WEEKS.get(_week_count(match.group("n")))
    if _YEAR_SPAN.search(header):
        return 12
    if _HALF_SPAN.search(header):
        return 6
    if _AS_OF.search(header):
        return 0
    match = _QUARTERS_SPAN.search(header)
    if match:
        # "Two Fiscal Quarters Ended" (Broadcom's half year) is six months.
        return 3 * _QUARTER_COUNT.get((match.group("n") or "one").lower(), 1)
    return None


def span_key(header: str) -> Optional[str]:
    """The span a header prints, exactly: "16 weeks" for "16 Weeks Ended" or
    "Sixteen Weeks", "3 months" for "Three Months Ended"; None for none.

    Weeks are kept as counted, not as months: a 26-week retail period is not
    the 24-week half year printed beside it."""
    match = _MONTHS_SPAN.search(header)
    if match:
        n = match.group("n").lower()
        return f"{_WORD_MONTHS.get(n) or int(n)} months"
    match = _WEEKS_SPAN.search(header)
    if match:
        return f"{_week_count(match.group('n'))} weeks"
    return None


def names_year(header: str) -> bool:
    """A header that prints a year, alone or in a date."""
    return bool(_YEAR.search(header))


#: A span printed alone, perhaps with "Ended": "12 Weeks", "Sixteen Weeks
#: Ended", "Three Months Ended".
_ENDED = re.compile(r"(?:\s+ended)?", re.I)


def is_span_alone(text: str) -> bool:
    """A label that is a span and nothing else ("12 Weeks", "52 Weeks")."""
    text = text.strip()
    for span in (_WEEKS_SPAN, _MONTHS_SPAN):
        match = span.match(text)
        if match and _ENDED.fullmatch(text, match.end()):
            return True
    return False


def period_end_of(header: str) -> Optional[date]:
    """The single date a header prints, the year possibly in another row.

    Two different dates ("August 30, 2026 August 31, 2025") are ambiguous and
    give None, unless they read as a range ("to", "through"), whose end wins.
    """
    found: list[date] = []
    years = [int(y) for y in _YEAR.findall(header)]
    for match in _MONTH_DAY.finditer(header):
        month = _MONTHS[match.group("month")[:3].lower()]
        day = int(match.group("day"))
        both = _AND_YEAR.match(header, match.end()) if match.group("year") else None
        if both:
            # "Periods ended March 31, 2004 and 2003" names the day of two
            # years: the column's own year, printed after it, says which
            # (McGraw-Hill's 2004 text releases).
            named = {int(match.group("year")), int(both.group(1))}
            own = set(int(y) for y in _YEAR.findall(header[both.end() :])) & named
            # Alone, the phrase dates its first year, as a title the
            # document's day is read from.
            year = own.pop() if len(own) == 1 else int(match.group("year"))
        elif match.group("year"):
            year = int(match.group("year"))
        else:
            distinct_years = sorted(set(years))
            if len(distinct_years) != 1:
                continue
            year = distinct_years[0]
        value = _safe_date(year, month, day)
        if value:
            found.append(value)
    if not found:
        for match in _NUMERIC_DATE.finditer(header):
            if match.group("iy"):
                value = _safe_date(
                    int(match.group("iy")),
                    int(match.group("im")),
                    int(match.group("id")),
                )
            else:
                value = _safe_date(
                    _year(match.group("y")),
                    int(match.group("m")),
                    int(match.group("d")),
                )
            if value:
                found.append(value)
    if not found:
        for match in _MONTH_YEAR.finditer(header):
            month = _MONTHS[match.group("month")[:3].lower()]
            found.append(_month_end(int(match.group("year")), month))
    distinct = sorted(set(found))
    if len(distinct) == 1:
        return distinct[0]
    if len(distinct) == 2 and re.search(r"\b(?:to|through|thru)\b|\s[-–]\s", header):
        return found[-1]
    return None


def fiscal_label_of(header: str, months: Optional[int]) -> Optional[str]:
    """A quarter or fiscal year the header names without a date."""
    labels: set[str] = set()
    for pattern in (_Q_FIRST, _N_Q, _FY_Q):
        for match in pattern.finditer(header):
            labels.add(f"Q{match.group('q')} {_year(match.group('y'))}")
    for match in _WORD_Q.finditer(header):
        year = match.group("y")
        if year:
            labels.add(f"Q{_ORDINAL[match.group('w').lower()]} {_year(year)}")
    if not labels:
        lone = [m.group("q") or m.group("q2") for m in _LONE_Q.finditer(header)]
        words = [_ORDINAL[m.group("w").lower()] for m in _WORD_Q.finditer(header)]
        quarters = {int(q) for q in lone} | set(words)
        years = _years_named(header)
        if len(quarters) == 1 and len(years) == 1:
            labels.add(f"Q{quarters.pop()} {years.pop()}")
    if not labels:
        fiscal = set()
        for match in _FY.finditer(header):
            fiscal.add(
                _year(match.group("y") or match.group("y2") or match.group("y3"))
            )
        if not fiscal and months in (None, 12) and not _YTD.search(header):
            fiscal = {int(y) for y in _bare_years(header)}
        if len(fiscal) == 1 and months in (None, 12):
            labels.add(f"FY {fiscal.pop()}")
    return labels.pop() if len(labels) == 1 else None


def _years_named(header: str) -> set[int]:
    years = {
        _year(m.group("y") or m.group("y2") or m.group("y3"))
        for m in _FY.finditer(header)
    }
    years |= {int(y) for y in _YEAR.findall(header)}
    return years


def _bare_years(header: str) -> list[str]:
    """Years printed as a whole header segment ("2025", "Fiscal 2025")."""
    out = []
    for segment in header.split("|"):
        segment = segment.strip().rstrip("*").strip()
        match = re.fullmatch(
            r"(?:fiscal\s+|year\s+)?((?:19|20)\d\d)(?:\s*\(\w+\))?", segment, re.I
        )
        if match:
            out.append(match.group(1))
    return out


def read_period(header: str) -> Period:
    """Period end, span and fiscal label a column header prints."""
    months = months_of(header)
    end = period_end_of(header)
    label = None if end else fiscal_label_of(header, months)
    if label and label.startswith("Q") and months is None:
        months = 3
    if label and label.startswith("FY") and months is None and _FY.search(header):
        months = 12
    return Period(period_end=end, months=months, fiscal_label=label)


_YEAR_OVER_YEAR = re.compile(r"\byoy\b|\by/y\b|\byear[\s-]+over[\s-]+year\b", re.I)
_FROM_TO = re.compile(r"\bfrom\s+(?P<a>.+?)\s+to\s+(?P<b>.+?)\s*(?:\(|\||$)", re.I)
#: A dated span compared with the same span a year before: "3 Months Ended
#: September 30, 2014 vs. 2013", "Twelve Months Ended June 30, 2022 vs 2021".
_SPAN_VS_YEAR = re.compile(
    r"(?:^|\|)(?P<a>[^|]*\b(?P<end>(?:19|20)\d\d))\s+(?:vs\.?|versus)\s+"
    r"(?P<prior>(?:19|20)\d\d)(?!\d)",
    re.I,
)


def yoy_period(header: str) -> Optional[Period]:
    """The period a year-over-year change column ends on, or None.

    "Change from Q4 2014 to Q4 2015 (YoY)" is the change over the year to Q4
    2015. The two ends must be the same quarter a year apart, or dates a
    year apart, so a sequential change never passes for one. A span and its
    date set against the year before ("3 Months Ended September 30, 2014 vs.
    2013") is the change over the year to that span; a bare year against
    another ("2014 vs. 2013") names no span and is left alone.
    """
    vs = _SPAN_VS_YEAR.search(header)
    if vs and int(vs.group("end")) - int(vs.group("prior")) == 1:
        period = read_period(vs.group("a"))
        if period.period_end is not None and period.months is not None:
            return period
    if not _YEAR_OVER_YEAR.search(header):
        return None
    match = _FROM_TO.search(header)
    if not match:
        return None
    start, end = read_period(match.group("a")), read_period(match.group("b"))
    if start.fiscal_label and end.fiscal_label:
        a, b = start.fiscal_label.split(), end.fiscal_label.split()
        if a[0] == b[0] and int(b[1]) - int(a[1]) == 1:
            return end
        return None
    if start.period_end and end.period_end:
        days = (end.period_end - start.period_end).days
        return end if 360 <= days <= 371 else None
    return None


def column_kind(header: str, period: Period) -> str:
    """``yoy``, ``change``, ``forecast``, ``other`` or ``period``; ``other``
    whenever unsure.

    ``yoy`` is a change over the year to the period ``yoy_period`` reads;
    its cells carry that period. ``forecast`` is one period's forecast
    ("Q4'21 Forecast", "Q1 FY2023 Outlook"); a range's low or high column
    is ``other``.
    """
    if not header.strip():
        return "other"
    if _CHANGE.search(header):
        return "yoy" if yoy_period(header) else "change"
    if (
        period.found
        and _FORECAST.search(header)
        and not _OTHER.search(_FORECAST.sub(" ", header))
    ):
        return "forecast"
    if _OTHER.search(header):
        return "other"
    if period.found:
        return "period"
    return "other"


def has_period_words(text: str) -> bool:
    """A header segment that names a period (used to spot header rows)."""
    return bool(
        _MONTHS_SPAN.search(text)
        or _WEEKS_SPAN.search(text)
        or _YEAR_SPAN.search(text)
        or _MONTH_DAY.search(text)
        or _MONTH_YEAR.search(text)
        or _NUMERIC_DATE.search(text)
        or _Q_FIRST.search(text)
        or _N_Q.search(text)
        or _FY.search(text)
        or _AS_OF.search(text)
        or re.search(r"\bquarter\b", text, re.I)
        or _bare_years(text)
    )
