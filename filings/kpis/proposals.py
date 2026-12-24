"""A document's model proposals, each checked against the document.

The model reads the prose of a document and proposes facts; code then
decides which survive. Every check here is deterministic and errs toward
dropping: a dropped fact that was right is found again by a diagnostic or a
reviewer, while a kept fact that was wrong becomes a number on a chart.

The checks, in order:

1. **Grounding** (:mod:`filings.kpis.grounding`): the quote is a sentence of
   the document, not a table's row lifted as one, and prints the number.
2. **The quote names the KPI.** A KPI's ``quote_pattern`` is the words a
   document uses for it; a quote that matches none of them is about
   something else ("150 million YouTube Music and Premium subscribers" is
   not "paid subscriptions").
3. **The period is possible.** A result's period had ended when the
   document came out, and guidance is for a period that had not.
4. **The sentence allows it** (:mod:`filings.kpis.clauses`): the number is
   not a part of the KPI, a trailing or run-rate figure, an earlier issue
   of a forecast, a long-term target, a change in points, or a figure on
   the other GAAP basis. Whether it is a forecast is left to the model and
   the verifier.
5. **The amount fits the series.** A six-month rate is no figure of a
   KPI whose year is quarterly, as the half-year stage decides it; a result
   is within a factor of five of some value its KPI holds within two years,
   when it holds any; and reported revenue growth is within a point of what
   the revenue series (anchored to the statements) implies: a segment's
   growth stated without naming it fails that.

What every check keeps is then put to the model once more, one number at a
time (:mod:`filings.kpis.verify`): what the number is, read with the text and
heading before its sentence. That is the one judgement here that is not
deterministic, and it can only drop. Last, a figure printed beside a finer
print of the same fact ("51%" beside "51.4%") is dropped as its rounding.
"""

from __future__ import annotations

import os
import re
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Callable, Collection, Iterable, Mapping, Optional, Sequence, cast

from filings.fiscal_periods import FiscalCalendar

from . import clauses, llm
from . import names as naming
from . import verify as verifier
from .grounding import grounded, number_in_quote, number_spans, value_in_units

#: A document reports on a quarter that ended at most this long before it.
REPORTED_WITHIN_DAYS = 120
#: An amount this many times above or below every value its series holds
#: within two years is another measure or a misread scale.
PLAUSIBLE_FACTOR = 5
PLAUSIBLE_QUARTERS = 8

#: A KPI's known values by quarter order (fiscal year x 4 + quarter - 1):
#: what tables print and what review has accepted.
Series = dict[str, list[tuple[int, Decimal]]]

#: Units whose figures are printed in the unit itself, never at a scale:
#: per-share amounts, and energy and power (the G of "GWh" is no billions).
UNIT_SCALED = frozenset({"usd_per_share", "gwh", "mw"})

#: The forms of an annual report, whose MD&A reports on the year.
ANNUAL_FORMS = frozenset(
    {"10-K", "10-K405", "10-KT", "10-K/A", "20-F", "20-F/A", "40-F"}
)


def annual_report(form_type: Optional[str], document_type: Optional[str]) -> bool:
    """Whether a document is an annual report's MD&A: a 10-K's, a 20-F's."""
    return document_type == "mdna" and (form_type or "").upper() in ANNUAL_FORMS


def on_year(proposal: llm.Proposal) -> llm.Proposal:
    """An annual report's result the model filed as the fourth quarter, on
    the year, where the sentence names no quarter.

    A 10-K reports on the year: "LinkedIn revenue increased 28%, with record
    levels of engagement highlighted by LinkedIn sessions growth of 27%" in
    Microsoft's fiscal 2019 10-K is the year's growth, not the fourth
    quarter's. "Revenue for the fourth quarter was ..." stays the quarter's.
    """
    if (
        proposal.kind != "actual"
        or proposal.fiscal_quarter != 4
        or proposal.months
        or clauses.names_quarter(proposal.quote)
    ):
        return proposal
    return replace(proposal, fiscal_quarter=None)


#: Why a result a table already prints is dropped.
TABLE_PRINTS = "a table prints this result"


def _open_year(proposal: llm.Proposal, years: Collection[tuple[str, int]]) -> bool:
    """Whether the proposal is a year :func:`open_years` leaves to prose."""
    return (
        proposal.fiscal_quarter is None
        and not proposal.fiscal_half
        and not proposal.months
        and (proposal.kpi, proposal.fiscal_year) in years
    )


#: How :func:`filings.kpis.clauses.part_of_kpi` opens its reasons.
PART = "a part of the KPI"


def printed_by_table(
    proposal: llm.Proposal,
    printed: Collection[tuple[str, int, Optional[int]]],
    forecast: Collection[tuple[str, int, Optional[int]]] = frozenset(),
    stock: bool = False,
) -> bool:
    """Whether a table prints this figure, so the prose repeat adds nothing.

    ``printed`` holds the results tables print, ``forecast`` the guidance
    the document's own forecast columns print. Both key a year as quarter
    None. A half year has no key of its own there, so a half is never taken
    for the year a table prints. A year to date is printed where its quarter
    is: the quarter it would give is known. A ``stock`` KPI's Q4 and year are
    one key.
    """
    if proposal.fiscal_half:
        return False
    keys = same_slots(
        (proposal.kpi, proposal.fiscal_year, proposal.fiscal_quarter), stock
    )
    found = printed if proposal.kind == "actual" else forecast
    return any(key in found for key in keys)


def same_slots(
    key: tuple[str, int, Optional[int]], stock: bool
) -> tuple[tuple[str, int, Optional[int]], ...]:
    """A (KPI, year, quarter or None) key and the keys that stand for it.

    A stock's fourth quarter and its year are one balance, at year end: a
    table that prints memberships for Q4 prints the year's too.
    """
    kpi, year, quarter = key
    if stock and quarter in (4, None):
        return ((kpi, year, 4), (kpi, year, None))
    return (key,)


@dataclass(frozen=True)
class Candidate:
    """A proposal with its amounts in units and, if dropped, the reason."""

    proposal: llm.Proposal
    value: Optional[Decimal]
    low: Optional[Decimal]
    high: Optional[Decimal]
    dropped: Optional[str]


def reported_period(
    calendar: Optional[FiscalCalendar], published: date
) -> Optional[tuple[int, int, date]]:
    """The fiscal quarter a document published on ``published`` reports on.

    The latest quarter of the company's calendar that had ended, at most
    120 days earlier. None when the calendar does not reach that far.
    """
    if calendar is None:
        return None
    best: Optional[tuple[int, int, date]] = None
    for year in range(published.year - 1, published.year + 3):
        for quarter in (1, 2, 3, 4):
            end = calendar.period_end_of(year, quarter)
            if end is None or end > published:
                continue
            if published - end > timedelta(days=REPORTED_WITHIN_DAYS):
                continue
            if best is None or end > best[2]:
                best = (year, quarter, end)
    return best


def covered_kpis(
    calendar: Optional[FiscalCalendar],
    published: date,
    table_results: Collection[tuple[str, int, int]],
) -> frozenset[str]:
    """The KPIs whose result a table prints for the quarter the document
    published on ``published`` reports on."""
    reported = reported_period(calendar, published)
    if reported is None:
        return frozenset()
    return frozenset(
        kpi for kpi, year, quarter in table_results if (year, quarter) == reported[:2]
    )


def open_years(
    calendar: Optional[FiscalCalendar],
    published: date,
    covered: Collection[str],
    printed: Collection[tuple[str, int, Optional[int]]],
    specs: Sequence[llm.KpiSpec],
) -> frozenset[tuple[str, int]]:
    """(KPI, fiscal year) for the years a fourth quarter's document states
    in prose where its tables print the quarter only.

    A table that prints the KPI's fourth quarter shows the model nothing
    but the KPI's forward-looking sentences, and TSMC's fourth-quarter
    releases state the year's EPS and margins in prose alone (`wmt 2.1`).
    A balance's fourth quarter is its year, so a stock has none.
    """
    reported = reported_period(calendar, published)
    if reported is None or reported[1] != 4:
        return frozenset()
    year = reported[0]
    stocks = {spec.kpi for spec in specs if spec.aggregation == "stock"}
    return frozenset(
        (kpi, year)
        for kpi in covered
        if kpi not in stocks and (kpi, year, None) not in printed
    )


def _closing_quarter(proposal: llm.Proposal) -> int:
    """The quarter the proposal's period ends with: a half's second, a year's Q4."""
    if proposal.fiscal_quarter:
        return proposal.fiscal_quarter
    return 2 * proposal.fiscal_half if proposal.fiscal_half else 4


def period_end(
    calendar: Optional[FiscalCalendar], proposal: llm.Proposal
) -> Optional[date]:
    """The day a proposal's period ends, when the calendar knows it."""
    if calendar is None:
        return None
    return calendar.period_end_of(proposal.fiscal_year, _closing_quarter(proposal))


def period_problem(
    calendar: Optional[FiscalCalendar], proposal: llm.Proposal, published: date
) -> Optional[str]:
    """Why the proposal's period cannot be right, or None."""
    end = period_end(calendar, proposal)
    if end is None:
        return None
    if proposal.kind == "actual" and end > published:
        return f"a result for a period ending {end}, after publication"
    if proposal.kind == "guidance" and end <= published:
        return f"guidance for a period that ended {end}, before publication"
    return None


#: "for the three months ended September 30, 2015": a quarter the sentence
#: names by its last day.
_QUARTER_ENDED = re.compile(
    r"\b(?:three[ -]months?|quarter|fiscal quarter)\s+end(?:ed|ing),?\s+"
    r"(?P<date>(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)[a-z]*\.?"
    r"\s+\d{1,2},?\s+\d{4})",
    re.I,
)


#: A list's lead-in that dates every figure under it: "Visa Inc.'s
#: operational performance highlights for the fiscal fourth quarter, as
#: measured by business activity through June 30, 2009, include:".
_MEASURED_THROUGH = re.compile(
    r"\bas measured by\s+(?:business activity\s+)?(?:through\s+)?"
    r"(?P<date>(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)[a-z]*\.?"
    r"\s+\d{1,2},?\s+\d{4})",
    re.I,
)
#: Words between a dated clause and the figure that name another period.
_ANOTHER_PERIOD = re.compile(
    r"\bQ[1-4]\b|\b(?:19|20)\d\d\b|"
    r"\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)[a-z]*\.?\s+\d{1,2}\b"
)


def _parse_day(text: str) -> Optional[date]:
    cleaned = re.sub(r"\s+", " ", text.replace(",", "").replace(".", "")).strip()
    cleaned = cleaned.replace("Sept ", "Sep ")
    for fmt in ("%B %d %Y", "%b %d %Y"):
        try:
            return datetime.strptime(cleaned, fmt).date()
        except ValueError:
            continue
    return None


def dated_elsewhere(
    calendar: Optional[FiscalCalendar],
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    lead: str = "",
) -> Optional[str]:
    """Why a quarter's result is another quarter's, or None.

    "Payments volume growth ... for the three months ended September 30,
    2015, on which fiscal first quarter service revenue is recognized, was
    12%": the sentence dates its figure to the quarter ended that day, Visa's
    fiscal 2015 Q4, not the quarter the release reports on. Read only when
    the sentence names one such day, before the figure, with no words
    between them that name another period ("was 11% over the prior year at
    $1.3 trillion" keeps the day's). A bullet whose sentence names no day
    takes the one its list's ``lead`` states ("as measured by business
    activity through June 30, 2009, include:").
    """
    if calendar is None or proposal.kind != "actual" or not proposal.fiscal_quarter:
        return None
    found = list(_QUARTER_ENDED.finditer(proposal.quote))
    days = {m.group("date") for m in found}
    if not days and lead and not _ANOTHER_PERIOD.search(proposal.quote):
        # A sentence that prints a date of its own ("for the three months
        # ending September 30, 2009", "for the 12 months ended") is not
        # dated by its list's lead-in.
        dated = list(_MEASURED_THROUGH.finditer(lead)) or list(
            _QUARTER_ENDED.finditer(lead)
        )
        if len({m.group("date") for m in dated}) != 1:
            return None
        day = _parse_day(dated[-1].group("date"))
    else:
        if len(days) != 1:
            return None
        match = found[-1]
        at = clauses.number_at(proposal, spec)
        if at is None or at < match.end():
            return None
        between = proposal.quote[match.end() : at]
        if _ANOTHER_PERIOD.search(between):
            return None
        day = _parse_day(match.group("date"))
    placed = calendar.period_of(day) if day else None
    if placed is None or tuple(placed) == (
        proposal.fiscal_year,
        proposal.fiscal_quarter,
    ):
        return None
    year, quarter = placed
    return f"dated to the quarter ended {day}: fiscal {year} Q{quarter}"


_DAY = (
    r"(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)[a-z]*\.?"
    r"\s+\d{1,2},?\s+\d{4}"
)
#: Two days a "respectively" pair gives two figures: "were $3.65 billion and
#: $3.36 billion at May 11, 2008 and September 2, 2007, respectively".
_DAYS_RESPECTIVELY = re.compile(
    rf"\b(?:at|as of|on)\s+(?P<first>{_DAY}),?\s+and\s+(?P<second>{_DAY}),?"
    r"\s+respectively\b",
    re.I,
)


def dated_by_pair(
    calendar: Optional[FiscalCalendar], proposal: llm.Proposal, spec: llm.KpiSpec
) -> Optional[str]:
    """Why a quarter's figure is the other day's of a "respectively" pair of
    days, or None.

    Costco's 10-Qs print the quarter's balance beside the last year end's:
    "... balances, which were $3.65 billion and $3.36 billion at May 11, 2008
    and September 2, 2007, respectively", and the year end's $3.36 billion
    had been filed as the third quarter (backlog 4.7, global re-ask). The
    two figures are the last two before the days.
    """
    if calendar is None or proposal.kind != "actual" or not proposal.fiscal_quarter:
        return None
    pair = _DAYS_RESPECTIVELY.search(proposal.quote)
    if pair is None:
        return None
    at = clauses.number_at(proposal, spec)
    if at is None or at > pair.start():
        return None
    figures = [start for start, _, _, _ in number_spans(proposal.quote[: pair.start()])]
    if len(figures) < 2 or at not in figures[-2:]:
        return None
    day = _parse_day(pair.group("first" if at == figures[-2] else "second"))
    placed = calendar.period_of(day) if day else None
    if placed is None or tuple(placed) == (
        proposal.fiscal_year,
        proposal.fiscal_quarter,
    ):
        return None
    year, quarter = placed
    return f"the figure of {day}: fiscal {year} Q{quarter}"


#: A calendar year named as such: "for calendar year 2026", "calendar 2026",
#: "CY26".
_CALENDAR_YEAR = re.compile(
    r"\bcalendar(?:[- ]year)?\s+(?:19|20)\d\d\b|\bCY\s?['’]?(?:19|20)?\d\d\b",
)


def calendar_year(
    calendar: Optional[FiscalCalendar], proposal: llm.Proposal
) -> Optional[str]:
    """Why the figure is a calendar year's, not a fiscal period's, or None.

    "For calendar year 2026, we expect to invest roughly $190 billion" is no
    figure for any of Microsoft's fiscal periods, whose year ends in June.
    Where the fiscal year ends in December, the calendar year is the fiscal
    year and nothing is said.
    """
    if calendar is None or not calendar.year_ends:
        return None
    if calendar.year_ends[-1].month == 12:
        return None
    if _CALENDAR_YEAR.search(proposal.quote):
        return "a calendar year, which is no fiscal period of this company"
    return None


def quarter_order(proposal: llm.Proposal) -> int:
    """Where the proposal's period ends on the quarterly timeline."""
    return proposal.fiscal_year * 4 + _closing_quarter(proposal) - 1


def implausible(
    proposal: llm.Proposal, value: Optional[Decimal], spec: llm.KpiSpec, series: Series
) -> Optional[str]:
    """Why a result cannot belong to its KPI's series, or None.

    A result more than five times above or below every value the series
    holds within two years of it is something else: a part of the KPI ("over
    100M hours viewed" for one title, where the service's halves run at 95
    billion) or a misread scale. A series with nothing nearby judges
    nothing, so a new KPI's first values pass. Percentages are not judged:
    a growth rate can be anything.
    """
    if proposal.kind != "actual" or value is None or spec.unit == "percent":
        return None
    at = quarter_order(proposal)
    near = [
        known
        for order, known in series.get(proposal.kpi, [])
        if 0 < abs(order - at) <= PLAUSIBLE_QUARTERS and known != 0
    ]
    if not near or value == 0:
        return None
    if any((known < 0) != (value < 0) for known in near):
        # "Free cash flow was an outflow of $156 million", beside inflows of
        # $824 million: a flow that crosses zero is small near the crossing.
        # Only a figure far above every value of its own sign is misread.
        same = [abs(known) for known in near if (known < 0) == (value < 0)]
        if same and abs(value) > PLAUSIBLE_FACTOR * max(same):
            return f"{value:,} is not near the series ({max(same):,} nearby)"
        return None
    ratios = [max(abs(value), abs(n)) / min(abs(value), abs(n)) for n in near]
    if min(ratios) > PLAUSIBLE_FACTOR:
        closest = min(near, key=lambda n: abs(abs(n) - abs(value)))
        return f"{value:,} is not near the series ({closest:,} nearby)"
    return None


#: Growth KPIs the statements decide: the company's reported growth follows
#: from the anchored line's own series.
STATEMENT_GROWTH = {"revenue_growth": "revenue"}
#: A series key suffix holding every print of a line, restatements included.
PRINTS = "@prints"
#: A series key suffix holding the quarters ``quarterly_kpis`` holds of a
#: KPI, each 1 where a document printed it and 0 where it was calculated.
QUARTERS = "@quarters"
#: The fiscal years a KPI holds halves in (``half_yearly_kpis``).
HALVES = "@halves"
#: Points a print may sit from the statements' growth: "net sales up 1.4%"
#: beside total revenue up 1.5%, or a figure rounded to the point.
GROWTH_TOLERANCE = Decimal("1.0")


def statement_growth(
    proposal: llm.Proposal, series: Series
) -> Optional[tuple[Decimal, Decimal]]:
    """The range of growth the anchored line's prints allow for the
    proposal's period, in percent: a quarter on the year-ago quarter, a year
    on the year before. The period's own quarters as first printed; every
    print of the year-ago quarters, a restatement included: a company
    states growth on the year-ago quarter as recast (AMD's fiscal 2018 on
    2017 restated, S&P Global's 2026 without Mobility). None when a quarter
    it needs is missing."""
    line = STATEMENT_GROWTH.get(proposal.kpi)
    if line is None or proposal.fiscal_half or proposal.months:
        return None
    kept: dict[int, list[Decimal]] = {}
    for order, value in series.get(line, []):
        kept.setdefault(order, []).append(value)
    prints: dict[int, list[Decimal]] = {}
    for order, value in series.get(f"{line}{PRINTS}", series.get(line, [])):
        prints.setdefault(order, []).append(value)
    end = quarter_order(proposal)
    span = range(end, end + 1) if proposal.fiscal_quarter else range(end - 3, end + 1)
    try:
        # The period itself as first printed: a later recast (S&P Global's
        # 2011 reprinted in 2013 without Education) is another basis than
        # the one the document stated growth on.
        now = [kept[q] for q in span]
        then = [prints[q - 4] for q in span]
    except KeyError:
        return None
    low_then = sum((min(v) for v in then), Decimal(0))
    high_then = sum((max(v) for v in then), Decimal(0))
    if low_then <= 0:
        return None
    low = (sum((min(v) for v in now), Decimal(0)) / high_then - 1) * 100
    high = (sum((max(v) for v in now), Decimal(0)) / low_then - 1) * 100
    return low, high


def off_statements(
    proposal: llm.Proposal, value: Optional[Decimal], series: Series
) -> Optional[str]:
    """Why a reported growth result is another line's, or None.

    "Net sales were up 5.9 percent to $66.3 billion", said of one segment
    in a transcript whose speaker introduced it paragraphs before: the
    sentence names no part, but the company's revenue grew 8.6% that
    quarter. Constant-currency growth is an ``organic_*`` KPI and is not
    judged here.
    """
    if proposal.kind != "actual" or value is None:
        return None
    implied = statement_growth(proposal, series)
    if implied is None:
        return None
    low, high = implied
    if low - GROWTH_TOLERANCE <= value <= high + GROWTH_TOLERANCE:
        return None
    grew = (
        f"{low:.1f}%" if high - low < Decimal("0.05") else f"{low:.1f}% to {high:.1f}%"
    )
    return f"another line's growth: the statements' revenue grew {grew}"


#: How far a print may sit from the statements' figure before it is another
#: line, not the same one restated or rounded (Apple's fiscal 2008 revenue,
#: restated by 13% in its 2009 10-K, is still its own; S&P Global's segment
#: revenue at 75% of the company's is not).
WRONG_LINE_SHARE = Decimal("0.2")
#: Series key suffixes holding the quarters as the filings report them (no
#: derived fourth quarter) and the years, at the year's last quarter, of the
#: KPIs whose prints the catalog checks (``check_prints``: the anchors): the
#: statements themselves, not the KPI tables, whose cells can be misread.
STATEMENT_QUARTERS = "@statements"
STATEMENT_YEARS = "@statement-years"
#: A print this many times off the statements is a misread scale, which
#: :func:`implausible` judges, not another line.
SCALE_FACTOR = 100


def half_of_quarterly(
    proposal: llm.Proposal, spec: llm.KpiSpec, series: Series
) -> Optional[str]:
    """Why a six-month rate belongs to no series of the KPI, or None.

    A rate or an average is quarterly unless the KPI already holds
    halves, in that year or the one beside it, and no quarter that year: the
    effective tax rate "for the three and six months ended July 31", or
    guidance for "the remaining half of fiscal 2014", is no quarter of it,
    and a rate is never derived from it. So a company with no KPI series
    yet drops it too. A series printed only by the half (``half_yearly_kpis``)
    keeps its halves. A flow's six months stay: the refresh takes a missing
    second quarter as the half less the first, and a flow's halves add up to
    its year. So does a balance: a stock's six months end on its second
    quarter, whose balance the refresh reads it as.
    """
    if not proposal.fiscal_half or spec.aggregation in ("flow", "stock"):
        return None
    year = proposal.fiscal_year
    for order, printed in series.get(f"{proposal.kpi}{QUARTERS}", []):
        held = order // 4
        if held == year or (printed and abs(held - year) == 1):
            return "a half-year figure of a quarterly KPI"
    if any(
        abs(held - year) <= 1 for held, _ in series.get(f"{proposal.kpi}{HALVES}", [])
    ):
        return None
    return "a half-year figure of a quarterly KPI"


def off_anchor(
    proposal: llm.Proposal, value: Optional[Decimal], series: Series
) -> Optional[str]:
    """Why an anchor's result is another line's amount, or None.

    "Net sales were up 5.9 percent to $66.3 billion", said of one segment
    in a transcript whose speaker introduced it paragraphs before, beside
    the company's $113 billion: a print more than a fifth off the
    statements' figure for the period is a segment, the other basis or
    another period, never the value. Only what the filings report is
    compared; a period they lack is not judged.
    """
    if proposal.kind != "actual" or value is None or value == 0 or proposal.fiscal_half:
        return None
    suffix = STATEMENT_QUARTERS if proposal.fiscal_quarter else STATEMENT_YEARS
    at = quarter_order(proposal)
    held = series.get(f"{proposal.kpi}{suffix}", [])
    if proposal.months:
        # A year to date is its quarters' sum, when the filings report each.
        quarters = [
            [v for order, v in held if order == at - back]
            for back in range(proposal.months // 3)
        ]
        if not all(quarters):
            return None
        known = [sum((q[0] for q in quarters), Decimal(0))]
    else:
        known = [v for order, v in held if order == at]
    if not known or any(v == 0 for v in known):
        return None
    if any(abs(value - v) <= WRONG_LINE_SHARE * abs(v) for v in known):
        return None
    if all(
        max(abs(value), abs(v)) / min(abs(value), abs(v)) >= SCALE_FACTOR for v in known
    ):
        return None
    return f"another line's amount: the statements hold {known[0]:,}"


#: An amount of energy printed in megawatt-hours: "846 MWh".
_MWH = re.compile(r"(?<![\d.,])(\d[\d,]*(?:\.\d+)?)\s?MWh\b")


def _in_mwh(proposal: llm.Proposal) -> Optional[llm.Proposal]:
    """The proposal with its amounts as the quote prints them in MWh, for a
    KPI counted in GWh, or None where the quote prints them otherwise.

    Tesla's 10-Qs state a quarter's storage deployed "846 MWh", which the
    model answers as 0.846 or 846 (issue 528); either is the 846 printed,
    a thousandth of a GWh.
    """
    printed = [
        Decimal(m.group(1).replace(",", "")) for m in _MWH.finditer(proposal.quote)
    ]
    if not printed:
        return None

    def as_printed(amount: Optional[Decimal]) -> Optional[Decimal]:
        if amount is None:
            return None
        return next((n for n in printed if n in (amount, amount * 1000)), None)

    amounts = [as_printed(a) for a in (proposal.value, proposal.low, proposal.high)]
    if any(
        a is None
        for a, b in zip(amounts, (proposal.value, proposal.low, proposal.high))
        if b is not None
    ):
        return None
    return replace(
        proposal, value=amounts[0], low=amounts[1], high=amounts[2], scale="units"
    )


#: A scale line over a section: "(dollars in thousands, except per share
#: data)", "(in millions)".
_SCALE_LINE = re.compile(
    r"\((?:[^()\n]{0,30}\b)?(?:dollars|amounts|\$)?[^()\n]{0,10}\bin "
    r"(?P<scale>thousands|millions)\b[^()\n]{0,80}\)",
    re.I,
)
#: A dollar amount printed with no scale of its own: "$2,287,646".
_BARE_DOLLARS = re.compile(
    r"\$\s?(\d{1,3}(?:,\d{3})+|\d{4,})(?![\d,.]*\s*(?:million|billion|thousand|[MBK]\b))"
)


def _in_document_scale(
    proposal: llm.Proposal, spec: llm.KpiSpec, full_text: str
) -> Optional[llm.Proposal]:
    """The proposal at the scale the section's scale line states, where the
    model read a bare dollar amount as units, or None.

    Costco's 10-Q and 10-K MD&A of fiscal 2004 to 2006 print "(dollars in
    thousands, except per share data)" and then "cash and cash equivalents and
    short-term investments (totaling $2,287,646 as of February 15, 2004)":
    the model answered 2,287,646 units, a thousandth of the balance (backlog
    4.7, global re-ask). Measured on every decided fact, only Costco's 25
    rejected ones read so.
    """
    if spec.unit != "usd" or proposal.scale not in ("", "units") or not full_text:
        return None
    bare = {
        Decimal(m.group(1).replace(",", ""))
        for m in _BARE_DOLLARS.finditer(proposal.quote)
    }
    amounts = [
        a for a in (proposal.value, proposal.low, proposal.high) if a is not None
    ]
    if not amounts or any(a not in bare for a in amounts):
        return None
    at = full_text.find(proposal.quote)
    if at < 0:
        return None
    lines = list(_SCALE_LINE.finditer(full_text, max(0, at - 20000), at))
    if not lines:
        return None
    return replace(proposal, scale=lines[-1].group("scale").lower())


def check(
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    full_text: str,
    published: date,
    calendar: Optional[FiscalCalendar],
    series: Optional[Series] = None,
    company: str = "",
    others: Sequence[llm.KpiSpec] = (),
    lines: Sequence[str] = (),
) -> Candidate:
    """The proposal with its amounts read from its quote, or why it is dropped.

    ``lines`` name the lines the company's statements split by, a part of
    the KPI wherever a sentence names one before it."""
    if spec.unit in UNIT_SCALED and proposal.scale != "units":
        # "$0.65" per share is 0.65 whatever scale the model names, and "1.72
        # GWh" is 1.72 of a KPI counted in GWh: the G is no billions.
        proposal = replace(proposal, scale="units")
    scaled = _in_document_scale(proposal, spec, full_text)
    if scaled is not None:
        proposal = scaled
    mwh = _in_mwh(proposal) if spec.unit == "gwh" else None
    if mwh is not None:
        proposal = mwh
    percent = spec.unit == "percent"
    amounts = (proposal.value, proposal.low, proposal.high)
    why = _sentence_problem(
        proposal, spec, full_text, published, calendar, company, others, lines
    )
    if why is not None:
        return Candidate(proposal, None, None, None, why)
    # The quote's own number and scale, not the model's.
    value, low, high = (
        (
            value_in_units(amount, proposal.scale, proposal.quote, percent)
            if amount is not None
            else None
        )
        for amount in amounts
    )
    if mwh is not None:
        # Printed in MWh, counted in GWh.
        value, low, high = (
            a / 1000 if a is not None else None for a in (value, low, high)
        )
    if clauses.stated_as_benefit(proposal, spec):
        # "GAAP effective tax rate was a benefit of 38.0%" is -38.0, and "a
        # benefit of 5% to 7%" is -7 to -5.
        value = -value if value is not None and value > 0 else value
        if low is not None and high is not None and low > 0:
            low, high = -high, -low
    # Whether a KPI is reported by the half holds for every cut of it; the
    # other series are the company's own, of which a segment's figure is a
    # part.
    why = half_of_quarterly(proposal, spec, series or {}) or (
        None
        if proposal.member
        else (
            implausible(proposal, value, spec, series or {})
            or off_statements(proposal, value, series or {})
            or off_anchor(proposal, value, series or {})
        )
    )
    if why is not None:
        return Candidate(proposal, None, None, None, why)
    return Candidate(proposal, value, low, high, None)


def _sentence_problem(
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    full_text: str,
    published: date,
    calendar: Optional[FiscalCalendar],
    company: str,
    others: Sequence[llm.KpiSpec],
    lines: Sequence[str] = (),
) -> Optional[str]:
    """The first of checks 1 to 4 the proposal fails, or None."""
    percent = spec.unit == "percent"
    amounts = (proposal.value, proposal.low, proposal.high)
    why = grounded(
        proposal.quote,
        full_text,
        amounts,
        proposal.scale,
        percent,
        listed=not llm.is_prose(proposal.quote)
        and llm.is_listed(full_text, proposal.quote),
    )
    if why is not None:
        return why
    if proposal.kind == "actual" and clauses.bare_row(proposal.quote):
        return "quote is a table's row"
    where = clauses.setting(full_text, proposal.quote)
    at = full_text.find(proposal.quote)
    before = llm.referred_to(full_text, at) if at > 0 else ""
    if not llm.names_kpi(spec, proposal.quote, where.section, where.currency, before):
        return f"quote does not name the KPI ({spec.pattern})"
    if not spec.holds(proposal.fiscal_year):
        return (
            f"fiscal {proposal.fiscal_year} is outside the KPI's years "
            f"({spec.from_year or ''}-{spec.to_year or ''})"
        )
    return (
        period_problem(calendar, proposal, published)
        or dated_elsewhere(calendar, proposal, spec, _lead_of(full_text, proposal))
        or dated_by_pair(calendar, proposal, spec)
        or calendar_year(calendar, proposal)
        or clauses.half_not_stated(proposal, full_text)
        or clauses.problem(proposal, spec, company, others, where, lines, full_text)
    )


def with_member_names(
    proposals: Iterable[llm.Proposal],
    segment_names: Mapping[tuple[str, str], Sequence[str]],
    company: str,
    members: Sequence[str] = (),
) -> list[llm.Proposal]:
    """Each segment's figure with its member's other names on its axis
    (:func:`filings.kpis.segments.other_names`), so a sentence that names
    Moody's Investors Service as "MIS" names it. So does the member's name
    without the company's words: a call says "in International" and "the
    U.S." for Walmart International and Walmart U.S.

    A name of the company's own words alone ("S&P" beside S&P Global's
    Ratings) names the company, not the segment, and is left out. So is a
    short name that another listed segment's name holds (``members``):
    "U.S." of Walmart U.S. is in "Sam's Club U.S.", which names Sam's Club.
    """
    out = []
    for p in proposals:
        others = naming.segment_names(
            segment_names.get((p.axis, p.member), ()), company
        )
        short = naming.without_company(p.member, company)
        if short and any(m != p.member and naming.names_in(m, short) for m in members):
            short = ""
        if short and short not in others:
            others = (*others, short)
        out.append(replace(p, member_names=others) if p.member and others else p)
    return out


#: A rate followed by the place it is for: "92% in the U.S. and Canada".
_RATE_IN = re.compile(
    r"(?<![\d.,])(\d{1,3}(?:\.\d+)?)\s?(?:%|percent\b)\s+in\s+(?:the\s+)?"
)


def with_listed_cuts(
    proposals: Iterable[llm.Proposal],
    by_kpi: Mapping[str, llm.KpiSpec],
    segments: Sequence[llm.Segment],
    segment_names: Mapping[tuple[str, str], Sequence[str]],
    company: str,
) -> list[llm.Proposal]:
    """``proposals``, with a listed segment's rate that the sentence of one
    of them states beside it ("N% in <segment>"), on that segment.

    A sentence that gives one rate for two cuts is answered for one of them
    only: Costco's MD&A prints "our member renewal rates were 92% in the
    U.S. and Canada and 89% worldwide", and the model answered the
    worldwide 89% and passed over the region in seven of ten such sentences
    (issue 599). The added figure is the answered one's KPI, kind and
    period on the segment, and is checked and verified like any other.
    The longest listed name the words after "in" start with is the place,
    so "the U.S. and Canada" is not Canada's.
    """
    names = []
    for axis, member in segments:
        for name in (
            member,
            *naming.segment_names(segment_names.get((axis, member), ()), company),
        ):
            names.append((name, (axis, member)))
    names.sort(key=lambda n: -len(n[0]))
    proposals = list(proposals)
    have = {
        (p.quote, p.kpi, p.kind, p.fiscal_year, p.fiscal_quarter, p.member)
        for p in proposals
    }
    out = list(proposals)
    for p in proposals:
        spec = by_kpi.get(p.kpi)
        if (
            spec is None
            or spec.unit != "percent"
            or p.value is None
            or p.low is not None
            or p.high is not None
        ):
            continue
        for match in _RATE_IN.finditer(p.quote):
            number = Decimal(match.group(1))
            rest = p.quote[match.end() :]
            place = next(
                (
                    segment
                    for name, segment in names
                    if rest.startswith(name)
                    and not rest[len(name) : len(name) + 1].isalnum()
                ),
                None,
            )
            if place is None or number == p.value or place[1] == p.member:
                continue
            key = (p.quote, p.kpi, p.kind, p.fiscal_year, p.fiscal_quarter, place[1])
            if key in have:
                continue
            have.add(key)
            out.append(
                replace(
                    p, value=number, axis=place[0], member=place[1], member_names=()
                )
            )
    return out


def _slot_of(p: llm.Proposal) -> tuple:
    return (p.kpi, p.kind, p.fiscal_year, p.fiscal_quarter, p.months, p.member, p.value)


def on_named_segment(
    proposal: llm.Proposal,
    why: Optional[str],
    segments: Sequence[llm.Segment],
    segment_names: Mapping[tuple[str, str], Sequence[str]],
    company: str,
) -> Optional[llm.Proposal]:
    """The company's figure that a check found a listed segment's part, on
    that segment, or None.

    The model files a segment's figure on the company now and then: AMD's
    releases print "Computing and Graphics segment revenue decreased 29
    percent sequentially and 54 percent from Q2 2014", which the part check
    drops as the company's revenue growth. Where the sentence and the part
    name one listed segment, by its name or another name, the figure is
    that segment's, and is checked again there: the segment checks then
    hold that it is the segment's own line. A sentence naming several
    segments stays dropped, unless one of them alone is named right before
    the KPI's mention the check quotes: "Within MIS, global corporate
    finance revenue of $244.9 million ... increased 73%" names MIS and
    Corporate Finance, a line inside it, and "corporate finance revenue" is
    Corporate Finance's (issue 780). A name inside a longer listed name
    ("Client" of "Client and Gaming") is the longer one's.
    """
    if proposal.member or not why or not why.startswith(PART):
        return None
    # The part the check names ("segment revenue", under the heading
    # "Gaming") and the sentence that holds it.
    fragment = f"{why[len(PART) :]} {proposal.quote}"
    named = []
    for axis, member in segments:
        names = (
            member,
            *naming.segment_names(segment_names.get((axis, member), ()), company),
        )
        found = [n for n in names if naming.names_in(fragment, n)]
        if found:
            named.append(((axis, member), max(found, key=len)))
    # A name another named segment's longer name holds is that one's.
    named = [
        (segment, name)
        for segment, name in named
        if not any(
            other != segment
            and len(longer) > len(name)
            and naming.names_in(longer, name)
            for other, longer in named
        )
    ]
    if len({segment for segment, _ in named}) > 1:
        named = _named_before_mention(named, why, proposal.quote)
    if len({segment for segment, _ in named}) != 1:
        return None
    (axis, member), _ = named[0]
    return replace(proposal, axis=axis, member=member)


def _named_before_mention(
    named: Sequence[tuple[llm.Segment, str]], why: str, quote: str
) -> list[tuple[llm.Segment, str]]:
    """The named segments whose name the quote prints right before the KPI's
    mention, the last quoted words of the part check's reason ('a part of
    the KPI: "MIS" ... "revenue"'), or that mention opens with ("CFG
    revenue")."""
    pieces = re.findall(r'"([^"]+)"', why)
    if not pieces:
        return []
    mention = naming.words(pieces[-1])
    text = naming.words(quote)
    out = []
    for segment, name in named:
        wanted = naming.words(name)
        n = len(wanted)
        if mention[:n] == wanted and len(mention) > n:
            out.append((segment, name))
            continue
        m = len(mention)
        if any(
            text[i : i + n] == wanted and text[i + n : i + n + m] == mention
            for i in range(len(text) - n - m + 1)
        ):
            out.append((segment, name))
    return out


def on_own_segment(
    proposals: Sequence[llm.Proposal], by_kpi: Mapping[str, llm.KpiSpec]
) -> list[llm.Proposal]:
    """A segment's figure of a KPI named after that segment, as the company's.

    A KPI that is one segment's measure ("MA Recurring Revenue Share",
    "MIS Rated Issuance Growth", SoFi's "Technology Platform Total
    Accounts") is the company's series: a sentence under the segment's
    heading states it, and the model filed it on the segment as often as on
    the company, so Moody's recurring revenue share stood as two series of
    the same figures. Its names include the other names
    (:func:`with_member_names`), so "MA" names Moody's Analytics.

    It is moved once every check and the verifier kept it on the segment
    (:func:`candidates`): checked as the company's, the segment's heading
    or name before the KPI made it a part ("Recurring revenue comprised 95%
    of total MA revenue" under "Moody's Analytics (MA)").
    """
    return [own_segment_of(p, by_kpi) for p in proposals]


def own_segment_of(
    proposal: llm.Proposal, by_kpi: Mapping[str, llm.KpiSpec]
) -> llm.Proposal:
    """``proposal`` on the company where its KPI is named after its
    segment (:func:`on_own_segment`), else as it is."""
    spec = by_kpi.get(proposal.kpi)
    if (
        proposal.member
        and spec
        and any(naming.names_in(spec.label, n) for n in proposal.names())
    ):
        return replace(proposal, axis="", member="", member_names=())
    return proposal


def segments_named(
    specs: Sequence[llm.KpiSpec],
    segments: Sequence[llm.Segment],
    segment_names: Mapping[tuple[str, str], Sequence[str]],
) -> dict[str, tuple[str, ...]]:
    """Each KPI named after a segment, with every name of that segment:
    "MA Recurring Revenue Share" with "Moody's Analytics" and "MA"."""
    out: dict[str, tuple[str, ...]] = {}
    for spec in specs:
        for axis, member in segments:
            all_names = (member, *segment_names.get((axis, member), ()))
            if any(naming.names_in(spec.label, n) for n in all_names):
                out[spec.kpi] = (*out.get(spec.kpi, ()), *all_names)
    return out


def in_years(specs: Sequence[llm.KpiSpec], year: int) -> list[llm.KpiSpec]:
    """The KPIs a document that reports on fiscal ``year`` is asked about.

    A key bounded by years is shown from its first year to the year after
    its last, which reprints the last as a comparative: Netflix's 2005
    release counts subscribers, which only ``subscribers`` stands for, and
    asking it about paid memberships filed its counts there.
    """
    return [
        spec
        for spec in specs
        if (spec.from_year is None or year >= spec.from_year)
        and (spec.to_year is None or year <= spec.to_year + 1)
    ]


def _lead_of(full_text: str, proposal: llm.Proposal) -> str:
    """The lead-in of the list a quote is an item of, or ""."""
    at = full_text.find(proposal.quote)
    return llm.lead_in(full_text, at) if at >= 0 else ""


def with_prior() -> bool:
    """Show the model last quarter's figures (``KPI_LLM_PRIOR=1``).

    Off by default: on the golden set it kept three more right facts on dev
    and none on test, and seven more wrong ones across the two.
    """
    return (os.getenv("KPI_LLM_PRIOR") or "0") == "1"


def candidates(
    ask: llm.Ask,
    company: str,
    specs: Sequence[llm.KpiSpec],
    published: date,
    full_text: str,
    calendar: Optional[FiscalCalendar],
    stats: Optional[dict[str, int]] = None,
    table_results: frozenset[tuple[str, int, int]] = frozenset(),
    series: Optional[Series] = None,
    aliases: Sequence[str] = (),
    verify: Optional[bool] = None,
    printed: Collection[tuple[str, int, Optional[int]]] = frozenset(),
    forecast: Collection[tuple[str, int, Optional[int]]] = frozenset(),
    verify_ask: Optional[llm.Ask] = None,
    segments: Sequence[llm.Segment] = (),
    lines: Sequence[str] = (),
    segment_names: Optional[Mapping[tuple[str, str], Sequence[str]]] = None,
    annual: bool = False,
    segments_of_year: Optional[Callable[[int], Sequence[llm.Segment]]] = None,
) -> list[Candidate]:
    """Every proposal the model makes for a document, checked.

    ``segments_of_year`` gives the segments of the fiscal year the document
    reports on (:meth:`filings.kpis.segments.CompanySegments.of_year`), in
    place of ``segments``.

    ``annual`` says the document is an annual report's MD&A
    (:func:`annual_report`), whose results are the year's (:func:`on_year`).

    ``table_results`` holds (KPI, fiscal year, quarter) for results a table
    already prints. For those of the quarter the document reports on, the
    model is shown the KPI's forward-looking sentences only, and a result it
    proposes all the same is dropped: the table's figure is exact and wins.
    ``printed`` holds (KPI, fiscal year, quarter or None for the year) for
    every result a table prints, of any period; a result in it is dropped
    the same way before the verifier is asked about it, since it would be
    discarded anyway. ``forecast`` holds the guidance the document's own
    forecast columns print, keyed the same way, and drops the model's copy.
    ``aliases`` are other names of the company, its tickers: "MCO revenue"
    is Moody's revenue, not a part of it. ``verify`` asks the model again
    about each proposal the checks kept; None reads ``KPI_LLM_VERIFY``.
    ``verify_ask`` puts that question to another model or with other
    settings (:func:`~filings.kpis.llm.verifier_ask`); by default ``ask``.
    """
    asking = verifier.enabled() if verify is None else verify
    reported = reported_period(calendar, published)
    specs = in_years(specs, reported[0] if reported else published.year)
    if segments_of_year is not None:
        segments = segments_of_year(reported[0] if reported else published.year)
    covered = covered_kpis(calendar, published, table_results)
    years = open_years(calendar, published, covered, printed, specs)
    document_period = (
        f"fiscal {reported[0]} Q{reported[1]}, the quarter ended "
        f"{reported[2]:%B %-d, %Y}"
        if reported
        else "the latest fiscal quarter ended before publication"
    )
    by_kpi = {spec.kpi: spec for spec in specs}
    prior = ""
    if reported and series and with_prior():
        at = reported[0] * 4 + reported[1] - 1
        known = {
            kpi: value
            for kpi, values in series.items()
            for order, value in values
            if order == at - 1 and by_kpi.get(kpi) and by_kpi[kpi].unit != "percent"
        }
        year, quarter = divmod(at - 1, 4)
        prior = llm.prior_figures(specs, known, f"fiscal {year} Q{quarter + 1}")
    # The whole document: only its sentences that name a KPI and print a
    # number reach the model, so a release's tables cost nothing.
    proposals = llm.propose(
        ask,
        company,
        specs,
        document_period,
        published.isoformat(),
        full_text,
        stats,
        covered,
        prior,
        segments,
        frozenset(kpi for kpi, _ in years),
    )
    printed_as = printed_names(full_text, aliases)
    names = " ".join([company, *aliases, *printed_as])
    proposals = with_listed_cuts(
        proposals, by_kpi, segments, segment_names or {}, names
    )
    proposals = with_member_names(
        proposals, segment_names or {}, names, [m for _, m in segments]
    )
    own_names = segments_named(specs, segments, segment_names or {})
    text_sentences: Optional[list[str]] = None
    if annual:
        proposals = [on_year(p) for p in proposals]
    # What the model filed on a segment itself: a company figure moved there
    # would repeat it. Read after the move onto the year, which the company
    # figure moved there has made too.
    on_segments = {_slot_of(p) for p in proposals if p.member}
    out = []
    for p in proposals:
        spec = by_kpi[p.kpi]
        # A KPI named after a segment is the company's under that segment's
        # heading: "Moody’s Analytics (MA)" names whose recurring revenue.
        named = " ".join([names, *own_names.get(p.kpi, ())])
        candidate = check(
            p, spec, full_text, published, calendar, series, named, specs, lines
        )
        moved = on_named_segment(
            p, candidate.dropped, segments, segment_names or {}, names
        )
        if moved is not None and _slot_of(moved) not in on_segments:
            (moved,) = with_member_names(
                [moved], segment_names or {}, names, [m for _, m in segments]
            )
            again = check(
                moved, spec, full_text, published, calendar, series, named, specs, lines
            )
            if again.dropped is None:
                p, candidate = moved, again
        if candidate.dropped and spec.aggregation == "flow":
            if text_sentences is None:
                text_sentences = [full_text[a:b] for a, b in llm.sentences(full_text)]
            span = on_own_span(
                p, spec, candidate.dropped, reported, text_sentences, full_text
            )
            if span is not None:
                again = check(
                    span,
                    spec,
                    full_text,
                    published,
                    calendar,
                    series,
                    named,
                    specs,
                    lines,
                )
                if again.dropped is None:
                    p, candidate = span, again
        # Where it ends up: a KPI named after its segment is the company's.
        own = own_segment_of(p, by_kpi)
        if (
            candidate.dropped is None
            # The tables' keys are the company's figures, not a segment's.
            and not own.member
            and (
                (p.kind == "actual" and p.kpi in covered and not _open_year(p, years))
                or printed_by_table(own, printed, forecast, spec.aggregation == "stock")
            )
        ):
            candidate = Candidate(p, None, None, None, TABLE_PRINTS)
        if candidate.dropped is None and spec.aggregation == "flow":
            if text_sentences is None:
                text_sentences = [full_text[a:b] for a, b in llm.sentences(full_text)]
            why = stated_year_to_date(p, spec, text_sentences)
            if why:
                candidate = Candidate(p, None, None, None, why)
                span = on_own_span(p, spec, why, reported, text_sentences, full_text)
                if span is not None:
                    again = check(
                        span,
                        spec,
                        full_text,
                        published,
                        calendar,
                        series,
                        named,
                        specs,
                        lines,
                    )
                    if again.dropped is None and not stated_year_to_date(
                        span, spec, text_sentences
                    ):
                        p, candidate = span, again
                        # On the year, a table may print it where it printed
                        # no fourth quarter.
                        moved_own = own_segment_of(p, by_kpi)
                        if not moved_own.member and printed_by_table(
                            moved_own, printed, forecast, spec.aggregation == "stock"
                        ):
                            candidate = Candidate(p, None, None, None, TABLE_PRINTS)
        out.append(candidate)
    if asking:
        out = _verified(
            out,
            verify_ask or ask,
            company,
            by_kpi,
            full_text,
            document_period,
            stats,
            [*aliases, *printed_as],
            lines,
        )
    # Checked and verified on its segment, then moved (:func:`on_own_segment`).
    out = [
        (
            replace(c, proposal=own_segment_of(c.proposal, by_kpi))
            if c.dropped is None
            else c
        )
        for c in out
    ]
    return without_coarser_prints(out)


def _verified(
    out: list[Candidate],
    ask: llm.Ask,
    company: str,
    by_kpi: dict[str, llm.KpiSpec],
    full_text: str,
    document_period: str,
    stats: Optional[dict[str, int]],
    aliases: Sequence[str],
    lines: Sequence[str] = (),
) -> list[Candidate]:
    """``out`` with the verifier's rejections applied.

    Each kept proposal is one question, independent of the others, so they
    are asked ``KPI_LLM_PARALLEL`` at a time; the answers are applied in the
    proposals' order, and each question counts into its own tally, merged
    after, so the outcome is the same as asking them one by one.
    """
    kept = [i for i, c in enumerate(out) if c.dropped is None]
    if not kept:
        return out

    def ask_about(i: int) -> tuple[Optional[str], dict[str, int]]:
        tally: dict[str, int] = {}
        p = out[i].proposal
        why = verifier.verify(
            ask,
            company,
            p,
            by_kpi[p.kpi],
            full_text,
            document_period,
            tally,
            aliases,
            lines,
        )
        return why, tally

    with ThreadPoolExecutor(max_workers=min(llm.parallel(), len(kept))) as pool:
        answers = list(pool.map(ask_about, kept))
    out = list(out)
    for i, (why, tally) in zip(kept, answers):
        if stats is not None:
            for key, n in tally.items():
                stats[key] = stats.get(key, 0) + n
        if why:
            p = out[i].proposal
            out[i] = Candidate(p, None, None, None, why)
    return out


def _exponent(value: Decimal) -> int:
    return int(value.normalize().as_tuple().exponent)


def without_coarser_prints(out: list[Candidate]) -> list[Candidate]:
    """Drop a kept figure that is another kept figure of its slot, rounded.

    "Adjusted operating profit margin increased 70 basis points to 51.4%"
    and "... was 51% for the three months ended June 30" are one margin;
    the finer print is the figure.
    """
    slots: dict[tuple, list[Candidate]] = {}
    for c in out:
        if c.dropped is None and c.value is not None:
            p = c.proposal
            key = (
                p.kpi,
                p.member,
                p.kind,
                p.fiscal_year,
                p.fiscal_quarter,
                p.fiscal_half,
                p.months,
            )
            slots.setdefault(key, []).append(c)
    coarse: dict[int, Decimal] = {}
    for group in slots.values():
        for a in group:
            for b in group:
                # Only candidates with a value were grouped.
                a_value, b_value = cast(Decimal, a.value), cast(Decimal, b.value)
                if a_value == b_value or _exponent(a_value) <= _exponent(b_value):
                    continue
                if len(a_value.normalize().as_tuple().digits) < 2:
                    # "1 million" beside "1.3 million" may be another figure.
                    continue
                step = Decimal(1).scaleb(_exponent(a_value))
                if b_value.quantize(step, rounding=ROUND_HALF_UP) == a_value:
                    coarse[id(a)] = b_value
    return [
        (
            replace(c, dropped=f"a rounding of {coarse[id(c)]:,} printed beside it")
            if id(c) in coarse
            else c
        )
        for c in out
    ]


#: A name printed beside a ticker: "Google Inc. (NASDAQ: GOOG)", "Facebook,
#: Inc. (Nasdaq: FB)".
#: The name stays on its line: a heading above the opening line
#: ("SUMMARY FINANCIALS", "REVENUE") is no part of it.
_BESIDE_TICKER = r"([A-Z][\w&.’'-]*(?:,?[ \t\xa0]+[A-Z][\w&.’'-]*){0,3}),?[ \t\xa0]*\((?:[A-Za-z]+\s*:\s*)?{ticker}\)"


_LISTED = r"(?:NASDAQ|Nasdaq|NYSE|Euronext)\s*:\s*[A-Z]{1,5}"


def printed_names(full_text: str, tickers: Sequence[str]) -> list[str]:
    """The names the document gives the company beside its tickers.

    A company that filed under another name ("Google reported revenues of
    $7.29 billion" in Alphabet's history, Facebook in Meta's) names itself
    in the opening line beside its ticker; that name is the company's own,
    never a part of it.
    """
    opening = full_text[:5000]
    names = []
    for ticker in tickers:
        pattern = re.compile(_BESIDE_TICKER.replace("{ticker}", re.escape(ticker)))
        names += [m.group(1) for m in pattern.finditer(opening)]
    # The first name beside an exchange's ticker is the issuer's, under
    # whatever ticker it had then ("Facebook, Inc. (Nasdaq: FB)").
    first = re.search(_BESIDE_TICKER.replace("{ticker}", _LISTED), opening)
    if first:
        names.append(first.group(1))
    return names


def stated_year_to_date(
    proposal: llm.Proposal, spec: llm.KpiSpec, text_sentences: Sequence[str]
) -> Optional[str]:
    """Why the document says a quarter's figure is a year to date, or None.

    A bullet under a year-to-date heading reads like the quarter's ("Free
    cash flow of $6.8 billion"); the sentence that prints the same figure
    for the same KPI as nine months ("Free cash flow for the nine months
    ended October 31, 2026 was $6.8 billion") says what it is.
    """
    stated = stated_span(proposal, spec, text_sentences)
    return f"the document prints it as {stated[1]}" if stated else None


def stated_span(
    proposal: llm.Proposal, spec: llm.KpiSpec, text_sentences: Sequence[str]
) -> Optional[tuple[int, str]]:
    """(months, why) where another sentence prints the figure for a longer
    span (:func:`stated_year_to_date`), or None."""
    if proposal.kind != "actual" or not (
        proposal.fiscal_quarter in (2, 3, 4) or proposal.fiscal_half
    ):
        return None
    amount = proposal.value if proposal.value is not None else proposal.low
    if amount is None:
        return None
    for sentence in text_sentences:
        if sentence == proposal.quote or not spec.matches(sentence):
            continue
        if not llm.is_prose(sentence):
            # A table run into text ("Three Months Reported $ 1,072 ...
            # Adjusted $ 1,356 ... Six Months ...") ties no figure to a span.
            continue
        if not number_in_quote(amount, proposal.scale, sentence):
            continue
        there = replace(proposal, quote=sentence)
        span = clauses.longer_span(there, spec, after_mention=True)
        if span:
            return span[0], cast(str, clauses.year_to_date(there, spec, True))
    return None


def on_span(proposal: llm.Proposal, months: int) -> Optional[llm.Proposal]:
    """The proposal moved onto the year to date of ``months`` that ends with
    its own quarter (a year's figure with Q4), or None where there is no
    such year to date: six months are the first half, nine the first three
    quarters, twelve the year."""
    if months not in (6, 9, 12):
        return None
    if months == 6:
        return replace(proposal, fiscal_quarter=None, fiscal_half=1, months=None)
    if months == 12:
        return replace(proposal, fiscal_quarter=None, fiscal_half=None, months=None)
    return replace(proposal, fiscal_quarter=3, fiscal_half=None, months=9)


def on_own_span(
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    why: Optional[str],
    reported: Optional[tuple[int, int, date]],
    text_sentences: Sequence[str] = (),
    full_text: str = "",
) -> Optional[llm.Proposal]:
    """A flow's result that a check found a year to date, on that year to
    date, or None.

    "Net cash provided by operating activities was $93 million in the first
    nine months of 2003" is no third quarter, but it is the nine months,
    whose figure gives the third quarter less the half and the fourth as the
    year less it (:func:`filings.kpis.stages.periods.quarterly_rows`). A
    year to date ends with the quarter the document reports on, of its own
    year or the year before: a first quarter's "six months ended December
    31" (Visa's fiscal year ends in September) is no first half, and stays
    dropped.
    """
    if why is None or spec.aggregation != "flow" or proposal.kind != "actual":
        return None
    span = clauses.longer_span(proposal, spec)
    if span is None and text_sentences:
        span = stated_span(proposal, spec, text_sentences)
    if span is None and clauses.own_months(proposal) == 3:
        months_over = clauses.heading_months(full_text, proposal.quote)
        if months_over in (6, 9):
            span = (months_over, "heading")
    if span is None:
        return None
    months = span[0]
    if reported is not None and months // 3 != reported[1]:
        return None
    return on_span(proposal, months)
