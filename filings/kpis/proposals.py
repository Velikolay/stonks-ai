"""A document's model proposals, each checked against the document.

The model reads the prose of a document and proposes facts; code then
decides which survive. Every check here is deterministic and errs toward
dropping: a dropped fact that was right is found again by a diagnostic or a
reviewer, while a kept fact that was wrong becomes a number on a chart.

The checks, in order:

1. **Grounding** (:mod:`filings.kpis.grounding`): the quote is a sentence of
   the document and prints the number.
2. **The quote names the KPI.** A KPI's ``quote_pattern`` is the words a
   document uses for it; a quote that matches none of them is about
   something else ("150 million YouTube Music and Premium subscribers" is
   not "paid subscriptions").
3. **The period is possible.** A result's period had ended when the
   document came out, and guidance is for a period that had not.
4. **The sentence allows it** (:mod:`filings.kpis.clauses`): the number is
   not a part of the KPI, a forecast taken for a result, a trailing or
   run-rate figure, or a figure on the other GAAP basis.
5. **The amount fits the series.** A result is within a factor of five of
   some value its KPI holds within two years, when it holds any.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from typing import Optional, Sequence

from filings.fiscal_periods import FiscalCalendar

from . import clauses, llm
from .grounding import grounded, value_in_units

#: A document reports on a quarter that ended at most this long before it.
REPORTED_WITHIN_DAYS = 120
#: An amount this many times above or below every value its series holds
#: within two years is another measure or a misread scale.
PLAUSIBLE_FACTOR = 5
PLAUSIBLE_QUARTERS = 8

#: A KPI's known values by quarter order (fiscal year x 4 + quarter - 1):
#: what tables print and what review has accepted.
Series = dict[str, list[tuple[int, Decimal]]]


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


def period_end(
    calendar: Optional[FiscalCalendar], proposal: llm.Proposal
) -> Optional[date]:
    """The day a proposal's period ends, when the calendar knows it."""
    if calendar is None:
        return None
    quarter = proposal.fiscal_quarter or (
        2 * proposal.fiscal_half if proposal.fiscal_half else 4
    )
    return calendar.period_end_of(proposal.fiscal_year, quarter)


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


def quarter_order(proposal: llm.Proposal) -> int:
    """Where the proposal's period ends on the quarterly timeline."""
    quarter = proposal.fiscal_quarter or (
        2 * proposal.fiscal_half if proposal.fiscal_half else 4
    )
    return proposal.fiscal_year * 4 + quarter - 1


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
    ratios = [max(abs(value), abs(n)) / min(abs(value), abs(n)) for n in near]
    if min(ratios) > PLAUSIBLE_FACTOR:
        closest = min(near, key=lambda n: abs(abs(n) - abs(value)))
        return f"{value:,} is not near the series ({closest:,} nearby)"
    return None


def check(
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    full_text: str,
    published: date,
    calendar: Optional[FiscalCalendar],
    series: Optional[Series] = None,
    company: str = "",
) -> Candidate:
    """The proposal with its amounts read from its quote, or why it is dropped."""
    percent = spec.unit == "percent"
    amounts = (proposal.value, proposal.low, proposal.high)
    why = grounded(proposal.quote, full_text, amounts, proposal.scale, percent)
    if why is None and not spec.matches(proposal.quote):
        why = f"quote does not name the KPI ({spec.pattern})"
    if why is None:
        why = period_problem(calendar, proposal, published)
    if why is None:
        why = clauses.problem(proposal, spec, company)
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
    why = implausible(proposal, value, spec, series or {})
    if why is not None:
        return Candidate(proposal, None, None, None, why)
    return Candidate(proposal, value, low, high, None)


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
) -> list[Candidate]:
    """Every proposal the model makes for a document, checked.

    ``table_results`` holds (KPI, fiscal year, quarter) for results a table
    already prints. For those of the quarter the document reports on, the
    model is shown the KPI's forward-looking sentences only, and a result it
    proposes all the same is dropped: the table's figure is exact and wins.
    """
    reported = reported_period(calendar, published)
    covered = frozenset(
        kpi
        for kpi, year, quarter in table_results
        if reported and (year, quarter) == reported[:2]
    )
    document_period = (
        f"fiscal {reported[0]} Q{reported[1]}, the quarter ended "
        f"{reported[2]:%B %-d, %Y}"
        if reported
        else "the latest fiscal quarter ended before publication"
    )
    by_kpi = {spec.kpi: spec for spec in specs}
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
    )
    out = []
    for p in proposals:
        candidate = check(
            p, by_kpi[p.kpi], full_text, published, calendar, series, company
        )
        if candidate.dropped is None and p.kind == "actual" and p.kpi in covered:
            candidate = Candidate(p, None, None, None, "a table prints this result")
        out.append(candidate)
    return out
