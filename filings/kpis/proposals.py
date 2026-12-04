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
5. **The amount fits the series.** A result is within a factor of five of
   some value its KPI holds within two years, when it holds any.

What every check keeps is then put to the model once more, one number at a
time (:mod:`filings.kpis.verify`): what the number is, read with the text and
heading before its sentence. That is the one judgement here that is not
deterministic, and it can only drop. Last, a figure printed beside a finer
print of the same fact ("51%" beside "51.4%") is dropped as its rounding.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass, replace
from datetime import date, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Collection, Optional, Sequence

from filings.fiscal_periods import FiscalCalendar

from . import clauses, llm
from . import verify as verifier
from .grounding import grounded, number_in_quote, value_in_units

#: A document reports on a quarter that ended at most this long before it.
REPORTED_WITHIN_DAYS = 120
#: An amount this many times above or below every value its series holds
#: within two years is another measure or a misread scale.
PLAUSIBLE_FACTOR = 5
PLAUSIBLE_QUARTERS = 8

#: A KPI's known values by quarter order (fiscal year x 4 + quarter - 1):
#: what tables print and what review has accepted.
Series = dict[str, list[tuple[int, Decimal]]]

#: Why a result a table already prints is dropped.
TABLE_PRINTS = "a table prints this result"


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
    for the year a table prints. A ``stock`` KPI's Q4 and year are one key.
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


def check(
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    full_text: str,
    published: date,
    calendar: Optional[FiscalCalendar],
    series: Optional[Series] = None,
    company: str = "",
    others: Sequence[llm.KpiSpec] = (),
) -> Candidate:
    """The proposal with its amounts read from its quote, or why it is dropped."""
    if spec.unit == "usd_per_share" and proposal.scale != "units":
        # "$0.65" per share is 0.65 whatever scale the model names.
        proposal = replace(proposal, scale="units")
    percent = spec.unit == "percent"
    amounts = (proposal.value, proposal.low, proposal.high)
    why = _sentence_problem(
        proposal, spec, full_text, published, calendar, company, others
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
    if clauses.stated_as_benefit(proposal, spec):
        # "GAAP effective tax rate was a benefit of 38.0%" is -38.0, and "a
        # benefit of 5% to 7%" is -7 to -5.
        value = -value if value is not None and value > 0 else value
        if low is not None and high is not None and low > 0:
            low, high = -high, -low
    why = implausible(proposal, value, spec, series or {})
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
    if not llm.names_kpi(spec, proposal.quote, where.section):
        return f"quote does not name the KPI ({spec.pattern})"
    return (
        period_problem(calendar, proposal, published)
        or clauses.half_not_stated(proposal, full_text)
        or clauses.problem(proposal, spec, company, others, where)
    )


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
) -> list[Candidate]:
    """Every proposal the model makes for a document, checked.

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
    covered = covered_kpis(calendar, published, table_results)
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
    )
    printed_as = printed_names(full_text, aliases)
    names = " ".join([company, *aliases, *printed_as])
    text_sentences: Optional[list[str]] = None
    out = []
    for p in proposals:
        spec = by_kpi[p.kpi]
        candidate = check(p, spec, full_text, published, calendar, series, names, specs)
        if candidate.dropped is None and (
            (p.kind == "actual" and p.kpi in covered)
            or printed_by_table(p, printed, forecast, spec.aggregation == "stock")
        ):
            candidate = Candidate(p, None, None, None, TABLE_PRINTS)
        if candidate.dropped is None and spec.aggregation == "flow":
            if text_sentences is None:
                text_sentences = [full_text[a:b] for a, b in llm.sentences(full_text)]
            why = stated_year_to_date(p, spec, text_sentences)
            if why:
                candidate = Candidate(p, None, None, None, why)
        if candidate.dropped is None and asking:
            why = verifier.verify(
                verify_ask or ask,
                company,
                p,
                spec,
                full_text,
                document_period,
                stats,
                [*aliases, *printed_as],
            )
            if why:
                candidate = Candidate(p, None, None, None, why)
        out.append(candidate)
    return without_coarser_prints(out)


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
            key = (p.kpi, p.kind, p.fiscal_year, p.fiscal_quarter, p.fiscal_half)
            slots.setdefault(key, []).append(c)
    coarse: dict[int, Decimal] = {}
    for group in slots.values():
        for a in group:
            for b in group:
                if a.value == b.value or _exponent(a.value) <= _exponent(b.value):
                    continue
                if len(a.value.normalize().as_tuple().digits) < 2:
                    # "1 million" beside "1.3 million" may be another figure.
                    continue
                step = Decimal(1).scaleb(_exponent(a.value))
                if b.value.quantize(step, rounding=ROUND_HALF_UP) == a.value:
                    coarse[id(a)] = b.value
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
        why = clauses.year_to_date(
            replace(proposal, quote=sentence), spec, after_mention=True
        )
        if why:
            return f"the document prints it as {why}"
    return None
