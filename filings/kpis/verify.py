"""Ask the model a second question about each proposal the checks kept.

The first pass (:mod:`filings.kpis.llm`) finds figures: it reads a dozen
sentences and says which state a KPI. What it gets wrong is seldom the
number. It is what the number is: one segment's revenue taken for the
company's, a charge included in net income taken for net income, an adjusted
figure under a heading the sentence does not repeat.

This pass asks about one number at a time, with a different objective and
more of the document: the sentence with the number marked, the text before
it and the heading above it. The model does not answer yes or no, which a
small model answers yes to. It describes the number (``subject``) and then
classifies it, and code compares the classification with the proposal:

- ``is``: the KPI's own figure, a part of it, a change in it, or another
  measure;
- ``basis``: GAAP, non-GAAP or unstated;
- ``period``: what span of time the number covers;
- ``timing``: a result, a forecast or a hypothetical.

Only proposals that passed every deterministic check are asked about, so the
pass costs one short request a kept fact. Answers are cached like the first
pass's. ``KPI_LLM_VERIFY=0`` turns the pass off.
"""

from __future__ import annotations

import os
import re
from decimal import Decimal
from typing import Any, Optional

from . import clauses, llm
from .grounding import locate, number_spans

#: Text shown before the sentence: enough to hold the paragraph's opening
#: and the heading above it.
BEFORE_CHARS = 700

IS = ("the figure", "a part", "a change", "another measure")
BASIS = ("GAAP", "non-GAAP", "unstated")
PERIOD = (
    "a quarter",
    "a half year",
    "a full year",
    "nine months",
    "trailing or annualized",
    "a moment in time",
    "unclear",
)
TIMING = ("result", "forecast", "hypothetical")

SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "subject": {"type": "string"},
        "is": {"type": "string", "enum": list(IS)},
        "basis": {"type": "string", "enum": list(BASIS)},
        "period": {"type": "string", "enum": list(PERIOD)},
        "timing": {"type": "string", "enum": list(TIMING)},
    },
    "required": ["subject", "is", "basis", "period", "timing"],
}

INSTRUCTIONS = """You check one number taken from a company document. Another reader claims the
number, marked [[like this]] in the sentence, is the company's figure for a KPI.
Say what the marked number really is. Read the heading and the text before the
sentence: they often say whose figure it is and on what basis.

Answer in this order:
- subject: in a few of the document's own words, what the marked number
  measures and whose it is ("revenue of the Education segment", "total company
  revenue", "a charge included in net loss", "non-GAAP operating income").
- is:
  "the figure" when the number is the KPI's own amount, for all of what the
  KPI covers;
  "a part" when it is one segment's, division's, product's, region's or
  customer group's amount, or an item included in or excluded from the KPI
  (a charge, a gain, a component). Under a heading or in a paragraph about
  one segment or business, "revenue" and "operating income" are that
  segment's;
  "a change" when it is how much the KPI rose or fell, or a growth rate, and
  the KPI itself is not a change;
  "another measure" when it measures something else, or another company.
- basis: "non-GAAP" when the number is adjusted, excludes items or is called
  non-GAAP, in the sentence or by the heading or sentence that introduces it;
  "GAAP" when it is called GAAP or reported; otherwise "unstated".
- period: the span the number covers: "a quarter", "a half year", "a full
  year", "nine months" (or any year to date that is not a half), "trailing or
  annualized" (twelve trailing months, a run rate), "a moment in time" (a
  count or balance at a date), or "unclear".
- timing: "result" for a period that has ended, "forecast" for an outlook,
  target or expectation, "hypothetical" for what a figure would have been or
  a forecast that was replaced.

Answer with compact JSON on a single line.

Example:
Heading: Building Products
Before: "...and benefited from higher volumes."
Sentence: "Revenue for this segment decreased 2% to [[$410.5 million]]."
Claim: [[$410.5 million]] is Revenue (the company's total revenue), a result for fiscal 2011 Q2.
{"subject":"revenue of the Building Products segment","is":"a part","basis":"unstated","period":"a quarter","timing":"result"}

Example:
Heading: none
Before: "...announced results for its third quarter."
Sentence: "Net loss was $310 million, which includes [[$95 million]] of restructuring charges."
Claim: [[$95 million]] is Net Income (GAAP net income), a result for fiscal 2019 Q3.
{"subject":"restructuring charges included in net loss","is":"a part","basis":"unstated","period":"a quarter","timing":"result"}

Example:
Heading: none
Before: "...On a non-GAAP basis, gross margin was 41 percent."
Sentence: "Operating income was [[$88 million]], compared to $61 million a year ago."
Claim: [[$88 million]] is Operating Income (GAAP operating income), a result for fiscal 2015 Q1.
{"subject":"non-GAAP operating income of the company","is":"the figure","basis":"non-GAAP","period":"a quarter","timing":"result"}

Example:
Heading: Fourth Quarter Highlights
Before: "..."
Sentence: "Total revenue grew 14% year over year to [[$2.31 billion]]."
Claim: [[$2.31 billion]] is Revenue (the company's total revenue), a result for fiscal 2022 Q4.
{"subject":"total company revenue","is":"the figure","basis":"unstated","period":"a quarter","timing":"result"}

Example:
Heading: none
Before: "...for the nine months ended September 30, 2014:"
Sentence: "Free cash flow of [[$1.9 billion]], up from $1.2 billion."
Claim: [[$1.9 billion]] is Free Cash Flow, a result for fiscal 2014 Q3.
{"subject":"company free cash flow for the nine months","is":"the figure","basis":"unstated","period":"nine months","timing":"result"}
"""


def enabled() -> bool:
    return (os.getenv("KPI_LLM_VERIFY") or "1") != "0"


def marked(quote: str, proposal: llm.Proposal, percent: bool) -> str:
    """The quote with the proposal's numbers in double brackets."""
    spans = []
    for amount in (proposal.value, proposal.low, proposal.high):
        if amount is None:
            continue
        found = locate(Decimal(amount), proposal.scale, quote, percent)
        if found is None:
            continue
        start = found[0]
        end = next((e for s, e, _, _ in number_spans(quote) if s == start), start)
        while start > 0 and quote[start - 1] in "$€£¥-(":
            start -= 1
        tail = quote[end:]
        for word in (" million", " billion", " thousand", " percent", "%", "m", "b"):
            if (
                tail.lower().startswith(word)
                and not tail[len(word) : len(word) + 1].isalpha()
            ):
                end += len(word)
                break
        spans.append((start, end))
    out = quote
    for start, end in sorted(set(spans), reverse=True):
        out = f"{out[:start]}[[{out[start:end]}]]{out[end:]}"
    return out


def _period(proposal: llm.Proposal) -> str:
    if proposal.fiscal_half:
        half = "first" if proposal.fiscal_half == 1 else "second"
        return f"the {half} half of fiscal {proposal.fiscal_year}"
    if proposal.fiscal_quarter:
        return f"fiscal {proposal.fiscal_year} Q{proposal.fiscal_quarter}"
    return f"the full fiscal year {proposal.fiscal_year}"


def prompt(
    company: str,
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    full_text: str,
    document_period: str,
) -> str:
    """The request about one proposal: instructions, then its passage and claim."""
    where = clauses.setting(full_text, proposal.quote)
    at = full_text.find(proposal.quote)
    before = (
        " ".join(full_text[max(0, at - BEFORE_CHARS) : at].split()) if at >= 0 else ""
    )
    heading = where.heading or (llm.heading_before(full_text, at) if at >= 0 else "")
    sentence = marked(proposal.quote, proposal, spec.unit == "percent")
    numbers = sentence[sentence.find("[[") : sentence.rfind("]]") + 2] or "the number"
    if sentence.count("[[") > 1:
        numbers = " to ".join(
            part.split("]]")[0].join(("[[", "]]")) for part in sentence.split("[[")[1:]
        )
    about = f"{spec.label} ({spec.description})" if spec.description else spec.label
    kind = "a result" if proposal.kind == "actual" else "a forecast"
    return (
        INSTRUCTIONS
        + f"\nThe document is from {company} and reports on {document_period}.\n"
        f"Heading: {heading or 'none'}\n"
        f'Before: "...{before}"\n'
        f'Sentence: "{sentence}"\n'
        f"Claim: {numbers} is {company}'s {about}, {kind} for {_period(proposal)}.\n"
    )


def _is_change(spec: llm.KpiSpec) -> bool:
    label = f"{spec.kpi} {spec.label}".lower()
    return any(word in label for word in ("growth", "addition", "change"))


#: Words of a subject that name a part of the company's figure.
_PART = re.compile(
    r"\bsegments?\b|\bdivisions?\b|\bunits?\b|\bbusiness(?:es)?\b|\bregions?\b|"
    r"\bgeograph|\bcountr|\bproducts?\b|\bplatforms?\b|\bservices?\b|\bcharges?\b|"
    r"\bgains?\b|\bincluded\b|\bincludes?\b|\bcomponents?\b|\bportion\b|\bpart\b|"
    r"\bexcluding\b|\bu\.s\.|\binternational\b|\bdomestic\b|\bemea\b|\bapac\b|"
    r"\bamericas\b|\bgroup\b|\bone[- ]time\b|\bitems?\b",
    re.I,
)
_CHANGE = re.compile(
    r"\bchange\b|\bincrease|\bdecrease|\bgrowth\b|\bgrew\b|\bdecline|\bdifference\b|"
    r"\bimprovement\b|\brate of\b",
    re.I,
)
_NON_GAAP = re.compile(r"non-gaap|adjusted|excluding", re.I)
_GAAP = re.compile(r"(?<!non-)\bgaap\b|\breported\b", re.I)
_PERIODS = {
    "nine months": re.compile(
        r"nine months|year[- ]to[- ]date|\bytd\b|first three quarters", re.I
    ),
    "trailing or annualized": re.compile(
        r"trailing|annuali[sz]ed|run[- ]rate|twelve months|ttm", re.I
    ),
    "a full year": re.compile(
        r"full[- ]year|\bannual\b|fiscal year|for the year|\b(?:19|20)\d\d\b(?! q)",
        re.I,
    ),
    "a quarter": re.compile(r"quarter|\bq[1-4]\b|three months", re.I),
}
_FORECAST = re.compile(
    r"expect|forecast|outlook|guidance|target|project|anticipat", re.I
)
_HYPOTHETICAL = re.compile(
    r"would|prior (?:forecast|guidance|projection)|hypothetical", re.I
)


#: A subject that names a segment is a part, whatever the class beside it.
_SEGMENT = re.compile(r"\bsegments?\b|\bdivisions?\b", re.I)


def _without_company(subject: str, company: str) -> str:
    """The subject with the company's own name taken out.

    "income from operations of Meta Platforms, Inc." names the whole
    company; its "Platforms" is not a part.
    """
    for word in re.findall(r"[A-Za-z]{3,}", company):
        # Whole words, with a possessive: "Inc" is not the start of "income".
        subject = re.sub(rf"\b{re.escape(word)}(?:['’]s)?\b", " ", subject, flags=re.I)
    return " ".join(subject.split())


def _names_kpi(spec: llm.KpiSpec, subject: str) -> bool:
    """The subject names the KPI: its pattern, or every word of its label."""
    if spec.matches(subject):
        return True
    # "API tokens processed by Gemini models per minute".
    if clauses.stems(spec.label) <= clauses.stems(subject):
        return True
    # "net income of Broadcom" under a "Non-GAAP Results" heading.
    return llm.is_non_gaap(spec) and spec.matches(f"non-GAAP {subject}")


#: Words after the KPI's name that say where the KPI itself is booked: "TAC
#: included in cost of revenues" is all of TAC.
_SITS_IN = re.compile(
    r"^\W*(?:\w+\W+){0,2}?(?:(?:is|are|was|were)\s+)?(?:included|recorded|reported|"
    r"booked|presented)\s+(?:in|within|as part of)\b",
    re.I,
)


def _where_kpi_sits(spec: llm.KpiSpec, subject: str) -> str:
    """The subject without the words that only say where the KPI is booked."""
    mentions = spec.spans(subject)
    if mentions and _SITS_IN.match(subject[mentions[0][1] :]):
        return subject[: mentions[0][1]]
    return subject


def objection(
    answer: dict[str, Any],
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    company: str = "",
    section: str = "",
) -> Optional[str]:
    """Why the model's description of the number contradicts the proposal.

    The model describes the number (``subject``) before it classifies it, and
    the description is the more reliable of the two: a small model writes
    "net income of the company" and calls it "a part", or "revenue of the
    Information & Media segment" and calls it "the figure". So the subject
    is judged first, by code: one that names a segment is a part, and one
    that does not name the KPI is another measure. A class counts only where
    the subject says why: a part names a charge or a component, a change
    names a change, a basis or a span is named in the subject's own words.
    """
    subject = _without_company(str(answer.get("subject") or "").strip(), company)
    why = str(answer.get("subject") or "").strip()[:80]
    if _SEGMENT.search(subject):
        return f"a part: {why}"
    # A per-share figure is told apart by its unit, and its subject is
    # often the line it is "per share" of: "non-GAAP net income of $6.6B
    # or $3.48 per share".
    if subject and spec.unit != "usd_per_share" and not _names_kpi(spec, subject):
        return f"another measure: {why}"
    what = answer.get("is")
    if what == "a part" and _PART.search(_where_kpi_sits(spec, subject)):
        return f"a part: {why}"
    if what == "a change" and not _is_change(spec) and _CHANGE.search(subject):
        return f"a change: {why}"
    basis = answer.get("basis")
    if basis == "GAAP" and llm.is_non_gaap(spec) and _GAAP.search(subject):
        return f"a GAAP figure: {why}"
    if (
        basis == "non-GAAP"
        and spec.kpi in clauses.GAAP_TWINS
        and _NON_GAAP.search(subject)
        and (section == "non-gaap" or _NON_GAAP.search(proposal.quote))
    ):
        # "Operating margin guidance 37% to 39%" printed above "Adjusted
        # Operating Margin guidance 44% to 46%" is described as adjusted
        # from its neighbour: the sentence or its section must say so.
        return f"a non-GAAP figure: {why}"
    period = answer.get("period")
    if (
        spec.aggregation == "flow"
        and proposal.kind == "actual"
        and not proposal.fiscal_half
    ):
        said = _PERIODS.get(str(period))
        if period == "a full year" and proposal.fiscal_quarter:
            # The span is the one class the model keeps apart reliably.
            return f"a full year's figure: {why}"
        if said is not None and said.search(subject):
            if period in ("nine months", "trailing or annualized"):
                return f"{period}: {why}"
            if period == "a quarter" and not proposal.fiscal_quarter:
                return f"a quarter's figure: {why}"
    timing = answer.get("timing")
    if timing == "hypothetical" and _HYPOTHETICAL.search(subject):
        return f"hypothetical: {why}"
    if timing == "forecast" and proposal.kind == "actual" and _FORECAST.search(subject):
        return f"a forecast: {why}"
    return None


def verify(
    ask: llm.Ask,
    company: str,
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    full_text: str,
    document_period: str,
    stats: Optional[dict[str, int]] = None,
) -> Optional[str]:
    """Why the model, asked again about this one number, rejects it, or None.

    A request that fails rejects nothing: the checks already passed. Nor
    does an answer that is no JSON object ("null", a list), which a server
    that ignores the schema can return and the cache then keeps.
    """
    counts = stats if stats is not None else {}
    counts["verified"] = counts.get("verified", 0) + 1
    try:
        answer = ask(
            prompt(company, proposal, spec, full_text, document_period), SCHEMA
        )
    except llm.ConfigError:
        # A rejected key or an unknown model fails every request: stop.
        raise
    except Exception:  # noqa: BLE001
        answer = None
    if not isinstance(answer, dict):
        counts["failed"] = counts.get("failed", 0) + 1
        return None
    pos = full_text.find(proposal.quote)
    section = llm.section_basis(full_text, pos) if pos >= 0 else ""
    why = objection(answer, proposal, spec, company, section)
    return f"verifier: {why}" if why else None
