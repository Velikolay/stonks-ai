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
from typing import Any, Optional, Sequence

from . import clauses, llm
from . import names as naming
from .grounding import locate_near, number_spans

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


def marked(
    quote: str,
    proposal: llm.Proposal,
    percent: bool,
    mentions: Sequence[tuple[int, int]] = (),
) -> str:
    """The quote with the proposal's numbers in double brackets.

    A number printed twice is marked where it is nearest a mention of the
    KPI (``mentions``), as the checks read it: in "Net sales (cc) Increase
    3.5% to 4.5% ... Capital expenditures Approximately 3.5% of net sales"
    (Walmart's outlook, one line of a flattened table), the 3.5 of capital
    expenditures, not of net sales.
    """
    spans = []
    for amount in (proposal.value, proposal.low, proposal.high):
        if amount is None:
            continue
        found = locate_near(Decimal(amount), proposal.scale, quote, percent, mentions)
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
    if proposal.months:
        months = {9: "nine"}.get(proposal.months, str(proposal.months))
        return f"the first {months} months of fiscal {proposal.fiscal_year}"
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
    sentence = marked(
        proposal.quote,
        proposal,
        spec.unit == "percent",
        spec.spans(proposal.quote) if spec.pattern else (),
    )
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
_BOTH_BASES = re.compile(
    r"\bgaap and non-gaap\b|\bnon-gaap and gaap\b|\bboth (?:a )?(?:gaap|reported)\b",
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
_TRAILING = re.compile(r"trailing|annuali[sz]ed|run[- ]rate|\bttm\b", re.I)
_FORECAST = re.compile(
    r"expect|forecast|outlook|guidance|target|project|anticipat", re.I
)
_HYPOTHETICAL = re.compile(
    r"would|prior (?:forecast|guidance|projection)|hypothetical", re.I
)


#: A subject that names a segment is a part, whatever the class beside it.
_SEGMENT = re.compile(r"\bsegments?\b|\bdivisions?\b", re.I)


#: Words a subject uses for the whole of a KPI's figure: whose, which span,
#: on what basis, which kind. What a subject says besides these and the
#: KPI's own name says which part or which other measure it is.
_WHOLE = clauses.stems(
    "the of for in on at to by from with and its their this that company "
    "companies corporation consolidated overall entire whole all figure amount "
    "value number level metric measure quarter quarterly year yearly annual "
    "annually fiscal full month three six nine twelve week period end ended "
    "ending first second third fourth half prior previous same last current "
    "latest january february march april may june july august september october "
    "november december gaap non adjusted reported basis stated printed result "
    "guidance forecast outlook expected expectation target range approximately "
    "about around roughly continuing operation total worldwide global globally"
)
#: What a per-share figure's subject names beside it: the line it divides.
_PER_SHARE = clauses.stems("earning income loss share diluted basic attributable")


def _cut_mentions(spec: llm.KpiSpec, text: str) -> str:
    """``text`` with each of the KPI's mentions blanked out. A KPI with no
    pattern is mentioned by all of the text."""
    for start, end in reversed(spec.spans(text)):
        # A mention ends with its word: "advanced technolog" cuts
        # "technologies'" whole, not leaving "ies'".
        while end < len(text) and (text[end].isalnum() or text[end] in "'’"):
            end += 1
        text = f"{text[:start]} {text[end:]}"
    return text


#: Words a filer uses alike for a line's amount.
_TOP_LINE = frozenset({"revenue", "income", "sale"})


def _qualifier(subject: str, spec: llm.KpiSpec) -> set[str]:
    """The subject's words that are neither the KPI's nor ones for its whole.

    "AI semiconductor revenue" leaves {semiconductor}; "net income of the
    company for the quarter" leaves nothing.
    """
    text = _cut_mentions(spec, subject)
    known = _WHOLE | clauses.stems(f"{spec.label} {spec.description or ''}")
    if known & _TOP_LINE:
        # "membership fee revenue" for a KPI described as membership fee
        # income: filers use the words for one line (Costco, issue 573).
        known |= _TOP_LINE
    if spec.unit == "usd_per_share":
        known |= _PER_SHARE
    return clauses.stems(text) - known


#: A region named in a subject: the figure is that region's, unless the
#: subject names the whole as well ("U.S. and international").
_REGION = re.compile(
    # "U.S. GAAP", "US$", "in U.S. dollars" name a basis or a currency.
    r"\bU\.S\.(?!\s*(?:GAAP|dollars?\b|dollar terms))|"
    r"\bUS\b(?!\s*(?:GAAP|\$|dollars?\b|dollar terms))|\b(?:domestic|international|"
    r"north america|latin america|emea|apac|asia[- ]pacific|europe|americas)\b",
    re.I,
)
_HOME = {"us": "domestic"}
_EXCLUDING = re.compile(r"\b(?:excluding|excludes?|before|net of|less)\b", re.I)
_WORLDWIDE = re.compile(r"\b(?:worldwide|global|globally|combined)\b", re.I)


def _region(subject: str, spec: llm.KpiSpec) -> Optional[str]:
    """The one region the subject names and the KPI does not, or None."""
    # "excluding the revaluation of the Visa Europe put option": what is
    # left out of the figure does not make it that region's.
    subject = _EXCLUDING.split(subject, maxsplit=1)[0]
    found = {
        # "U.S. domestic" is one region: the home market.
        _HOME.get(m.group().lower().replace(".", ""), m.group().lower())
        for m in _REGION.finditer(subject)
        # "US" upper case only: "us" is a pronoun.
        if m.group() != "us"
    }
    if len(found) != 1 or _WORLDWIDE.search(subject):
        return None
    region = found.pop()
    own = f"{spec.label} {spec.description or ''}".lower().replace(".", "")
    return (
        None
        if region in own or (region == "domestic" and "us" in own.split())
        else region
    )


#: Words that make a stock's figure a flow: "new members added in 2024".
#: What was added during a period: "net additions", "new members". "new"
#: before a name is a product, not an addition ("views in the new Shorts
#: player").
_ADDED = re.compile(r"(?i:\badd(?:s|ed|ing|itions?)\b)|\b[Nn]ew\b(?!\s+[A-Z])")


#: Words a growth rate's subject uses for when and on which basis, and the
#: name "operating revenue": none says whose revenue it is.
_GROWTH_WORDS = re.compile(
    r"\b(?:change|growth|increase|decrease|decline|rise|fall|grew)\b|"
    r"\byear[- ]over[- ]year\b|\byoy\b|\by/y\b|\b(?:prior|previous)[- ]year\b|"
    r"\bfrom (?:a )?year ago\b|\bnominal(?:ly)?\b|\breported\b|\bgaap\b|"
    r"\boperating(?= revenues?\b)",
    re.I,
)


def _as_growth(subject: str) -> str:
    """A growth rate's subject without its timing and basis words: whose
    figure it is is what is left. Its organic or currency basis is the
    clause check's, so "excluding currency" is no part either."""
    subject = clauses.ORGANIC_BASIS.sub(" ", _GROWTH_WORDS.sub(" ", subject))
    return " ".join(subject.split())


def _without_company(subject: str, company: str, keep: str = "") -> str:
    """The subject with the company's own name taken out.

    "income from operations of Meta Platforms, Inc." names the whole
    company; its "Platforms" is not a part. Words of ``keep``, the KPI's
    label, stay: "Microsoft Cloud gross margin" must still name the KPI
    "Microsoft Cloud Gross Margin".
    """
    kept = {w.lower() for w in re.findall(r"[A-Za-z]{3,}", keep)}
    for word in re.findall(r"[A-Za-z]{3,}", company):
        if word.lower() in kept:
            continue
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
    if "margin" in spec.label.lower():
        # "operating income as a percentage of net revenue" is operating
        # margin, and "Adjusted EBITDA as a percentage of revenue" is the
        # adjusted EBITDA margin.
        for to in ("margin", r"\g<0> margin"):
            as_margin = _AS_SHARE.sub(to, subject)
            if as_margin != subject and spec.matches(as_margin):
                return True
    elif spec.unit != "percent" and _GROSS_MARGIN.search(subject):
        # "GAAP gross margin of the company" for "Gross margin was $263
        # million": an amount called gross margin is gross profit.
        if spec.matches(_GROSS_MARGIN.sub("gross profit", subject)):
            return True
    if _is_change(spec):
        # "year-over-year change in total company revenue", or just
        # "revenue for 2009" for a rate grounding already found printed as
        # a percentage beside the change.
        if spec.matches(f"{subject} growth"):
            return True
    # "net income of Broadcom" under a "Non-GAAP Results" heading.
    return llm.is_non_gaap(spec) and spec.matches(f"non-GAAP {subject}")


_GROSS_MARGIN = re.compile(r"\bgross margin\b", re.I)


def _without_kpi(spec: llm.KpiSpec, subject: str) -> str:
    """The subject with the KPI's own name taken out: its label ("TAC rate
    of the company" is no "rate of" change) and its pattern's words."""
    subject = re.sub(re.escape(spec.label), " ", subject, flags=re.I)
    return _cut_mentions(spec, subject) if spec.pattern else subject


#: Words of a count's mention that say how many, not what.
_HOW_MANY = clauses.stems(
    "million millions billion thousand over more than about nearly"
)


def _names_as_quoted(spec: llm.KpiSpec, subject: str, quote: str) -> bool:
    """The subject uses the words the quote names the KPI with.

    A count's pattern often needs its number ("44 million members"), which
    a description leaves out: "members of the company" names what the
    quote's "over 44 million members" does. Each content word of the
    quote's mention must start a word of the subject ("add" in "added").
    """
    said = clauses.stems(subject)
    for start, end in spec.spans(quote):
        words = clauses.stems(quote[start:end]) - _HOW_MANY - _WHOLE
        if words and all(any(w.startswith(word[:4]) for w in said) for word in words):
            return True
    return False


#: An amount named as a share of revenue is a margin.
_AS_SHARE = re.compile(
    r"\b(?:income|profit|earnings|ebitda)\b(?=.*\bas an? (?:percentage|percent|share|"
    r"proportion) of\b)",
    re.I,
)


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


#: What a figure includes beyond the KPI says nothing about a part of it:
#: "annual revenue guidance including VMware contribution" is the whole.
_INCLUDING = re.compile(r"\s*\b(?:including|inclusive of)\b.*$", re.I)


#: Words that say a figure is part of a larger total, not which part.
_PART_OF = clauses.stems("included includes portion part share total")


def _part_is_the_kpi(subject: str, spec: llm.KpiSpec) -> bool:
    """The subject names the KPI itself, a part of a larger total by name.

    "EUV portion of quarterly net bookings" for EUV Net Bookings, or "Loan
    Platform Business originations included in total loan originations":
    the part words are the KPI's own, and the rest only says it is a part
    of something. "AI semiconductor revenue" for Revenue keeps its part.
    """
    label = clauses.stems(re.sub(r"\([^)]*\)", " ", spec.label))
    words = clauses.stems(subject)
    if not label or not label <= words:
        return False
    own = clauses.stems(spec.label)
    plain = spec.label.lower().replace(".", "")
    for m in _PART.finditer(subject):
        stems = clauses.stems(m.group())
        if not stems:
            # "U.S." stems to nothing: it must be in the KPI's own name.
            if m.group().lower().replace(".", "") not in plain.split():
                return False
        elif not stems <= own | _PART_OF:
            return False
    return not (_qualifier(subject, spec) - _PART_OF)


#: A level a rate's sentence reaches: "grew 13%, on a local currency
#: basis, to $4.7 trillion".
_TO_LEVEL = re.compile(
    r"\d(?:[\d.,]*)\s?(?:%|percent)[^.;]{0,80}?\bto\s*(?:a\s+(?:record\s+)?)?"
    r"[$€£¥]?\s*$",
    re.I,
)


def _level_after_rate(proposal: llm.Proposal, spec: llm.KpiSpec) -> bool:
    """The number is the level a growth rate's sentence reaches, not a change."""
    at = clauses.number_at(proposal, spec)
    return at is not None and bool(_TO_LEVEL.search(proposal.quote[:at]))


_SEGMENT_WORDS = re.compile(
    r"\b(?:the|its|of|for|in|at)?\s*(?:segments?|divisions?|business|region|operations?)\b",
    re.I,
)


#: Words of a subject that say it is the whole company's.
_COMPANY_WIDE = clauses.COMPANY_WIDE


def _heading_names(heading: str, proposal: llm.Proposal) -> bool:
    """The heading over the sentence names the proposal's segment."""
    return bool(heading) and any(
        _without_segment(heading, n) is not None for n in proposal.names()
    )


#: Where a segment's line sits, after its name: "... within MIS".
_WITHIN = re.compile(r"\s+within\s+(?:the\s+)?[\w&'’. -]+$", re.I)


def _without_segment(subject: str, member: str) -> Optional[str]:
    """The subject without the segment's name and the word that says it is
    one, or None when the subject does not name the segment."""
    # A curly apostrophe is a straight one: "Sam’s Club" is "Sam's Club".
    subject = subject.replace("’", "'")
    # Any space between the words, which the statements' labels set as a
    # non-breaking one: "Sam's\xa0Club U.S.".
    words = r"\s+".join(re.escape(w) for w in member.replace("’", "'").split())
    named = re.search(rf"(?<![\w]){words}(?![\w])", subject, re.I)
    if not named:
        return None
    rest = subject[: named.start()] + " " + subject[named.end() :]
    rest = " ".join(_SEGMENT_WORDS.sub(" ", rest).split())
    return re.sub(r"^(?:of|for|in|at|the|'s)\s+|\s+(?:of|for|in|at|the|'s)$", "", rest)


def objection(
    answer: dict[str, Any],
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    company: str = "",
    section: str = "",
    currency: str = "",
    heading: str = "",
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
    subject = str(answer.get("subject") or "").strip()
    why = subject[:80]
    if proposal.member:
        # A segment's figure: its subject names that segment ("comparable
        # sales of the Walmart U.S. segment"), and the rest is judged as a
        # company's subject would be. The segment is found before the
        # company's name is taken out, which may be part of it ("Walmart").
        # The longest name found is the one the subject uses: "membership
        # income of Sam's Club U.S." is Sam's Club's, where taking out
        # "Sam's Club" alone left a region, "U.S.".
        found = [
            rest
            for rest in (_without_segment(subject, n) for n in proposal.names())
            if rest is not None
        ]
        own = min(found, key=len) if found else None
        if own is not None:
            # "global corporate finance revenue within MIS": the segment the
            # line sits in, which makes it no part (issue 780).
            own = _WITHIN.sub("", own)
        if (
            own is None
            and _heading_names(heading, proposal)
            and not _COMPANY_WIDE.search(subject)
        ):
            # The bullet's heading names the segment and the description
            # leaves it out ("membership fee revenue growth" under "Sam's
            # Club U.S."): the heading says whose it is, as the checks read
            # it (:func:`~filings.kpis.clauses.segment_unnamed`).
            own = subject
        if own is None:
            return f"not {proposal.member}: {why}"
        if any(naming.names_in(spec.label, n) for n in proposal.names()):
            # A KPI named after the segment ("Google Cloud Backlog") keeps
            # the name, which is the KPI's; "segment" alone goes.
            subject = " ".join(_SEGMENT_WORDS.sub(" ", subject).split())
        else:
            subject = own
    subject = _without_company(subject, company, spec.label)
    if _SEGMENT.search(subject):
        return f"a part: {why}"
    # A per-share figure is told apart by its unit, and its subject is
    # often the line it is "per share" of: "non-GAAP net income of $6.6B
    # or $3.48 per share".
    if (
        subject
        and spec.unit != "usd_per_share"
        and not _names_kpi(spec, subject)
        and not _names_as_quoted(spec, subject, proposal.quote)
        # "year-over-year revenue growth of the company" for a rate the
        # sentence states "on both a reported and constant currency basis":
        # the clause check already found its basis in the sentence.
        and not (
            spec.kpi.startswith("organic_")
            # Or a preface before it: "all growth rates are on a constant
            # currency basis, unless otherwise noted".
            and (clauses.ORGANIC_BASIS.search(proposal.quote) or currency == "organic")
            and _names_kpi(spec, f"constant currency {subject}")
        )
    ):
        return f"another measure: {why}"
    # The subject without the words that say where the KPI is booked, and,
    # for a growth rate, its timing and basis.
    named = _INCLUDING.sub("", _where_kpi_sits(spec, subject))
    if _is_change(spec):
        named = _as_growth(named)
    if (
        _is_change(spec)
        and subject
        and not spec.matches(subject)
        and _qualifier(named, spec)
    ):
        # Named only as "change in ... revenue": the words besides the KPI's
        # say whose ("change in Moody's Analytics revenue" is a part; "change
        # in total company revenue" is the whole).
        return f"a part: {why}"
    if _region(subject, spec):
        # "U.S. domestic streaming membership base", whatever the class.
        return f"a part: {why}"
    if spec.aggregation == "stock" and _ADDED.search(subject):
        # A count at the period's end is not what was added during it.
        return f"a change: {why}"
    what = answer.get("is")
    if (
        what == "a part"
        and (_PART.search(named) or _qualifier(named, spec))
        and not _part_is_the_kpi(subject, spec)
    ):
        # The class counts when the subject says which part: "AI
        # semiconductor revenue", "currency impact on adjusted EPS".
        return f"a part: {why}"
    if (
        what == "a change"
        and not _is_change(spec)
        and _CHANGE.search(_without_kpi(spec, subject))
        and not _level_after_rate(proposal, spec)
    ):
        # "TAC rate of the company": the KPI's own "rate of" is no change.
        return f"a change: {why}"
    basis = answer.get("basis")
    if (
        basis == "GAAP"
        and llm.is_non_gaap(spec)
        and _GAAP.search(subject)
        # "our GAAP and non-GAAP effective tax rates were 20 percent".
        and not _BOTH_BASES.search(proposal.quote)
    ):
        return f"a GAAP figure: {why}"
    if (
        basis == "non-GAAP"
        and spec.kpi in clauses.GAAP_TWINS
        # "GAAP and non-GAAP tax rates ... are both expected to be 17
        # percent" is both.
        and not _BOTH_BASES.search(proposal.quote)
        and (section == "non-gaap" or _NON_GAAP.search(proposal.quote))
        and (
            (section == "non-gaap" and spec.kpi != "revenue")
            or _NON_GAAP.search(subject)
        )
    ):
        # "Operating margin guidance 37% to 39%" printed above "Adjusted
        # Operating Margin guidance 44% to 46%" is described as adjusted
        # from its neighbour: the sentence or its section must say so. Under
        # a "Non-GAAP Results" heading the class is enough, except for
        # revenue, which is mostly the same on both bases there.
        return f"a non-GAAP figure: {why}"
    if (
        llm.is_non_gaap(spec)
        and basis != "non-GAAP"
        and section != "non-gaap"
        and not _NON_GAAP.search(proposal.quote)
        and not _NON_GAAP.search(subject)
        # "Operating income before special items": the wordings that name a
        # non-GAAP KPI in a sentence state its basis too.
        and not llm.BASIS_CLAUSE.search(proposal.quote)
        and not llm.BASIS_CLAUSE.search(subject)
    ):
        # "Net income ... was $12,610 million, or $28.44 per diluted share"
        # is no non-GAAP figure unless something says it is adjusted: the
        # sentence, its section, or the heading and text the verifier read.
        return f"no non-GAAP basis stated: {why}"
    period = answer.get("period")
    if spec.aggregation == "flow" and proposal.kind == "actual" and proposal.months:
        # A year to date the checks placed: only a quarter the description
        # names, and no year to date, says otherwise.
        # The checks' own words for the span count too: "through the third
        # quarter" names a quarter and is the nine months.
        if (
            period == "a quarter"
            and _PERIODS["a quarter"].search(subject)
            and not _PERIODS["nine months"].search(subject)
            and not clauses.names_nine_months(subject)
        ):
            return f"a quarter's figure: {why}"
    elif (
        spec.aggregation == "flow"
        and proposal.kind == "actual"
        and not proposal.fiscal_half
    ):
        said = _PERIODS.get(str(period))
        if period == "a full year" and proposal.fiscal_quarter:
            # The span is the one class the model keeps apart reliably.
            return f"a full year's figure: {why}"
        if said is not None and said.search(subject):
            if period == "nine months" or (
                period == "trailing or annualized"
                # A fiscal year is twelve months too: only "trailing", a
                # run rate or "annualized" sets a year's figure apart.
                and (proposal.fiscal_quarter or _TRAILING.search(subject))
            ):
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
    aliases: Sequence[str] = (),
    lines: Sequence[str] = (),
) -> Optional[str]:
    """Why the model, asked again about this one number, rejects it, or None.

    ``lines`` name the company's lines, which tell whether the segment is the
    last one named before the sentence (:func:`clauses.named_before`).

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
    currency = llm.preface_basis(full_text, pos) if pos >= 0 else ""
    # The company's tickers name it as well as its name: "AMD's revenue".
    # The heading over the sentence, where it names a segment: a bullet
    # under "Sam's Club U.S." is that segment's.
    heading = (
        llm.segment_heading(
            full_text, proposal.quote, [(proposal.axis, proposal.member)]
        )
        if proposal.member and pos >= 0
        else ""
    )
    if (
        proposal.member
        and not heading
        and clauses.named_before(full_text, proposal.quote, proposal, lines)
    ):
        # A call's speaker named the segment a sentence or two before and
        # nothing since: that name sets the sentence, as a heading would.
        heading = proposal.member
    why = objection(
        answer,
        proposal,
        spec,
        " ".join([company, *aliases]),
        section,
        currency,
        heading,
    )
    return f"verifier: {why}" if why else None
