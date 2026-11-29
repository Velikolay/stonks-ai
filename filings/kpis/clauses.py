"""What the words around a proposed number say about it.

The model reads a sentence and names a KPI, a period and a number. These
checks read the same sentence and drop what its own words rule out. Each
looks at the KPI's mention nearest the number, or at the clause holding the
number, so that one sentence stating two figures ("Cloud revenue was $4.2
billion, bringing total revenue to $11.0 billion") is judged figure by
figure:

- :func:`part_of_kpi`: the mention is qualified ("AWS segment sales", "Data
  Center revenue", "U.S. commercial revenue", "Lending products"): the
  number is a part of the KPI, not the KPI.
- :func:`forecast_as_result`: a result stated in a sentence that only looks
  ahead ("SoFi now expects $5.04 billion of adjusted net revenue").
- :func:`not_a_period`: a trailing twelve months, an annualized figure or a
  run rate is no fiscal period's flow.
- :func:`wrong_basis`: the clause says "on a GAAP basis" and the KPI is a
  non-GAAP one, or the reverse.

They err toward keeping: a check that cannot find the number or the KPI's
mention says nothing.
"""

from __future__ import annotations

import re
from typing import Optional

from . import llm
from .grounding import locate

#: Words that leave a mention of the KPI meaning the whole: "total revenue",
#: "Q3 net sales", "GAAP income from operations", "record adjusted EBITDA".
NEUTRAL = frozenset(
    """
    total net gross consolidated overall aggregate average reported record
    gaap non-gaap adjusted company company's group worldwide global combined
    quarterly annual full-year full year fiscal first second third fourth
    quarter quarters half q1 q2 q3 q4 h1 h2 fy ytd the our its a an and
    full-time time headcount diluted basic per share
    """.split()
)
#: Words that, right before a mention, make it a part: "segment revenue",
#: "subscription revenue", "Lending products". Capitalized words count as
#: well, unless they are the company's name.
QUALIFIERS = frozenset(
    """
    segment segments business businesses unit division region regional
    international domestic commercial government consumer enterprise cloud
    advertising ads ad subscription subscriptions service services product
    products hardware software platform streaming data center retail wholesale
    online store stores transaction transactions interest fee fees licensing
    gaming automotive energy mobility delivery freight lending
    """.split()
)
_TOKEN = re.compile(r"[\w$€£%][\w.'’&$€£%-]*|[•●○▪■◦,;:()–—]|\s-\s")
#: Where a noun phrase ends, walking back: a bullet, punctuation, a dash
#: (a heading such as "Revenue – Revenue was" ends at it), a number.
_STOP = re.compile(r"^[•●○▪■◦,;:()–—]$|^\s-\s$|^[\d$€£]")
#: A period named as one word: "Q3", "Q3'26", "FY2026", "H1'26", "2026".
_PERIOD_TOKEN = re.compile(
    r"^(?:q[1-4]|h[12]|fy)(?:['’]?\d{2,4})?$|^(?:19|20)\d\d$", re.I
)
#: Words that start a sentence or a clause and never name a part.
_OPENERS = frozenset(
    """
    on in for at by as of during with from to this these that our we its
    their it they he she in after before when while including excluding
    reports reported announces announced posts posted delivers delivered
    achieves achieved raises raised sets set hits
    """.split()
)

_FORWARD = re.compile(
    r"\b(expects?|expected|expecting|anticipates?|anticipated|forecasts?|"
    r"projects?|projected|outlook|guidance|guides?|guiding|targets?|plans? to|"
    r"will be|is expected|are expected|intends?|sees?)\b",
    re.I,
)
_PAST = re.compile(
    r"\b(was|were|grew|rose|fell|increased|decreased|declined|reached|totaled|"
    r"totalled|delivered|generated|surpassed|exceeded|ended|added|achieved|"
    r"had|reports?|reported|posts?|posted|records?|recorded|delivers?|"
    r"achieves?|came in|amounted)\b",
    re.I,
)
_NOT_A_PERIOD = re.compile(
    r"trailing[ -](twelve|12)[ -]months?|\bTTM\b|\bLTM\b|(last|past) (twelve|12) "
    r"months|annuali[sz]ed|run[ -]rate|"
    r"since (launch|inception)|cumulative(ly)?\b",
    re.I,
)
_LAST_TWELVE = re.compile(
    r"trailing[ -](twelve|12)[ -]months?|\bTTM\b|\bLTM\b|"
    r"(last|past) (twelve|12) months",
    re.I,
)
#: Words of a mention's own phrase that set its basis.
_BASIS_WORDS = {"non-gaap": "non-gaap", "adjusted": "non-gaap", "gaap": "gaap"}
#: A basis stated for the whole clause: "on a GAAP basis", "(non-GAAP)".
_STATED_BASIS = re.compile(r"\bon an? (non-)?gaap\b|\((non-)?gaap\)", re.I)


def _tokens_before(text: str, at: int) -> list[str]:
    return [m.group() for m in _TOKEN.finditer(text[:at])]


def _qualifier(text: str, start: int, allowed: frozenset[str]) -> Optional[str]:
    """The word that makes the mention starting at ``start`` a part, if any.

    Walks back over neutral words, the company's name and the KPI's own
    words; the first other word decides. A stop (a bullet, punctuation, a
    dash, a number), an opening word ("On a non-GAAP basis") or a plain
    lower-case word means the mention is the whole. A qualifier word or a
    capitalized word means it is a part ("AWS segment", "Data Center",
    "U.S.", "Lending").
    """
    for token in reversed(_tokens_before(text, start)):
        bare = token.lower().rstrip(".").removesuffix("'s").removesuffix("’s")
        if _STOP.search(token):
            return None
        if bare in allowed and token[:1].isupper() and bare not in NEUTRAL:
            # The KPI's own name capitalized before its mention is a heading
            # ("Revenue Revenue for the third quarter", "Forecast Revenue
            # Q2 revenue of"): what precedes it is another line.
            return None
        if bare in NEUTRAL or bare in allowed or _PERIOD_TOKEN.match(bare):
            continue
        if bare in _OPENERS:
            return None
        if bare in QUALIFIERS or "-" in bare:
            return token
        if token[:1].isupper():
            return token
        return None
    return None


_AFTER = re.compile(r"^\s+(?:in|from|for|of)\s+(?:the\s+)?([A-Z][\w.&-]*)")


def _qualifier_after(text: str, end: int, allowed: frozenset[str]) -> Optional[str]:
    """A part named after the mention: "Revenue in Agents and Infra"."""
    match = _AFTER.match(text[end:])
    if not match:
        return None
    word = match.group(1)
    bare = word.lower().rstrip(".")
    if bare in NEUTRAL or bare in allowed or _PERIOD_TOKEN.match(bare):
        return None
    return word


def _allowed_words(company: str, spec: llm.KpiSpec) -> frozenset[str]:
    """The company's name and the KPI's label: words that never make a part."""
    words = re.findall(r"[a-z0-9&]+(?:-[a-z0-9]+)*", f"{company} {spec.label}".lower())
    generic = {"inc", "corp", "co", "ltd", "the", "llc", "plc", "nv", "de", "new"}
    return frozenset(w for w in words if w not in generic)


def _number_at(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[int]:
    amount = proposal.value if proposal.value is not None else proposal.low
    if amount is None:
        return None
    found = locate(amount, proposal.scale, proposal.quote, spec.unit == "percent")
    return found[0] if found else None


def part_of_kpi(
    proposal: llm.Proposal, spec: llm.KpiSpec, company: str
) -> Optional[str]:
    """Why the number is a part of the KPI, or None.

    The quote's mention of the KPI nearest before the number (else the first
    after it) is judged, and so is the model's own ``measure`` when it names
    the KPI: "Money products" for a sentence whose mention is a bare
    "products".
    """
    if not spec.pattern:
        return None
    words = _allowed_words(company, spec)
    quote = proposal.quote
    at = _number_at(proposal, spec)
    mentions = spec.spans(quote)
    if at is not None and mentions:
        before = [m for m in mentions if m[0] < at]
        nearest = before[-1] if before else mentions[0]
        word = _qualifier(quote, nearest[0], words)
        if word:
            return f'a part of the KPI: "{word} {quote[nearest[0]:nearest[1]]}"'
        word = _qualifier_after(quote, nearest[1], words)
        if word:
            return f'a part of the KPI: "{quote[nearest[0]:nearest[1]]} ... {word}"'
    measure = proposal.measure
    for start, end in spec.spans(measure)[:1]:
        word = _qualifier(measure, start, words)
        if word:
            return f'a part of the KPI: "{word} {measure[start:end]}"'
    return None


def forecast_as_result(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a result is a forecast, or None.

    A forward-looking word before the number ("SoFi now expects $5.04
    billion", "... and $840.0 million of net income" later in that list),
    with no past-tense verb between it and the number, makes the number a
    forecast. A word after the number says nothing about it ("Record Net
    Revenue of $1.4 Billion ... and Raises Full-Year Guidance").
    """
    if proposal.kind != "actual":
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    before = proposal.quote[:at]
    forward = list(_FORWARD.finditer(before))
    if not forward:
        return None
    if _PAST.search(before[forward[-1].end() :]):
        return None
    return "a forecast taken for a result"


#: How far from its number a "trailing twelve months" or "run rate" is read.
_WINDOW = 60


def not_a_period(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a figure belongs to no fiscal period, or None.

    Read in the clause around the number, within 60 characters of it: "an
    outflow of $42.4 billion for the trailing twelve months", "a $184
    billion annualized revenue run rate", "used by 400 million+ customers in
    the last 12 months". A balance (a stock) is only judged on the last
    twelve months' wording; a flow on all of it.
    """
    at = _number_at(proposal, spec)
    if at is None:
        return None
    quote = proposal.quote
    clause = _comma_clause(quote, at)
    offset = quote.rfind(",", 0, at) + 1
    lo, hi = max(0, at - offset - _WINDOW), at - offset + _WINDOW
    window = clause[lo:hi]
    pattern = _NOT_A_PERIOD if spec.aggregation == "flow" else _LAST_TWELVE
    match = pattern.search(window)
    return f'not a period\'s figure: "{match.group()}"' if match else None


def _phrase_basis(text: str, start: int, end: int) -> set[str]:
    """The basis words of a mention's own phrase: "adjusted net income"."""
    found = {
        _BASIS_WORDS[w]
        for w in re.findall(r"non-gaap|adjusted|gaap", text[start:end].lower())
    }
    for token in reversed(_tokens_before(text, start)):
        bare = token.lower()
        if _STOP.search(token) or bare not in NEUTRAL:
            break
        if bare in _BASIS_WORDS:
            found.add(_BASIS_WORDS[bare])
    return found


def _comma_clause(quote: str, at: int) -> str:
    """The part of ``quote`` between the commas around ``at``."""
    start = quote.rfind(",", 0, at) + 1
    end = quote.find(",", at)
    return quote[start : end if end >= 0 else len(quote)]


def wrong_basis(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why the figure's basis is not the KPI's, or None.

    The basis is what the KPI's mention nearest the number says ("adjusted
    net revenue", "GAAP income from operations"), else what the comma clause
    holding the number states ("... was $4.92 and increased 32% on a GAAP
    basis"), which wins. A KPI is non-GAAP when its label says non-GAAP or adjusted; only
    a KPI with a GAAP twin (revenue, operating income, net income, margin) is
    held to GAAP. Nothing said, nothing judged.
    """
    at = _number_at(proposal, spec)
    if at is None:
        return None
    quote = proposal.quote
    basis: set[str] = set()
    for match in _STATED_BASIS.finditer(_comma_clause(quote, at)):
        basis.add("non-gaap" if match.group(1) or match.group(2) else "gaap")
    mentions = spec.spans(quote)
    if not basis and mentions:
        start, end = min(mentions, key=lambda m: min(abs(m[0] - at), abs(m[1] - at)))
        basis = _phrase_basis(quote, start, min(end, start + 40))
    if len(basis) != 1:
        return None
    label = spec.label.lower()
    if ("non-gaap" in label or "adjusted" in label) and basis == {"gaap"}:
        return "a GAAP figure for a non-GAAP KPI"
    if spec.kpi in GAAP_TWINS and basis == {"non-gaap"}:
        return "a non-GAAP figure for a GAAP KPI"
    return None


#: KPIs that are GAAP lines with a non-GAAP twin in the catalog.
GAAP_TWINS = frozenset(
    {"revenue", "operating_income", "net_income", "operating_margin"}
)


def problem(proposal: llm.Proposal, spec: llm.KpiSpec, company: str) -> Optional[str]:
    """The first thing the sentence's words rule out, or None."""
    return (
        forecast_as_result(proposal, spec)
        or not_a_period(proposal, spec)
        or wrong_basis(proposal, spec)
        or part_of_kpi(proposal, spec, company)
    )
