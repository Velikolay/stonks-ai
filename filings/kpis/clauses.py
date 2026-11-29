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
- :func:`year_to_date`: "for the nine months ended", "Year-to-date, ..."
  makes a flow's figure no quarter.
- :func:`wrong_basis`: the number's own phrase or its clause says GAAP and
  the KPI is a non-GAAP one, or the reverse.
- :func:`another_kpis`: the number's own phrase names another KPI ("as
  consolidated revenue grew 86% to $29.6 billion").
- :func:`counts_something_else`: a count of another noun ("3.8 billion ...
  cards" is not customers).

A number's own phrase (:func:`number_phrase`) is the measure printed right
after it ("$1.7B non-GAAP net income", "$13.7 billion of free cash flow"),
else the words leading to it back to a stop, through a growth rate ("revenue
grew 86% to $29.6 billion").

They err toward keeping: a check that cannot find the number or the KPI's
mention says nothing.
"""

from __future__ import annotations

import re
from typing import Optional, Sequence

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
    full-time time headcount diluted basic per share all-time best highest
    year-to-date year-over-year
    january february march april may june july august september october
    november december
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
    gaming automotive energy mobility delivery freight lending processing
    marketing banking hosting computing networking
    """.split()
)
#: Lower-case nouns and adjectives that name a kind: "transaction",
#: "commission", "international". "-ing" nouns are listed as qualifiers, since
#: "bringing revenue" is a verb.
_COMPOUND = re.compile(r"(?:ions?|al)$")
_SCALE_WORDS = frozenset({"million", "billion", "trillion", "thousand"})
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
    achieves achieved raises raised sets set hits highlights summary overview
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
        if "-" in bare and all(
            part in NEUTRAL or _PERIOD_TOKEN.match(part) for part in bare.split("-")
        ):
            # "third-quarter revenue", "full-year net income".
            continue
        if bare in _OPENERS:
            return None
        if bare in QUALIFIERS or "-" in bare:
            return token
        if token[:1].isupper():
            return token
        if _COMPOUND.search(bare) and bare not in _SCALE_WORDS:
            # "data processing revenue", "commission revenue": a noun
            # naming a kind of the KPI, where "strong revenue" is the whole.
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


_CURRENCY = "$€£¥"
#: A number with the scale and marks printed after it: "$1.7B", "3.8 billion",
#: "100 million+", "86 percent".
_PRINTED = re.compile(
    r"[\d,]*\.?\d+\s?(?:billion|million|thousand|bn|mm|percent|[bmk%](?![a-z]))?\+?",
    re.I,
)
#: The measures a sentence names, for telling which figure is whose.
_MEASURE = re.compile(
    r"(?:diluted )?(?:eps|earnings per (?:diluted )?share)|per (?:diluted )?share|"
    r"net income|operating income|income from operations|operating (?:profit )?"
    r"margin|gross margin|net revenues?|revenues?|net sales|ebitda|"
    r"free cash flow|operating cash flow|cash from operations|capital expenditures",
    re.I,
)
_BASIS = re.compile(r"non-gaap|adjusted|gaap", re.I)


#: What follows a growth rate that leads on to its level: "% to", "% YoY
#: to", " percent from the prior year to".
_RATE_TO = re.compile(r"\s*(?:percent\b)?[^\d$€£;,()]{0,40}?\bto\s*$", re.I)


def _lead(quote: str, at: int) -> tuple[int, int]:
    """Where the words leading to the number at ``at`` are, back to a stop.

    "•GAAP diluted EPS of $2.68" leads with "GAAP diluted EPS of". A growth
    rate leads on to its level: "as consolidated revenue grew 86% to $29.6
    billion" leads with "as consolidated revenue grew 86% to".
    """
    end = at
    while end > 0 and quote[end - 1] in _CURRENCY:
        end -= 1
    start = end
    for token in reversed(list(_TOKEN.finditer(quote[:end]))):
        if _STOP.search(token.group()):
            rest = quote[token.end() : end].lower()
            rate = token.group().endswith("%") or rest.lstrip().startswith("percent")
            if token.group()[:1].isdigit() and rate and _RATE_TO.match(rest):
                start = token.start()
                continue
            break
        start = token.start()
    return start, end


def _trail(quote: str, at: int) -> tuple[int, int]:
    """Where the words after the number at ``at`` are, up to the next stop."""
    printed = _PRINTED.match(quote, at)
    begin = printed.end() if printed else at
    start = end = begin
    for token in _TOKEN.finditer(quote, begin):
        if _STOP.search(token.group()):
            break
        if start == begin:
            start = token.start()
        end = token.end()
    return start, end


_LABEL_HEAD = re.compile(
    r"^(?:of\s+)?(?:(?:the|total|our|gaap|non-gaap|adjusted)\s+)*", re.I
)


def _phrase_span(quote: str, at: int) -> tuple[int, int]:
    """Where the words naming the number at ``at`` are.

    A measure printed right after the number is its label: "$1.7B non-GAAP
    net income", "$13.7 billion of free cash flow". Otherwise the words
    leading to it are: "$6.6B or $3.48 per share" names 3.48 by what came
    before, and so does "$12.1 billion and net income ...".
    """
    start, end = _trail(quote, at)
    trail = quote[start:end]
    head = _LABEL_HEAD.match(trail)
    if _MEASURE.match(trail[head.end() if head else 0 :]):
        return start, end
    return _lead(quote, at)


def number_phrase(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """The words that name the proposal's number: its label after it, else its lead."""
    at = _number_at(proposal, spec)
    if at is None:
        return None
    start, end = _phrase_span(proposal.quote, at)
    return proposal.quote[start:end]


def _basis_in(text: str) -> set[str]:
    return {_BASIS_WORDS[w.lower()] for w in _BASIS.findall(text)}


def wrong_basis(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why the figure's basis is not the KPI's, or None.

    The basis is, in order:

    1. what the number's own phrase says: "GAAP diluted EPS of $2.68",
       "Non-GAAP operating income of $20.1 billion", "$1.7B non-GAAP net
       income";
    2. what the comma clause holding the number states ("... was $4.92 and
       increased 32% on a GAAP basis");
    3. for a non-GAAP KPI, GAAP when the phrase names the measure plainly and
       the sentence names it again as adjusted or non-GAAP: "Diluted EPS
       range of $16.00 to $16.50 and Adjusted Diluted EPS range of ...";
    4. what the KPI's mention nearest the number says ("On a non-GAAP basis,
       ... net income was $3.5 billion").

    A KPI is non-GAAP when its label says non-GAAP or adjusted; only a KPI
    with a GAAP twin (revenue, operating income, net income, margin) is held
    to GAAP. Nothing said, nothing judged.
    """
    at = _number_at(proposal, spec)
    if at is None:
        return None
    quote = proposal.quote
    label = spec.label.lower()
    non_gaap_kpi = "non-gaap" in label or "adjusted" in label
    lo, hi = _phrase_span(quote, at)
    phrase = quote[lo:hi]
    basis = _basis_in(phrase)
    if not basis:
        for match in _STATED_BASIS.finditer(_comma_clause(quote, at)):
            basis.add("non-gaap" if match.group(1) or match.group(2) else "gaap")
    noun = _MEASURE.search(phrase)
    if not basis and non_gaap_kpi and noun:
        other = re.compile(
            rf"(?:non-gaap|adjusted)\W+(?:\w+\W+)?{re.escape(noun.group())}", re.I
        )
        if any(m.end() <= lo or m.start() >= hi for m in other.finditer(quote)):
            basis = {"gaap"}
    mentions = spec.spans(quote)
    if not basis and mentions:
        start, end = min(mentions, key=lambda m: min(abs(m[0] - at), abs(m[1] - at)))
        basis = _phrase_basis(quote, start, min(end, start + 40))
    if len(basis) != 1:
        return None
    if non_gaap_kpi and basis == {"gaap"}:
        return "a GAAP figure for a non-GAAP KPI"
    if spec.kpi in GAAP_TWINS and basis == {"non-gaap"}:
        return "a non-GAAP figure for a GAAP KPI"
    return None


#: KPIs that are GAAP lines with a non-GAAP twin in the catalog.
GAAP_TWINS = frozenset(
    {"revenue", "operating_income", "net_income", "operating_margin"}
)


def another_kpis(
    proposal: llm.Proposal, spec: llm.KpiSpec, others: Sequence[llm.KpiSpec]
) -> Optional[str]:
    """Why the number is another KPI's figure, or None.

    The number's own phrase names another KPI and not this one: "non-GAAP
    operating income growth of 92%, as consolidated revenue grew 86% to
    $29.6 billion" gives revenue's figure, and "resulted in $13.7 billion of
    free cash flow" is not revenue.
    """
    phrase = number_phrase(proposal, spec)
    if not phrase or spec.matches(phrase):
        return None
    own = spec.kpi.removeprefix("non_gaap_")
    for other in others:
        if other.kpi.removeprefix("non_gaap_") == own:
            # "On a non-GAAP basis, ... operating income was $3.9 billion":
            # a twin's name is the basis check's to judge.
            continue
        if other.pattern and other.matches(phrase):
            return f'the number is {other.label}: "{phrase.strip()}"'
    return None


_NINE_MONTHS = re.compile(
    r"\bnine[ -]months?\b|\b9[ -]months?\b|\bfirst three quarters\b", re.I
)
_SIX_MONTHS = re.compile(r"\bsix[ -]months?\b|\b6[ -]months?\b|\bfirst half\b", re.I)
_YEAR_TO_DATE = re.compile(r"\byear[ -]to[ -]date\b|\bYTD\b", re.I)
_A_QUARTER = re.compile(r"\bquarter\b|\bQ[1-4]\b|\bthree[ -]months?\b", re.I)


def year_to_date(
    proposal: llm.Proposal, spec: llm.KpiSpec, after_mention: bool = False
) -> Optional[str]:
    """Why a flow's figure covers more than its period, or None.

    The last period the sentence names before the number decides: "Free cash
    flow for the nine months ended October 31 was $6.8 billion" is no
    quarter and no half, "Year-to-date, ... Free Cash Flow was $2,200
    million" is no second, third or fourth quarter, and six months are only
    a first half. "For the third quarter" after "year-to-date" takes over.

    With ``after_mention`` only the words between the KPI's last mention and
    the number count, which ties the period to that figure in a sentence
    that names several.
    """
    if spec.aggregation != "flow" or proposal.kind != "actual":
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    before = proposal.quote[:at]
    if after_mention:
        mentions = [m for m in spec.spans(before) if m[1] <= at]
        if not mentions:
            return None
        before = before[mentions[-1][1] :]
    named = [
        (match.end(), kind)
        for kind, pattern in (
            ("nine", _NINE_MONTHS),
            ("six", _SIX_MONTHS),
            ("ytd", _YEAR_TO_DATE),
            ("quarter", _A_QUARTER),
        )
        for match in pattern.finditer(before)
    ]
    if not named:
        return None
    _, kind = max(named)
    quarter, half = proposal.fiscal_quarter, proposal.fiscal_half
    if kind == "nine":
        return "a nine-month figure"
    if kind == "six" and half != 1:
        return "a six-month figure"
    if kind == "ytd" and quarter in (2, 3, 4):
        return "a year-to-date figure"
    return None


#: Words after a count that do not name what it counts.
_LINKING = frozenset(
    """
    in at as and or for from to during up compared over across by which who
    with on a an the this last of globally worldwide year quarter versus vs
    more than increase decrease growth year-over-year sequentially
    """.split()
)


def counts_something_else(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a count counts something other than the KPI, or None.

    "customers had issued 3.8 billion Mastercard and Maestro-branded cards"
    counts cards. A count followed by a noun counts that noun; it is the
    KPI's only when the noun is the KPI's ("650 million monthly active
    users"). A count followed by nothing, or by "in", "as", "up", says
    nothing.
    """
    if spec.unit != "count":
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    start, end = _trail(proposal.quote, at)
    words = proposal.quote[start:end].split()
    if not words or words[0].lower().strip(".,") in _LINKING:
        return None
    noun = " ".join(words[:6])
    if spec.matches(noun) or _stems(noun) & _stems(spec.label):
        # "650 million monthly active users" for Gemini App Monthly Active
        # Users: the label's own noun.
        return None
    return f'counts "{noun}"'


def _stems(text: str) -> set[str]:
    """Content words, singular: "Monthly Active Users" -> {monthly, active, user}."""
    words = re.findall(r"[a-z]{3,}", text.lower())
    return {w[:-1] if w.endswith("s") and len(w) > 3 else w for w in words} - {
        "the",
        "and",
        "total",
        "net",
        "new",
        "per",
        "our",
    }


def problem(
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    company: str,
    others: Sequence[llm.KpiSpec] = (),
) -> Optional[str]:
    """The first thing the sentence's words rule out, or None."""
    return (
        forecast_as_result(proposal, spec)
        or not_a_period(proposal, spec)
        or year_to_date(proposal, spec)
        or wrong_basis(proposal, spec)
        or another_kpis(proposal, spec, others)
        or counts_something_else(proposal, spec)
        or part_of_kpi(proposal, spec, company)
    )
