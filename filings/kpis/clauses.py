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
- :func:`not_a_period`: a trailing twelve months, an annualized figure or a
  run rate is no fiscal period's flow, and a result whose clause opens on a
  month or the days into one ("In April, ...", "Through October 21, ...")
  is that month's.
- :func:`year_to_date`: "for the nine months ended", "Year-to-date, ..."
  makes a flow's figure no quarter.
- :func:`wrong_basis`: the number's own phrase or its clause says GAAP and
  the KPI is a non-GAAP one, or the reverse.
- :func:`another_kpis`: the number's own phrase names another KPI ("as
  consolidated revenue grew 86% to $29.6 billion").
- :func:`counts_something_else`: a count of another noun ("3.8 billion ...
  cards" is not customers).
- :func:`a_change`: an amount after "increased" or "rose" is a change, not
  the level.
- :func:`restated_measure`: "constant currency revenues", "revenues,
  excluding hedging effect" restate the KPI another way.
- :func:`year_as_quarter`: a sentence that names a year and no quarter
  ("During the year ended December 31, 2019") is no quarter's figure.
- :func:`earlier_issue`: "higher than the prior guidance range of ..." is a
  forecast issued before, not this document's.
- :func:`growth_basis`: a growth rate's own words say reported, organic or
  sequential; :func:`pro_forma_growth`: or measured from a pro forma period.
- :func:`long_term_target`, :func:`in_points`, :func:`combined_measure`: a
  target for no period, a rate's change in points, the KPI and dividends
  quoted as one figure.

Two helpers read a quote apart from :func:`problem`: :func:`bare_row` (a
table's row lifted as a sentence) and :func:`stated_as_benefit` (a tax rate
stated as a benefit is negative).

A sentence is also read in its :class:`Setting`: the heading above its run
of bullets ("Mobility" makes every bullet under it a part), the bullet it
continues ("• On a non-GAAP basis, ... . Net income was $88 million" is
non-GAAP), a sub-bullet's parent ("• Computing and Graphics segment
revenue ..."), a section heading's basis ("Non-GAAP Results") and the label
its paragraph sits under ("Ratings: Revenue increased 23% ...").

A number's own phrase (:func:`number_phrase`) is the measure printed right
after it ("$1.7B non-GAAP net income", "$13.7 billion of free cash flow"),
else the words leading to it back to a stop, through a growth rate ("revenue
grew 86% to $29.6 billion").

They err toward keeping: a check that cannot find the number or the KPI's
mention says nothing.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from decimal import Decimal
from functools import lru_cache
from typing import Optional, Sequence, cast

from . import grounding, llm
from . import names as naming
from .grounding import locate_near, number_spans

#: Words that leave a mention of the KPI meaning the whole: "total revenue",
#: "Q3 net sales", "GAAP income from operations", "record adjusted EBITDA".
NEUTRAL = frozenset(
    """
    total net gross consolidated overall aggregate average reported record
    gaap non-gaap adjusted company company's group worldwide global combined
    strong solid robust healthy continued
    quarterly annual full-year full year fiscal first second third fourth
    ending
    quarter quarters half q1 q2 q3 q4 h1 h2 fy ytd the our its a an and
    full-time time headcount diluted basic per share all-time best highest
    actual family factory
    results highlights summary
    year-to-date year-over-year y/y yoy q/q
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
    marketing banking hosting computing networking websites website sites
    properties search network other comp comps comparable same-store
    ecommerce e-commerce security
    like-for-like
    """.split()
)
#: Measure words that, capitalized before a mention, end a run-in heading.
_MEASURE_WORDS = frozenset(
    "eps margin margins income revenue revenues expenses sales earnings".split()
)
#: Lower-case nouns and adjectives that name a kind: "transaction",
#: "commission", "international". "-ing" nouns are listed as qualifiers, since
#: "bringing revenue" is a verb.
_COMPOUND = re.compile(r"(?:ions?|al)$")
_SCALE_WORDS = frozenset({"million", "billion", "trillion", "thousand"})
_TOKEN = re.compile(
    r"[\w$€£%][\w.'’&$€£%/-]*|[" + grounding.BULLETS + r",;:()–—]|\s-\s"
)
#: Where a noun phrase ends, walking back: a bullet, punctuation, a dash
#: (a heading such as "Revenue – Revenue was" ends at it), a number.
_STOP = re.compile(r"^[" + grounding.BULLETS + r",;:()–—]$|^\s-\s$|^[\d$€£]")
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

#: A balance's wording for no fiscal period: "in the last 12 months".
_LAST_TWELVE = re.compile(
    r"trailing[ -](twelve|12)[ -]months?|\bTTM\b|\bLTM\b|"
    r"(last|past) (twelve|12) months",
    re.I,
)
#: A flow's: the last twelve months, an annualized figure, a run rate.
_NOT_A_PERIOD = re.compile(
    rf"{_LAST_TWELVE.pattern}|annuali[sz]ed|run[ -]rate|"
    r"since (launch|inception)|cumulative(ly)?\b|"
    # "almost 700 vehicles per week": a rate, not the quarter's count.
    r"\b(?:per|a|each) (?:week|day)\b",
    re.I,
)
#: A retailer's month: "For the four-week reporting month of February, ...
#: the Company reported net sales of $10.21 billion" is no quarter's figure.
_REPORTING_MONTH = re.compile(
    r"\b(?:four|five|4|5)[- ]week (?:reporting |retail )?month\b|"
    r"\b(?:reporting|retail) month\b|\bfor the month of\b",
    re.I,
)
_MONTHS = (
    "january february march april may june july august september october "
    "november december"
).split()
#: A clause that opens on a month or the days into one: "In April, processed
#: transactions posted growth of 12%", "Through October 21, cross-border
#: volume ... grew 13%", "And more recently, in April through the 14th, ...".
_MONTH_OPENING = re.compile(
    r"(?:^|[,;:.]\s*|[" + grounding.BULLETS + r"]\s*)"
    r"(?:in|through|during)\s+(?:the\s+month\s+of\s+)?"
    r"(?P<month>" + "|".join(_MONTHS) + r")"
    r"(?:\s+(?P<day>\d{1,2})(?:st|nd|rd|th)?)?(?:,?\s+(?:19|20)\d\d)?"
    r"(?:\s+through\s+the\s+\d{1,2}(?:st|nd|rd|th)?)?,",
    re.I,
)
#: The last day of each month; February's in either year.
_MONTH_END = dict(zip(_MONTHS, (31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31)))


def _opening_month(quote: str, at: int) -> Optional[re.Match[str]]:
    """The last clause before ``at`` that opens on a month or part of one.

    A month's last day closes a quarter or a year as often as a month
    ("Through June 30, ..."), so it is no month here.
    """
    found = None
    for match in _MONTH_OPENING.finditer(quote[:at]):
        day = match.group("day")
        last = _MONTH_END[match.group("month").lower()]
        if day and int(day) >= last:
            continue
        found = match
    return found


#: A longer period named after it takes the figure back.
_LONGER_PERIOD = re.compile(
    r"\bquarter\b|\bfiscal year\b|\byear[- ]to[- ]date\b|"
    r"\b\w+(?:-\w+)?[- ]weeks?\b(?! (?:reporting |retail )?month)",
    re.I,
)
#: Words of a mention's own phrase that set its basis.
_BASIS_WORDS = {"non-gaap": "non-gaap", "adjusted": "non-gaap", "gaap": "gaap"}
#: A basis stated for the whole clause: "on a GAAP basis", "(non-GAAP)".
_STATED_BASIS = re.compile(r"\bon an? (non-)?gaap\b|\((non-)?gaap\)", re.I)
_ON_BASIS = r"on an? (non-)?gaap basis"
#: The basis printed right after a number: "$89 million on a GAAP basis".
_BASIS_AFTER = re.compile(_ON_BASIS + r"\b", re.I)
#: A sentence that opens on its basis: "On a non-GAAP basis, ...".
_OPENING_BASIS = re.compile(r"\W*" + _ON_BASIS + ",", re.I)
#: A sentence that opens on an adjustment: "Adding back the deferred
#: revenue, ...".
_OPENING_ADJUSTED = re.compile(r"\W*(?:after )?adding back\b[^,.;]*,", re.I)


def _stated(match: re.Match[str]) -> str:
    """The basis a match of one of the patterns above states: its
    "non-" group matched or not."""
    return "non-gaap" if any(match.groups()) else "gaap"


#: A verb with a hyphenated prefix: "over-forecasted", "under-delivered".
_PREFIXED_VERB = re.compile(r"^(?:over|under|re|out|mis)-[a-z]+(?:ed|ing)$")


def _tokens_before(text: str, at: int) -> list[str]:
    return [m.group() for m in _TOKEN.finditer(text[:at])]


def _bare(token: str) -> str:
    """A token as the word lists hold it: "Moody's" -> "moody", "U.S." -> "u.s"."""
    return token.lower().rstrip(".").removesuffix("'s").removesuffix("’s")


#: A short name in parentheses right before a mention: "(RD&A) revenue".
_ABBREVIATION_BEFORE = re.compile(r"\(([A-Z][A-Z&]{1,5})\)\s*$")
#: Abbreviations in parentheses that say a basis or a span, not a segment.
_NOT_SEGMENTS = frozenset("gaap ifrs usd us yoy qoq ytd ltm ttm fx cc eps".split())


def _segment_abbreviation(
    text: str, start: int, allowed: frozenset[str]
) -> Optional[str]:
    """A segment's short name in parentheses right before the mention at
    ``start``, or None.

    A basis or span ("(GAAP)", "(YoY)") is none, and neither is a ticker after
    the company's own name: in "Moody's Corporation (MCO) revenue" every
    capitalized word before it is the company's, while "Moody's Investors
    Service (MIS) revenue" names a segment.
    """
    found = _ABBREVIATION_BEFORE.search(text[:start])
    if found is None or _bare(found.group(1)) in allowed | _NOT_SEGMENTS:
        return None
    name = []
    for token in reversed(_tokens_before(text, found.start())[-4:]):
        if not token[:1].isupper():
            break
        name.append(_bare(token))
    if name and all(w in allowed for w in name):
        return None
    return found.group(1)


def _qualifier(text: str, start: int, allowed: frozenset[str]) -> Optional[str]:
    """The word that makes the mention starting at ``start`` a part, if any.

    Walks back over neutral words, the company's name and the KPI's own
    words; the first other word decides. A stop (a bullet, punctuation, a
    dash, a number), an opening word ("On a non-GAAP basis") or a plain
    lower-case word means the mention is the whole. A qualifier word or a
    capitalized word means it is a part ("AWS segment", "Data Center",
    "U.S.", "Lending").
    """
    if start > 0 and text[start - 1].isalpha():
        # "Cash Flow and Capital StructureNet cash generated": a run-in
        # heading glued onto the sentence's first word names no part.
        return None
    abbreviation = _segment_abbreviation(text, start, allowed)
    if abbreviation:
        # "Research, Data and Analytics (RD&A) revenue": the segment's short
        # name in parentheses right before the line.
        return abbreviation
    tokens = _tokens_before(text, start)
    for i in range(len(tokens) - 1, -1, -1):
        token = tokens[i]
        # "Maestro-branded cards" splits as "Maestro-" before the mention.
        bare = _bare(token).rstrip("-")
        if (
            _NAME_NUMBER.fullmatch(token)
            and i > 0
            and tokens[i - 1][:1].isupper()
            and not _PERIOD_TOKEN.match(_bare(tokens[i - 1]))
            and _bare(tokens[i - 1]) not in _BEFORE_A_COUNT
        ):
            # "Dynamics 365 revenue", "Xbox 360 sales": the number is part of
            # the product's name, which the word before it decides.
            continue
        if _STOP.search(token):
            return None
        if bare == "total":
            # "Cash Total revenue grew 65%": "total" names the whole, and
            # what precedes it is a heading run into the sentence.
            return None
        if token[:1].isupper() and bare in _MEASURE_WORDS:
            # "Net Income and EPS GAAP net income was": a run-in heading.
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
        if _PREFIXED_VERB.match(bare):
            # "we over-forecasted global net additions": a verb.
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


#: Words that open a sentence before a count, not a name: "About 365
#: customers", "Over 100 partners".
_BEFORE_A_COUNT = frozenset(
    "about over nearly almost approximately roughly around more some only "
    "with to of by and the we our".split()
)
#: A short whole number that can be part of a name ("365", "360"), but not
#: a year ("2026"), which ends the walk as any number does.
_NAME_NUMBER = re.compile(r"(?!(?:19|20)\d\d$)\d{1,4}")

#: "of" is left out: after a mention it names the amount ("net income of EUR
#: 432 million") or what is counted ("3 billion hours of TV shows").
#: A run of capitalized words: "Agents and Infra" stops at "and".
_CAPITALIZED_RUN = r"([A-Z][\w.&’'-]*(?:\s+[A-Z][\w.&’'-]*)*)"
_AFTER = re.compile(r"^\s+(?:in|from|for|at)\s+(?:the\s+)?" + _CAPITALIZED_RUN)
#: A capitalized run after a figure that names whose it is: "$219.7 million
#: for the Business-to-Business Group", "6% to 8% at McGraw-Hill Education".
_FOR_NAMED = re.compile(r"\b(?:for|at)\s+(?:the\s+)?" + _CAPITALIZED_RUN)
#: Words after a capitalized run that make it a time: "the Christmas
#: quarter", "the Holiday season".
_A_TIME_AFTER = re.compile(
    r"^\s+(?:quarter|period|season|year|half|months?|weeks?)\b", re.I
)
#: A currency printed before an amount: "EUR 1,529", "NT$546.73", "US$ 1.2".
_CURRENCY_AHEAD = re.compile(r"^\$?\s?[\d.,]")


#: Whose the counted users are, after the mention: "monthly active users of
#: our AI features" counts a product's users, not the company's.
_OF_OURS = re.compile(r"^\s+of\s+(?:our|its|their)\s+" + _CAPITALIZED_RUN)


def _qualifier_after(text: str, end: int, allowed: frozenset[str]) -> Optional[str]:
    """A part named after the mention: "Revenue in Agents and Infra"."""
    match = _AFTER.match(text[end:]) or _OF_OURS.match(text[end:])
    if not match:
        return None
    if _CURRENCY_AHEAD.match(text[end + match.end() :]):
        return None
    return _named_part(match.group(1), text[end + match.end() :], allowed)


#: Capitalized words of a span or a basis, not of a part: "for the Three
#: Months Ended", "at Constant Currency".
_RUN_WORDS = frozenset(
    """
    three six nine twelve months month weeks week ended ending period periods
    year years constant currency currencies basis exchange rates
    """.split()
)


def _named_part(run: str, after: str, allowed: frozenset[str]) -> Optional[str]:
    """The first word of a capitalized run that is no part of the company's
    name or a time: "Moody’s Investors Service" gives "Investors", "Moody’s
    Corporation" and "Fiscal 2024" nothing."""
    if _A_TIME_AFTER.match(after):
        return None
    for word in run.split():
        bare = _bare(word)
        if (
            bare in NEUTRAL
            or bare in _RUN_WORDS
            or bare in allowed
            or _PERIOD_TOKEN.match(bare)
            or bare in _OPENERS
        ):
            continue
        return word
    return None


def _named_after_number(quote: str, at: int, allowed: frozenset[str]) -> Optional[str]:
    """A part named after the number in its clause: "increased 3.5% to
    $219.7 million for the Business-to-Business Group"."""
    stop = re.search(r"[,;]\s|\.\s|\.$|\(", quote[at:])
    clause = quote[at : at + stop.start()] if stop else quote[at:]
    for match in _FOR_NAMED.finditer(clause):
        # "for Model S development" says what a figure was spent on; a
        # part is named as one: "for the Business-to-Business Group".
        if not _PART_NOUN.search(match.group(1)):
            continue
        word = _named_part(match.group(1), clause[match.end() :], allowed)
        if word:
            return word
    return None


#: The noun that names a run as a part of the company.
_PART_NOUN = re.compile(
    r"\b(?:Group|Segment|Division|Business|Unit)s?$|\b(?:Groups?|Segments?|"
    r"Divisions?|Business(?:es)?)\b",
)


#: Words of a company's legal name: "Moody’s Corporation revenue" is the
#: whole company's.
_LEGAL_FORMS = frozenset(
    "corporation incorporated company inc corp holdings limited ltd plc".split()
)


#: Words that join a name's parts or qualify a measure, and say nothing of
#: what it names: "and", "ex" in "ex-TAC", "non" in "non-GAAP".
_CONNECTORS = frozenset("of for in on to from with by vs ex non excluding".split())


def _measure_words(spec: llm.KpiSpec) -> frozenset[str]:
    """The words of the KPI's label that name what it measures: not a
    neutral word, a connector or a legal form, and each plural also as its
    singular. A line that shares one is the KPI's own line; "and" in both
    names says nothing."""
    words = set(re.findall(r"[a-z0-9&]+", spec.label.lower()))
    words -= NEUTRAL | _CONNECTORS | _LEGAL_FORMS
    return frozenset(words | {w[:-1] for w in words if w.endswith("s") and len(w) > 3})


def _allowed_words(company: str, spec: llm.KpiSpec) -> frozenset[str]:
    """The company's name and the KPI's label: words that never make a part.

    A name filed as "MOODYS CORP" also allows "Moody's", read as "moody".
    """
    words = re.findall(r"[a-z0-9&]+(?:-[a-z0-9]+)*", f"{company} {spec.label}".lower())
    generic = {"inc", "corp", "co", "ltd", "the", "llc", "plc", "nv", "de", "new"}
    kept = {w for w in words if w not in generic}
    # "Maestro-branded Cards" also allows "Maestro" and "branded", as a
    # sentence splits them.
    kept |= {part for w in kept if "-" in w for part in w.split("-") if part}
    if "comparable" in kept:
        # A comparable-sales KPI's own sentences say "comp sales".
        kept |= {"comp", "comps"}
    return frozenset(
        kept | {w[:-1] for w in kept if w.endswith("s") and len(w) > 3} | _LEGAL_FORMS
    )


_BULLETS = grounding.BULLETS
_SUB_BULLETS = "○▪◦"
#: The longest bullet the heading search passes over.
_BULLET_REACH = 400

#: Heading words that say where a section is, not which part it covers.
HEADING_WORDS = frozenset(
    """
    results highlights financial financials summary outlook overview guidance
    table contents
    business performance continued key metrics operating information selected
    and of for the update recent developments other operational corporate
    company consolidated quarterly annual statements statement data platform
    capital return returns allocation cash flow flows balance sheet liquidity
    dividend dividends share shares repurchase repurchases buyback buybacks
    shareholder shareholders stockholder stockholders letter letters
    """.split()
)


@dataclass(frozen=True)
class Setting:
    """Where a sentence sits: the heading above its bullets, and the bullet."""

    #: A short capitalized heading right before the run of bullets the
    #: sentence belongs to ("Mobility", "Computing and Graphics").
    heading: str = ""
    #: The bullet text before the sentence, when the sentence is not the
    #: bullet's first ("• On a non-GAAP basis, operating income was $103
    #: million ... ." before "Net income was $88 million"), or the parent
    #: bullet of a sub-bullet.
    carry: str = ""
    #: The carry is a sub-bullet's parent bullet.
    parent: bool = False
    #: The basis a section heading sets ("Non-GAAP Results"): "gaap",
    #: "non-gaap" or "".
    section: str = ""
    #: The label that opens the sentence's paragraph, or the paragraph
    #: before it: "S&P Dow Jones Indices" in "S&P Dow Jones Indices: ... .
    #: / Revenue increased 4% to $270 million".
    label: str = ""
    #: "organic" when a preface before the sentence puts growth rates on a
    #: constant-currency basis unless noted (:func:`llm.preface_basis`).
    currency: str = ""
    #: The column heading that names the period of the bullets the sentence
    #: is one of: "Year-to-Date 2022" in a two-column layout.
    column: str = ""


def _heading_run(text: str) -> str:
    """The capitalized words a text ends with: "... (continued) Mobility".

    A line that is all capitalized words is a heading of its own, and the
    line before it is not part of it: "... Walmart Connect in the U.S.\nFull
    Year Highlights" (Walmart's Q4 releases) is "Full Year Highlights". A
    line before that is all capitalized words too is the heading's first
    half: "Walmart\nInternational" in a plain-text exhibit.
    """
    head, sep, last = text.rpartition("\n")
    if sep and head.strip():
        own = _heading_run(last)
        previous = head.rstrip().rpartition("\n")[2]
        wrapped = previous.strip() and _heading_run(previous) == " ".join(
            previous.split()
        )
        if own and own == " ".join(last.split()) and not wrapped:
            return own
    words: list[str] = []
    for token in reversed(text.split()[-8:]):
        if re.fullmatch(r"[A-Z][\w&’'.-]*", token) or (
            words and token in ("and", "&", "of")
        ):
            words.insert(0, token)
            continue
        break
    while words and words[0] in ("and", "&", "of"):
        words.pop(0)
    return " ".join(words) if len(words) <= 5 else ""


def _starts_section(seg: str, heading: str) -> bool:
    """The heading follows the end of a sentence: "... amd.com. 2011 Annual
    Results", not "... Fiscal Year 2026 Financial Results"."""
    before = seg[: len(seg) - len(heading)].rstrip()
    before = re.sub(r"\s*(?:19|20)\d\d$", "", before)
    return not before or before[-1] in ".!?:"


#: A period that ends an abbreviation, not a sentence: "Walmart U.S.".
_ABBREVIATION_END = re.compile(r"(?:\b[A-Z]\.){2,}$|\b(?:Inc|Corp|Co|Ltd)\.$")


def _own_short_line(seg: str, heading: str) -> bool:
    """The heading is a short line of its own: "Sam's Club U.S." between a
    segment's table and its bullets, which no title is. A PDF's text runs
    the table, the name and the bullets into one line, so a short name
    right after a table's last figure is one too: "... Operating income
    (cc)1 $1.3 $1.2 $0.1 5.7% Walmart International • Growth in net sales"
    (Walmart's releases as PDFs)."""
    before = seg[: len(seg) - len(heading)].rstrip(" \t")
    if len(heading.split()) > 4:
        return False
    if before.endswith("\n"):
        return True
    return bool(_TABLE_END.search(before)) and not _DATE_END.search(before)


#: A table row's last cells: two figures or marks at least, "$0.1 5.7%",
#: "(0.3%) NP". One figure is a title's: "... Authorizes New $5.0 Billion
#: Share Repurchase Program", "... Fiscal Year 2026 Financial Results".
_CELL_END = r"(?:[$(]*\d[\d.,]*%?\)?|NP|NM|n/?m)"
_TABLE_END = re.compile(rf"(?:^|\s){_CELL_END}\s+{_CELL_END}$")
#: A date's day and year, which read as two cells: "... for the Quarter
#: Ended December 31, 2025 Financial Highlights" is a title's.
_DATE_END = re.compile(
    r"\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)[a-z]*\.?"
    r"\s+\d{1,2},?\s+(?:19|20)\d\d$",
    re.I,
)


def setting(full_text: str, quote: str, reach: int = 1500) -> Setting:
    """The heading and the bullet a quoted sentence sits in."""
    pos = full_text.find(quote)
    if pos < 0:
        return Setting()
    window = full_text[max(0, pos - reach) : pos]
    marks = [i for i, ch in enumerate(window) if ch in _BULLETS]
    first = quote.lstrip()[:1]
    carry = ""
    if first in _SUB_BULLETS:
        parents = [i for i in marks if window[i] not in _SUB_BULLETS]
        if parents and len(window) - parents[-1] <= 800:
            carry = window[parents[-1] :]
    elif first not in _BULLETS and marks:
        # A bullet's sentences run on one line, however long: its fourth
        # ("Diluted earnings per share was $0.08") is as much "On a non-GAAP
        # basis" as its second. That needs a bullet that opens its line: a
        # PDF page is one line, and there only a near bullet counts.
        bullet = window[marks[-1] :]
        opens_line = marks[-1] == 0 or window[marks[-1] - 1] == "\n"
        if len(bullet) <= 400 or (opens_line and "\n" not in bullet):
            carry = bullet
    heading = ""
    # A sentence outside the bullets (no bullet of its own, none it carries
    # on) is under no heading of theirs: Walmart's FY2020 Q3 release PDF
    # runs its "About Walmart" paragraph on after the bullets of the page
    # before, headed "U.S." (issue 527).
    starts = (
        []
        if first not in _BULLETS and not carry
        else marks[-8:] + ([len(window)] if first in _BULLETS else [])
    )
    passed = False
    for b in reversed(starts):
        seg = window[:b].rstrip()
        above = _above_period_lines(seg)
        if above:
            heading = above
            break
        if not seg or seg[-1].isdigit():
            continue
        if seg[-1] in ".!?;:%)" and not _ABBREVIATION_END.search(seg):
            continue
        heading = _heading_run(seg)
        before = [m for m in marks if m < b]
        if (
            heading
            and before
            and b - before[-1] <= _BULLET_REACH
            and "\n" in window[before[-1] : b]
            and "\n" not in window[before[-1] : b].rstrip()
            and len(window[before[-1] + 1 : b].split()) - len(heading.split()) >= 3
        ):
            # The tail is the bullet's own line, a sentence ending in names
            # ("•Growth in net sales cc1 of 10.7% led by Walmex, China and
            # Flipkart"): the heading is above the run, also past a
            # sub-bullet that ends in a figure ("◦... will benefit growth for
            # Q4"). A bullet that is little more than the name is a name over
            # the sub-bullets under it ("•Sam's Club U.S." over "◦Comp sales
            # grew 6%"), and heads them.
            heading = ""
            passed = True
            continue
        if (
            heading
            and passed
            and not _starts_section(seg, heading)
            and not _own_short_line(seg, heading)
        ):
            # Past a run of bullets, a capitalized tail is more often the
            # document's title ("... Announces Third Quarter Fiscal Year
            # 2026 Financial Results and Quarterly Dividend") than a heading.
            heading = ""
            break
        if heading or not before or b - before[-1] > _BULLET_REACH:
            break
        passed = True
        # The text before is a bullet that ends without a full stop ("• AMD
        # revenue $6.57 billion, flat year-over-year"): the heading is above
        # the run.
    column, over = _columns_above(full_text, pos, first)
    if over and (not heading or _is_period_line(heading)):
        # Under a later column, the bullets before are the earlier column's,
        # and the period line above them is no heading.
        heading = over
    return Setting(
        heading,
        carry,
        first in _SUB_BULLETS and bool(carry),
        llm.section_basis(full_text, pos),
        _paragraph_label(full_text, pos),
        llm.preface_basis(full_text, pos),
        column,
    )


def line_title(full_text: str, pos: int) -> str:
    """The title a line of bullets opens with, where it opens with one.

    A slide read as HTML is one line: its title, then its bullets, "Sam's
    Club - quarterly financial highlights Sales • Comp sales1 increased
    0.3% ... • eCommerce sales increased approximately 28%" (Walmart's decks
    to FY2021). The words before the line's first bullet head every bullet
    on it. A title of more than ten words, or one that prints a figure or
    ends a sentence, is a paragraph or a document's title, not a heading.
    A PDF prints the slide's page number in it ("... highlights 16 Sales");
    one that puts the title last on the page is :func:`closing_title`.
    """
    start = full_text.rfind("\n", 0, pos) + 1
    # The sentence's own bullet counts: the first bullet on the line.
    line = full_text[start : pos + 1]
    first = next((i for i, ch in enumerate(line) if ch in _BULLETS), -1)
    if first < 0:
        return ""
    if first <= 0:
        return ""
    # A PDF runs a slide's title on after the page before ("... six days in
    # Q4 in FY25. 14 Walmart International net sales • Sales growth ..."):
    # the title is what follows that page's last sentence and number.
    lead = line[:first]
    ended = list(re.finditer(r"[.!?)]\s+(?=(?:\d{1,3}\s+)?[A-Z])", lead))
    return _slide_title(lead[ended[-1].end() :] if ended else lead)


def closing_title(full_text: str, pos: int) -> str:
    """The slide title a PDF page's text closes with, after the bullets it
    heads: "... affected certain markets. Walmart International - quarterly
    financial highlights" (Walmart's deck PDFs, read by pypdf), or ""."""
    start = full_text.rfind("\n", 0, pos) + 1
    if not any(ch in _BULLETS for ch in full_text[start : pos + 1]):
        return ""
    first = min(i for i in range(start, pos + 1) if full_text[i] in _BULLETS)
    if _TABLE_ROW.search(full_text[start:first]):
        # A table's row before the bullets is a release's page, whose text
        # can close on the next section's heading ("... • eCommerce sales
        # grew 22%. Walmart International"); a slide states its figures in
        # words ("Gross profit $7.8 billion, +12.3%").
        return ""
    end = full_text.find("\n", pos)
    rest = full_text[pos : end if end >= 0 else len(full_text)]
    # A slide whose last line is a figure closes on its title and page
    # number: "... Inventory +2.9% Walmart U.S. 12" (Walmart's FY26 Q4
    # deck, issue 600). The title may end on an initialism's stop.
    footer = _FOOTER.search(rest)
    if (
        footer
        and len(footer.group(1).split()) <= 6
        and not re.search(r"\d|[!?:;]|\.\s+[a-z]", footer.group(1))
    ):
        return footer.group(1)
    closing = re.search(r"[.!?]\s+([^.!?\n•]+?)\s*$", rest)
    return _slide_title(closing.group(1)) if closing else ""


#: A slide's title and page number after the page's last figure.
_FOOTER = re.compile(r"(?:\d|%|\))\s+([A-Z][^\n•]{0,60}?)\s+\d{1,3}\s*$")


#: Two of a table row's cells side by side: "$100.1 $95.2", "5.7% NP".
_TABLE_ROW = re.compile(rf"(?:^|\s){_CELL_END}\s+{_CELL_END}(?=\s|$)")

#: A page number a PDF prints beside a slide's title: "... highlights 16 Sales".
_PAGE_NUMBER = re.compile(r"(?<!\S)\d{1,3}(?!\S)")


def _slide_title(text: str) -> str:
    """``text`` as a slide's title, or "": capitalised, at most ten words,
    no figure but a page number, and no sentence's end."""
    title = text.strip()
    if len(_PAGE_NUMBER.findall(title)) == 1:
        title = " ".join(_PAGE_NUMBER.sub(" ", title).split())
    if (
        not title[:1].isupper()
        or len(title.split()) > 10
        or re.search(r"\d|[.!?:;]$|[.!?] ", title)
        # A table's caption: "US$ in millions, except percentages".
        or re.search(r"\$|\bin (?:thousands|millions|billions)\b", title, re.I)
    ):
        return ""
    return title


#: How far back a column's heading is looked for, over its bullets only.
COLUMN_REACH = 20000


def _columns_above(full_text: str, pos: int, first: str) -> tuple[str, str]:
    """The period line over the run of bullets a sentence is one of, and
    the section heading over the columns, or "" for either.

    A two-column layout read one column after another
    (:func:`filings.documents.text.html_text`) prints the section's name,
    then each period's heading over its bullets: "Moody’s Analytics (MA)",
    "Second Quarter 2022", its bullets, "Year-to-Date 2022", its bullets.
    The lines between a bullet and its column's heading are bullets only,
    however many; the section's name is above the first column. A page
    number between is passed over.
    """
    start = full_text.rfind("\n", 0, pos) + 1
    own = full_text[start:pos].lstrip()[:1]
    if not (first and first in _BULLETS) and not (own and own in _BULLETS):
        return "", ""
    column = ""
    above = full_text[max(0, start - COLUMN_REACH) : start].split("\n")
    for line in reversed(above):
        line = line.strip()
        if not line or line.isdigit() or line[0] in _BULLETS:
            continue
        if _is_period_line(line) and len(line) <= 40:
            # The nearest is the sentence's column; earlier ones and their
            # bullets are the columns before it.
            column = column or line
            continue
        return column, (line if column and _section_name(line) else "")
    return column, ""


#: A paragraph that opens on a label: "Ratings: Revenue increased 23%",
#: "Standard & Poor’s Ratings Services 2015: Revenue decreased 1%".
_RUN_IN_LABEL = re.compile(
    r"([A-Z][\w&’'.-]*(?:\s+(?:[A-Z&][\w&’'.-]*|and|of|the|\([A-Z]+\))){0,6}?)"
    r"(?:\s+(?:19|20)\d\d)?:\s+\S"
)
#: A run-in label that is an editor's aside, not what the paragraphs below
#: are about: blog.google opens each CEO post on "Editor’s Note:".
_EDITORIAL_LABEL = re.compile(
    r"(?:editor[’']?s?\s+)?note|update|disclaimer|source|correction", re.I
)
#: How far back a paragraph's label is looked for: a few paragraphs.
LABEL_REACH = 3000
LABEL_LINES = 6
#: The longest line read as a paragraph.
PARAGRAPH_CHARS = 1500


def _paragraph_label(full_text: str, pos: int) -> str:
    """The label the paragraph at ``pos`` sits under, or "".

    A release that sets its segments as labelled paragraphs ("Ratings:
    Revenue increased 23% ...", then paragraphs with no label of their own)
    names the segment once. The label of the sentence's own paragraph
    counts, else that of the nearest paragraph before it, up to a heading.
    A sentence that opens its paragraph is judged by its own words.
    """
    start = full_text.rfind("\n", 0, pos) + 1
    if pos - start > PARAGRAPH_CHARS:
        # No paragraph this long: a PDF page, whose text is one line.
        return ""
    own = _RUN_IN_LABEL.match(full_text, start)
    if own:
        # Its own paragraph's label, whatever it names, ends an earlier one.
        editorial = _EDITORIAL_LABEL.fullmatch(own.group(1))
        return own.group(1) if own.end(1) < pos and not editorial else ""
    lines = full_text[max(0, start - LABEL_REACH) : start].split("\n")[1:]
    for line in reversed([line for line in lines if line.strip()][-LABEL_LINES:]):
        if len(line) > PARAGRAPH_CHARS:
            return ""
        if llm.is_heading(line) or line.lstrip()[0] in _BULLETS:
            return ""
        match = _RUN_IN_LABEL.match(line)
        if match:
            return "" if _EDITORIAL_LABEL.fullmatch(match.group(1)) else match.group(1)
    return ""


#: Words of a line that only names a period: "Second Quarter 2022",
#: "Year-to-Date 2022", "Three Months Ended June 30".
_PERIOD_LINE_WORDS = frozenset(
    """
    year-to-date ytd three six nine twelve months month weeks ended ending
    first second third fourth quarter quarters half year years fiscal full
    full-year and to date
    january february march april may june july august september october
    november december
    """.split()
)


def _is_period_line(line: str) -> bool:
    """A line that only names a period; "First-Quarter 2010" is "First
    Quarter 2010"."""
    words = line.replace("-", " ").split()
    return bool(words) and all(
        _bare(w) in _PERIOD_LINE_WORDS
        or _PERIOD_TOKEN.match(_bare(w))
        or _bare(w).rstrip(",").isdigit()
        for w in words
    )


def _above_period_lines(seg: str) -> str:
    """The heading above column headings that only name periods.

    A two-column layout prints a section's name, then one heading per
    column ("Moody’s Investors Service (MIS)", "Second Quarter 2022",
    "Year-to-Date 2022") before the bullets: the section's name is the
    heading that says whose they are. A page number between is passed over.
    """
    lines = seg.split("\n")
    passed = 0
    for line in reversed(lines[-5:]):
        line = line.strip()
        if not line or line.isdigit():
            continue
        if _is_period_line(line) and len(line) <= 40:
            passed += 1
            continue
        return line if passed and _section_name(line) else ""
    return ""


def _section_name(line: str) -> bool:
    """A line that can name the section over period columns."""
    return (
        llm.is_heading(line)
        and len(line) <= 80
        # "President and CEO, Walmart", "Page 1": a byline or a footer.
        and "," not in line
        and not re.match(r"page\b", line, re.I)
    )


#: Words of a heading that names lines of the statements, not a part of the
#: company: "OPERATING EXPENSES AND MARGIN", "Free Cash Flow and Capital".
STATEMENT_WORDS = frozenset(
    """
    expenses expense costs cost margin margins income revenue revenues profit
    profitability cash flow flows earnings sales operating operations taxes tax
    capital structure liquidity balance sheet position
    """.split()
)


#: First words of a label that is a document's furniture, not a segment:
#: "Note:", "Less:", "About The McGraw-Hill Companies:", "Client Id:".
_FURNITURE = frozenset(
    """
    note notes less add plus source sources contact contacts about client media
    investor investors conference webcast see total where date time phone email
    tel website web important forward-looking safe use non-gaap gaap definitions
    nyse nasdaq euronext tsx lse otc passcode dial-in replay pin id code call
    """.split()
)


def _names_segment(label: str, allowed: frozenset[str]) -> bool:
    """A paragraph's label names a segment: "Ratings", "S&P Dow Jones
    Indices", "Market Intelligence".

    A label that names a topic does not ("Profit Margin", "Return of
    Capital", "Margin Improvement"), nor does a line of capitals ("FOR
    IMMEDIATE RELEASE IR CONTACT").
    """
    tokens = label.split()
    if not tokens or (len(tokens) >= 3 and label.isupper()):
        return False
    if _bare(tokens[0]) in _FURNITURE:
        return False
    bare = [_bare(t.strip("()[]“”\"'")) for t in tokens]
    if any(
        b in STATEMENT_WORDS or b in HEADING_WORDS or b in _MEASURE_WORDS
        for b in bare
        if b not in ("and", "of", "the", "for")
    ):
        return False
    return _heading_part(label, allowed) is not None


def _heading_part(heading: str, allowed: frozenset[str]) -> Optional[str]:
    for word in heading.split():
        # "Moody’s Corporation (MCO)": a ticker in parentheses is the name.
        bare = _bare(word.strip("()[]“”\"'"))
        if (
            not bare
            or bare in NEUTRAL
            or bare in allowed
            or bare in HEADING_WORDS
            or bare in STATEMENT_WORDS
            or bare in _OPENERS
            or _PERIOD_TOKEN.match(bare)
        ):
            continue
        return word
    return None


#: A parent bullet that is about one segment: "• Computing and Graphics
#: segment revenue was $1.18 billion".
_SEGMENT_BULLET = re.compile(
    r"^[•●■]\s*(?:The\s+)?([A-Z][\w&’'-]*(?:\s+(?:and|&)\s+[A-Z][\w&’'-]*|"
    r"\s+[A-Z][\w&’'-]*)*)\s+segment\b"
)


def number_at(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[int]:
    """Where the quote prints the proposal's number, for other modules."""
    return _number_at(proposal, spec)


def _number_at(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[int]:
    """Where the quote prints the proposal's number (its low end for a range)."""
    amount = proposal.value if proposal.value is not None else proposal.low
    if amount is None:
        return None
    mentions = tuple(spec.spans(proposal.quote)) if spec.pattern else ()
    return _position(
        amount, proposal.scale, proposal.quote, spec.unit == "percent", mentions
    )


@lru_cache(maxsize=1024)
def _position(
    amount: Decimal,
    scale: str,
    quote: str,
    percent: bool,
    mentions: tuple[tuple[int, int], ...],
) -> Optional[int]:
    # Every check of a proposal looks for its number: locate it once, the
    # print nearest a mention of the KPI, as the verifier marks it.
    found = locate_near(amount, scale, quote, percent, mentions)
    return found[0] if found else None


def part_of_kpi(
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    company: str,
    where: Setting = Setting(),
    lines: Sequence[str] = (),
) -> Optional[str]:
    """Why the number is a part of the KPI, or None.

    The quote's mention of the KPI nearest before the number (else the first
    after it) is judged, and so is the model's own ``measure`` when it names
    the KPI: "Money products" for a sentence whose mention is a bare
    "products". Then the sentence's setting: a bullet under the heading
    "Mobility", a sub-bullet of "• Computing and Graphics segment revenue
    was ...", and a bullet whose colon names the part ("•Revenue of $4.9
    billion: Mobility Revenue grew 38%").
    """
    words = _allowed_words(company, spec)
    why = _part_in_sentence(proposal, spec, words, lines)
    if why:
        return why
    # A heading or label is judged without its mention of the KPI itself:
    # Meta's 10-Qs label the paragraph "ARPP" over "worldwide ARPP was
    # $8.36", and a heading "Walmart U.S. comparable sales" still names
    # Walmart U.S.
    word = _heading_part(_without_mentions(where.heading, spec, words), words)
    if word:
        return f'a part of the KPI: under the heading "{where.heading}"'
    if _names_segment(_without_mentions(where.label, spec, words), words):
        return f'a part of the KPI: in the paragraph labelled "{where.label}"'
    segment = _SEGMENT_BULLET.match(where.carry) if where.parent else None
    if segment and _heading_part(segment.group(1), words):
        return f'a part of the KPI: in the "{segment.group(0)}" bullet'
    return None


def _without_mentions(text: str, spec: llm.KpiSpec, allowed: frozenset[str]) -> str:
    """``text`` with the KPI's own mentions taken out, by its pattern.

    Only a mention made of the KPI's own words goes: each word is one of the
    label's or the company's, or one the pattern matches alone ("ARPP"). A
    pattern with a gap reaches past them, and the words in the gap name the
    part: Broadcom's ``\bAI\b[^.;]{0,40}revenue`` matches the heading "AI
    networking revenue", which is still networking's.
    """
    if not text or not spec.pattern:
        return text
    for start, end in reversed(spec.spans(text)):
        if all(
            not bare or bare in allowed or bare in NEUTRAL or spec.matches(word)
            for word in text[start:end].split()
            for bare in [_bare(word.strip("()[]“”\"'"))]
        ):
            text = f"{text[:start]} {text[end:]}"
    return " ".join(text.split())


#: A mention of two words or more in sentence case, its first word
#: capitalized and the rest not ("Net dollar retention", not "Net Revenue
#: Retention"), opens a sentence: what precedes it is a slide's column
#: headers or a heading run into the text ("Long-Term RPO Total RPO Net
#: dollar retention was 107%"), not a qualifier.
_SENTENCE_CASE = re.compile(r"[A-Z][a-z]+(?:[\s-]+[a-z]+)+")


def _part_in_sentence(
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    words: frozenset[str],
    lines: Sequence[str] = (),
) -> Optional[str]:
    if not spec.pattern:
        return None
    quote = proposal.quote
    at = _number_at(proposal, spec)
    mentions = _joined(spec.spans(quote), quote)
    if at is not None and mentions:
        # "was 53,546 (including 12,433 headcount from Motorola ...) at
        # September 30, 2012, and 46,421": a parenthesis closed before the
        # number qualifies its own figure, not this one.
        before = [
            m for m in mentions if m[0] < at and not _closed_before(quote, m[0], at)
        ]
        nearest = before[-1] if before else mentions[0]
        word = _inserted_part(quote, nearest[1], words)
        if word:
            return f'a part of the KPI: "{quote[nearest[0]:nearest[1]]} {word}"'
        line = _line_before(quote, nearest[0], lines, words, _measure_words(spec))
        if line:
            return f'a part of the KPI: "{line} {quote[nearest[0]:nearest[1]]}"'
        if spec.unit == "count":
            why = _product_count(quote, nearest, at, words)
            if why:
                return f"a part of the KPI: {why}"
        if _is_growth(spec):
            # A growth rate's mention runs from the line to its verb
            # ("revenue for Moody’s Analytics was $263.3 million, up"):
            # whose line it is follows the line's own word.
            noun = _GROWTH_NOUN.match(quote, nearest[0])
            if noun:
                nearest = (nearest[0], noun.end())
        word = (
            None
            if _SENTENCE_CASE.fullmatch(quote[nearest[0] : nearest[1]])
            else _qualifier(quote, nearest[0], words)
        )
        if word:
            return f'a part of the KPI: "{word} {quote[nearest[0]:nearest[1]]}"'
        # A segment's own name right before the mention names the figure's
        # line; an opening that names another ("Within MIS, global corporate
        # finance revenue") says where that line sits (issue 780).
        word = (
            None
            if _own_name_before(proposal, quote[: nearest[0]])
            else _opening_part(quote[: nearest[0]], words)
        )
        if word:
            return f'a part of the KPI: "{word}" ... "{quote[nearest[0]:nearest[1]]}"'
        label = _RUN_IN_LABEL.match(quote)
        if (
            label
            and label.end(1) < nearest[0]
            and _names_segment(label.group(1), words)
        ):
            # "S&P Dow Jones Indices 2015: Revenue increased 8%".
            return f'a part of the KPI: labelled "{label.group(1)}"'
        word = _qualifier_after(quote, nearest[1], words)
        if word:
            return f'a part of the KPI: "{quote[nearest[0]:nearest[1]]} ... {word}"'
        word = _named_after_number(quote, at, words)
        if word:
            return f'a part of the KPI: the figure is "for {word}"'
        # "•Revenue of $4.9 billion: Mobility Revenue grew 38% YoY": the
        # colon's elaboration names the part the number is.
        colon = quote.find(":", at)
        if colon >= 0 and not re.search(r"[.;]\s", quote[at:colon]):
            for start, end in spec.spans(quote[colon:]):
                word = _qualifier(quote[colon:], start, words)
                if word:
                    return f'a part of the KPI: ": {word} {quote[colon + start:colon + end]}"'
                break
    measure = proposal.measure
    for start, end in spec.spans(measure)[:1]:
        word = _qualifier(measure, start, words)
        if word:
            return f'a part of the KPI: "{word} {measure[start:end]}"'
    return None


def _joined(mentions: list[tuple[int, int]], text: str) -> list[tuple[int, int]]:
    """Mentions of the KPI side by side as one: "Walmart Connect
    advertising", where the pattern names the business and the measure
    apart, is one mention, and "Connect" is no part before "advertising"."""
    joined: list[tuple[int, int]] = []
    for start, end in mentions:
        if joined and not text[joined[-1][1] : start].strip():
            joined[-1] = (joined[-1][0], max(end, joined[-1][1]))
        else:
            joined.append((start, end))
    return joined


def _line_before(
    text: str,
    start: int,
    lines: Sequence[str],
    allowed: frozenset[str],
    own: frozenset[str] = frozenset(),
) -> Optional[str]:
    """A line of the company's statements named right before the mention at
    ``start``: "Structured finance revenue was $161 million, up 66%".

    The qualifier walk takes a plain lower-case word for the whole ("strong
    revenue"); a line's name is a part whatever its case. A name whose words
    are all the company's, the KPI's or neutral ("Financial Services" for
    SoFi's financial services revenue per product) names the whole, and so
    does one that shares a word of what the KPI measures (``own``,
    :func:`_measure_words`): the KPI is that line's (Microsoft's "Search and news advertising ex-TAC" revenue
    growth, its search revenue ex-TAC growth).
    """
    before = text[:start].rstrip(" -").replace("’", "'")
    for name in lines:
        if not before.lower().endswith(name.lower()):
            continue
        at = len(before) - len(name)
        if at > 0 and (before[at - 1].isalnum() or before[at - 1] == "&"):
            continue
        words = [_bare(w) for w in re.findall(r"[\w&'.-]+", name)]
        if all(w in allowed or w in NEUTRAL for w in words) or any(
            w in own for w in words
        ):
            continue
        return before[at:]
    return None


#: "in our hosting business, revenue grew 20 percent": a business named in
#: the phrase that opens the mention's clause.
_OPENING_BUSINESS = re.compile(
    r"\b(?:in|for|within|across|from)\s+(?:our|the|its)\s+"
    r"((?:[\w&’'-]+\s+){0,3}?)"
    r"(?:business|segment|division|unit|operations?|portfolio)s?\s*,\s*$",
    re.I,
)
#: "Acmex continued to deliver good results with net sales up 7.2 percent":
#: the clause's subject, reaching the mention through "with".
_SUBJECT_WITH = re.compile(
    r"^\W*" + _CAPITALIZED_RUN + r"\s+(?:also\s+)?"
    r"(?:continued|delivered|reported|posted|had|saw|generated|grew|achieved|"
    r"produced|ended|finished|closed|performed|turned in)\b"
    r"[^,;:]*?\bwith\s+(?:[a-z]+\s+){0,2}$"
)


#: "And in Gaming, revenue increased 9%", "For LinkedIn, we expect revenue
#: growth of ...": a name opening the clause names whose figure it is. Case
#: matters: "In constant currency," is no name.
_OPENING_NAMED = re.compile(
    r"^\W*(?:(?:[Aa]nd|[Nn]ow|[Ss]o|[Aa]lso|[Tt]hen|[Nn]ext|[Ff]inally|[Ll]astly)"
    r",?\s+)*(?:[Ii]n|[Ff]or|[Ww]ithin|[Aa]t)\s+(?:the\s+)?"
    # "Productivity and Business Processes": capitalized words, joined by
    # "and" or "&".
    r"([A-Z][\w.&’'-]*(?:\s+(?:(?:and|&)\s+)?[A-Z][\w.&’'-]*)*)"
    # "In M365 commercial cloud,": a few lower-case words of the name; and
    # "In Productivity and Business Processes we expect": no comma at all.
    r"(?:\s+[a-z][\w-]*){0,3}?(?:\s*,|(?=\s+we\b))"
)


#: What a count's mention is followed by when it counts a product's users:
#: "customers who trust our security solutions", "customers now use Forge",
#: "customers are accessing context across Acme IQ".
_USING = re.compile(
    r"^\s+(?:who\s+|that\s+)?(?:(?:now|are|have|also|currently)\s+)*"
    r"(?:use|uses|using|trust|trusts|access|accessing|run|running|adopted)\b"
    r"([^.;]{0,80})"
)
_OUR_PRODUCT = re.compile(
    r"\bour\s+((?:[a-z][\w-]*\s+){0,2}?)(?:solutions?|products?|services?|platforms?|offerings?)\b"
)
#: A product as the clause's subject: "Finder reached over 140 million daily
#: active users".
_PRODUCT_SUBJECT = re.compile(
    r"^\W*" + _CAPITALIZED_RUN + r"\s+(?:now\s+)?"
    r"(?:reached|has|had|surpassed|crossed|hit|serves|served|counts|counted)\b"
)


def _product_count(
    quote: str, mention: tuple[int, int], at: int, allowed: frozenset[str]
) -> Optional[str]:
    """Why a count is of one product's customers or users, not the
    company's: a use clause after the mention naming a product or "our ...
    solutions", or a product as the subject that reaches the count."""
    using = _USING.match(quote[mention[1] :])
    if using:
        rest = using.group(1)
        ours = _OUR_PRODUCT.search(rest)
        if ours and ours.group(1).strip():
            return f'counted for "our {ours.group(1).strip()} ..."'
        for run in re.finditer(_CAPITALIZED_RUN, rest):
            word = _named_part(run.group(1), rest[run.end() :], allowed)
            if word:
                return f'counted for "{word}"'
    start = max(quote.rfind(". ", 0, at), quote.rfind("; ", 0, at)) + 1
    subject = _PRODUCT_SUBJECT.match(quote[start:at])
    if subject:
        word = _named_part(subject.group(1), "", allowed)
        if word:
            return f'counted for "{word}"'
    return None


#: Words between the KPI's name and its measure noun: "Windows OEM Pro
#: revenue", "Windows OEM non-Pro revenue" name a line within the KPI's.
_INSERTED = re.compile(
    r"^((?:\s+(?:[A-Z][\w.&’'-]*|non-[A-Za-z][\w-]*)){1,2})\s+"
    r"(?:revenues?|sales|income|growth|margins?|bookings|units|shipments)\b"
)


def _inserted_part(quote: str, end: int, allowed: frozenset[str]) -> Optional[str]:
    """A capitalized word or a "non-" word between the mention's end and its
    measure noun that is not the KPI's or the company's own: a sub-line."""
    match = _INSERTED.match(quote[end:])
    if not match:
        return None
    for token in match.group(1).split():
        bare = _bare(token)
        if bare in NEUTRAL or bare in allowed or _PERIOD_TOKEN.match(bare):
            continue
        if bare.startswith("non-") or token[:1].isupper():
            return token
    return None


def _own_name_before(proposal: llm.Proposal, before: str) -> bool:
    """A segment's figure whose own name, or one of its other names, ends
    the words before the KPI's mention."""
    have = naming.words(before)
    for name in proposal.names():
        wanted = naming.words(name)
        if wanted and have[-len(wanted) :] == wanted:
            return True
    return False


def _opening_part(before: str, allowed: frozenset[str]) -> Optional[str]:
    """A part the clause names before the mention, away from it: in an
    opening phrase ("in our hosting business,", "In Gaming,") or as the
    subject that reaches the figure through "with". The company's own name,
    the KPI's own words, neutral words ("overall"), periods ("In Q4,") and
    pronouns name the whole."""
    match = _OPENING_BUSINESS.search(before)
    if match:
        for word in match.group(1).split():
            bare = _bare(word)
            if bare in NEUTRAL or bare in allowed or bare in _OPENERS:
                continue
            return word
        return None
    start = max(before.rfind(". "), before.rfind("; ")) + 1
    named = _OPENING_NAMED.match(before[start:])
    if named:
        return _named_part(named.group(1), before[start + named.end() :], allowed)
    match = _SUBJECT_WITH.match(before[start:])
    if match:
        return _named_part(match.group(1), "", allowed)
    return None


def _closed_before(text: str, pos: int, at: int) -> bool:
    """``pos`` sits inside a parenthesis that closes before ``at``."""
    opened = text.rfind("(", 0, pos)
    if opened < 0 or text.rfind(")", opened, pos) >= 0:
        return False
    closed = text.find(")", pos)
    return 0 <= closed < at


#: An earlier issue of a forecast, named right before its figure: "higher
#: than the prior guidance range of $17.50", "compared with our previous
#: outlook of $2.1 billion".
_EARLIER_ISSUE = re.compile(
    r"\b(?:prior|previous|earlier|original|initial)\s+(?:[\w-]+\s+){0,3}?"
    r"(?:guidance|outlook|forecast|expectations?|estimates?|range)"
    r"(?:\s+range)?(?:\s+(?:of|was|at|for\s+[\w-]+))?\s*"
    r"(?:approximately\s+|about\s+|~)?[$€£¥]?\s*$",
    re.I,
)


def earlier_issue(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why the figure is an earlier issue of a forecast, or None.

    A release that updates its guidance names the range it replaces ("is
    expected to be higher than the prior guidance range of $17.50 to
    $17.75"). That range was issued, and is recorded, with the earlier
    document; here it is neither the new forecast nor a result.
    """
    at = _number_at(proposal, spec)
    if at is None:
        return None
    match = _EARLIER_ISSUE.search(
        proposal.quote[_clause_start(proposal.quote, at) : at]
    )
    return f'an earlier forecast: "{match.group().strip()}"' if match else None


#: The figures a forecast is measured from, named before them: "guidance
#: is based on the following FY24 figures: Net sales: $642.6 billion".
_BASE_FIGURES = re.compile(
    r"\bbased on (?:the )?(?:following )?(?:prior[- ]year |last year'?s? )?"
    r"(?:(?:fy|fiscal(?: year)?)\s?'?\d{2,4} )?(?:figures|results|amounts)\b(?:[^.;]|\.(?=\d))*$",
    re.I,
)


def guidance_base(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a forecast's figure is the earlier result it grows from, or None.

    Walmart's guidance from fiscal 2025 states the year it is measured
    from: "The Company's fiscal year guidance is based on the following
    FY24 figures: Net sales: $642.6 billion, adjusted operating income:
    $27.1 billion, and adjusted EPS: $2.22", fiscal 2024's results, which
    the model filed as fiscal 2025's guidance.
    """
    if proposal.kind != "guidance":
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    match = _BASE_FIGURES.search(proposal.quote[:at])
    return (
        f'the base of the forecast: "{match.group()[:40].strip()}"' if match else None
    )


#: An organic or constant-currency basis: "11% F/X neutral", "organic
#: revenue growth", "8% in constant currency", "constant-dollar".
ORGANIC_BASIS = re.compile(
    r"organic|constant[- ]?(?:currency|dollars?)|currency[- ](?:neutral|adjusted)|"
    r"f/?x[- ]neutral|ex-?fx\b|\(cc\)|\bcc\b|"
    # "on a foreign exchange (F/X) neutral basis", "adjusted for currency",
    # "8% after adjusting for currency".
    r"foreign exchange (?:\(f/?x\) )?neutral|"
    r"adjust(?:ed|ing) for (?:currency|foreign exchange|f/?x)|"
    # A footnote mark can follow the word: "Excluding currency2, ...".
    r"excluding(?:[^.;]|\.(?=\s?\d)){0,80}?\b(?:currency|foreign exchange|exchange rates?)|"
    # A named business left out, which a company's own pattern names
    # ("up 11% year-over-year, excluding VMware", Broadcom's fiscal 2024):
    # growth without an acquisition is organic (owner decision). A name in
    # mixed case: an initialism ("excluding TAC", "excluding ZEV credits",
    # "excluding SBC") names a cost or an item, not a business.
    r"excluding (?:the results of )?(?:the )?"
    r"(?-i:(?=[A-Za-z]*[a-z])[A-Z][A-Za-z]*[A-Z][A-Za-z]*\b|"
    r"[A-Z][a-z]+ (?:[A-Z][a-z]+ )*(?:Group|Products|segment|business)\b)",
    re.I,
)
#: A change from the previous quarter, not from a year earlier.
_SEQUENTIAL = re.compile(
    r"sequential|quarter[- ]o(?:ver|n)[- ]quarter|\bq/?o?q\b|"
    r"(?:prior|previous|preceding|last) quarter\b|"
    # Guidance for the next quarter: "down 3 to 5 percent from the first
    # quarter".
    r"(?:from|over|compared (?:to|with)|versus|vs\.?) the "
    r"(?P<ordinal>first|second|third|fourth) quarter\b"
    # The quarter's year, when it names one: "73 percent from the first
    # quarter of 2003" is the same quarter a year back.
    r"(?P<year>(?:\s+of)?(?:\s+fiscal)?(?:\s+year)?\s+(?:19|20)\d\d\b|"
    r"\s+(?:of\s+)?(?:last|the prior|the previous|the preceding) year\b|"
    r"\s+a year (?:ago|earlier)\b)?",
    re.I,
)
_ORDINALS = {"first": 1, "second": 2, "third": 3, "fourth": 4}
#: After a rate, the figure it is measured from and the quarter it is
#: printed for: "increased 20 percent compared to net revenue of $918
#: million in the first quarter of 2007".
_THEN_QUARTER = re.compile(
    r"\s*(?:from|versus|vs\.?|compared (?:to|with)|over)\s+"
    r"(?:(?:net |total )?(?:revenues?|sales)\s+of\s+)?[$€£]?[\d.,]*\d"
    r"(?:\s+(?:million|billion|thousand))?\s+(?:in|for)\s+the\s+"
    r"(?P<ordinal>first|second|third|fourth) quarter\b"
    r"(?P<year>(?:\s+of)?(?:\s+fiscal)?(?:\s+year)?\s+(?:19|20)\d\d\b)?",
    re.I,
)


def _of_another_quarter(match: Optional[re.Match[str]], quarter: Optional[int]) -> bool:
    """Whether ``match`` names a quarter other than the figure's own; a
    match that names none ("sequentially") always does."""
    if match is None:
        return False
    ordinal = match.group("ordinal") if "ordinal" in match.re.groupindex else None
    return not ordinal or _ORDINALS[ordinal.lower()] != quarter


def _is_sequential(words: str, quarter: Optional[int]) -> bool:
    """Whether ``words`` measure a change from the previous quarter.

    A change from a named quarter is the previous quarter's only when that
    quarter is another one than the figure's own: AMD's 2004 releases print
    "First quarter sales increased by 73 percent from the first quarter of
    2003 and increased by three percent from the fourth quarter of 2003",
    and its MD&A "increased 24 percent in the third quarter of 2003
    compared to the second quarter of 2003".
    """
    return any(_of_another_quarter(m, quarter) for m in _SEQUENTIAL.finditer(words))


#: After a rate, the figure it is measured from or its tolerance, then the
#: quarter before: "up 4.9 percent from $1.02 billion in the prior quarter",
#: "increase 15 percent, plus or minus 3 percent, sequentially".
_THEN_SEQUENTIAL = re.compile(
    r"\s*(?:from|versus|vs\.?|compared (?:to|with)|over)\s+[$€£]?[\d.,]*\d"
    r"(?:\s+(?:million|billion|thousand))?\s+(?:in|for|of)?\s*(?:the\s+)?"
    r"(?:prior|previous|preceding) quarter\b|"
    r",?\s*(?:plus or minus|\+/-|±)\s*[\d.,]*\d\s*(?:%|percent|percentage points?)?"
    r",?\s*(?:sequential|quarter[- ]o(?:ver|n)[- ]quarter)",
    re.I,
)
#: A clause that closes a sentence on all its figures: ", all in constant
#: currency", ", both on a reported and organic basis".
_CLOSING = re.compile(
    r",\s*(?:(?:all|both|each)\b|"
    # A basis set off by a comma at the sentence's end is every figure's:
    # "expects net sales to increase 3.5% to 4.5% and operating income to
    # grow 3.0% to 4.5%, in constant currency (“cc”)".
    r"(?:in|on an?)\s+(?:constant[- ]?(?:currency|dollars?)|currency[- ]neutral|"
    r"f/?x[- ]neutral|organic)\b)[^,;]*$",
    re.I,
)
#: An alternative figure right before a closing basis: ", or 12%".
_OR_ALTERNATIVE = re.compile(r"\bor\s+\(?[\d.,]*\d\)?\s*(?:%|percent\b)\s*$", re.I)
#: The reported basis named beside it: the figure is both.
_REPORTED = re.compile(r"\breported\b|\bnominal(?:ly)?\b", re.I)
#: A sentence that opens on that basis states it for all its figures.
_OPENING_NEUTRAL = re.compile(
    r"\W*(?:(?:on an? |in )(?:organic|constant[- ]currency|currency[- ]neutral|"
    r"f/?x[- ]neutral)(?: basis| terms)?|adjust(?:ed|ing) for currency),",
    re.I,
)


#: A measure's name, which opens a clause of its own.
_MEASURE_WORD = re.compile(
    r"\b(?:revenues?|sales|growth|margins?|income|earnings|eps|ebitda|cash)\b",
    re.I,
)


_GROWTH_NOUN = re.compile(r"(?:net |total )?(?:revenues?|sales)\b", re.I)


def _is_growth(spec: llm.KpiSpec) -> bool:
    return spec.unit == "percent" and "growth" in spec.label.lower()


def growth_basis(
    proposal: llm.Proposal, spec: llm.KpiSpec, where: Setting = Setting()
) -> Optional[str]:
    """Why a growth rate's basis is not the KPI's, or None.

    A growth KPI is the reported change unless its key says organic: "revenue
    growth of 12% (or 11% F/X neutral)" gives revenue growth 12 and organic
    revenue growth 11. The basis is read in the number's own words, from the
    figure before it to the figure after it, or in a sentence that opens on
    it ("In constant currency, revenue grew 8%"). A number printed twice
    ("grew 10% YoY ..., and 10% on a constant currency basis") is the KPI's
    when one of its prints is on the KPI's basis.
    """
    if not _is_growth(spec):
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    quote = proposal.quote
    spans = number_spans(quote)
    printed = next((n for s, _, n, _ in spans if s == at), None)
    prints = [
        s
        for s, _, n, _ in spans
        # A tolerance repeats no rate: "increase 3% sequentially, +/- 3%".
        if n == printed and not re.search(r"(?:\+/-|±|plus or minus)\s*$", quote[:s])
    ] or [at]
    found = [_growth_basis_at(quote, spans, p, proposal.fiscal_quarter) for p in prints]
    if (
        where.currency == "organic"
        and not ORGANIC_BASIS.search(quote)
        and not _REPORTED.search(quote)
    ):
        # Under "all growth rates are on a constant currency basis, unless
        # otherwise noted", a rate whose sentence notes no basis is the
        # constant-currency one. A sentence that names one for any of its
        # figures ("grew 20%, or 21% in constant currency") is noted.
        found = ["organic" if basis == "reported" else basis for basis in found]
    if all(basis == "sequential" for basis in found):
        # "2 percent sequential decrease and 2 percent increase
        # year-over-year": one of the two prints is the year's.
        return "a change from the previous quarter"
    found = [basis for basis in found if basis != "sequential"]
    organic = spec.kpi.startswith("organic_")
    if organic and not any(basis in ("organic", "both") for basis in found):
        return "no organic or constant-currency basis stated"
    if not organic and not any(basis in ("reported", "both") for basis in found):
        return "an organic or constant-currency rate"
    return None


_PRO_FORMA = re.compile(r"\bpro[ -]forma\b", re.I)


def pro_forma_growth(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a growth rate is measured from a pro forma prior period, or None.

    "Net operating revenue for the full year was $6.3 billion, an increase
    of 21% over the prior year on a pro forma basis": the change is from a
    year restated as if a merger or reorganization had come before it, not
    from the year filed, so it is neither the reported nor the organic
    rate. The amount the clause prints ("$6.3 billion") is no rate and is
    not judged here.
    """
    if not _is_growth(spec):
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    clause = _comma_clause(proposal.quote, at)
    match = _PRO_FORMA.search(clause)
    return f'a change from a pro forma period: "{match.group()}"' if match else None


_MONTH_BEFORE = re.compile(
    r"\b(?:jan(?:uary)?|feb(?:ruary)?|mar(?:ch)?|apr(?:il)?|may|june?|july?|"
    r"aug(?:ust)?|sep(?:t(?:ember)?)?|oct(?:ober)?|nov(?:ember)?|dec(?:ember)?)"
    r"\.?\s+$",
    re.I,
)
_DAY_BEFORE = re.compile(r"\b\d{1,2},\s*$")


def _is_date(quote: str, start: int, end: int) -> bool:
    """The number at ``start:end`` is a date's day or year: "March 31, 2015"."""
    head = quote[max(0, start - 12) : start]
    return bool(_MONTH_BEFORE.search(head) or _DAY_BEFORE.search(head))


def _growth_basis_at(
    quote: str, spans: list, at: int, quarter: Optional[int] = None
) -> str:
    """``sequential``, ``organic``, ``both`` or ``reported``: the basis the
    words around the number at ``at`` give it."""
    # A date's day and year are no figure: "growth, on a constant dollar
    # basis, for the three months ended March 31, 2015, was 11%" keeps the
    # basis named with the KPI.
    before = [e for s, e, n, _ in spans if e <= at and not _is_date(quote, s, e)]
    # A range's far end is the same figure's: in "7% to 8% range on a
    # constant dollar basis" the basis follows the 8.
    here = next((e for s, e, n, _ in spans if s == at), at)
    # The pattern matches the empty string, so it always matches.
    here = cast(
        re.Match[str], re.compile(r"\s*(?:%|percent\b)?").match(quote, here)
    ).end()
    far = _RANGE_END.match(quote, here)
    reach = far.end() if far else at
    after = [s for s, e, n, _ in spans if s >= reach and s > at]
    start = max([_clause_start(quote, at), *before])
    end = after[0] if after else len(quote)
    # The words after the number are its own up to a clause that names a
    # measure of its own: in "growth of 18% year over year, constant
    # currency revenue growth of 20%" the currency is the 20's.
    for boundary in re.finditer(r"[,;]\s", quote[at:end]):
        if _MEASURE_WORD.search(quote[at + boundary.end() : end]):
            end = at + boundary.start()
            break
    begin = max(before, default=0)
    closed = quote.rfind(")", begin, at)
    opened = quote.rfind("(", 0, closed) if closed >= 0 else -1
    if (
        closed >= 0
        and "(" not in quote[closed:at]
        # Only a parenthesis that holds a figure of its own: "Revenue (in
        # constant currency) increased 8%" still sets the 8's basis.
        and re.search(r"\d", quote[opened + 1 : closed])
    ):
        # "increased 30% (up 32% in constant currency) driven by Azure
        # revenue growth of 62%": the parenthesis's basis is its own figure's.
        begin = closed + 1
    own = quote[begin:end]
    # The words leading to the number since the last "but", "and" or comma:
    # in "grew 13% QoQ but declined 16% YoY" the QoQ is the 13's.
    lead = re.split(r"\b(?:but|and|while|whereas)\b|[,;]", quote[start:at])[-1]
    trail = re.split(r"\b(?:but|and|while|whereas)\b", quote[at:end])[0]
    if (
        _is_sequential(lead + trail, quarter)
        or _THEN_SEQUENTIAL.match(quote, here)
        or _of_another_quarter(_THEN_QUARTER.match(quote, here), quarter)
    ):
        return "sequential"
    opening = re.match(r"[^,;]*,", quote)
    if opening and opening.end() > at:
        opening = None
    closing = _CLOSING.search(quote)
    if (
        closing
        and not re.match(r",\s*(?:all|both|each)\b", closing.group(), re.I)
        and _OR_ALTERNATIVE.search(quote[: closing.start()])
    ):
        # "Revenue increased 10%, or 12%, in constant currency": the basis
        # is the alternative's alone, not every figure's.
        closing = None
    neutral = bool(
        ORGANIC_BASIS.search(own)
        or _OPENING_NEUTRAL.match(quote)
        # "... and operating income to grow 8.0% to 8.6%, all in constant
        # currency": a closing clause that says "all" sets every figure's.
        or (closing and ORGANIC_BASIS.search(closing.group()))
        # "Excluding currency, we forecast ... revenue would rise 32%": a
        # clause that opens the sentence sets the basis of all of it.
        or (opening and ORGANIC_BASIS.search(opening.group()))
    )
    if not neutral:
        return "reported"
    # "an increase of 14%, as reported and on a currency-neutral basis".
    return "both" if _REPORTED.search(own) else "organic"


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
    offset = _clause_start(quote, at)
    clause = _comma_clause(quote, at)
    lo, hi = max(0, at - offset - _WINDOW), at - offset + _WINDOW
    window = clause[lo:hi]
    pattern = _NOT_A_PERIOD if spec.aggregation == "flow" else _LAST_TWELVE
    match = pattern.search(window)
    if match is None and spec.aggregation != "stock":
        months = list(_REPORTING_MONTH.finditer(quote[:at]))
        if months and not _LONGER_PERIOD.search(quote[months[-1].end() : at]):
            match = months[-1]
    if match is None and spec.aggregation != "stock" and proposal.kind == "actual":
        # A forecast's month dates its issue: "In October, we forecasted ...".
        month = _opening_month(quote, at)
        if month and not _LONGER_PERIOD.search(quote[month.end() : at]):
            opening = month.group().strip(" ,;:." + grounding.BULLETS)
            return f'a month\'s figure: "{opening}"'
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


def _clause_start(quote: str, at: int) -> int:
    """Where the comma clause holding ``at`` starts: after ", ", not "1,407"."""
    commas = [m.end() for m in re.finditer(r",\s", quote[:at])]
    return commas[-1] if commas else 0


def _comma_clause(quote: str, at: int) -> str:
    """The part of ``quote`` between the commas around ``at``."""
    start = _clause_start(quote, at)
    end = re.search(r",\s", quote[at:])
    return quote[start : at + end.start() if end else len(quote)]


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
#: The far end of a range after its first number: " to $8.10", "-$5.6".
_RANGE_END = re.compile(
    r"\s*(?:to|-|–|—)\s*[$€£¥]?\s*[\d,]*\.?\d+"
    r"\s?(?:billion|million|thousand|bn|mm|percent|[bmk%](?![a-z]))?",
    re.I,
)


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
    """Where the words after the number at ``at`` are, up to the next stop.

    A range's far end is part of the number: "$7.85 to $8.10 for adjusted
    diluted EPS" trails "for adjusted diluted EPS".
    """
    printed = _PRINTED.match(quote, at)
    begin = printed.end() if printed else at
    far = _RANGE_END.match(quote, begin)
    if far:
        begin = far.end()
    start = end = begin
    found = False
    for token in _TOKEN.finditer(quote, begin):
        if _STOP.search(token.group()):
            break
        if not found:
            start, found = token.start(), True
        end = token.end()
    return start, end


_LABEL_HEAD = re.compile(
    r"^(?:(?:of|for|on)\s+)?[“\"‘']?(?:(?:the|total|our|gaap|non-gaap|adjusted)\s+)*",
    re.I,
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
    t_lo, t_hi = _trail(proposal.quote, at)
    trail = proposal.quote[t_lo:t_hi]
    head = _LABEL_HEAD.match(trail)
    lead_in = head.end() if head else 0
    mention = spec.spans(trail)[:1] if spec.pattern else []
    if mention and mention[0][0] >= lead_in:
        gap = re.findall(r"[a-z0-9&]+", trail[lead_in : mention[0][0]].lower())
        if all(w in _label_words(spec.label) for w in gap):
            # The KPI is named right after its number, by its own words:
            # "customers had issued 3.8 billion Mastercard and
            # Maestro-branded cards" labels the 3.8 cards, whatever the
            # words before it name. "$4.0 billion in capital expenditures"
            # does not: "in" joins a change to its line.
            return trail
    return proposal.quote[start:end]


#: "non-GAAP" printed right after a number, as that number's basis: "20%
#: non-GAAP", "(up 7% non-GAAP)", "$22.1 billion non-GAAP".
_NON_GAAP_ON_NUMBER = re.compile(
    r"(\d[\d.,]*\s?(?:%|percent|billion|million)?)\s+non-gaap\b"
    r"(?=\s*(?:basis\b|[),.;:]|$))",
    re.I,
)


#: A currency amount: "$5 billion", "EUR 432 million".
_AMOUNT = re.compile(r"(?:[$€£¥]|\b(?:EUR|USD|NT\$|RMB)\s?)\d")
#: A trailing adjustment of the figure before it.
_ADJUSTED_FOR = re.compile(r"\b(?:when|as|once|if)\s+adjusted\s+for\b", re.I)
#: An adjustment for an item of a past period adjusts the comparison, not
#: the figure: "increased 14% ... when adjusted for the tax benefit from the
#: third quarter of fiscal year 21".
_PAST_ITEM = re.compile(
    r"\b(?:prior|previous|last)[- ]year\b|\ba year ago\b|\bfiscal year \d{2}\b|"
    r"\b(?:fiscal|FY)\s?['’]?\d{2}\b|\bfrom the (?:first|second|third|fourth) quarter\b",
    re.I,
)


def _basis_in(text: str) -> set[str]:
    return {_BASIS_WORDS[w.lower()] for w in _BASIS.findall(text)}


#: The two bases named as a pair, in the order their figures follow.
_BASIS_PAIR = re.compile(
    r"\b(non\s?-\s?gaap|gaap)\s+(?:and|&)\s+(non\s?-\s?gaap|gaap)\b", re.I
)


def _paired_basis(quote: str, at: int) -> Optional[str]:
    """The basis a "respectively" pair gives the number at ``at``, or None.

    "GAAP and non-GAAP gross margins are expected to be 62.4% and 65.0%,
    respectively": the first figure is GAAP, the second non-GAAP. Only a
    pair of two figures between the bases and "respectively" is read; a
    period's name between them ("for Q3") is no figure.
    """
    for pair in _BASIS_PAIR.finditer(quote):
        # "non -GAAP" as a PDF's text prints it.
        first, second = (re.sub(r"\s", "", pair.group(i)).lower() for i in (1, 2))
        if first == second or at < pair.end():
            continue
        respectively = _RESPECTIVELY.search(quote, pair.end())
        if respectively is None or at > respectively.start():
            continue
        # The digit of "Q3" or "FY25" names a period, no figure of the pair.
        between = quote[: respectively.start()]
        figures = [
            start
            for start, end, _, _ in number_spans(between)
            if start >= pair.end() and not grounding.in_period_name(quote, start, end)
        ]
        if len(figures) == 2 and at in figures:
            return first if at == figures[0] else second
    return None


def wrong_basis(
    proposal: llm.Proposal, spec: llm.KpiSpec, where: Setting = Setting()
) -> Optional[str]:
    """Why the figure's basis is not the KPI's, or None.

    The basis is, in order:

    1. what the number's own phrase says: "GAAP diluted EPS of $2.68",
       "Non-GAAP operating income of $20.1 billion", "$1.7B non-GAAP net
       income", or its place in a "GAAP and non-GAAP ..., respectively"
       pair;
    2. what the comma clause holding the number states ("... was $4.92 and
       increased 32% on a GAAP basis");
    3. for a non-GAAP KPI, GAAP when the phrase names the measure plainly and
       the sentence names it again as adjusted or non-GAAP: "Diluted EPS
       range of $16.00 to $16.50 and Adjusted Diluted EPS range of ...";
    4. what the KPI's mention nearest the number says ("On a non-GAAP basis,
       ... net income was $3.5 billion").

    Before step 4 come a sentence that opens on its basis ("On a GAAP basis,
    ...", "Adding back ..."), the bullet the sentence continues and the
    heading above it; after it, the section's basis. A KPI is non-GAAP when
    its label says non-GAAP or adjusted; only a statement line
    (:data:`GAAP_TWINS`) is held to GAAP. Nothing said, nothing judged.
    """
    at = _number_at(proposal, spec)
    if at is None:
        return None
    quote = proposal.quote
    label = spec.label.lower()
    non_gaap_kpi = "non-gaap" in label or "adjusted" in label
    lo, hi = _phrase_span(quote, at)
    phrase = quote[lo:hi]
    t_lo, t_hi = _trail(quote, at)
    printed_after = re.match(r"(non-gaap|gaap)\b", quote[t_lo:t_hi], re.I)
    stated_after = _BASIS_AFTER.match(quote, t_lo)
    # "$20.5 billion GAAP, and $22.1 billion non-GAAP": the word printed on
    # the number, then the number's own phrase.
    basis = (
        _basis_in(printed_after.group())
        if printed_after
        # "$89 million on a GAAP basis and $80 million on a non-GAAP basis":
        # the basis printed right after a number is its own.
        else {_stated(stated_after)} if stated_after else _basis_in(phrase)
    )
    paired = _paired_basis(quote, at)
    if paired:
        # The pair names this figure's basis whatever words lead to it:
        # "GAAP and non-GAAP gross margins ... 62.4% and 65.0%, respectively".
        basis = {paired}
    if not basis:
        for match in _STATED_BASIS.finditer(_comma_clause(quote, at)):
            basis.add(_stated(match))
    adjusted = _ADJUSTED_FOR.search(quote, hi)
    if (
        not basis
        and adjusted
        # Another amount between belongs to another line ("EPS was $2.00 and
        # revenue was $5 billion when adjusted for ..."); its growth does not.
        and not _AMOUNT.search(quote, t_lo, adjusted.start())
        and not _PAST_ITEM.search(quote[adjusted.end() : adjusted.end() + 120])
    ):
        # "Earnings per share was $4.27, an increase of 21%, when adjusted
        # for the impact from our investment in OpenAI": adjusted.
        basis = {"non-gaap"}
    if not basis:
        # "• On a GAAP basis, operating income was $82 million compared to
        # ...": a sentence that opens on its basis states it for all of it.
        opening = _OPENING_BASIS.match(proposal.quote)
        if opening and not (_stated(opening) == "non-gaap" and spec.kpi == "revenue"):
            # Revenue is mostly the same on both bases: "On a non-GAAP basis,
            # revenue was $3.9 billion" is revenue.
            basis = {_stated(opening)}
        elif _OPENING_ADJUSTED.match(proposal.quote):
            # "Adding back the deferred revenue, revenue totaled $14.39
            # billion ... and EPS totaled $0.52": every figure is adjusted.
            basis = {"non-gaap"}
    if not basis:
        # "• On a non-GAAP basis, operating income was $103 million ... . Net
        # income was $88 million": the bullet's basis holds for its sentences.
        stated = list(_STATED_BASIS.finditer(where.carry))
        if stated:
            basis = {_stated(stated[-1])}
    if not basis:
        basis = _basis_in(where.heading)
    noun = _MEASURE.search(phrase)
    if not basis and non_gaap_kpi and noun:
        other = re.compile(
            rf"(?:non-gaap|adjusted)\W+(?:\w+\W+)?{re.escape(noun.group())}", re.I
        )
        if any(m.end() <= lo or m.start() >= hi for m in other.finditer(quote)):
            basis = {"gaap"}
    if not basis and non_gaap_kpi:
        # "... was $11.80 and increased 22%, and increased 20% non-GAAP": the
        # non-GAAP word printed on another number leaves this one GAAP.
        for printed in _NON_GAAP_ON_NUMBER.finditer(quote):
            if not lo <= printed.start(1) < hi:
                basis = {"gaap"}
                break
    mentions = spec.spans(quote)
    if not basis and mentions:
        # The mention leading to the number, else the nearest after it:
        # "reported operating profit margin increased ... to 53.2%, and
        # adjusted operating profit margin ..." is the reported one's.
        before = [m for m in mentions if m[0] < at]
        start, end = (
            before[-1]
            if before
            else min(mentions, key=lambda m: min(abs(m[0] - at), abs(m[1] - at)))
        )
        basis = _phrase_basis(quote, start, min(end, start + 40))
    if not basis and where.section == "gaap" and non_gaap_kpi:
        # Under "GAAP Results" a plain figure is GAAP; a sentence that says
        # "Non-GAAP gross margin was ..." there names its own basis.
        basis = {"gaap"}
    if (
        not basis
        and where.section == "non-gaap"
        and spec.kpi in GAAP_TWINS
        and spec.kpi != "revenue"
    ):
        # And under "Non-GAAP Results" a plain operating income or margin
        # is non-GAAP; revenue is mostly the same on both bases.
        basis = {"non-gaap"}
    if len(basis) != 1:
        return None
    if non_gaap_kpi and basis == {"gaap"}:
        return "a GAAP figure for a non-GAAP KPI"
    if spec.kpi in GAAP_TWINS and basis == {"non-gaap"}:
        return "a non-GAAP figure for a GAAP KPI"
    return None


#: KPIs that are statement lines, held to GAAP: those with a non-GAAP twin
#: in the catalog, and gross profit, whose adjusted figure is no KPI.
GAAP_TWINS = frozenset(
    {
        "revenue",
        "operating_income",
        "net_income",
        "operating_margin",
        "gross_margin",
        "gross_profit",
        "eps_diluted",
        "operating_expenses",
        "effective_tax_rate",
        # Growth on the GAAP line: under Broadcom's "Non-GAAP Results From
        # Continuing Operations" the net revenue adds back acquired deferred
        # revenue, and so does its growth (issue 66).
        "revenue_growth",
    }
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
    at = _number_at(proposal, spec)
    # The clause up to the number: "Monthly Active Platform Consumers
    # (MAPCs) reached 137 million" names MAPCs, its phrase only "reached".
    lead = proposal.quote[_clause_start(proposal.quote, at) : at] if at else ""
    narrower = narrower_kpi(lead, spec, others) if lead else None
    if narrower is not None:
        return f"the number is {narrower.label}, a narrower name than {spec.label}"
    if _RESPECTIVELY.search(proposal.quote):
        # "Operating income, net income and diluted earnings per share ...
        # were $8.17 billion, $6.63 billion and $0.77 per share,
        # respectively": the words before a number are the list's, not its.
        return None
    phrase = number_phrase(proposal, spec)
    if spec.unit == "percent" and phrase:
        # "$3,725 million, or 68.4 percent of net revenue": what a percentage
        # is "of" is its base, not the figure's measure.
        phrase = _PERCENT_OF.sub("", phrase)
    if not phrase or spec.matches(phrase):
        return None
    own = spec.kpi.removeprefix("non_gaap_")
    at = _number_at(proposal, spec)
    t_lo, t_hi = _trail(proposal.quote, at) if at is not None else (0, 0)
    printed_on = set(re.findall(r"[a-z]+", proposal.quote[t_lo:t_hi].lower())[:1])
    mine = _label_words(spec.label)
    for other in others:
        if (other.unit == "percent") != (spec.unit == "percent") or (
            _is_growth(spec) and _is_growth(other)
        ):
            # "net revenue increased 14%" names revenue, and the 14 is its
            # growth; "Gross margin was 56%" names gross profit's words, and
            # 56 is the margin: a percentage is never an amount's figure,
            # which grounding already holds to its unit. A per-share amount
            # beside a dollar one ("$0.18 per share") is still told apart.
            # Which growth rate it is, reported or organic, is
            # :func:`growth_basis`'s to say.
            continue
        if other.kpi.removeprefix("non_gaap_") == own:
            # "On a non-GAAP basis, ... operating income was $3.9 billion":
            # a twin's name is the basis check's to judge.
            continue
        if printed_on & (mine - _label_words(other.label)):
            # "global membership surpassing 130 million paid and 137 million
            # total": the word printed on the number tells the two apart.
            continue
        if other.pattern and other.matches(phrase):
            if _variant_named_apart(proposal.quote, spec, other):
                continue
            return f'the number is {other.label}: "{phrase.strip()}"'
    return None


def _variant_named_apart(quote: str, spec: llm.KpiSpec, other: llm.KpiSpec) -> bool:
    """The KPI is the other's variant, and the sentence names what sets it apart.

    "In US dollars, third quarter revenue was $17.28 billion" is Revenue
    (US$): the sentence names the currency apart from "revenue". A mention
    of the KPI that holds the other's name ("advertising revenue") names
    the other as much as this one, so it sets nothing apart.
    """
    mine, theirs = _label_words(spec.label), _label_words(other.label)
    if not theirs or not theirs < mine or not spec.pattern:
        return False
    others = other.spans(quote)
    return any(
        not any(a < e and s < b for a, b in others) for s, e in spec.spans(quote)
    )


def narrower_kpi(
    quote: str, spec: llm.KpiSpec, others: Sequence[llm.KpiSpec]
) -> Optional[llm.KpiSpec]:
    """Another KPI of the same unit whose name holds every mention of this one.

    "Monthly Active Platform Consumers (MAPCs) reached 137 million" names
    Uber's MAPCs; Monthly Active Users matches only its "Monthly Active".
    """
    mine = spec.spans(quote) if spec.pattern else []
    if not mine:
        return None
    own = spec.kpi.removeprefix("non_gaap_")
    for other in others:
        if (
            other.kpi == spec.kpi
            or not other.pattern
            or other.unit != spec.unit
            # A GAAP figure and its non-GAAP twin are the basis check's, and
            # so are a reported growth rate and its organic one.
            or other.kpi.removeprefix("non_gaap_") == own
            or (_is_growth(spec) and _is_growth(other))
        ):
            continue
        theirs = other.spans(quote)
        if all(
            any(a <= s and e <= b and b - a > e - s for a, b in theirs) for s, e in mine
        ):
            return other
    return None


def _label_words(label: str) -> set[str]:
    return set(re.findall(r"[a-z]+", label.lower()))


_RESPECTIVELY = re.compile(r"\brespectively\b", re.I)
#: A percentage's base: "percent of net revenue", "% of sales", or the bare
#: "of net revenue" a number's phrase starts with.
_PERCENT_OF = re.compile(
    r"^\s*(?:%|percent)?\s*of\b.*$|(?:%|\bpercent)\s+of\b.*$", re.I | re.S
)

#: Costco's year runs 12, 12, 12 and 16 weeks: 36 weeks are three quarters
#: and 24 weeks a half.
_NINE_MONTHS = re.compile(
    r"\bnine[ -]months?\b|\b9[ -]months?\b|\bfirst three quarters\b|"
    # "we have deployed 3.01 GWh ... through the third quarter" (Tesla).
    r"\bthrough the (?:end of the )?third quarter\b|"
    r"\b(?:36|39|40|thirty-six|thirty-nine|forty)[ -]weeks?\b",
    re.I,
)


def names_nine_months(text: str) -> bool:
    """Whether the text names the first nine months of a year, as
    :func:`longer_span` reads them: "nine months", "through the third
    quarter", "36 weeks"."""
    return bool(_NINE_MONTHS.search(text))


#: "Sales for the twenty-six week period" (Walmart's early releases).
_SIX_MONTHS = re.compile(
    r"\bsix[ -]months?\b|\b6[ -]months?\b|\bfirst half\b|"
    r"\bfirst two quarters\b|\bthrough the (?:end of the )?second quarter\b|"
    r"\b(?:24|26|twenty-four|twenty-six)[ -]weeks?\b",
    re.I,
)
#: Words that name a half year somewhere in a document.
_A_HALF = re.compile(
    r"\bsix[ -]months?\b|\b6[ -]months?\b|\b(?:first|second|back|front) half\b|"
    r"\bfirst two quarters\b|\bthrough the (?:end of the )?second quarter\b|"
    r"\bhalf[ -]year|\bH[12]\b|\b[12]H\b|\b(?:24|26)[ -]weeks?\b|"
    r"\b(?:january|jan\.?)\s*(?:to|through|-|–)\s*(?:june|jun\.?)\b|"
    r"\b(?:july|jul\.?)\s*(?:to|through|-|–)\s*(?:december|dec\.?)\b",
    re.I,
)


def half_not_stated(proposal: llm.Proposal, full_text: str) -> Optional[str]:
    """Why a half-year figure is not one, or None.

    A model reads a year to date it has no word for ("Net sales for the first
    36 weeks", "Total revenue grew 44% ... to $1.1 billion" in a third-quarter
    release) as a first half. A document that reports a half names it
    somewhere: "six months ended", "first half of 2024", "January to June".
    """
    if not proposal.fiscal_half:
        return None
    if _NINE_MONTH_SPAN.search(proposal.quote) and not _A_HALF.search(proposal.quote):
        # "the effective tax rate was 24.6% and 24.2% for the three and nine
        # months": the sentence names its spans, and none is a half.
        return "a nine-month figure, not a half"
    if _A_HALF.search(full_text):
        return None
    return "a half year the document never names"


#: A nine-month span anywhere in a sentence, as a half-year figure's
#: sentence names it ("for the three and nine months").
_NINE_MONTH_SPAN = re.compile(
    r"\bnine[ -]months?\b|\b(?:36|39|40)[ -]weeks?\b|\bthree quarters\b", re.I
)


#: "for the three and six months ended", "for the three months and fiscal
#: year ended": a pair of spans whose figures a "respectively" assigns.
_SPAN_PAIR = re.compile(
    r"\bfor\s+(?:both\s+)?the\s+(?:three|3)(?:[ -]months?)?\s+(?:and|&)\s+(?:the\s+)?"
    r"(?P<long>six|nine|twelve|6|9|12|fiscal year|year)\b",
    re.I,
)


def respective_span(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why the figure is the other span's of a "respectively" pair, or None.

    "The reported effective tax rate was 25.5% and 25.1% for the three and
    six months ended July 31, 2020, respectively": 25.5 is the quarter's,
    25.1 the half's. Only a pair of two figures is read.
    """
    quote = proposal.quote
    pair = _SPAN_PAIR.search(quote)
    if pair is None or not _RESPECTIVELY.search(quote, pair.end()):
        return None
    at = _number_at(proposal, spec)
    if at is None or at > pair.start():
        return None
    head = quote[: pair.start()]
    clause = head[max(head.rfind(". "), head.rfind("; ")) + 1 :]
    offset = len(head) - len(clause)
    figures = [
        start + offset
        for start, _, number, _ in number_spans(clause)
        if number != 0 and clause[start - 1 : start] not in ("Q", "H")
    ]
    if len(figures) != 2 or at not in figures:
        return None
    first = at == figures[0]
    long = pair.group("long").lower()
    span = "year's" if "year" in long else f"{_SPAN_WORDS.get(long, long)} months'"
    if proposal.fiscal_quarter and not first:
        return f"the {span} figure of the pair, not the quarter's"
    if not proposal.fiscal_quarter and first:
        return "the three months' figure of the pair"
    return None


_SPAN_WORDS = {"6": "six", "9": "nine", "12": "twelve"}


_YEAR_TO_DATE = re.compile(r"\byear[ -]to[ -]date\b|\bYTD\b", re.I)
#: A quarter and a longer span named together: "for the three and six
#: months ended July 31", "three- and nine-month periods", "the three months
#: and nine months".
_PAIR_OF_SPANS = re.compile(
    r"\b(?:three|3)(?:[ -]months?)?-?\s+(?:and|&)\s+(?:the\s+)?"
    r"(?:six|nine|twelve|6|9|12)[ -]months?\b",
    re.I,
)
#: A quarter named: "quarter", "Q3", "three months", or the three of a pair
#: of spans.
_A_QUARTER = re.compile(
    r"\bquarter\b|\bQ[1-4]\b|\bthree[ -]months?\b|" + _PAIR_OF_SPANS.pattern,
    re.I,
)


def names_quarter(text: str) -> bool:
    """Whether the text names a quarter: "fourth quarter", "Q4", "three
    months"."""
    return bool(_A_QUARTER.search(text))


def year_to_date(
    proposal: llm.Proposal, spec: llm.KpiSpec, after_mention: bool = False
) -> Optional[str]:
    """Why a result covers more than its period, or None: a flow's, a
    rate's or an average's, not a balance's.

    The last period the sentence names before the number decides: "Free cash
    flow for the nine months ended October 31 was $6.8 billion" is no
    quarter and no half, "Year-to-date, ... Free Cash Flow was $2,200
    million" is no second, third or fourth quarter, and six months are only
    a first half. "For the third quarter" after "year-to-date" takes over.

    With ``after_mention`` only the words between the KPI's last mention and
    the number count, which ties the period to that figure in a sentence
    that names several.
    """
    span = longer_span(proposal, spec, after_mention)
    if span is None:
        return None
    months, kind = span
    if kind == "ytd":
        return "a year-to-date figure"
    return "a nine-month figure" if months == 9 else "a six-month figure"


#: A heading that compares two spans of months, on a line of its own:
#: "Six Months Ended December 31, 2019 Compared with Six Months Ended
#: December 31, 2018", or a table's header set as a line, the two years
#: joined by a rule: "Nine months ended September 30, 2023-----2022"
#: (Moody's 10-Q MD&A, under each section's heading in capitals).
_SPAN_HEADING = re.compile(
    r"^[ \t]*(?P<span>three|six|nine|twelve)\s+months\s+ended\b[^\n]{0,40}?"
    r"(?:19|20)\d\d(?:,?\s+(?:compared\s+(?:with|to)|vs\.?|versus)\s+[^\n]{0,60}"
    r"|\s*[-_]{5,}\s*(?:19|20)\d\d[ \t]*)$",
    re.I | re.M,
)
#: A line in capitals, a section's heading ("SEGMENT RESULTS OF OPERATIONS"),
#: which ends the heading above; "PART I", a page's running title, does not.
_CAPS_LINE = re.compile(r"^[ \t]*[A-Z][A-Z&,'’ -]*[A-Z][ \t]*$", re.M)
#: A sentence's own words for a period, which a heading does not override.
_OWN_PERIOD = re.compile(
    r"\b(?:19|20)\d\d\b|\bquarter|\b(?:three|six|nine|twelve|3|6|9|12)[ -]months?\b|"
    r"\b(?:year|fiscal|annual|half)\b|\bQ[1-4]\b|\bperiods?\b",
    re.I,
)
_SPAN_MONTHS = {"three": 3, "six": 6, "nine": 9, "twelve": 12}


def heading_months(full_text: str, quote: str, reach: int = 30000) -> Optional[int]:
    """The months of the span heading a sentence sits under, where the
    sentence names no period of its own, or None.

    Microsoft's 10-Q MD&A gives each segment twice, under "Three Months
    Ended March 31, 2020 Compared with ..." and under "Nine Months Ended
    ...": "Azure revenue grew 60%" under the second is the nine months'
    (backlog 4.7, R12). A section heading in capitals ends it.
    """
    if not full_text or _OWN_PERIOD.search(quote):
        return None
    at = full_text.find(quote)
    if at < 0:
        return None
    before = full_text[max(0, at - reach) : at]
    headings = list(_SPAN_HEADING.finditer(before))
    if not headings:
        return None
    last = headings[-1]
    for line in _CAPS_LINE.finditer(before, last.end()):
        if sum(len(word) >= 3 for word in re.findall(r"[A-Z]+", line.group())) >= 2:
            return None
    return _SPAN_MONTHS[last.group("span").lower()]


def under_span_heading(
    proposal: llm.Proposal, spec: llm.KpiSpec, full_text: str
) -> Optional[str]:
    """Why a quarter's result is a longer span's, by the heading it sits
    under (:func:`heading_months`), or None."""
    if spec.aggregation == "stock" or proposal.kind != "actual":
        return None
    if own_months(proposal) != 3:
        return None
    months = heading_months(full_text, proposal.quote)
    if months not in (6, 9):
        return None
    return f"under a {'nine' if months == 9 else 'six'}-month heading"


def own_months(proposal: llm.Proposal) -> int:
    """The months the proposal's period spans: a quarter's 3, a half's 6, a
    year's 12, or its year to date's."""
    if proposal.months:
        return proposal.months
    if proposal.fiscal_half:
        return 6
    return 3 if proposal.fiscal_quarter else 12


#: A date, whose day and year are no figures: "June 30, 2013".
_A_DATE = re.compile(
    r"\b(?:Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Sept|Oct|Nov|Dec)[a-z]*\.?"
    r"\s+\d{1,2},?\s+(?:19|20)\d\d\b|\b(?:fiscal(?:\s+year)?|of)\s+(?:19|20)\d\d\b",
    re.I,
)
_SPAN_KIND = {3: "quarter", 6: "six", 9: "nine", 12: "twelve"}
_PAIR_MONTHS = {"three": 3, "3": 3, "six": 6, "6": 6, "nine": 9, "9": 9}


def _months_of_pair(quote: str, before: str, at: int, last: int) -> Optional[int]:
    """The months a figure after a pair of spans stands for, or None.

    "During the three and six months ended June 30, 2013, we delivered 5,168
    and 10,069 Model S vehicles, respectively": the first figure after the
    pair is the quarter's, the second the longer span's. Only where the pair
    is the last span named before the figure.
    """
    pairs = list(_PAIR_OF_SPANS.finditer(before))
    if not pairs or pairs[-1].end() < last:
        return None
    pair = pairs[-1]
    dates = [m.span() for m in _A_DATE.finditer(quote)]
    figures = [
        start
        for start, _, _, _ in number_spans(quote)
        if pair.end() <= start < at
        and not any(low <= start < high for low, high in dates)
    ]
    if not figures:
        return 3
    if len(figures) > 1:
        return None
    second = re.search(r"(?:and|&)\s+(?:the\s+)?(\w+)", pair.group(), re.I)
    return _PAIR_MONTHS.get(second.group(1).lower()) if second else None


def longer_span(
    proposal: llm.Proposal, spec: llm.KpiSpec, after_mention: bool = False
) -> Optional[tuple[int, str]]:
    """(months, how the sentence names them) where a flow's result covers a
    longer span than its period, or None.

    The months are those of the year to date the sentence gives the figure
    for, ending with the quarter it closes: 9 for "nine months", 6 for "six
    months" or "first half", and for "year-to-date" three times the quarter
    the proposal names (kind "ytd"). :func:`year_to_date` has the rules.
    A rate's or an average's span is read the same way ("Adjusted operating
    margin ... was 47% for the nine months ended September 30"); a balance
    is the same at the end of either span.
    """
    if spec.aggregation == "stock" or proposal.kind != "actual":
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    quote = proposal.quote
    own = own_months(proposal)
    stop = re.search(r",\s", quote[at:])
    end = at + stop.start() if stop else len(quote)
    after = quote[at:end]
    # A pair of spans after the next figure gives each figure its own: in
    # "$5.2 billion and $14.1 billion for the three and nine months", the
    # nine months are the second figure's. "$2.2 billion versus $1.8 billion
    # for the nine months" names one span for both.
    pair = _PAIR_OF_SPANS.search(after)
    later = [start for start, _, _, _ in number_spans(quote) if at < start < end]
    if pair and later and later[0] < at + pair.start():
        after = quote[at : later[0]]
    if not after_mention:
        # "totaled $1,643.5 million for the first nine months of 2007".
        if _NINE_MONTHS.search(after):
            return None if own == 9 else (9, "nine")
        if _SIX_MONTHS.search(after) and own != 6:
            return 6, "six"
    before = quote[:at]
    if after_mention:
        mentions = spec.spans(before)
        if not mentions:
            return None
        before = before[mentions[-1][1] :]
    # The last span named wins, and of two ending together the longer:
    # "through the third quarter" is nine months, not its quarter.
    named = [
        (match.end(), rank, kind)
        for rank, (kind, pattern) in enumerate(
            (
                ("quarter", _A_QUARTER),
                ("ytd", _YEAR_TO_DATE),
                ("six", _SIX_MONTHS),
                ("nine", _NINE_MONTHS),
            )
        )
        for match in pattern.finditer(before)
    ]
    if not named:
        return None
    pair_months = _months_of_pair(quote, before, at, max(named)[0])
    if pair_months is not None:
        return (pair_months, _SPAN_KIND[pair_months]) if pair_months > own else None
    _, _, kind = max(named)
    quarter = proposal.fiscal_quarter
    if kind == "nine" and own != 9:
        return 9, kind
    if kind == "six" and own != 6:
        return 6, kind
    if kind == "ytd" and quarter in (2, 3, 4) and own == 3:
        return 3 * quarter, kind
    return None


#: Words after a count that do not name what it counts.
_LINKING = frozenset(
    """
    in at as and or for from to during up compared over across by which who
    with on a an the this last of globally worldwide year quarter versus vs
    more than increase decrease growth year-over-year sequentially
    """.split()
)


#: A count of how often: "200 million times per week", "times a week".
_HOW_OFTEN = re.compile(
    r"times\s+(?:per|a|each|every)\s+(?:day|week|month|year)\b", re.I
)


#: A noun prose uses for the thing a KPI's label counts: Tesla's 2013-2015
#: letters say "6,587 cars" of its Vehicle Production.
_SAME_NOUN = {"car": "vehicle", "cars": "vehicles"}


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
    printed = " ".join(words[:6])
    if _HOW_OFTEN.match(" ".join(words[:3])) and spec.matches(proposal.quote[:at]):
        # "serves customers and members more than 200 million times per
        # week": a frequency counts the KPI named before it, here each
        # customer visit (Walmart's weekly customers, a floor: owner
        # decision on issue 526).
        return None
    # Matched as the label's noun, quoted as printed.
    noun = " ".join(_SAME_NOUN.get(w.lower().strip(".,;:"), w) for w in words[:6])
    first = re.sub(r"[^a-z]", "", noun.split()[0].lower())
    if (
        spec.matches(noun)
        or stems(noun) & stems(spec.label)
        or first in _label_words(spec.label)
    ):
        # "137 million total" for Total Streaming Memberships.
        # "650 million monthly active users" for Gemini App Monthly Active
        # Users: the label's own noun.
        return None
    return f'counts "{printed}"'


def stems(text: str) -> set[str]:
    """Content words, singular: "Monthly Active Users" -> {monthly, active, user}.

    A membership is its member: "44 million members" counts Total Streaming
    Memberships.
    """
    words = re.findall(r"[a-z]{3,}", text.lower())
    words = [re.sub(r"(?<=\w{3})ships?$", "", w) for w in words]
    return {w[:-1] if w.endswith("s") and len(w) > 3 else w for w in words} - {
        "the",
        "and",
        "total",
        "net",
        "new",
        "per",
        "our",
    }


#: A verb that, right before an amount, makes the amount a change: "revenues
#: increased $12,819 million from 2018 to 2019", "rose by $1.1 billion".
_CHANGE_VERB = re.compile(
    r"\b(?:increased|decreased|rose|grew|declined|fell|improved|was up|was down|"
    r"up|down)(?:\s+by)?(?:\s+(?:approximately|about|nearly|over))?\s*$",
    re.I,
)


def a_change(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why an amount is a change rather than the KPI's level, or None.

    A percentage after the same verbs is a growth rate, which is the KPI's
    when the KPI is one, so only amounts are judged.
    """
    if spec.unit == "percent":
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    lo, hi = _lead(proposal.quote, at)
    if _CHANGE_VERB.search(proposal.quote[lo:hi]):
        return "a change, not the level"
    return None


#: Words that restate a measure on another basis: "constant currency
#: revenues", "revenues, excluding hedging effect", "pro forma net income".
_RESTATED = re.compile(
    r"\b(?:constant[- ]currency|currency[- ]neutral|fx[- ]neutral|pro[- ]forma|"
    r"excluding (?:the )?(?:effects? of )?(?:foreign (?:currency|exchange)|fx|"
    r"currency|hedging))\b",
    re.I,
)
#: "or" between two alternative statements of one forecast: a growth rate in
#: constant currency, or an amount.
_ALTERNATIVE = re.compile(r"\bor\b", re.I)
#: A qualifier set off after the number's label: ", excluding hedging effect,".
_SET_OFF = re.compile(r"^\s*,\s*(excluding[^,;.]*)", re.I)


def restated_measure(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why the number is the KPI restated another way, or None.

    "Total constant currency revenues of $101.2 billion" and "$88.3 billion
    in revenues, excluding hedging effect," are not revenue. Only the
    number's own words count: "revenue of $10.1 billion, up 12% in constant
    currency" is revenue, and the currency qualifies its growth.
    """
    if _RESTATED.search(f"{spec.label} {spec.pattern}") or _is_growth(spec):
        # A growth rate's basis is :func:`growth_basis`'s to judge.
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    lo, hi = _lead(proposal.quote, at)
    # "to grow between 19% and 20% in constant currency or to be between
    # $13.3 and $13.4 billion": the restatement is the other alternative's.
    alternative = list(_ALTERNATIVE.finditer(proposal.quote, lo, hi))
    if alternative:
        lo = alternative[-1].end()
    start, end = _trail(proposal.quote, at)
    spans = [(lo, hi), (start, end)]
    opening = _OPENING_RESTATED.match(proposal.quote)
    if opening and opening.end() <= lo:
        # "On a constant currency basis, net sales increased 7.5 percent to
        # $111.2 billion": the opening clause sets every figure's basis.
        spans.append(opening.span(1))
    set_off = _SET_OFF.match(proposal.quote[end:])
    if set_off:
        spans.append((end + set_off.start(1), end + set_off.end(1)))
    quote = proposal.quote
    found = next(
        (
            m
            for a, b in spans
            for m in _RESTATED.finditer(quote, a, b)
            # Before the number only: after it, the figure the words follow
            # is the number itself ("41% in constant currency").
            if m.start() >= at or not _AFTER_FIGURE.search(quote[: m.start()])
        ),
        None,
    )
    return f'the KPI restated: "{found.group()}"' if found else None


#: A clause that opens the sentence with its basis: "On a constant currency
#: basis,", "Excluding the impact of foreign currency,".
_OPENING_RESTATED = re.compile(
    r"\s*(?:on an? )?((?:constant[- ]currency|currency[- ]neutral|fx[- ]neutral|"
    r"pro[- ]forma|excluding (?:the )?(?:(?:favorable |unfavorable )?(?:impact|effects?) "
    r"(?:of|from) )?(?:changes in )?(?:foreign (?:currency|exchange)|fx|currency))"
    r"[^,]{0,60}),",
    re.I,
)
#: A figure the restating words directly follow, which they qualify instead of
#: the KPI's number: "increased 34% and 37% in constant currency to $189
#: billion", "gross margin dollars increased 15% in constant currency and gross
#: margin percentage decreased to 68%".
_AFTER_FIGURE = re.compile(
    r"\d(?:[\d.,]*\d)?\s*(?:%|percent|points?|basis points)?\s*,?\s*(?:in|on an?|at)?\s*$",
    re.I,
)


#: Words that make a sentence about a year: "During the year ended December
#: 31, 2019", "up 25 percent on an annual basis", "for fiscal 2017".
_A_YEAR = re.compile(
    r"\b(?:year ended|years ended|full[- ]year|for the year|fiscal year|"
    r"annual basis|for (?:fiscal )?(?:19|20)\d\d\b)"
    # "Raises Full-Year Guidance" names a forecast, not the figure's period.
    r"(?!\s+(?:guidance|outlook|targets?|forecasts?))",
    re.I,
)


#: Quarters of several years: "for the fourth quarters of fiscal years 2011
#: and 2010", "for the quarters ended December 31, 2018 and 2019".
_QUARTERS_OF = re.compile(r"\bquarters (?:of|ended)\b", re.I)


#: A heading over a run of bullets that are the year's: "2011 Annual
#: Results", "Full Year Highlights", "Fiscal Year 2017".
_YEAR_HEADING = re.compile(r"\b(?:annual|full[- ]year|fiscal year|year[- ]end)\b", re.I)


def year_as_quarter(
    proposal: llm.Proposal, spec: llm.KpiSpec, where: Setting = Setting()
) -> Optional[str]:
    """Why a quarter's figure is the year's, or None.

    A sentence that names a year and no quarter states the year's figure,
    and so does a bullet under a heading that names the year and no quarter.
    """
    if proposal.fiscal_quarter is None or proposal.kind != "actual" or proposal.months:
        return None
    if _A_QUARTER.search(proposal.quote) or _QUARTERS_OF.search(proposal.quote):
        return None
    if _A_YEAR.search(proposal.quote):
        return "a full-year figure taken for a quarter"
    heading = where.heading
    if heading and _YEAR_HEADING.search(heading) and not _A_QUARTER.search(heading):
        return f'a full-year figure taken for a quarter: under the heading "{heading}"'
    return None


#: A column heading for more than a quarter: "Year-to-Date 2022", "Six
#: Months Ended June 30", "Full Year 2021". "Year-to-date" at a first
#: quarter is that quarter.
_LONGER_COLUMN = re.compile(
    r"\b(?:(?P<ytd>year[- ]to[- ]date|ytd)|six months|nine months|twelve months|"
    r"(?:first|second) half|full[- ]year|fiscal year)\b",
    re.I,
)


def column_span(
    proposal: llm.Proposal, spec: llm.KpiSpec, where: Setting = Setting()
) -> Optional[str]:
    """Why a quarter's result is a longer period's, or None.

    A bullet in the "Year-to-Date 2022" column of a release that sets the
    quarter and the year to date side by side (Moody's from the second
    quarter of 2022) states
    the year to date: "Revenue declined 8%" there is the half year, beside
    the quarter's 11%. A balance is the same at either column's end.
    """
    if (
        not where.column
        or proposal.kind != "actual"
        or proposal.fiscal_quarter is None
        or proposal.fiscal_half is not None
        or proposal.months
        or spec.aggregation == "stock"
    ):
        return None
    longer = _LONGER_COLUMN.search(where.column)
    if not longer or _A_QUARTER.search(where.column):
        return None
    if longer.group("ytd") and proposal.fiscal_quarter == 1:
        return None
    return (
        "a longer period's figure taken for a quarter: "
        f'under the column "{where.column}"'
    )


#: A target with no period: "the long-term margin structure", "our longer
#: term model". Long-term debt, assets and incentives are other things.
_LONG_TERM = re.compile(
    r"\blong(?:er)?[- ]?term\b(?!\s+(?:debt|borrowings?|notes|investments?|"
    r"assets?|liabilit|incentive|contracts?|leases?|obligations?))",
    re.I,
)


def long_term_target(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why guidance is a long-term target, or None: "in terms of the
    long-term margin structure, we would like to keep it between 30% and
    35%" is for no fiscal period. The words lead to the number: "we expect
    to invest about $200 billion ... in 2026, and anticipate strong
    long-term return" is the year's."""
    if proposal.kind != "guidance":
        return None
    at = _number_at(proposal, spec)
    if not _LONG_TERM.search(proposal.quote[: at if at is not None else None]):
        return None
    return "a long-term target, no period's guidance"


#: A figure printed in points is a change of a rate, not its level.
_IN_POINTS = re.compile(
    r"[\d.,]*\d\s*(?:%|percent)?\s*(?:(?:-|–|to)\s*[\d.,]*\d\s*)?"
    r"(?:bps|basis[- ]points?|percentage[- ]points?|pp|pts|points?)\b",
    re.I,
)


def in_points(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a rate's figure is a change in points, or None: "Adjusted
    operating margin is expected to expand 125 - 175 bps"."""
    if spec.unit != "percent" or _is_growth(spec):
        return None
    at = _number_at(proposal, spec)
    if at is None or not _IN_POINTS.match(proposal.quote, at):
        return None
    return "a change in points, not the rate"


#: After a margin's figure, the measure it is a share of: "a margin of
#: 3.5% of Gross Bookings", "4.2% as a percentage of GMV".
_SHARE_OF = re.compile(
    r"[\d.,]*\d\s*(?:%|percent\b)\s+(?:of|as an? (?:percentage|share) of)\s+"
    r"(?:our\s+|total\s+)?(?P<base>[A-Za-z][\w&-]*(?:\s+[A-Za-z][\w&-]*){0,2})",
    re.I,
)
#: A base that is revenue, however qualified: "net revenues", "projected
#: revenue", "total sales".
_REVENUE_BASE = re.compile(r"\b(?:revenues?|sales)\b", re.I)


def other_denominator(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a margin's figure is a share of something other than revenue, or
    None: Uber's "Non-GAAP Operating Income ... resulting in a margin of
    3.5% of Gross Bookings" is no operating margin. A KPI whose label or
    description names that base (Uber's "Adjusted EBITDA Margin (of Gross
    Bookings)", its take rate) keeps it.
    """
    if spec.unit != "percent" or "margin" not in spec.label.lower():
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    match = _SHARE_OF.match(proposal.quote, at)
    if not match:
        return None
    base = match.group("base")
    # The KPI's own words name its base: Uber's take rate is "Revenue as a
    # percentage of Gross Bookings" (PDF text may split the word).
    own = f"{spec.label} {spec.description}".lower()
    if _REVENUE_BASE.search(base) or base.split()[0].lower() in own.split():
        return None
    return f"a share of {base}, not of revenue"


#: Another measure joined to the KPI's name under one figure.
_JOINED_AFTER = re.compile(
    r"^\s*(?:and|&|plus)\s+(?:cash\s+|quarterly\s+)?dividends?\b", re.I
)
_JOINED_BEFORE = re.compile(r"\bdividends?\s*(?:and|&|plus)\s*$", re.I)


def combined_measure(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why the figure is the KPI and another measure together, or None:
    "Share repurchases and dividends of $5.2B" is no repurchase figure."""
    at = _number_at(proposal, spec)
    if at is None or not spec.pattern:
        return None
    quote = proposal.quote
    before = [m for m in spec.spans(quote) if m[1] <= at]
    if not before:
        return None
    start, end = before[-1]
    # A pattern may match part of a word: "repurchas" in "repurchases".
    # ``\w*`` matches the empty string, so it always matches.
    end += cast(re.Match[str], re.match(r"\w*", quote[end:])).end()
    if re.match(r"\w+ed\b", quote[start:]):
        # "paid $46 million in cash dividends and repurchased 44.4 million
        # shares for $814 million": two verbs, two figures.
        return None
    if _JOINED_AFTER.match(quote[end:at]) or _JOINED_BEFORE.search(quote[:start]):
        return "the KPI and dividends together"
    return None


#: A statement's row lifted as a sentence: a label, then bare figures, with
#: no word that states them. "Cash generated by operating activities
#: 3,938", "Net cash provided by operating activities $ 15 $ 606 **".
_BARE_ROW = re.compile(
    r"^[A-Z][A-Za-z ,&/()’'-]*?(?:\s+[$€£]?\s?\(?[\d,]+(?:\.\d+)?\)?%?)+"
    r"(?:\s*(?:\*+|[†‡]))*$"
)
_ROW_VERB = re.compile(
    r"\b(?:was|were|is|are|grew|rose|fell|increased|decreased|declined|reached|"
    r"totaled|totalled|of|to|at)\b",
    re.I,
)


def bare_row(quote: str) -> bool:
    """The quote is a table's row, not a sentence."""
    quote = " ".join(quote.split())
    if quote[:1] in _BULLETS or not _BARE_ROW.match(quote):
        return False
    # The pattern matches the empty string, so it always matches.
    label = cast(re.Match[str], re.match(r"[^\d$€£(]*", quote)).group()
    return not _ROW_VERB.search(label)


_BENEFIT_BEFORE = re.compile(r"\bbenefit of\s*\(?$", re.I)
_BENEFIT_AFTER = re.compile(r"[\d.]+\s?(?:%|percent)\s+(?:tax\s+)?benefit\b", re.I)


def stated_as_benefit(proposal: llm.Proposal, spec: llm.KpiSpec) -> bool:
    """A tax rate stated as a benefit is negative: "was a benefit of 3.7
    percent"."""
    if not spec.kpi.endswith("effective_tax_rate"):
        return False
    at = _number_at(proposal, spec)
    if at is None:
        return False
    # "was a 4.8 percent benefit" (NVIDIA's Q4 FY2022, issue 371) states the
    # sign after the figure.
    return bool(_BENEFIT_BEFORE.search(proposal.quote[:at])) or bool(
        _BENEFIT_AFTER.match(proposal.quote, at)
    )


#: A total since some earlier start, not the period's: "To date, we have
#: repurchased", "an aggregate of 24.5 million shares", "since inception".
_CUMULATIVE = re.compile(
    r"(?<!year )(?<!year-)\bto[- ]date\b|\ban aggregate of\b|\bin (?:the )?aggregate\b|"
    r"\bcumulative(?:ly)?\b|\bsince (?:inception|the (?:start|beginning|inception) of\b|"
    r"(?:the program|we (?:began|started|became)|becoming)\b)",
    re.I,
)


def cumulative_total(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a flow's figure is a total since some earlier start, or None.

    NVIDIA's 10-Qs say "To date, we have repurchased 2.1 million shares for
    a total cost of approximately $24.6 million" and "Through the end of
    the third quarter of fiscal 2007, we have repurchased an aggregate of
    24.5 million shares" (issue 383): the program's total, not the
    quarter's repurchases.
    """
    if spec.aggregation != "flow" or proposal.kind != "actual":
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    # The figure's own clause, since the last "and" ("repurchasing an
    # aggregate of 6.4 million shares and $106 million in capital
    # expenditures" is capex of the quarter), or the sentence's opening
    # phrase ("To date, we have repurchased").
    clause = re.split(
        r"\band\b", proposal.quote[_clause_start(proposal.quote, at) : at]
    )[-1]
    opening = re.match(r"[^,;]{0,80},", proposal.quote)
    match = _CUMULATIVE.search(clause) or (
        _CUMULATIVE.search(opening.group()) if opening and opening.end() <= at else None
    )
    return f'a cumulative total: "{match.group()}"' if match else None


#: A count of what was added: "30 to 36 new warehouses", "additional".
_ADDED_COUNT = re.compile(r"(?:net\s+)?(?:new|additional)\b", re.I)


def counts_additions(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a balance's count counts what was added, or None.

    "We plan to open 30 to 36 new warehouses in 2014" (Costco, issue 410)
    is openings, not the warehouses in operation the KPI counts.
    """
    if spec.unit != "count" or spec.aggregation != "stock":
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    start, end = _trail(proposal.quote, at)
    return (
        f'counts additions: "{proposal.quote[start:end][:30].strip()}"'
        if _ADDED_COUNT.match(proposal.quote, start)
        else None
    )


#: A rate the year closed on: "exiting the year with 12% revenue growth",
#: "exited 2025 at", "we exit the year growing".
_EXIT = re.compile(
    r"\bexit(?:s|ed|ing)?\s+(?:the\s+|fiscal\s+)?(?:year|(?:19|20)\d\d)\b", re.I
)


def exit_rate(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a year's result is the rate the year exited on, or None.

    "Accelerated our growth, exiting the year with 12% revenue growth, up
    from 6% in 2022" (Netflix's Q4 2023 letter) is the fourth quarter's
    growth: 2023's was 7%. The figure's own clause must say so.
    """
    if proposal.kind != "actual" or proposal.fiscal_quarter is not None:
        return None
    if proposal.fiscal_half or proposal.months:
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    clause = _comma_clause(proposal.quote, at)
    found = _EXIT.search(clause)
    return f'the rate the year exited on: "{found.group()}"' if found else None


#: An outlook a document recalls, in the past tense: "Our outlook for GAAP
#: and non-GAAP tax rates ... were both between".
_RECALLED_OUTLOOK = re.compile(
    r"\b(?:our|the) (?:prior |previous |earlier )?(?:outlook|guidance|forecast)\b"
    r"(?:[^.;]|\.(?=\d))*?\b(?:was|were)\b(?!\s+(?:raised|lowered|increased|"
    r"decreased|reduced|updated|revised|narrowed|reaffirmed|maintained))",
    re.I,
)


def recalled_outlook(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a forecast is one the document recalls, issued earlier, or None.

    NVIDIA's Q2 FY2014 CFO commentary: "Our outlook for GAAP and non-GAAP
    tax rates for the second quarter and annual fiscal 2014 were both
    between 15 percent and 17 percent" (issue 370), the outlook of a
    quarter earlier, recorded with that document.
    """
    if proposal.kind != "guidance":
        return None
    at = _number_at(proposal, spec)
    if at is None:
        return None
    match = _RECALLED_OUTLOOK.search(
        proposal.quote[_clause_start(proposal.quote, at) : at]
    )
    return f'an outlook recalled: "{match.group()[:40]}"' if match else None


#: A range said in words around a figure: "the mid-70% range", "low-30s".
_RANGE_WORD = re.compile(r"\b(?:low|mid|high|upper|lower)[- ]$", re.I)


def range_in_words(proposal: llm.Proposal, spec: llm.KpiSpec) -> Optional[str]:
    """Why a figure is a range said in words, not a value, or None:
    "gross margins to be in the mid-70% range" (NVIDIA, issue 384) is no
    70."""
    at = _number_at(proposal, spec)
    if at is None:
        return None
    match = _RANGE_WORD.search(proposal.quote[max(0, at - 8) : at])
    return f'a range in words: "{match.group()}"' if match else None


def problem(
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    company: str,
    others: Sequence[llm.KpiSpec] = (),
    where: Setting = Setting(),
    lines: Sequence[str] = (),
    full_text: str = "",
) -> Optional[str]:
    """The first thing the sentence's words, or its setting, rule out, or None.

    ``lines`` are the names of the lines the company's statements split by
    (:func:`~filings.kpis.segments.line_names`), and ``full_text`` the
    document the sentence is from."""
    return (
        earlier_issue(proposal, spec)
        or guidance_base(proposal, spec)
        or recalled_outlook(proposal, spec)
        or range_in_words(proposal, spec)
        or cumulative_total(proposal, spec)
        or counts_additions(proposal, spec)
        or exit_rate(proposal, spec)
        or growth_basis(proposal, spec, where)
        or pro_forma_growth(proposal, spec)
        or not_a_period(proposal, spec)
        or respective_span(proposal, spec)
        or year_to_date(proposal, spec)
        or under_span_heading(proposal, spec, full_text)
        or year_as_quarter(proposal, spec, where)
        or column_span(proposal, spec, where)
        or a_change(proposal, spec)
        or long_term_target(proposal, spec)
        or in_points(proposal, spec)
        or other_denominator(proposal, spec)
        or combined_measure(proposal, spec)
        or restated_measure(proposal, spec)
        or wrong_basis(proposal, spec, where)
        or another_kpis(proposal, spec, others)
        or counts_something_else(proposal, spec)
        or (
            segment_unnamed(proposal, where, full_text, lines)
            or part_of_segment(proposal, spec, company, lines)
            if proposal.member
            else part_of_kpi(proposal, spec, company, where, lines)
        )
    )


def part_of_segment(
    proposal: llm.Proposal,
    spec: llm.KpiSpec,
    company: str,
    lines: Sequence[str] = (),
) -> Optional[str]:
    """Why a segment's figure is a part of that segment's KPI, or None.

    The sentence is judged as :func:`part_of_kpi` judges the company's, with
    the segment's own name allowed: "Walmart U.S. comparable sales" is the
    segment's KPI, "Walmart U.S. grocery comparable sales" a part of it. The
    heading is not judged, since it names the segment.
    """
    # The member's tokens as the word lists hold them ("U.S." -> "u.s"),
    # and their pieces ("u", "s").
    names = " ".join(proposal.names())
    member = {_bare(t) for t in names.split()} | set(
        re.findall(r"[a-z0-9&]+", names.lower())
    )
    # An initialism is spelled with stops or without: "Sam's Club US
    # membership income" is Sam's Club U.S.'s.
    member |= {t.replace(".", "") for t in member}
    # The segment calls itself one: "Computing and Graphics segment revenue"
    # is the segment's revenue.
    member |= {"segment", "segments"}
    words = _allowed_words(company, spec) | frozenset(member)
    # "A WS revenue" is AWS's, not a "WS" part of it.
    joined = _with_initialisms_joined(proposal.quote, proposal.names())
    return _part_in_sentence(replace(proposal, quote=joined), spec, words, lines)


def _words(text: str) -> list[str]:
    return re.findall(r"[a-z0-9&]+", text.casefold().replace("’", "'"))


#: A name of three to six capitals: "AWS", "MIS".
_INITIALISM = re.compile(r"[A-Z]{3,6}")


def _with_initialisms_joined(text: str, names: Sequence[str]) -> str:
    """The text with each name of capitals it breaks by spaces joined again.

    A PDF's text can break a word where its font kerns a pair of letters:
    Amazon's 2023-2025 letters print "A WS revenue" (and "Y oY", "T o our
    shareholders"), which named no AWS. Only the name's own capitals join,
    so "a ws" stays two words, and a name of two capitals ("MA") is not
    joined from two words ("M A"). Nor does a line of capitals, where the
    words on both sides are capitals too: "AS THAT TER M IS DEFINED" names
    no MIS, while "leverage Generative AI. A WS is offering" names AWS.
    """
    for name in names:
        if _INITIALISM.fullmatch(name):
            pattern = re.compile(rf"(?<![A-Za-z0-9&]){' ?'.join(name)}(?![A-Za-z0-9&])")

            def joined(match: re.Match[str]) -> str:
                before = match.string[max(0, match.start() - 30) : match.start()]
                after = match.string[match.end() : match.end() + 30]
                around = before.split()[-1:] + after.split()[:1]
                if (
                    " " in match.group(0)
                    and len(around) == 2
                    and all(_CAPITALS.fullmatch(w) for w in around)
                ):
                    return match.group(0)
                return name

            text = pattern.sub(joined, text)
    return text


#: A word of two capitals or more, as a line set in capitals prints.
_CAPITALS = re.compile(r"[A-Z]{2,}[.,;:]?")


COMPANY_WIDE = llm.COMPANY_WIDE

#: How far back a segment named before a sentence still sets it: a speaker's
#: few sentences about the segment, not the turn before.
NAMED_BEFORE_REACH = 1200


def _last_at(words: list[str], name: list[str]) -> int:
    """Where the last mention of ``name`` ends in ``words``, or -1."""
    ends = [
        i + len(name)
        for i in range(len(words) - len(name) + 1)
        if words[i : i + len(name)] == name
    ]
    return ends[-1] if ends else -1


def _mentions(text: str, name: str) -> list[tuple[int, int]]:
    """Where ``text`` names ``name``, word for word, with any space between
    the words and either apostrophe."""
    plain = text.replace("’", "'")
    parts = re.findall(r"[A-Za-z0-9&]+", name.replace("’", "'"))
    if not parts:
        return []
    pattern = r"(?<![A-Za-z0-9&])" + r"\W+".join(map(re.escape, parts))
    return [m.span() for m in re.finditer(pattern + r"(?![A-Za-z0-9&])", plain, re.I)]


def named_before(
    full_text: str, quote: str, proposal: llm.Proposal, lines: Sequence[str] = ()
) -> bool:
    """The segment is the last one named in the text just before the sentence.

    A call's speaker names the segment once and goes on without it: "This is
    the third consecutive year Sam's Club has been recognized. Membership and
    other income remains a bright spot, growing 10.5 percent. Membership
    income by itself grew 10.9 percent." Nothing after the name may name
    another of the company's lines, call itself total, consolidated or the
    company's, or head a section of its own ("Guidance"). A mention inside
    another line's name is none: "U.S." in "Sam's Club U.S." does not name
    Walmart U.S.
    """
    full_text = _with_initialisms_joined(full_text, proposal.names())
    quote = _with_initialisms_joined(quote, proposal.names())
    pos = full_text.find(quote)
    if pos < 0:
        return False
    own = [m for m in proposal.names() if _words(m)]
    if not own:
        return False
    headings = [
        h
        for h in (
            setting(full_text, quote).heading,
            llm.heading_before(full_text, pos),
            line_title(full_text, pos),
            closing_title(full_text, pos),
        )
        if h
    ]
    if any(_mentions(h, n) for h in headings for n in own) and not llm.segment_heading(
        full_text, quote, [(proposal.axis, proposal.member)]
    ):
        # A heading that mentions the segment and is not its own says whose
        # the sentence is: "Bodega and Sam's Club" heads Walmex's formats,
        # "Walmart International - key market highlights Canada" one market.
        return False
    start = max(0, pos - NAMED_BEFORE_REACH)
    before = full_text[start:pos]
    own_words = [_words(n) for n in own]

    def is_own(line: str) -> bool:
        # The segment itself, or a shorter name of it: "Sam's Club" beside
        # "Sam's Club U.S.". A line that only ends in its words ("Sam's
        # Club U.S." beside "U.S.") is another.
        w = _words(line)
        return any(w == o or _last_at(o, w) >= 0 or o == w[: len(o)] for o in own_words)

    others = [line for line in lines if _words(line) and not is_own(line)]
    inside = [span for line in others for span in _mentions(before, line)]
    named = [
        end
        for n in own
        for begin, end in _mentions(before, n)
        if not any(a <= begin and end <= b for a, b in inside)
    ]
    if not named:
        return False
    at = max(named)
    rest = before[at:]
    if any(a >= at for a, _ in inside):
        return False
    if any(rest.rfind(h) >= 0 for h in headings):
        # A heading between the name and the sentence opens another section.
        return False
    return not (COMPANY_WIDE.search(rest) or COMPANY_WIDE.search(quote))


def segment_unnamed(
    proposal: llm.Proposal,
    where: Setting = Setting(),
    full_text: str = "",
    lines: Sequence[str] = (),
) -> Optional[str]:
    """Why a segment's figure is not that segment's, or None.

    The segment's name must be in the sentence or in what sets it: its
    heading, its paragraph's label, its parent bullet, or the text just
    before it where the segment is the last line named
    (:func:`named_before`). "Walmart U.S. comparable sales grew 4.1%" names
    Walmart U.S.; a company-wide sentence the model filed under a segment
    names none.
    """
    names = [n for n in (_words(m) for m in proposal.names()) if n]
    if not names:
        return None
    for text in (proposal.quote, where.heading, where.label, where.carry):
        words = _words(_with_initialisms_joined(text, proposal.names()))
        for name in names:
            if any(words[i : i + len(name)] == name for i in range(len(words))):
                return None
    if full_text and named_before(full_text, proposal.quote, proposal, lines):
        return None
    return f'the segment "{proposal.member}" is not named'
