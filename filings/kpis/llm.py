"""Ask a local model which KPI figures a document's sentences state.

A fact is only ever kept when its quote names the KPI and prints the number
(:mod:`filings.kpis.proposals`), so only a sentence that does both can yield
one. The model is therefore not given the document: it is given those
sentences, numbered, each with the KPIs it may be about, and answers with a
sentence number, never a copied quote. That is what makes a small local
model usable here:

- **Time.** A 14B model on a laptop reads about 100 tokens a second and
  writes about 10. A whole 9,000-character passage costs half a minute
  before the first word of the answer, and a copied quote another seven
  seconds a fact. A dozen candidate sentences cost a few seconds.
- **Care.** Choosing among two or three candidate KPIs for one sentence is
  a far easier question than finding every KPI of a catalog in a page.

The instructions and the KPI catalog open every prompt of a company
unchanged, so ``llama-server`` reuses their evaluation from one request to
the next and only the sentences are new.

The model runs behind an OpenAI-compatible endpoint (llama.cpp's
``llama-server`` on the Mac and the GPU server alike; Ollama or vLLM also
serve one), reached with the ``openai`` client: ``KPI_LLM_BASE_URL`` and
``KPI_LLM_MODEL``. ``KPI_LLM_EXTRA_BODY`` is JSON merged into every request,
for what a model needs said to it: Qwen3 answers four times faster with
``{"chat_template_kwargs": {"enable_thinking": false}}``. Output is
constrained to a JSON schema, and every answer is cached on disk by prompt,
prompt version and model, so a re-run asks nothing it has asked before.
Nothing downstream depends on the cache: accepted results live in
``raw.kpi_prose_facts``.

``KPI_LLM_TIMEOUT`` (seconds a request may take), ``KPI_LLM_RETRIES``
(retries of a dropped connection, a timeout, a 408, 409, 429 or 5xx),
``KPI_LLM_MAX_TOKENS``, ``KPI_LLM_BATCH`` and ``KPI_LLM_PARALLEL`` are
numbers; one that is not stops the run naming the variable. So does a key
or model the server rejects, rather than every request failing in turn.
"""

from __future__ import annotations

import csv
import hashlib
import json
import logging
import os
import re
import tempfile
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from pathlib import Path
from typing import Any, Callable, Iterable, Optional, Sequence, TypedDict, TypeVar

from .grounding import BULLETS as _BULLETS
from .grounding import (
    PERIOD,
    is_prose,
    number_in_quote,
    number_spans,
    scaled_numbers,
    translated,
)

logger = logging.getLogger(__name__)

_T = TypeVar("_T")


def _setting(name: str, default: _T, cast: Callable[[str], _T]) -> _T:
    """The environment variable ``name`` read with ``cast``, or ``default``
    when it is unset or empty."""
    raw = os.getenv(name)
    if not raw:
        return default
    try:
        return cast(raw)
    except ValueError as e:
        raise ValueError(f"{name}={raw!r} is not a valid {cast.__name__}") from e


#: Bump when the prompt or schema changes, so cached answers are not reused.
PROMPT_VERSION = 6

#: The longest sentence sent whole; a longer one is cut to windows around
#: the words that name a KPI.
SNIPPET_CHARS = 500
#: How far after a KPI's name, in a sentence too long to send whole, its
#: number may be printed and still be shown.
LONG_REACH = 700
#: Text shown before a sentence, where its period or section is often said.
CONTEXT_CHARS = 160
#: Sentences per request, unless ``KPI_LLM_BATCH`` says otherwise. A small
#: model's answer about a sentence moves with the sentences beside it, so a
#: change that adds a candidate sentence anywhere moves facts elsewhere; one
#: sentence a request makes every answer depend on its own sentence only.
SNIPPETS_PER_REQUEST = 12


#: A batch of at least this many sentences that yields no fact is asked
#: again in two halves.
SPLIT_EMPTY = 4


def batch_size() -> int:
    return max(1, _setting("KPI_LLM_BATCH", SNIPPETS_PER_REQUEST, int))


#: Tokens an answer may write. 1500 cut off the answers to S&P Global's
#: longest candidate lists, which then failed on every retry (issue 87); an
#: answer that runs out of room is not cached, so the limit keys nothing.
DEFAULT_MAX_TOKENS = 4000
#: Seconds a request may take; the longest seen is under a minute.
DEFAULT_TIMEOUT = 300.0
#: Retries of a request that failed on the way (a dropped connection, a
#: timeout, a rate limit, a 5xx), with backoff. A request the server
#: refused (a local server's context exceeded) is not retried.
DEFAULT_RETRIES = 2


class ModelError(Exception):
    """The model's answer to one request cannot be used."""


class ConfigError(Exception):
    """The server rejected the key, the model or the URL: no request can
    succeed, so the run stops instead of failing every request in turn."""


#: Requests in flight at once. One is the default: a second slot adds about
#: a sixth to a laptop's throughput and loses the first slot's cached
#: instructions. A server with GPU room to spare can take more.
DEFAULT_PARALLEL = 1


def parallel() -> int:
    """Requests sent at once (``KPI_LLM_PARALLEL``, at least 1)."""
    return max(1, _setting("KPI_LLM_PARALLEL", DEFAULT_PARALLEL, int))


DEFAULT_CACHE = Path.home() / ".edgar" / "_kpi_llm"
#: Worked examples shown in every prompt: one row per mistake worth teaching.
EXAMPLES_CSV = Path(__file__).with_name("examples.csv")

#: What a figure covers: a fiscal quarter, a half year or the full year. One
#: field, so an answer cannot name a quarter and a half at once.
PERIODS = ("Q1", "Q2", "Q3", "Q4", "H1", "H2", "FY")


@dataclass(frozen=True)
class KpiSpec:
    kpi: str
    label: str
    unit: str
    aggregation: str
    description: str = ""
    #: A regular expression for the words a document uses for this KPI
    #: (``kpi_definitions.quote_pattern``). Only a sentence that matches is
    #: shown to the model for the KPI, and a quote must match to be kept.
    #: Empty matches every sentence.
    pattern: str = ""
    #: For a non-GAAP KPI, the pattern of the GAAP line it restates
    #: (:func:`with_twins`): non-GAAP operating income's is operating
    #: income's.
    twin: str = ""
    #: The fiscal years the KPI's key stands for, inclusive; None is open
    #: (``kpi_definitions.from_year`` and ``to_year``). Netflix's
    #: subscribers end in 2011 and its paid memberships begin there.
    from_year: Optional[int] = None
    to_year: Optional[int] = None

    def holds(self, fiscal_year: int) -> bool:
        """The key stands for this fiscal year."""
        return (self.from_year is None or fiscal_year >= self.from_year) and (
            self.to_year is None or fiscal_year <= self.to_year
        )

    def matches(self, text: str) -> bool:
        return not self.pattern or bool(_compiled(self.pattern).search(text))

    def spans(self, text: str) -> list[tuple[int, int]]:
        """Where ``text`` names the KPI."""
        if not self.pattern:
            return [(0, len(text))]
        return [m.span() for m in _compiled(self.pattern).finditer(text)]


@lru_cache(maxsize=1024)
def _compiled(pattern: str) -> re.Pattern[str]:
    """A KPI's pattern, compiled once: it is matched against every sentence."""
    return re.compile(pattern, re.I)


@dataclass(frozen=True)
class Snippet:
    """A sentence that names a KPI and prints a number."""

    text: str
    #: The text just before it.
    context: str
    #: The KPIs whose pattern the sentence matches.
    kpis: tuple[str, ...]
    #: The heading of the section it sits in ("Fourth Quarter Fiscal Year
    #: 2018 Non-GAAP Results", "International Streaming"), or "".
    section: str = ""


@dataclass(frozen=True)
class Proposal:
    kpi: str
    kind: str
    fiscal_year: int
    fiscal_quarter: Optional[int]
    #: 1 or 2 for a figure covering the first or second half of the year.
    fiscal_half: Optional[int]
    value: Optional[Decimal]
    low: Optional[Decimal]
    high: Optional[Decimal]
    scale: str
    #: The sentence the figure was read from, as the document prints it.
    quote: str
    #: The words of the sentence the model says name the measure.
    measure: str = ""
    #: The cut a segment's or region's figure is on, as the statements name
    #: it ("Product", "Walmart U.S."); empty for the company's own figure.
    axis: str = ""
    member: str = ""
    #: The member's other names, its labels as filed that the statements
    #: renamed ("MIS" for Moody's Investors Service): a sentence that names
    #: one names the segment (:func:`filings.kpis.segments.other_names`).
    member_names: tuple[str, ...] = ()
    #: The months of a year to date that is neither a half nor the year,
    #: ending with ``fiscal_quarter``: 9 for the first nine months. None for
    #: a quarter, a half or a year. The model never answers one: a flow's
    #: figure the sentence gives for nine months is moved onto them
    #: (:func:`filings.kpis.proposals.on_own_span`).
    months: Optional[int] = None

    def names(self) -> tuple[str, ...]:
        """The member's name and its other names, the member first."""
        return (self.member, *self.member_names) if self.member else ()


#: A company's segment or region as its statements name it: (axis, member).
Segment = tuple[str, str]


#: A sentence ends at ". ", "! " or "? " before a capital, a digit, a quote
#: or a currency sign. A list item starts a sentence of its own, full stop
#: before it or not: releases set their headline figures as bullets with none.
_SENTENCE_END = re.compile(
    r"\s*\n\s*|(?<=[.!?])[\"”’)\]]*[^\S\n]+(?=[A-Z0-9\"“‘(\[$€£])|[^\S\n]*(?=["
    + _BULLETS
    + "])"
)
#: Words whose full stop does not end a sentence.
_ABBREVIATION = re.compile(
    r"(?:\b(?:vs|sept?|inc|corp|co|ltd|mr|mrs|ms|dr|no|approx|est|jan|feb|mar|apr|"
    r"jun|jul|aug|oct|nov|dec|u\.s|e\.g|i\.e|fig)|(?:^|\s)[A-Z])\.$",
    re.I,
)


def sentences(text: str) -> list[tuple[int, int]]:
    """The spans of the text's sentences.

    A line ends a sentence: :func:`~filings.documents.text.html_text` breaks
    lines only between paragraphs, headings and rows.
    """
    spans: list[tuple[int, int]] = []
    start = 0
    for match in _SENTENCE_END.finditer(text):
        bullet = text[match.end() : match.end() + 1] in _BULLETS
        line = "\n" in match.group()
        if (
            not bullet
            and not line
            and _ABBREVIATION.search(text[start : match.start()])
        ):
            continue
        if match.start() > start:
            spans.append((start, match.start()))
        start = match.end()
    if start < len(text):
        spans.append((start, len(text)))
    return spans


#: Words of a sentence that looks ahead.
_FORWARD = re.compile(
    r"expect|outlook|guidance|guide|forecast|anticipat|project|target|will be|"
    r"plan to|intend|going to|\bwill\b|\bshould\b",
    re.I,
)
#: Words of a sentence that states a year: "for the full year", "fiscal
#: 2025", "in 2013", "for the year ended".
_A_YEAR = re.compile(
    r"\b(?:full[- ]year|for the (?:full )?year|year ended|fiscal (?:year )?"
    r"(?:19|20)\d\d|(?:for|in|during|of) (?:fiscal )?(?:19|20)\d\d\b|annual)",
    re.I,
)
#: A sentence that carries on the one before: "We expect COGS of $29.6 to
#: $29.8 billion. And operating expense of $16.8 to $16.9 billion ...".
_CARRIES_ON = re.compile(r"^(?:and|also|plus)\b", re.I)


def _previous_sentence(text: str, at: int) -> str:
    """The sentence that ends right before ``at``."""
    before = text[max(0, at - SNIPPET_CHARS) : at].rstrip()
    cut = max(before[:-1].rfind(". "), before[:-1].rfind("? "), before[:-1].rfind("! "))
    return before[cut + 1 :]


#: Where a bullet's own words end and a table run into it begins: a figure
#: followed by a capitalized word, or by a footnote number and one.
_TABLE_AFTER = re.compile(r"\s+(?:\d{1,2}\s+)?(?=[A-Z])")


def bullet_head(text: str) -> Optional[str]:
    """A bullet's own sentence, when the text of a table follows it unbroken.

    "•Adjusted EBITDA of $975 million to $1.025 billion 1 Financial and
    Operational Highlights for Second Quarter 2023 Three Months Ended ..."
    is a bullet the page set above a table; the bullet is the text up to the
    first figure that a capitalized word follows. None when no such figure
    leaves a sentence.
    """
    for _, end, number, scale in number_spans(text):
        tail = text[end:]
        suffix = re.match(
            r"\s*(?:million|billion|thousand|percent|%)\b|\s*%", tail, re.I
        )
        stop = end + (suffix.end() if suffix else 0)
        if not number or not _TABLE_AFTER.match(text, stop):
            continue
        head = text[:stop].strip()
        return head if is_prose(head) else None
    return None


#: How far above a sentence its section's heading is looked for.
HEADING_REACH = 4000
#: Words of a table's column header, which heads columns, not a section:
#: "Three Months Ended", "% Change", "Increase / (Decrease)", "Q/Q".
_COLUMN_HEADER = re.compile(
    r"\b(?:months?|weeks?|quarters?|years?) ended\b|\b(?:three|six|nine|twelve) "
    r"months\b|\bchange\b|\bincrease\b|\bdecrease\b|%|\bq/q\b|\by/y\b|"
    r"\(unaudited\)|\bin (?:millions|thousands|billions)\b",
    re.I,
)
_HEADING_WORD = re.compile(r"[A-Za-z][\w&’'-]*")


_INITIALISM_END = re.compile(r"(?<![\w.])(?:[A-Z]\.){2,}$")


def is_heading(line: str) -> bool:
    """A line that names a section: short, no full stop, its words capitalized.

    "2 Fourth Quarter Fiscal Year 2018 Non-GAAP Results From Continuing
    Operations", "OPERATING EXPENSES AND MARGIN", "International Streaming".
    A table row ("Revenue $1,428 $1,305 Up 9%") prints numbers; a sentence
    ends on a stop or has its small words in lower case.
    """
    line = line.strip()
    # "Sam’s Club U.S.": the stop of an initialism ends no sentence.
    if _INITIALISM_END.search(line):
        line = line[:-1]
    if not line or len(line) > 140 or line[-1] in ".,;!?&":
        return False
    if line[0] in _BULLETS or line[0] in "&(%$-–—":
        return False
    # A heading set in capitals may carry its headline figure ("FULL YEAR
    # OPERATING EXPENSES UP 13%"): its percent sign heads no column.
    if _COLUMN_HEADER.search(line.replace("%", "") if line.isupper() else line):
        return False
    words = _HEADING_WORD.findall(line)
    if not 1 <= len(words) <= 16:
        return False
    figures = [
        t
        for t in line.split()
        if re.search(r"\d", t) and not re.fullmatch(r"(?:19|20)\d\d|\d", t)
    ]
    if figures:
        return len(figures) == 1 and len(words) >= 3 and line.isupper()
    long_words = [w for w in words if len(w) >= 4]
    if not long_words:
        return False
    capitalized = sum(1 for w in long_words if w[0].isupper())
    return capitalized / len(long_words) >= 0.75


#: One cell's figure: "13,073", "$ 1,128,012", "(276,873)", "49 %".
_CELL = r"[$€£]?\s?\(?\d(?:[\d.,]*\d)?\)?\s?%?"
#: A row's figures at its end: "13,073", "$ 1,128,012 49 %", "(2) — (2)",
#: "58,059 (276,873) n/m". A range ("Free Cash Flow guidance $1.4 to $1.6
#: billion") is not one: guidance tables have no table path, and the model
#: is the only reader of their rows.
_ROW_END = re.compile(rf"(?:\s+{_CELL}|\s+[—–-]+|\s+(?:n/?m|n\.m\.))+\s*$", re.I)
#: A verb of a sentence that states a figure.
_STATES = re.compile(
    r"\b(?:was|were|is|are|be|been|has|have|had|grew|rose|fell|increased|"
    r"decreased|declined|reached|totaled|totalled|expects?|expected|reported|"
    r"delivered|generated|surpassed|exceeded|added|ended|amounted|came|stood|"
    r"improved|grows?|rises?|falls?|represents?|represented)\b",
    re.I,
)


#: A word that leads on to a figure in prose: "of $0.04", "to $850 million",
#: "as of March 31, 2010".
_LEADS_ON = frozenset(
    """
    of to at by from was were is are about approximately around nearly over
    under than and or as in on for up down vs versus totaled reached between
    january february march april may june july august september october
    november december jan feb mar apr jun jul aug sep sept oct nov dec
    million millions billion billions thousand percent
    """.split()
)


def is_table_row(line: str) -> bool:
    """A table row, now that rows are lines: a label ending on bare figures
    ("Deferral of unearned revenue 13,073", "Google websites as % of
    advertising revenues 71.2") with no verb that states them. A figure led
    on to ("Adjusted earnings per share, diluted of $0.04") is prose, and so
    is a bullet ("• Revenue: $16.0 billion").

    Whitespace is collapsed first, as document text already is: cells set
    apart by runs of spaces could be split between ``_ROW_END``'s spaces in
    exponentially many ways before a line that is no row fails it."""
    line = " ".join(line.split())
    if line[:1] in _BULLETS:
        return False
    end = _ROW_END.search(line)
    if not end or _STATES.search(line):
        return False
    words = re.findall(r"[A-Za-z]+", line[: end.start()])
    return bool(words) and words[-1].lower() not in _LEADS_ON


def heading_before(text: str, at: int, reach: int = HEADING_REACH) -> str:
    """The heading of the section that the text at ``at`` sits in, or ""."""
    lo = max(0, at - reach)
    line_start = text.rfind("\n", lo, at) + 1
    if line_start <= lo:
        return ""
    lines = text[lo : line_start - 1].split("\n")
    for line in reversed(lines[1:] if lo else lines):
        if is_heading(line):
            return line.strip()
    return ""


def _has_number(text: str) -> bool:
    return any(number != 0 for number, _ in scaled_numbers(text))


#: A section heading that sets a basis: "Third Quarter Fiscal Year 2010
#: Non-GAAP Results", "GAAP Financial Results", "Non-GAAP Highlights".
_SECTION = re.compile(
    r"\b(non-gaap|gaap)(?:\s*\(\d\)|\*|\d)?\s+(?:financial\s+)?"
    r"(?:results|highlights|summary)\b",
    re.I,
)
#: How far a section's basis reaches: a few paragraphs.
SECTION_REACH = 2500


#: A heading that starts a sibling section of a basis heading: another
#: period's or another set's results.
_RESULTS_HEADING = re.compile(
    r"\b(?:results|highlights|summary|quarter|fiscal year|full year|outlook|"
    r"guidance|forecast|commentary)\b",
    re.I,
)


#: Words that cite a section rather than open one, up to the mark.
_CITED = re.compile(
    r"(?:\bentitled|\bsee\b|\brefer(?:s|red)? to|\bsections?\b|\bunder\b)"
    r"[^.\n]*[\"“'‘]?[^.\n]*$|[\"“‘]\s*[^\"“”\n]*$",
    re.I,
)


def _is_period_heading(line: str) -> bool:
    """A heading, its period written any way: "Q4 2017 Results" as much as
    "Fourth Quarter 2017 Results", whose "Q4" is no figure."""
    return is_heading(
        " ".join(
            "Period" if PERIOD.fullmatch(token.strip(".,;:()[]\"'")) else token
            for token in line.split()
        )
    )


def section_basis(text: str, at: int) -> str:
    """The basis of the section ``at`` sits in: "gaap", "non-gaap" or "".

    A later heading of results that names no basis ends the section: "Fiscal
    Year 2018 Financial Results From Continuing Operations" after "Fourth
    Quarter Fiscal Year 2018 Non-GAAP Results" is GAAP and non-GAAP alike.
    """
    marks = [
        mark
        for mark in _SECTION.finditer(text, max(0, at - SECTION_REACH), at)
        # A heading sets a basis; a sentence that cites a section ("see
        # the sections entitled ... Reconciliation of GAAP to Non-GAAP
        # Results") does not.
        if not _CITED.search(text[max(0, mark.start() - 120) : mark.start()])
    ]
    if not marks:
        return ""
    last = marks[-1]
    between = text[last.end() : at].split("\n")[1:-1]
    if any(
        _RESULTS_HEADING.search(line) and _is_period_heading(line)
        # A page's running header repeats the document's title ("Avago
        # Technologies Limited Announces First Quarter Fiscal Year 2013
        # Financial Results") on every page; it opens no section.
        and text.count(f"\n{line.strip()}\n") < 2
        for line in between
    ):
        return ""
    return last.group(1).lower()


#: A preface that puts every later growth rate on a constant-currency basis:
#: "All growth rates reflect YoY growth and are on a constant-currency basis,
#: unless otherwise noted", "For the remainder of this discussion, all third
#: quarter growth rates ... are on a constant currency basis", "All
#: comparisons are year over year and on a constant currency basis".
_CURRENCY_PREFACE = re.compile(
    r"\ball\s+(?:[\w-]+\s+){0,3}?(?:growth(?:\s+rates?)?|comparisons|changes|"
    r"percentages?)\b[^.]{0,120}?\b(?:constant[- ]?(?:currency|dollars?)|"
    r"currency[- ]neutral|f/?x[- ]neutral)\b[^.]{0,40}?\bunless otherwise\b",
    re.I,
)


def preface_basis(text: str, at: int) -> str:
    """ "organic" when a preface before ``at`` says growth rates are in
    constant currency unless noted, else "".

    Uber's remarks and Microsoft's calls state it once, and every rate
    after it with no basis of its own is constant currency: "Revenue was
    $3.2 billion, down 15%" after "All comparisons are year over year and
    on a constant currency basis, unless otherwise noted" is the
    constant-currency decline; the reported one was 16%.
    """
    end = _currency_preface_end(text)
    return "organic" if end is not None and end <= at else ""


@lru_cache(maxsize=8)
def _currency_preface_end(text: str) -> Optional[int]:
    match = _CURRENCY_PREFACE.search(text)
    return match.end() if match else None


def is_non_gaap(spec: KpiSpec) -> bool:
    label = spec.label.lower()
    return "non-gaap" in label or "adjusted" in label


#: Words that put a whole clause on another basis than GAAP, whatever the
#: measure: "operating income, excluding restructuring charges, was",
#: "earnings per share before special items", "pro forma net income".
BASIS_CLAUSE = re.compile(
    r"\bexclud(?:es?|ed|ing)\b|\bexclusive of\b|\badjusting for\b|"
    r"\bbefore (?:the )?(?:special|certain|one-time|non-recurring|unusual|"
    r"restructuring|impact|effect)\b|\bpro[- ]forma\b|"
    r"\bwithout (?:the )?(?:impact|effect)\b",
    re.I,
)
#: How far from the line's name such a clause is still about it, before and
#: after: the reach the non-GAAP patterns give "non-GAAP".
BASIS_BEFORE = 200
BASIS_AFTER = 200
#: A sentence that opens on such a clause is on that basis to its end:
#: "Excluding the special item, operating income of $2.7 billion was
#: essentially unchanged ..., resulting in an operating margin of 57.7%".
#: What may come before the clause: a bullet, a quote mark, a space.
_LEAD = " \t-–—\"“‘'" + _BULLETS


def with_twins(specs: Sequence[KpiSpec]) -> list[KpiSpec]:
    """``specs``, each non-GAAP KPI knowing the pattern of its GAAP line."""
    patterns = {spec.kpi: spec.pattern for spec in specs}
    return [
        (
            replace(spec, twin=patterns.get(spec.kpi.removeprefix("non_gaap_"), ""))
            if spec.kpi.startswith("non_gaap_")
            else spec
        )
        for spec in specs
    ]


#: Where one figure's clause ends and another's begins: "..., and
#: operating income was", "; net income".
_CLAUSE_BREAK = re.compile(r";\s|\.\s|,\s+(?:and|while|but|whereas)\s", re.I)


def _on_another_basis(spec: KpiSpec, sentence: str) -> bool:
    """The sentence names the KPI's GAAP line with a basis word beside it,
    in the line's own clause: "Net revenues excluding pass-through costs
    were $2.1 billion, and operating income was $450 million" puts only
    revenue on another basis."""
    lines = list(_compiled(spec.twin).finditer(sentence))
    if not lines:
        return False
    opens = bool(
        BASIS_CLAUSE.match(sentence, len(sentence) - len(sentence.lstrip(_LEAD)))
    )
    breaks: list[tuple[int, int]] = []
    for m in _CLAUSE_BREAK.finditer(sentence):
        # ", and" ends a clause that has stated its figure; in a list ("...,
        # amortization of intangible assets, and other costs, was $32.8
        # million") it ends nothing.
        since = breaks[-1][1] if breaks else 0
        if m.group().startswith(",") and not re.search(
            r"\d", sentence[since : m.start()]
        ):
            continue
        breaks.append(m.span())
    for m in lines:
        lo = max([end for _, end in breaks if end <= m.start()], default=0)
        hi = min(
            [start for start, _ in breaks if start >= m.end()], default=len(sentence)
        )
        if (
            opens
            or BASIS_CLAUSE.search(
                sentence, max(lo, m.start() - BASIS_BEFORE), m.start()
            )
            or BASIS_CLAUSE.search(sentence, m.end(), min(hi, m.end() + BASIS_AFTER))
        ):
            return True
    return False


#: A sentence that leaves its measure to the one before: "For 2026, we
#: forecast revenue of $50.7B-$51.7B. This represents 12%-14% year over year
#: growth (or 11%-13% F/X neutral growth)".
_REFERS_BACK = re.compile(
    r"(?:this|that|which)\s+(?:represents|represented|equates|equated|implies|"
    r"implied|translates|translated|means)\b",
    re.I,
)


def referred_to(text: str, at: int) -> str:
    """The sentence before ``at`` when the sentence at ``at`` refers back to
    it ("This represents ..."), else ""."""
    lead = len(text) - len(text[at:].lstrip(_LEAD))
    if not _REFERS_BACK.match(text, lead):
        return ""
    before = text[max(0, at - SNIPPET_CHARS) : at].rstrip()
    # The last sentence end before it, at a line break too: "... free cash
    # flow.\nFor 2026, we forecast revenue of $50.7B-$51.7B."
    ends = [m.end() for m in re.finditer(r"[.?!][\"”’)]?\s+", before[:-1])]
    return before[ends[-1] if ends else 0 :].strip()


def names_kpi(
    spec: KpiSpec,
    sentence: str,
    section: str = "",
    currency: str = "",
    before: str = "",
) -> bool:
    """The sentence names the KPI, read in its section.

    Under a "Non-GAAP Results" heading, "Net income was $152 million" names
    non-GAAP net income: the heading's basis is read as the sentence's own.
    A non-GAAP KPI is also named by its GAAP line in a clause put on
    another basis, in any of the words filers use: "operating income,
    excluding restructuring charges, was $1.2 billion" names non-GAAP
    operating income. "Adjusted" and "non-GAAP" are left to the KPI's own
    pattern: an adjective is about the line it stands before, and near
    another line it is mostly not about that one ("Adjusted net income of
    $243 million, with $0.18 EPS").

    ``before`` is the sentence a "This represents ..." sentence refers back
    to (:func:`referred_to`): a KPI it does not name alone is named by the
    two read as one clause.
    """
    if spec.matches(sentence):
        return True
    if spec.kpi == "non_gaap_revenue":
        # Revenue is mostly the same on both bases: a plain "Revenue was"
        # under a non-GAAP heading or beside a basis clause is revenue, and
        # non-GAAP revenue is named as such.
        return False
    if (
        section == "non-gaap"
        and is_non_gaap(spec)
        and spec.matches(f"non-GAAP {sentence}")
    ):
        return True
    if (
        currency == "organic"
        and spec.kpi.startswith("organic_")
        and spec.matches(f"constant currency {sentence}")
    ):
        # After "all growth rates are on a constant currency basis, unless
        # otherwise noted", "Revenue was $3.2 billion, down 15%" names the
        # constant-currency rate.
        return True
    if bool(spec.twin) and _on_another_basis(spec, sentence):
        return True
    if before and not names_kpi(spec, before, section, currency):
        # "This represents 15%-16% growth, or 16%-17% on a F/X neutral
        # basis" names revenue growth through the sentence before it, which
        # does not name the KPI alone: read the two as one clause.
        joined = f"{before.rstrip().rstrip('.')}, {sentence}"
        return names_kpi(spec, joined, section, currency)
    return False


#: A month name just before a number: the number is a date's day or year
#: ("January 25, 2009"), not the KPI's figure.
_MONTH_BEFORE = re.compile(
    r"\b(?:jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*\.?\s*"
    r"(?:\d{1,2},?\s*)?$",
    re.I,
)


#: A short heading that announces guidance: "Outlook", "Financial Outlook:",
#: "Updated 2012 Financial Guidance". A release's title ("Management Raises
#: Full-Year 2022 Guidance") is longer, and "CFO Outlook Commentary" looks
#: back as well as ahead.
_OUTLOOK_HEADING = re.compile(
    r"^\W*(?:[\w'’&-]+\s+){0,3}(?:outlook|guidance|forecast)\W*$", re.I
)
#: How far back a list's lead-in may sit before one of its bullets.
LEAD_IN_REACH = 600


def lead_in(text: str, at: int) -> str:
    """The sentence ending in a colon that introduces the list ``at`` is in.

    "For Q2 2023, we anticipate: •Gross Bookings of $33.0 billion to $34.0
    billion •Adjusted EBITDA of ...": each bullet is guidance because its
    lead-in looks ahead. A sentence ended between the colon and ``at`` by
    anything but the next bullet means the list was over.
    """
    window = text[max(0, at - LEAD_IN_REACH) : at]
    colon = window.rfind(":")
    if colon < 0 or re.search(rf"[.!?]\s+(?![{_BULLETS}])\S", window[colon + 1 :]):
        return ""
    stop = max((m.end() for m in re.finditer(r"[.!?]\s", window[:colon])), default=0)
    return window[stop : colon + 1]


#: Words of a heading or lead-in over a list of guidance.
_OUTLOOK_WORDS = re.compile(
    r"\b(?:outlook|guidance|forecast|expectations?|expects?|anticipates?)\b", re.I
)
#: A label line and the bullet under it: "Annual adjusted free cash flow:
#: • About $7 billion". Its marks are those such lists print, a subset of
#: :data:`_BULLETS` with the dash.
_LABELLED = re.compile(r"^[^\n:•]{3,80}:\s*\n\s*[•●▪■◦-]")
#: How far above a guidance line its heading may sit, in characters and lines.
OUTLOOK_REACH = 2500
OUTLOOK_LINES = 40
#: A guidance line: "Operating Income $95m to $120m", "Adjusted EPS $0.72 to
#: $0.74", "Annual free cash flow: Above $4 billion."
OUTLOOK_LINE_CHARS = 140


#: A line that is a table cell and nothing else: "3,701", "$", "(12.1)%".
#: A range ("5% - 7%") is a guidance column's, not a cell of results.
_BARE_CELL = re.compile(r"[\s$€£¥(-]*\d[\d,.]*[\s%)]*|[$€£¥%]")
#: A footnote mark after a label: "Free Cash Flow (1)".
_FOOTNOTE = re.compile(r"\(\d\)|⁽\d⁾")
#: The longest label a split guidance line prints on its own line.
LABEL_CHARS = 60


def _with_split_lines(
    text: str, spans: Sequence[tuple[int, int]], kpis: Sequence[KpiSpec]
) -> list[tuple[int, int]]:
    """``spans``, with a label and the figures on the line after it joined.

    A guidance table flattened into text can set a label and its figures on
    two lines ("Share Repurchases" / "Approximately $1.0 billion (subject
    to available cash ...)"); neither line alone is a candidate. The pair
    is, cut before a parenthetical after the figures, and it still has to be
    an :func:`outlook_line` to be shown.
    """
    out = list(spans)
    for i, ((a, b), (c, d)) in enumerate(zip(spans, spans[1:])):
        label, value = text[a:b].strip(), text[c:d].strip()
        after = (
            text[spans[i + 2][0] : spans[i + 2][1]].strip()
            if i + 2 < len(spans)
            else ""
        )
        if (
            # A guidance figure is worded ("$1.9 to $2.1 billion",
            # "Approximately $1.0 billion"); a bare "$ 6,626" followed by
            # more bare cells is a results table flattened a cell a line.
            not re.search(r"[A-Za-z]{2,}", value)
            or _BARE_CELL.fullmatch(after)
            or not label
            or len(label) > LABEL_CHARS
            or _has_number(_FOOTNOTE.sub("", label))
            or not any(spec.pattern and spec.matches(label) for spec in kpis)
            or not _has_number(value)
            or any(spec.pattern and spec.matches(value) for spec in kpis)
        ):
            continue
        cut = text[c:d].find(" (")
        end = c + (cut if cut > 0 else len(text[c:d].rstrip()))
        if outlook_line(text, a, text[a:end].strip()):
            out.append((a, end))
    return sorted(set(out))


def outlook_line(text: str, at: int, body: str) -> bool:
    """A short line of a guidance list: one or two figures under an outlook
    heading or lead-in, with no paragraph between.

    Such a line has no verb, so it does not read as prose, yet it is the
    company's forecast: "Guidance ... Global Q3 2011: Net Income $39m to
    $58m". A reconciliation of the outlook prints its figures again and is
    not one.
    """
    if len(body) > OUTLOOK_LINE_CHARS:
        return False
    if is_prose(body) and not is_table_row(body) and not _LABELLED.match(body):
        # A sentence says for itself whether it looks ahead. A label and
        # its bullet ("Annual net revenue growth: • 7% to 8% range on a
        # constant dollar basis") is a line of a list, worded or not.
        return False
    marks = [m.span() for m in _FOOTNOTE.finditer(body)]
    figures = [
        (s, e, n)
        for s, e, n, scale in number_spans(body)
        if n
        and not (1990 <= n <= 2100 and n == int(n))
        and not any(a <= s < b for a, b in marks)
    ]
    if not 1 <= len(figures) <= 2:
        return False
    if not any(_is_figure(body, s, e, n) for s, e, n in figures):
        # "Adjusted Diluted EPS (1)", "Table 9 - Free Cash Flow": a footnote
        # or a table's number is no forecast.
        return False
    above = text[max(0, at - OUTLOOK_REACH) : at].split("\n")[-OUTLOOK_LINES:]
    lead_in = False
    for line in reversed(above):
        line = line.strip()
        if not line:
            continue
        if re.search(r"reconcil", line, re.I):
            return False
        if _OUTLOOK_WORDS.search(line) and (
            # A heading ("Q2 2012 Guidance", "Outlook ($ in millions)") or a
            # lead-in ("For Q4 2021, we anticipate:"), not a highlight that
            # forecasts something itself above a table.
            line.endswith(":")
            or (
                len(line) <= 90
                and not re.search(r"[.!?][\"”’']?$", line)
                and line[0] not in _BULLETS
                and not any(
                    _is_figure(line, s_, e_, n)
                    for s_, e_, n, _ in number_spans(line)
                    if n and not (1990 <= n <= 2100 and n == int(n))
                )
            )
        ):
            return True
        if len(line) > OUTLOOK_LINE_CHARS and is_prose(line):
            # A paragraph ends the list, unless it is the lead-in, broken
            # over two lines: "Visa Inc. updates its financial outlook for
            # the following metrics ..." / "... fiscal fourth quarter 2016:".
            return (
                lead_in
                and bool(_OUTLOOK_WORDS.search(line))
                and not re.search(r"[.!?][\"”’')]?$", line)
            )
        lead_in = line.endswith(":") and line[0] not in _BULLETS
        if _BARE_CELL.fullmatch(line):
            # "3,701", "$", "12.1": a table flattened a cell to a line; the
            # line below is a row of it, not a guidance list's.
            return False
        if (
            sum(
                1
                for s_, e_, n, _ in number_spans(line)
                if n and _is_figure(line, s_, e_, n)
            )
            > 4
        ):
            # A row of results: the list is above another table.
            return False
    return False


def is_listed(text: str, quote: str) -> bool:
    """``quote`` is printed in ``text`` as a line of a guidance list
    (:func:`outlook_line`), the way :func:`snippets` offered it."""
    words = translated(quote).split()
    if not words:
        return False
    plain = translated(text)
    pattern = re.compile(r"\s+".join(map(re.escape, words)), re.I)
    return any(
        outlook_line(text, match.start(), text[match.start() : match.end()])
        for match in pattern.finditer(plain)
    )


#: A figure's marks: a currency, a percent, a scale.
_FIGURE_MARK = re.compile(
    r"[$€£¥%]|\b(?:bps|basis points|percent|[mbk]n?|million|billion|thousand)\b", re.I
)


def _is_figure(body: str, start: int, end: int, number: Decimal) -> bool:
    """A number printed as an amount, not a footnote or a table's number."""
    near = body[max(0, start - 2) : end + 12]
    return bool(_FIGURE_MARK.search(near)) or "." in body[start:end] or number >= 100


def names_segment(text: str, segments: Sequence["Segment"]) -> bool:
    """The text names one of the company's listed segments, as a whole word
    ("Sam’s Club" and "Sam's Club" alike)."""
    plain = text.replace("’", "'")
    return any(
        re.search(rf"(?<!\w){re.escape(member.replace('’', "'"))}(?!\w)", plain, re.I)
        for _, member in segments
        if member
    )


#: Words that say a figure is the whole company's, not a segment's.
COMPANY_WIDE = re.compile(
    r"\b(?:global(?:ly)?|total|consolidated|company|enterprise|overall)\b", re.I
)


def segment_heading(text: str, sentence: str, segments: Sequence["Segment"]) -> str:
    """The heading over the run of bullets a sentence is one of, where it
    names one of the company's segments, or "".

    A PDF's text has no line for a heading to sit on: "... 5.7% Walmart
    International • Growth in net sales (cc) ... • eCommerce sales up 19%".
    The checks find the heading over such a run
    (:func:`~filings.kpis.clauses.setting`), and the model is shown the one
    that names a segment, so it files the bullet's plain figures under it.
    Any other heading it finds is left out of the prompt, which then reads as
    before for every sentence that sits under no segment.
    """
    if not segments:
        return ""
    # clauses imports this module; by the time a document is read both are
    # loaded.
    from . import clauses

    # A slide read as HTML is one line, its title before its bullets: "Sam's
    # Club - quarterly financial highlights Sales • ... • eCommerce sales
    # increased approximately 28%" (Walmart's decks to FY2021), where the
    # heading the checks find is the last words before a bullet ("Sales").
    pos = text.find(sentence)
    for heading in (
        clauses.setting(text, sentence).heading,
        clauses.line_title(text, pos) if pos >= 0 else "",
        clauses.closing_title(text, pos) if pos >= 0 else "",
    ):
        # The heading is the segment's own: "Sam’s Club U.S.", not "Bodega
        # and Sam’s Club", Walmex's formats in Mexico under Walmart
        # International.
        plain = heading.replace("’", "'").casefold()
        for _, member in segments:
            own = re.match(
                rf"{re.escape(member.replace('’', "'").casefold())}(?!\w)", plain
            )
            # A slide of one market's figures under the segment ("Walmart
            # International - key market highlights Canada") is not the
            # segment's; a segment named for markets ("Market Intelligence")
            # still is.
            if member and own and not re.search(r"\bmarkets?\b", plain[own.end() :]):
                return heading
    return ""


def snippets(
    text: str,
    kpis: Sequence[KpiSpec],
    forward_only: frozenset[str] = frozenset(),
    segments: Sequence["Segment"] = (),
    open_years: frozenset[str] = frozenset(),
) -> list[Snippet]:
    """The sentences of ``text`` that could state a figure for one of the KPIs.

    A sentence qualifies when it names a KPI, prints a number and reads as
    prose (a table row flattened into text does not). A sentence longer than
    ``SNIPPET_CHARS`` is cut to windows around the KPI's words. A sentence
    printed twice is listed once.

    A KPI in ``forward_only`` is one whose result a table of the document
    already prints: only a sentence that looks ahead ("we expect", "our
    outlook") is a candidate for it, since prose can add its guidance and
    nothing else. A sentence that names one of the company's ``segments``,
    or sits under a heading that does, stays a candidate for such a KPI:
    the table prints the company's figure, and prose can add a segment's.
    A KPI in ``open_years`` is one whose fourth quarter a table prints and
    whose year none does: a sentence that names a year stays a candidate
    for it ("For the full year of 2013, EPS was NT$7.26").
    """
    out: list[Snippet] = []
    seen: set[str] = set()
    for start, end in _with_split_lines(text, sentences(text), kpis):
        pieces = [(start, end)]
        if end - start > SNIPPET_CHARS:
            # No sentence end in 500 characters: cut windows around the
            # KPIs' words, each at most the length of a long sentence.
            sentence = text[start:end]
            marks = sorted(
                span for spec in kpis if spec.pattern for span in spec.spans(sentence)
            )
            # The sentence's figures, leaving out a date's day or year.
            figures = [
                (s_, e)
                for s_, e, n, _ in number_spans(sentence)
                if n and not _MONTH_BEFORE.search(sentence[:s_])
            ]
            pieces = []
            for a, b in marks:
                lo = start + max(0, a - SNIPPET_CHARS // 2)
                hi = start + min(len(sentence), b + SNIPPET_CHARS // 2)
                # "Non-GAAP net income for the twelve months ..., which
                # excludes [400 characters of items], was $303.3 million":
                # the window reaches the KPI's first number after its name.
                after = [e for s_, e in figures if s_ >= b]
                if after and start + after[0] > hi and after[0] - a <= LONG_REACH:
                    hi = start + min(len(sentence), after[0] + 40)
                if (
                    pieces
                    and lo < pieces[-1][1]
                    and hi - pieces[-1][0] <= SNIPPET_CHARS
                ):
                    pieces[-1] = (pieces[-1][0], hi)
                elif not pieces or lo >= pieces[-1][1]:
                    pieces.append((lo, hi))
                else:
                    pieces.append((pieces[-1][1], hi))
        for a, b in pieces:
            body = text[a:b].strip()
            if body and not is_prose(body) and body[0] in _BULLETS:
                body = bullet_head(body) or body
            if body in seen or not _has_number(body):
                continue
            listed = outlook_line(text, a, body)
            if not listed and (
                not is_prose(body) or is_heading(body) or is_table_row(body)
            ):
                continue
            heading = heading_before(text, a) or segment_heading(text, body, segments)
            ahead = (
                listed
                or bool(_FORWARD.search(body))
                or (body[:1] in _BULLETS and bool(_FORWARD.search(lead_in(text, a))))
                or bool(_OUTLOOK_HEADING.match(heading))
                or (
                    bool(_CARRIES_ON.match(body))
                    and bool(_FORWARD.search(_previous_sentence(text, a)))
                )
            )
            section = section_basis(text, a)
            currency = preface_basis(text, a)
            before = referred_to(text, a)
            of_segment = bool(segments) and names_segment(f"{heading} {body}", segments)
            named = tuple(
                spec.kpi
                for spec in kpis
                if names_kpi(spec, body, section, currency, before)
                and (
                    ahead
                    or of_segment
                    or spec.kpi not in forward_only
                    or (spec.kpi in open_years and bool(_A_YEAR.search(body)))
                )
            )
            if not named:
                continue
            seen.add(body)
            context = " ".join(text[max(0, a - CONTEXT_CHARS) : a].split())
            out.append(Snippet(body, context, named, heading))
    return out


def schema(
    count: int, kpis: Sequence[str], segments: Sequence[Segment] = ()
) -> dict[str, Any]:
    """The answer's JSON schema for a request of ``count`` sentences.

    The order of the properties is the order the model writes them in: the
    sentence and the words that name its measure come before the KPI, so the
    KPI is chosen for evidence already written down. ``amount`` is one
    number or a low and a high, which leaves no room for a midpoint.
    """
    properties = {
        "n": {"type": "integer", "minimum": 1, "maximum": count},
        "measure": {"type": "string"},
        "kpi": {"type": "string", "enum": list(kpis)},
        "kind": {"type": "string", "enum": ["actual", "guidance"]},
        "year": {"type": "integer"},
        "period": {"type": "string", "enum": list(PERIODS)},
        "amount": {
            "type": "array",
            "items": {"type": "number"},
            "minItems": 1,
            "maxItems": 2,
        },
        "scale": {
            "type": "string",
            "enum": ["units", "thousands", "millions", "billions"],
        },
    }
    if segments:
        # Whose figure it is: "" for the company, else one of its segments.
        properties["segment"] = {
            "type": "string",
            "enum": ["", *dict.fromkeys(member for _, member in segments)],
        }
    return {
        "type": "object",
        "properties": {
            "facts": {
                "type": "array",
                # Two facts a sentence, and room for a sentence that states
                # a quarter and a year on two bases.
                "maxItems": max(4, 2 * count),
                "items": {
                    "type": "object",
                    "properties": properties,
                    "required": list(properties),
                },
            }
        },
        "required": ["facts"],
    }


@lru_cache(maxsize=4)
def examples(path: Path = EXAMPLES_CSV) -> str:
    """The worked examples of ``examples.csv`` as a block of the prompt.

    Each row is an invented sentence, the answer it should get and why, and
    names the mistake it is there to prevent. The companies and numbers are
    made up on purpose: an example lifted from a real document leaks its
    numbers into answers about that document, and teaches one company's
    phrasing. A row with ``use`` 0 is kept in the file and left out of the
    prompt, which is how an example is tried and scored.
    """
    if not path.exists():
        return ""
    with open(path, encoding="utf-8", newline="") as handle:
        rows = [r for r in csv.DictReader(handle) if r.get("use", "1").strip() != "0"]
    if not rows:
        return ""
    blocks = [
        f'Example, a report on {r["reports_on"]}:\n'
        f'[1] candidates: {r["candidates"]}\n'
        + (f'section: "{r["section"]}"\n' if r.get("section") else "")
        + f'sentence: "{r["sentence"]}"\n'
        f'Answer: {r["answer"]}\n'
        f'Why: {r["why"]}'
        for r in rows
    ]
    return (
        "\nExamples. They are from other companies and their KPIs are not "
        "yours; never reuse a number from them.\n\n" + "\n\n".join(blocks) + "\n"
    )


#: The one example the prompt carries when ``examples.csv`` is switched off:
#: what the answer looks like, and nothing about any mistake.
_FORMAT_ONLY = (
    "Answer with compact JSON on a single line, no spaces or line breaks between\n"
    'its parts, like this answer for a sentence [4] "We ended the year with 1.25\n'
    'million stores, and expect about 1.4 million by the end of 2027.":\n'
    '{"facts":[{"n":4,"measure":"stores","kpi":"store_count","kind":"actual",'
    '"year":2026,"period":"Q4","amount":[1.25],"scale":"millions"},{"n":4,'
    '"measure":"stores","kpi":"store_count","kind":"guidance","year":2027,'
    '"period":"Q4","amount":[1.4],"scale":"millions"}]}\n'
)


def _closing() -> str:
    """How the instructions end: the worked examples, or the format alone.

    ``KPI_LLM_EXAMPLES`` names another examples file, or ``none`` for no
    examples: the baseline a set of examples is scored against.
    """
    configured = os.getenv("KPI_LLM_EXAMPLES")
    if configured == "none":
        return _FORMAT_ONLY
    if configured and not Path(configured).exists():
        # A typo would otherwise score a run without examples as with them.
        raise FileNotFoundError(f"KPI_LLM_EXAMPLES names no file: {configured}")
    block = examples(Path(configured) if configured else EXAMPLES_CSV)
    if not block:
        return _FORMAT_ONLY
    return (
        "Answer with compact JSON on a single line, no spaces or line breaks "
        "between\nits parts, as the examples do.\n" + block
    )


def _segment_rules(company: str, segments: Sequence[Segment]) -> str:
    """The prompt's part about segments, for a company that has any."""
    if not segments:
        return ""
    names = ", ".join(dict.fromkeys(member for _, member in segments))
    return f"""
{company}'s segments and regions: {names}.
- segment: "" for {company}'s own figure. A figure of one of the segments or
  regions listed above, stated in the sentence or set by its section heading
  ("Harbor Stores comparable sales grew 4.1%" when Harbor Stores is listed,
  a plain figure under the heading "Overseas"), is reported with that
  segment, exactly as listed,
  for the KPI it measures. A part that is not listed (one product, one brand,
  one country inside a region) is still skipped for a KPI of the whole. A KPI
  that itself names a product or line (its own growth or revenue KPI) takes
  that product's figure with segment "", even under a segment's heading.
"""


def instructions(
    company: str, kpis: Sequence[KpiSpec], segments: Sequence[Segment] = ()
) -> str:
    """The part of the prompt that is the same for every request of a company."""
    catalog = "\n".join(
        f"- {k.kpi}: {k.label} ({k.unit}, {k.aggregation})"
        + (f". {k.description}" if k.description else "")
        for k in kpis
    )
    return f"""You read sentences from {company} documents and report the figures they state for {company}'s KPIs.

KPIs:
{catalog}

Each sentence below is numbered and lists its candidate KPIs, the only KPIs
it may be reported for. Most sentences state no figure for their candidates:
skip those. For each figure a sentence does state, answer:
- n: the sentence's number.
- measure: the words in the sentence that name what the number measures
  ("paid subscriptions", "aggregate paid clicks", "free cash flow").
- kpi: the candidate that is exactly that measure. Skip the figure when the
  measure is something else: a part of the KPI (one product's subscribers
  are not the company's subscriptions, advertising revenue is not revenue),
  a growth rate of it, another margin or profit line, an audience where the
  KPI is a membership count. When unsure, skip it.
- kind: "actual" for a result of a period that has ended; "guidance" for a
  forecast, outlook, target or expected range for a period still to end.
- year and period: the fiscal year, and "Q1" to "Q4" for a quarter, "H1" or
  "H2" for a figure covering half a year ("in the first half of 2026,
  members watched 97 billion hours"), "FY" for a full fiscal year. A figure
  given as current ("now", "today", "as of quarter end") belongs to the
  quarter the document reports on. A figure given for comparison belongs to
  its own period: in "270 million, up from 250 million a year ago" the 250
  million is the year-ago quarter's.
- amount: [number] for a single figure, [low, high] for a range, as printed:
  "$73-76 billion" is [73, 76] with scale billions. Do not multiply and
  never compute. A percentage is the number in percent ([12.5] for 12.5%),
  scale units.
- scale: how the number is printed.

Rules:
- A sentence may state several figures (a quarter's and the full year's):
  answer each. The text under "before" is context only, never a source.
- "section" is the heading the sentence sits under, and it qualifies the
  sentence's plain figures. Under "Non-GAAP Results" a plain "Net income was
  $347 million" is non-GAAP net income; under "GAAP Results" it is GAAP.
  Under a segment, region or product heading ("International Streaming",
  "Mobility") a plain figure is that part's, not the company's.
- A KPI measured in percent whose name says growth has one figure in a
  sentence: the change from the same period a year earlier. The change from
  the previous quarter, which such a sentence usually states next, is not a
  second figure and belongs to no period: leave it out. In "increased 26%
  over the fourth quarter of 2012 and 9% over the third quarter of 2013",
  said of the fourth quarter of 2013, the only figure is 26 for that
  quarter; a decrease is negative. For every other KPI do not report growth
  rates at all.
- A number given as what a figure "would have been", or as a prior forecast
  that was replaced, is not the figure.
- If no sentence qualifies return an empty list.
{_segment_rules(company, segments)}
{_closing()}"""


def _amount(value: Decimal, unit: str) -> str:
    """A figure as a release would print it: "$3.21 billion", "93.0 million"."""
    if unit == "percent":
        return f"{value:.1f}%"
    if unit == "usd_per_share":
        return f"${value:.2f}"
    for size, word in ((Decimal(1e9), "billion"), (Decimal(1e6), "million")):
        if abs(value) >= size:
            text = f"{value / size:,.2f} {word}"
            break
    else:
        text = f"{value:,.0f}"
    return f"${text}" if unit == "usd" else text


def prior_figures(
    kpis: Sequence[KpiSpec], known: dict[str, Decimal], period: str
) -> str:
    """The prompt's line of the company's confirmed figures for last quarter.

    They are the strongest hint of what the document's own figures look
    like: which KPIs the company states, and their size, so a segment's
    $1.1 billion is not taken for revenue that ran at $3.2 billion. They are
    another period's, and the prompt says so.
    """
    units = {k.kpi: k.unit for k in kpis}
    shown = [
        f"{kpi} {_amount(value, units[kpi])}"
        for kpi, value in sorted(known.items())
        if kpi in units and value is not None
    ]
    if not shown:
        return ""
    return (
        f"For scale only: {period}, the quarter before, closed at "
        + "; ".join(shown)
        + ". These are that quarter's figures, never this document's: report "
        "only what a sentence states.\n"
    )


def prompt(
    company: str,
    kpis: Sequence[KpiSpec],
    document_period: str,
    published: str,
    batch: Sequence[Snippet],
    prior: str = "",
    segments: Sequence[Segment] = (),
) -> str:
    """The request for one batch of a document's sentences.

    Everything before the document's own lines is the company's
    instructions, word for word the same in every request. ``prior`` is the
    line :func:`prior_figures` writes, or empty.
    """
    lines = []
    for number, snippet in enumerate(batch, start=1):
        section = f'section: "{snippet.section}"\n' if snippet.section else ""
        lines.append(
            f"[{number}] candidates: {', '.join(snippet.kpis)}\n"
            + section
            + f'before: "...{snippet.context}"\n'
            f'sentence: "{snippet.text}"'
        )
    return (
        instructions(company, kpis, segments)
        + f"\nThis document was published on {published} and reports on "
        f"{document_period}. Fiscal periods are {company}'s own.\n"
        + prior
        + "\nSentences:\n"
        + "\n\n".join(lines)
        + "\n"
    )


def _decimal(value: Any) -> Optional[Decimal]:
    """A finite number, or None: ``json`` reads NaN and Infinity, and a
    Decimal NaN raises when it is compared."""
    if value is None:
        return None
    try:
        number = Decimal(str(value))
    except InvalidOperation:
        return None
    return number if number.is_finite() else None


def _prints(text: str, amounts: Sequence[Any], scale: str) -> bool:
    return all(
        number_in_quote(a, scale, text) or number_in_quote(a, scale, text, True)
        for a in amounts
    )


def _sentence_printing(
    batch: Sequence[Snippet], number: int, kpi: str, amounts: Sequence[Any], scale: str
) -> int:
    """The sentence the fact's numbers are printed in.

    A model sometimes gives the number of the sentence next to the one it
    read: $12.1 billion of revenue cited to the net income bullet beside it.
    When the cited sentence does not print the amounts and exactly one other
    sentence of the batch shown for that KPI does, the fact is that
    sentence's; otherwise the citation stands and grounding judges it.
    """
    if _prints(batch[number - 1].text, amounts, scale):
        return number
    others = [
        i
        for i, snippet in enumerate(batch, 1)
        if i != number and kpi in snippet.kpis and _prints(snippet.text, amounts, scale)
    ]
    return others[0] if len(others) == 1 else number


class _Cut(TypedDict, total=False):
    axis: str
    member: str


def _cut(segment: Any, axis_of: dict[str, str]) -> _Cut:
    """The proposal's axis and member for the model's ``segment`` answer: a
    listed segment, or the company for "" and anything not listed."""
    member = str(segment or "").strip()
    if member not in axis_of:
        return {}
    return {"axis": axis_of[member], "member": member}


def parse_answer(
    answer: object,
    batch: Sequence[Snippet],
    kpis: set[str],
    unusable: Optional[list[str]] = None,
    segments: Sequence[Segment] = (),
) -> list[Proposal]:
    """The answer's facts as proposals, each quoting its sentence.

    A fact that cannot be used (a sentence number out of range, an unknown
    KPI or period, no number) is left out and its reason appended to
    ``unusable``, so a run can say how many there were.
    """
    proposals: list[Proposal] = []
    skipped = unusable if unusable is not None else []
    axis_of = {member: axis for axis, member in reversed(segments)}
    if not isinstance(answer, dict):
        skipped.append(f"answer is not an object: {type(answer).__name__}")
        return proposals
    for f in answer.get("facts") or []:
        try:
            number = int(f["n"])
            if not 1 <= number <= len(batch):
                skipped.append(f"no sentence {number}")
                continue
            if f["kpi"] not in kpis or f["kind"] not in ("actual", "guidance"):
                skipped.append(f"unknown kpi or kind: {f.get('kpi')}")
                continue
            period = str(f.get("period") or "")
            if period not in PERIODS:
                skipped.append(f"unknown period: {period}")
                continue
            amounts = [_decimal(a) for a in (f.get("amount") or [])]
            if not amounts or any(a is None for a in amounts) or len(amounts) > 2:
                skipped.append("no number")
                continue
            value, low, high = amounts[0], None, None
            if len(amounts) == 2 and amounts[0] != amounts[1]:
                value, low, high = None, min(amounts), max(amounts)  # type: ignore
            scale = str(f.get("scale") or "units")
            number = _sentence_printing(batch, number, f["kpi"], amounts, scale)
            proposals.append(
                Proposal(
                    kpi=f["kpi"],
                    kind=f["kind"],
                    fiscal_year=int(f["year"]),
                    fiscal_quarter=int(period[1]) if period.startswith("Q") else None,
                    fiscal_half=int(period[1]) if period.startswith("H") else None,
                    value=value,
                    low=low,
                    high=high,
                    scale=scale,
                    quote=batch[number - 1].text,
                    measure=str(f.get("measure") or "").strip(),
                    **_cut(f.get("segment"), axis_of),
                )
            )
        except (KeyError, TypeError, ValueError) as e:
            skipped.append(f"malformed fact: {e}")
            continue
    return proposals


#: A callable that takes a prompt and a JSON schema and returns the parsed JSON.
Ask = Callable[[str, dict[str, Any]], dict[str, Any]]


class ServerAsk:
    """An :data:`Ask` over a server, which can be primed with a shared opening.

    A hybrid model (recurrent layers beside attention, as Qwen3.5 and later)
    resumes a prompt only from a saved state, and llama-server saves one per
    request, a batch (512 tokens) before its end. An extraction prompt's own
    part is longer than that, so no request resumes from the one before it.
    :meth:`warm` sends the opening alone, which leaves a saved state inside
    it, and each later prompt with that opening computes only the rest: on
    Qwen3.8-27B 1,492 of 4,566 tokens instead of all of them. The prompts and
    so the answers are the same either way. A state belongs to one server
    slot and can be evicted; a prompt with the opening that resumed from
    nothing marks it cold, and the next :meth:`warm` sends it again.

    Requests may come from several threads (``KPI_LLM_PARALLEL``): one
    primes while the others wait for it, and then resume from its state.

    A server that does not say how many tokens it resumed from (a hosted
    model, which caches prefixes by itself) is never primed again after its
    first answer: priming would only pay for the opening twice.
    """

    def __init__(
        self,
        ask: Callable[[str, dict[str, Any]], tuple[dict[str, Any], Optional[int]]],
        prime: Callable[[str], None],
        usage: Optional[Counter] = None,
    ) -> None:
        self._ask = ask
        self._prime = prime
        self._lock = threading.Lock()
        self.warmed: Optional[str] = None
        #: Openings sent alone, for a run to report.
        self.warmups = 0
        self.priming = True
        #: Tokens the server billed, summed over requests (see :func:`_usage`).
        self.usage: Counter = usage if usage is not None else Counter()

    def warm(self, opening: str) -> None:
        with self._lock:
            if self.priming and opening and opening != self.warmed:
                self._prime(opening)
                self.warmed = opening
                self.warmups += 1

    def __call__(self, text: str, json_schema: dict[str, Any]) -> dict[str, Any]:
        answer, reused = self._ask(text, json_schema)
        if reused is None:
            self.priming = False
            return answer
        warmed = self.warmed
        if warmed and text.startswith(warmed) and reused == 0:
            self.warmed = None
        return answer


def _extra_body(name: str = "KPI_LLM_EXTRA_BODY") -> Optional[dict[str, Any]]:
    """The JSON object a setting (``KPI_LLM_EXTRA_BODY`` by default) merges
    into every request."""
    raw = os.getenv(name)
    if not raw:
        return None
    try:
        body = json.loads(raw)
    except ValueError as e:
        raise ValueError(f"{name} is not JSON: {e}") from e
    if body is not None and not isinstance(body, dict):
        raise ValueError(f"{name} is not a JSON object: {raw}")
    if body and _reasons(body) and not reasoning_allowed():
        raise ValueError(
            f"{name} turns reasoning on: {raw}. Extraction and the verifier "
            "run without it (it lost on dev on 2026-12-04 and its tokens are "
            "most of a run's cost); set KPI_LLM_REASONING=1 for an experiment"
        )
    return body


def reasoning_allowed() -> bool:
    """``KPI_LLM_REASONING=1`` lets a request reason, for an experiment
    scored on the golden set. Off, a setting that turns reasoning on is
    refused and an answer that reasoned stops the run."""
    return os.getenv("KPI_LLM_REASONING", "") == "1"


def _reasons(body: dict[str, Any]) -> bool:
    """The request settings turn the model's reasoning on: OpenRouter's
    ``reasoning`` with an effort other than "none", ``enabled`` or a token
    budget, or a chat template's ``enable_thinking`` (Qwen on llama-server)."""
    reasoning = body.get("reasoning")
    if isinstance(reasoning, dict):
        effort = reasoning.get("effort")
        if effort not in (None, "none") or reasoning.get("enabled") is True:
            return True
        if (reasoning.get("max_tokens") or 0) > 0:
            return True
    template = body.get("chat_template_kwargs")
    return isinstance(template, dict) and template.get("enable_thinking") is True


def _answer(response: Any, max_tokens: int) -> tuple[dict[str, Any], Optional[int]]:
    """A completion's JSON object, and how many prompt tokens the server
    resumed from, or None when it does not say.

    An answer with no JSON object (none at all, cut off, a list) is a
    :class:`ModelError`, so it is never cached as an answer with no facts.
    """
    extra = getattr(response, "model_extra", None) or {}
    choices = getattr(response, "choices", None)
    if not choices:
        raise ModelError(f"no answer: {extra.get('error') or 'no choices'}")
    choice = choices[0]
    if choice.finish_reason == "length":
        # A model can repeat one fact until it runs out of room; half an
        # answer is not an answer.
        raise ModelError(f"answer cut off at {max_tokens} tokens")
    content = choice.message.content if choice.message else None
    if not content or not content.strip():
        raise ModelError(f"empty answer (finish reason {choice.finish_reason})")
    try:
        parsed = json.loads(content)
    except ValueError as e:
        raise ModelError(f"answer is not JSON: {e}") from e
    if not isinstance(parsed, dict):
        raise ModelError(f"answer is not a JSON object: {content[:80]}")
    # llama-server says how many prompt tokens it resumed from.
    timings = extra.get("timings")
    reused = timings.get("cache_n") if isinstance(timings, dict) else None
    return parsed, None if reused is None else int(reused)


def _usage(response: Any) -> Counter:
    """The tokens a response was billed for: ``prompt`` (``cached`` of them
    read from the provider's prefix cache), ``completion`` (``reasoning`` of
    them thought), and ``cost`` in micro-dollars when the server says it, as
    OpenRouter does."""
    usage = getattr(response, "usage", None)
    out: Counter = Counter()
    if usage is None:
        return out
    out["requests"] = 1
    out["prompt"] = getattr(usage, "prompt_tokens", 0) or 0
    out["completion"] = getattr(usage, "completion_tokens", 0) or 0
    details = getattr(usage, "prompt_tokens_details", None)
    out["cached"] = getattr(details, "cached_tokens", 0) or 0
    details = getattr(usage, "completion_tokens_details", None)
    out["reasoning"] = getattr(details, "reasoning_tokens", 0) or 0
    cost = (getattr(usage, "model_extra", None) or {}).get("cost")
    if isinstance(cost, (int, float)):
        out["cost"] = round(cost * 1_000_000)
    return out


def openai_ask(
    base_url: Optional[str] = None,
    model: Optional[str] = None,
    http_client: Any = None,
    extra_body_from: str = "KPI_LLM_EXTRA_BODY",
) -> ServerAsk:
    """An :data:`Ask` over an OpenAI-compatible server with JSON-schema output.

    ``http_client`` is an ``httpx.Client`` to send requests through, for a
    test; by default the ``openai`` client makes its own. ``extra_body_from``
    names the setting whose JSON is merged into every request.
    """
    from openai import AuthenticationError, NotFoundError, OpenAI, PermissionDeniedError

    url = base_url or os.getenv("KPI_LLM_BASE_URL") or "http://localhost:8080/v1"
    if not url.startswith(("http://", "https://")):
        raise ValueError(f"KPI_LLM_BASE_URL is not an http(s) URL: {url}")
    name = model or os.getenv("KPI_LLM_MODEL")
    if not name:
        # The name keys the answer cache: two models under one name would
        # share answers.
        raise ValueError("Set KPI_LLM_MODEL (or --model) to the model's name")
    extra_body = _extra_body(extra_body_from)
    max_tokens = _setting("KPI_LLM_MAX_TOKENS", DEFAULT_MAX_TOKENS, int)
    client = OpenAI(
        base_url=url,
        api_key=os.getenv("KPI_LLM_API_KEY") or "none",
        # The client retries what failed on the way (a dropped connection, a
        # timeout, 408, 409, 429, 5xx) with backoff and the server's
        # Retry-After; a request the server refused (a local server's
        # context exceeded, a 400) would fail again and is not retried.
        max_retries=_setting("KPI_LLM_RETRIES", DEFAULT_RETRIES, int),
        # A request lost while the machine slept never answers.
        timeout=_setting("KPI_LLM_TIMEOUT", DEFAULT_TIMEOUT, float),
        http_client=http_client,
    )

    usage: Counter = Counter()
    lock = threading.Lock()

    def create(text: str, json_schema: dict[str, Any]) -> Any:
        return client.chat.completions.create(
            model=name,
            temperature=0,
            messages=[{"role": "user", "content": text}],
            response_format={
                "type": "json_schema",
                # Strict, so a hosted provider holds the answer to the schema
                # as llama-server's grammar does.
                "json_schema": {
                    "name": "kpi_facts",
                    "strict": True,
                    "schema": json_schema,
                },
            },
            max_tokens=max_tokens,
            extra_body=extra_body,
        )

    def ask(
        text: str, json_schema: dict[str, Any]
    ) -> tuple[dict[str, Any], Optional[int]]:
        try:
            response = create(text, json_schema)
        except (AuthenticationError, PermissionDeniedError, NotFoundError) as e:
            raise ConfigError(f"{url} with model {name}: {e}") from e
        billed = _usage(response)
        with lock:
            usage.update(billed)
        if billed["reasoning"] and not reasoning_allowed():
            # A provider that reasons by default when the settings do not say.
            raise ConfigError(
                f"{url} with model {name} reasoned ({billed['reasoning']} tokens) "
                f"though reasoning is off: say so in {extra_body_from}, e.g. "
                '{"reasoning": {"effort": "none"}}, or set KPI_LLM_REASONING=1'
            )
        return _answer(response, max_tokens)

    def prime(opening: str) -> None:
        try:
            response = client.chat.completions.create(
                model=name,
                temperature=0,
                messages=[{"role": "user", "content": opening}],
                max_tokens=1,
                extra_body=extra_body,
            )
            with lock:
                usage.update(_usage(response))
        except Exception as e:  # noqa: BLE001
            # Priming only saves time; the requests after it work without.
            logger.info("Priming the server failed: %s", e)

    return ServerAsk(ask, prime, usage)


def usage_line(ask: Any) -> str:
    """What the requests a run sent were billed for, or "" when nothing was
    counted: "412 requests, 1.4M prompt tokens (82% from the provider's
    cache), 61k written (0 reasoning), $0.21"."""
    usage = getattr(getattr(ask, "ask", ask), "usage", None)
    if not usage or not usage.get("requests"):
        return ""
    prompt = usage["prompt"]
    share = (
        f" ({usage['cached'] / prompt:.0%} from the provider's cache)" if prompt else ""
    )
    line = (
        f"{usage['requests']} requests, {_count(prompt)} prompt tokens{share}, "
        f"{_count(usage['completion'])} written ({_count(usage['reasoning'])} reasoning)"
    )
    if usage.get("cost"):
        line += f", ${usage['cost'] / 1_000_000:.2f}"
    return line


def usage_lines(ask: Any, verify_ask: Any) -> list[str]:
    """The usage lines a run prints: the extractor's, then the verifier's
    when it has a model or settings of its own."""
    lines = [usage_line(ask)]
    if verify_ask is not ask and usage_line(verify_ask):
        lines.append(f"verifier ({verify_ask.model}): {usage_line(verify_ask)}")
    return [line for line in lines if line]


def _count(n: int) -> str:
    if n >= 1_000_000:
        return f"{n / 1_000_000:.1f}M"
    return f"{n / 1000:.0f}k" if n >= 1000 else str(n)


class CachedAsk:
    """An :data:`Ask` whose answers are kept on disk per prompt and model.

    An answer is written whole or not at all, so a run stopped mid-write or
    another process reading at the same time never sees half of one; a
    cached answer that cannot be read is asked again and replaced.
    """

    def __init__(
        self,
        ask: Ask,
        model: str,
        root: Optional[Path] = None,
        extra_body: Optional[str] = None,
    ) -> None:
        self.ask = ask
        self.model = model
        #: The request settings that key the answers with the model: by
        #: default ``KPI_LLM_EXTRA_BODY`` as it is when a prompt is asked.
        self.extra_body = extra_body
        configured = os.getenv("KPI_LLM_CACHE")
        self.root = root or (Path(configured) if configured else DEFAULT_CACHE)
        #: Answers read from disk, answers asked for, and the seconds those
        #: took (summed over requests, so parallel ones count each).
        self.hits = 0
        self.misses = 0
        self.seconds = 0.0
        #: The openings prompts share, one a company; documents of several
        #: companies are asked about at once (``kpi-eval --jobs``).
        self.openings: set[str] = set()
        self._lock = threading.Lock()

    def warm(self, opening: str) -> None:
        """An opening the next prompts share; the server is primed with it
        only when one of them is not answered from the cache."""
        with self._lock:
            self.openings.add(opening)

    def path(self, text: str, json_schema: dict[str, Any]) -> Path:
        """Where the answer to a prompt is kept."""
        key = hashlib.sha256(
            f"{PROMPT_VERSION}|{self.model}|{self._settings()}|"
            f"{json.dumps(json_schema, sort_keys=True)}|"
            f"{text}".encode()
        ).hexdigest()
        return self.root / key[:2] / f"{key}.json"

    def _settings(self) -> str:
        if self.extra_body is not None:
            return self.extra_body
        return os.getenv("KPI_LLM_EXTRA_BODY") or ""

    def __call__(self, text: str, json_schema: dict[str, Any]) -> dict[str, Any]:
        path = self.path(text, json_schema)
        cached = _read_answer(path)
        if cached is not None:
            with self._lock:
                self.hits += 1
            return cached
        started = time.monotonic()
        warm = getattr(self.ask, "warm", None)
        with self._lock:
            openings = tuple(self.openings)
        opening = next((o for o in openings if text.startswith(o)), "")
        if warm and opening:
            warm(opening)
        answer = self.ask(text, json_schema)
        with self._lock:
            self.seconds += time.monotonic() - started
            self.misses += 1
        _write_answer(path, answer)
        return answer


def verifier_ask(ask: CachedAsk, base_url: Optional[str] = None) -> CachedAsk:
    """The :data:`Ask` the verifier puts its question to.

    The extractor's own, unless ``KPI_LLM_VERIFY_MODEL`` or
    ``KPI_LLM_VERIFY_EXTRA_BODY`` gives the verifier a model or request
    settings of its own (a larger model; reasoning only as an experiment,
    :func:`reasoning_allowed`). Its answers
    are then keyed by those, and the extractor's stay cached as they were.
    """
    model = os.getenv("KPI_LLM_VERIFY_MODEL") or ""
    raw = os.getenv("KPI_LLM_VERIFY_EXTRA_BODY")
    if not model and raw is None:
        return ask
    name = model or ask.model
    body_from = "KPI_LLM_VERIFY_EXTRA_BODY" if raw is not None else "KPI_LLM_EXTRA_BODY"
    return CachedAsk(
        openai_ask(base_url, name, extra_body_from=body_from),
        name,
        ask.root,
        extra_body=os.getenv(body_from) or "",
    )


def _read_answer(path: Path) -> Optional[dict[str, Any]]:
    """The answer cached at ``path``, or None when there is none to use."""
    try:
        answer = json.loads(path.read_text())
    except FileNotFoundError:
        return None
    except (OSError, ValueError) as e:
        logger.warning("Asking again: cached answer %s unreadable: %s", path, e)
        return None
    if not isinstance(answer, dict):
        logger.warning("Asking again: cached answer %s is not an object", path)
        return None
    return answer


def _write_answer(path: Path, answer: dict[str, Any]) -> None:
    """Write ``answer`` to ``path`` whole, through a file renamed over it."""
    path.parent.mkdir(parents=True, exist_ok=True)
    handle, temporary = tempfile.mkstemp(dir=path.parent, suffix=".tmp")
    try:
        with os.fdopen(handle, "w") as out:
            out.write(json.dumps(answer))
        os.replace(temporary, path)
    except BaseException:
        Path(temporary).unlink(missing_ok=True)
        raise


#: A request that failed; ``None`` is an answer a server may give.
_FAILED = object()
#: A request whose answer ran past the tokens an answer may write.
_CUT_OFF = object()


def propose(
    ask: Ask,
    company: str,
    kpis: Sequence[KpiSpec],
    document_period: str,
    published: str,
    text: str,
    stats: Optional[dict[str, int]] = None,
    forward_only: frozenset[str] = frozenset(),
    prior: str = "",
    segments: Sequence[Segment] = (),
    open_years: frozenset[str] = frozenset(),
) -> Iterable[Proposal]:
    """Every proposal the model makes over a document's candidate sentences.

    ``stats`` counts ``sentences`` found, ``requests`` made, ``unusable``
    facts and ``failed`` requests. A document with no candidate sentence
    costs nothing.
    """
    counts = stats if stats is not None else {}
    for key in ("sentences", "requests", "unusable", "failed"):
        counts.setdefault(key, 0)
    found = snippets(text, kpis, forward_only, segments, open_years)
    counts["sentences"] += len(found)
    names = {k.kpi for k in kpis}
    size = batch_size()

    def request(batch: Sequence[Snippet]) -> tuple[Sequence[Snippet], str, dict]:
        kpis_shown = sorted({k for s in batch for k in s.kpis})
        return (
            batch,
            prompt(company, kpis, document_period, published, batch, prior, segments),
            schema(len(batch), kpis_shown, segments),
        )

    asked = [request(found[i : i + size]) for i in range(0, len(found), size)]
    counts["requests"] += len(asked)
    warm = getattr(ask, "warm", None)
    if warm and asked:
        warm(instructions(company, kpis, segments))
    workers = parallel()

    def answer_of(item: tuple[Sequence[Snippet], str, dict]) -> Any:
        """The answer, or :data:`_FAILED`; a rejected key stops the run."""
        try:
            return ask(item[1], item[2])
        except ConfigError:
            raise
        except Exception as e:  # noqa: BLE001
            # Name the sentences, so a request that fails on every retry
            # can be found in its document.
            logger.info(
                "Request failed: %s (%d sentences from %r)",
                e,
                len(item[0]),
                item[0][0].text[:80] if item[0] else "",
            )
            cut = isinstance(e, ModelError) and str(e).startswith("answer cut off")
            return _CUT_OFF if cut else _FAILED

    with ThreadPoolExecutor(max_workers=workers) as pool:
        # The answers come back in sentence order whatever order they
        # finish in.
        answers = list(pool.map(answer_of, asked))
        # A request that fails again costs its sentences, not the document;
        # failures are not cached, so a re-run tries again.
        answers = [
            answer_of(item) if answer in (_FAILED, _CUT_OFF) else answer
            for item, answer in zip(asked, answers)
        ]
        # No fact in a batch this long is more often a model that stopped
        # reading than sentences that hold none: on the test set such
        # batches held four in ten of the facts the model passed over. Each
        # half is asked again; an answer is cached, so the same request
        # would only return the same nothing.
        halves = {
            i: [
                request(batch[: (len(batch) + 1) // 2]),
                request(batch[(len(batch) + 1) // 2 :]),
            ]
            for i, ((batch, _, _), answer) in enumerate(zip(asked, answers))
            if (
                answer is not _FAILED
                and answer is not _CUT_OFF
                and len(batch) >= SPLIT_EMPTY
                and not (isinstance(answer, dict) and answer.get("facts"))
            )
            # An answer cut off twice has too many facts for one answer: a
            # long candidate list (S&P Global's, issue 87; a 2017 Moody's
            # outlook table at 4,000 tokens). Each half writes half of them.
            or (answer is _CUT_OFF and len(batch) >= 2)
        }
        flat = [half for pair in halves.values() for half in pair]
        counts["requests"] += len(flat)
        half_answers = iter(list(pool.map(answer_of, flat)))
    for i, ((batch, _, _), answer) in enumerate(zip(asked, answers)):
        if i in halves:
            parts = [(half[0], next(half_answers)) for half in halves[i]]
        else:
            parts = [(batch, answer)]
        for part, part_answer in parts:
            if part_answer is _FAILED or part_answer is _CUT_OFF:
                counts["failed"] += 1
                logger.warning("Request skipped: %d sentences", len(part))
                continue
            unusable: list[str] = []
            yield from parse_answer(part_answer, part, names, unusable, segments)
            counts["unusable"] += len(unusable)
            for reason in unusable:
                logger.info("Unusable fact: %s", reason)
