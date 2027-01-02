"""The model's proposals of competitors and activities from business
sections, and of competitors from risk factors.

The model never reads a whole document. Code picks the sentences of a
business section (:mod:`filings.documents.business`) or of the risk
factors (:mod:`filings.documents.risk_factors`) that can name a competitor
(they say compete, competitor or competition, or sit under a heading that
does), and of a business section those that describe an activity (they
match the activity's ``pattern`` in ``activities.csv``): risk factors
describe what could go wrong, not the company's lines. It numbers them,
and the model answers
with a sentence number and what the sentence names: a competitor's name as
printed, or an activity's key, and the segment it is about ("" for the
company). The quote is the sentence itself, so it cannot be misquoted.

A sentence that gives an example of the one before it ("For example,
Intel Corporation (Intel) uses ...") says no compete itself: it is read
where an earlier sentence of its paragraph names competitors, and shown
after that sentence.

Every answer then passes deterministic checks (:func:`checked_competitor`,
:func:`checked_activity`): a competitor's name is printed in its sentence
and is neither the company nor one of its segments; an activity is in the
catalog and its pattern matches the sentence; a segment is one of those
listed, and in the risk factors one its sentence names, else the
competitor is the company's (:func:`on_named_segment`). An answer that passes is put to the verifier, one question per
competitor's name (:func:`verify_question`) and per activity and segment
(:func:`activity_question`), which asks whether the sentence makes the
activity the company's own business: an activity's words match many a
sentence about something else ("delivery of new features", "embedded
finance", the video games a retailer stocks). What survives is a mention,
proposed until a reader decides it (:mod:`filings.graph.mentions_store`).

The model is asked through an injected :data:`Ask` (the KPI tier's client,
composed by the script), so this module holds no client of its own.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Any, Callable, Iterable, Optional, Sequence

#: The version of the prompts: a mention's method names it, so a changed
#: prompt's mentions are told from the old ones'. 2: the verifier asks
#: about activities too. 3: a sentence that gives an example of the one
#: before it is shown, and verified, after the sentence it continues.
PROMPT_VERSION = 3

#: ``(prompt, JSON schema) -> answer``, as :data:`filings.kpis.llm.Ask`.
Ask = Callable[[str, dict[str, Any]], dict[str, Any]]

#: What the competitor prompt calls each section it reads, by document
#: type; a business section's prompt is as it was before risk factors.
SECTIONS = {"business": "the business section", "risk_factors": "the risk factors"}
#: The document types whose sentences are read for activities too.
ACTIVITY_SECTIONS = ("business",)
#: The document types where a competitor is on a segment only where its
#: sentence names it (:func:`on_named_segment`). A business section is laid
#: out by segment, and no reader rejected the segment it gave; risk factors
#: are laid out by risk.
NAMED_SEGMENT_SECTIONS = ("risk_factors",)

#: Sentences per request.
BATCH = 40
#: The longest sentence shown; a longer one is a table run into text.
SENTENCE_CHARS = 1200
#: How far back a heading is looked for.
HEADING_REACH = 6000

COMPETE = re.compile(r"\bcompet\w*", re.I)
#: A heading over a competition section: "Competition", "Competitive
#: Environment", "Our Competitors", "Competitive Landscape".
COMPETITION_HEADING = re.compile(
    r"^(?:our\s+)?(?:competition|competitors|competitive\s+\w+)\b", re.I
)
#: A sentence that names competitors, whose paragraph's examples can name
#: one without saying so ("Our competitors may use their market position
#: ...", then "For example, Intel Corporation (Intel) uses ...").
COMPETITORS = re.compile(r"\bcompetitors?\b", re.I)
#: A sentence that opens as an example of what its paragraph said before.
EXAMPLE = re.compile(
    r"(?:for example|for instance|similarly|in particular|specifically|likewise)\b",
    re.I,
)
#: A name printed with another in parentheses after it, a subsidiary or a
#: short form ("Alphabet (Waymo)", "Intel Corporation (Intel)", "Zoox (a
#: subsidiary of Amazon)"): the name before them is the company's.
_PARENTHESES = re.compile(r"(.+?)\s*\([^()]*\)")
_HEADING_CHARS = 80
#: A sentence ends at a full stop, a question or an exclamation mark
#: before a capital, a digit or a quote, and at every line break.
_END = re.compile(r"\s*\n\s*|(?<=[.!?])[\"”’)\]]*\s+(?=[A-Z0-9\"“‘(\[$€£•])")
#: A full stop that ends no sentence: an abbreviation, or an initial, alone
#: or after another ("C.H. Robinson", "J.P. Morgan").
_ABBREVIATION = re.compile(
    r"(?:\b(?:inc|corp|co|ltd|no|u\.s|e\.g|i\.e|vs|st|jr|sr|mr|ms|dr|n\.v|s\.a)"
    r"|(?:^|[\s.])[A-Z])\.$",
    re.I,
)


@dataclass(frozen=True)
class Sentence:
    """A sentence of a document, its number in the prompt and its heading;
    for an example that names no competition itself, the sentence of its
    paragraph that names the competitors it continues (``context``)."""

    number: int
    text: str
    heading: str = ""
    context: str = ""


@dataclass(frozen=True)
class SegmentWords:
    """What names a segment in a sentence: its names, and the patterns of
    the activities it is tagged with ("ridesharing" is Mobility's)."""

    names: tuple[str, ...]
    patterns: tuple[re.Pattern[str], ...] = ()


@dataclass(frozen=True)
class Activity:
    """An activity of ``activities.csv``."""

    key: str
    name: str
    description: str
    pattern: re.Pattern[str]


def activities_of(rows: Iterable[dict[str, Any]]) -> list[Activity]:
    """The catalog as :class:`Activity`, ordered by key."""
    return sorted(
        (
            Activity(
                r["key"],
                r["name"],
                r["description"],
                re.compile(r["pattern"], re.I),
            )
            for r in rows
        ),
        key=lambda a: a.key,
    )


def sentences(text: str) -> list[tuple[int, int]]:
    """The spans of the text's sentences; a line ends one."""
    spans: list[tuple[int, int]] = []
    start = 0
    for match in _END.finditer(text):
        line = "\n" in match.group()
        if not line and _ABBREVIATION.search(text[start : match.start()]):
            continue
        if match.start() > start:
            spans.append((start, match.start()))
        start = match.end()
    if start < len(text):
        spans.append((start, len(text)))
    return spans


def _is_heading(line: str) -> bool:
    words = line.strip()
    return (
        0 < len(words) <= _HEADING_CHARS
        and not words.endswith((".", ",", ";", ":"))
        and words[:1].isupper()
    )


def heading_before(text: str, at: int) -> str:
    """The nearest short line before ``at`` that reads as a heading."""
    start = max(0, at - HEADING_REACH)
    lines = text[start:at].split("\n")
    for line in reversed(lines[:-1]):
        if _is_heading(line):
            return line.strip()
    return ""


def _shown(text: str) -> str:
    return " ".join(text.split())


def competitor_sentences(text: str) -> list[Sentence]:
    """The sentences that can name a competitor, numbered from 1: each that
    says compete, competitor or competition, or that sits under a heading
    that does, and prints a capitalised word after its first. A heading
    is no sentence. So is an example ("For example", "Similarly") that
    says none of them, where an earlier sentence of its paragraph (a line)
    names competitors: it carries that sentence as its ``context``, as
    AMD's "Our competitors may use their market position ..." before "For
    example, Intel Corporation (Intel) uses its microprocessor market
    position ..."."""
    out: list[Sentence] = []
    lead = ""
    end = 0
    for a, b in sentences(text):
        if "\n" in text[end:a]:
            lead = ""
        end = b
        body = _shown(text[a:b])
        if not body or len(body) > SENTENCE_CHARS or _is_heading(body):
            continue
        heading = heading_before(text, a)
        context = ""
        if not (COMPETE.search(body) or COMPETITION_HEADING.match(heading)):
            if not (lead and EXAMPLE.match(body)):
                continue
            context = lead
        if COMPETITORS.search(body):
            lead = body
        if not re.search(r"\s[A-Z]", body):
            continue
        out.append(Sentence(len(out) + 1, body, heading, context))
    return out


def activity_sentences(
    text: str, activities: Sequence[Activity]
) -> list[tuple[Sentence, tuple[str, ...]]]:
    """The sentences that match an activity's pattern, numbered from 1,
    each with the keys of the activities it matches."""
    out: list[tuple[Sentence, tuple[str, ...]]] = []
    for a, b in sentences(text):
        body = _shown(text[a:b])
        if not body or len(body) > SENTENCE_CHARS or len(body.split()) < 6:
            continue
        keys = tuple(x.key for x in activities if x.pattern.search(body))
        if keys:
            out.append((Sentence(len(out) + 1, body, heading_before(text, a)), keys))
    return out


def _numbered(items: Sequence[Sentence]) -> str:
    lines = []
    for s in items:
        head = f" (under “{s.heading}”)" if s.heading else ""
        after = f" (after “{s.context}”)" if s.context else ""
        lines.append(f"[{s.number}]{head}{after} {s.text}")
    return "\n".join(lines)


def _segments_line(segments: Sequence[str]) -> str:
    return "; ".join(f"“{s}”" for s in segments) if segments else "(none)"


COMPETITOR_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "competitors": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "sentence": {"type": "integer"},
                    "name": {"type": "string"},
                    "segment": {"type": "string"},
                    "market": {"type": "string"},
                },
                "required": ["sentence", "name", "segment", "market"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["competitors"],
    "additionalProperties": False,
}

ACTIVITY_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {
        "activities": {
            "type": "array",
            "items": {
                "type": "object",
                "properties": {
                    "sentence": {"type": "integer"},
                    "segment": {"type": "string"},
                    "activity": {"type": "string"},
                },
                "required": ["sentence", "segment", "activity"],
                "additionalProperties": False,
            },
        }
    },
    "required": ["activities"],
    "additionalProperties": False,
}

VERIFY_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {"competitor": {"type": "boolean"}},
    "required": ["competitor"],
    "additionalProperties": False,
}

ACTIVITY_VERIFY_SCHEMA: dict[str, Any] = {
    "type": "object",
    "properties": {"own_business": {"type": "boolean"}},
    "required": ["own_business"],
    "additionalProperties": False,
}


def competitor_prompt(
    company: str,
    form: str,
    year: int,
    segments: Sequence[str],
    batch: Sequence[Sentence],
    section: str = SECTIONS["business"],
) -> str:
    return f"""You read numbered sentences from {section} of {company}'s annual report ({form}, fiscal year {year}).

List every company the sentences name as a competitor of {company}, or of one of its segments.

Rules:
- Only a company whose name is printed in the sentence. Give the name exactly as printed, without a ticker or legal form the sentence does not print.
- A competitor is a company {company} or its segment competes with. Not a customer, supplier, partner, licensee, subsidiary or an acquired company; not a product, a technology, a standard, a government or a kind of company ("large technology companies", "start-ups").
- segment: "" when the sentence is about {company} as a whole, else exactly one of the segments below whose business the sentence is about.
- market: the market or products the two compete in, in at most six words taken from the sentence, or "".
- A sentence that names no competitor gives nothing.

Segments of {company}: {_segments_line(segments)}

Sentences:
{_numbered(batch)}

Answer as JSON: {{"competitors": [{{"sentence": 1, "name": "...", "segment": "", "market": "..."}}]}}, an empty list when no sentence names one."""


def activity_prompt(
    company: str,
    form: str,
    year: int,
    segments: Sequence[str],
    activities: Sequence[Activity],
    batch: Sequence[tuple[Sentence, tuple[str, ...]]],
) -> str:
    wanted = sorted({k for _, keys in batch for k in keys})
    by_key = {a.key: a for a in activities}
    catalog = "\n".join(
        f"- {k}: {by_key[k].name}. {by_key[k].description}"
        for k in wanted
        if k in by_key
    )
    lines = []
    for s, keys in batch:
        head = f" (under “{s.heading}”)" if s.heading else ""
        lines.append(f"[{s.number}]{head} {{{', '.join(keys)}}} {s.text}")
    return f"""You read numbered sentences from the business section of {company}'s annual report ({form}, fiscal year {year}).

Activities:
{catalog}

For {company} and for each of its segments, list the activities the sentences describe as its own business: what it makes, sells or operates for its customers. Not what its customers, suppliers or competitors do, and not what it buys or uses itself.

Rules:
- Each sentence lists in braces the activities it may describe; answer only one of those.
- segment: "" when the sentence is about {company} as a whole or no one segment, else exactly one of the segments below.
- One answer per activity and segment is enough: give the sentence that states it most plainly.

Segments of {company}: {_segments_line(segments)}

Sentences:
{chr(10).join(lines)}

Answer as JSON: {{"activities": [{{"sentence": 1, "segment": "", "activity": "..."}}]}}, an empty list when no sentence describes one."""


def verify_question(
    company: str, subject: str, name: str, sentence: str, context: str = ""
) -> str:
    """The verifier's question on one competitor's sentence; an example is
    asked about with the sentence it continues, as one passage."""
    who = f"{company}'s {subject} segment" if subject else company
    if context:
        return f"""Passage from {company}'s annual report:
“{context} {sentence}”

Does this passage name {name} as a company that competes with {who}? Answer false when {name} is a customer, supplier, partner, product or technology, or when the passage does not say the two compete.

Answer as JSON: {{"competitor": true}} or {{"competitor": false}}."""
    return f"""Sentence from {company}'s annual report:
“{sentence}”

Does this sentence name {name} as a company that competes with {who}? Answer false when {name} is a customer, supplier, partner, product or technology, or when the sentence does not say the two compete.

Answer as JSON: {{"competitor": true}} or {{"competitor": false}}."""


def activity_question(
    company: str, subject: str, activity: Activity, sentence: str
) -> str:
    who = f"{company}'s {subject} segment" if subject else company
    return f"""Sentence from {company}'s annual report:
“{sentence}”

Activity: {activity.name}. {activity.description}

Does this sentence say that {who} itself earns revenue from this activity: makes, sells or operates it for its customers? Answer false when:
- the sentence uses the activity's words in another sense;
- it describes what customers, partners, suppliers or competitors do;
- {who} only uses it, buys it or sells through it (a sales channel, a social media account);
- a partner issues the product, or {who} resells others' goods of that kind as a retailer where the activity is making or providing them;
- the sentence only plans the activity for the future.

Answer as JSON: {{"own_business": true}} or {{"own_business": false}}."""


def batches(items: Sequence[Any], size: int = BATCH) -> list[Sequence[Any]]:
    return [items[i : i + size] for i in range(0, len(items), size)]


@dataclass(frozen=True)
class Proposal:
    """A checked answer: the sentence it quotes and what it names."""

    sentence: Sentence
    name: str
    segment: str
    detail: str = ""


def _segment(answer: str, segments: Sequence[str]) -> Optional[str]:
    """The listed segment an answer names, exactly or by case; "" for the
    company; None for a segment not listed."""
    answer = (answer or "").strip()
    if not answer:
        return ""
    folded = {s.casefold(): s for s in segments}
    return folded.get(answer.casefold())


def checked_competitor(
    answer: dict[str, Any],
    batch: Sequence[Sentence],
    segments: Sequence[str],
    own_names: Sequence[str],
) -> Optional[Proposal]:
    """An answer of the competitor prompt that passes the checks, or None:
    its sentence is one of the batch, its name is printed there and starts
    on a capital or a digit, or has one in its first word ("iFood"), is
    none of the company's own names or its segments', and its segment is
    listed. A name given with another in parentheses after it ("Alphabet
    (Waymo)") is the name before them, where the sentence prints that."""
    number = answer.get("sentence")
    found = next((s for s in batch if s.number == number), None)
    name = " ".join(str(answer.get("name") or "").split())
    if found is None or not name or name not in found.text:
        return None
    outer = _PARENTHESES.fullmatch(name)
    if outer and outer.group(1).strip() in found.text:
        name = outer.group(1).strip()
    first = name.split()[0]
    if not (name[0].isupper() or name[0].isdigit() or first[1:] != first[1:].lower()):
        return None
    folded = name.casefold()
    if any(folded == n.casefold() for n in (*own_names, *segments)):
        return None
    segment = _segment(str(answer.get("segment") or ""), segments)
    if segment is None:
        return None
    market = " ".join(str(answer.get("market") or "").split())
    return Proposal(found, name, segment, market)


def _names(name: str, text: str) -> bool:
    return bool(re.search(r"(?<!\w)" + re.escape(name) + r"(?!\w)", text, re.I))


def names_segment(words: SegmentWords, sentence: Sentence) -> bool:
    """Whether the sentence, the sentence it continues or its heading names
    the segment: by one of its names, or by the words of an activity it is
    tagged with."""
    texts = (sentence.text, sentence.context, sentence.heading)
    return any(_names(n, t) for n in words.names for t in texts if n) or any(
        p.search(t) for p in words.patterns for t in texts if t
    )


def on_named_segment(
    proposal: Proposal, segment_words: dict[str, SegmentWords]
) -> Proposal:
    """The proposal on its segment where its sentence names that segment,
    else on the company: risk factors are laid out by risk, not segment,
    and the model filed Meta's "competitive products and services, such
    as TikTok" on Family of Apps. A segment no words are given for keeps
    its own name as its words."""
    if not proposal.segment:
        return proposal
    words = segment_words.get(proposal.segment) or SegmentWords((proposal.segment,))
    if names_segment(words, proposal.sentence):
        return proposal
    return Proposal(proposal.sentence, proposal.name, "", proposal.detail)


def checked_activity(
    answer: dict[str, Any],
    batch: Sequence[tuple[Sentence, tuple[str, ...]]],
    segments: Sequence[str],
) -> Optional[Proposal]:
    """An answer of the activity prompt that passes the checks, or None:
    its sentence is one of the batch and lists the activity, and its
    segment is listed."""
    number = answer.get("sentence")
    found = next(((s, keys) for s, keys in batch if s.number == number), None)
    key = str(answer.get("activity") or "").strip()
    if found is None or key not in found[1]:
        return None
    segment = _segment(str(answer.get("segment") or ""), segments)
    if segment is None:
        return None
    return Proposal(found[0], key, segment)


def propose_competitors(
    ask: Ask,
    company: str,
    form: str,
    year: int,
    segments: Sequence[str],
    own_names: Sequence[str],
    items: Sequence[Sentence],
    verify: Optional[Ask] = None,
    section: str = SECTIONS["business"],
    segment_words: Optional[dict[str, SegmentWords]] = None,
) -> list[Proposal]:
    """The competitors the model names in the sentences of ``section``,
    checked, and, with ``verify``, confirmed one question per name; each
    name once per segment, at its first sentence. With ``segment_words``
    (the risk factors'), a competitor whose sentence does not name its
    segment is the company's (:func:`on_named_segment`)."""
    out: dict[tuple[str, str], Proposal] = {}
    for batch in batches(items):
        answer = ask(
            competitor_prompt(company, form, year, segments, batch, section),
            COMPETITOR_SCHEMA,
        )
        for raw in answer.get("competitors") or []:
            proposal = checked_competitor(raw, batch, segments, own_names)
            if proposal is None:
                continue
            if segment_words is not None:
                proposal = on_named_segment(proposal, segment_words)
            key = (proposal.name.casefold(), proposal.segment)
            if key in out:
                continue
            if verify is not None:
                verdict = verify(
                    verify_question(
                        company,
                        proposal.segment,
                        proposal.name,
                        proposal.sentence.text,
                        proposal.sentence.context,
                    ),
                    VERIFY_SCHEMA,
                )
                if not verdict.get("competitor"):
                    continue
            out[key] = proposal
    return list(out.values())


def propose_activities(
    ask: Ask,
    company: str,
    form: str,
    year: int,
    segments: Sequence[str],
    activities: Sequence[Activity],
    items: Sequence[tuple[Sentence, tuple[str, ...]]],
    verify: Optional[Ask] = None,
) -> list[Proposal]:
    """The activities the model tags the company and its segments with,
    checked, and, with ``verify``, confirmed one question per answer; each
    activity once per segment, at its first sentence the verifier keeps."""
    by_key = {a.key: a for a in activities}
    out: dict[tuple[str, str], Proposal] = {}
    for batch in batches(items):
        answer = ask(
            activity_prompt(company, form, year, segments, activities, batch),
            ACTIVITY_SCHEMA,
        )
        for raw in answer.get("activities") or []:
            proposal = checked_activity(raw, batch, segments)
            if proposal is None:
                continue
            key = (proposal.name, proposal.segment)
            if key in out:
                continue
            activity = by_key.get(proposal.name)
            if verify is not None and activity is not None:
                verdict = verify(
                    activity_question(
                        company, proposal.segment, activity, proposal.sentence.text
                    ),
                    ACTIVITY_VERIFY_SCHEMA,
                )
                if not verdict.get("own_business"):
                    continue
            out[key] = proposal
    return list(out.values())
