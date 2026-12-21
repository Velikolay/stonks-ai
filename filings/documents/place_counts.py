"""Counts a sentence lists by place, read as cells.

A release states its store or warehouse count in prose, total first and
then each country::

    Costco currently operates 416 warehouses, including 307 in the United
    States, 61 in Canada, 15 in the United Kingdom, five in Korea, three in
    Taiwan, four in Japan and 21 in Mexico.

Only that shape is read: a total of a unit ("operates 416 warehouses",
"with 741 warehouses in operation", "a total of 41 locations worldwide"),
then "including", "with", a colon or a bracket, and a list of "<count> in
<Place>" ("five in Korea", "one each in Iceland, France, and China"),
counts in digits or words, places capitalised, nothing between the items
but commas, semicolons and "and". The parts must add up to the total
exactly; a list that does not is a selection ("including 20 in Texas") and
is not read.

Each sentence gives one cell for the total, row label the unit as printed,
and one per place, "<unit> in <place>", unit ``count``. A sentence is no
table, so its cells take a negative ``table_index``, and its text is the
``table_title``: the KPI refresh quotes the sentence for such a cell, not
"row label | header | value". Its ``row_path`` is ``SENTENCE_PATH``, and
only a mapping whose ``path_pattern`` names that path reads it. The period is the sentence's own where it
names one ("At February 15, 2004", "ended its 2017 fiscal year"), else the
period the document reports on: the latest period end its own tables print,
a retail month's aside, else the period end its opening says its results
are for. A count stated "currently" in a results release is placed in the
quarter that release reports on, as a balance at that quarter's end; a
document that says neither gives no cell for an undated sentence.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Iterable, Optional

from filings.parsers.doc_tables import TableCell

#: The ``row_path`` of a sentence's cells, which no table's path is: a
#: mapping reads them only where its ``path_pattern`` names it
#: (``kpis.stages.normalized.matching_mappings``), so a table mapping
#: never reads a sentence.
SENTENCE_PATH = "(sentence)"

_ONES = "one two three four five six seven eight nine".split()
_TEENS = (
    "ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen nineteen"
).split()
_TENS = "twenty thirty forty fifty sixty seventy eighty ninety".split()
_NUMBER_WORDS = {
    **{w: i + 1 for i, w in enumerate(_ONES)},
    **{w: i + 10 for i, w in enumerate(_TEENS)},
    **{w: (i + 2) * 10 for i, w in enumerate(_TENS)},
}
_WORD = (
    "(?:(?:"
    + "|".join(_TENS)
    + ")(?:[\\s-](?:"
    + "|".join(_ONES)
    + "))?|"
    + "|".join(_TEENS + _ONES)
    + ")"
)
#: A count as printed: "1,234", "416", "five", "twenty-one".
_COUNT = rf"(?:\d{{1,3}}(?:,\d{{3}})+|\d+|{_WORD})"
#: The words a unit is made of: "warehouses", "full-time employees",
#: "Supercharger stations"; lower case or capitalised.
_UNIT_WORD = r"[A-Za-z][a-z]+(?:-[a-z]+)*"
#: Words that end the unit: what follows a count of something.
_NOT_UNIT = frozenset(
    "in including with worldwide globally across around and of at as on "
    "from for to which that operating located open".split()
)
#: The total: a verb of having or a total, the count, the unit, and what
#: may stand between the unit and its list.
_TOTAL = re.compile(
    rf"\b(?:operat(?:es|ed|ing)|employ(?:s|ed|ing)?|(?:a\s+)?total\s+of|"
    rf"with|ha(?:s|d|ve))\s+(?P<count>{_COUNT})\s+"
    rf"(?P<unit>{_UNIT_WORD}(?:\s+{_UNIT_WORD}){{0,3}}?)"
    r"(?P<filler>(?:\s+in\s+operation|\s+worldwide|\s+globally|"
    r"\s+in\s+\d+\s+countries(?:\s+and\s+territories)?)?)"
    r"(?P<intro>\s*,?\s*(?:including|with)\s+|\s*[:–—]\s*|\s*\(\s*)",
    re.I,
)
#: One item of the list: "307 in the United States", "five in Korea", "one
#: each in Iceland, France, and China", "23 warehouses in Mexico".
_ITEM = re.compile(
    rf"(?<![\w,.])(?P<count>{_COUNT})(?P<each>\s+each)?(?:\s+(?P<unit>{_UNIT_WORD}))?"
    r"\s+in\s+(?P<place>(?:the\s+)?[A-Z][\w.&'’-]*"
    # An initialism's stop before a capitalised word and a lower-case one
    # ends the sentence, not the name: "60 in the U.S. Sales rose 5%", but
    # "the U.S. Virgin Islands".
    r"(?:(?!(?<=[A-Z]\.)\s+[A-Z][\w'’-]*\s+(?!(?:and|of)\b)[a-z])"
    r"(?:\s+|\s*,\s*(?:and\s+)?)(?:and\s+|of\s+|&\s+)?[A-Z][\w.&'’-]*)*)",
)
#: What may stand between two items.
_BETWEEN = re.compile(r"^\s*(?:[,;]\s*)?(?:and\s+)?$")
#: A date the sentence states for its count: "At February 15, 2004", "as of
#: December 31, 2012".
_MONTHS = (
    "january february march april may june july august september october "
    "november december".split()
)
_DATE = re.compile(
    r"\b(?:as\s+of|at|on)\s+(" + "|".join(_MONTHS) + r")\s+(\d{1,2}),?\s+(\d{4})\b",
    re.I,
)
#: A fiscal year the count closes: "ended its 2017 fiscal year", "at the end
#: of fiscal 2017".
_YEAR_END = re.compile(
    r"\bended\s+(?:its|it[’']s|our|the)\s+(\d{4})\s+fiscal\s+year\b|"
    r"\bend\s+of\s+(?:its\s+|our\s+)?fiscal\s+(?:year\s+)?(\d{4})\b",
    re.I,
)
#: A sentence ends at a stop before a capital, an opening quote or bracket,
#: never after "U.S." inside a name.
_SENTENCE_END = re.compile(r"(?<=[.!?])(?<!\bU\.S\.)\s+(?=[A-Z(\"“•])")
#: Spans no document reports on: a retail month of four or five weeks.
_MONTHLY = frozenset({1, 2})
#: The period a results release says it reports on, in its opening lines:
#: "its operating results for the first quarter (12 weeks) of fiscal 2005,
#: ended November 21, 2004".
_RESULTS_ENDED = re.compile(
    r"\bresults\s+for\s+(?:the|its)\s+[^.]{0,80}?\bended\s+("
    + "|".join(_MONTHS)
    + r")\s+(\d{1,2}),?\s+(\d{4})\b",
    re.I,
)
#: A retail month's sales release: its count is the month's.
_RETAIL_MONTH = re.compile(r"retail\s+month|\b(?:four|five|4|5)[- ]weeks?\b", re.I)
#: How far into a document its own period is stated.
_OPENING = 1500


def stated_period(text: str) -> Optional[date]:
    """The period end a results release's opening says it reports on, for
    a document whose tables print no date: Costco's first-quarter fiscal
    2005 release is plain text the parser reads no table of (parser 45). A
    retail month's sales release and a mid-quarter outlook ("for its fiscal
    fourth quarter ... ending August 31") state none."""
    if _RETAIL_MONTH.search(text):
        return None
    found = _RESULTS_ENDED.search(text[:_OPENING])
    if found is None:
        return None
    return date(
        int(found.group(3)),
        _MONTHS.index(found.group(1).lower()) + 1,
        int(found.group(2)),
    )


#: A line that ends a sentence, and the most lines one sentence is joined
#: from.
_STOPPED = re.compile(r"[.!?][\"”’)]*$")
_MAX_JOINS = 2
#: Longer sentences are not read: ``table_title`` keeps 500 characters.
_MAX_SENTENCE = 500


@dataclass(frozen=True)
class PlaceCount:
    """One sentence's total and its parts."""

    sentence: str
    unit: str
    total: int
    total_text: str
    #: (place as printed, count, count as printed), in the sentence's order.
    parts: tuple[tuple[str, int, str], ...]
    period_end: Optional[date]
    fiscal_label: Optional[str]
    period_text: str


def _number(text: str) -> int:
    text = text.strip().lower().replace(",", "")
    if text.isdigit():
        return int(text)
    return sum(_NUMBER_WORDS[w] for w in re.split(r"[\s-]+", text))


def _each_places(text: str) -> list[str]:
    """The places of "one each in Iceland, France, and China"."""
    return [p.strip() for p in re.split(r"\s*,\s*(?:and\s+)?|\s+and\s+", text) if p]


def _place(text: str) -> str:
    """A place as printed, without the stop that ends its sentence ("Mexico."
    but "U.S.")."""
    if text.endswith(".") and not re.search(r"\.\w+\.$", text):
        return text[:-1]
    return text


def _list_parts(text: str, unit: str) -> tuple[list[tuple[str, int, str]], int]:
    """The items of the list that starts ``text`` and where it ends: items
    follow one another with nothing but separators between them, and an
    item that names a unit names the total's ("23 warehouses in Mexico")."""
    parts: list[tuple[str, int, str]] = []
    at = 0
    unit_words = {w.lower()[:5] for w in unit.split()}
    while True:
        m = _ITEM.match(text, at) if not parts else _ITEM.search(text, at)
        if m is None or (parts and not _BETWEEN.match(text[at : m.start()])):
            break
        if m.group("unit") and m.group("unit").lower()[:5] not in unit_words:
            return [], 0
        place = m.group("place")
        count = _number(m.group("count"))
        if m.group("each"):
            places = [_place(p) for p in _each_places(place)]
            parts.extend((p, count, m.group("count")) for p in places)
            at = m.end()
            continue
        # Only "each" lists several places to one count: a comma and a
        # capital after a place start what follows the list.
        cut = re.search(r"\s*,\s*(?:and\s+)?[A-Z]", place)
        if cut:
            place = place[: cut.start()]
        parts.append((_place(place), count, m.group("count")))
        at = m.start("place") + len(place)
    return parts, at


def _period(
    sentence: str, start: int, end: int
) -> tuple[Optional[date], Optional[str], str]:
    """The sentence's own date for the count between ``start`` and ``end``:
    the closest date phrase, else a fiscal year it closes."""
    best: Optional[tuple[int, re.Match[str]]] = None
    for m in _DATE.finditer(sentence):
        distance = start - m.end() if m.end() <= start else m.start() - end
        if distance >= 0 and (best is None or distance < best[0]):
            best = (distance, m)
    if best is not None:
        m = best[1]
        day = date(
            int(m.group(3)), _MONTHS.index(m.group(1).lower()) + 1, int(m.group(2))
        )
        return day, None, m.group(0)
    year = _YEAR_END.search(sentence[:start])
    if year:
        return None, f"FY {year.group(1) or year.group(2)}", year.group(0)
    return None, None, ""


def sentences(text: str) -> Iterable[str]:
    """The text's sentences; a line that states a total and breaks off
    inside its list ("21 in the United" / "Kingdom, seven in Korea ...") is
    joined to the lines after it."""
    lines = [line.strip() for line in text.split("\n") if line.strip()]
    i = 0
    while i < len(lines):
        line = lines[i]
        i += 1
        joins = 0
        while (
            i < len(lines)
            and joins < _MAX_JOINS
            and _TOTAL.search(line)
            and not _STOPPED.search(line)
            and not any(read_sentence(s) for s in _SENTENCE_END.split(line))
        ):
            line = f"{line} {lines[i]}"
            i += 1
            joins += 1
        for s in _SENTENCE_END.split(line):
            if s.strip():
                yield s.strip()


def read_sentence(sentence: str) -> list[PlaceCount]:
    """Each total in ``sentence`` whose listed places add up to it."""
    out = []
    for m in _TOTAL.finditer(sentence):
        unit = m.group("unit")
        words = unit.split()
        # The unit ends at a word that cannot be part of it.
        for i, w in enumerate(words):
            if w.lower() in _NOT_UNIT:
                words = words[:i]
                break
        if not words or " ".join(words) != unit:
            continue
        parts, length = _list_parts(sentence[m.end() :], unit)
        if len(parts) < 2:
            continue
        total = _number(m.group("count"))
        places = [p for p, _, _ in parts]
        if sum(c for _, c, _ in parts) != total or len(set(places)) != len(places):
            continue
        end = m.end() + length
        period_end, label, period_text = _period(sentence, m.start(), end)
        out.append(
            PlaceCount(
                sentence=sentence,
                unit=unit,
                total=total,
                total_text=m.group("count"),
                parts=tuple(parts),
                period_end=period_end,
                fiscal_label=label,
                period_text=period_text,
            )
        )
    return out


def reported_period(cells: Iterable[TableCell]) -> Optional[date]:
    """The end of the period a document reports on: the latest period end
    its own tables print, a retail month's aside.

    A document whose tables print no date reports on no period this can
    tell: a retailer's monthly sales release heads its tables "4 Weeks" and
    "52 Weeks", and the day its text says they ended is a month's end, not
    the quarter's.
    """
    ends = [
        c.period_end
        for c in cells
        if c.period_end is not None
        and c.column_kind == "period"
        and c.period_months not in _MONTHLY
    ]
    return max(ends) if ends else None


def place_count_cells(text: str, tables: list[TableCell]) -> list[TableCell]:
    """The cells of every sentence of ``text`` that lists a count by place,
    dated by the sentence or by the document's tables (``tables``)."""
    reported: Optional[date] = None
    dated = False
    out: list[TableCell] = []
    index = 0
    for sentence in sentences(text):
        if len(sentence) > _MAX_SENTENCE:
            continue
        for found in read_sentence(sentence):
            end, label = found.period_end, found.fiscal_label
            if end is None and label is None:
                if not dated:
                    reported = reported_period(tables)
                    if reported is None and not any(
                        c.period_months in _MONTHLY for c in tables
                    ):
                        reported = stated_period(text)
                    dated = True
                end = reported
            if end is None and label is None:
                continue
            index += 1
            rows = [(found.unit, found.total, found.total_text)] + [
                (f"{found.unit} in {place}", count, printed)
                for place, count, printed in found.parts
            ]
            for row, (label_text, count, printed) in enumerate(rows):
                out.append(
                    TableCell(
                        table_index=-index,
                        table_title=found.sentence,
                        row_index=row,
                        row_label=label_text,
                        row_path=SENTENCE_PATH,
                        column_index=0,
                        column_header=found.period_text,
                        column_kind="period",
                        period_end=end,
                        period_months=0,
                        fiscal_label=label,
                        raw_text=printed,
                        value=Decimal(count),
                        unit="count",
                        currency=None,
                        scale=Decimal(1),
                        footnote=None,
                    )
                )
    return out
