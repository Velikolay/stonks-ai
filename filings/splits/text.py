"""The sentence that states a split: "a three-for-two stock split on
September 10, 2007", "a 1-for-20 reverse stock split", "six additional
shares for every share held".

Its ratio, and the day or month it gives where that is not a record or
announcement date. A proxy's range ("between 1-for-5 and 1-for-50") is no
split. No model reads these: the wording is narrow, and a sentence is only
evidence beside the reprints or, before them, a proposal a reader checks.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date, timedelta
from fractions import Fraction
from typing import Iterable, Optional

from .reprints import MAX_RATIO

_UNITS = "one two three four five six seven eight nine".split()
_TEENS = (
    "ten eleven twelve thirteen fourteen fifteen sixteen seventeen eighteen " "nineteen"
).split()
_TENS = "twenty thirty forty fifty sixty seventy eighty ninety".split()
_NUMBER_WORDS = {
    **{w: i + 1 for i, w in enumerate(_UNITS)},
    **{w: i + 10 for i, w in enumerate(_TEENS)},
    **{w: (i + 2) * 10 for i, w in enumerate(_TENS)},
}
_UNIT = "(?:" + "|".join(_UNITS) + ")"
_UNDER_100 = (
    "(?:(?:"
    + "|".join(_TENS)
    + rf")(?:[\s-]+{_UNIT})?|"
    + "|".join(_TEENS)
    + rf"|{_UNIT})"
)
_WORDS = rf"(?:{_UNIT}\s+hundred(?:\s+(?:and\s+)?{_UNDER_100})?|{_UNDER_100})"
#: A count in digits or words, with the digits a filer may repeat after the
#: words: "one-for-twenty five (25)".
_COUNT = rf"((?:\d{{1,3}}|{_WORDS})(?:\s*\(\d{{1,3}}\))?)"
#: "two-for-one", "20-for-1", "one-for-ten reverse".
_FOR = re.compile(rf"\b{_COUNT}[\s-]+for[\s-]+{_COUNT}\b", re.I)
#: "six additional shares for every share held": 7-for-1.
_ADDITIONAL = re.compile(
    rf"\b{_COUNT}\s+additional\s+shares?\b[^.]{{0,40}}?\bfor\s+(?:each|every)\s+"
    r"(?:one\s+)?share",
    re.I,
)
#: "a 1:20 reverse split", "at a ratio of 1:20"; a time ("12:01 a.m.") is
#: neither.
_COLON = re.compile(
    r"(?:\bratio of\s+)(\d{1,3})\s*:\s*(\d{1,3})\b|"
    r"\b(\d{1,3})\s*:\s*(\d{1,3})\s+(?:reverse|forward|stock|split)",
    re.I,
)
#: A proxy's authority, not a split: "a ratio between 1-for-5 and 1-for-50,
#: to be determined by the Board".
_RANGE = re.compile(
    r"\bbetween\b|\brange\b|\bup to\b|not (?:less|more) than|to be determined|"
    r"discretion",
    re.I,
)
_SPLIT_WORD = re.compile(r"\bsplit", re.I)
_MONTHS = (
    "january february march april may june july august september october "
    "november december".split()
)
_MONTH = "(" + "|".join(_MONTHS) + ")"
_FULL_DATE = re.compile(rf"\b{_MONTH}\s+(\d{{1,2}}),?\s+(\d{{4}})", re.I)
_MONTH_YEAR = re.compile(rf"\b(?:in|during)\s+{_MONTH},?\s+(\d{{4}})", re.I)
#: A date that is not the split's: the record date, when it was announced,
#: or a period's end ("three months ended September 30, 2002").
_NOT_EFFECTIVE = re.compile(
    r"record|announc|declar|approv|board|ended|ending|through", re.I
)
#: A sentence ends at a stop before a capital, an opening quote or bracket,
#: or a line's end, so "12:01 a.m. on March 3, 2023" stays one sentence.
_SENTENCE_END = re.compile(r"(?<=[.!?])\s+(?=[A-Z(\"\u201c])")


def _sentences(text: str) -> list[str]:
    return [
        s.strip()
        for line in text.split("\n")
        for s in _SENTENCE_END.split(line)
        if s.strip()
    ]


def _count(phrase: str) -> int:
    """A count in digits or words; the digits in brackets win."""
    digits = re.search(r"\((\d+)\)", phrase)
    if digits:
        return int(digits.group(1))
    phrase = phrase.strip().lower()
    if phrase.isdigit():
        return int(phrase)
    total = 0
    for word in re.split(r"[\s-]+", phrase):
        if word == "hundred":
            total = max(total, 1) * 100
        elif word in _NUMBER_WORDS:
            total += _NUMBER_WORDS[word]
    return total


def first_day(
    day: Optional[date], month: Optional[tuple[date, date]]
) -> Optional[date]:
    """The day a sentence gives, else the first of the month it gives."""
    return day or (month[0] if month else None)


def dates_after(
    day: Optional[date], month: Optional[tuple[date, date]], after: date
) -> bool:
    """Whether a sentence dates the split after ``after``: a later split,
    never the one whose window ends then (an announcement comes before)."""
    start = first_day(day, month)
    return start is not None and start > after


@dataclass(frozen=True)
class Mention:
    """A sentence of a document that states a split."""

    company_id: int
    published: date
    url: str
    ratio: Fraction
    #: The date the sentence gives the split, where it gives a day.
    effective: Optional[date]
    #: The first and last day of the month it gives, where it gives one.
    month: Optional[tuple[date, date]]
    quote: str

    def dates_after(self, day: date) -> bool:
        return dates_after(self.effective, self.month, day)

    def within(self, after: date, by: date) -> bool:
        """Whether the date or month the sentence gives meets ``(after, by]``."""
        if self.effective is not None:
            return after < self.effective <= by
        if self.month is not None:
            return self.month[0] <= by and self.month[1] > after
        return False


def _month_number(name: str) -> int:
    return _MONTHS.index(name.lower()) + 1


def _month_span(month: str, year: str) -> tuple[date, date]:
    m = _month_number(month)
    first = date(int(year), m, 1)
    last = (date(int(year) + (m == 12), m % 12 + 1, 1)) - timedelta(days=1)
    return first, last


def _after_first(matches: Iterable[re.Match], at: int) -> list[re.Match]:
    """``matches`` after position ``at`` first, then the ones before it: the
    split's date follows the word "split" more often than not ("a three-for-two
    stock split on September 10, 2007"), but not always ("On July 15, 2022,
    the company executed a 20-for-one stock split")."""
    found = list(matches)
    return [m for m in found if m.start() > at] + [m for m in found if m.start() <= at]


def split_sentences(
    text: str,
) -> list[tuple[Fraction, Optional[date], Optional[tuple[date, date]], str]]:
    """Each sentence that states a split: its ratio (new shares per old), the
    effective date or month it gives, and the sentence.

    The date is the first the sentence gives that is not a record or
    announcement date: Apple's "shareholder of record at the close of
    business on June 2, 2014 ... trading will begin on a split-adjusted basis
    on June 9, 2014" is June 9.
    """
    found = []
    for sentence in _sentences(text):
        if not _SPLIT_WORD.search(sentence):
            continue
        ratios: list[Fraction] = []
        additional = _ADDITIONAL.search(sentence)
        if additional:
            ratios.append(Fraction(_count(additional.group(1)) + 1))
        for m in _FOR.finditer(sentence):
            new, old = _count(m.group(1)), _count(m.group(2))
            if new and old and new != old:
                ratios.append(Fraction(new, old))
        for m in _COLON.finditer(sentence):
            new, old = (int(g) for g in m.groups() if g is not None)
            if new and old and new != old:
                ratios.append(Fraction(new, old))
        if not ratios or (len(set(ratios)) > 1 and _RANGE.search(sentence)):
            continue
        ratio = ratios[0]
        if not (1 / MAX_RATIO <= ratio <= MAX_RATIO):
            continue
        at = _SPLIT_WORD.search(sentence).start()  # type: ignore[union-attr]
        effective = None
        for d in _after_first(_FULL_DATE.finditer(sentence), at):
            if _NOT_EFFECTIVE.search(sentence[max(0, d.start() - 40) : d.start()]):
                continue
            try:
                effective = date(
                    int(d.group(3)),
                    _month_number(d.group(1)),
                    int(d.group(2)),
                )
            except ValueError:
                continue
            break
        month = None
        if effective is None:
            for m in _after_first(_MONTH_YEAR.finditer(sentence), at):
                if not _NOT_EFFECTIVE.search(
                    sentence[max(0, m.start() - 40) : m.start()]
                ):
                    month = _month_span(m.group(1), m.group(2))
                    break
        found.append((ratio, effective, month, sentence[:500]))
    return found
