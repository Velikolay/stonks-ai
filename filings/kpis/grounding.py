"""Check a model's proposal against the document it came from.

A proposal is grounded when its quote is a sentence that appears in the
document (ignoring whitespace, case, and typographic quotes and dashes) and
every number it claims is printed in that quote. That catches invented
quotes and misread numbers; it does not catch a right number attached to the
wrong metric or period ("added 18.9M" read as the total), which is why an
ungrounded-by-a-second-source proposal stays ``proposed`` for review.
"""

from __future__ import annotations

import re
from decimal import Decimal, InvalidOperation
from functools import lru_cache
from typing import Iterable, Iterator, Optional, Sequence

SCALES = {
    "units": Decimal(1),
    "thousands": Decimal(1_000),
    "millions": Decimal(1_000_000),
    "billions": Decimal(1_000_000_000),
    "trillions": Decimal(1_000_000_000_000),
}

_TRANSLATE = str.maketrans(
    {
        "‘": "'",
        "’": "'",
        "“": '"',
        "”": '"',
        "–": "-",
        "—": "-",
        "−": "-",
        "\xa0": " ",
    }
)
#: A number; "$.42 per diluted share" is 0.42, as older releases print it.
_NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?|(?<![\w.,])\.\d+")


#: Marks that open a list item. The last four are the private-use glyphs a
#: slide deck or a PDF sets its bullets in (Symbol and Wingdings: a dot, a
#: square, an arrow, a tick), which reach the text as they are.
BULLETS = "•●○▪■◦\uf0b7\uf0a7\uf0d8\uf0fc"


def normalize(text: str) -> str:
    return re.sub(r"\s+", " ", (text or "").translate(_TRANSLATE)).strip().casefold()


@lru_cache(maxsize=8)
def _normalized_document(document: str) -> str:
    """A document normalized once for all the quotes checked against it."""
    return normalize(document)


def translated(text: str) -> str:
    """``text`` with typographic quotes and dashes made plain, character for
    character, so a position in it is a position in ``text``."""
    return (text or "").translate(_TRANSLATE)


def quote_in_document(quote: str, document: str) -> bool:
    needle = normalize(quote)
    return len(needle) >= 12 and needle in _normalized_document(document)


#: The scale of a number printed with a percent sign; told apart by identity.
_PERCENT = Decimal(1)

#: A scale printed right after a number: "$51.1B", "301.6 million", "$2,884M".
_SUFFIX = re.compile(
    r"\s?(?:(billion|bn|b)\b|(million|mm|m)\b|(thousand|k)\b|(%|percent\b)|"
    r"(trillion|tn|t)\b)",
    re.I,
)


#: A number written in words before its scale: "one billion users", "over
#: one hundred and fifty thousand paid rides", "a quarter of a million".
_UNIT_WORDS = {
    word: n
    for n, word in enumerate(
        "one two three four five six seven eight nine ten eleven twelve "
        "thirteen fourteen fifteen sixteen seventeen eighteen nineteen".split(),
        start=1,
    )
}
_TEN_WORDS = {
    word: 10 * n
    for n, word in enumerate(
        "twenty thirty forty fifty sixty seventy eighty ninety".split(), start=2
    )
}
_WORDS = {"a": 1, **_UNIT_WORDS, **_TEN_WORDS}
_FIRST_WORD = "|".join(["half", *_WORDS])
_LATER_WORD = "|".join(["hundred", "and", "quarter", "of", "an", "half", *_WORDS])
_WORD_NUMBER = re.compile(
    rf"\b((?:{_FIRST_WORD})(?:[\s-]+(?:{_LATER_WORD}))*?)\s+"
    r"(?:(billion)|(million)|(thousand))\b",
    re.I,
)


def _spelled(phrase: str) -> Optional[Decimal]:
    """The number a phrase of number words names, or None: "one hundred and
    fifty" is 150, "a quarter of a" 0.25, "half a" and "one and a half"
    add a half."""
    words = re.split(r"[\s-]+", phrase.lower())
    if words[:3] in (["a", "quarter", "of"],) and words[3:] in (["a"], ["an"]):
        return Decimal("0.25")
    if words in (["half", "a"], ["half", "an"], ["a", "half"]):
        return Decimal("0.5")
    total, half = Decimal(0), False
    if words[-3:] == ["and", "a", "half"]:
        words, half = words[:-3], True
    previous = ""
    for word in words:
        if word == "hundred":
            # Hundreds of all the words before: "twenty one hundred" is 2,100.
            if (previous not in _UNIT_WORDS and previous != "a") or total >= 100:
                return None
            total *= 100
        elif word == "and":
            if previous != "hundred":
                return None
        elif word in _WORDS and (word != "a" or len(words) == 1 or previous == ""):
            if previous in _UNIT_WORDS or (
                previous in _TEN_WORDS and word not in _UNIT_WORDS
            ):
                return None
            if previous == "a" and word != "hundred":
                return None
            total += _WORDS[word]
        else:
            return None
        previous = word
    if previous == "and" or not total:
        return None
    return total + (Decimal("0.5") if half else 0)


#: A percentage written in words: "net sales increased eight percent".
_PERCENT_WORDS = {
    word: n
    for n, word in enumerate(
        "one two three four five six seven eight nine ten eleven twelve "
        "thirteen fourteen fifteen sixteen seventeen eighteen nineteen "
        "twenty".split(),
        start=1,
    )
}
_WORD_PERCENT = re.compile(
    rf"\b({'|'.join(_PERCENT_WORDS)})(?:\s+|-)(?:percent\b|per cent\b|%)", re.I
)
#: What every :data:`_WORD_PERCENT` match ends on.
_PERCENT_AFTER = re.compile(r"(?:\s|-)(?:percent\b|per cent\b|%)", re.I)


#: A bare four-digit year, and the signs that make such a number an amount.
_YEAR = re.compile(r"(?:19|20)\d\d")
_MONEY = ("$", "€", "£", "¥")


def number_spans(text: str) -> list[tuple[int, int, Decimal, Optional[Decimal]]]:
    """Each number of ``text``: where it is printed, its value and its scale."""
    out = []
    for match in _WORD_NUMBER.finditer(text or ""):
        scale: Optional[Decimal] = (
            SCALES["billions"]
            if match.group(2)
            else SCALES["millions"] if match.group(3) else SCALES["thousands"]
        )
        number = _spelled(match.group(1))
        if number is not None:
            out.append((match.start(), match.end(), number, scale))
    # The spelled-out form is rare: a cheap test for its ending first.
    spelled = (
        _WORD_PERCENT.finditer(text) if text and _PERCENT_AFTER.search(text) else ()
    )
    for match in spelled:
        out.append(
            (
                match.start(),
                match.end(),
                Decimal(_PERCENT_WORDS[match.group(1).lower()]),
                _PERCENT,
            )
        )
    for match in _NUMBER.finditer(text or ""):
        try:
            number = Decimal(match.group().replace(",", ""))
        except InvalidOperation:
            continue
        suffix = _SUFFIX.match(text, match.end())
        if (
            suffix is None
            and _YEAR.fullmatch(match.group())
            and text[max(0, match.start() - 1) : match.start()] not in _MONEY
        ):
            # "above 2025 operating income": a year, not an amount.
            continue
        scale = None
        if suffix:
            scale = (
                SCALES["billions"]
                if suffix.group(1)
                else (
                    SCALES["millions"]
                    if suffix.group(2)
                    else (
                        SCALES["thousands"]
                        if suffix.group(3)
                        else SCALES["trillions"] if suffix.group(5) else _PERCENT
                    )
                )
            )
        out.append((match.start(), match.end(), number, scale))
    return sorted(out, key=lambda span: span[0])


def scaled_numbers(text: str) -> list[tuple[Decimal, Optional[Decimal]]]:
    """Each number of ``text`` with the scale printed after it, if any."""
    return [(number, scale) for _, _, number, scale in number_spans(text)]


def _close(a: Decimal, b: Decimal) -> bool:
    return abs(a - b) <= max(Decimal("0.005") * abs(b), Decimal("0.0001"))


def value_in_units(
    value: Decimal, scale: str, quote: str, percent: bool = False
) -> Optional[Decimal]:
    """``value`` in units as the quote prints it, or None when it does not.

    A model is unreliable about scale: for "97 billion hours" it may answer
    97 "billions", 97,000 "millions" or 97,000,000,000 "billions". The quote
    is not: a number printed with its own scale is that many units. So a
    scaled number matches when the model's digits equal it at *any* scale,
    and the value returned is the quote's. A bare number must be the value
    as the model gave it, at the scale the model stated. A percentage in the
    quote is only ever a percent KPI's value, and a percent KPI's value is
    never an amount ("revenue of $51.1B, or growth of 13%").
    """
    found = locate(value, scale, quote, percent)
    return found[1] if found else None


def locate(
    value: Decimal, scale: str, quote: str, percent: bool = False
) -> Optional[tuple[int, Decimal]]:
    """Where in the quote ``value`` is printed, and its value in units.

    The rules are :func:`value_in_units`'s; the position is the number's
    first character. A number printed exactly as the value wins over one
    within rounding of it: in "57.9 percent and non-GAAP gross margin was
    58.1 percent", 58.1 is the second number, not the first.
    """
    # A figure in millions or billions is the number printed with its scale
    # before a bare one: in "In Q3, ... over 3 billion hours", 3 billion is
    # not the 3 of Q3.
    scaled_first = not percent and SCALES.get(scale, Decimal(1)) != 1
    for exact in (True, False):
        for scaled in (True, False) if scaled_first else (None,):
            found = _locate(value, scale, quote, percent, exact, scaled)
            if found:
                return found
    return None


#: A number printed as a decade ("mid-60s", "high 40s"), and one in cents.
_DECADE = re.compile(r"[’']?s\b")
_CENTS = re.compile(r"\s?(?:cents?\b|¢)", re.I)
#: A digit that is part of a period's name: "Q1", "H2", "FY26", and both
#: numbers of "3Q24" and "2H25".
_IN_PERIOD = re.compile(r"(?:\b[QH]|\bFY|\bCY|\b[1-4][QH])$")
_PERIOD_AFTER = re.compile(r"[QH](?:\d{2}|[1-4])?\b|FY\b")
_CENT = Decimal("0.01")


def in_period_name(text: str, start: int, end: int) -> bool:
    """Whether the number at ``text[start:end]`` is part of a period's name."""
    return bool(
        _IN_PERIOD.search(text[max(0, start - 2) : start])
        or _PERIOD_AFTER.match(text, end)
    )


def locate_near(
    value: Decimal,
    scale: str,
    quote: str,
    percent: bool,
    mentions: Sequence[tuple[int, int]] = (),
) -> Optional[tuple[int, Decimal]]:
    """:func:`locate`, choosing among the prints of ``value`` the one nearest
    a mention of its KPI (``mentions``, spans of the quote), the first on a
    tie and with no mention.

    "Net sales (cc) Increase 3.5% to 4.5% ... Capital expenditures
    Approximately 3.5% of net sales" prints capital expenditures' 3.5 second,
    and "12% growth in revenue and 12% growth in operating income" revenue's
    12 first. Every check of a proposal and the verifier read the same print.
    """
    scaled_first = not percent and SCALES.get(scale, Decimal(1)) != 1
    for exact in (True, False):
        for scaled in (True, False) if scaled_first else (None,):
            hits = list(_hits(value, scale, quote, percent, exact, scaled))
            if hits:
                return min(hits, key=lambda h: _gap(h[0], h[2], mentions))[:2]
    return None


def _gap(start: int, end: int, mentions: Sequence[tuple[int, int]]) -> int:
    """How many characters separate ``text[start:end]`` from the nearest
    mention: 0 inside or touching one, 0 with no mention at all."""
    if not mentions:
        return 0
    return min(max(0, m_start - end, start - m_end) for m_start, m_end in mentions)


def _locate(
    value: Decimal,
    scale: str,
    quote: str,
    percent: bool,
    exact: bool,
    scaled: Optional[bool] = None,
) -> Optional[tuple[int, Decimal]]:
    for start, units, _ in _hits(value, scale, quote, percent, exact, scaled):
        return start, units
    return None


def _hits(
    value: Decimal,
    scale: str,
    quote: str,
    percent: bool,
    exact: bool,
    scaled: Optional[bool] = None,
) -> Iterator[tuple[int, Decimal, int]]:
    """Every print of ``value`` in the quote: its start, value in units, end."""

    def near(a: Decimal, b: Decimal) -> bool:
        return a == b if exact else _close(a, b)

    sign = -1 if value < 0 else 1
    for start, end, number, printed_scale in number_spans(quote):
        if _DECADE.match(quote, end):
            # "Annual operating margin: Mid-60s": a decade, not 60.
            continue
        if number == 0 and not (percent and printed_scale is _PERCENT):
            # A bare 0 is no figure; "0%" is one: Alphabet's effective tax
            # rate "was 11% and 0% ... for the quarters ended December 31,
            # 2018 and 2019".
            continue
        if in_period_name(quote, start, end):
            # "Q1 gross margin ... will decrease roughly 1 point": the 1 of
            # Q1 names the period, it is no figure.
            continue
        if (
            printed_scale is None
            and _CENTS.match(quote, end)
            and quote[max(0, start - 1) : start] not in _MONEY
        ):
            # "adjusted EPS of approximately 60 cents per share" is $0.60;
            # "$0.37 cents" is $0.37 with a stray word.
            printed_scale = _CENT
        if scaled is not None and scaled != (
            printed_scale is not None and printed_scale is not _PERCENT
        ):
            continue
        is_percent = printed_scale is _PERCENT
        if is_percent != percent and printed_scale is not None:
            continue
        if printed_scale is None or is_percent:
            if near(abs(value), number):
                multiplier = Decimal(1) if percent else SCALES.get(scale, Decimal(1))
                yield start, value * multiplier, end
            continue
        printed = number * printed_scale
        if any(near(abs(value) * m, printed) for m in SCALES.values()):
            yield start, sign * printed, end


def number_in_quote(
    value: Decimal, scale: str, quote: str, percent: bool = False
) -> bool:
    """:func:`value_in_units` finds ``value`` in the quote."""
    return value_in_units(value, scale, quote, percent) is not None


#: The small words every sentence has and a table's labels do not.
_SMALL_WORDS = frozenset(
    "the a an of to in on for at by from with and or we our us was were is are "
    "has have had that which this these its their be been than over during "
    "while will would expect it".split()
)


_RECONCILIATION = re.compile(r"\b(?:add|less|plus|deduct|minus):", re.I)
#: Numbers in a row, with no small word between them, that make a table.
_TABLE_RUN = 4
#: The most tokens a bullet set as a bare label and figures has.
_SHORT_BULLET = 16
#: A token that names a period: "Q2", "H1", "2011", "FY2014", "Q3'26", and
#: Moody's "2Q18".
PERIOD = re.compile(
    r"Q[1-4]|H[12]|(?:FY|CY)?(?:19|20)\d\d|(?:Q[1-4]|H[12]|FY|CY)['’]?\d\d|"
    r"[1-4][QH]['’]?\d\d",
    re.I,
)


_MONTH = re.compile(
    r"(?:jan|feb|mar|apr|may|jun|jul|aug|sep|sept|oct|nov|dec)[a-z]*\.?$", re.I
)


def _date_tokens(tokens: Sequence[str]) -> set[int]:
    """The positions of a date's day and year: "May 2, 2010", "Sept. 30"."""
    found: set[int] = set()
    for at, token in enumerate(tokens[:-1]):
        if not _MONTH.fullmatch(token):
            continue
        after = tokens[at + 1].strip(".,;:()")
        if re.fullmatch(r"\d{1,2}|(?:19|20)\d\d", after):
            found.add(at + 1)
            if len(after) <= 2 and at + 2 < len(tokens):
                if re.fullmatch(r"(?:19|20)\d\d", tokens[at + 2].strip(".,;:()")):
                    found.add(at + 2)
    return found


@lru_cache(maxsize=4096)
def is_prose(quote: str) -> bool:
    """A sentence, not rows lifted from a table.

    A transcript PDF can carry a page of consensus estimates, and a row of it
    ("Normalized 0.82 0.87 0.73 0.67 3.59") quotes exactly but says nothing
    about which number is what; a statement flattened into text ("Revenue $
    37,683,871 Operating Expenses 25,075,664 Operating Profit $ 12,608,207
    Operating Margin 33.5 %") has a label for every number and still no
    sentence, whatever footnote is stuck to its end. Prose has four words or
    more, more words than numbers, the small words of a sentence (at least
    one in eight), and never four numbers in a row without one, or the end
    of a clause, between them.
    """
    tokens = (quote or "").split()
    words = [t for t in tokens if re.search(r"[A-Za-z]{2,}", t)]
    numbers = [t for t in tokens if _NUMBER.search(t) and t not in words]
    # A period ("Q2 2011", "FY2014", "Q3'26") names when, not how much: "•
    # Q2 2011 net sales of EUR 1,529 million versus Q1 2011 net sales of EUR
    # 1,452 million" has two figures, not six. A run of them is still a
    # table's header row.
    figures = [t for t in numbers if not PERIOD.fullmatch(t.strip(".,;:()[]\"'"))]
    bullet = (quote or "").lstrip()[:1] in BULLETS
    # A bullet under a heading may be a figure and a word or two: "•
    # $418 million in revenue." beneath "For Q4 2021, we expect:".
    if len(words) < (2 if bullet else 4) or len(figures) > len(words) / 2:
        return False
    if len(numbers) >= 3 and _RECONCILIATION.search(quote or ""):
        # "Net income $ 1,128,012 Add: stock-based compensation 318,889":
        # the lines of a reconciliation table.
        return False
    small = run = 0
    counted = set(numbers)
    dated = _date_tokens(tokens)
    for at, token in enumerate(tokens):
        if at in dated:
            # "for the first quarter of fiscal 2011 ended May 2, 2010, up 2
            # percent": a date's day and year are no figures of a table.
            continue
        if token.strip(".,;:()\"'").lower() in _SMALL_WORDS:
            small += 1
            run = 0
        elif token in counted:
            run += 1
            if run >= _TABLE_RUN:
                return False
            if token.endswith(";"):
                run = 0
        elif token[-1] in ",;":
            # A word that ends a clause: a headline's figures are set apart
            # by commas ("Revenue of $363 Million, Up 57%; Adjusted Net
            # Revenue of $356 Million, Up 50%"), a table's cells by nothing.
            run = 0
    if small >= max(1, len(words) // 8):
        return True
    # A short bullet is set as a label and its figures, with no small word:
    # "• AMD revenue $6.57 billion, flat year-over-year", "• Annual
    # operating margin: About 60%".
    return bullet and len(tokens) <= _SHORT_BULLET and len(numbers) <= 3


def grounded(
    quote: str,
    document: str,
    values: Iterable[Optional[Decimal]],
    scale: str,
    percent: bool = False,
    listed: bool = False,
) -> Optional[str]:
    """None when grounded, else why not.

    ``listed`` is a line of a guidance list ("Operating margin 37% to 39%"
    under "Outlook"), which has no verb and is still a sentence of the
    document.
    """
    if not listed and not is_prose(quote):
        return "quote is not a sentence"
    if not quote_in_document(quote, document):
        return "quote not found in the document"
    for value in values:
        if value is not None and not number_in_quote(value, scale, quote, percent):
            return f"{value} not printed in the quote"
    return None
