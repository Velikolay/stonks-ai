"""How a KPI's label or a sentence names a segment, word for word.

The extractor (:mod:`filings.kpis.proposals`) and the KPI refresh
(:mod:`filings.kpis.stages.members`) read a segment's names the
same way, so a figure the extractor keeps on the company is the one the
refresh reads there.
"""

from __future__ import annotations

import re
from typing import Iterable

_WORD = re.compile(r"[a-z0-9&]+")


def words(text: str) -> list[str]:
    """``text``'s words, case and curly apostrophes aside."""
    return _WORD.findall(text.casefold().replace("’", "'"))


def names_in(label: str, name: str) -> bool:
    """The label names ``name``, word for word: "MA Recurring Revenue Share"
    names MA, "Technology Platform Total Accounts" the Technology Platform."""
    have, wanted = words(label), words(name)
    n = len(wanted)
    return bool(wanted) and any(
        have[i : i + n] == wanted for i in range(len(have) - n + 1)
    )


def segment_names(names: Iterable[str], company: str) -> tuple[str, ...]:
    """The names that name a segment and not the company: a name of the
    company's own words alone ("S&P" beside S&P Global's Ratings) names the
    company."""
    own = set(words(company))
    return tuple(n for n in names if not set(words(n)) <= own)


def without_company(name: str, company: str) -> str:
    """``name`` without the company's words, where it holds them and
    something else: "Walmart International" is "International" for Walmart,
    "Walmart U.S." is "U.S."; "" otherwise.

    The rest must have a word of two letters or more, or be an initialism
    ("U.S."), so a name is never cut to a stray letter.
    """
    own = set(words(company))
    if not own or not set(words(name)) & own:
        return ""
    rest = name
    for word in own:
        rest = re.sub(
            rf"(?<![\w']){re.escape(word)}(?:['’]s)?(?![\w'])", " ", rest, flags=re.I
        )
    rest = " ".join(rest.split()).strip(" -&,")
    if rest.casefold() == name.casefold():
        return ""
    long_word = any(len(w) > 1 for w in words(rest))
    initialism = re.fullmatch(r"(?:[A-Z]\.){2,}", rest) is not None
    return rest if long_word or initialism else ""
