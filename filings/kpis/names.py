"""How a KPI's label or a sentence names a segment, word for word.

The extractor (:mod:`filings.kpis.proposals`) and the KPI refresh
(:mod:`filings.refresh.stages.kpis.members`) read a segment's names the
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
