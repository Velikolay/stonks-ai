"""What one source shows of a split, in the form every source shares.

Each ingestion pipeline contributes its own evidence, from its own data
only:

- the filings (:func:`from_filings`): reprints in later 10-Qs and 10-Ks,
  from the company's first XBRL filing on;
- the documents (:func:`from_documents`): reprints in the earnings releases'
  tables, which reach back to the first release stored, and the sentences
  that state a split, which give its quote and often its date.

:mod:`filings.splits.resolve` merges them. The statements read the filings'
evidence alone (with the overrides), so a document never changes a
financial figure; the KPI charts read every source.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, timedelta
from fractions import Fraction
from typing import Callable, Optional, Sequence

from .reprints import Proposal, quote
from .text import Mention, dates_after, first_day

FILINGS = "filings"
RELEASES = "releases"
TEXT = "text"


@dataclass(frozen=True)
class Evidence:
    """One source's split: its ratio, and the window or date it allows."""

    company_id: int
    #: ``filings``, ``releases``, ``text`` or ``releases+text``.
    source: str
    ratio: Fraction
    #: The last print on the old count and the first on the new; none for a
    #: split found in text alone.
    after: Optional[date]
    by: Optional[date]
    #: The day a sentence gives the split, inside the window where there is
    #: one; else the month a sentence gives, first and last day.
    stated: Optional[date]
    month: Optional[tuple[date, date]]
    #: The first and the last publication of a sentence that states it.
    first_published: Optional[date]
    last_published: Optional[date]
    is_confirmed: bool
    #: How many reprints and how many periods show it.
    reprints: int
    periods: int
    source_url: str
    quote: str

    @property
    def new_shares(self) -> int:
        return self.ratio.numerator

    @property
    def old_shares(self) -> int:
        return self.ratio.denominator

    @property
    def has_window(self) -> bool:
        return self.after is not None and self.by is not None

    def dates_after(self, day: date) -> bool:
        return dates_after(self.stated, self.month, day)

    def allows(self, day: date) -> bool:
        """Whether a split on ``day`` is this one: inside the window, or with
        none, on the day or in the month a sentence gives."""
        if self.after is not None and self.by is not None:
            return self.after < day <= self.by
        if self.stated is not None and self.stated == day:
            return True
        return self.month is not None and self.month[0] <= day <= self.month[1]

    def starts(self) -> Optional[date]:
        """The earliest day the split could be."""
        if self.after is not None:
            return self.after + timedelta(days=1)
        return first_day(self.stated, self.month)


def from_filings(
    proposals: Sequence[Proposal], url_of: Callable[[int], str]
) -> list[Evidence]:
    """The filings' reprints, one record per proposal; ``url_of`` gives a
    filing's URL by id."""
    out = []
    for p in proposals:
        quoted = p.best_evidence()
        out.append(
            Evidence(
                company_id=p.company_id,
                source=FILINGS,
                ratio=p.ratio,
                after=p.old_filed,
                by=p.new_filed,
                stated=None,
                month=None,
                first_published=None,
                last_published=None,
                is_confirmed=p.is_confirmed,
                reprints=len(p.evidence),
                periods=len(p.periods),
                source_url=url_of(quoted.later.filing_id),
                quote=quote(p),
            )
        )
    return out


# --- Documents: the releases' reprints and the sentences, merged ------------

#: How far a sentence may be published from the releases' window and still
#: state the same split: an announcement precedes it by weeks, and the
#: releases of the next year repeat it.
MENTION_BEFORE = timedelta(days=120)
MENTION_AFTER = timedelta(days=400)
#: How long before its document a split found in text alone may be: a
#: release restates the year before, while a list of every split since the
#: company listed ("2-for-1 stock splits in May 1994, November 1996, ...")
#: is history.
TEXT_REACH = timedelta(days=366)


@dataclass
class _DocumentSplit:
    company_id: int
    ratio: Fraction
    releases: Optional[Proposal] = None
    mentions: list[Mention] = field(default_factory=list)

    def dated(self) -> Optional[Mention]:
        """The earliest sentence whose day the releases' window allows."""
        r = self.releases
        dated = [
            m
            for m in self.mentions
            if m.effective is not None
            and (r is None or m.within(r.old_filed, r.new_filed))
        ]
        return min(dated, key=lambda m: m.published) if dated else None

    def month(self) -> Optional[tuple[date, date]]:
        r = self.releases
        months = [
            m.month
            for m in self.mentions
            if m.month is not None and (r is None or m.within(r.old_filed, r.new_filed))
        ]
        return min(months) if months else None

    def evidence(self, url_of: Callable[[int], str]) -> Evidence:
        r = self.releases
        dated = self.dated()
        if dated is not None:
            quoted: Optional[Mention] = dated
        elif self.mentions:
            after = r.old_filed if r is not None else date.min
            later = [m for m in self.mentions if m.published > after]
            quoted = min(later or self.mentions, key=lambda m: m.published)
        else:
            quoted = None
        if quoted is not None:
            url, text = quoted.url, quoted.quote
        else:
            assert r is not None
            url, text = url_of(r.best_evidence().later.filing_id), quote(r)
        published = [m.published for m in self.mentions]
        return Evidence(
            company_id=self.company_id,
            source="+".join(
                s
                for s, has in ((RELEASES, r is not None), (TEXT, self.mentions))
                if has
            ),
            ratio=self.ratio,
            after=r.old_filed if r is not None else None,
            by=r.new_filed if r is not None else None,
            stated=dated.effective if dated is not None else None,
            month=None if dated is not None else self.month(),
            first_published=min(published) if published else None,
            last_published=max(published) if published else None,
            # A reprint shows it, or, with none to compare, its own sentence.
            is_confirmed=r.is_confirmed if r is not None else bool(self.mentions),
            reprints=len(r.evidence) if r is not None else 0,
            periods=len(r.periods) if r is not None else 0,
            source_url=url,
            quote=text,
        )


def from_documents(
    releases: Sequence[Proposal],
    mentions: Sequence[Mention],
    url_of: Callable[[int], str],
) -> list[Evidence]:
    """The releases' reprints and the sentences, one record per split;
    ``url_of`` gives a document's URL by id.

    A sentence joins the releases' split of its ratio whose window meets the
    day or month it gives, or that was published near it. Its day is the
    split's only inside the window, since a sentence may date the
    announcement ("On January 30, 2024, we announced ... a 3-for-1 forward
    split"). Sentences no window takes are splits of their own where they
    give a day or month within :data:`TEXT_REACH` before their document:
    Microsoft's February 2003 split predates every release stored.
    """
    splits = [_DocumentSplit(r.company_id, r.ratio, releases=r) for r in releases]
    loose: list[Mention] = []
    for m in mentions:
        home = next(
            (
                s
                for s in splits
                if s.company_id == m.company_id
                and s.ratio == m.ratio
                and s.releases is not None
                and (
                    m.within(s.releases.old_filed, s.releases.new_filed)
                    or (
                        not m.dates_after(s.releases.new_filed)
                        and s.releases.old_filed - MENTION_BEFORE
                        < m.published
                        <= s.releases.new_filed + MENTION_AFTER
                    )
                )
            ),
            None,
        )
        if home is not None:
            home.mentions.append(m)
        else:
            loose.append(m)
    by_text: dict[tuple, _DocumentSplit] = {}
    for m in loose:
        span = m.month or ((m.effective, m.effective) if m.effective else None)
        if span is None or span[1] < m.published - TEXT_REACH:
            continue
        key = (m.company_id, m.ratio, span[0].year, span[0].month)
        by_text.setdefault(key, _DocumentSplit(m.company_id, m.ratio)).mentions.append(
            m
        )
    splits.extend(by_text.values())
    return sorted(
        (s.evidence(url_of) for s in splits),
        key=lambda e: (e.company_id, e.starts() or date.min, e.ratio),
    )
