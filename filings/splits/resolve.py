"""One list of splits from every source's evidence and the overrides.

Evidence of one ratio and company is one split where the windows overlap,
or where a sentence with no window of its own gives a day or month inside
the filings' window or was published near it. The split takes the
tightest window: the latest print on the old count, the earliest on the
new. Its date is, in order:

1. a pinned override's;
2. a sentence's day, where the window allows it;
3. the first day of a month a sentence gives, or the day after the last
   print on the old count where that is later;
4. the day after the last print on the old count.

The refresh and the KPI charts compare a split's date only with filing and
release dates, so any of these places it as the true date would.

A split applies when a source confirms it (a reprint in a per-share amount
and a share count, or in two periods; a sentence where no reprint can
exist) and no override deletes it. Each split's ``conflict`` names what
diagnostic ``11`` lists:

- :data:`DOCUMENTS_ONLY`: documents alone show it after the company's
  first XBRL filing, where the filings would show it too: a release row
  read on two bases, or a split the filings miss, which a pin gives the
  statements. Not applied.
- :data:`FILINGS_UNCONFIRMED`: the filings show one figure in one period.
  Applied only where documents confirm it.
- :data:`ANNOUNCED`: a sentence gives a day after every document that
  states it. Not applied until a reprint confirms it.
- :data:`PIN_OUTSIDE`, :data:`PIN_UNSUPPORTED`: a pin no source's window
  allows, or after the first XBRL filing with no source behind it. Still
  applied: overrides (``stock-split-overrides.csv``) are a person's word.
- :data:`DELETES_NOTHING`: a delete that matches no split.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date, timedelta
from fractions import Fraction
from typing import Optional, Sequence

from .evidence import FILINGS, MENTION_AFTER, MENTION_BEFORE, TEXT, Evidence

PIN = "pin"
DELETE = "delete"
OVERRIDE = "override"

DOCUMENTS_ONLY = "documents show it, the filings do not"
FILINGS_UNCONFIRMED = "the filings show one figure in one period"
ANNOUNCED = "announced, not yet in effect"
PIN_OUTSIDE = "override outside the evidence"
PIN_UNSUPPORTED = "no source shows it"
DELETES_NOTHING = "override deletes no split"

#: How far from every window an override may be and still name that split,
#: listed as outside the evidence.
OVERRIDE_REACH = timedelta(days=400)


@dataclass(frozen=True)
class Override:
    """A row of ``stock-split-overrides.csv``."""

    id: int
    company_id: int
    effective_date: date
    new_shares: int
    old_shares: int
    action: str = PIN
    source_url: str = ""
    quote: str = ""

    @property
    def ratio(self) -> Fraction:
        return Fraction(self.new_shares, self.old_shares)


@dataclass
class Split:
    """One split, its evidence, and whether the refresh applies it."""

    company_id: int
    ratio: Fraction
    filings: Optional[Evidence] = None
    documents: list[Evidence] = field(default_factory=list)
    override: Optional[Override] = None
    effective_date: Optional[date] = None
    is_applied: bool = False
    conflict: str = ""

    @property
    def evidence(self) -> list[Evidence]:
        return ([self.filings] if self.filings else []) + self.documents

    @property
    def new_shares(self) -> int:
        return self.ratio.numerator

    @property
    def old_shares(self) -> int:
        return self.ratio.denominator

    @property
    def after(self) -> Optional[date]:
        """The last print on the old count, of any source."""
        return max((e.after for e in self.evidence if e.after), default=None)

    @property
    def by(self) -> Optional[date]:
        """The first print on the new count, of any source."""
        return min((e.by for e in self.evidence if e.by), default=None)

    @property
    def is_confirmed(self) -> bool:
        return any(e.is_confirmed for e in self.evidence)

    @property
    def reprints(self) -> int:
        return sum(e.reprints for e in self.evidence)

    @property
    def periods(self) -> int:
        return sum(e.periods for e in self.evidence)

    @property
    def sources(self) -> str:
        names = [e.source for e in self.evidence]
        if self.override is not None:
            names.append(f"{OVERRIDE}:{self.override.action}")
        return "+".join(names)

    def allows(self, day: date) -> bool:
        after, by = self.after, self.by
        if after is not None and by is not None:
            return after < day <= by
        return any(e.allows(day) for e in self.documents)

    def distance(self, day: date) -> timedelta:
        """How far ``day`` is from the window, or from the nearest day or
        month a sentence gives."""
        after, by = self.after, self.by
        if after is not None and by is not None:
            if day <= after:
                return after - day
            return max(day - by, timedelta(0))
        days = [d for e in self.documents for d in (e.stated, *(e.month or ()))]
        return min((abs(day - d) for d in days if d), default=timedelta.max)

    def quoted(self) -> Evidence:
        """The evidence to quote: a sentence first, then the filings' reprint,
        then the releases'; of two alike, the one published first."""

        def rank(e: Evidence) -> tuple:
            return (
                TEXT not in e.source,
                e.source != FILINGS,
                not e.is_confirmed,
                *_order(e),
            )

        return min(self.evidence, key=rank)

    @property
    def source_url(self) -> str:
        if self.override is not None and self.override.source_url:
            return self.override.source_url
        return self.quoted().source_url if self.evidence else ""

    @property
    def quote(self) -> str:
        if self.override is not None and self.override.quote:
            return self.override.quote
        return self.quoted().quote if self.evidence else ""


def _order(e: Evidence) -> tuple:
    """One order for evidence, so no pick follows the order rows arrive in."""
    return (
        e.company_id,
        e.first_published or e.after or date.min,
        e.after or date.min,
        e.by or date.min,
        e.ratio,
        e.source,
        e.source_url,
        e.quote,
    )


def _documents_meet(filings: Evidence, d: Evidence) -> bool:
    """Whether the documents' evidence ``d`` is the split ``filings`` shows."""
    assert filings.after is not None and filings.by is not None
    if d.has_window:
        assert d.after is not None and d.by is not None
        return max(filings.after, d.after) < min(filings.by, d.by)
    if d.stated is not None and filings.allows(d.stated):
        return True
    if d.month is not None and (
        d.month[0] <= filings.by and d.month[1] > filings.after
    ):
        return True
    if d.dates_after(filings.by):
        return False
    published = [p for p in (d.first_published, d.last_published) if p]
    return any(
        filings.after - MENTION_BEFORE < p <= filings.by + MENTION_AFTER
        for p in published
    )


def _effective(split: Split) -> Optional[date]:
    if split.override is not None:
        return split.override.effective_date
    after, by = split.after, split.by
    stated = sorted(
        e.stated
        for e in split.documents
        if e.stated and (after is None or by is None or after < e.stated <= by)
    )
    if stated:
        return stated[0]
    months = sorted(
        e.month
        for e in split.documents
        if e.month and (after is None or by is None or e.month[0] <= by)
    )
    if after is None:
        return months[0][0] if months else None
    if months:
        return max(months[0][0], after + timedelta(days=1))
    return after + timedelta(days=1)


def _judged(split: Split, first_filed: Optional[date]) -> None:
    """Set whether the split applies and the conflict to list."""
    split.effective_date = _effective(split)
    o = split.override
    if o is not None and o.action == DELETE:
        split.is_applied = False
        split.conflict = "" if split.evidence else DELETES_NOTHING
        return
    if o is not None:
        split.is_applied = True
        if not split.evidence:
            xbrl_era = first_filed is not None and o.effective_date > first_filed
            split.conflict = PIN_UNSUPPORTED if xbrl_era else ""
        elif not split.allows(o.effective_date):
            split.conflict = PIN_OUTSIDE
        return
    starts = min((d for d in (e.starts() for e in split.evidence) if d), default=None)
    announced = (
        not any(e.has_window for e in split.evidence)
        and split.effective_date is not None
        and all(
            e.last_published is not None and split.effective_date > e.last_published
            for e in split.documents
        )
    )
    if announced:
        split.is_applied, split.conflict = False, ANNOUNCED
    elif (
        split.filings is None
        and first_filed is not None
        and starts is not None
        and starts > first_filed
    ):
        split.is_applied = False
        split.conflict = DOCUMENTS_ONLY if split.is_confirmed else ""
    elif split.filings is not None and not split.filings.is_confirmed:
        # The filings show it once: listed, so a reader opens the filing and
        # pins it or leaves it. Where documents confirm it the KPI charts
        # mark it; the statements, which read the filings alone, need a pin.
        split.is_applied = split.is_confirmed
        split.conflict = FILINGS_UNCONFIRMED
    else:
        split.is_applied = split.is_confirmed


def resolve(
    filings: Sequence[Evidence],
    documents: Sequence[Evidence],
    overrides: Sequence[Override],
    first_filed: Optional[dict[int, date]] = None,
) -> list[Split]:
    """Every split the evidence and the overrides show, judged.

    ``first_filed`` is each company's first XBRL filing, before which the
    filings cannot show a split.
    """
    firsts = first_filed or {}
    splits = [
        Split(e.company_id, e.ratio, filings=e) for e in sorted(filings, key=_order)
    ]
    for d in sorted(documents, key=_order):
        home = next(
            (
                s
                for s in splits
                if s.filings is not None
                and s.company_id == d.company_id
                and s.ratio == d.ratio
                and _documents_meet(s.filings, d)
            ),
            None,
        )
        if home is not None:
            home.documents.append(d)
        else:
            splits.append(Split(d.company_id, d.ratio, documents=[d]))
    for o in sorted(overrides, key=lambda o: (o.company_id, o.effective_date, o.id)):
        candidates = [
            s
            for s in splits
            if s.company_id == o.company_id
            and s.ratio == o.ratio
            and s.override is None
        ]
        home = next((s for s in candidates if s.allows(o.effective_date)), None)
        if home is None:
            near = [
                s for s in candidates if s.distance(o.effective_date) <= OVERRIDE_REACH
            ]
            day = o.effective_date
            home = min(near, key=lambda s: s.distance(day)) if near else None
        if home is not None:
            home.override = o
        else:
            splits.append(Split(o.company_id, o.ratio, override=o))
    for s in splits:
        _judged(s, firsts.get(s.company_id))
    return sorted(
        splits,
        key=lambda s: (s.company_id, s.effective_date or date.min, s.ratio),
    )
