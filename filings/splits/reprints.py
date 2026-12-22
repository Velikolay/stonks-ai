"""Find stock splits in the filings: a later filing reprints a period's
per-share amounts and share counts at a split ratio.

A filing restates every per-share amount and share count for a split
effective before it is filed (:mod:`filings.refresh.rules.splits`), and each
10-Q and 10-K reprints a period an earlier filing printed: the same quarter a
year back, the prior year. So a split shows as two prints of one period, in
filings on either side of it, whose ratio is the split's: Apple's fiscal 2013
diluted EPS was 39.75 in its fiscal 2013 10-K and 5.68 in its fiscal 2014
10-K, after the June 2014 7-for-1 split, and its diluted shares 931 and 6,522
million. A share count that only jumps between two filings is no evidence on
its own: Palantir's diluted count nearly doubled in 2021 with its listing,
SoFi's with its merger, and neither was reprinted.

A pair of prints only shows that the split took effect after the earlier
filing and by the later one. The filings between them narrow it: one that
reprints an old-count filing's figures unchanged is on the old count, and
one that reprints them at the ratio is on the new. A proposal is the split's
ratio and the last filing on the old count and the first on the new, which
is all the refresh compares a split's date with. The date itself, which
places the split on the KPI charts, is in the announcement.

Per-share amounts are read on every member as well as the line, since a
filer may print EPS only by class of stock (Visa), and a split may touch one
class only (Visa's fiscal 2015 split of Class A). An undimensioned per-share
amount that is the sum of its classes is not a print (edgartools totals
them: Alphabet's 2017 diluted EPS reads 72.00, four classes of 18.00).
"""

from __future__ import annotations

import re
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from fractions import Fraction
from typing import Iterable, Optional, Sequence

from ..parsers.sec_xbrl.concepts import SHARE_CLASS_AXES, local_name

#: The concepts a split restates, by local name in any namespace: basic and
#: diluted EPS (``us-gaap:EarningsPerShareDiluted``, IFRS's
#: ``ifrs-full:DilutedEarningsLossPerShare``) and weighted share counts
#: (Tesla's ``tsla:WeightedAverageNumberOfSharesOutstandingBasicAndDilutedOne``,
#: IFRS's ``ifrs-full:AdjustedWeightedAverageShares``). EPS from continuing
#: or discontinued operations is left out: small, and summed across share
#: classes where only the line is tagged (Alphabet's 2014 discontinued
#: operations reprinted at four times their value in 2015). So is a part of
#: a count, the dilutive shares alone.
PER_SHARE_CONCEPT = re.compile(
    r"(?i)^(EarningsPerShare(Basic|Diluted|BasicAndDiluted)|"
    r"(Basic|Diluted|BasicAndDiluted)EarningsLossPerShare)$"
)
SHARE_COUNT_CONCEPT = re.compile(r"(?i)^(Adjusted)?WeightedAverage\w*Shares?\w*$")
PARTIAL_CONCEPT = re.compile(r"(?i)Adjustment|Incremental|Effect|Antidilut|Abstract$")


def is_split_concept(concept: str) -> bool:
    """Whether a split restates ``concept``'s figures."""
    name = local_name(concept)
    if PARTIAL_CONCEPT.search(name):
        return False
    return bool(PER_SHARE_CONCEPT.search(name) or SHARE_COUNT_CONCEPT.search(name))


def is_eps_concept(concept: str) -> bool:
    """Whether ``concept`` is basic or diluted EPS, as against a share count."""
    name = local_name(concept)
    return bool(PER_SHARE_CONCEPT.search(name)) and not SHARE_COUNT_CONCEPT.search(name)


_SHARE_CLASS = re.compile(SHARE_CLASS_AXES)

#: A per-share amount is printed to the cent.
CENT = Decimal("0.01")
#: Beyond rounding, a reprint may differ by this share and still be the same
#: figure on another count: a count recomputed after the split.
SLACK = Decimal("0.005")
#: Ratios closer to 1 than this are not read as splits: a stock dividend of
#: 5% cannot be told from a restatement.
MIN_RATIO = Fraction(5, 4)
#: The widest ratio read, either way: reverse splits of 1-for-200 are common
#: among small filers, while a count in thousands beside one in shares
#: (NVIDIA's early 10-Qs) reads 1,000 and is no split.
MAX_RATIO = Fraction(250)
#: Denominators a forward split's ratio may have: 3-for-2, 5-for-4. A
#: reverse split is always 1 for a whole number.
DENOMINATORS = (1, 2, 3, 4)
#: The largest numerator a fractional ratio has: 5-for-2 is a split, and
#: 401-for-2 beside 200-for-1 is a count rounded too coarsely to tell.
MAX_FRACTIONAL = 20


@dataclass(frozen=True)
class Print:
    """One filing's figure for one period of one line."""

    company_id: int
    filing_id: int
    filed: date
    concept: str
    axis: str
    member: str
    #: ``Q`` for a quarter, ``YTD`` for a year or year to date.
    period: str
    period_end: date
    value: Decimal

    @property
    def is_per_share(self) -> bool:
        return is_eps_concept(self.concept)

    @property
    def slot(self) -> tuple:
        return (
            self.company_id,
            self.concept,
            self.axis,
            self.member,
            self.period,
            self.period_end,
        )


@dataclass(frozen=True)
class Reprint:
    """Two filings' prints of one slot; ``ratio`` is the new shares per old
    share that turn the earlier into the later, 1 where they agree."""

    earlier: Print
    later: Print
    ratio: Fraction


@dataclass
class Proposal:
    """A split the reprints show, between two filings."""

    company_id: int
    ratio: Fraction
    #: The last filing on the old count and the first on the new.
    old_filing_id: int
    old_filed: date
    new_filing_id: int
    new_filed: date
    evidence: list[Reprint] = field(default_factory=list)
    #: A share count the same two filings print at one value: no split
    #: moved it (``detect``).
    contradicted: bool = False

    @property
    def periods(self) -> set[date]:
        return {r.later.period_end for r in self.evidence}

    @property
    def is_confirmed(self) -> bool:
        """Both a per-share amount and a share count moved, or one of them
        in two periods: a restatement that happens to land on a ratio moves
        one figure once. Never where a share count stood still between the
        same two filings."""
        kinds = {r.later.is_per_share for r in self.evidence}
        return not self.contradicted and (len(kinds) == 2 or len(self.periods) >= 2)

    def best_evidence(self) -> Reprint:
        """The reprint to quote: one by the first filing on the new count
        where there is one, diluted EPS on the line, else any per-share
        amount, else a share count; the latest period first."""

        def rank(r: Reprint) -> tuple:
            name = local_name(r.later.concept)
            return (
                r.later.filing_id != self.new_filing_id,
                r.later.member != "",
                name != "EarningsPerShareDiluted",
                not r.later.is_per_share,
                -r.later.period_end.toordinal(),
            )

        return min(self.evidence, key=rank)


def _unit(value: Decimal) -> Decimal:
    """The rounding unit of a share count: the largest power of ten up to a
    million that divides it."""
    unit = Decimal(1)
    while unit < Decimal(10**6) and value % (unit * 10) == 0:
        unit *= 10
    return unit


def _agrees(
    old: Decimal, new: Decimal, ratio: Fraction, per_share: bool, slack: bool = True
) -> bool:
    """Whether ``new`` is ``old`` on a count ``ratio`` times as large, within
    the rounding of both prints, and with ``slack`` within :data:`SLACK`."""
    r = Decimal(ratio.numerator) / Decimal(ratio.denominator)
    if per_share:
        # old = new * r; each printed to the cent.
        expected, actual = new * r, old
        tolerance = CENT / 2 * (1 + r)
    else:
        # new = old * r; each rounded to its own unit.
        expected, actual = old * r, new
        tolerance = _unit(abs(old)) / 2 * r + _unit(abs(new)) / 2
    if slack:
        tolerance = max(tolerance, SLACK * abs(actual))
    return abs(expected - actual) <= tolerance


def split_ratio(earlier: Print, later: Print) -> Optional[Fraction]:
    """New shares per old share that turn ``earlier`` into ``later``: 1 where
    they agree, a split's ratio where exactly one fits, else None.

    A small amount printed to the cent fits several ratios and shows none:
    Tesla's first-quarter 2020 EPS, 0.09 as filed and 0.02 after its 5-for-1
    split, is as near 4-for-1. Which ratios fit is first judged on the
    prints' rounding alone, and only where none does with :data:`SLACK`:
    the slack is 0.5%, the distance between 1-for-200 and 1-for-201, so a
    share count printed to the share would otherwise fit both."""
    old, new = earlier.value, later.value
    per_share = earlier.is_per_share
    if old == 0 or new == 0 or (old > 0) != (new > 0):
        return None
    if _agrees(old, new, Fraction(1), per_share):
        return Fraction(1)
    observed = Fraction(old / new) if per_share else Fraction(new / old)
    reverse = observed < 1
    if reverse:
        observed = 1 / observed
    if observed < MIN_RATIO * Fraction(99, 100) or observed > MAX_RATIO:
        return None
    candidates = []
    for q in DENOMINATORS:
        middle = round(observed * q)
        for p in (middle - 1, middle, middle + 1):
            candidate = Fraction(p, q)
            if candidate.denominator != q or candidate < MIN_RATIO:
                continue
            if q > 1 and (reverse or p > MAX_FRACTIONAL):
                # 3-for-2 is a split; 401-for-2 is a count rounded to
                # millions, and a reverse split is 1 for a whole number:
                # 4-for-5 is a row read on two bases (NVIDIA's 2011
                # releases, GAAP and non-GAAP under one label).
                continue
            candidates.append(1 / candidate if reverse else candidate)
    for slack in (False, True):
        fits = {r for r in candidates if _agrees(old, new, r, per_share, slack)}
        if fits:
            return fits.pop() if len(fits) == 1 else None
    return None


def without_summed_per_share(prints: Sequence[Print]) -> list[Print]:
    """Drop an undimensioned per-share print that is the sum of at least two
    share-class members of the same filing, concept and period."""
    members: dict[tuple, list[Decimal]] = defaultdict(list)
    for p in prints:
        if p.is_per_share and p.axis and _SHARE_CLASS.search(p.axis):
            members[(p.filing_id, p.concept, p.period, p.period_end)].append(p.value)

    def summed(p: Print) -> bool:
        if not p.is_per_share or p.axis:
            return False
        values = members.get((p.filing_id, p.concept, p.period, p.period_end), [])
        return len(values) >= 2 and abs(p.value - sum(values)) < Decimal("0.005")

    return [p for p in prints if not summed(p)]


def reprints(prints: Iterable[Print]) -> list[Reprint]:
    """Each print beside the slot's print in the filing before it.

    A filing that prints one slot twice at different values (a quarter and
    a mislabelled year to date) says nothing of that slot and is skipped.
    """
    by_slot: dict[tuple, dict[int, set[Decimal]]] = defaultdict(
        lambda: defaultdict(set)
    )
    first: dict[tuple, Print] = {}
    for p in prints:
        by_slot[p.slot][p.filing_id].add(p.value)
        first.setdefault((p.slot, p.filing_id), p)
    pairs = []
    for slot, filings in by_slot.items():
        ordered = sorted(
            (first[(slot, fid)] for fid, values in filings.items() if len(values) == 1),
            key=lambda p: (p.filed, p.filing_id),
        )
        for earlier, later in zip(ordered, ordered[1:]):
            if earlier.filed == later.filed:
                continue
            ratio = split_ratio(earlier, later)
            if ratio is not None:
                pairs.append(Reprint(earlier, later, ratio))
    return pairs


def _clusters(splits: list[Reprint]) -> list[list[Reprint]]:
    """Group one company's reprints at a ratio whose windows overlap: each
    group's windows share at least a day, which is where its split is."""
    groups: list[tuple[date, date, Fraction, list[Reprint]]] = []
    for r in sorted(splits, key=lambda r: (r.earlier.filed, r.later.filed)):
        for i, (lo, hi, ratio, members) in enumerate(groups):
            new_lo, new_hi = max(lo, r.earlier.filed), min(hi, r.later.filed)
            if ratio == r.ratio and new_lo < new_hi:
                members.append(r)
                groups[i] = (new_lo, new_hi, ratio, members)
                break
        else:
            groups.append((r.earlier.filed, r.later.filed, r.ratio, [r]))
    return [members for _, _, _, members in groups]


def _narrowed(members: list[Reprint], pairs: list[Reprint]) -> tuple[Print, Print]:
    """The last print's filing on the old count and the first on the new.

    Starts from the window every member shares, then reads the company's
    other reprints across its edge: a filing that reprints an old-count
    filing unchanged is old, at the ratio new; one whose figure a new-count
    filing reprints unchanged is new, at the ratio old.
    """
    ratio = members[0].ratio
    old = max((r.earlier for r in members), key=lambda p: p.filed)
    new = min((r.later for r in members), key=lambda p: p.filed)
    changed = True
    while changed:
        changed = False
        for r in pairs:
            if r.ratio not in (Fraction(1), ratio):
                continue
            a, b = r.earlier, r.later
            if a.filed <= old.filed and old.filed < b.filed < new.filed:
                # ``a`` is on the old count, so ``b`` is on its ratio's side.
                if r.ratio == 1:
                    old, changed = b, True
                else:
                    new, changed = b, True
            elif b.filed >= new.filed and old.filed < a.filed < new.filed:
                if r.ratio == 1:
                    new, changed = a, True
                else:
                    old, changed = a, True
    return old, new


def detect(prints: Iterable[Print]) -> list[Proposal]:
    """Every split the reprints show, confirmed or not, by company and date.

    The prints are put in one order first: the window a split is narrowed
    to, and the print it quotes, follow from the order the reprints are
    read in where they disagree, and the order rows arrive in is no reason.
    """
    ordered = sorted(
        prints,
        key=lambda p: (
            p.company_id,
            p.filed,
            p.filing_id,
            p.concept,
            p.axis,
            p.member,
            p.period,
            p.period_end,
            p.value,
        ),
    )
    pairs = reprints(without_summed_per_share(ordered))
    by_company: dict[int, list[Reprint]] = defaultdict(list)
    for r in pairs:
        by_company[r.earlier.company_id].append(r)
    proposals = []
    for company_id, company_pairs in sorted(by_company.items()):
        splits = [r for r in company_pairs if r.ratio != 1]
        # A split restates every share count with the per-share amounts, so
        # a count two filings print alike says they are on one count: a
        # restatement moved their per-share amounts (Microsoft's April 2004
        # release, after SFAS 123, reprinted fiscal 2003's nine months at
        # 0.55 diluted, filed at 0.74, beside basic shares of 10,720 million
        # either way, which read as a 4-for-3 split).
        # Only per-share amounts moved, and a count of the same member stood
        # still: a split of one class leaves the other classes' counts (Visa's
        # 2015 split of Class A, Alphabet's 2014 Class C), and moves its own.
        unmoved = {
            (r.earlier.filing_id, r.later.filing_id, r.later.axis, r.later.member)
            for r in company_pairs
            if r.ratio == 1 and not r.later.is_per_share
        }
        for members in _clusters(splits):
            old, new = _narrowed(members, company_pairs)
            contradicted = all(r.later.is_per_share for r in members) and any(
                (r.earlier.filing_id, r.later.filing_id, r.later.axis, r.later.member)
                in unmoved
                for r in members
            )
            proposals.append(
                Proposal(
                    company_id=company_id,
                    ratio=members[0].ratio,
                    old_filing_id=old.filing_id,
                    old_filed=old.filed,
                    new_filing_id=new.filing_id,
                    new_filed=new.filed,
                    evidence=members,
                    contradicted=contradicted,
                )
            )
    return sorted(
        without_rescaled(proposals), key=lambda p: (p.company_id, p.new_filed)
    )


def _rescales(p: Proposal, q: Proposal) -> bool:
    """Whether ``p``'s ratio is ``q``'s times a power of a thousand."""
    quotient = p.ratio / q.ratio
    if quotient < 1:
        quotient = 1 / quotient
    while quotient > 1 and quotient % 1000 == 0:
        quotient /= 1000
    return quotient == 1 and p.ratio != q.ratio


def without_rescaled(proposals: Sequence[Proposal]) -> list[Proposal]:
    """Drop a proposal of share counts alone whose ratio is another's,
    between overlapping filings, times a power of a thousand: a count read
    at another scale. Alphabet's 2021 releases print shares in thousands
    under a table in millions, so their reprints after its 20-for-1 split
    read 1-for-50."""

    def counts_only(p: Proposal) -> bool:
        return not any(r.later.is_per_share for r in p.evidence)

    def overlap(p: Proposal, q: Proposal) -> bool:
        return max(p.old_filed, q.old_filed) < min(p.new_filed, q.new_filed)

    return [
        p
        for p in proposals
        if not (
            counts_only(p)
            and any(
                q.company_id == p.company_id and overlap(p, q) and _rescales(p, q)
                for q in proposals
                if q is not p
            )
        )
    ]


def quote(proposal: Proposal) -> str:
    """The sentence a proposed row quotes: one reprint, as filed and as
    reprinted."""
    r = proposal.best_evidence()
    what = local_name(r.later.concept)
    member = f" ({local_name(r.later.member)})" if r.later.member else ""
    span = "quarter" if r.later.period == "Q" else "year to date"
    return (
        f"{what}{member} for the {span} ended {r.later.period_end.isoformat()}: "
        f"{r.earlier.value.normalize():f} as filed on {r.earlier.filed.isoformat()}, "
        f"{r.later.value.normalize():f} as reprinted on {r.later.filed.isoformat()}"
    )
