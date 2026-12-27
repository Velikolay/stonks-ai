"""Year-to-date totals reduced to discrete quarters, one series at a time.

A series is one line and member. Its 10-Q amounts are walked in period
order. A YTD figure becomes a quarter by subtracting the amount one quarter
before it (80 to 100 days), or that quarter's own YTD total when the
earlier filing published the quarter beside it. A YTD with no quarter
before it is still a six- or nine-month total and is not shown.

A series that opens on such a YTD can still start with a quarter: when next
year's filing prints the missing quarter as a comparative, that comparative
is added as a backfill row, the opening YTD reduces against it, and the
backfill itself is not shown.

On the cash flow statement a line a 10-Q leaves out was zero in that year
to date, so a line that first appears in the year's second or third 10-Q is
that quarter's amount: Apple's 10-Qs print no debt issuance until the third
quarter of fiscal 2023, whose nine months of 5,228 million are the quarter
(:class:`CashFlowsFiled`). A line that first appears in the 10-K had nine
months of zero, and its Q4 is the year (:func:`annual_openings`).

A prior filing's quarter (see :mod:`...rules.prior_periods`) in the year of
the company's first 10-Q was printed a year later, possibly on another
basis than the year's own filings: Amazon's first-quarter 2010 10-Q
reprinted 2009's operating expenses with cost of sales inside them, 4,645
against the 905 its second-quarter 10-Q implies. Such a quarter is only
kept when its year adds up to the year to date printed beside a later
quarter (:func:`on_own_basis`). Where net income's year does not, the
reprints of that year stand on another basis, and a line with no check of
its own (per-share amounts, a year-to-date series) keeps them only where
next year reprinted its own amounts of the year unchanged.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Iterator, Optional, Sequence, cast

import polars as pl

from filings.core.ids import abs_hash_expr
from filings.core.schemas import DECIMAL

from ...records import ROW, frame_of, grouped, numbered, records
from ...rules.periods import consecutive_quarters, last_quarter_before
from ...rules.prior_periods import is_prior_filing
from ...rules.rounding import reprint_tolerance, reprint_tolerance_of
from ...rules.splits import splits_before
from ...rules.units import is_per_share
from .rows import SERIES, is_non_additive

#: Net income as a total, which adds up across quarters. Income available to
#: common stockholders need not (Meta's 2012 income allocated to
#: participating securities), so its year says nothing of the basis.
TOTAL_NET_INCOME = ("us-gaap:NetIncomeLoss", "us-gaap:ProfitLoss")


# --- Backfilling the quarter before a series opens ---------------------------


@dataclass(slots=True)
class Opening:
    """A 10-Q row, as the search for an opening comparative reads it."""

    series: tuple
    row_nr: int
    id: int
    period_end: date
    period: Optional[str]
    is_abstract: bool
    has_comparative: bool
    comparative_period_end: Optional[date]
    is_prior: bool = False


def opening_comparative(rows: Sequence[Opening]) -> Optional[tuple[int, int]]:
    """``(opening row, source row)`` when a comparative fills the quarter before.

    The series must open on a YTD among the company's own filings. The source
    is the earliest row whose comparative ended one quarter before that
    opening. A prior filing's quarter already there needs no backfill; one
    further back does not open the series (Mastercard's 2009 comprehensive
    income: the first quarter is a prior one, the second-quarter 10-Q left
    it out, and the nine months still reduce against next year's reprint
    of the half year).
    """
    own = [r for r in rows if not r.is_prior]
    if not own:
        return None
    opening = min(own, key=lambda r: (r.period_end, r.is_abstract, r.id))
    if opening.period != "YTD":
        return None
    if any(
        r.is_prior and consecutive_quarters(opening.period_end, r.period_end)
        for r in rows
    ):
        return None
    sources = [
        r
        for r in rows
        if r.has_comparative
        and r.comparative_period_end is not None
        and consecutive_quarters(opening.period_end, r.comparative_period_end)
    ]
    if not sources:
        return None
    source = min(sources, key=lambda r: (r.period_end, r.id))
    return opening.row_nr, source.row_nr


def comparative_backfill(quarters: pl.DataFrame) -> pl.DataFrame:
    """Backfill rows: the opening row, moved to its source's comparative."""
    rows = numbered(quarters).with_columns(
        pl.col("comparative_value").is_not_null().alias("has_comparative"),
        is_prior_filing(pl.col("filing_id")).alias("is_prior"),
    )
    by_series = grouped(records(rows, Opening, key=SERIES), lambda r: r.series)
    found = [p for rs in by_series.values() if (p := opening_comparative(rs))]
    pairs = frame_of(found, {ROW: pl.UInt32, "source": pl.UInt32})
    source = rows.select(
        pl.col(ROW).alias("source"),
        pl.col("filing_id").alias("source_filing_id"),
        pl.col("fiscal_quarter").alias("source_fiscal_quarter"),
        pl.col("period").alias("source_period"),
        pl.col("comparative_value").alias("source_value"),
        pl.col("comparative_period_end").alias("source_period_end"),
    )
    opening = rows.join(pairs, on=ROW).join(source, on="source")
    return opening.with_columns(
        pl.col("source_filing_id").alias("filing_id"),
        abs_hash_expr(
            "quarterly-prior",
            pl.col("company_id"),
            pl.col("statement"),
            pl.col("normalized_label"),
            pl.col("axis"),
            pl.col("member"),
            pl.col("source_period_end"),
        ).alias("id"),
        pl.col("source_fiscal_quarter").alias("fiscal_quarter"),
        pl.col("source_value").alias("value"),
        pl.col("source_period_end").alias("period_end"),
        pl.col("source_period").alias("period"),
        pl.lit(None, pl.Date).alias("comparative_period_end"),
        pl.lit(None, DECIMAL).alias("comparative_value"),
        pl.lit(False).alias("is_abstract"),
        pl.lit(True).alias("is_synthetic"),
        pl.lit("calculated").alias("source_type"),
        pl.lit(True).alias("is_comparative_backfill"),
    ).select(
        quarters.columns
    )  # drops the source and has_comparative columns


# --- Reducing each series ----------------------------------------------------


@dataclass(slots=True)
class Amount:
    """A 10-Q amount of one series, as the reduction reads it."""

    series: tuple
    row_nr: int
    period_end: date
    period: Optional[str]
    value: Optional[Decimal]
    #: The YTD total a published quarter was printed beside, hidden by dedup.
    anchor_value: Optional[Decimal]
    fiscal_quarter: Optional[int]
    #: Period end of the 10-K that closes this amount's fiscal year.
    annual_period_end: Optional[date]
    is_non_additive: bool
    is_per_share: bool
    #: From a prior filing: a comparative printed a year later.
    is_prior: bool
    #: Shares per share before every split by its filing's count
    #: (:func:`...rules.splits.splits_before`): two amounts with the same
    #: one were filed on the same share count.
    share_basis: Decimal = Decimal(1)
    #: Undimensioned net income, whose year shows the reprints' basis.
    is_net_income: bool = False
    #: The same period a year back, as this amount's filing printed it.
    comparative_value: Optional[Decimal] = None
    comparative_period_end: Optional[date] = None
    concept: str = ""
    fiscal_year: Optional[int] = None
    #: The concept of the line this amount rolls up to, if any.
    parent_concept: Optional[str] = None
    #: That line's normalized label.
    parent_label: Optional[str] = None

    @property
    def amount_to_subtract(self) -> Optional[Decimal]:
        """What the next quarter's YTD subtracts: this quarter's own YTD if printed."""
        if self.period == "Q" and self.anchor_value is not None:
            return self.anchor_value
        return self.value

    @property
    def counts_for_q4(self) -> bool:
        """An amount of the quarter just before the 10-K, as nine months.

        A per-share line counts: its nine months divide by one share count,
        which is what Q4 subtracts (:func:`.q4.first_three_quarters`). The
        fourth quarter may run 16 or 17 weeks (Costco's), so the 10-K may
        come up to 17 weeks after it (:func:`...rules.periods.last_quarter_before`).
        """
        return (
            not self.is_non_additive
            and self.annual_period_end is not None
            and last_quarter_before(self.annual_period_end, self.period_end)
        )


@dataclass(slots=True)
class Reduced:
    """One amount as a discrete quarter."""

    row_nr: int
    value: Optional[Decimal]
    #: An unreduced YTD: a six- or nine-month total, not shown as a quarter.
    drop_ytd: bool
    #: The nine months before the 10-K, kept for Q4.
    q3_ytd: Optional[Decimal]
    #: A published Q3 beside its nine-month total: Q4 subtracts that total.
    prefer_ytd_anchor: bool
    #: A prior quarter hidden because the year as filed contradicts it: its
    #: own complete checkpoint misses, or net income's does and nothing of
    #: its own confirms it. A year that moves onto the reprints shows it.
    off_basis: bool = False


@dataclass
class PriorQuarters:
    """What :func:`on_own_basis` decided for one series' prior quarters."""

    #: Shown as no quarter.
    hidden: set[int] = field(default_factory=set)
    #: A prior quarter's value replaced by the year's exact difference.
    exact: dict[int, Decimal] = field(default_factory=dict)
    #: Hidden, and not subtracted by the quarter after it.
    unlinked: set[int] = field(default_factory=set)
    #: Hidden where a complete checkpoint of its own misses.
    contradicted: set[int] = field(default_factory=set)

    @property
    def off_basis(self) -> set[int]:
        """Hidden because the year as filed contradicts it."""
        return self.contradicted | self.unlinked


def _years(ordered: Sequence[Amount]) -> dict[date, list[Amount]]:
    """The amounts that belong to a 10-K's year, by that year's end."""
    # Only amounts with a year end are grouped.
    return grouped(
        [a for a in ordered if a.annual_period_end is not None],
        lambda a: cast(date, a.annual_period_end),
    )


def _checkpoints(
    year: Sequence[Amount],
) -> Iterator[tuple[Amount, Decimal, list[Amount]]]:
    """Each checkpoint of ``year`` with a prior quarter before it: the
    published quarter, its YTD less it, and the amounts before it."""
    for checkpoint in year:
        before = _before_checkpoint(checkpoint)
        earlier = [a for a in year if a.period_end < checkpoint.period_end]
        if before is not None and any(a.is_prior for a in earlier):
            yield checkpoint, before, earlier


def on_own_basis(
    ordered: Sequence[Amount], off_years: frozenset[date] = frozenset()
) -> PriorQuarters:
    """Prior quarters to hide, new values, the hidden ones not to subtract,
    and the hidden ones the year as filed contradicts.

    A prior quarter was printed a year later than the quarters beside it,
    possibly on another basis. Every published quarter printed beside its
    year to date is a checkpoint: the year's earlier quarters must total
    that YTD minus the quarter, within rounding, since Q4 subtracts the
    nine months the same way. When a checkpoint's earlier quarters include a
    prior one and are incomplete or do not add up, one side was restated or
    the line is not additive (Meta's 2012 income allocated to participating
    securities), neither can be told right, and those prior quarters are
    hidden. Uber's 2019 third-quarter 10-Q restated 2018's segments: its
    nine months less the quarter are 448, the first two quarters as the
    earlier 10-Qs reprinted them 748. A year-to-date series needs no check,
    since each YTD subtracts the quarters before it.

    Per-share amounts and share counts do not add up. Their prior quarters
    are hidden where the year's filings straddle a split in
    ``filing_splits``, which puts the reprints on another share count than
    the quarters beside them, and kept as printed otherwise: Visa's fiscal
    2009 first and second quarters, which its fiscal 2010 10-Qs reprint
    beside a third quarter filed on the same count.

    A year that adds up with a single prior quarter before its last
    checkpoint gives that quarter the exact difference, so a reprint
    rounded coarser keeps the year's digits: Mastercard's first-quarter 2010
    10-Q, in millions, reprinted the 2009 quarter's investment income as
    17,000 thousand, which its 2009 10-Qs give as 31,031 - 13,630 = 17,401.

    ``off_years`` are the years net income contradicts
    (:func:`contradicted_years`): their reprints stand on another basis than
    the year as filed. There a flow keeps its prior quarters only when its
    own figures confirm them: a checkpoint adds up, or next year reprinted
    the amounts the year filed at the values filed (Apple's fiscal 2009
    operating cash flow, nine months of 7,049 million either way). Otherwise
    it keeps none, and the quarter after them does not subtract them:
    per-share amounts (Apple's fiscal 2010 10-Qs reprinted
    fiscal 2009's first quarter at 2.50 diluted, restated, where Apple filed
    1.78) and year-to-date series (Apple's cash flow statement, whose nine
    months as filed, 4,039 million, less the first half as restated, 3,875,
    gave a third quarter of 164 against the 1,229 filed). Share counts and
    balances keep theirs.
    """
    decided = PriorQuarters()
    hidden, exact, unlinked = decided.hidden, decided.exact, decided.unlinked
    contradicted = decided.contradicted
    reprints = _reprints(ordered) if off_years else {}
    for year_end, year in _years(ordered).items():
        priors = [a.row_nr for a in year if a.is_prior]
        if not priors:
            continue
        off_basis = year_end in off_years and not _reprinted_as_filed(year, reprints)
        if any(a.is_per_share or (a.is_non_additive and a.period) for a in year):
            if len({a.share_basis for a in year}) > 1:
                hidden.update(priors)
            elif off_basis and any(a.is_per_share for a in year):
                hidden.update(priors)
                unlinked.update(priors)
            continue
        checked: set[int] = set()
        last: Optional[tuple[Decimal, list[Amount]]] = None
        for checkpoint, before, earlier in _checkpoints(year):
            if _adds_up(earlier, checkpoint, before):
                checked.update(a.row_nr for a in earlier if a.is_prior)
            else:
                hidden.update(a.row_nr for a in earlier if a.is_prior)
                if _complete(earlier, checkpoint):
                    contradicted.update(a.row_nr for a in earlier if a.is_prior)
            last = (before, earlier)
        if off_basis and not any(a.is_non_additive for a in year):
            unchecked = {p for p in priors if p not in checked and p not in hidden}
            hidden.update(unchecked)
            unlinked.update(unchecked)
        if last is None:
            continue
        before, earlier = last
        unknown = [a for a in earlier if a.is_prior]
        if (
            len(unknown) == 1
            and unknown[0].row_nr not in hidden
            # An own year to date after the prior quarter already holds it.
            and not any(
                a.period == "YTD" and a.period_end > unknown[0].period_end
                for a in earlier
            )
        ):
            own = [a for a in earlier if not a.is_prior]
            exact[unknown[0].row_nr] = before - _total(own)
    return decided


def _reprints(ordered: Sequence[Amount]) -> dict[tuple, list[Decimal]]:
    """Each period and span a later amount printed as its comparative."""
    printed = grouped(
        [a for a in ordered if a.comparative_value is not None],
        lambda a: (a.comparative_period_end, a.period),
    )
    # Only amounts with a comparative are grouped.
    return {
        k: [cast(Decimal, a.comparative_value) for a in v] for k, v in printed.items()
    }


def _reprinted_as_filed(year: Sequence[Amount], reprints: dict) -> bool:
    """Next year printed the year's own amounts again, each at the value filed."""
    pairs = [
        (a.value, r)
        for a in year
        if not a.is_prior and a.value is not None
        for r in reprints.get((a.period_end, a.period), ())
    ]
    return bool(pairs) and all(
        abs(v - r) <= max(reprint_tolerance_of(r), abs(v) / 1000) for v, r in pairs
    )


def contradicted_years(ordered: Sequence[Amount]) -> set[date]:
    """Years whose quarters, prior ones among them, are all there and miss a checkpoint.

    A year missing a quarter says nothing of its basis.
    """
    return {
        year_end
        for year_end, year in _years(ordered).items()
        for checkpoint, before, earlier in _checkpoints(year)
        if _complete(earlier, checkpoint) and not _adds_up(earlier, checkpoint, before)
    }


def _before_checkpoint(amount: Amount) -> Optional[Decimal]:
    """A published quarter's YTD less the quarter: the year's earlier quarters."""
    if (
        amount.period != "Q"
        or amount.anchor_value is None
        or amount.value is None
        or amount.fiscal_quarter is None
    ):
        return None
    return amount.anchor_value - amount.value


def _complete(earlier: Sequence[Amount], checkpoint: Amount) -> bool:
    """One quarter with a value for each quarter before the checkpoint."""
    return (
        all(a.value is not None for a in earlier)
        and len({a.fiscal_quarter for a in earlier}) == len(earlier)
        and len(earlier) == (checkpoint.fiscal_quarter or 0) - 1
    )


def _total(earlier: Sequence[Amount]) -> Decimal:
    """The year to date that ``earlier`` amounts make, in period order: a
    year to date replaces the total before it, a quarter adds to it."""
    total = Decimal(0)
    for a in sorted(earlier, key=lambda a: a.period_end):
        if a.value is not None:
            total = a.value if a.period == "YTD" else total + a.value
    return total


def _adds_up(earlier: Sequence[Amount], checkpoint: Amount, before: Decimal) -> bool:
    """One amount each before the checkpoint, totalling ``before`` within rounding.

    An own six months stands for its quarters: a Q2 10-Q that tagged only
    the year to date (61) beside a first quarter reprinted at 30 adds up to
    the 93 less 32 a third-quarter 10-Q prints.
    """
    if not _complete(earlier, checkpoint):
        return False
    values = [a.value for a in earlier if a.value is not None]
    printed = [*values, checkpoint.anchor_value, checkpoint.value]
    unit = sum((reprint_tolerance_of(v) for v in printed if v is not None), Decimal(0))
    return abs(_total(earlier) - before) <= max(unit, abs(before) / 1000)


CASH_FLOW = "Cash Flow Statement"
#: The suffix of a line for continuing operations alone, beside its whole.
CONTINUING = "ContinuingOperations"


@dataclass(frozen=True, slots=True)
class CashFlowsFiled:
    """The cash flow statements a company's own 10-Qs and 10-Ks filed, and their lines.

    A line that opens its year at a second or third quarter, or in the
    10-K, is that quarter's amount only where each earlier quarter of the
    year has a stored 10-Q whose cash flow statement left the line out, by
    concept and by label, dedup's duplicates included, and whose total over
    the line adds up to its stored lines within their rounding. Microsoft's
    fiscal 2015 10-Qs print no asset impairments, and its 10-K's 7,498
    million, the Nokia write-down, are the fourth quarter's. The total is
    found by its concept or its label, since filers retag it: Apple's first
    fiscal 2014 10-Q tags its financing total
    ``NetCashProvidedByUsedInFinancingActivities`` and the third
    ``...ContinuingOperations``, and the third prints the May 2014 bond
    issue, 11,960 million, as the quarter's. A 10-Q never
    ingested, a line printed under another caption, or one the parser
    missed says nothing about the quarter: Walmart's fiscal 2019
    second-quarter 10-Q tags the June 2018 bond issue of 15,851 million,
    which was never stored, and its financing total misses by that much.
    Every line the earlier 10-Q printed under that total must be printed
    under it again, by concept or by label, or the new line may be one of
    them renamed: Moody's 2026 second-quarter "Cash received upon business
    divestitures, net of cash transferred", 200, is the third quarter's
    "Cash received upon business divestitures", 200, under another concept.
    Only undimensioned lines: a member a note tags now and then was not
    zero where the note is silent. And no later filing may reprint the
    line, by concept or by label, at an amount other than zero for one of
    those quarters: the 10-Qs then folded it into another line that the
    10-K or a later 10-Q broke it out of, and its year to date is not the
    quarter's. Tesla's 2024 10-Qs print no loss on digital assets, its 10-K
    prints 589 million, and its 2025 10-Qs reprint 2024's first nine
    months of the line; Apple's fiscal 2010 vendor non-trade receivables
    open at its third 10-Q, which next year reprints at 47 million for the
    first quarter.

    A continuing operations line (``...ContinuingOperations``) that opens
    its year at a second or third quarter opens at its whole line's year
    to date instead, where every earlier 10-Q of the year printed the whole
    line and no continuing operations line, and either the later 10-Q
    prints the whole year to date as the continuing part, or the earlier
    10-Qs printed no flow of discontinued operations and the later one
    prints the same comparative a year back for both, so the business it
    discontinued is new: those quarters had none, so the whole was the
    continuing part. A business long held is reclassified for every period
    shown, and a 10-Q before that says nothing (S&P Global's Mobility in
    2026). A balance "including discontinued operations" is no such flow. AMD's operating cash flow from continuing operations starts at
    its 2025 half year, 2,401 million, after the ZT Systems manufacturing
    business went to discontinued operations; its first quarter's 10-Q
    printed 939 as the whole, so the second quarter is 1,462, as AMD
    reported.
    """

    #: Fiscal year -> period ends of the 10-Qs that filed a cash flow statement.
    filed: dict[int, frozenset[date]] = field(default_factory=dict)
    #: (period end, concept or normalized label) of every line printed, in
    #: the 10-Qs and the 10-Ks.
    printed: frozenset[tuple[date, str]] = frozenset()
    #: (period end, concept or normalized label) of every total that adds up.
    balanced: frozenset[tuple[date, str]] = frozenset()
    #: (period end, concept or normalized label of a total) -> (concept,
    #: normalized label) of each line under it.
    sections: dict[tuple[date, str], frozenset[tuple[str, str]]] = field(
        default_factory=dict
    )
    #: (period end, concept) -> the undimensioned amount printed.
    amounts: dict[tuple[date, str], Decimal] = field(default_factory=dict)
    #: (period end, concept) -> its comparative a year back.
    comparatives: dict[tuple[date, str], Decimal] = field(default_factory=dict)
    #: Period ends of the 10-Qs that printed a flow of discontinued operations.
    discontinued: frozenset[date] = frozenset()
    #: (period end, concept or normalized label) of every line a later
    #: filing reprints, as its comparative, at an amount other than zero.
    reprinted: frozenset[tuple[date, str]] = frozenset()

    def _carried_on(self, earlier: date, later: date, total: str) -> bool:
        """Every line under ``total`` in ``earlier``'s 10-Q is under it in
        ``later``'s, but one ``earlier`` prints at zero: it held nothing a
        later line could have taken in (Palantir's assets held for sale, 0
        in its second fiscal 2021 10-Q and folded into other investing
        activities by its 10-K)."""
        now = {name for line in self.sections.get((later, total), ()) for name in line}
        return all(
            concept in now or label in now or self.amounts.get((earlier, concept)) == 0
            for concept, label in self.sections.get((earlier, total), ())
        )

    def _earlier(self, amount: Amount) -> Optional[list[date]]:
        """The period ends of the year's earlier 10-Qs, where every one is
        stored and ``amount`` is an undimensioned cash flow YTD that could
        open its year there, a 10-K's as its fourth; else None."""
        _, statement, _, axis, _ = amount.series
        if (
            statement != CASH_FLOW
            or axis != ""
            or amount.period != "YTD"
            or amount.is_prior
            or amount.fiscal_year is None
            or amount.fiscal_quarter not in (2, 3, 4)
        ):
            return None
        earlier = sorted(
            p for p in self.filed.get(amount.fiscal_year, ()) if p < amount.period_end
        )
        if len(earlier) != amount.fiscal_quarter - 1:
            return None
        return earlier

    def opening(self, amount: Amount) -> Optional[Decimal]:
        """What the year's earlier quarters held of a line that opens its
        year at ``amount``, where the 10-Qs say: 0 for a line they left out
        (:meth:`_left_out`), the whole line for a continuing operations
        line before any discontinued operations; else None."""
        earlier = self._earlier(amount)
        if earlier is None:
            return None
        if self._left_out(amount, earlier):
            return Decimal(0)
        return self._whole_before(amount, earlier)

    def _whole_before(self, amount: Amount, earlier: list[date]) -> Optional[Decimal]:
        """A continuing operations line's whole line in the 10-Q before
        ``amount``, where the year had no discontinued operations before."""
        if not amount.concept.endswith(CONTINUING):
            return None
        whole = amount.concept.removesuffix(CONTINUING)
        if any((p, amount.concept) in self.printed for p in earlier):
            return None
        # The year so far had no discontinued operations' cash where this
        # 10-Q prints the whole as the continuing part. Else the earlier
        # 10-Qs must print none, and none can have existed a year back: a
        # business classified as discontinued is reclassified for every
        # period shown (S&P Global's Mobility in its 2026 third-quarter
        # 10-Q, 347 million of continuing operations against a whole of
        # 734, and 2025's -559 against -6), so a 10-Q before it says
        # nothing, unless the business is new (AMD's ZT Systems: 2024's
        # 1,114 is both).
        key = (amount.period_end, whole)
        none_since = self.amounts.get(key) == amount.value
        new_since = (
            amount.comparative_value is not None
            and self.comparatives.get(key) == amount.comparative_value
            and not any(p in self.discontinued for p in earlier)
        )
        if not (none_since or new_since):
            return None
        return self.amounts.get((earlier[-1], whole))

    def _left_out(self, amount: Amount, earlier: list[date]) -> bool:
        """Whether the line was left out of every earlier 10-Q of its year."""
        _, _, label, _, _ = amount.series
        totals = [t for t in (amount.parent_concept, amount.parent_label) if t]
        if not totals:
            return False
        names = (amount.concept, label)
        return all(
            not any(
                (p, name) in self.printed or (p, name) in self.reprinted
                for name in names
            )
            and any(
                (p, total) in self.balanced
                and self._carried_on(p, amount.period_end, total)
                for total in totals
            )
            for p in earlier
        )


def cash_flows_filed(normalized: pl.DataFrame, tags: pl.DataFrame) -> CashFlowsFiled:
    """:class:`CashFlowsFiled` from the normalized facts and the fiscal tags
    (:func:`.rows.fiscal_tags`) of the company's filings."""
    # The 10-Ks too: a line that opens its year there is checked against the
    # 10-K's sections. ``filed`` counts the 10-Qs alone.
    own_filings = tags.filter(
        ~is_prior_filing(pl.col("id")) & pl.col("fiscal_quarter").is_in([1, 2, 3, 4])
    ).select(
        pl.col("id").alias("filing_id"),
        pl.col("fiscal_period_end").alias("period_end"),
        "fiscal_year",
        "fiscal_quarter",
    )
    printed = normalized.filter(
        (pl.col("statement") == CASH_FLOW)
        & ~pl.col("is_abstract")
        & (pl.col("axis") == "")
    ).join(own_filings, on=["filing_id", "period_end"])
    filed: dict[int, set[date]] = {}
    for year, period_end in (
        printed.filter(pl.col("fiscal_quarter") < 4)
        .select("fiscal_year", "period_end")
        .unique()
        .iter_rows()
    ):
        filed.setdefault(year, set()).add(period_end)
    names = pl.concat(
        [
            printed.select("period_end", pl.col("concept").alias("name")),
            printed.select("period_end", pl.col("normalized_label").alias("name")),
        ]
    ).unique()
    valued = printed.filter(pl.col("value").is_not_null())
    children = (
        valued.filter(pl.col("parent_id").is_not_null())
        .group_by("parent_id")
        .agg(
            (pl.col("value") * pl.col("weight").fill_null(1)).sum().alias("lines"),
            reprint_tolerance(pl.col("value")).sum().alias("rounding"),
        )
    )
    # A total is known by its concept and by its label (see the class).
    adding_up = valued.join(children, left_on="id", right_on="parent_id").filter(
        (pl.col("value") - pl.col("lines")).abs()
        <= pl.col("rounding") + reprint_tolerance(pl.col("value"))
    )
    balanced = pl.concat(
        [
            adding_up.select("period_end", pl.col("concept").alias("name")),
            adding_up.select("period_end", pl.col("normalized_label").alias("name")),
        ]
    ).unique()
    totals = printed.select(
        pl.col("id").alias("parent_id"),
        pl.col("concept").alias("total"),
        pl.col("normalized_label").alias("total_label"),
    ).unique("parent_id")
    sections: dict[tuple[date, str], set[tuple[str, str]]] = {}
    for period_end, total, total_label, concept, label in (
        printed.join(totals, on="parent_id")
        .select("period_end", "total", "total_label", "concept", "normalized_label")
        .iter_rows()
    ):
        for name in (total, total_label):
            sections.setdefault((period_end, name), set()).add((concept, label))
    # A 10-Q's cash flow prints years to date; a first quarter's is its
    # quarter, whichever period it is tagged with.
    own = valued.sort(pl.col("period") == "YTD", descending=True).unique(
        ["period_end", "concept"], keep="first", maintain_order=True
    )
    amounts = {
        (period_end, concept): value
        for period_end, concept, value in own.select(
            "period_end", "concept", "value"
        ).iter_rows()
    }
    comparatives = {
        (period_end, concept): value
        for period_end, concept, value in own.filter(
            pl.col("comparative_value").is_not_null()
        )
        .select("period_end", "concept", "comparative_value")
        .iter_rows()
    }
    # A flow of discontinued operations, not a balance including them
    # (``CashAndCashEquivalentsAtCarryingValueIncludingDiscontinuedOperations``).
    discontinued = (
        printed.filter(
            pl.col("concept").str.contains("DiscontinuedOperation")
            & ~pl.col("concept").str.contains("Including")
        )
        .get_column("period_end")
        .unique()
    )
    # Next year's 10-Qs reprint this year's quarters as their comparatives.
    lines = normalized.filter(
        (pl.col("statement") == CASH_FLOW)
        & ~pl.col("is_abstract")
        & (pl.col("axis") == "")
        & ~is_prior_filing(pl.col("filing_id"))
        & pl.col("comparative_value").is_not_null()
        & (pl.col("comparative_value") != 0)
    )
    reprinted = pl.concat(
        [
            lines.select(
                pl.col("comparative_period_end").alias("period_end"),
                pl.col(name).alias("name"),
            )
            for name in ("concept", "normalized_label")
        ]
    ).unique()
    return CashFlowsFiled(
        {year: frozenset(ends) for year, ends in filed.items()},
        frozenset(names.iter_rows()),
        frozenset(balanced.iter_rows()),
        {key: frozenset(lines) for key, lines in sections.items()},
        amounts,
        comparatives,
        frozenset(discontinued.to_list()),
        frozenset(reprinted.iter_rows()),
    )


def annual_openings(
    annual: pl.DataFrame, normalized: pl.DataFrame, cash_flows: CashFlowsFiled
) -> dict[tuple, Decimal]:
    """What the year's 10-Qs held of each 10-K cash flow line they left out.

    Keyed by member-year (``*SERIES, fiscal_tag``): the nine months a line
    with no quarters of its own subtracts from its 10-K for Q4, 0 where the
    three 10-Qs left it out, under :class:`CashFlowsFiled`'s conditions.
    ``annual`` are the 10-K rows (:func:`.rows.annual_rows`) and
    ``normalized`` the facts their ``parent_id`` points at.
    """
    parents = normalized.select(
        pl.col("id").alias("parent_id"),
        pl.col("concept").alias("parent_concept"),
        pl.col("normalized_label").alias("parent_label"),
    ).unique("parent_id")
    rows = annual.filter(
        (pl.col("statement") == CASH_FLOW)
        & (pl.col("axis").fill_null("") == "")
        & ~pl.col("is_abstract")
        & pl.col("fiscal_tag").is_not_null()
        & pl.col("value").is_not_null()
    ).join(parents, on="parent_id", how="left")
    out: dict[tuple, Decimal] = {}
    for r in rows.iter_rows(named=True):
        amount = Amount(
            series=tuple(r[c] for c in SERIES),
            row_nr=0,
            period_end=r["period_end"],
            period=r["period"],
            value=r["value"],
            anchor_value=None,
            fiscal_quarter=r["fiscal_quarter"],
            annual_period_end=r["period_end"],
            is_non_additive=False,
            is_per_share=False,
            is_prior=r["filing_id"] < 0,
            comparative_value=r["comparative_value"],
            concept=r["concept"],
            fiscal_year=r["fiscal_year"],
            parent_concept=r["parent_concept"],
            parent_label=r["parent_label"],
        )
        opening = cash_flows.opening(amount)
        if opening is not None:
            out[(*amount.series, r["fiscal_tag"])] = opening
    return out


def reduce_series(
    amounts: Sequence[Amount],
    off_years: frozenset[date] = frozenset(),
    cash_flows: CashFlowsFiled = CashFlowsFiled(),
) -> Iterator[Reduced]:
    """Every amount of one series as a discrete quarter, in period order."""
    previous: Optional[Amount] = None
    ordered = sorted(amounts, key=lambda a: a.period_end)
    priors = on_own_basis(ordered, off_years)
    years: set[Optional[int]] = set()
    for amount in ordered:
        opens_year = amount.fiscal_year not in years
        years.add(amount.fiscal_year)
        if amount.row_nr in priors.hidden:
            yield Reduced(
                amount.row_nr,
                amount.value,
                True,
                None,
                False,
                amount.row_nr in priors.off_basis,
            )
            previous = None if amount.row_nr in priors.unlinked else amount
            continue
        if amount.row_nr in priors.exact:
            amount.value = priors.exact[amount.row_nr]
        prior = None
        if previous is not None and consecutive_quarters(
            amount.period_end, previous.period_end
        ):
            prior = previous.amount_to_subtract
        # What the year's earlier quarters held, where the 10-Qs say
        # (:class:`CashFlowsFiled`): the YTD less it is the quarter.
        opening = cash_flows.opening(amount) if opens_year else None
        if prior is None and opening is not None:
            prior = opening
        yield reduce(
            amount, opens_series=previous is None and opening is None, prior=prior
        )
        previous = amount


def reduce(
    amount: Amount,
    opens_series: bool,
    prior: Optional[Decimal],
) -> Reduced:
    """One amount, given the amount a quarter before it (``prior``), if any."""
    reducible = amount.period == "YTD" and not amount.is_non_additive
    value = amount.value
    if reducible and prior is not None and value is not None:
        value -= prior
    # A YTD left unreduced is the opening of a series, or a Q2/Q3 whose prior
    # quarter is missing. An unreduced Q1 is that quarter.
    drop = reducible and (
        opens_series or (prior is None and amount.fiscal_quarter in (2, 3))
    )

    published_q3 = (
        amount.period == "Q"
        and amount.anchor_value is not None
        and amount.counts_for_q4
    )
    q3_ytd = None
    if published_q3:
        q3_ytd = amount.anchor_value
    elif amount.period == "YTD" and amount.counts_for_q4:
        q3_ytd = amount.value
    return Reduced(amount.row_nr, value, drop, q3_ytd, published_q3)


REDUCED_SCHEMA = {
    ROW: pl.UInt32,
    "value": DECIMAL,
    "drop_ytd": pl.Boolean,
    "q3_ytd": DECIMAL,
    "prefer_ytd_anchor": pl.Boolean,
    "off_basis": pl.Boolean,
}


def unreduced() -> list[pl.Expr]:
    """The reduction's columns for a row no series reduced: a section
    header, or a quarter taken as printed."""
    return [
        pl.lit(None, DECIMAL).alias("anchor_value"),
        pl.lit(False).alias("is_non_additive"),
        pl.lit(False).alias("is_per_share"),
        is_prior_filing(pl.col("filing_id")).alias("is_prior"),
        pl.lit(False).alias("drop_ytd"),
        pl.lit(None, DECIMAL).alias("q3_ytd"),
        pl.lit(False).alias("prefer_ytd_anchor"),
        pl.lit(False).alias("off_basis"),
    ]


def discrete_quarters(
    quarters: pl.DataFrame,
    backfill: pl.DataFrame,
    anchors: pl.DataFrame,
    filings: pl.DataFrame,
    splits: pl.DataFrame,
    cash_flows: CashFlowsFiled = CashFlowsFiled(),
) -> pl.DataFrame:
    """Every 10-Q row with its YTD reduced; headers pass through unchanged.

    ``splits`` are the company's applied rows of ``filing_splits``. Added columns:
    ``is_non_additive``, ``is_per_share``, ``drop_ytd``, ``q3_ytd`` and
    ``prefer_ytd_anchor`` (see :class:`Reduced`).
    """
    keys = [*SERIES, "period_end", "filing_id", "concept"]
    annual = filings.select(
        pl.col("id").alias("fiscal_tag"),
        pl.col("fiscal_period_end").alias("annual_period_end"),
    )
    filed = filings.select(
        pl.col("id").alias("filing_id"), pl.col("filing_date").alias("_filed")
    )
    share_basis = splits_before(splits, pl.col("_filed"))
    parents = quarters.select(
        pl.col("id").alias("parent_id"),
        pl.col("concept").alias("parent_concept"),
        pl.col("normalized_label").alias("parent_label"),
    ).unique("parent_id")
    amounts = (
        pl.concat([quarters.filter(~pl.col("is_abstract")), backfill])
        .join(anchors, on=keys, how="left")
        .join(annual, on="fiscal_tag", how="left")
        .join(filed, on="filing_id", how="left")
        .join(parents, on="parent_id", how="left")
        .with_columns(
            is_non_additive().alias("is_non_additive"),
            is_per_share().alias("is_per_share"),
            is_prior_filing(pl.col("filing_id")).alias("is_prior"),
            share_basis.alias("share_basis"),
            (
                (pl.col("statement") == "Income Statement")
                & (pl.col("axis") == "")
                & pl.col("concept").is_in(TOTAL_NET_INCOME)
            ).alias("is_net_income"),
        )
        .drop("_filed")
    )
    amounts = numbered(amounts)
    by_series = grouped(records(amounts, Amount, key=SERIES), lambda a: a.series)
    # Net income's own amounts only: a quarter tagged as income available to
    # common stockholders says nothing of the year's basis.
    off_years = frozenset(
        year
        for series in by_series.values()
        for year in contradicted_years(
            sorted((a for a in series if a.is_net_income), key=lambda a: a.period_end)
        )
    )
    reduced = frame_of(
        (
            (
                r.row_nr,
                r.value,
                r.drop_ytd,
                r.q3_ytd,
                r.prefer_ytd_anchor,
                r.off_basis,
            )
            for series in by_series.values()
            for r in reduce_series(series, off_years, cash_flows)
        ),
        REDUCED_SCHEMA,
    )
    amounts = (
        amounts.drop("value")
        .join(reduced, on=ROW)
        .drop(ROW, "share_basis", "is_net_income", "parent_concept", "parent_label")
    )

    headers = quarters.filter(pl.col("is_abstract")).with_columns(
        *unreduced(),
        pl.lit(None, pl.Date).alias("annual_period_end"),
    )
    return pl.concat([amounts, headers.select(amounts.columns)])
