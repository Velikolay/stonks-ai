"""Moving a year's quarters onto next year's comparatives.

Next year's 10-Qs reprint this year's quarters as comparatives. An
undimensioned income or cash flow line's year moves onto them when they
still fit under its 10-K (the 10-K less them keeps its sign) and either

- its own first three quarters overshoot the 10-K by more than 5%, so Q4
  would reverse the year (not where some of them are prior periods, or a
  cash flow line, which can reverse in Q4), or
- next year's 10-K reprinted the year unchanged while next year's 10-Qs
  reprinted the quarters otherwise, so the 10-K already stood on the
  comparatives' basis and the year less its own quarters would mix two.

The comparatives then replace the three quarters and Q4 becomes the 10-K
minus them. Each line is read and decided on its own (:func:`line_years`,
:func:`moved_years`); a cash flow line, whose 10-Qs print years to date, on
its nine months (:func:`ytd_years`). Share counts stay on the filed
quarters, and per-share amounts too unless the shares check that they
follow net income (:mod:`.restated_eps`). A moved quarter's members follow
axis by axis onto next year's reprint of them when it adds up to the
restated quarter, or, for a per-share line, whole
(:func:`with_restated_members`).

A year that does not move keeps its quarters as filed, and the comparative
that differs from a filed quarter is kept beside it (``reprint_value``),
which the stage writes out as ``restated_value``. The stage derives the
table on both bases; see ``docs/restatements.md``.
"""

from __future__ import annotations

import itertools
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal
from typing import Iterable, Iterator, Optional, Sequence

import polars as pl

from filings.core.ids import abs_hash_expr
from filings.core.schemas import DECIMAL, dtypes_of

from ...records import frame_of, grouped, records
from ...rules import ordering
from ...rules.periods import (
    DOMESTIC_ANNUAL_FORMS,
    YEAR_GAP_DAYS,
    consecutive_quarters,
    days_between,
    within,
)
from ...rules.prior_periods import is_prior_filing
from ...rules.rounding import reprint_tolerance, reprint_tolerance_of
from ...rules.units import is_per_share
from .ytd import unreduced

LINE = ["company_id", "statement", "normalized_label"]
#: Most members beside a known split whose combinations are tried.
MAX_BESIDE_SPLIT = 8
#: Own quarters this far past the 10-K would reverse the year in Q4.
OVERSHOOT = Decimal("1.05")


def _income_lines() -> pl.Expr:
    """Undimensioned income-statement amounts: the lines a restatement moves."""
    return (
        (pl.col("statement") == "Income Statement")
        & (pl.col("axis") == "")
        & ~pl.col("is_abstract")
    )


def _cash_flow_lines() -> pl.Expr:
    """Undimensioned cash flow amounts: lines decided on their year to date."""
    return (
        (pl.col("statement") == "Cash Flow Statement")
        & (pl.col("axis") == "")
        & ~pl.col("is_abstract")
    )


def reprints_a_year_back() -> pl.Expr:
    """A fact that carries its period's figure of a year before."""
    return pl.col("comparative_value").is_not_null() & within(
        days_between(pl.col("period_end"), pl.col("comparative_period_end")),
        YEAR_GAP_DAYS,
    )


def _sign(value: Decimal) -> int:
    return (value > 0) - (value < 0)


# --- What one line reports ---------------------------------------------------


@dataclass(slots=True)
class Comparative:
    """A 10-Q's comparative a year back: this year's quarter, as next year printed it."""

    line: tuple
    fiscal_year: int
    fiscal_quarter: Optional[int]
    #: The period the comparative is for.
    comparative_period_end: date
    period: Optional[str]
    comparative_value: Decimal
    #: The 10-Q that printed it.
    filing_id: int


@dataclass(slots=True)
class Reprint:
    """A quarter as next year's 10-Q printed it, and that 10-Q."""

    value: Decimal
    filing_id: int


@dataclass(slots=True)
class OwnQuarter:
    """A discrete Q1-Q3 the line filed in its own year."""

    line: tuple
    period_end: date
    fiscal_tag: int
    fiscal_quarter: int
    value: Decimal
    #: A prior period's copy of next year's comparative, not a quarter filed.
    is_prior: bool = False


@dataclass(slots=True)
class Annual:
    """A 10-K figure of the line."""

    line: tuple
    id: int
    period_end: date
    fiscal_tag: Optional[int]
    value: Optional[Decimal]
    comparative_period_end: Optional[date]
    comparative_value: Optional[Decimal]


def comparative_quarters(
    comparatives: Sequence[Comparative],
) -> dict[date, list[Reprint]]:
    """Each quarter next year's 10-Qs printed for one line, by period end.

    A published quarter's comparative is that quarter. A year-to-date one
    subtracts the cumulative comparative of the quarter before it in the same
    filing year; without a YTD, the cumulative is the running sum of the
    published quarters.
    """
    printed: dict[date, list[Reprint]] = {}
    for rows in grouped(comparatives, lambda c: c.fiscal_year).values():
        periods = grouped(rows, lambda c: (c.comparative_period_end, c.fiscal_quarter))
        running: Optional[Decimal] = None
        previous: Optional[tuple[date, Optional[Decimal]]] = None
        for (period_end, fiscal_quarter), same in sorted(
            periods.items(), key=lambda p: p[0][0]
        ):
            quarter = max(
                (c.comparative_value for c in same if c.period == "Q"), default=None
            )
            ytd = max(
                (c.comparative_value for c in same if c.period == "YTD"), default=None
            )
            if quarter is not None:
                running = quarter if running is None else running + quarter
            cumulative = ytd if ytd is not None else running

            value = quarter
            if value is None and fiscal_quarter == 1:
                value = cumulative
            elif value is None and previous is not None:
                prev_end, prev_cumulative = previous
                if (
                    consecutive_quarters(period_end, prev_end)
                    and cumulative is not None
                    and prev_cumulative is not None
                ):
                    value = cumulative - prev_cumulative
            previous = (period_end, cumulative)
            if value is not None:
                printed.setdefault(period_end, []).append(
                    Reprint(value, max(c.filing_id for c in same))
                )
    return printed


def annual_figures(annuals: Sequence[Annual]) -> dict[int, list[tuple]]:
    """One line's 10-K figures by fiscal tag: ``(value, next year's reprint)``."""
    ordered = sorted(annuals, key=lambda a: (a.period_end, a.id))
    figures: dict[int, list[tuple]] = {}
    for annual, following in zip(ordered, [*ordered[1:], None]):
        if annual.fiscal_tag is None or annual.value is None:
            continue
        reprint = None
        if following and following.comparative_period_end == annual.period_end:
            reprint = following.comparative_value
        figures.setdefault(annual.fiscal_tag, []).append((annual.value, reprint))
    return figures


@dataclass(slots=True)
class YearBasis:
    """One line's year: its own Q1-Q3 beside next year's comparatives of them."""

    line: tuple
    fiscal_tag: int
    annual: Decimal
    #: This year's figure as next year's 10-K reprinted it.
    next_annual: Optional[Decimal]
    own: Decimal
    comparative: Decimal
    #: Period end to the comparative quarter that would replace it.
    replacements: dict[date, Decimal]
    #: Period end to the 10-Q that printed that comparative.
    sources: dict[date, int] = field(default_factory=dict)
    #: Half the rounding unit of each comparative, summed: how far a reprint
    #: rounded coarser than the quarters filed can be off without restating.
    rounding: Decimal = Decimal(0)
    #: Some quarters are prior periods: copies of the comparatives, so the
    #: own quarters' total mixes two bases and says nothing of the 10-K.
    partial: bool = False
    #: Decided on year-to-date totals (a cash flow line, whose 10-Qs print
    #: no quarter): ``own`` is the nine months filed. A nine months past the
    #: year is no overshoot there, as a cash flow can reverse in Q4.
    by_ytd: bool = False

    @property
    def tolerance(self) -> Decimal:
        return max(abs(self.annual) / 1000, Decimal(1))

    @property
    def comparatives_fit(self) -> bool:
        """The 10-K minus the comparatives keeps the 10-K's sign."""
        rest = self.annual - self.comparative
        return _sign(rest) == _sign(self.annual) or abs(rest) <= self.tolerance

    @property
    def overshoots(self) -> bool:
        """The own quarters exceed the 10-K by more than 5%, so Q4 would reverse it."""
        return (
            _sign(self.own) == _sign(self.annual)
            and abs(self.own) > abs(self.annual) * OVERSHOOT
        )

    @property
    def can_follow(self) -> bool:
        """Next year reprinted the 10-K unchanged, and the quarters did change.

        A change within the comparatives' rounding is a re-rounding:
        Mastercard's 2010 10-Qs reprinted its 2009 quarters in millions,
        and interest expense of 31,771 thousand as 32 million is no
        restatement.
        """
        return (
            self.next_annual is not None
            and abs(self.next_annual - self.annual) <= self.tolerance
            and abs(self.own - self.comparative) > max(self.tolerance, self.rounding)
        )


def line_years(
    own: Sequence[OwnQuarter],
    comparatives: Sequence[Comparative],
    annuals: Sequence[Annual],
) -> Iterator[YearBasis]:
    """The years of one line with three own quarters, three comparatives and one 10-K."""
    printed = comparative_quarters(comparatives)
    # A quarter pairs when the line filed it once and next year printed it once.
    pairs = [
        (quarters[0], printed[period_end][0])
        for period_end, quarters in grouped(own, lambda q: q.period_end).items()
        if len(quarters) == 1 and len(printed.get(period_end, ())) == 1
    ]
    tenks = annual_figures(annuals)

    for fiscal_tag, year in grouped(pairs, lambda p: p[0].fiscal_tag).items():
        numbers = {q.fiscal_quarter for q, _ in year}
        if len(year) != 3 or len(numbers) != 3 or len(tenks.get(fiscal_tag, ())) != 1:
            continue
        annual, next_annual = tenks[fiscal_tag][0]
        yield YearBasis(
            line=year[0][0].line,
            fiscal_tag=fiscal_tag,
            annual=annual,
            next_annual=next_annual,
            own=sum((q.value for q, _ in year), Decimal(0)),
            comparative=sum((c.value for _, c in year), Decimal(0)),
            replacements={q.period_end: c.value for q, c in year},
            sources={q.period_end: c.filing_id for q, c in year},
            rounding=sum((reprint_tolerance_of(c.value) for _, c in year), Decimal(0)),
            partial=any(q.is_prior for q, _ in year),
        )


def ytd_years(
    nines: Sequence[OwnQuarter],
    comparatives: Sequence[Comparative],
    annuals: Sequence[Annual],
) -> Iterator[YearBasis]:
    """The years of one cash flow line: its nine months filed beside next year's.

    A cash flow line's 10-Qs print years to date, so its year is judged on
    the nine months: Apple's fiscal 2009 net income, 4,039 million filed in
    its third-quarter 10-Q, 5,703 as the fiscal 2010 10-Q reprinted it on
    the 10-K/A's basis. The reprint's three quarters replace the year's.

    Cash flow facts are tagged with either sign. AMD's 2013 10-Qs reprinted
    its 2012 nine months of receivables as 237 million, where its 2012 10-Q
    and 10-K gave -237 and -290; Netflix's 2011 10-Q gave content additions
    as -1,344 million, against 2,320 for the year and the 2012 reprint's
    1,344. Where the nine months and the reprint differ in sign, the line
    follows only a reprint with the year's sign.
    """
    printed = comparative_quarters(comparatives)
    tenks = annual_figures(annuals)
    ends = sorted(printed)
    for fiscal_tag, same in grouped(nines, lambda n: n.fiscal_tag).items():
        if len(same) != 1 or len(tenks.get(fiscal_tag, ())) != 1:
            continue
        nine = same[0]
        q2 = next((e for e in ends if consecutive_quarters(nine.period_end, e)), None)
        q1 = q2 and next((e for e in ends if consecutive_quarters(q2, e)), None)
        if q1 is None or q2 is None:
            continue
        quarters = {e: printed.get(e, []) for e in (q1, q2, nine.period_end)}
        if any(len(r) != 1 for r in quarters.values()):
            continue
        reprints = {e: r[0] for e, r in quarters.items()}
        annual, next_annual = tenks[fiscal_tag][0]
        comparative = sum((r.value for r in reprints.values()), Decimal(0))
        if _sign(comparative) != _sign(nine.value) and _sign(comparative) != _sign(
            annual
        ):
            # One of the two is tagged with the other sign; the 10-K, which
            # the next 10-K reprinted, says the reprint is.
            continue
        yield YearBasis(
            line=nine.line,
            fiscal_tag=fiscal_tag,
            annual=annual,
            next_annual=next_annual,
            own=nine.value,
            comparative=comparative,
            replacements={e: r.value for e, r in reprints.items()},
            sources={e: r.filing_id for e, r in reprints.items()},
            rounding=sum(
                (reprint_tolerance_of(r.value) for r in reprints.values()), Decimal(0)
            ),
            by_ytd=True,
        )


def moved_years(years: Iterable[YearBasis]) -> list[YearBasis]:
    """The line-years that move onto next year's comparatives.

    A line moves when its own quarters overshoot, or when it can follow:
    next year's 10-K reprinted the year unchanged while next year's 10-Qs
    reprinted the quarters otherwise, so the 10-K already stood on the
    comparatives' basis and the year less its own quarters would mix two
    (Uber's 2020 revenue, Meta's 2016 net income). Either way, the
    comparatives must fit.
    """
    return [
        y
        for y in years
        if y.comparatives_fit
        and ((y.overshoots and not y.partial and not y.by_ytd) or y.can_follow)
    ]


def in_whole_sections(
    moved: Sequence[YearBasis],
    reprinted: Sequence[YearBasis],
    parents: dict[tuple, tuple[str, Decimal]],
    dropped: Sequence[Dropped],
) -> list[YearBasis]:
    """``moved`` with each cash flow section on one basis where next year's
    10-Qs folded a line into others.

    A cash flow line moves where next year's 10-K reprinted its year
    unchanged and next year's 10-Qs did not (:attr:`YearBasis.can_follow`),
    which says the 10-K stood on the comparatives' basis. Where next year's
    10-Qs left a line out (:func:`dropped_years`) and reprinted its section's
    total unchanged, and the line's nine months, more than the total's
    rounding, account for what the moved lines changed by, each by its
    weight under the total, the line was folded into them, and the year's
    10-K says which basis it stood on:

    - It printed the folded line, so the moved lines stay as filed. Meta's
      2022 10-Qs folded 2021's purchases of equity investments, 46 million
      in the nine months, into other investing activities (160 filed, 206
      reprinted), and both 10-Ks print the two lines apart (47 and 284).
      Moved, other investing counted the 46 million a second time.
    - It did not, so the folded line follows them, onto nothing: its
      quarters are restated at zero, which keeps the one filed beside it.
      Alphabet's 2024 10-Qs folded 2023's amortization of intangible assets
      into depreciation and other items, 373 million net, and its 2023 10-K
      prints no such line. Held, Q4 depreciation was the 10-K less nine
      months filed on the old basis, 1,936 million against the 3,316 the
      restated quarters leave.

    A subtotal moves on its own terms, as does a line whose reprint only
    puts its sign right (Netflix's 2011 content additions). ``parents``
    names each line-year's parent line and the line's weight under it.
    """
    totals = {(*y.line, y.fiscal_tag): y for y in reprinted if y.by_ytd}
    sums = {(*key[:2], parent, key[3]) for key, (parent, _) in parents.items()}

    def section(key: tuple) -> Optional[tuple[tuple, Decimal]]:
        if key not in parents:
            return None
        parent, weight = parents[key]
        total = (*key[:2], parent, key[3])
        return (total, weight) if total in totals else None

    folded: dict[tuple, list[tuple[Dropped, Decimal]]] = {}
    for d in dropped:
        if found := section((*d.line, d.fiscal_tag)):
            folded.setdefault(found[0], []).append((d, found[1]))
    changed: dict[tuple, list[tuple[YearBasis, Decimal]]] = {}
    for y in moved:
        own = (*y.line, y.fiscal_tag)
        if y.by_ytd and not _sign_only(y) and (found := section(own)):
            if found[0] in folded:
                changed.setdefault(found[0], []).append((y, found[1]))

    held: set[int] = set()
    following: list[YearBasis] = []
    for key, lines in changed.items():
        total = totals[key]
        allowance = max(total.tolerance, total.rounding)
        if abs(total.comparative - total.own) > allowance:
            continue
        allowance += sum((y.rounding for y, _ in lines), Decimal(0))
        moved_by = sum((w * (y.comparative - y.own) for y, w in lines), Decimal(0))
        for in_annual in (True, False):
            lines_out = [(d, w) for d, w in folded[key] if d.in_annual == in_annual]
            out_by = sum((w * d.nine for d, w in lines_out), Decimal(0))
            # A fold moves more than rounding: lines that offset each other
            # beside a line of a million left out are a reclassification.
            if abs(out_by) <= allowance or abs(moved_by - out_by) > allowance:
                continue
            if in_annual:
                # A subtotal counts toward its section and moves on its own terms.
                held.update(
                    id(y) for y, _ in lines if (*y.line, y.fiscal_tag) not in sums
                )
            else:
                following += [_onto_nothing(d) for d, _ in lines_out]
            break
    return [y for y in moved if id(y) not in held] + following


def _onto_nothing(d: Dropped) -> YearBasis:
    """A folded line's year, restated at zero in each quarter."""
    return YearBasis(
        line=d.line,
        fiscal_tag=d.fiscal_tag,
        annual=Decimal(0),
        next_annual=None,
        own=d.nine,
        comparative=Decimal(0),
        replacements={e: Decimal(0) for e in d.reprinted_by},
        sources=dict(d.reprinted_by),
        by_ytd=True,
    )


def _sign_only(y: YearBasis) -> bool:
    """Next year reprinted the nine months at the other sign: a tag's sign
    put right (:func:`ytd_years`), not an amount moved between lines."""
    return abs(y.comparative + y.own) <= max(y.tolerance, y.rounding)


def line_parents(
    normalized: pl.DataFrame, tags: pl.DataFrame
) -> dict[tuple, tuple[str, Decimal]]:
    """Each undimensioned cash flow line's parent line in each fiscal year,
    with the line's weight under it.

    The parent the year's own 10-Qs and 10-K put it under most often, the
    latest filing on a tie.
    """
    lines = normalized.filter(
        _cash_flow_lines() & ~pl.col("is_duplicate") & pl.col("parent_id").is_not_null()
    )
    parents = normalized.select(
        pl.col("id").alias("parent_id"), pl.col("normalized_label").alias("_parent")
    )
    years = tags.select(pl.col("id").alias("filing_id"), "fiscal_tag").filter(
        pl.col("fiscal_tag").is_not_null()
    )
    counted = (
        lines.join(parents, on="parent_id")
        .join(years, on="filing_id")
        .group_by(*LINE, "fiscal_tag", "_parent")
        .agg(
            pl.len().alias("_n"),
            pl.col("filing_id").max().alias("_latest"),
            pl.col("weight").sort_by("filing_id").drop_nulls().last().alias("_weight"),
        )
    )
    chosen = ordering.distinct_on(
        counted,
        [*LINE, "fiscal_tag"],
        [ordering.desc("_n"), ordering.desc("_latest"), ordering.asc("_parent")],
    )
    return {
        (company_id, statement, label, fiscal_tag): (
            parent,
            Decimal(1) if weight is None else Decimal(str(weight)),
        )
        for company_id, statement, label, fiscal_tag, parent, weight in chosen.select(
            *LINE, "fiscal_tag", "_parent", "_weight"
        ).iter_rows()
    }


# --- Frames in and out -------------------------------------------------------


def paired_years(
    quarters: pl.DataFrame, discrete: pl.DataFrame, tagged: pl.DataFrame
) -> list[YearBasis]:
    """Every income and cash flow line's years that next year's 10-Qs
    reprinted in full."""
    comparatives = _comparatives(quarters)
    own = discrete.filter(
        _income_lines()
        & pl.col("fiscal_quarter").is_in([1, 2, 3])
        & pl.col("fiscal_tag").is_not_null()
        & pl.col("value").is_not_null()
        & (~pl.col("drop_ytd") | pl.col("off_basis"))
        & ~pl.col("is_comparative_backfill")
        & ~pl.col("is_non_additive")
        & ~is_per_share()
    )
    annual = _annuals(tagged)
    own_by_line = grouped(records(own, OwnQuarter, key=LINE), lambda r: r.line)
    printed_by_line = grouped(
        records(comparatives, Comparative, key=LINE), lambda r: r.line
    )
    annual_by_line = grouped(records(annual, Annual, key=LINE), lambda r: r.line)
    income = [
        year
        for line, own_quarters in own_by_line.items()
        for year in line_years(
            own_quarters,
            printed_by_line.get(line, []),
            annual_by_line.get(line, []),
        )
    ]
    nines_by_line = grouped(
        records(_nines(discrete), OwnQuarter, key=LINE), lambda r: r.line
    )
    return income + [
        year
        for line, own_nines in nines_by_line.items()
        for year in ytd_years(
            own_nines,
            printed_by_line.get(line, []),
            annual_by_line.get(line, []),
        )
    ]


def _comparatives(quarters: pl.DataFrame) -> pl.DataFrame:
    """Next year's 10-Qs' comparatives of income and cash flow lines."""
    return quarters.filter(
        (_income_lines() | _cash_flow_lines()) & reprints_a_year_back()
    )


def _annuals(tagged: pl.DataFrame) -> pl.DataFrame:
    """The 10-K figures of income and cash flow lines."""
    return tagged.filter(
        pl.col("source_type").is_in(DOMESTIC_ANNUAL_FORMS)
        & (_income_lines() | _cash_flow_lines())
        & (pl.col("period") == "YTD")
    )


def _nines(discrete: pl.DataFrame) -> pl.DataFrame:
    """Each cash flow line's nine months filed, as ``value``."""
    return discrete.filter(
        _cash_flow_lines()
        & (pl.col("fiscal_quarter") == 3)
        & pl.col("fiscal_tag").is_not_null()
        & pl.col("q3_ytd").is_not_null()
        & ~pl.col("is_prior")
        & ~pl.col("is_comparative_backfill")
        & ~pl.col("is_non_additive")
        & ~is_per_share()
    ).with_columns(pl.col("q3_ytd").alias("value"))


@dataclass(slots=True)
class Dropped:
    """A cash flow line-year next year's 10-Qs left out of their reprint."""

    line: tuple
    fiscal_tag: int
    #: The nine months filed.
    nine: Decimal
    #: The year's 10-K printed the line too.
    in_annual: bool
    #: Period end of each of the year's quarters to the 10-Q that reprinted
    #: its statement without the line.
    reprinted_by: dict[date, int]


def dropped_years(
    quarters: pl.DataFrame, discrete: pl.DataFrame, tagged: pl.DataFrame
) -> list[Dropped]:
    """Each cash flow line-year whose nine months next year's 10-Qs left out.

    The year's third-quarter 10-Q prints the line, and next year's
    third-quarter 10-Q reprints the statement's nine months without it:
    Meta's purchases of equity investments, 46 million in 2021's nine
    months, which the 2022 10-Qs folded into other investing activities.
    """
    reprinted = records(
        _comparatives(quarters).filter(_cash_flow_lines()), Comparative, key=LINE
    )
    printed_at = grouped(reprinted, lambda c: (*c.line[:2], c.comparative_period_end))
    annuals = {
        (*a.line, a.fiscal_tag)
        for a in records(_annuals(tagged), Annual, key=LINE)
        if a.value is not None
    }
    ends = {
        statement: sorted(key[2] for key in keys)
        for statement, keys in grouped(printed_at, lambda key: key[:2]).items()
    }
    found = []
    for n in records(_nines(discrete), OwnQuarter, key=LINE):
        statement = n.line[:2]
        at_nine = printed_at.get((*statement, n.period_end), [])
        if not n.value or not at_nine or n.line in {c.line for c in at_nine}:
            continue
        quarters_of_year = [n.period_end]
        for _ in range(2):
            before = next(
                (
                    e
                    for e in ends[statement]
                    if consecutive_quarters(quarters_of_year[0], e)
                ),
                None,
            )
            if before is None:
                break
            quarters_of_year.insert(0, before)
        found.append(
            Dropped(
                line=n.line,
                fiscal_tag=n.fiscal_tag,
                nine=n.value,
                in_annual=(*n.line, n.fiscal_tag) in annuals,
                reprinted_by={
                    e: min(c.filing_id for c in printed_at[(*statement, e)])
                    for e in quarters_of_year
                },
            )
        )
    return found


@dataclass(slots=True)
class Carved:
    """A cash flow line-year next year's 10-Qs carved out of other lines.

    The year's 10-K prints the line, none of the year's 10-Qs does, and
    next year's 10-Qs reprint it for each of the year's three quarters.
    """

    line: tuple
    fiscal_tag: int
    #: The year's 10-K figure.
    annual: Decimal
    #: Period end of each of the year's quarters to next year's reprint of it.
    reprints: dict[date, Reprint]

    @property
    def nine(self) -> Decimal:
        return sum((r.value for r in self.reprints.values()), Decimal(0))


def carved_years(
    quarters: pl.DataFrame, discrete: pl.DataFrame, tagged: pl.DataFrame
) -> list[Carved]:
    """Each cash flow line-year next year's 10-Qs reprint and its own 10-Qs left out.

    AMD's 2024 10-Qs print the amortization of acquisition-related
    intangibles inside depreciation and amortization; its FY2024 10-K
    prints the two apart (2,393 and 671 million), and its 2025 10-Qs
    reprint 2024's quarters of each: 622, 603 and 585 of amortization.
    """
    lines = discrete.filter(_cash_flow_lines() & pl.col("fiscal_tag").is_not_null())
    own = set(
        lines.filter(pl.col("fiscal_quarter").is_in([1, 2, 3]))
        .select(*LINE, "fiscal_tag")
        .unique()
        .iter_rows()
    )
    # The year's own quarters, from the 10-Qs that filed its cash flow.
    ends: dict[tuple, dict[int, set[date]]] = {}
    for company_id, statement, fiscal_tag, quarter, period_end in (
        lines.filter(
            pl.col("fiscal_quarter").is_in([1, 2, 3])
            & ~pl.col("is_prior")
            & ~pl.col("is_comparative_backfill")
        )
        .select("company_id", "statement", "fiscal_tag", "fiscal_quarter", "period_end")
        .unique()
        .iter_rows()
    ):
        by_quarter = ends.setdefault((company_id, statement, fiscal_tag), {})
        by_quarter.setdefault(quarter, set()).add(period_end)
    reprinted = grouped(
        records(
            _comparatives(quarters).filter(_cash_flow_lines()), Comparative, key=LINE
        ),
        lambda c: c.line,
    )
    annuals = grouped(
        records(_annuals(tagged).filter(_cash_flow_lines()), Annual, key=LINE),
        lambda a: (a.line, a.fiscal_tag),
    )
    found = []
    for same in annuals.values():
        annual = same[0]
        if len(same) != 1 or annual.fiscal_tag is None or not annual.value:
            continue
        if (*annual.line, annual.fiscal_tag) in own or annual.line not in reprinted:
            continue
        by_quarter = ends.get((*annual.line[:2], annual.fiscal_tag), {})
        if sorted(by_quarter) != [1, 2, 3] or any(
            len(e) != 1 for e in by_quarter.values()
        ):
            continue
        printed = comparative_quarters(reprinted[annual.line])
        year = [next(iter(by_quarter[q])) for q in (1, 2, 3)]
        if any(len(printed.get(e, ())) != 1 for e in year):
            continue
        found.append(
            Carved(
                line=annual.line,
                fiscal_tag=annual.fiscal_tag,
                annual=annual.value,
                reprints={e: printed[e][0] for e in year},
            )
        )
    return found


def carved_following(
    moved: Sequence[YearBasis],
    reprinted: Sequence[YearBasis],
    parents: dict[tuple, tuple[str, Decimal]],
    carved: Sequence[Carved],
) -> list[Carved]:
    """The carved line-years that follow the lines they were carved out of.

    The mirror of a folded line (:func:`in_whole_sections`): where a
    section's lines moved onto next year's comparatives, its total was
    reprinted unchanged, and the carved lines' reprinted nine months, more
    than the total's rounding, account for what the moved lines lost, each
    by its weight under the total, next year's 10-Qs carved the carved
    lines out of them. The year's 10-K prints the carved lines, so it
    stands on the comparatives' basis, and the carved lines' quarters are
    next year's reprints of them. As filed, they were inside the lines they
    came out of: zero in each quarter, so the 10-K's figure is Q4's, and
    the two lines add up to the same Q4 on either basis. AMD's 2024 fourth
    quarter: depreciation and amortization 172 million restated (-1,638 as
    filed: 671 less nine months filed with the amortization inside), and
    amortization of acquisition-related intangibles 583 (2,393 as filed),
    755 either way.
    """
    totals = {(*y.line, y.fiscal_tag): y for y in reprinted if y.by_ytd}

    def section(key: tuple) -> Optional[tuple[tuple, Decimal]]:
        if key not in parents:
            return None
        parent, weight = parents[key]
        total = (*key[:2], parent, key[3])
        return (total, weight) if total in totals else None

    carved_in: dict[tuple, list[tuple[Carved, Decimal]]] = {}
    for c in carved:
        if found := section((*c.line, c.fiscal_tag)):
            carved_in.setdefault(found[0], []).append((c, found[1]))
    changed: dict[tuple, list[tuple[YearBasis, Decimal]]] = {}
    for y in moved:
        own = (*y.line, y.fiscal_tag)
        if y.by_ytd and not _sign_only(y) and (found := section(own)):
            if found[0] in carved_in:
                changed.setdefault(found[0], []).append((y, found[1]))

    following: list[Carved] = []
    for key, lines in changed.items():
        total = totals[key]
        allowance = max(total.tolerance, total.rounding)
        if abs(total.comparative - total.own) > allowance:
            continue
        allowance += sum((y.rounding for y, _ in lines), Decimal(0))
        moved_by = sum((w * (y.comparative - y.own) for y, w in lines), Decimal(0))
        lines_in = carved_in[key]
        in_by = sum((w * c.nine for c, w in lines_in), Decimal(0))
        if abs(in_by) <= allowance or abs(moved_by + in_by) > allowance:
            continue
        following += [c for c, _ in lines_in]
    return following


def onto_reprints(c: Carved) -> YearBasis:
    """A carved line's year, on next year's reprints of its quarters."""
    return YearBasis(
        line=c.line,
        fiscal_tag=c.fiscal_tag,
        annual=c.annual,
        next_annual=None,
        own=Decimal(0),
        comparative=c.nine,
        replacements={e: r.value for e, r in c.reprints.items()},
        sources={e: r.filing_id for e, r in c.reprints.items()},
        rounding=sum(
            (reprint_tolerance_of(r.value) for r in c.reprints.values()), Decimal(0)
        ),
        by_ytd=True,
    )


#: A discrete row's columns that say which filing and period it is.
_FILING_COLUMNS = [
    "filing_id",
    "form_type",
    "fiscal_filing_id",
    "filing_period_end",
    "filing_fiscal_year",
    "fiscal_quarter",
    "filing_fiscal_tag",
    "fiscal_year",
    "fiscal_tag",
    "source_type",
    "annual_period_end",
    "period_end",
    "period",
    "is_prior",
]


def with_carved_quarters(
    discrete: pl.DataFrame,
    carved: Sequence[Carved],
    parents: dict[tuple, tuple[str, Decimal]],
) -> tuple[pl.DataFrame, list[Carved]]:
    """``discrete`` with each carved line's quarters as filed, and the
    carved line-years that got them.

    A quarter as filed is zero, in the year's own 10-Q, under the 10-Q's
    row of the section total; a line whose section total lacks a row in
    one of the quarters gets none.
    """
    built: list[Carved] = []
    frames: list[pl.DataFrame] = []
    for c in carved:
        company_id, statement, label = c.line
        parent, _ = parents[(*c.line, c.fiscal_tag)]
        totals = ordering.sort(
            discrete.filter(
                (pl.col("company_id") == company_id)
                & (pl.col("statement") == statement)
                & (pl.col("normalized_label") == parent)
                & (pl.col("axis") == "")
                & (pl.col("fiscal_tag") == c.fiscal_tag)
                & pl.col("period_end").is_in(list(c.reprints))
                & ~pl.col("is_prior")
                & ~pl.col("is_comparative_backfill")
            ),
            ["period_end", "id"],
        ).unique("period_end", keep="first", maintain_order=True)
        template = ordering.sort(
            discrete.filter(
                (pl.col("company_id") == company_id)
                & (pl.col("statement") == statement)
                & (pl.col("normalized_label") == label)
                & (pl.col("axis") == "")
            ),
            ["period_end", "id"],
        ).head(1)
        if totals.height != len(c.reprints) or template.is_empty():
            continue
        filing = [col for col in _FILING_COLUMNS if col in discrete.columns]
        line = template.drop(filing).join(
            totals.select(*filing, pl.col("id").alias("_total")), how="cross"
        )
        frames.append(
            line.with_columns(
                abs_hash_expr(
                    "quarterly-carved",
                    pl.col("company_id"),
                    pl.col("statement"),
                    pl.col("normalized_label"),
                    pl.col("axis"),
                    pl.col("member"),
                    pl.col("period_end"),
                ).alias("id"),
                pl.col("_total").alias("parent_id"),
                pl.lit(Decimal(0), DECIMAL).alias("value"),
                pl.lit(None, DECIMAL).alias("comparative_value"),
                pl.lit(None, pl.Date).alias("comparative_period_end"),
                pl.lit(None, DECIMAL).alias("anchor_value"),
                pl.when(pl.col("fiscal_quarter") == 3)
                .then(pl.lit(Decimal(0), DECIMAL))
                .otherwise(pl.lit(None, DECIMAL))
                .alias("q3_ytd"),
                pl.lit(False).alias("drop_ytd"),
                pl.lit(False).alias("prefer_ytd_anchor"),
                pl.lit(False).alias("off_basis"),
                pl.lit(False).alias("is_duplicate"),
                pl.lit(False).alias("is_comparative_backfill"),
                pl.lit(True).alias("is_synthetic"),
            ).select(discrete.columns)
        )
        built.append(c)
    if not frames:
        return discrete, built
    return pl.concat([discrete, *frames], how="vertical_relaxed"), built


def moved_frame(moved: Sequence[YearBasis]) -> pl.DataFrame:
    """The moved line-years, for ``--dump-dir``."""
    return frame_of(
        ((*y.line, y.fiscal_tag, y.annual, y.own, y.comparative) for y in moved),
        {
            "company_id": pl.Int32,
            "statement": pl.String,
            "normalized_label": pl.String,
            "fiscal_tag": pl.Int32,
            "annual": DECIMAL,
            "own": DECIMAL,
            "comparative": DECIMAL,
        },
    )


def _reprints(years: Sequence[YearBasis], value: str, filing: str) -> pl.DataFrame:
    """Each year's comparative quarters and the 10-Qs that printed them."""
    return frame_of(
        (
            (*y.line, period_end, reprint, y.sources.get(period_end))
            for y in years
            for period_end, reprint in y.replacements.items()
        ),
        {
            "company_id": pl.Int32,
            "statement": pl.String,
            "normalized_label": pl.String,
            "period_end": pl.Date,
            value: DECIMAL,
            filing: pl.Int32,
        },
    )


def with_moved_priors(
    discrete: pl.DataFrame, moved: Sequence[YearBasis]
) -> pl.DataFrame:
    """``discrete`` with the hidden quarters of moved years shown.

    A prior quarter is a copy of next year's comparative. It is off basis
    when the year as filed contradicts it, which is the restated basis
    showing through; once the year moves onto that basis it is the quarter:
    Apple's fiscal 2009 first and second quarters, from its fiscal 2010
    10-Qs. A cash flow line's year to date that subtracted no quarter
    (Apple's nine months, beside a half year on another basis) becomes its
    third quarter as next year reprinted it.
    """
    if not moved:
        return discrete
    periods = _reprints(moved, "_restated", "_restated_filing").join(
        frame_of(
            ((*y.line, y.by_ytd) for y in moved),
            {
                "company_id": pl.Int32,
                "statement": pl.String,
                "normalized_label": pl.String,
                "_by_ytd": pl.Boolean,
            },
        ).unique(),
        on=LINE,
    )
    joined = discrete.join(
        periods.select(*LINE, "period_end", "_restated", "_by_ytd"),
        on=[*LINE, "period_end"],
        how="left",
    )
    moved_here = pl.col("_restated").is_not_null()
    ytd = (
        pl.col("_by_ytd").fill_null(False)
        & pl.col("drop_ytd")
        & ~pl.col("is_prior")
        & (pl.col("period") == "YTD")
        & (pl.col("axis") == "")
        & ~pl.col("is_comparative_backfill")
    )
    shown = moved_here & (pl.col("off_basis") | ytd)
    return joined.with_columns(
        pl.when(moved_here & ytd)
        .then(pl.col("_restated"))
        .otherwise(pl.col("value"))
        .alias("value"),
        pl.when(shown).then(False).otherwise(pl.col("drop_ytd")).alias("drop_ytd"),
        pl.when(shown).then(False).otherwise(pl.col("off_basis")).alias("off_basis"),
    ).drop("_restated", "_by_ytd")


def with_restated_values(
    discrete: pl.DataFrame,
    moved: Sequence[YearBasis],
    reprinted: Sequence[YearBasis] = (),
) -> pl.DataFrame:
    """The comparative that replaces an own quarter, and the one that only differs.

    ``restated_value`` and ``restated_filing_id`` are set on the quarters of
    a moved year: the value shown. ``reprint_value`` and
    ``reprint_filing_id`` are set wherever next year's 10-Q printed the
    quarter otherwise, moved or not, so the later figure is kept beside a
    quarter that stays as filed.
    """
    restated = _reprints(moved, "restated", "restated_filing")
    later = _reprints(reprinted, "reprint", "reprint_filing")
    eligible = (
        (pl.col("axis") == "")
        & ~pl.col("is_abstract")
        & ~pl.col("drop_ytd")
        & ~pl.col("is_comparative_backfill")
    )
    # A later 10-Q's per-share reprint can be split-adjusted (Tesla's 2022
    # EPS, 2.86 as filed against the 0.95 the 2023 10-Q reprinted after the
    # split), so it is kept beside a quarter only where a moved year's EPS
    # follows (:mod:`.restated_eps`), which checks it against the shares.
    beside = eligible & ~is_per_share()
    joined = discrete.join(restated, on=[*LINE, "period_end"], how="left").join(
        later, on=[*LINE, "period_end"], how="left"
    )
    # A reprint in millions of a quarter filed in thousands differs by its
    # rounding alone, and one tagged with the other sign by its sign alone
    # (Netflix's 2012 10-Qs reprinting content additions as positive); either
    # restates nothing.
    tolerance = pl.max_horizontal(
        pl.col("value").abs() / 1000,
        pl.lit(1, DECIMAL),
        reprint_tolerance(pl.col("reprint")),
    )
    differs = ((pl.col("reprint") - pl.col("value")).abs() > tolerance) & (
        (pl.col("reprint") + pl.col("value")).abs() > tolerance
    )
    return joined.with_columns(
        pl.when(eligible).then(pl.col("restated")).alias("restated_value"),
        pl.when(eligible).then(pl.col("restated_filing")).alias("restated_filing_id"),
        pl.when(beside & differs).then(pl.col("reprint")).alias("reprint_value"),
        pl.when(beside & differs)
        .then(pl.col("reprint_filing"))
        .alias("reprint_filing_id"),
    ).drop("restated", "restated_filing", "reprint", "reprint_filing")


# --- Members follow a moved line-year ------------------------------------------


def reprint_adds_up(
    members: dict[str, Decimal], restated: Decimal, splits: Sequence[Sequence[str]]
) -> bool:
    """The reprinted members, or one known split of them, add up to the restated line.

    Rounded members may miss it by half a unit each, up to 0.1%. An axis that
    holds a subtotal beside its parts only adds up through a split. A known
    split may need members the reprint prints beside it that later years
    dropped: Uber's 2021 10-Qs reprint 2020 as Mobility, Delivery, Freight
    and All Other revenue, while the split inferred from 2022 on has the
    first three only.
    """

    def close(values: list[Decimal]) -> bool:
        if len(values) < 2:
            return False
        gap = abs(sum(values, Decimal(0)) - restated)
        unit = max(reprint_tolerance_of(v) for v in values)
        return gap <= min(unit * len(values), abs(restated) / 1000)

    if close(list(members.values())):
        return True
    for split in splits:
        if not all(m in members for m in split):
            continue
        base = [members[m] for m in split]
        others = [v for m, v in members.items() if m not in split]
        if len(others) > MAX_BESIDE_SPLIT:
            others = []
        for size in range(len(others) + 1):
            if any(
                close(base + list(extra))
                for extra in itertools.combinations(others, size)
            ):
                return True
    return False


def following_members(
    moved: Sequence[YearBasis],
    normalized: pl.DataFrame,
    filings: pl.DataFrame,
    breakdowns: pl.DataFrame,
) -> pl.DataFrame:
    """Next year's reprint of each moved quarter, axis by axis, where it adds up.

    A line-year that moved onto next year's comparatives leaves its members
    on the filed basis, so they no longer add up to the line: S&P Global's
    2012 quarters moved off McGraw-Hill Education when the FY2012 10-K put it
    in discontinued operations, while the segments kept it. The reprint that
    restated the line printed the members too (dedup hid them as a recast);
    they replace the quarter's members on that axis when they add up to the
    restated quarter. The earliest such 10-Q wins.

    Members of a per-share line (EPS by class of stock) add up to nothing,
    and the line followed because the shares checked its reprints, so they
    take the earliest reprint as it is, where all three quarters have one:
    Meta's 2016 Class A and B diluted EPS, 0.60, 0.78 and 0.90 as its 2017
    10-Qs reprinted them, beside a Q4 of 1.21.
    """
    replaced = frame_of(
        (
            (*y.line, y.fiscal_tag, period_end, value)
            for y in moved
            for period_end, value in y.replacements.items()
        ),
        {
            "company_id": pl.Int32,
            "statement": pl.String,
            "normalized_label": pl.String,
            "fiscal_tag": pl.Int32,
            "period_end": pl.Date,
            "restated": DECIMAL,
        },
    )
    if replaced.is_empty():
        return normalized.clear()
    later = filings.select(
        pl.col("id").alias("filing_id"),
        "filing_date",
        pl.col("fiscal_period_end").alias("reprint_period_end"),
    )
    candidates = (
        normalized.filter(
            (pl.col("form_type") == "10-Q")
            & (pl.col("period") == "Q")
            & (pl.col("axis") != "")
            & ~pl.col("is_abstract")
            & pl.col("value").is_not_null()
        )
        .join(replaced, on=[*LINE, "period_end"], how="inner")
        .join(later, on="filing_id", how="inner")
        .with_columns(is_per_share().alias("_per_share"))
        .filter(
            within(
                days_between(pl.col("reprint_period_end"), pl.col("period_end")),
                YEAR_GAP_DAYS,
            )
        )
    )
    if candidates.is_empty():
        return normalized.clear()
    # One row per member of a filing; a slot tagged twice keeps the first.
    candidates = ordering.distinct_on(
        candidates,
        [*LINE, "axis", "member", "period_end", "filing_id"],
        ["is_duplicate", "id"],
    )
    splits = grouped(
        breakdowns.filter(pl.col("parent_member") == "").iter_rows(named=True),
        lambda b: (b["company_id"], b["statement"], b["normalized_label"], b["axis"]),
    )
    slot = [*LINE, "axis", "period_end"]
    chosen: list[tuple] = []
    for key, rows in candidates.group_by([*slot, "restated"], maintain_order=True):
        restated = key[-1]
        by_filing = grouped(rows.iter_rows(named=True), lambda r: r["filing_id"])
        axis_splits = [b["members"] for b in splits.get(key[:4], [])]
        for filing_id, members in sorted(
            by_filing.items(), key=lambda f: (f[1][0]["filing_date"], f[0])
        ):
            values = {m["member"]: m["value"] for m in members}
            if members[0]["_per_share"] or reprint_adds_up(
                values, restated, axis_splits
            ):
                chosen.append((*key[:-1], filing_id))
                break
    picked = frame_of(
        chosen,
        {
            "company_id": pl.Int32,
            "statement": pl.String,
            "normalized_label": pl.String,
            "axis": pl.String,
            "period_end": pl.Date,
            "filing_id": pl.Int32,
        },
    )
    followed = candidates.join(picked, on=[*slot, "filing_id"], how="semi")
    # A per-share member series follows its year whole or not at all: each
    # of Q1-Q3 followed now or a prior period, which is a reprint already.
    series = [*LINE, "axis", "member", "fiscal_tag"]
    priors = normalized.filter(
        is_prior_filing(pl.col("filing_id"))
        & (pl.col("period") == "Q")
        & (pl.col("axis") != "")
    ).join(replaced, on=[*LINE, "period_end"], how="inner")
    whole = (
        pl.concat(
            [
                followed.filter(pl.col("_per_share")).select(*series, "period_end"),
                priors.select(*series, "period_end"),
            ]
        )
        .group_by(series)
        .agg(pl.col("period_end").n_unique().alias("_quarters"))
        .filter(pl.col("_quarters") == 3)
    )
    return pl.concat(
        [
            followed.filter(~pl.col("_per_share")),
            followed.filter(pl.col("_per_share")).join(whole, on=series, how="semi"),
        ]
    ).drop("_per_share")


def _with_prior_members_restated(
    restated: pl.DataFrame, moved: Sequence[YearBasis]
) -> pl.DataFrame:
    """A moved quarter's prior-period members on the restated basis.

    A prior period is a copy of next year's comparative, a reprint already,
    so Q4 subtracts it among the three restated quarters (Meta's 2016 Class
    A EPS, whose first two quarters of 2016 are reprints only in effect).
    """
    quarters = _reprints(moved, "_restated", "_restated_filing").select(
        *LINE, "period_end"
    )
    prior_member = (
        pl.col("is_prior")
        & (pl.col("axis") != "")
        & pl.col("restated_value").is_null()
        & pl.col("_moved")
    )
    return (
        restated.join(
            quarters.with_columns(pl.lit(True).alias("_moved")),
            on=[*LINE, "period_end"],
            how="left",
        )
        .with_columns(pl.col("_moved").fill_null(False))
        .with_columns(
            pl.when(prior_member)
            .then(pl.col("value"))
            .otherwise(pl.col("restated_value"))
            .alias("restated_value"),
            pl.when(prior_member)
            .then(pl.col("filing_id"))
            .otherwise(pl.col("restated_filing_id"))
            .alias("restated_filing_id"),
        )
        .drop("_moved")
    )


def with_restated_members(
    restated: pl.DataFrame,
    moved: Sequence[YearBasis],
    normalized: pl.DataFrame,
    filings: pl.DataFrame,
    breakdowns: pl.DataFrame,
) -> pl.DataFrame:
    """``restated`` with each followed quarter's members swapped for the reprint.

    The reprint rows take the moved quarter's fiscal tag and quarter from its
    line, and their value as ``restated_value``, so Q4 subtracts the three
    restated quarters on that axis.
    """
    restated = _with_prior_members_restated(restated, moved)
    reprints = following_members(moved, normalized, filings, breakdowns)
    if reprints.is_empty():
        return restated
    slot = [*LINE, "axis", "period_end"]
    line = restated.filter(
        (pl.col("axis") == "") & pl.col("restated_value").is_not_null()
    )
    line_cols = [
        "fiscal_filing_id",
        "filing_period_end",
        "filing_fiscal_year",
        "fiscal_quarter",
        "filing_fiscal_tag",
        "fiscal_year",
        "fiscal_tag",
        "annual_period_end",
    ]
    context = ordering.distinct_on(
        line.select(*LINE, "period_end", *line_cols),
        [*LINE, "period_end"],
        ["fiscal_tag"],
    )
    added = (
        reprints.drop([c for c in line_cols if c in reprints.columns], strict=False)
        .join(context, on=[*LINE, "period_end"], how="inner")
        .with_columns(
            *unreduced(),
            pl.lit("calculated").alias("source_type"),
            pl.lit(False).alias("is_comparative_backfill"),
            pl.lit(False).alias("is_duplicate"),
            pl.col("value").alias("restated_value"),
            pl.col("filing_id").alias("restated_filing_id"),
            pl.col("value").alias("reprint_value"),
            pl.col("filing_id").alias("reprint_filing_id"),
        )
    )
    # A reprint from the filing the quarter already came from keeps the
    # nine months printed beside it, which Q4 subtracts (Apple's fiscal
    # 2009 regions: Q1 and Q2 have no split, only the nine months do).
    nine = restated.filter(pl.col("q3_ytd").is_not_null()).select(
        *slot, "member", "filing_id", pl.col("q3_ytd").alias("_q3_ytd")
    )
    added = (
        added.join(nine, on=[*slot, "member", "filing_id"], how="left")
        .with_columns(pl.coalesce("_q3_ytd", "q3_ytd").alias("q3_ytd"))
        .drop("_q3_ytd")
    )
    kept = restated.join(added.select(slot).unique(), on=slot, how="anti")
    return pl.concat(
        [kept, added.select(restated.columns).cast(dtypes_of(restated.schema))],
        how="vertical",
    )
