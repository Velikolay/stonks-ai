"""Moving a year's quarters onto next year's comparatives.

Next year's 10-Qs reprint this year's quarters as comparatives. An
undimensioned income-statement line's year moves onto them when they still
fit under its 10-K (the 10-K less them keeps its sign) and either

- its own first three quarters overshoot the 10-K by more than 5%, so Q4
  would reverse the year, or
- next year's 10-K reprinted the year unchanged while next year's 10-Qs
  reprinted the quarters otherwise, so the 10-K already stood on the
  comparatives' basis and the year less its own quarters would mix two.

The comparatives then replace the three quarters and Q4 becomes the 10-K
minus them. Each line is read and decided on its own (:func:`line_years`,
:func:`moved_years`). Per-share amounts and share counts stay on the filed
quarters. A moved quarter's members follow axis by axis onto next year's
reprint of them when it adds up to the restated quarter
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

from ...records import frame_of, grouped, records
from ...rules import ordering
from ...rules.periods import (
    ANNUAL_FORMS,
    YEAR_GAP_DAYS,
    consecutive_quarters,
    days_between,
    within,
)
from ...rules.prior_periods import is_prior_filing
from ...rules.rounding import reprint_tolerance, reprint_tolerance_of
from ...rules.units import is_per_share

LINE = ["company_id", "statement", "normalized_label"]
#: Most members beside a known split whose combinations are tried.
MAX_BESIDE_SPLIT = 8
#: Own quarters this far past the 10-K would reverse the year in Q4.
OVERSHOOT = Decimal("1.05")
DECIMAL = pl.Decimal(38, 10)


def _income_lines() -> pl.Expr:
    """Undimensioned income-statement amounts: the lines a restatement moves."""
    return (
        (pl.col("statement") == "Income Statement")
        & (pl.col("axis") == "")
        & ~pl.col("is_abstract")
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

    @property
    def statement_year(self) -> tuple:
        company_id, statement, _ = self.line
        return company_id, statement, self.fiscal_tag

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
    return [y for y in years if y.comparatives_fit and (y.overshoots or y.can_follow)]


# --- Frames in and out -------------------------------------------------------


def paired_years(
    quarters: pl.DataFrame, discrete: pl.DataFrame, tagged: pl.DataFrame
) -> list[YearBasis]:
    """Every income line's years that next year's 10-Qs reprinted in full."""
    comparatives = quarters.filter(
        _income_lines()
        & pl.col("comparative_value").is_not_null()
        & within(
            days_between(pl.col("period_end"), pl.col("comparative_period_end")),
            YEAR_GAP_DAYS,
        )
    )
    own = discrete.filter(
        _income_lines()
        & pl.col("fiscal_quarter").is_in([1, 2, 3])
        & pl.col("fiscal_tag").is_not_null()
        & pl.col("value").is_not_null()
        & ~pl.col("drop_ytd")
        & ~pl.col("is_comparative_backfill")
        & ~pl.col("is_non_additive")
        & ~is_per_share()
    )
    annual = tagged.filter(
        pl.col("source_type").is_in(ANNUAL_FORMS)
        & _income_lines()
        & (pl.col("period") == "YTD")
    )
    own_by_line = grouped(records(own, OwnQuarter, key=LINE), lambda r: r.line)
    printed_by_line = grouped(
        records(comparatives, Comparative, key=LINE), lambda r: r.line
    )
    annual_by_line = grouped(records(annual, Annual, key=LINE), lambda r: r.line)
    return [
        year
        for line, own_quarters in own_by_line.items()
        for year in line_years(
            own_quarters,
            printed_by_line.get(line, []),
            annual_by_line.get(line, []),
        )
    ]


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
        # Per-share amounts stay on the filed quarters, as they are not
        # detected as moved either: a line that follows a moved year would
        # take a later 10-Q's split-adjusted reprint (Tesla's 2022 EPS, 2.86
        # as filed against the 0.95 the 2023 10-Q reprinted after the split).
        & ~is_per_share()
    )
    joined = discrete.join(restated, on=[*LINE, "period_end"], how="left").join(
        later, on=[*LINE, "period_end"], how="left"
    )
    # A reprint in millions of a quarter filed in thousands differs by its
    # rounding alone, which restates nothing.
    differs = (pl.col("reprint") - pl.col("value")).abs() > pl.max_horizontal(
        pl.col("value").abs() / 1000,
        pl.lit(1, DECIMAL),
        reprint_tolerance(pl.col("reprint")),
    )
    return joined.with_columns(
        pl.when(eligible).then(pl.col("restated")).alias("restated_value"),
        pl.when(eligible).then(pl.col("restated_filing")).alias("restated_filing_id"),
        pl.when(eligible & differs).then(pl.col("reprint")).alias("reprint_value"),
        pl.when(eligible & differs)
        .then(pl.col("reprint_filing"))
        .alias("reprint_filing_id"),
    ).drop("restated", "restated_filing", "reprint", "reprint_filing")


# --- Members follow a moved line-year ------------------------------------------

#: The 10-Q that reprints a quarter a year later ends this many days after it.
_REPRINT_DAYS = (340, 380)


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
        .filter(
            within(
                days_between(pl.col("reprint_period_end"), pl.col("period_end")),
                _REPRINT_DAYS,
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
            if reprint_adds_up(values, restated, axis_splits):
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
    return candidates.join(picked, on=[*slot, "filing_id"], how="semi")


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
            pl.lit("calculated").alias("source_type"),
            pl.lit(False).alias("is_comparative_backfill"),
            pl.lit(None, DECIMAL).alias("anchor_value"),
            pl.lit(False).alias("is_non_additive"),
            pl.lit(False).alias("is_per_share"),
            is_prior_filing(pl.col("filing_id")).alias("is_prior"),
            pl.lit(False).alias("drop_ytd"),
            pl.lit(None, DECIMAL).alias("q3_ytd"),
            pl.lit(False).alias("prefer_ytd_anchor"),
            pl.lit(False).alias("is_duplicate"),
            pl.col("value").alias("restated_value"),
            pl.col("filing_id").alias("restated_filing_id"),
            pl.col("value").alias("reprint_value"),
            pl.col("filing_id").alias("reprint_filing_id"),
        )
    )
    kept = restated.join(added.select(slot).unique(), on=slot, how="anti")
    return pl.concat(
        [kept, added.select(restated.columns).cast(restated.schema)],
        how="vertical",
    )
