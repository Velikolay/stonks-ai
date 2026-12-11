"""The fact layer every normalization stage starts from.

Raw facts with their ``rewrite`` overrides applied, optionally with the
``clone`` copies beside them, and with conflicting facts removed. Stages
differ in which conflicts they drop, so the two rules are named side by side.
"""

from __future__ import annotations

from enum import Enum

import polars as pl

from ..inputs import CompanyData
from .openings import is_opening_fact
from .signs import with_signs_their_filings_add_up
from .units import is_per_share, is_weighted_average_shares

#: A fact's slot: two facts here that disagree on the value conflict.
SLOT = (
    "company_id",
    "statement",
    "concept",
    "label",
    "axis",
    "member",
    "member_label",
    "period_end",
    "form_type",
    "period",
)

#: A footnote reference a filer printed after a member's name ("Taiwan (3)",
#: "Online stores (1)"): NVIDIA's fiscal 2027 10-Qs number their regions so,
#: and the latest label naming a member renamed every period of it.
FOOTNOTE_MARK = r"\s*\(\d{1,2}\)\s*$"


def without_footnote_mark(label: pl.Expr) -> pl.Expr:
    """``label`` without a trailing footnote reference."""
    return label.str.replace(FOOTNOTE_MARK, "")


REWRITTEN = ("concept", "weight", "axis", "member", "member_label")

#: Cuts a fact can be shown on when it is filed beside an axis total. The
#: parser keeps these axes from segment notes; ConsolidationItemsAxis is only
#: ever the total's axis here, never the slice's.
SLICE_AXES = frozenset(
    f"{ns}:{name}"
    for ns in ("srt", "us-gaap")
    for name in (
        "StatementBusinessSegmentsAxis",
        "StatementGeographicalAxis",
        "ProductOrServiceAxis",
    )
) | {
    "ifrs-full:SegmentsAxis",
    "ifrs-full:GeographicalAreasAxis",
    "ifrs-full:ProductsAndServicesAxis",
}


#: Raw segment axes, shown as :data:`SEGMENT_AXIS_LABEL` once grouping has
#: run. The name is given after grouping, not by an axis override, because an
#: override's axis label keeps a member out of the group of its twin on
#: Product or Geographical (Apple's Americas segment beside the Americas
#: region).
SEGMENT_AXES = frozenset(
    {
        "us-gaap:StatementBusinessSegmentsAxis",
        "srt:StatementBusinessSegmentsAxis",
        "ifrs-full:SegmentsAxis",
    }
)
SEGMENT_AXIS_LABEL = "Business Segment"


def display_axis(axis: pl.Expr) -> pl.Expr:
    """The normalized axis, with a raw segment axis named ``Business Segment``."""
    return (
        pl.when(axis.is_in(list(SEGMENT_AXES)))
        .then(pl.lit(SEGMENT_AXIS_LABEL))
        .otherwise(axis)
    )


def on_real_slice(facts: pl.DataFrame, dimensions: pl.DataFrame) -> pl.DataFrame:
    """Show a fact filed under an axis total on its one real slice.

    Segment notes tag a segment's amount twice: ConsolidationItemsAxis =
    OperatingSegmentsMember, the whole of the segments, and the segment
    itself on StatementBusinessSegmentsAxis. edgartools reports the first
    axis, with a member such as "Operating Segments - Google Cloud", so the
    amount misses the segment's revenue. When the stored axis's coordinate is
    an axis total and exactly one coordinate is not, the fact takes that
    coordinate's axis, member and label, the key a single-dimension fact on
    that segment has. A fact whose filing tags that slot on its own with
    another value keeps its axis, so the two do not conflict.
    """
    if dimensions.is_empty() or facts.is_empty():
        return facts
    real = dimensions.filter(~pl.col("is_default"))
    one_slice = (
        real.group_by("fact_id")
        .agg(pl.len().alias("slices"))
        .filter(pl.col("slices") == 1)
        .select("fact_id")
    )
    slice_coordinate = real.join(one_slice, on="fact_id", how="semi").filter(
        pl.col("axis").is_in(list(SLICE_AXES))
    )
    totals = dimensions.filter(pl.col("is_default")).select(
        "fact_id", pl.col("axis").alias("total_axis")
    )
    moves = (
        facts.select("id", "axis")
        .join(totals, left_on=["id", "axis"], right_on=["fact_id", "total_axis"])
        .join(slice_coordinate, left_on="id", right_on="fact_id")
        .filter(pl.col("axis_right") != pl.col("axis"))
        .select(
            "id",
            pl.col("axis_right").alias("s_axis"),
            pl.col("member").alias("s_member"),
            pl.col("member_label").alias("s_member_label"),
        )
        .unique("id")
    )
    if moves.is_empty():
        return facts

    slot = ["filing_id", "concept", "statement", "period_end", "period"]
    moved = facts.join(moves, on="id", how="inner")
    clashes = moved.join(
        facts.select(
            *slot,
            pl.col("axis").alias("s_axis"),
            pl.col("member").alias("s_member"),
            pl.col("value").alias("twin_value"),
        ),
        on=[*slot, "s_axis", "s_member"],
        how="inner",
        nulls_equal=True,
    ).filter(pl.col("twin_value") != pl.col("value"))
    moves = moves.join(clashes.select("id"), on="id", how="anti")

    return (
        facts.join(moves, on="id", how="left")
        .with_columns(
            pl.coalesce("s_axis", "axis").alias("axis"),
            pl.coalesce("s_member", "member").alias("member"),
            pl.coalesce("s_member_label", "member_label").alias("member_label"),
        )
        .drop("s_axis", "s_member", "s_member_label")
    )


def without_finer_cuts(facts: pl.DataFrame, dimensions: pl.DataFrame) -> pl.DataFrame:
    """Drop a fact that a filing tagged beside its own slot with another dimension.

    edgartools stores a fact's first axis only. A filing that cuts an amount
    further prints it twice on that axis and member, once alone and once with
    a second coordinate, and the two would conflict. Microsoft's fiscal 2016
    first-quarter 10-Q tags Corporate and Other operating income as -1,274
    and, with ``IncomeStatementLocationAxis`` = impairment, integration and
    restructuring, as 0; the conflict dropped the segment amount. When facts
    of one filing share a stored slot, those with more real (non-default)
    coordinates than the fewest are a finer cut and are dropped. A fact
    without stored coordinates is compared with nothing.
    """
    if dimensions.is_empty() or facts.is_empty():
        return facts
    real = (
        dimensions.filter(~pl.col("is_default"))
        .group_by("fact_id")
        .agg(pl.len().alias("coordinates"))
    )
    slot = [
        "filing_id",
        "statement",
        "concept",
        "axis",
        "member",
        "period_end",
        "period",
    ]
    counted = facts.join(real, left_on="id", right_on="fact_id", how="left")
    finer = (pl.col("coordinates") > pl.col("coordinates").min().over(slot)).fill_null(
        False
    )
    dimensioned = pl.col("axis").fill_null("") != ""
    return counted.filter(~(dimensioned & finer)).drop("coordinates")


#: Axes whose members are classes of stock.
SHARE_CLASS_AXES = r"(?i):(StatementClassOfStockAxis|ClassesOfShareCapitalAxis)$"


def without_summed_per_share(facts: pl.DataFrame) -> pl.DataFrame:
    """Drop an undimensioned per-share amount that is the sum of its members.

    A face statement that prints earnings per share by class of stock has no
    total: edgartools gives the line one anyway, the sum of the classes'
    values, which is no per-share figure. Visa's fiscal 2014 second-quarter
    10-Q reads 6.10 (Class A 2.52 + B 1.06 + C 2.52); Alphabet's 2016 10-Qs
    24.08 (four members of 6.02 each). Such an amount, equal to the sum of at
    least two members of the same filing, concept and period, is dropped; a
    filing that tags its own total (one per-share figure beside a class split
    that does not add up to it) keeps it. Per-share is read as the parser
    reads it (``units.is_per_share``): by unit, else by concept name.

    Only share-class members count. Moody's 2018 10-Qs print diluted EPS
    beside "Under Previous Accounting Guidance" and "Effect of Change"
    columns on ``AdjustmentsForNewAccountingPronouncementsAxis``, which add
    up to it, and its EPS is real.
    """
    if facts.is_empty():
        return facts
    per_share = is_per_share()
    slot = ["filing_id", "statement", "concept", "period_end", "period"]
    dimensioned = pl.col("axis").fill_null("") != ""
    share_class = pl.col("axis").fill_null("").str.contains(SHARE_CLASS_AXES)
    sums = (
        facts.filter(per_share & dimensioned & share_class)
        .group_by(slot)
        .agg(
            pl.col("value").sum().alias("_members_sum"),
            pl.len().alias("_members"),
        )
    )
    if sums.is_empty():
        return facts
    joined = facts.join(sums, on=slot, how="left")
    summed = (
        per_share
        & ~dimensioned
        & (pl.col("_members") >= 2)
        & ((pl.col("value") - pl.col("_members_sum")).abs() < 0.005)
    ).fill_null(False)
    return joined.filter(~summed).drop("_members_sum", "_members")


#: How far share classes' EPS must differ for their counts not to add up.
CLASSES_DIFFER = 0.05


def without_summed_share_counts(facts: pl.DataFrame) -> pl.DataFrame:
    """Drop an undimensioned share count summed from classes that earn differently.

    edgartools totals a share count printed only by class of stock, as it
    does EPS (:func:`without_summed_per_share`). Where the classes earn the
    same per share, the sum is the company's count: Alphabet's Class A, B
    and C each earned 6.02 in 2016, and net income over their sum is that.
    Where they do not, the classes convert at different rates and the sum
    is no count at all: Visa's fiscal 2026 first-quarter 10-Q tags diluted
    shares only by class, 1,933 million Class A, which already counts the
    other classes as converted, beside 5, 120 and 9 million of B-1, B-2 and
    C, and edgartools adds them to 2,067 million. Such a sum, of at least
    two share-class members of the same filing, concept and period, is
    dropped where that filing's EPS by class differs between classes for
    the period by more than :data:`CLASSES_DIFFER` of the largest: Visa's
    B-1 earned 4.71 to Class A's 3.03, where Alphabet's classes at times
    differ by a cent of rounding (A 2.12, C 2.11).
    """
    if facts.is_empty():
        return facts
    slot = ["filing_id", "statement", "concept", "period_end", "period"]
    dimensioned = pl.col("axis").fill_null("") != ""
    share_class = pl.col("axis").fill_null("").str.contains(SHARE_CLASS_AXES)
    shares = is_weighted_average_shares() & ~pl.col("is_abstract").fill_null(False)
    eps = pl.col("concept").str.contains(r"(?i):EarningsPerShare")
    unequal = (
        facts.filter(eps & dimensioned & share_class)
        .group_by("filing_id", "concept", "period_end", "period")
        .agg(
            (pl.col("value").max() - pl.col("value").min()).alias("_spread"),
            pl.col("value").abs().max().alias("_largest"),
        )
        .filter(pl.col("_spread") > CLASSES_DIFFER * pl.col("_largest"))
        .select("filing_id", "period_end", "period")
        .unique()
        .with_columns(pl.lit(True).alias("_unequal"))
    )
    if unequal.is_empty():
        return facts
    sums = (
        facts.filter(shares & dimensioned & share_class)
        .group_by(slot)
        .agg(
            pl.col("value").sum().alias("_members_sum"),
            pl.len().alias("_members"),
        )
    )
    joined = facts.join(sums, on=slot, how="left").join(
        unequal, on=["filing_id", "period_end", "period"], how="left", nulls_equal=True
    )
    summed = (
        shares
        & ~dimensioned
        & pl.col("_unequal")
        & (pl.col("_members") >= 2)
        & ((pl.col("value") - pl.col("_members_sum")).abs() < 0.5)
    ).fill_null(False)
    return joined.filter(~summed).drop("_members_sum", "_members", "_unequal")


class ConflictRule(Enum):
    """Which disagreements remove a slot's facts."""

    #: Any two values for the slot, across all filings. Label inference uses
    #: this: a restated value must not chain or group.
    ANY_FILING = "any_filing"
    #: Two values inside the slot's latest filing. A restatement is the same
    #: slot reported again later, and dedup keeps the later filing.
    LATEST_FILING = "latest_filing"


def with_fact_overrides(data: CompanyData, include_clones: bool) -> pl.DataFrame:
    """Raw facts with ``financial_facts_overridden`` applied.

    A rewrite row replaces the fact's concept, weight and dimensions under the
    same id. With ``include_clones``, each clone row adds a copy of its source
    fact: not abstract, outside the filing's tree, with the clone's own id.
    A fact filed under an axis total is first moved onto its real slice
    (``on_real_slice``), a finer cut beside its own slot is dropped
    (``without_finer_cuts``), and so is a per-share total edgartools summed
    from share classes (``without_summed_per_share``), with the share count
    summed from classes that earn differently (``without_summed_share_counts``).
    Before all that, an amount a filing tagged with the wrong sign takes the
    sign its filing's own totals call for (``signs``). An override still
    matches the fact as filed.
    """
    dimensions = data.table("financial_fact_dimensions")
    raw = with_signs_their_filings_add_up(data.table("financial_facts"))
    facts = without_summed_share_counts(
        without_summed_per_share(
            without_finer_cuts(on_real_slice(raw, dimensions), dimensions)
        )
    )
    overridden = data.table("financial_facts_overridden")
    rewrites = overridden.filter(pl.col("source_fact_id").is_null()).select(
        "id", *(pl.col(c).alias(f"o_{c}") for c in REWRITTEN), "fact_override_id"
    )
    base = facts.join(rewrites, on="id", how="left").with_columns(
        pl.coalesce(f"o_{c}", c).alias(c) for c in REWRITTEN
    )
    base = base.drop(f"o_{c}" for c in REWRITTEN)
    if not include_clones:
        return base

    clones = overridden.filter(pl.col("source_fact_id").is_not_null())
    copies = clones.rename({"id": "clone_id"}).join(
        facts.drop(*REWRITTEN, "company_id", "statement"),
        left_on="source_fact_id",
        right_on="id",
        how="inner",
    )
    copies = copies.with_columns(
        pl.col("clone_id").alias("id"),
        pl.lit(False).alias("is_abstract"),
        pl.lit(None, pl.Int64).alias("parent_id"),
        pl.lit(None, pl.Int64).alias("abstract_id"),
    ).select(base.columns)
    return pl.concat([base, copies], how="vertical")


def drop_conflicting(
    facts: pl.DataFrame, rule: ConflictRule, filings: pl.DataFrame | None = None
) -> pl.DataFrame:
    """Remove every fact of a slot whose values disagree under ``rule``.

    ``LATEST_FILING`` needs ``filings`` for each fact's filing date. An
    opening balance and the closing one are never one slot, whatever their
    captions (:func:`.openings.is_opening_fact`).
    """
    slot = [*SLOT, is_opening_fact()]
    if rule is ConflictRule.ANY_FILING:
        disagrees = pl.col("value").drop_nulls().n_unique() > 1
        return facts.filter(~disagrees.over(slot))

    if filings is None:
        raise ValueError("LATEST_FILING needs the filings frame")
    dated = facts.join(
        filings.select(pl.col("id").alias("filing_id"), "filing_date"),
        on="filing_id",
        how="inner",
    )
    latest = pl.col("filing_date") == pl.col("filing_date").max()
    disagrees = pl.col("value").filter(latest).drop_nulls().n_unique() > 1
    return dated.filter(~disagrees.over(slot)).drop("filing_date")
