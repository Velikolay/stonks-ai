"""Two concepts a filing prints side by side are two lines, whatever their labels.

Label inference can give two such concepts one label. Chaining links
concepts transitively, so two lines that each were a rename of some third
one end on its label (Apple's commercial paper chained into other financing
activities, which a global override names), and grouping, chaining and a
label a group inherits from its members' override each decide on their
own. A filer can also print one caption twice: Visa's cash flow statement
reads "Client incentives" both for the amortization among the adjustments
and for the change in the balance among working capital. Either way dedup
keeps one of the two lines for each period and drops the other, and the
parent above them no longer adds up (Visa's operating cash flow missed its
lines by 1.4 to 17.7 billion a year).

So where two concepts with different values in one filing and period end on
one label, one keeps it and the others move to a label of their own:

* The contenders are lines (:func:`units`): an inferred group, so a renamed
  line moves as one series.
* A line the company's own override names keeps the label; two such lines
  are left as they are (the overrides disagree, and ``03`` lists them).
* Then a line a global override names: a global row labels the concept
  every filer uses for a line, and a filer can print two of them (AMD's
  operating cash flow beside its continuing operations' from 2025, where
  the six others that tag the latter print it alone).
* Then a line with no other caption to fall back on; then the one printed
  alone under the label in more periods (Netflix's 10-Ks tag the exercise
  of options as ``ProceedsFromIssuanceOfCommonStock`` from 2013, a concept
  its FY2011 and FY2012 10-Ks used for the public offering beside them);
  then the one whose other caption is oldest; then the one with more
  periods.
* The others take the latest caption they were filed under that no other
  line shows (Visa's amortization was filed as "Amortization of client
  incentives" until 2015). Where every caption is taken, the label gets the
  concept's name beside it.

A concept means one thing within a filing, not always across filings, so a
line moves only in the periods where it was a line of its own
(:func:`moved_periods`). Broadcom's ``NetIncomeLoss`` is its cash flow's
net income until 2016 and appears beside ``ProfitLoss`` only in its 2017
second-quarter 10-Q, so only that quarter moves. Apple's commercial paper
runs beside other financing from 2019, and moves back to 2014.
"""

from __future__ import annotations

import re
from collections.abc import Set as AbstractSet
from dataclasses import dataclass, field
from datetime import date, timedelta

import polars as pl

from .openings import closes_period

#: How far back a year to date reaches from its period end: past the first
#: quarter of a 53-week year, short of the year end before.
YEAR_TO_DATE = timedelta(days=330)

#: Forms whose period end closes a fiscal year.
ANNUAL = r"^(10-K|20-F|40-F)"

#: Statements whose side-by-side lines are kept apart even under one
#: caption. The cash flow statement prints each line once; elsewhere a filer
#: repeats captions on purpose (comprehensive income's "Income tax effect"
#: per component), so two lines there are kept apart only where the filing
#: captions them apart and overrides name at most one of them
#: (:func:`collisions`): Moody's comprehensive income prints the
#: amortization of its pension losses beside the net actuarial losses of
#: the year, which chaining gave one label.
STATEMENTS = frozenset({"Cash Flow Statement"})

#: Statements whose balances alone are kept apart. A statement of equity
#: captions each balance "Ending balance", and a filer that prints two
#: (Uber's total equity beside its redeemable noncontrolling interests)
#: would lose one in dedup; its other lines repeat captions on purpose.
BALANCES = frozenset({"Statement of Equity"})

#: Columns :func:`separations` reads: each fact with ``shown``, the label it
#: would show, ``tier`` (see :class:`Concept`) and ``group_id``, its
#: inferred group.
COLUMNS = (
    "statement",
    "concept",
    "filing_id",
    "form_type",
    "period_end",
    "comparative_period_end",
    "period",
    "axis",
    "value",
    "is_abstract",
    "label",
    "shown",
    "tier",
    "group_id",
)


@dataclass
class Concept:
    """What the rule knows of one concept of one statement."""

    concept: str
    label: str | None
    group_id: str | None
    #: 0 when the company's own override names it, 1 a global one, 2 none.
    tier: int
    #: Every period end it was filed for.
    period_ends: frozenset[date] = frozenset()
    #: ``(caption, period_end)`` of each label it was filed under, latest first.
    filed: list[tuple[str, date]] = field(default_factory=list)


#: A note reference a filer adds to a caption: "Client incentives (Note 3)".
NOTE_REFERENCE = re.compile(r"\s*\((?:see\s+)?notes?\s+[\w\s,and&]+\)\s*$", re.I)


def caption(label: str) -> str:
    """``label`` without a trailing note reference."""
    return NOTE_REFERENCE.sub("", label).strip()


def _key(label: str | None) -> str:
    return caption(label or "").casefold()


def _words(concept: str) -> str:
    local = concept.split(":", 1)[-1]
    return re.sub(r"(?<=[a-z0-9])(?=[A-Z])", " ", local)


def lines_printed(facts: pl.DataFrame) -> pl.DataFrame:
    """The undimensioned facts with a value, each with ``any_caption``:
    whether two of them under one caption are two lines (every fact of
    :data:`STATEMENTS`, the closing balances of :data:`BALANCES`) or only
    two under captions of their own. Opening balances never reach here
    (:func:`...stages.facts_normalized.resolve.with_opening_balances`)."""
    any_caption = pl.col("statement").is_in(list(STATEMENTS)) | (
        pl.col("statement").is_in(list(BALANCES)) & closes_period()
    )
    return facts.filter(
        (pl.col("axis").fill_null("") == "")
        & pl.col("value").is_not_null()
        & ~pl.col("is_abstract").fill_null(False)
    ).with_columns(any_caption.alias("any_caption"))


def _caption_key(label: pl.Expr) -> pl.Expr:
    """:func:`caption`, case folded, as an expression."""
    return (
        label.fill_null("")
        .str.to_lowercase()
        .str.replace(NOTE_REFERENCE.pattern, "")
        .str.strip_chars()
    )


def _clashes(rows: pl.DataFrame, *also: pl.Expr) -> pl.DataFrame:
    """Each filing column's concepts printed at different values under one
    label, where ``also`` holds."""
    return (
        rows.group_by("statement", "filing_id", "period_end", "period", "shown")
        .agg(
            pl.col("concept").unique().alias("concepts"),
            pl.col("value").n_unique().alias("values"),
            pl.col("_caption").n_unique().alias("captions"),
            pl.struct("_caption", "concept").n_unique().alias("owned"),
            pl.col("concept").filter(pl.col("tier") < 2).n_unique().alias("named"),
        )
        .filter((pl.col("concepts").list.len() > 1) & (pl.col("values") > 1), *also)
        .select("statement", "shown", "concepts")
    )


def collisions(labelled: pl.DataFrame) -> dict[tuple[str, str], list[frozenset[str]]]:
    """``(statement, label)`` to each set of concepts one filing prints apart under it.

    The facts of :data:`STATEMENTS` and the balances of :data:`BALANCES`
    clash whatever their captions. Any facts clash where each concept
    carries a caption of its own in that filing, since one caption printed
    twice is otherwise a filer's choice, and where overrides name at most
    one of them. An override, the company's or a global one, names one line
    by every concept it lists, and which of two a filer prints side by side
    is the line is that row's decision: Tesla tags total revenues as
    ``Revenues`` and, from 2019, its revenue from contracts as
    ``RevenueFromContractWithCustomerExcludingAssessedTax``, which alone
    carries its revenue after mid-2023. The two rules are applied apart, so
    a fact under a balance's caption that is no balance leaves the balances
    clashing.
    """
    rows = labelled.with_columns(_caption_key(pl.col("label")).alias("_caption"))
    clashing = pl.concat(
        [
            _clashes(rows.filter(pl.col("any_caption"))),
            # No caption printed for two of them.
            _clashes(
                rows, (pl.col("owned") == pl.col("captions")) & (pl.col("named") < 2)
            ),
        ]
    )
    found: dict[tuple[str, str], set[frozenset[str]]] = {}
    for statement, label, concepts in clashing.iter_rows():
        found.setdefault((statement, label), set()).add(frozenset(concepts))
    return {k: sorted(v, key=sorted) for k, v in found.items()}


def _concepts(labelled: pl.DataFrame, statement: str) -> dict[str, Concept]:
    facts = labelled.filter(pl.col("statement") == statement)
    out: dict[str, Concept] = {}
    latest_first = facts.sort(["period_end", "filing_id"], descending=True)
    for (name,), part in latest_first.group_by("concept", maintain_order=True):
        filed: dict[str, tuple[str, date]] = {}
        # Each distinct caption once, at its latest period.
        captions = part.unique("label", keep="first", maintain_order=True)
        for label, period_end in captions.select("label", "period_end").iter_rows():
            filed.setdefault(_key(label), (caption(label), period_end))
        out[name] = Concept(
            concept=name,
            label=part["shown"][0],
            group_id=part["group_id"][0],
            tier=min(part["tier"].to_list()),
            period_ends=frozenset(part["period_end"].unique().to_list()),
            filed=list(filed.values()),
        )
    return out


def units(
    label: str, clashes: list[frozenset[str]], concepts: dict[str, Concept]
) -> list[list[Concept]]:
    """The lines contending for ``label``, each a list of concepts.

    A line is an inferred group: a renamed concept and its successor are one
    series (Visa's client incentives change, tagged ``v:IncreaseDecreaseinClientIncentives``
    in its 10-Qs and ``v:IncreaseDecreaseInClientIncentives`` in its 10-Ks). Its
    members under ``label`` that no other filing printed apart join it. A
    group whose own members clash is no line: the chain joined two of them
    (Apple's commercial paper and other financing activities), and each
    clashing member contends alone.
    """
    names = set().union(*clashes)
    clashing_pairs = {
        frozenset((x, y)) for c in clashes for x in c for y in c if x != y
    }
    by_unit: dict[str, list[Concept]] = {}
    for name in sorted(names):
        c = concepts[name]
        by_unit.setdefault(c.group_id or f"concept:{name}", []).append(c)
    for key, members in list(by_unit.items()):
        if key.startswith("concept:"):
            continue
        if any(
            frozenset((x.concept, y.concept)) in clashing_pairs
            for x in members
            for y in members
            if x is not y
        ):
            del by_unit[key]
            for m in members:
                by_unit[f"concept:{m.concept}"] = [m]
            continue
        members += [
            c
            for c in concepts.values()
            if c.group_id == key
            and c.concept not in names
            and c.tier == 2
            and _key(c.label) == _key(label)
        ]
    return [by_unit[k] for k in sorted(by_unit)]


def _fallback(members: list[Concept], taken: set[str]) -> tuple[str, date] | None:
    """The latest caption the members were filed under that nobody else shows."""
    filed = sorted(
        (f for m in members for f in m.filed if _key(f[0]) not in taken),
        key=lambda f: f[1],
        reverse=True,
    )
    return filed[0] if filed else None


def moved_periods(
    line: AbstractSet[date],
    others: AbstractSet[date],
    year_ends: AbstractSet[date] = frozenset(),
    reprinted: AbstractSet[date] = frozenset(),
) -> frozenset[date]:
    """The period ends where a losing line moves, given ``others`` under the label.

    It moves wherever both are shown. A line shown beside the others in at
    least half its periods is a line of its own throughout, so it also moves
    before the others begin and after they end. Inside their span it stays:
    a period that only it covers there continues their series.

    A year to date runs back to the start of its year, so the line's
    earlier quarters of the year (``year_ends`` closes each) move with a
    period that moves: S&P Global's 10-Ks print the legal settlements
    charge beside the change in the accrual, both "Accrued legal and
    regulatory settlements", and its 10-Qs the charge alone. Its fourth
    quarter would otherwise be the 10-K under one label less nine months
    under the other. A quarter stays where the others printed a year to
    date after it, which is subtracted from: Broadcom's dividends are
    ``PaymentsOfDividendsCommonStock`` in its first quarter of fiscal 2016
    and ``PaymentsOfDividends`` from the half year. It also stays where the
    others reprinted it or a later quarter of the year as a comparative
    (``reprinted``), which makes it part of their series: Palantir's sales
    of marketable securities run to the third quarter of 2022, beside a
    redemption line there, and the combined line that follows reprints
    2022's first two quarters at the sales line's figures.
    """
    both = line & others
    if not both:
        return frozenset()
    at = set(both)
    if 2 * len(both) >= len(line):
        first, last = min(others), max(others)
        at |= {p for p in line if p < first or p > last}

    def year(p: date) -> date | None:
        return min((y for y in year_ends if y >= p), default=None)

    def runs_back(p: date, q: date) -> bool:
        return (
            timedelta(0) < q - p < YEAR_TO_DATE
            and year(p) == year(q)
            and not any(p < o < q for o in others)
            and not any(p <= o < q for o in reprinted)
        )

    return frozenset(p for p in line if p in at or any(runs_back(p, q) for q in at))


def separations(
    labelled: pl.DataFrame,
) -> dict[tuple[str, str], tuple[str, frozenset[date]]]:
    """``(statement, concept)`` to ``(new label, period ends)`` for every loser.

    ``labelled`` has :data:`COLUMNS`. Of the lines contending for a label
    (:func:`units`), one keeps it in the order the module describes. Each
    other line takes a caption of its own at :func:`moved_periods`.
    """
    moved: dict[tuple[str, str], tuple[str, frozenset[date]]] = {}
    labelled = lines_printed(labelled)
    year_ends = set(
        labelled.filter(pl.col("form_type").str.contains(ANNUAL))[
            "period_end"
        ].to_list()
    )
    by_statement: dict[str, dict[str, Concept]] = {}
    for (statement, label), clashes in sorted(collisions(labelled).items()):
        if statement not in by_statement:
            by_statement[statement] = _concepts(labelled, statement)
        concepts = by_statement[statement]
        lines = [
            [c for c in line if (statement, c.concept) not in moved]
            for line in units(label, clashes, concepts)
        ]
        lines = [line for line in lines if line]
        own = [line for line in lines if any(c.tier == 0 for c in line)]
        if len(lines) < 2 or len(own) > 1:
            continue
        names = {c.concept for line in lines for c in line}
        taken = {_key(c.label) for c in concepts.values() if c.concept not in names}
        taken |= {_key(label)}
        taken |= {_key(new) for (s, _), (new, _) in moved.items() if s == statement}
        fallbacks = [_fallback(line, taken) for line in lines]
        periods = [frozenset().union(*(c.period_ends for c in line)) for line in lines]

        def alone(i: int) -> int:
            others = frozenset().union(*(p for j, p in enumerate(periods) if j != i))
            return len(periods[i] - others)

        def rank(i: int) -> tuple:
            line, fb = lines[i], fallbacks[i]
            tier = min(c.tier for c in line)
            named = tier < 2
            return (
                tier,
                False if named else fb is not None,
                -alone(i),
                date.min if named or fb is None else fb[1],
                -sum(len(c.period_ends) for c in line),
                min(c.concept for c in line),
            )

        winner = min(range(len(lines)), key=rank)
        under_label = labelled.filter(
            (pl.col("statement") == statement) & (pl.col("shown") == label)
        )
        for i, line in enumerate(lines):
            # The company's own override's line, if any, is the winner.
            if i == winner:
                continue
            mine = [c.concept for c in line]
            theirs = under_label.filter(~pl.col("concept").is_in(mine))
            others = set(theirs["period_end"].to_list())
            reprinted = set(theirs["comparative_period_end"].drop_nulls().to_list())
            at = moved_periods(set(periods[i]), others, year_ends, reprinted)
            if not at:
                continue
            fb = _fallback(line, taken)
            new = fb[0] if fb else f"{caption(label)} ({_words(min(mine))})"
            taken.add(_key(new))
            for c in line:
                moved[(statement, c.concept)] = (new, at & c.period_ends)
    return moved


def separated_labels(labelled: pl.DataFrame) -> pl.DataFrame:
    """``statement, concept, period_end, separated_label`` for every move."""
    rows = [
        (statement, concept, period_end, label)
        for (statement, concept), (label, at) in separations(labelled).items()
        for period_end in sorted(at)
    ]
    return pl.DataFrame(
        rows,
        schema={
            "statement": pl.String,
            "concept": pl.String,
            "period_end": pl.Date,
            "separated_label": pl.String,
        },
        orient="row",
    )
