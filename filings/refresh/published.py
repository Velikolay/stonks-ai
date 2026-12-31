"""What the statements pipeline publishes to the pipelines beside it.

Another pipeline never reads a statement table. The KPI pipeline needs the
company's headline figures (to rank a document's print, to read the scale a
table leaves unsaid, to check the model) and its members' names (so a
segment's KPI sits on the cut its revenue does); the ratios pipeline needs
every line of the five statements. They get them here, as frames with
fixed columns:

- :func:`standard_lines`: eight lines by key and period, as first printed.
- :func:`segment_members`: the members the yearly statements split a line
  by, with what each carries.
- :func:`member_renames`: the labels as filed that the statements show
  under another name ("MIS" for Moody's Investors Service).
- :func:`revenue_breakdowns`: the sets of members that add up to revenue
  or to a member of revenue's axis, with the years they did.
- :func:`segment_lines`: revenue and operating income by reporting
  segment, read like the eight lines: by axis, member and period, as first
  printed.
- :func:`statement_lines`: every undimensioned line of the five
  statements by concept, and the eight lines by key, each as first
  printed and as the tables show it (the ratios' inputs).
- :func:`year_to_date_lines`: each periodic filing's year to date of
  every flow line, beside the same span a year before as that filing
  reprints it (the ratios' trailing twelve months as known on a day).

Each is a function of the statement tables and nothing else, so what a
column of ``quarterly_financials`` means is known in this module only. A
refresh stage declares a frame by name in ``Stage.reads`` and reads it with
``data.table(name)``, like a table: the pipeline loads the tables it is
built from, and :class:`filings.core.inputs.CompanyData` builds it when it
is first read (:data:`VIEWS`). A script reads one with :func:`load`. Nothing is
stored.

Net income is the company's share: net income attributable to its owners,
the figure a release headlines and diluted EPS divides. It is read by
concept before label: ``NetIncomeLoss`` where the statement has it, else
``ProfitLoss`` (filers that print both put it on the "Net Income" line) less
the income attributable to noncontrolling interests, else the line. S&P
Global's second quarter of 2025 is 1,160 less 88, its 1,072 million;
Palantir's 2022 quarters print only "Net income attributable to common
stockholders".

Operating cash flow is the continuing operations' where the cash flow
statement tags it apart, the figure a release headlines and free cash flow
starts from, else the line. AMD's 2025 statements print both, and its
release prints 6,493 million for continuing operations beside 1,216 for
discontinued ones, never the 7,709 they add up to.

The income tax provision and income before it are published as the parts
of the effective tax rate. The provision is read by concept before label,
since its caption varies by filer (Uber's "Provision for (benefit from)
income taxes"); income before tax by its global label.

A line is read as filed (``original_value``): the statement tables show a
year that moved onto next year's filings restated, while these are the
figures first printed. That includes the quarter the statement tables
calculate as filed (a fourth quarter as the year less the nine months its
10-Qs filed), marked ``calculated``. A year whose 10-K stands on another
basis than its 10-Qs has no fourth quarter as filed, and is read as the
tables show it, restated (:func:`_years_off_their_quarters`). A period
before the company's first filing, known only from a later filing's
comparative, is marked ``reprint``.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Callable, Optional, Sequence

import asyncpg
import polars as pl

from filings.core import db
from filings.core.inputs import View
from filings.core.schemas import DECIMAL, TABLES, dtypes_of

from .rules import ordering
from .rules.facts import display_axis
from .stages.quarterly.restatement import OVERSHOOT


@dataclass(frozen=True)
class Line:
    """A statement line by the name the statements show it under."""

    statement: str
    label: str


#: The lines published, by key. Another pipeline names a line by its key,
#: or by the statement and label here, which :func:`line_key` resolves.
LINES: dict[str, Line] = {
    "revenue": Line("Income Statement", "Revenue"),
    "gross_profit": Line("Income Statement", "Gross Profit"),
    "operating_income": Line("Income Statement", "Operating Income"),
    "net_income": Line("Income Statement", "Net Income"),
    "eps_diluted": Line("Income Statement", "Diluted EPS"),
    "operating_cash_flow": Line("Cash Flow Statement", "Operating Cash Flow"),
    # The parts of the effective tax rate: the provision over income before
    # it. Neither is a KPI of its own.
    "income_tax": Line("Income Statement", "Income Tax Expense (Benefit)"),
    "pretax_income": Line(
        "Income Statement", "Income Before Tax from Continuing Operations"
    ),
}
#: Lines published only as a rate's parts. They do not decide which years
#: stand on another basis than their 10-Qs: income before tax near zero
#: overshoots its 10-K in years whose other lines add up (Uber's).
RATE_PARTS = frozenset({"income_tax", "pretax_income"})


#: The axes a segment, product line or region is drawn on.
MEMBER_AXES = ("Business Segment", "Geographical", "Product")
#: Members that are bookkeeping, not a line of the business: corporate
#: costs, eliminations, reconciling items, hedging results, the whole of the
#: segments (Alphabet's 2011-2013 "Operating Segments") and a reconciling
#: line (S&P Global's "Equity in income of unconsolidated subsidiaries").
#: Moody's "Corporate Finance" is a line of business (issue 584). A reader
#: adds its own words: the KPI segment list leaves "Other" and the lines of
#: revenue itself out as well (:mod:`filings.kpis.segments`).
BOOKKEEPING = (
    r"corporate(?! financ)|eliminat|reconcil|unallocated|hedg|intersegment"
    r"|reportable segment|^total\b"
    r"|^operating segments?$|^equity in (?:net )?(?:income|earnings|loss)"
)
_BOOKKEEPING = re.compile(BOOKKEEPING, re.I)


def is_bookkeeping(member: str) -> bool:
    """Whether ``member`` is bookkeeping (:data:`BOOKKEEPING`)."""
    return bool(_BOOKKEEPING.search(member))


#: The statements ``statement_lines`` holds the lines of, as its
#: ``statement`` column names them.
STATEMENT_NAMES = (
    "Income Statement",
    "Balance Sheet",
    "Cash Flow Statement",
    "Comprehensive Income",
    "Statement of Equity",
)


def line_key(statement: Optional[str], label: Optional[str]) -> Optional[str]:
    """The key of the published line shown as ``label`` on ``statement``."""
    for key, line in LINES.items():
        if (line.statement, line.label) == (statement, label):
            return key
    return None


#: One row per line and period: a quarter (``period_months`` 3) or a year
#: (12, which closes the fourth quarter).
STANDARD_LINES = pl.Schema(
    {
        "line": pl.String(),
        "concept": pl.String(),
        "value": DECIMAL,
        # No filing printed the figure: the statement tables derived it.
        "calculated": pl.Boolean(),
        # A period before the first filing, from a later comparative.
        "reprint": pl.Boolean(),
        "filing_id": pl.Int32(),
        "period_end": pl.Date(),
        "fiscal_year": pl.Int64(),
        "fiscal_quarter": pl.Int64(),
        "period_months": pl.Int64(),
    }
)
#: One row per line, axis, member and period: :data:`STANDARD_LINES` cut by
#: a reporting segment.
SEGMENT_LINES = pl.Schema(
    {
        "line": pl.String(),
        "axis": pl.String(),
        "member": pl.String(),
        **{k: v for k, v in STANDARD_LINES.items() if k != "line"},
    }
)
#: The lines published by segment.
SEGMENT_LINE_KEYS = ("revenue", "operating_income")
#: One row per axis and member a yearly statement line is split by.
SEGMENT_MEMBERS = pl.Schema(
    {
        "axis": pl.String,
        "member": pl.String,
        # The yearly rows of revenue on the member, and the first and last
        # year of them.
        "revenue_rows": pl.Int64,
        "first_revenue_year": pl.Int64,
        "last_revenue_year": pl.Int64,
        # The first and last year any line is reported on the member: a
        # corporate or elimination member may report operating income alone.
        "first_year": pl.Int64,
        "last_year": pl.Int64,
        # Operating income is reported on a member of this name, on any axis.
        "has_operating_income": pl.Boolean,
        # A segment note's own measure is reported on the member, on this
        # axis: with operating income, what makes it a reporting segment in
        # ``segment_lines``.
        "reports_segment_measure": pl.Boolean,
    }
)
#: One row per axis and label as filed that names a member under another
#: name: the name the statements show.
MEMBER_RENAMES = pl.Schema(
    {"axis": pl.String, "filed_label": pl.String, "member": pl.String}
)
#: One row per set of members of an axis that adds up to revenue (an empty
#: ``parent_member``) or to another member of that axis.
REVENUE_BREAKDOWNS = pl.Schema(
    [
        ("axis", pl.String),
        ("parent_member", pl.String),
        ("members", pl.List(pl.String)),
        ("first_year", pl.Int64),
        ("last_year", pl.Int64),
        # inferred, override or interim: how dimension_breakdowns found it.
        ("source", pl.String),
    ]
)
#: One row per undimensioned statement line and period, on both bases: by
#: statement, concept and label, and for the lines of :data:`LINES` also by
#: their key (``line``), read as :func:`standard_lines` reads them.
STATEMENT_LINES = pl.Schema(
    {
        # The key of LINES this row reads, else null: a line by concept.
        "line": pl.String(),
        "statement": pl.String(),
        "concept": pl.String(),
        "label": pl.String(),
        "unit": pl.String(),
        # As the statement tables show it, restated in a year that moved.
        "value": DECIMAL,
        # As first printed (standard_lines' value for a keyed row).
        "original_value": DECIMAL,
        # Of the first print: the statement tables derived it, or a later
        # filing's comparative is the only print.
        "calculated": pl.Boolean(),
        "reprint": pl.Boolean(),
        # The filing of value, and of original_value.
        "filing_id": pl.Int32(),
        "original_filing_id": pl.Int32(),
        "period_end": pl.Date(),
        "fiscal_year": pl.Int64(),
        "fiscal_quarter": pl.Int64(),
        "period_months": pl.Int64(),
    }
)

#: Each filing's year to date and the same span a year before, as that
#: filing prints them (:func:`year_to_date_lines`).
YEAR_TO_DATE_LINES = pl.Schema(
    {
        # The key of LINES this row reads, else null: a line by concept.
        "line": pl.String(),
        "statement": pl.String(),
        "concept": pl.String(),
        "label": pl.String(),
        "unit": pl.String(),
        # The year to date to the filing's period end: a first quarter's
        # three months, a 10-K's year.
        "value": DECIMAL,
        # The same span a year before, as this filing reprints it.
        "comparative_value": DECIMAL,
        "filing_id": pl.Int32(),
        "form_type": pl.String(),
        "filing_date": pl.Date(),
        "period_end": pl.Date(),
        "comparative_period_end": pl.Date(),
        # The filing's own period, and the months its year to date spans.
        "fiscal_year": pl.Int64(),
        "fiscal_quarter": pl.Int64(),
        "period_months": pl.Int64(),
    }
)

#: A line's period: a year closes the fourth quarter.
PERIOD = ["fiscal_year", "fiscal_quarter", "period_months"]

#: A filing's year to date: its period, and the filing (a 10-K and its
#: 10-K/A print one period each).
YEAR_TO_DATE = [*PERIOD, "filing_id"]

#: The statements whose lines are flows over a span.
FLOW_STATEMENTS = ("Income Statement", "Cash Flow Statement")

#: The reports that print a year to date: a 10-Q, a 10-K, a 20-F, and
#: their amendments.
PERIODIC_FORMS = ("10-Q", "10-K", "20-F")

#: How far a fact's period end may stand from its filing's cover date and
#: still be the filing's own period (a 52- or 53-week year's end).
OWN_PERIOD_DAYS = 7

#: Net income attributable to the parent, and the consolidated line that
#: includes noncontrolling interests.
TO_PARENT = "us-gaap:NetIncomeLoss"
CONSOLIDATED = "us-gaap:ProfitLoss"
#: Income attributable to noncontrolling interests, as filers tag it, in
#: order of preference: a filer that splits it may also tag the total.
TO_NONCONTROLLING = (
    "us-gaap:NetIncomeLossAttributableToNoncontrollingInterest",
    "us-gaap:IncomeLossFromContinuingOperationsAttributableToNoncontrollingEntity",
)
#: Operating cash flow of continuing operations, which a filer with
#: discontinued operations headlines.
CONTINUING_OPERATING = (
    "us-gaap:NetCashProvidedByUsedInOperatingActivitiesContinuingOperations"
)


def _years_off_their_quarters(quarters: pl.DataFrame, labels: set[str]) -> list:
    """Fiscal years whose 10-K stands on another basis than their 10-Qs.

    A published line's three quarters as filed exceed its 10-K by more than
    the statement tables' overshoot, so the 10-K left out something the
    10-Qs held (S&P Global's 2012 without McGraw-Hill Education), and the
    tables moved the year. Such a year has no fourth quarter as filed, since
    the 10-K less those quarters is no figure for any of its lines, and its
    quarters as filed do not add up to it either.
    """
    filed = quarters.filter(
        (pl.col("statement") == "Income Statement")
        & pl.col("normalized_label").is_in(sorted(labels))
        & pl.col("original_value").is_not_null()
    )
    first_three = pl.col("fiscal_quarter") <= 3
    by_line = filed.group_by(
        "normalized_label", "concept", "fiscal_year", maintain_order=True
    ).agg(
        pl.col("original_value").filter(first_three).sum().alias("nine"),
        first_three.sum().alias("quarters"),
        pl.col("original_value").filter(~first_three).first().alias("fourth"),
        (~first_three & pl.col("restated_value").is_not_null()).any().alias("moved"),
    )
    year = pl.col("nine") + pl.col("fourth")
    off = by_line.filter(
        (pl.col("quarters") == 3)
        & pl.col("moved")
        & (pl.col("nine") * year > 0)
        & (pl.col("nine").abs() > year.abs() * OVERSHOOT)
    )
    return off["fiscal_year"].unique().to_list()


def _first_printed(
    quarterly: pl.DataFrame,
    yearly: pl.DataFrame,
    cut: bool = False,
    shown: bool = False,
) -> pl.DataFrame:
    """Every undimensioned statement line, by period: statement, label,
    axis, member, concept, unit, value, calculated, reprint, filing and
    period. With ``cut``, every member row instead, read on the same basis
    as its line. With ``shown``, every line as the tables show it, restated
    in a year that moved, instead of as first printed."""
    labels = {line.label for key, line in LINES.items() if key not in RATE_PARTS}
    parts = []
    for lines, months in ((quarterly, 3), (yearly, 12)):
        if lines.is_empty():
            continue
        lines = lines.filter(~pl.col("is_abstract"))
        if "fiscal_quarter" not in lines.columns:
            lines = lines.with_columns(pl.lit(4).alias("fiscal_quarter"))
        # The line as filed: what the period's own report printed, which is
        # what its release printed. A restated quarter is a later print. A
        # year whose 10-K is on another basis than its 10-Qs is read as the
        # tables show it, so its four quarters stay on the 10-K's basis, and
        # so do its members.
        filed = pl.col("original_value").is_not_null()
        if shown:
            filed = pl.lit(False)
        elif months == 3:
            off = _years_off_their_quarters(lines.filter(pl.col("axis") == ""), labels)
            filed = filed & ~pl.col("fiscal_year").is_in(off)
        if cut:
            lines = lines.filter((pl.col("axis") != "") & (pl.col("member") != ""))
        else:
            lines = lines.filter(pl.col("axis") == "")
        derived = (pl.col("source_type") == "calculated").fill_null(False)
        parts.append(
            lines.select(
                "statement",
                "normalized_label",
                "axis",
                "member",
                "concept",
                "unit",
                pl.when(filed)
                .then(pl.col("original_value"))
                .otherwise(pl.col("value"))
                .alias("value"),
                # As filed, only a fourth quarter is derived: the year less
                # the quarters as filed.
                pl.when(filed & (months == 3))
                .then(derived & (pl.col("fiscal_quarter") == 4))
                .otherwise(derived)
                .alias("calculated"),
                pl.when(filed)
                .then(pl.col("original_filing_id"))
                .otherwise(pl.col("filing_id"))
                .alias("filing_id"),
                # A restated figure and none as filed: a period before the
                # company's first XBRL filing, known only from a later
                # filing's comparative.
                (
                    pl.col("original_value").is_null()
                    & pl.col("restated_value").is_not_null()
                ).alias("reprint"),
                "period_end",
                pl.col("fiscal_year").cast(pl.Int64),
                pl.col("fiscal_quarter").cast(pl.Int64),
                pl.lit(months, dtype=pl.Int64).alias("period_months"),
            )
        )
    if not parts:
        return pl.DataFrame()
    return pl.concat(parts, how="vertical_relaxed")


def _one_per_period(
    rows: pl.DataFrame,
    first: Sequence[str] = (),
    by: Sequence[str] = (),
    period: Sequence[str] = PERIOD,
) -> pl.DataFrame:
    """The first row of each period (of each ``by``), by ``first`` and then
    in an order that does not depend on the rows' (the latest period end
    and filing, then the concept): a period of a line has one row in the
    statement tables, so this only decides where a filer broke that.
    ``period`` is the columns a period is known by (a filing's year to
    date adds the filing)."""
    return ordering.distinct_on(
        rows,
        [*by, *period],
        [
            *first,
            ordering.desc("period_end"),
            ordering.desc("filing_id"),
            ordering.by_text("concept"),
        ],
    )


#: The amounts a row of a published frame carries: a period's figure, and
#: a filing's year to date beside the one a year before.
_AMOUNTS = ("value", "comparative_value")


def _to_parent(lines: pl.DataFrame, period: Sequence[str] = PERIOD) -> pl.DataFrame:
    """Net income attributable to the parent, one line per period where the
    Income Statement lets it be read: ``NetIncomeLoss``'s own line, else
    ``ProfitLoss``'s line less the first noncontrolling-interest line the
    period holds. Every amount of the row is read so (:data:`_AMOUNTS`)."""
    period = list(period)
    amounts = [c for c in _AMOUNTS if c in lines.columns]
    income = lines.filter(pl.col("statement") == "Income Statement")
    parent = _one_per_period(
        income.filter(pl.col("concept") == TO_PARENT), period=period
    )
    consolidated = _one_per_period(
        income.filter(pl.col("concept") == CONSOLIDATED), period=period
    )
    noncontrolling = _one_per_period(
        income.filter(pl.col("concept").is_in(TO_NONCONTROLLING)).with_columns(
            pl.col("concept")
            .replace_strict(
                {c: i for i, c in enumerate(TO_NONCONTROLLING)},
                return_dtype=pl.Int32,
            )
            .alias("_preference")
        ),
        first=["_preference"],
        period=period,
    ).select(
        *period,
        *[pl.col(c).alias(f"_nci_{c}") for c in amounts],
        pl.col("calculated").alias("_nci_calculated"),
        pl.col("reprint").alias("_nci_reprint"),
    )
    less = (
        consolidated.join(noncontrolling, on=period, how="inner")
        .join(parent, on=period, how="anti")
        .with_columns(
            *[(pl.col(c) - pl.col(f"_nci_{c}")).alias(c) for c in amounts],
            # A restated quarter of the deduction makes the difference no
            # printed figure either, though the line itself was filed.
            (pl.col("calculated") | pl.col("_nci_calculated")).alias("calculated"),
            (pl.col("reprint") | pl.col("_nci_reprint")).alias("reprint"),
            (pl.col("concept") + " less noncontrolling interests").alias("concept"),
        )
        .drop(*[f"_nci_{c}" for c in amounts], "_nci_calculated", "_nci_reprint")
    )
    return pl.concat([parent, less], how="vertical_relaxed")


def _continuing_operations(
    lines: pl.DataFrame, period: Sequence[str] = PERIOD
) -> pl.DataFrame:
    line = LINES["operating_cash_flow"]
    return lines.filter(
        (pl.col("statement") == line.statement)
        & (pl.col("concept") == CONTINUING_OPERATING)
    )


#: The income tax provision, as filers tag it: its caption varies by filer
#: ("Provision for (benefit from) income taxes", "Income tax expense").
INCOME_TAX = (
    "us-gaap:IncomeTaxExpenseBenefit",
    "ifrs-full:IncomeTaxExpenseContinuingOperations",
)


def _income_tax(lines: pl.DataFrame, period: Sequence[str] = PERIOD) -> pl.DataFrame:
    return lines.filter(
        (pl.col("statement") == "Income Statement")
        & pl.col("concept").is_in(INCOME_TAX)
    )


#: Lines read by concept before their label: the reading tried first.
_BY_CONCEPT: dict[str, Callable[[pl.DataFrame, Sequence[str]], pl.DataFrame]] = {
    "net_income": _to_parent,
    "operating_cash_flow": _continuing_operations,
    "income_tax": _income_tax,
}


def standard_lines(quarterly: pl.DataFrame, yearly: pl.DataFrame) -> pl.DataFrame:
    """Each published line, one row per period the statement tables hold it
    for (:data:`STANDARD_LINES`), from ``quarterly_financials`` and
    ``yearly_financials``."""
    printed = _first_printed(quarterly, yearly)
    if printed.is_empty():
        return pl.DataFrame(schema=STANDARD_LINES)
    return (
        _readings(printed)
        .select(STANDARD_LINES.names())
        .cast(dtypes_of(STANDARD_LINES))
    )


def _readings(printed: pl.DataFrame, period: Sequence[str] = PERIOD) -> pl.DataFrame:
    """Each line of :data:`LINES` in ``printed``, one row per period (of
    ``period``'s columns), with every column of ``printed`` and the line's
    key as ``line``."""
    parts = []
    for key, line in LINES.items():
        by_label = printed.filter(
            (pl.col("statement") == line.statement)
            & (pl.col("normalized_label") == line.label)
        )
        # The reading by concept, where the period has one, before the
        # label's.
        readings = [_BY_CONCEPT[key](printed, period)] if key in _BY_CONCEPT else []
        rows = pl.concat(
            [
                r.with_columns(pl.lit(i).alias("_reading"))
                for i, r in enumerate([*readings, by_label])
            ],
            how="diagonal_relaxed",
        )
        parts.append(
            _one_per_period(rows, first=["_reading"], period=period)
            .drop("_reading")
            .with_columns(pl.lit(key).alias("line"))
        )
    return pl.concat(parts, how="diagonal_relaxed")


def statement_lines(quarterly: pl.DataFrame, yearly: pl.DataFrame) -> pl.DataFrame:
    """Every undimensioned line of the five statements, one row per period
    (:data:`STATEMENT_LINES`), on both bases: ``value`` as the statement
    tables show it, restated in a year that moved, and ``original_value``
    as first printed, the reading of :func:`standard_lines`.

    A line is known by its statement, concept and label (a cash flow
    statement prints its cash's concept twice, as the opening and the
    closing balance). The lines of :data:`LINES` are also given by their
    key, ``line``, read as :func:`standard_lines` reads them: net income
    the parent's, operating cash flow the continuing operations'. A row
    with a key is that reading, and its ``original_value`` is that frame's
    ``value``; a row by concept has no key. A balance sheet line is the
    balance at the period's end. Synthetic subtotals the overrides created
    are lines like any other.
    """
    first = _first_printed(quarterly, yearly)
    if first.is_empty():
        return pl.DataFrame(schema=STATEMENT_LINES)
    shown = _first_printed(quarterly, yearly, shown=True)
    by = ["statement", "concept", "normalized_label"]
    period = [*PERIOD, "period_end"]

    def shown_side(rows: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
        return rows.select(
            *keys,
            *PERIOD,
            pl.col("value").alias("_shown"),
            pl.col("filing_id").alias("_shown_filing_id"),
        )

    def both(first: pl.DataFrame, shown: pl.DataFrame, keys: list[str]) -> pl.DataFrame:
        # One row of each basis per line and period: both come from the
        # same rows, so a period of one is a period of the other.
        return first.join(
            shown_side(shown, keys), on=[*keys, *PERIOD], how="left", nulls_equal=True
        ).select(
            *keys,
            "unit",
            pl.coalesce("_shown", "value").alias("value"),
            pl.col("value").alias("original_value"),
            "calculated",
            "reprint",
            pl.coalesce("_shown_filing_id", "filing_id").alias("filing_id"),
            pl.col("filing_id").alias("original_filing_id"),
            *period,
        )

    by_concept = both(
        _one_per_period(first, by=by), _one_per_period(shown, by=by), by
    ).with_columns(pl.lit(None, dtype=pl.String).alias("line"))
    by_key = both(_readings(first), _readings(shown), ["line"])
    # A key's row names the line it read: its concept (or the arithmetic,
    # "... less noncontrolling interests") and label, as first printed.
    read = _readings(first).select("line", *PERIOD, *by)
    by_key = by_key.join(read, on=["line", *PERIOD], how="left")
    lines = pl.concat([by_key, by_concept], how="diagonal_relaxed").filter(
        pl.col("value").is_not_null() | pl.col("original_value").is_not_null()
    )
    return ordering.sort(
        lines.rename({"normalized_label": "label"}).select(STATEMENT_LINES.names()),
        [
            ordering.by_text("line"),
            "statement",
            ordering.by_text("concept"),
            ordering.by_text("label"),
            *PERIOD,
        ],
    ).cast(dtypes_of(STATEMENT_LINES))


def _on_kept_concepts(rows: pl.DataFrame, facts: pl.DataFrame) -> pl.DataFrame:
    """The rows whose concept dedup kept in their filing, under their label
    and on their day; a line none of whose concepts it kept keeps them all
    (a year to date beside a printed quarter is a duplicate whatever its
    concept)."""
    slot = ["filing_id", "statement", "normalized_label", "period_end"]
    kept = (
        facts.filter(
            ~pl.col("is_duplicate").fill_null(False)
            & (pl.col("axis").fill_null("") == "")
            & (pl.col("member").fill_null("") == "")
            & (pl.col("filing_id") > 0)
            & pl.col("value").is_not_null()
        )
        .select(pl.col("filing_id").cast(pl.Int32), *slot[1:], "concept")
        .unique()
        .with_columns(pl.lit(True).alias("_kept"))
    )
    return (
        rows.join(kept, on=[*slot, "concept"], how="left")
        .with_columns(pl.col("_kept").fill_null(False))
        .filter(pl.col("_kept") | ~pl.col("_kept").any().over(slot))
        .drop("_kept")
    )


def _printed_first(rows: pl.DataFrame) -> pl.DataFrame:
    """One row per filing, line, concept and day: the one the filing
    printed before a rollup the refresh made (a synthetic subtotal over an
    override's children: Costco's operating cash flow over its non-cash
    lease expense alone, 303 million beside the 13,335 printed), the one
    dedup kept before a duplicate, then by id."""
    return ordering.distinct_on(
        rows,
        ["filing_id", "statement", "normalized_label", "concept", "period_end"],
        [
            ordering.asc(pl.col("is_synthetic").fill_null(False)),
            ordering.asc(pl.col("is_duplicate").fill_null(False)),
            ordering.asc("id"),
        ],
    )


def year_to_date_lines(facts: pl.DataFrame, filings: pl.DataFrame) -> pl.DataFrame:
    """Every undimensioned flow line each periodic filing prints for its
    own year to date, beside the same span a year before as that filing
    reprints it (:data:`YEAR_TO_DATE_LINES`): what a trailing twelve months
    as known on a day is computed from (docs/ratios.md, section 8).

    A first quarter's year to date is its three months, a second's and
    third's the six and nine months a 10-Q prints, a 10-K's or 20-F's the
    year. An amendment is a filing of its own, so a 10-K/A's year stands
    beside the 10-K's. Only lines of the income and cash flow statements
    are read, from ``financial_facts_normalized`` as dedup left them, its
    duplicates included (a year to date is a duplicate beside the quarter
    printed with it), and the lines of :data:`LINES` are also given by
    their key, read as :func:`standard_lines` reads them. Where a filing
    prints two concepts under one line at the period's end, the concept
    dedup kept for that filing and day is the line's: Tesla's 10-Qs print
    its total revenues (``Revenues``, 18,756 million for the first quarter
    of 2022) beside a partial ``RevenueFromContractWithCustomer...`` line
    (1,895 million), and of one concept the row it printed
    (:func:`_printed_first`). A shell company's filings, and a prior
    period's copies, print nothing here.

    S&P Global's 10-Q for the third quarter of 2013 prints nine months of
    revenue of 3,625 million beside 3,224 for 2012's, without McGraw-Hill
    Education, where its 2012 10-Qs had filed 4,830 with it.
    """
    if facts.is_empty() or filings.is_empty():
        return pl.DataFrame(schema=YEAR_TO_DATE_LINES)
    form = pl.col("form_type").str.replace(r"/A$", "")
    own = filings.filter(
        ~pl.col("is_shell").fill_null(False)
        & form.is_in(PERIODIC_FORMS)
        & pl.col("fiscal_year").is_not_null()
    ).select(
        pl.col("id").cast(pl.Int32).alias("filing_id"),
        "form_type",
        "filing_date",
        "fiscal_period_end",
        pl.col("fiscal_year").cast(pl.Int64),
        pl.when(form == "10-Q")
        .then(pl.col("fiscal_quarter"))
        .otherwise(pl.lit(4))
        .cast(pl.Int64)
        .alias("fiscal_quarter"),
    )
    rows = (
        facts.filter(
            (pl.col("axis").fill_null("") == "")
            & (pl.col("member").fill_null("") == "")
            & ~pl.col("is_abstract").fill_null(False)
            & pl.col("statement").is_in(FLOW_STATEMENTS)
            & (pl.col("filing_id") > 0)
            & pl.col("value").is_not_null()
        )
        .drop("form_type", strict=False)
        .with_columns(pl.col("filing_id").cast(pl.Int32))
        .join(own, on="filing_id", how="inner")
        .filter(pl.col("fiscal_quarter").is_between(1, 4))
        # The filing's own year to date: a first quarter's is the quarter.
        .filter(
            pl.when(pl.col("fiscal_quarter") == 1)
            .then(pl.col("period").is_in(["Q", "YTD"]))
            .otherwise(pl.col("period") == "YTD")
        )
        .filter(
            (pl.col("period_end") - pl.col("fiscal_period_end")).dt.total_days().abs()
            <= OWN_PERIOD_DAYS
        )
        .pipe(_on_kept_concepts, facts)
        .pipe(_printed_first)
        .select(
            "statement",
            "normalized_label",
            "concept",
            "unit",
            "value",
            "comparative_value",
            pl.lit(False).alias("calculated"),
            pl.lit(False).alias("reprint"),
            "filing_id",
            "form_type",
            "filing_date",
            "period_end",
            "comparative_period_end",
            "fiscal_year",
            "fiscal_quarter",
            (pl.col("fiscal_quarter") * 3).alias("period_months"),
        )
    )
    if rows.is_empty():
        return pl.DataFrame(schema=YEAR_TO_DATE_LINES)
    by = ["statement", "concept", "normalized_label"]
    by_concept = _one_per_period(rows, by=by, period=YEAR_TO_DATE).with_columns(
        pl.lit(None, dtype=pl.String).alias("line")
    )
    by_key = _readings(rows, period=YEAR_TO_DATE)
    lines = pl.concat([by_key, by_concept], how="diagonal_relaxed")
    return ordering.sort(
        lines.rename({"normalized_label": "label"}).select(YEAR_TO_DATE_LINES.names()),
        [
            ordering.by_text("line"),
            "statement",
            ordering.by_text("concept"),
            ordering.by_text("label"),
            *PERIOD,
            "filing_id",
        ],
    ).cast(dtypes_of(YEAR_TO_DATE_LINES))


def segment_lines(quarterly: pl.DataFrame, yearly: pl.DataFrame) -> pl.DataFrame:
    """Revenue and operating income by reporting segment
    (:data:`SEGMENT_LINES`), read as :func:`standard_lines` reads the lines.

    A reporting segment is a member operating income is reported on, on
    its axis: Walmart's Walmart U.S., International and Sam's Club, every
    quarter from 2009, and their revenue where the revenue line carries
    them (from fiscal 2025; before, the statements split net sales only).
    A member a segment note's own measure is reported on counts too: an
    Income Statement line with members and no undimensioned row, which the
    parser stores for the ASU 2023-07 segment expenses and a filer's own
    profit measure (Uber's Segment Adjusted EBITDA on Mobility, Delivery and
    Freight, whose operating income is not reported by segment). A member
    of revenue alone (a product line) is a split, not a segment, and is
    left out; so is one that only splits revenue on another axis.
    Bookkeeping members (corporate, eliminations) are the reader's to
    leave out.
    """
    printed = _first_printed(quarterly, yearly, cut=True)
    if printed.is_empty():
        return pl.DataFrame(schema=SEGMENT_LINES)
    by = ["axis", "member"]
    on_line = {
        key: printed.filter(
            (pl.col("statement") == LINES[key].statement)
            & (pl.col("normalized_label") == LINES[key].label)
        )
        for key in SEGMENT_LINE_KEYS
    }
    reporting = pl.concat(
        [
            on_line["operating_income"].select(by),
            _segment_measure_members(quarterly, yearly),
        ]
    ).unique()
    parts = [
        _one_per_period(rows.join(reporting, on=by, how="semi"), by=by).with_columns(
            pl.lit(key).alias("line")
        )
        for key, rows in on_line.items()
    ]
    return ordering.sort(
        pl.concat(parts, how="diagonal_relaxed").select(SEGMENT_LINES.names()),
        ["line", "axis", ordering.by_text("member"), *PERIOD],
    ).cast(dtypes_of(SEGMENT_LINES))


#: A line whose name says revenue or sales is a split or an adjustment of
#: revenue, not a segment's measure: Meta's "Revenue subject to change in
#: sales arrangements", Broadcom's "Revenue reclassed amount".
_REVENUE_WORDS = r"(?i)\b(revenues?|sales)\b"


def _segment_measure_members(
    quarterly: pl.DataFrame, yearly: pl.DataFrame
) -> pl.DataFrame:
    """The axis and members a segment note's measure is reported on.

    The measure is an Income Statement line with members and no
    undimensioned row in any period, which names no revenue, and which in
    some fiscal year is reported on exactly the members, two at least, that
    revenue is split by on that axis that year: a measure the note reports
    for every segment.
    """
    columns = ["statement", "normalized_label", "axis", "member", "fiscal_year"]
    # Rows as every other frame reads them: no section header, and only a
    # figure printed on either basis (a member a restatement dropped keeps a
    # row with no ``value``, and its original only where it was filed).
    printed = ~pl.col("is_abstract") & (
        pl.col("value").is_not_null() | pl.col("original_value").is_not_null()
    )
    frames = [
        f.filter(printed).select(columns)
        for f in (quarterly, yearly)
        if not f.is_empty()
    ]
    empty = pl.DataFrame(schema={"axis": pl.String, "member": pl.String})
    if not frames:
        return empty
    rows = pl.concat(frames, how="vertical_relaxed").filter(
        pl.col("statement") == "Income Statement"
    )
    totals = rows.filter(pl.col("axis") == "").select("normalized_label").unique()
    cut = rows.filter((pl.col("axis") != "") & (pl.col("member") != ""))
    revenue = (
        cut.filter(pl.col("normalized_label") == LINES["revenue"].label)
        .group_by("axis", "fiscal_year")
        .agg(pl.col("member").unique().sort().alias("members"))
    )
    measures = (
        cut.filter(pl.col("normalized_label") != LINES["revenue"].label)
        .join(totals, on="normalized_label", how="anti")
        .filter(~pl.col("normalized_label").str.contains(_REVENUE_WORDS))
        .group_by("normalized_label", "axis", "fiscal_year")
        .agg(pl.col("member").unique().sort().alias("members"))
        .filter(pl.col("members").list.len() >= 2)
    )
    matched = measures.join(revenue, on=["axis", "fiscal_year", "members"])
    if matched.is_empty():
        return empty
    return (
        matched.explode("members")
        .select("axis", pl.col("members").alias("member"))
        .unique()
    )


def segment_members(quarterly: pl.DataFrame, yearly: pl.DataFrame) -> pl.DataFrame:
    """The members ``yearly_financials`` splits any line by
    (:data:`SEGMENT_MEMBERS`), in axis and member order.

    Whether a member is a reporting segment is decided as
    :func:`segment_lines` decides it, from the quarters and the years:
    operating income on it, or a segment note's measure.
    """
    cut = yearly.filter((pl.col("axis") != "") & (pl.col("member") != ""))
    if cut.is_empty():
        return pl.DataFrame(schema=SEGMENT_MEMBERS)
    measured = _segment_measure_members(quarterly, yearly).with_columns(
        pl.lit(True).alias("reports_segment_measure")
    )
    revenue = pl.col("normalized_label") == LINES["revenue"].label
    earning = (
        cut.filter(pl.col("normalized_label") == LINES["operating_income"].label)[
            "member"
        ]
        .unique()
        .to_list()
    )
    return (
        cut.group_by("axis", "member")
        .agg(
            revenue.sum().alias("revenue_rows"),
            pl.col("fiscal_year").filter(revenue).min().alias("first_revenue_year"),
            pl.col("fiscal_year").filter(revenue).max().alias("last_revenue_year"),
            pl.col("fiscal_year").min().alias("first_year"),
            pl.col("fiscal_year").max().alias("last_year"),
        )
        .with_columns(pl.col("member").is_in(earning).alias("has_operating_income"))
        .join(measured, on=["axis", "member"], how="left")
        .with_columns(pl.col("reports_segment_measure").fill_null(False))
        .sort("axis", "member")
        .select(SEGMENT_MEMBERS.names())
        .cast(dtypes_of(SEGMENT_MEMBERS))
    )


def member_renames(dimension_normalization: pl.DataFrame) -> pl.DataFrame:
    """The labels as filed that the statements show under another name
    (:data:`MEMBER_RENAMES`), on the axis they show the member on.

    A label counts where it names one member on the axis and is no member's
    name there: Moody's filings label its segments MIS and MA, which a
    dimension override shows as "Moody's Investors Service" and "Moody's
    Analytics". A label that names two members names neither, and a member
    still shown under its own label keeps it.
    """
    labels = (
        dimension_normalization.filter(pl.col("normalized_member_label").is_not_null())
        .select(
            display_axis(pl.col("normalized_axis_label")).alias("axis"),
            pl.col("member_label").alias("filed_label"),
            pl.col("normalized_member_label").alias("member"),
        )
        .unique()
    )
    shown = labels.select("axis", pl.col("member").alias("filed_label")).unique()
    return ordering.sort(
        labels.filter(pl.col("filed_label") != pl.col("member"))
        .filter(pl.col("member").n_unique().over("axis", "filed_label") == 1)
        .join(shown, on=["axis", "filed_label"], how="anti"),
        ["axis", ordering.by_text("filed_label")],
    ).cast(dtypes_of(MEMBER_RENAMES))


def revenue_breakdowns(dimension_breakdowns: pl.DataFrame) -> pl.DataFrame:
    """The breakdowns of revenue (:data:`REVENUE_BREAKDOWNS`): each set of
    members that adds up to the line or to a member, in the fiscal years it
    did, as ``dimension_breakdowns`` stores them.

    Apple's Mac desktops and Mac portables add up to Mac in fiscal 2008 to
    2012, and iPhone, iPad, Mac and Wearables to Products from 2019. A
    member in none is no line of the split: Apple's one-off revenue
    adjustments on its product axis ("Change in estimate based on the
    availability of ...") are in none.
    """
    revenue = LINES["revenue"]
    rows = dimension_breakdowns.filter(
        (pl.col("statement") == revenue.statement)
        & (pl.col("normalized_label") == revenue.label)
        & (pl.col("members").list.len() > 0)
    )
    return ordering.sort(
        rows.select(
            "axis",
            pl.col("parent_member").fill_null(""),
            pl.col("members").list.sort(),
            pl.col("fiscal_years").list.min().cast(pl.Int64).alias("first_year"),
            pl.col("fiscal_years").list.max().cast(pl.Int64).alias("last_year"),
            "source",
        ),
        [
            "axis",
            ordering.by_text("parent_member"),
            "first_year",
            ordering.by_text(pl.col("members").list.join(";")),
        ],
    ).cast(dtypes_of(REVENUE_BREAKDOWNS))


#: Every published frame, by the name a stage declares in ``Stage.reads``.
VIEWS: dict[str, View] = {
    view.name: view
    for view in (
        View(
            "standard_lines",
            ("quarterly_financials", "yearly_financials"),
            standard_lines,
            STANDARD_LINES,
        ),
        View(
            "segment_lines",
            ("quarterly_financials", "yearly_financials"),
            segment_lines,
            SEGMENT_LINES,
        ),
        View(
            "segment_members",
            ("quarterly_financials", "yearly_financials"),
            segment_members,
            SEGMENT_MEMBERS,
        ),
        View(
            "member_renames",
            ("dimension_normalization",),
            member_renames,
            MEMBER_RENAMES,
        ),
        View(
            "revenue_breakdowns",
            ("dimension_breakdowns",),
            revenue_breakdowns,
            REVENUE_BREAKDOWNS,
        ),
        View(
            "statement_lines",
            ("quarterly_financials", "yearly_financials"),
            statement_lines,
            STATEMENT_LINES,
        ),
        View(
            "year_to_date_lines",
            ("financial_facts_normalized", "filings"),
            year_to_date_lines,
            YEAR_TO_DATE_LINES,
        ),
    )
}


async def load(conn: asyncpg.Connection, name: str, company_id: int) -> pl.DataFrame:
    """A published frame of one company, built from the stored tables."""
    view = VIEWS[name]
    return view.build(
        *[await db.load(conn, TABLES[source], company_id) for source in view.sources]
    )
