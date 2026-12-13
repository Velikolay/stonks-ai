"""What the statements pipeline publishes to the pipelines beside it.

Another pipeline never reads a statement table. The KPI pipeline needs the
company's headline figures (to rank a document's print, to read the scale a
table leaves unsaid, to check the model) and its members' names (so a
segment's KPI sits on the cut its revenue does). It gets them here, as
three frames with fixed columns:

- :func:`standard_lines`: six lines by key and period, as first printed.
- :func:`segment_members`: the members the yearly statements split a line
  by, with what each carries.
- :func:`member_labels`: each member's labels as filed.

Each is a function of the statement tables and nothing else, so what a
column of ``quarterly_financials`` means is known in this module only. A
refresh stage declares a frame by name in ``Stage.reads`` and reads it with
``data.table(name)``, like a table: the pipeline loads the tables it is
built from, and :class:`..inputs.CompanyData` builds it when it is first
read (:data:`VIEWS`). A script reads one with :func:`load`. Nothing is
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

from dataclasses import dataclass
from typing import Callable, Optional

import asyncpg
import polars as pl

from .io import db
from .io.schemas import DECIMAL, TABLES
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
}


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
        "line": pl.String,
        "concept": pl.String,
        "value": DECIMAL,
        # No filing printed the figure: the statement tables derived it.
        "calculated": pl.Boolean,
        # A period before the first filing, from a later comparative.
        "reprint": pl.Boolean,
        "filing_id": pl.Int32,
        "period_end": pl.Date,
        "fiscal_year": pl.Int64,
        "fiscal_quarter": pl.Int64,
        "period_months": pl.Int64,
    }
)
#: One row per axis and member a yearly statement line is split by.
SEGMENT_MEMBERS = pl.Schema(
    {
        "axis": pl.String,
        "member": pl.String,
        # The yearly rows of revenue on the member, and the last year of them.
        "revenue_rows": pl.Int64,
        "last_revenue_year": pl.Int64,
        # Operating income is reported on a member of this name, on any axis.
        "has_operating_income": pl.Boolean,
    }
)
#: One row per axis, label as filed and the name the statements show.
MEMBER_LABELS = pl.Schema(
    {"axis": pl.String, "filed_label": pl.String, "member": pl.String}
)

#: A line's period: a year closes the fourth quarter.
PERIOD = ["fiscal_year", "fiscal_quarter", "period_months"]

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


def _first_printed(quarterly: pl.DataFrame, yearly: pl.DataFrame) -> pl.DataFrame:
    """Every undimensioned statement line, by period: statement, label,
    concept, value, calculated, reprint, filing and period."""
    labels = {line.label for line in LINES.values()}
    parts = []
    for lines, months in ((quarterly, 3), (yearly, 12)):
        if lines.is_empty():
            continue
        lines = lines.filter((pl.col("axis") == "") & ~pl.col("is_abstract"))
        if "fiscal_quarter" not in lines.columns:
            lines = lines.with_columns(pl.lit(4).alias("fiscal_quarter"))
        # The line as filed: what the period's own report printed, which is
        # what its release printed. A restated quarter is a later print. A
        # year whose 10-K is on another basis than its 10-Qs is read as the
        # tables show it, so its four quarters stay on the 10-K's basis.
        filed = pl.col("original_value").is_not_null()
        if months == 3:
            off = _years_off_their_quarters(lines, labels)
            filed = filed & ~pl.col("fiscal_year").is_in(off)
        derived = (pl.col("source_type") == "calculated").fill_null(False)
        parts.append(
            lines.select(
                "statement",
                "normalized_label",
                "concept",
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


def _to_parent(lines: pl.DataFrame) -> pl.DataFrame:
    """Net income attributable to the parent, one line per period where the
    Income Statement lets it be read: ``NetIncomeLoss``'s own line, else
    ``ProfitLoss``'s line less the first noncontrolling-interest line the
    period holds."""
    income = lines.filter(pl.col("statement") == "Income Statement")
    parent = income.filter(pl.col("concept") == TO_PARENT).unique(
        subset=PERIOD, keep="first", maintain_order=True
    )
    consolidated = income.filter(pl.col("concept") == CONSOLIDATED).unique(
        subset=PERIOD, keep="first", maintain_order=True
    )
    noncontrolling = (
        income.filter(pl.col("concept").is_in(TO_NONCONTROLLING))
        .with_columns(
            pl.col("concept")
            .replace_strict(
                {c: i for i, c in enumerate(TO_NONCONTROLLING)}, return_dtype=pl.Int32
            )
            .alias("_preference")
        )
        .sort("_preference", maintain_order=True)
        .unique(subset=PERIOD, keep="first", maintain_order=True)
        .select(
            *PERIOD,
            pl.col("value").alias("_nci"),
            pl.col("calculated").alias("_nci_calculated"),
            pl.col("reprint").alias("_nci_reprint"),
        )
    )
    less = (
        consolidated.join(noncontrolling, on=PERIOD, how="inner")
        .join(parent, on=PERIOD, how="anti")
        .with_columns(
            (pl.col("value") - pl.col("_nci")).alias("value"),
            # A restated quarter of the deduction makes the difference no
            # printed figure either, though the line itself was filed.
            (pl.col("calculated") | pl.col("_nci_calculated")).alias("calculated"),
            (pl.col("reprint") | pl.col("_nci_reprint")).alias("reprint"),
            (pl.col("concept") + " less noncontrolling interests").alias("concept"),
        )
        .drop("_nci", "_nci_calculated", "_nci_reprint")
    )
    return pl.concat([parent, less], how="vertical_relaxed")


def _continuing_operations(lines: pl.DataFrame) -> pl.DataFrame:
    line = LINES["operating_cash_flow"]
    return lines.filter(
        (pl.col("statement") == line.statement)
        & (pl.col("concept") == CONTINUING_OPERATING)
    )


#: Lines read by concept before their label: the reading tried first.
_BY_CONCEPT: dict[str, Callable[[pl.DataFrame], pl.DataFrame]] = {
    "net_income": _to_parent,
    "operating_cash_flow": _continuing_operations,
}


def standard_lines(quarterly: pl.DataFrame, yearly: pl.DataFrame) -> pl.DataFrame:
    """Each published line, one row per period the statement tables hold it
    for (:data:`STANDARD_LINES`), from ``quarterly_financials`` and
    ``yearly_financials``."""
    printed = _first_printed(quarterly, yearly)
    if printed.is_empty():
        return pl.DataFrame(schema=STANDARD_LINES)
    parts = []
    for key, line in LINES.items():
        readings = [
            printed.filter(
                (pl.col("statement") == line.statement)
                & (pl.col("normalized_label") == line.label)
            )
        ]
        if key in _BY_CONCEPT:
            readings.insert(0, _BY_CONCEPT[key](printed))
        parts.append(
            pl.concat(readings, how="diagonal_relaxed").with_columns(
                pl.lit(key).alias("line")
            )
        )
    # The first row of a line and period wins: the reading by concept before
    # the label's.
    return (
        pl.concat(parts, how="diagonal_relaxed")
        .unique(subset=["line", *PERIOD], keep="first", maintain_order=True)
        .select(STANDARD_LINES.names())
        .cast(dict(STANDARD_LINES))
    )


def segment_members(yearly: pl.DataFrame) -> pl.DataFrame:
    """The members ``yearly_financials`` splits any line by
    (:data:`SEGMENT_MEMBERS`), in axis and member order."""
    cut = yearly.filter((pl.col("axis") != "") & (pl.col("member") != ""))
    if cut.is_empty():
        return pl.DataFrame(schema=SEGMENT_MEMBERS)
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
            pl.col("fiscal_year").filter(revenue).max().alias("last_revenue_year"),
        )
        .with_columns(pl.col("member").is_in(earning).alias("has_operating_income"))
        .sort("axis", "member")
        .select(SEGMENT_MEMBERS.names())
        .cast(dict(SEGMENT_MEMBERS))
    )


def member_labels(dimension_normalization: pl.DataFrame) -> pl.DataFrame:
    """Each member's labels as filed (:data:`MEMBER_LABELS`): the label a
    filing gave it, on the axis the statements show it on, beside the name
    they show. A member no override renamed has its own name as its label."""
    return (
        dimension_normalization.filter(pl.col("normalized_member_label").is_not_null())
        .select(
            display_axis(pl.col("normalized_axis_label")).alias("axis"),
            pl.col("member_label").alias("filed_label"),
            pl.col("normalized_member_label").alias("member"),
        )
        .unique()
        .sort("axis", "filed_label", "member", nulls_last=True)
        .cast(dict(MEMBER_LABELS))
    )


@dataclass(frozen=True)
class View:
    """A published frame: its name, the tables it is built from, in the
    order :attr:`build` takes them, and its columns."""

    name: str
    sources: tuple[str, ...]
    build: Callable[..., pl.DataFrame]
    schema: pl.Schema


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
            "segment_members", ("yearly_financials",), segment_members, SEGMENT_MEMBERS
        ),
        View(
            "member_labels", ("dimension_normalization",), member_labels, MEMBER_LABELS
        ),
    )
}


async def load(conn: asyncpg.Connection, name: str, company_id: int) -> pl.DataFrame:
    """A published frame of one company, built from the stored tables."""
    view = VIEWS[name]
    return view.build(
        *[await db.load(conn, TABLES[source], company_id) for source in view.sources]
    )
