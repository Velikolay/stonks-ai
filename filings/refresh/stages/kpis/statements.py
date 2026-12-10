"""The KPIs the statement tables supply.

A KPI whose catalog row names a ``statement`` and a ``statement_label``
(revenue, operating and net income, diluted EPS and operating cash flow) is
that line of ``quarterly_financials`` and ``yearly_financials``,
undimensioned. A percent KPI bound to a line (gross and operating margin) is
that line's share of the revenue KPI's line. This module is the only reader
of those lines for the KPI tables: :mod:`.normalized` ranks its rows before
any document's print, and checks the prints of KPIs whose catalog row sets
``check_prints`` against them.

Net income is the company's share: net income attributable to its owners,
the figure a release headlines and diluted EPS divides. It is read by
concept before label: ``NetIncomeLoss`` where the statement has it, else
``ProfitLoss`` (filers that print both put it on the "Net Income" line) less
the income attributable to noncontrolling interests, else the bound line.
S&P Global's second quarter of 2025 is 1,160 less 88, its 1,072 million;
Palantir's 2022 quarters print only "Net income attributable to common
stockholders".

Operating cash flow is the continuing operations' where the cash flow
statement tags it apart, the figure a release headlines and free cash flow
starts from, else the bound line. AMD's 2025 statements print both, and
its release prints 6,493 million for continuing operations beside 1,216
for discontinued ones, never the 7,709 they add up to.

The lines are read as filed (``original_value``): the statement tables show
a year that moved onto next year's filings restated, while a KPI is the
figure first printed. A statement row includes the quarter the statement
tables calculate as filed (a fourth quarter as the year less the nine months
its 10-Qs filed), except a calculated per-share quarter, which is no figure:
the release's print of it stands. A year whose 10-K stands on another basis
than its 10-Qs has no fourth quarter as filed, and is read as the tables
show it, restated (:func:`_years_off_their_quarters`). Each row has
``source`` ``statement``, ``source_type`` ``calculated`` for a derived
quarter or a margin, names its filing (``source_url``), and quotes the
concept, the filing and the value; a margin quotes both lines and the
division.
"""

from __future__ import annotations

from decimal import Decimal
from typing import Any

import polars as pl

from ...inputs import CompanyData
from ..quarterly.restatement import OVERSHOOT

REVENUE = "revenue"
NET_INCOME = "net_income"
OPERATING_CASH_FLOW = "operating_cash_flow"
#: Operating cash flow of continuing operations, which a filer with
#: discontinued operations headlines.
CONTINUING_OPERATING = (
    "us-gaap:NetCashProvidedByUsedInOperatingActivitiesContinuingOperations"
)
#: KPIs read by concept before their bound line's label, where the KPI is
#: bound to that statement: KPI -> (statement, concept).
BY_CONCEPT = {OPERATING_CASH_FLOW: ("Cash Flow Statement", CONTINUING_OPERATING)}
#: A KPI in this unit bound to a statement line is that line's share of
#: revenue.
SHARE_OF_REVENUE = "percent"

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

#: Where each period length is read.
SOURCES = (("quarterly_financials", 3), ("yearly_financials", 12))
#: A statement line's period, as the KPI tables key it: a year closes the
#: fourth quarter.
PERIOD = ["fiscal_year", "fiscal_quarter", "period_months"]

#: How each kind of print ranks for a slot, first wins: the statement tables,
#: the facts a 10-Q or 10-K tagged (EDGAR's company facts), a document's
#: table, a calculated statement quarter that every document print
#: contradicts, prose, then a statement line for a period before the
#: company's first XBRL filing, which a later filing reprinted.
SOURCE_RANK = {
    "statement": 0,
    "company_facts": 1,
    "table": 2,
    "contradicted": 3,
    "extracted": 4,
    "reprint": 5,
}
#: How a reprint's quote names the later filing that printed it.
REPRINTED = ", as reprinted in the "


def is_reprint() -> pl.Expr:
    """A row of ``kpi_facts_normalized`` is a statement reprint (or a ratio
    of one): a figure of a period before the first filing."""
    return (
        (pl.col("source") == "statement")
        & pl.col("source_quote").str.contains(REPRINTED, literal=True)
    ).fill_null(False)


#: A calculated statement quarter is contradicted when no document print of
#: the slot is within this share of it.
AGREES = 0.02


def _years_off_their_quarters(quarters: pl.DataFrame, labels: set[str]) -> list:
    """Fiscal years whose 10-K stands on another basis than their 10-Qs.

    A bound line's three quarters as filed exceed its 10-K by more than the
    statement tables' overshoot, so the 10-K left out something the 10-Qs
    held (S&P Global's 2012 without McGraw-Hill Education), and the tables
    moved the year. Such a year has no fourth quarter as filed, since the
    10-K less those quarters is no figure for any of its lines, and its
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


def _lines(data: CompanyData, labels: set[str]) -> pl.DataFrame:
    """Every undimensioned statement line, by period: statement, label,
    concept, value, calculated, reprint, filing and period."""
    parts = []
    for table, months in SOURCES:
        lines = data.table(table)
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
                # filing's comparative. It is no first print, so it fills
                # only a slot no document prints, and diagnostic 17 checks
                # no print against it; where a release matches it, it still
                # tells the release's unstated scale.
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


def _bound(lines: pl.DataFrame, defs: pl.DataFrame) -> pl.DataFrame:
    """Each bound KPI's line, one per period: the line its catalog row
    names, net income the parent's share where it can be read."""
    bound = defs.filter(pl.col("statement").is_not_null()).select(
        "kpi", "statement", "statement_label"
    )
    by_label = lines.join(
        bound,
        left_on=["statement", "normalized_label"],
        right_on=["statement", "statement_label"],
        how="inner",
    )
    preferred = []
    if NET_INCOME in bound["kpi"].to_list():
        preferred.append(
            _to_parent(lines).with_columns(pl.lit(NET_INCOME).alias("kpi"))
        )
    for kpi, (statement, concept) in BY_CONCEPT.items():
        # Only where the KPI is bound to that statement's line: a company
        # that binds it elsewhere keeps its own line.
        if bound.filter(
            (pl.col("kpi") == kpi) & (pl.col("statement") == statement)
        ).is_empty():
            continue
        preferred.append(
            lines.filter(
                (pl.col("statement") == statement) & (pl.col("concept") == concept)
            ).with_columns(pl.lit(kpi).alias("kpi"))
        )
    # The first row of a KPI and period wins: a preferred line before the
    # bound label's.
    return pl.concat([*preferred, by_label], how="diagonal_relaxed").unique(
        subset=["kpi", *PERIOD], keep="first", maintain_order=True
    )


def _amount(value: Any, unit: str) -> str:
    number = Decimal(str(value))
    if unit == "usd_per_share":
        return f"{number:,.2f}"
    return f"{number:,.0f}"


def statement_rows(data: CompanyData, defs: pl.DataFrame) -> pl.DataFrame:
    """One row per bound KPI and period the statement tables hold, with the
    columns :mod:`.normalized` ranks prints by."""
    if defs.filter(pl.col("statement").is_not_null()).is_empty():
        return pl.DataFrame()
    bound_labels = set(
        defs.filter(pl.col("statement").is_not_null())["statement_label"].to_list()
    )
    lines = _lines(data, bound_labels)
    if lines.is_empty():
        return pl.DataFrame()
    bound = _bound(lines, defs)
    units = {r["kpi"]: r["unit"] for r in defs.iter_rows(named=True)}
    filings = {
        r["id"]: r
        for r in data.table("filings")
        .select("id", "form_type", "public_url", "filing_date")
        .iter_rows(named=True)
    }
    revenue = {
        tuple(r[k] for k in PERIOD): r
        for r in bound.filter(pl.col("kpi") == REVENUE).iter_rows(named=True)
    }

    def cite(line: dict, unit: str) -> str:
        """The line's concept, where it was read and its amount."""
        filing = filings[line["filing_id"]]
        form = filing["form_type"]
        quarter, year = line["fiscal_quarter"], line["fiscal_year"]
        if line["period_months"] == 12:
            period = f"FY {year}"
        elif not line["calculated"]:
            period = f"Q{quarter} {year}"
        elif quarter == 4:
            # No filing prints a calculated fourth quarter: say how it was
            # derived.
            period = f"FY {year} less nine months (Q4)"
        else:
            # A quarter a later filing restated: the value is not the one
            # this filing printed.
            period = f"Q{quarter} {year}, as restated"
        if line["reprint"]:
            # The filing is a year later than the period it reprints.
            where = f"{period}{REPRINTED}{form} filed {filing['filing_date']}"
        else:
            where = f"{form} {period}"
        return f"{line['concept']} | {where} | {_amount(line['value'], unit)}"

    out: list[dict] = []
    for line in bound.iter_rows(named=True):
        kpi, unit = line["kpi"], units.get(line["kpi"], "usd")
        filing = filings.get(line["filing_id"])
        if filing is None or line["value"] is None:
            continue
        derived = line["calculated"]
        base_reprint = False
        value = Decimal(str(line["value"]))
        ratio = unit == SHARE_OF_REVENUE
        if ratio:
            base = revenue.get(tuple(line[k] for k in PERIOD))
            if kpi == REVENUE or base is None or not base["value"]:
                continue
            if base["filing_id"] not in filings:
                continue
            derived = derived or base["calculated"]
            base_reprint = base["reprint"]
            value = (value / Decimal(str(base["value"])) * 100).quantize(
                Decimal("0.01")
            )
            quote = f"{cite(line, 'usd')} / {cite(base, 'usd')} = {value}%"
        else:
            quote = cite(line, unit)
        if derived and unit == "usd_per_share":
            # A per-share fourth quarter as the year less nine months is no
            # figure (share counts differ by quarter): the release's print
            # stands.
            continue
        out.append(
            {
                "kpi": kpi,
                "axis": "",
                "member": "",
                "value": value,
                "fiscal_year": line["fiscal_year"],
                "fiscal_quarter": line["fiscal_quarter"],
                "period_months": line["period_months"],
                "period_end": line["period_end"],
                "published_date": filing["filing_date"],
                "source_url": filing["public_url"],
                "source_quote": quote,
                "source_type": "calculated" if derived or ratio else "reported",
                "_source_rank": SOURCE_RANK[
                    "reprint" if line["reprint"] or base_reprint else "statement"
                ],
                # A quarter the statement tables derive, which every
                # document print may contradict (.normalized).
                "_calculated": derived,
            }
        )
    if not out:
        return pl.DataFrame()
    return pl.DataFrame(out, infer_schema_length=None)
