"""Each ratio input per company and period, read by the lines
``ratio-input-sources.csv`` names (docs/ratios.md, section 4).

An input's rows in the config are grouped into alternatives, tried in
ascending order: a period takes the first alternative that applies to it.
An alternative applies where every ``required`` row has a figure and at
least one row has one, all in one currency; its figure is the sum of its
rows' figures, each times its weight, a row with no figure counting as
zero. So ``total_debt`` is a sum of the parts a filer prints, and
``gross_profit`` the tagged line, else revenue less cost of revenue.

A row reads one of:

- ``statement``: an undimensioned line of a statement by its concept,
  through the statements' published ``statement_lines``;
- ``line``: one of the statements' standard lines by its key (``revenue``,
  ``net_income``), read as the KPI tables read them;
- ``kpi``: the company's undimensioned series of a KPI key, which reach
  back before the first XBRL filing and give a 20-F filer its quarters;
- ``members``: the sum of a KPI's members on one axis, where a filer tags
  a figure only by class: the cover page's shares outstanding of
  Alphabet's Class A, B and C;
- ``tagged``: a figure the filings tag in their notes, a KPI of category
  ``input`` read from the tagged facts (Amazon's current portion of
  long-term debt, which its balance sheet folds into accrued expenses),
  read only in a period the row's ``statement`` prints, and left out
  where it already prints a line at that amount, under whatever concept:
  NVIDIA tags its "Short-term debt" line again as the current portion of
  long-term debt, and a 10-Q tags the quarter a year back, whose balance
  sheet no filing printed, beside the other half of its debt (Walmart's
  commercial paper of fiscal 2009);
- ``input``: another input, already resolved (gross profit as revenue less
  cost of revenue);
- ``none``: nothing, and the input does not apply to the company (Visa
  prints no cost of revenue): its ratios are absent, by nature.

A company's rows for an input replace the global rows for it. A row's
``from_year`` and ``to_year`` bound the fiscal years it is read in. A
``none`` row bounded by years says the input does not apply in those years
alone, and leaves the other rows in place: Tesla's balance sheet prints its
finance leases inside its debt lines from 2015.

An alternative whose rows name ``agrees_with`` applies to a period only
where its figure is within 1% of that input's figure on the same basis
(:data:`AGREEMENT`): long-term debt read with a part from the notes must
agree with the debt note's maturity table. A quarter, whose filing prints
no maturity table, takes such an alternative where the year ends on both
sides of it took it, the last year end alone after the company's last
annual report. An input whose :attr:`Input.magnitude` is set is stored
without its sign.

Each figure is on two bases: ``value`` as the statement tables show it
(restated in a year that moved onto the next year's filings) and
``original_value`` as first printed. A KPI is a first print, the same on
both. A reprint, a figure known only from a later filing's comparative (a
period before the company's first XBRL filing, or a statement figure the
KPI tables took where no document printed the slot), is no first print:
it has a ``value`` and no ``original_value``. Each basis takes the first
alternative that applies to it on that basis, so a period the statements
know only as a reprint takes its first print from a KPI the period's own
documents printed, where the input reads one (``original_source``,
``original_alternative``). A trailing twelve months is the sum of four
consecutive fiscal quarters on each basis, for amounts
(:attr:`Input.has_ttm`).
"""

from __future__ import annotations

import re
from collections import Counter
from dataclasses import dataclass, field, replace
from datetime import date
from decimal import Decimal
from typing import Mapping, Optional, Sequence

import polars as pl

from filings.core.releases import (
    AMOUNT_UNITS,
    QUARTER_LABEL,
    RESULTS_ROWS,
    QuarterPrint,
    by_day,
)

from .catalog import INPUTS, Input
from .formulas import Applies

QUARTERLY = "quarterly"
TTM = "ttm"
YEARLY = "yearly"
#: ``fiscal_quarter`` of a fiscal year's row.
YEAR = 0

#: Where a row is read from. A ``divide`` row reads another input like an
#: ``input`` row, and the sum of its alternative's other rows is divided by
#: it (:func:`_combined`).
LINE, STATEMENT, KPI, MEMBERS, TAGGED, INPUT, DIVIDE, NONE = (
    "line",
    "statement",
    "kpi",
    "members",
    "tagged",
    "input",
    "divide",
    "none",
)
SOURCES = (LINE, STATEMENT, KPI, MEMBERS, TAGGED, INPUT, DIVIDE, NONE)
#: The rows that read another input.
READS_INPUT = (INPUT, DIVIDE)
#: A divisor this small, or smaller, says too little: an EPS under five
#: cents gives a share count off by a cent's rounding in a fifth or more.
DIVISOR_FLOOR = Decimal("0.05")

#: How close an alternative's figure must be to the input it names in
#: ``agrees_with``, as a share of that input's figure.
AGREEMENT = Decimal("0.01")
#: A part of a sum is material in a quarter where it is this share of the
#: sum at the year ends around it, or more (:func:`_short_of_a_part`).
MATERIAL_PART = Decimal("0.05")
#: The weighted share counts, read on shares where a filer tagged them in
#: thousands (:func:`on_shares`), from the period's net income and diluted
#: EPS.
WEIGHTED_COUNTS = ("basic_shares", "diluted_shares")
#: A count at a date and the weighted count it is held to: a figure ten
#: times its period's weighted basic count or more, or a tenth or less, is
#: at another scale and does not apply (:func:`_on_its_scale`). A listing
#: or a merger moves the count a few times over in a quarter (Uber's first
#: quarter of 2019: 1,696 million on the cover beside 454 million weighted);
#: AMD's second-quarter 2012 cover tags 707,555,106 million shares.
SCALE_CHECKS = {"shares_outstanding": "basic_shares"}
SCALE_BOUND = Decimal(10)
#: What an input is checked against beyond what its rows read, so it is
#: resolved after them (:func:`in_order`).
CHECKED_AGAINST: dict[str, tuple[str, ...]] = {
    **{key: ("net_income", "eps_diluted") for key in WEIGHTED_COUNTS},
    **{key: (reference,) for key, reference in SCALE_CHECKS.items()},
}

#: A period: granularity, fiscal year and quarter (:data:`YEAR` for a year).
Period = tuple[str, int, int]

_CURRENCY = re.compile(r"^([a-z]{3})(?:PerShare)?$", re.IGNORECASE)


@dataclass(frozen=True)
class Source:
    """One row of ``ratio_input_sources``."""

    id: int
    company_id: int
    input: str
    alternative: int
    source: str
    statement: Optional[str]
    concept: Optional[str]
    weight: Decimal
    required: bool
    from_year: Optional[int]
    to_year: Optional[int]
    note: Optional[str]
    #: An input the alternative's figure must agree with (:data:`AGREEMENT`).
    agrees_with: Optional[str] = None
    #: The alternative stands in for a figure the company does not state, so
    #: its figures are ``approximate`` (Walmart's intangible assets, of which
    #: it tags the indefinite-lived alone).
    approximate: bool = False

    def reads(self, fiscal_year: int) -> bool:
        return (self.from_year is None or fiscal_year >= self.from_year) and (
            self.to_year is None or fiscal_year <= self.to_year
        )

    @property
    def masks_years(self) -> bool:
        """A ``none`` row bounded by years: the input does not apply in
        those years, and its other rows stay."""
        return self.source == NONE and (
            self.from_year is not None or self.to_year is not None
        )


@dataclass(frozen=True)
class Figure:
    """One input's figure for one period, with where it comes from: a
    row of ``ratio_inputs`` without the company and the input."""

    period: Period
    #: None for a KPI year before the fiscal calendar reaches.
    period_end: Optional[date]
    value: Optional[Decimal]
    original_value: Optional[Decimal]
    currency: Optional[str]
    source: str
    concept: Optional[str]
    filing_id: Optional[int]
    original_filing_id: Optional[int]
    source_url: Optional[str]
    source_quote: str
    printed_on: Optional[date]
    alternative: Optional[int] = None
    #: Where ``original_value`` comes from: its source and alternative,
    #: another than ``value``'s where the value is a reprint. None where the
    #: figure has no first print.
    original_source: Optional[str] = None
    original_alternative: Optional[int] = None
    #: The day the value shown was printed, where another filing than the
    #: first print's gives it (a statement figure a later filing restated):
    #: what puts the value on today's share count (:func:`on_todays_count`).
    #: None where it is ``printed_on``.
    shown_on: Optional[date] = None
    #: The figure stands in for one the company does not print: a balance
    #: of shares read from a weighted average (:func:`_approximate`).
    approximate: bool = False

    @property
    def value_printed_on(self) -> Optional[date]:
        """The day the value shown was printed."""
        return self.shown_on or self.printed_on

    @property
    def shown(self) -> Optional[Decimal]:
        """The value the quote describes: the one shown, else the first print."""
        return self.value if self.value is not None else self.original_value


def sources_of(config: pl.DataFrame, company_id: int) -> dict[str, list[Source]]:
    """The rows each input of the company is read by: its own rows for an
    input where it has any, else the global ones (company 0), with its
    ``none`` rows bounded by years beside them. An input with an unbounded
    ``none`` row is left out, and so is one no row names."""
    rows = [
        Source(
            id=r["id"],
            company_id=r["company_id"],
            input=r["input"],
            alternative=r["alternative"],
            source=r["source"],
            statement=r["statement"],
            concept=r["concept"],
            weight=Decimal(str(r["weight"])) if r["weight"] is not None else Decimal(1),
            required=bool(r["required"]),
            from_year=r["from_year"],
            to_year=r["to_year"],
            note=r["note"],
            agrees_with=r.get("agrees_with"),
            approximate=bool(r.get("approximate")),
        )
        for r in config.filter(pl.col("company_id").is_in([0, company_id]))
        .sort("id")
        .iter_rows(named=True)
    ]
    by_input: dict[str, list[Source]] = {}
    for owner in (0, company_id):
        own: dict[str, list[Source]] = {}
        for row in rows:
            if row.company_id == owner and not row.masks_years:
                own.setdefault(row.input, []).append(row)
        by_input.update(own)
    for row in rows:
        if row.company_id == company_id and row.masks_years:
            by_input.setdefault(row.input, []).append(row)
    unknown = sorted(set(by_input) - set(INPUTS))
    if unknown:
        raise KeyError(f"ratio_input_sources names inputs no catalog has: {unknown}")
    # A none row is no alternative, and may name none.
    return {
        key: sorted(found, key=lambda s: (s.alternative or 0, s.id))
        for key, found in by_input.items()
        if not any(s.source == NONE and not s.masks_years for s in found)
    }


def not_applying(config: pl.DataFrame, company_id: int) -> "Applies":
    """Whether an input applies to the company in a fiscal year: not where
    one of its own ``none`` rows says so, unbounded or bounded to years
    holding it. What makes a combination's part zero there (the cash
    conversion cycle's days inventory, for a company that holds none:
    :class:`~filings.ratios.formulas.Combination`)."""
    rows = [
        (r["input"], r["from_year"], r["to_year"])
        for r in config.filter(
            (pl.col("company_id") == company_id) & (pl.col("source") == NONE)
        ).iter_rows(named=True)
    ]

    def applies(key: str, fiscal_year: int) -> bool:
        return not any(
            k == key
            and (start is None or fiscal_year >= start)
            and (end is None or fiscal_year <= end)
            for k, start, end in rows
        )

    return applies


def in_order(sources: Mapping[str, Sequence[Source]]) -> list[str]:
    """The inputs in an order where each comes after those its ``input``
    rows read; an input read but not resolved for the company counts as
    absent. Raises on a cycle."""
    order: list[str] = []
    state: dict[str, str] = {}

    def visit(key: str, path: tuple[str, ...]) -> None:
        if state.get(key) == "done":
            return
        if state.get(key) == "visiting":
            raise ValueError(
                "ratio inputs read each other round a cycle: "
                + " -> ".join((*path, key))
            )
        state[key] = "visiting"
        reads = [
            read
            for row in sources.get(key, ())
            for read in (
                row.concept if row.source in READS_INPUT else None,
                row.agrees_with,
            )
        ]
        for read in (*reads, *CHECKED_AGAINST.get(key, ())):
            if read is not None and read in sources:
                visit(read, (*path, key))
        state[key] = "done"
        order.append(key)

    for key in sorted(sources):
        visit(key, ())
    return order


def currency_of(unit: Optional[str]) -> Optional[str]:
    """The ISO code a statement unit names: ``usd`` and ``usdPerShare``
    are USD; ``shares`` and the rest name none."""
    match = _CURRENCY.match(unit or "")
    if match is None or match.group(1).lower() == "pure":
        return None
    return match.group(1).upper()


def reporting_currency(lines: pl.DataFrame) -> Optional[str]:
    """The currency most of the company's statement lines are in."""
    counts = Counter(
        c for c in (currency_of(u) for u in lines.get_column("unit").to_list()) if c
    )
    if not counts:
        return None
    return sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))[0][0]


def _amount(value: Decimal, unit: str) -> str:
    if unit == "per_share":
        return f"{value:,.2f}"
    return f"{value:,.0f}"


def _period_text(year: int, quarter: int) -> str:
    return f"FY {year}" if quarter == YEAR else f"Q{quarter} {year}"


@dataclass(frozen=True)
class Readers:
    """What a company's rows read: its published statement lines, its KPI
    series, its filings and documents, and its reporting currency."""

    lines: pl.DataFrame
    quarterly_kpis: pl.DataFrame
    yearly_kpis: pl.DataFrame
    filings: Mapping[int, dict]
    filing_by_url: Mapping[str, dict]
    document_dates: Mapping[int, date]
    document_by_url: Mapping[str, date]
    currency: Optional[str]
    #: The end of the fiscal quarter after each quarter: a document
    #: published later is not the period's own (:func:`next_quarter_ends`).
    next_quarter_ends: Mapping[tuple[int, int], date] = field(default_factory=dict)
    #: The fiscal year and quarter a document reports on, where it names
    #: one (a periodic report's sections, most IR documents), by id and URL.
    document_periods: Mapping[int, tuple[int, int]] = field(default_factory=dict)
    document_period_by_url: Mapping[str, tuple[int, int]] = field(default_factory=dict)
    #: The amounts each statement prints in each period, on either basis:
    #: the periods a ``tagged`` row is read in, and what it must not repeat
    #: (:func:`statement_amounts`).
    printed_amounts: Mapping[tuple[str, Period], frozenset[Decimal]] = field(
        default_factory=dict
    )

    def filing(self, filing_id: Optional[int]) -> Optional[dict]:
        if filing_id is None:
            return None
        # A prior period's filing is its source's id negated.
        return self.filings.get(abs(filing_id))


def readers(
    lines: pl.DataFrame,
    quarterly_kpis: pl.DataFrame,
    yearly_kpis: pl.DataFrame,
    filings: pl.DataFrame,
    documents: pl.DataFrame,
    next_ends: Optional[Mapping[tuple[int, int], date]] = None,
) -> Readers:
    filing_rows = {
        r["id"]: r
        for r in filings.select(
            "id", "form_type", "filing_date", "public_url"
        ).iter_rows(named=True)
    }
    by_url: dict[str, dict] = {}
    for r in sorted(filing_rows.values(), key=lambda r: r["id"]):
        if r["public_url"]:
            by_url.setdefault(r["public_url"], r)
    document_dates = {
        r["id"]: r["published_date"]
        for r in documents.select("id", "published_date").iter_rows(named=True)
    }
    document_by_url: dict[str, date] = {}
    for r in (
        documents.select("url", "published_date")
        .sort("published_date", "url")
        .iter_rows(named=True)
    ):
        document_by_url.setdefault(r["url"], r["published_date"])
    document_periods: dict[int, tuple[int, int]] = {}
    document_period_by_url: dict[str, tuple[int, int]] = {}
    for r in (
        documents.filter(
            pl.col("fiscal_year").is_not_null() & pl.col("fiscal_quarter").is_not_null()
        )
        .select("id", "url", "published_date", "fiscal_year", "fiscal_quarter")
        .sort("published_date", "url", "id")
        .iter_rows(named=True)
    ):
        document_periods[r["id"]] = (r["fiscal_year"], r["fiscal_quarter"])
        document_period_by_url.setdefault(
            r["url"], (r["fiscal_year"], r["fiscal_quarter"])
        )
    return Readers(
        lines=lines,
        printed_amounts=statement_amounts(lines),
        quarterly_kpis=quarterly_kpis,
        yearly_kpis=yearly_kpis,
        filings=filing_rows,
        filing_by_url=by_url,
        document_dates=document_dates,
        document_by_url=document_by_url,
        currency=reporting_currency(lines),
        next_quarter_ends=dict(next_ends or {}),
        document_periods=document_periods,
        document_period_by_url=document_period_by_url,
    )


def statement_amounts(
    lines: pl.DataFrame,
) -> dict[tuple[str, Period], frozenset[Decimal]]:
    """Every amount each statement prints in a quarter or a year, on its
    undimensioned lines, as shown and as first printed."""
    rows = lines.filter(
        pl.col("line").is_null() & pl.col("period_months").is_in([3, 12])
    ).select(
        "statement",
        "fiscal_year",
        "fiscal_quarter",
        "period_months",
        "value",
        "original_value",
    )
    found: dict[tuple[str, Period], set[Decimal]] = {}
    for r in rows.iter_rows(named=True):
        period: Period = (
            (YEARLY, r["fiscal_year"], YEAR)
            if r["period_months"] == 12
            else (QUARTERLY, r["fiscal_year"], r["fiscal_quarter"])
        )
        amounts = found.setdefault((r["statement"], period), set())
        for amount in (r["value"], r["original_value"]):
            if amount is not None:
                amounts.add(Decimal(str(amount)))
    return {key: frozenset(v) for key, v in found.items()}


def _beside_statement(figure: "Figure", statement: str, readers: Readers) -> bool:
    """A tagged figure of a period the statement prints, at an amount none
    of its lines shows there: a part the statement folds into a wider line,
    not a second tag of a line it shows (zero aside), nor a comparative of
    a period whose statement the tables do not hold."""
    printed = readers.printed_amounts.get((statement, figure.period))
    if printed is None:
        return False
    return not any(
        amount is not None
        and Decimal(str(amount)) != 0
        and Decimal(str(amount)) in printed
        for amount in (figure.value, figure.original_value)
    )


def next_quarter_ends(
    quarters: Sequence[tuple[int, int, date]],
) -> dict[tuple[int, int], date]:
    """For each fiscal quarter (year, quarter, end), the end of the quarter
    after it, where the calendar names that one."""
    ends = {(year, quarter): end for year, quarter, end in quarters}
    out: dict[tuple[int, int], date] = {}
    for year, quarter in ends:
        following = (year, quarter + 1) if quarter < 4 else (year + 1, 1)
        if following in ends:
            out[(year, quarter)] = ends[following]
    return out


def _statement_figures(
    rows: pl.DataFrame, readers: Readers, spec: Input
) -> dict[Period, Figure]:
    """One figure per period of ``rows`` (statement lines of one concept
    or key): a quarter's and a year's. Where a concept is printed under two
    labels in one period, the label it is printed under in most periods
    is read, the first by name on a tie."""
    rows = rows.filter(pl.col("period_months").is_in([3, 12]))
    if rows.is_empty():
        return {}
    usual = (
        rows.group_by("label")
        .len()
        .sort(["len", "label"], descending=[True, False])
        .get_column("label")
        .to_list()
    )
    rank = {label: n for n, label in enumerate(usual)}
    rows = rows.with_columns(
        pl.col("label").replace_strict(rank, default=len(rank)).alias("_rank")
    ).sort("fiscal_year", "fiscal_quarter", "period_months", "_rank")
    out: dict[Period, Figure] = {}
    for r in rows.iter_rows(named=True):
        yearly = r["period_months"] == 12
        period: Period = (
            (YEARLY, r["fiscal_year"], YEAR)
            if yearly
            else (QUARTERLY, r["fiscal_year"], r["fiscal_quarter"])
        )
        if period in out:
            continue
        currency = None
        if spec.unit in ("currency", "per_share"):
            currency = currency_of(r["unit"]) or readers.currency
        # A reprint is no first print: the period's own filing never
        # printed it, so it has no figure as first printed.
        reprint = bool(r["reprint"])
        original = None if reprint else r["original_value"]
        original_filing_id = None if reprint else r["original_filing_id"]
        first = readers.filing(original_filing_id)
        shown = readers.filing(r["filing_id"])
        cited = first or shown
        out[period] = Figure(
            period=period,
            period_end=r["period_end"],
            value=r["value"],
            original_value=original,
            currency=currency,
            source="statement",
            concept=r["concept"],
            filing_id=r["filing_id"],
            original_filing_id=original_filing_id,
            source_url=cited["public_url"] if cited else None,
            source_quote=_cite(r, original, first, shown, spec),
            printed_on=cited["filing_date"] if cited else None,
            shown_on=shown["filing_date"] if shown else None,
        )
    return out


def _cite(
    row: dict,
    original: Optional[Decimal],
    first: Optional[dict],
    shown: Optional[dict],
    spec: Input,
) -> str:
    """A statement figure as the KPI tables quote one: its concept, the
    filing and period it was first printed in, or the later filing it was
    reprinted in, and its amount; with the restated figure and its filing
    where the two bases differ."""
    year, quarter = row["fiscal_year"], row["fiscal_quarter"]
    if row["period_months"] == 12:
        period = f"FY {year}"
    elif not row["calculated"]:
        period = f"Q{quarter} {year}"
    elif quarter == 4:
        period = f"FY {year} less nine months (Q4)"
    else:
        period = f"Q{quarter} {year}, as restated"
    cited = first or shown
    form = cited["form_type"] if cited else "filing"
    if row["reprint"] and cited is not None:
        where = f"{period}, as reprinted in the {form} filed {cited['filing_date']}"
    else:
        where = f"{form} {period}"
    value = row["value"]
    amount = _amount(original if original is not None else value, spec.unit)
    quote = f"{row['concept']} | {where} | {amount}"
    if original is not None and value is not None and value != original:
        later = (
            f" in the {shown['form_type']} filed {shown['filing_date']}"
            if shown is not None
            else ""
        )
        quote += f"; restated as {_amount(value, spec.unit)}{later}"
    return quote


def _kpi_figures(key: str, readers: Readers, spec: Input) -> dict[Period, Figure]:
    """The company's undimensioned series of KPI ``key``, its quarters and
    years. A KPI is its first print, so both bases are its value, except a
    reprint, which has no first print: source ``reprint`` (a statement
    figure printed only as a later filing's comparative, a tagged fact of a
    period its filing did not report on), and a print in a later document
    than the period's own. A document that names the fiscal period it
    reports on (a periodic report's sections, most IR documents) is the
    period's own where it reports on that period, a year's being its fourth
    quarter's, whenever it came out: TSMC's 20-F, filed in April. One that
    names none (an EDGAR 8-K or 6-K) is the period's own where the fiscal
    quarter after the period had not ended when it came out, the KPI
    tables' own test: Costco's fourth quarter of fiscal 2009 is read from
    its fiscal 2010 release, which printed it as a comparative a year
    later."""
    out: dict[Period, Figure] = {}
    for period, r in _kpi_rows(key, readers, members=False):
        if period not in out:
            out[period] = _kpi_figure(period, r, readers, spec)
    return out


def _kpi_member_figures(
    key: str, readers: Readers, spec: Input
) -> dict[Period, Figure]:
    """The sum of KPI ``key``'s members in each period, a ``members`` row:
    a cover page's shares outstanding by class (Alphabet's Class A, B and
    C, which earn the same per share). A period whose members sit on two
    axes has none, since one cut would count the other again. Its first
    print is the members' where each has one.

    A count the same period tags without a class, beside members, is the
    class the members leave out, where it equals neither their sum nor one
    of them: Alphabet's 10-Qs of the third and fourth quarters of 2009 tag
    Class A's 243 million without a class and Class B's 74 million on its
    member, and Mastercard's and Visa's of 2009-2010 do the same. In every
    period the companies tag both, the count without a class is such a
    class, never the total."""
    by_period: dict[Period, dict[tuple[str, str], Figure]] = {}
    for period, r in _kpi_rows(key, readers, members=True):
        cut = (r["axis"] or "", r["member"] or "")
        found = by_period.setdefault(period, {})
        if cut not in found:
            found[cut] = _kpi_figure(period, r, readers, spec)
    whole = _kpi_figures(key, readers, spec)
    out: dict[Period, Figure] = {}
    for period, found in by_period.items():
        if len({axis for axis, _ in found}) != 1:
            continue
        unclassed = whole.get(period)
        if unclassed is not None and _another_class(unclassed, list(found.values())):
            found = {**found, ("", UNCLASSED): unclassed}
        parts = sorted(found.items(), key=lambda item: item[0][1])
        figures = [f for _, f in parts]
        value = _sum_of([f.value for f in figures])
        original = _sum_of([f.original_value for f in figures])
        if value is None and original is None:
            continue
        terms = " + ".join(
            f"{member} {_amount(f.value, spec.unit)}"
            for (_, member), f in parts
            if f.value is not None
        )
        printed = [f.printed_on for f in figures if f.printed_on is not None]
        shown = [f.shown_on for f in figures if f.shown_on is not None]
        out[period] = replace(
            figures[0],
            value=value,
            original_value=original,
            source_quote=f"= {terms}; "
            + "; ".join(f"{member}: {f.source_quote}" for (_, member), f in parts),
            printed_on=max(printed) if printed else None,
            shown_on=max(shown) if shown else None,
        )
    return out


UNCLASSED = "without a class"


def _another_class(unclassed: Figure, members: list[Figure]) -> bool:
    """Whether a count tagged without a class, beside ``members``, is a
    class of its own: it is within 0.5% of neither their sum nor any one of
    them (a total, or a class tagged twice)."""
    value = unclassed.value
    if value is None or value == 0:
        return False
    values = [m.value for m in members if m.value is not None]

    def near(other: Decimal) -> bool:
        return abs(value - other) <= abs(value) * Decimal("0.005")

    return not near(sum(values, Decimal(0))) and not any(near(v) for v in values)


def _sum_of(values: list[Optional[Decimal]]) -> Optional[Decimal]:
    """The sum of ``values``, or None where one is missing: a basis whose
    parts are not all known has no figure."""
    if any(v is None for v in values):
        return None
    return sum((v for v in values if v is not None), Decimal(0))


def _kpi_rows(
    key: str, readers: Readers, *, members: bool
) -> list[tuple[Period, dict]]:
    """KPI ``key``'s rows with a value, quarters then years, in fiscal
    order: the undimensioned series, or with ``members`` the member rows."""
    out: list[tuple[Period, dict]] = []
    for frame, granularity in (
        (readers.quarterly_kpis, QUARTERLY),
        (readers.yearly_kpis, YEARLY),
    ):
        undimensioned = (pl.col("axis").fill_null("") == "") & (
            pl.col("member").fill_null("") == ""
        )
        rows = frame.filter(
            (pl.col("kpi") == key)
            & (~undimensioned if members else undimensioned)
            & pl.col("value").is_not_null()
        ).sort(
            "fiscal_year",
            *(["fiscal_quarter"] if granularity == QUARTERLY else []),
            "axis",
            "member",
            nulls_last=True,
        )
        for r in rows.iter_rows(named=True):
            quarter = r["fiscal_quarter"] if granularity == QUARTERLY else YEAR
            out.append(((granularity, r["fiscal_year"], quarter), r))
    return out


def _kpi_figure(period: Period, r: dict, readers: Readers, spec: Input) -> Figure:
    """One KPI row's figure: its value on both bases, unless a reprint."""
    currency = readers.currency if spec.unit in ("currency", "per_share") else None
    quarter = period[2]
    url = r["source_url"]
    printed = readers.document_dates.get(r["document_id"])
    if printed is None and url:
        printed = readers.document_by_url.get(url)
        filing = readers.filing_by_url.get(url)
        if printed is None and filing is not None:
            printed = filing["filing_date"]
    own = (r["fiscal_year"], 4 if quarter == YEAR else quarter)
    reports_on = readers.document_periods.get(r["document_id"])
    if reports_on is None and url:
        reports_on = readers.document_period_by_url.get(url)
    if reports_on is not None:
        later = reports_on != own
    else:
        following = readers.next_quarter_ends.get(own)
        later = printed is not None and following is not None and printed > following
    first_print = r["source"] != "reprint" and not later
    return Figure(
        period=period,
        period_end=r["period_end"],
        value=r["value"],
        original_value=r["value"] if first_print else None,
        currency=currency,
        source="kpi",
        concept=None,
        filing_id=None,
        original_filing_id=None,
        source_url=url,
        source_quote=r["source_quote"] or "",
        printed_on=printed,
    )


def _read(
    row: Source,
    readers: Readers,
    spec: Input,
    resolved: Mapping[str, Mapping[Period, Figure]],
) -> dict[Period, Figure]:
    """The figures one config row reads, within its years."""
    if row.source == STATEMENT:
        found = _statement_figures(
            readers.lines.filter(
                pl.col("line").is_null()
                & (pl.col("statement") == row.statement)
                & (pl.col("concept") == row.concept)
            ),
            readers,
            spec,
        )
    elif row.source == LINE:
        found = _statement_figures(
            readers.lines.filter(pl.col("line") == row.concept), readers, spec
        )
    elif row.source == KPI:
        found = _kpi_figures(row.concept or "", readers, spec)
    elif row.source == MEMBERS:
        found = _kpi_member_figures(row.concept or "", readers, spec)
    elif row.source == TAGGED:
        found = {
            p: f
            for p, f in _kpi_figures(row.concept or "", readers, spec).items()
            if _beside_statement(f, row.statement or "", readers)
        }
    elif row.source in READS_INPUT:
        found = {
            p: f for p, f in resolved.get(row.concept or "", {}).items() if p[0] != TTM
        }
    else:
        found = {}
    return {p: f for p, f in found.items() if row.reads(p[1])}


def _sum(parts: Sequence[tuple[Source, Figure]], basis: str) -> Optional[Decimal]:
    """Σ weight × figure on one basis; None where no part has a figure on
    it, a required part has none, or a part has a figure on the other basis
    only: a part printed and not first printed (a reprint) is not known as
    first printed, so it does not count as zero there."""
    other = "value" if basis == "original_value" else "original_value"
    total = Decimal(0)
    seen = False
    for row, figure in parts:
        amount = getattr(figure, basis)
        if amount is None:
            if row.required or getattr(figure, other) is not None:
                return None
            continue
        seen = True
        total += row.weight * Decimal(str(amount))
    return total if seen else None


def _term(row: Source, figure: Figure, first: bool) -> str:
    quote = figure.source_quote
    if quote.startswith("= "):
        quote = f"({quote})"
    where = f" ({figure.source_url})" if figure.source_url else ""
    weight = row.weight
    sign = "-" if weight < 0 else "+"
    scale = "" if abs(weight) == 1 else f"{abs(weight).normalize()} × "
    lead = ("-" if weight < 0 else "") if first else f"{sign} "
    return f"{lead}{scale}{quote}{where}"


def _quotient(parts: Sequence[tuple[Source, Figure]], basis: str) -> Optional[Decimal]:
    """The sum of the parts that divide nothing over the one that divides,
    on one basis: None where either has no figure there, or the divisor is
    within :data:`DIVISOR_FLOOR` of zero."""
    summed = _sum([(r, f) for r, f in parts if r.source != DIVIDE], basis)
    divisors = [getattr(f, basis) for r, f in parts if r.source == DIVIDE]
    if summed is None or len(divisors) != 1 or divisors[0] is None:
        return None
    divisor = Decimal(str(divisors[0]))
    if abs(divisor) < DIVISOR_FLOOR:
        return None
    return summed / divisor


def _divided(
    period: Period,
    parts: Sequence[tuple[Source, Figure]],
    alternative: int,
) -> Figure:
    """An alternative that divides: the sum of its rows over its ``divide``
    row, on each basis. It stands in for a figure the company does not
    print, so it is ``approximate``: Alphabet tags its weighted share counts
    only by class outside 2013-2015, and its classes earn the same per
    share, so its diluted count is its net income over its diluted EPS."""
    value = _quotient(parts, "value")
    original = _quotient(parts, "original_value")
    numerator = [(r, f) for r, f in parts if r.source != DIVIDE]
    divisor = next(f for r, f in parts if r.source == DIVIDE)
    terms = " ".join(_term(row, f, n == 0) for n, (row, f) in enumerate(numerator))
    under = divisor.source_quote
    if under.startswith("= "):
        under = f"({under})"
    where = f" ({divisor.source_url})" if divisor.source_url else ""
    quote = f"= ({terms}) / {under}{where}"
    printed = [f.printed_on for _, f in parts if f.printed_on is not None]
    ends = sorted({f.period_end for _, f in parts if f.period_end is not None})
    filings = {f.filing_id for _, f in parts}
    originals = {f.original_filing_id for _, f in parts}
    return Figure(
        period=period,
        period_end=ends[-1] if ends else None,
        value=value,
        original_value=original,
        currency=None,
        source="calculated",
        concept=None,
        filing_id=filings.pop() if len(filings) == 1 else None,
        original_filing_id=originals.pop() if len(originals) == 1 else None,
        source_url=None,
        source_quote=quote,
        printed_on=max(printed) if printed else None,
        # The quotient stands on the divisor's share count, so a split
        # after the divisor's print moves it, whenever the numerator was
        # printed (:func:`on_todays_count`).
        shown_on=divisor.value_printed_on,
        alternative=alternative,
        original_source="calculated" if original is not None else None,
        original_alternative=alternative if original is not None else None,
        approximate=True,
    )


def _combined(
    period: Period,
    parts: Sequence[tuple[Source, Figure]],
    alternative: int,
    notes: Sequence[str],
) -> Figure:
    """An alternative's figure for one period from the figures of its rows."""
    if any(row.source == DIVIDE for row, _ in parts):
        return _divided(period, parts, alternative)
    value = _sum(parts, "value")
    original = _sum(parts, "original_value")
    first = alternative if original is not None else None
    counted = [(row, f) for row, f in parts if row.weight != 0]
    if len(counted) == 1 and counted[0][0].weight == 1:
        # One row read as it is: the figure is that print.
        read = counted[0][1]
        return replace(
            read,
            value=value,
            original_value=original,
            alternative=alternative,
            original_source=(
                (read.original_source or read.source) if original is not None else None
            ),
            original_alternative=first,
        )
    currencies = {f.currency for _, f in parts if f.currency}
    ends = sorted({f.period_end for _, f in parts if f.period_end is not None})
    if counted:
        quote = "= " + " ".join(
            _term(row, f, n == 0) for n, (row, f) in enumerate(counted)
        )
    else:
        quote = "0: " + (
            "; ".join(notes) or "no such line where the condition's line is printed"
        )
    filings = {f.filing_id for _, f in counted}
    originals = {f.original_filing_id for _, f in counted}
    urls = {f.source_url for _, f in counted}
    printed = [f.printed_on for _, f in parts if f.printed_on is not None]
    shown_days = [
        f.value_printed_on for _, f in parts if f.value_printed_on is not None
    ]
    return Figure(
        period=period,
        period_end=ends[-1] if ends else None,
        value=value,
        original_value=original,
        currency=next(iter(currencies)) if len(currencies) == 1 else None,
        source="calculated",
        concept=None,
        filing_id=filings.pop() if len(filings) == 1 else None,
        original_filing_id=originals.pop() if len(originals) == 1 else None,
        source_url=urls.pop() if len(urls) == 1 else None,
        source_quote=quote,
        printed_on=max(printed) if printed else None,
        shown_on=max(shown_days) if shown_days else None,
        alternative=alternative,
        original_source="calculated" if original is not None else None,
        original_alternative=first,
    )


def _on_both_bases(shown: Optional[Figure], first: Optional[Figure]) -> Figure:
    """A period's figure from the alternative that gives its value and the
    one that gives its first print, where the two differ: the statements
    know Apple's first quarter of fiscal 2009 only as its fiscal 2010 10-Q
    reprinted it (11,880 million, restated), and its first print is the
    10,167 million its release printed, a KPI. The row names the value's
    source, concept and filing, and the first print's source, document and
    date; its quote both. A first print in another currency than the value
    is not taken."""
    if shown is None:
        # No alternative gives a value, so the first print's has none.
        assert first is not None
        return first
    if first is None or first is shown:
        return shown
    if first.currency and shown.currency and first.currency != shown.currency:
        return shown
    return replace(
        shown,
        period_end=shown.period_end or first.period_end,
        original_value=first.original_value,
        original_filing_id=first.original_filing_id,
        original_source=first.original_source,
        original_alternative=first.original_alternative,
        source_url=first.source_url,
        source_quote=(
            f"{first.source_quote}; as the statements show it: {shown.source_quote}"
        ),
        printed_on=first.printed_on,
        shown_on=shown.value_printed_on,
    )


def _agrees(amount: Decimal, reference: Decimal) -> bool:
    return reference > 0 and abs(amount - reference) <= AGREEMENT * reference


def _following_year_ends(
    period: Period,
    basis: str,
    alternative: int,
    taken: Mapping[Period, Figure],
    last_year: Optional[int],
) -> bool:
    """A quarter with no reference of its own takes an alternative that
    must agree where the year ends on both sides of it took it on that
    basis (a fourth quarter's year end is its own), and after the last
    year end the input has where that one did."""
    _, year, quarter = period

    def took(year_end: int) -> bool:
        figure = taken.get((YEARLY, year_end, YEAR))
        if figure is None:
            return False
        chosen = figure.alternative if basis == "value" else figure.original_alternative
        return chosen == alternative

    if last_year is not None and year > last_year:
        return took(year - 1)
    return took(year) and (quarter == 4 or took(year - 1))


def _within_agreement(
    figure: Figure,
    reference: Mapping[Period, Figure],
    alternative: int,
    shown: Mapping[Period, Figure],
    first: Mapping[Period, Figure],
    last_year: Optional[int],
) -> Figure:
    """The figure with each basis on which it does not agree with the
    reference left out (:data:`AGREEMENT`)."""
    ref = reference.get(figure.period)
    for basis, taken in (("value", shown), ("original_value", first)):
        amount = getattr(figure, basis)
        if amount is None:
            continue
        ref_amount = getattr(ref, basis) if ref is not None else None
        if ref_amount is not None:
            ok = _agrees(Decimal(str(amount)), Decimal(str(ref_amount)))
        elif figure.period[0] == QUARTERLY:
            ok = _following_year_ends(
                figure.period, basis, alternative, taken, last_year
            )
        else:
            ok = False
        if not ok and basis == "value":
            figure = replace(figure, value=None)
        elif not ok:
            figure = replace(figure, original_value=None)
    if figure.original_value is None:
        figure = replace(figure, original_source=None, original_alternative=None)
    return figure


def _parts(alternatives: Mapping[int, Sequence[Source]]) -> list[tuple[str, Decimal]]:
    """The inputs a sum of inputs takes where they have a figure, not
    requiring them, with their weights: total debt's three blocks, and the
    discount debt principal is net of."""
    return [
        (row.concept or "", row.weight)
        for members in alternatives.values()
        if all(row.source == INPUT for row in members)
        for row in members
        if not row.required and row.weight != 0
    ]


def _short_of_a_part(
    period: Period,
    basis: str,
    taken: Mapping[Period, Figure],
    other: Mapping[Period, Figure],
    parts: Sequence[tuple[str, Decimal]],
    resolved: Mapping[str, Mapping[Period, Figure]],
) -> bool:
    """A quarter, Q4 aside, that lacks a part of the sum that the year ends
    around it, before and after (the one there is, before the first or after
    the last), each give at :data:`MATERIAL_PART` of their sum or more, and
    whose sum falls short of each of theirs by more than half that part. The
    part is then folded into another line in the 10-Qs, or tagged in the
    10-K's notes alone (Costco's and Amazon's finance leases, Amazon's
    long-term debt in "Long-term liabilities" in 2011 and 2012), and the
    quarter's sum, or the zero a condition gives it, is the rest only. A
    sum that keeps its size took the part into another block: AMD's FY2025
    10-K tags the current portion of its debt as short-term borrowings, and
    its 2026 10-Qs as long-term debt.

    A year end the basis has no figure for (a year known only as the next
    10-K's comparative has no first print) is read on the other basis
    (``other``): it still says whether the part was there, and a quarter
    judged on the year after alone takes a block issued during the year
    for one it lacks (Apple's commercial paper, first issued in the third
    quarter of fiscal 2014)."""
    kind, year, quarter = period
    if kind != QUARTERLY or quarter == 4:
        return False
    on_other = "original_value" if basis == "value" else "value"
    ends: list[tuple[Period, Figure, str]] = []
    for y in (year - 1, year):
        end: Period = (YEARLY, y, YEAR)
        if end in taken:
            ends.append((end, taken[end], basis))
        elif end in other:
            ends.append((end, other[end], on_other))
    if not ends:
        return False
    for key, weight in parts:
        found = resolved.get(key, {})
        own = found.get(period)
        if own is not None and getattr(own, basis) is not None:
            continue
        rest = Decimal(str(getattr(taken[period], basis)))
        if all(
            _missed(found.get(end), weight, total, rest, end_basis)
            for end, total, end_basis in ends
        ):
            return True
    return False


def _missed(
    part: Optional[Figure],
    weight: Decimal,
    total: Figure,
    rest: Decimal,
    basis: str,
) -> bool:
    """A part material to the year end's sum that a quarter's sum, ``rest``,
    lacks: nearer the year end's sum less the part, as weighted in the sum,
    than the whole."""
    amount = getattr(part, basis) if part is not None else None
    whole = getattr(total, basis)
    if amount is None or whole is None or Decimal(str(whole)) == 0:
        return False
    amount, whole = weight * Decimal(str(amount)), Decimal(str(whole))
    return bool(
        abs(amount) >= MATERIAL_PART * abs(whole)
        and abs(rest - (whole - amount)) < abs(rest - whole)
    )


def resolve_input(
    spec: Input,
    rows: Sequence[Source],
    readers: Readers,
    resolved: Mapping[str, Mapping[Period, Figure]],
) -> dict[Period, Figure]:
    """One input's figures for every period some alternative applies to,
    each basis from the first alternative that applies to it on that basis
    (:func:`_on_both_bases`). An alternative that must agree with another
    input is decided at the year ends first, so its quarters can follow
    them (:func:`_following_year_ends`). A quarter short of a material part
    of a sum of inputs has no figure (:func:`_short_of_a_part`)."""
    alternatives: dict[int, list[Source]] = {}
    for row in rows:
        if row.source != NONE:
            alternatives.setdefault(row.alternative, []).append(row)
    reads = {
        alternative: [(row, _read(row, readers, spec, resolved)) for row in members]
        for alternative, members in alternatives.items()
    }
    years = [
        p[1]
        for read in reads.values()
        for _, found in read
        for p in found
        if p[0] == YEARLY
    ]
    last_year = max(years) if years else None
    shown: dict[Period, Figure] = {}
    first: dict[Period, Figure] = {}
    for alternative in sorted(alternatives):
        members = alternatives[alternative]
        read = reads[alternative]
        notes = list(dict.fromkeys(r.note for r in members if r.note))
        agrees = next((r.agrees_with for r in members if r.agrees_with), None)
        reference = resolved.get(agrees, {}) if agrees else None
        periods = sorted(
            {p for _, found in read for p in found} - (set(shown) & set(first)),
            key=lambda p: (p[0] != YEARLY, p[1], p[2]),
        )
        for period in periods:
            # A divide row is required whatever its column says: without it
            # the alternative's other rows would stand as the quotient.
            if any(
                (row.required or row.source == DIVIDE) and period not in found
                for row, found in read
            ):
                continue
            parts = [(row, found[period]) for row, found in read if period in found]
            if len({f.currency for _, f in parts if f.currency}) > 1:
                continue
            if all(row.weight == 0 for row, _ in parts) and (
                period in shown or period in first
            ):
                # A condition says the company prints no such line; an
                # earlier alternative read one on the other basis.
                continue
            figure = _combined(period, parts, alternative, notes)
            if reference is not None:
                figure = _within_agreement(
                    figure, reference, alternative, shown, first, last_year
                )
            if spec.key in SCALE_CHECKS:
                figure = _on_its_scale(figure, resolved.get(SCALE_CHECKS[spec.key], {}))
            if figure.value is not None and period not in shown:
                shown[period] = figure
            if figure.original_value is not None and period not in first:
                first[period] = figure
    # Only a balance is a level a quarter shares with its year ends: a
    # flow's quarter is a fraction of its year, and a part it leaves out
    # was none that quarter.
    sum_parts = _parts(alternatives) if spec.kind == "balance" else []
    short = {
        basis: [
            p
            for p in taken
            if _short_of_a_part(p, basis, taken, other, sum_parts, resolved)
        ]
        for basis, taken, other in (
            ("value", shown, first),
            ("original_value", first, shown),
        )
    }
    # One figure carries both bases, so a quarter short on one basis alone
    # loses that basis on the figure the other basis keeps too, or the
    # basis left out comes back with it (:func:`_on_both_bases`).
    for period in short["value"]:
        del shown[period]
        if period in first:
            first[period] = replace(first[period], value=None)
    for period in short["original_value"]:
        del first[period]
        if period in shown:
            shown[period] = replace(
                shown[period],
                original_value=None,
                original_source=None,
                original_alternative=None,
            )
    figures = {
        period: _on_both_bases(shown.get(period), first.get(period))
        for period in sorted(set(shown) | set(first))
    }
    if spec.magnitude:
        figures = {
            period: replace(
                f,
                value=abs(f.value) if f.value is not None else None,
                original_value=(
                    abs(f.original_value) if f.original_value is not None else None
                ),
            )
            for period, f in figures.items()
        }
    return figures


def _next_quarter(year: int, quarter: int) -> tuple[int, int]:
    return (year + 1, 1) if quarter == 4 else (year, quarter + 1)


def trailing_twelve_months(
    spec: Input, figures: Mapping[Period, Figure]
) -> dict[Period, Figure]:
    """Each quarter that closes four consecutive fiscal quarters, all in
    one currency, as their sum on each basis, and for an average (a
    weighted share count) their mean: on a basis where one of the four has
    no figure, none."""
    quarters = sorted(p for p in figures if p[0] == QUARTERLY)
    out: dict[Period, Figure] = {}
    for n in range(3, len(quarters)):
        four = quarters[n - 3 : n + 1]
        if any(
            _next_quarter(a[1], a[2]) != (b[1], b[2]) for a, b in zip(four, four[1:])
        ):
            continue
        parts = [figures[p] for p in four]
        currencies = {f.currency for f in parts}
        if len(currencies) > 1:
            continue
        sums = {}
        for basis in ("value", "original_value"):
            amounts = [getattr(f, basis) for f in parts]
            sums[basis] = (
                sum((Decimal(str(a)) for a in amounts), Decimal(0))
                / (4 if spec.kind == "average" else 1)
                if all(a is not None for a in amounts)
                else None
            )
        if sums["value"] is None and sums["original_value"] is None:
            continue
        last = parts[-1]
        shown_basis = "value" if sums["value"] is not None else "original_value"
        quote = "= " + " + ".join(
            f"{_period_text(p[1], p[2])} = "
            f"{_amount(Decimal(str(getattr(f, shown_basis))), spec.unit)}"
            + (f" ({f.source_url})" if f.source_url else "")
            for p, f in zip(four, parts)
        )
        if spec.kind == "average":
            quote = f"= ({quote[2:]}) / 4"
        printed = [f.printed_on for f in parts if f.printed_on is not None]
        shown_days = [
            f.value_printed_on for f in parts if f.value_printed_on is not None
        ]
        filings = {f.filing_id for f in parts}
        originals = {f.original_filing_id for f in parts}
        period: Period = (TTM, last.period[1], last.period[2])
        out[period] = Figure(
            period=period,
            period_end=last.period_end,
            value=sums["value"],
            original_value=sums["original_value"],
            currency=last.currency,
            source="calculated",
            concept=None,
            filing_id=filings.pop() if len(filings) == 1 else None,
            original_filing_id=originals.pop() if len(originals) == 1 else None,
            source_url=None,
            source_quote=quote,
            printed_on=max(printed) if printed else None,
            shown_on=max(shown_days) if shown_days else None,
            alternative=None,
            original_source=(
                "calculated" if sums["original_value"] is not None else None
            ),
            approximate=any(f.approximate for f in parts),
        )
    return out


@dataclass(frozen=True)
class Split:
    """A stock split the splits pipeline applies: ``new_shares`` for
    ``old_shares`` from ``effective``."""

    effective: date
    new_shares: int
    old_shares: int

    def __str__(self) -> str:
        return f"{self.new_shares}-for-{self.old_shares} split of {self.effective}"


def splits_of(stock_splits: pl.DataFrame) -> list[Split]:
    """The applied splits of the published ``stock_splits``, by date."""
    if stock_splits.is_empty():
        return []
    rows = stock_splits.filter(
        pl.col("is_applied").fill_null(False)
        & pl.col("effective_date").is_not_null()
        & (pl.col("new_shares") > 0)
        & (pl.col("old_shares") > 0)
    ).sort("effective_date")
    return [
        Split(r["effective_date"], r["new_shares"], r["old_shares"])
        for r in rows.iter_rows(named=True)
    ]


def count_factor(
    day: Optional[date], period_end: Optional[date], splits: Sequence[Split]
) -> Optional[tuple[Decimal, list[Split]]]:
    """How many of today's shares one share counted on ``day`` is: the
    product of new over old of every split effective after it, with those
    splits. A filing made after a split's effective date restates its
    figures for it (SAB Topic 4C), so a figure's own print date decides.
    Where the day is not known, a figure is on today's count only if no
    split came after its period's end; else None."""
    if day is None:
        if period_end is not None and not any(s.effective > period_end for s in splits):
            return Decimal(1), []
        return None
    after = [s for s in splits if s.effective > day]
    factor = Decimal(1)
    for s in after:
        factor *= Decimal(s.new_shares) / Decimal(s.old_shares)
    return factor, after


def on_shares(
    figures: Mapping[Period, Figure], resolved: Mapping[str, Mapping[Period, Figure]]
) -> dict[Period, Figure]:
    """A weighted share count on shares where the filer tagged it in
    thousands: the period's net income over its diluted EPS gives a
    thousand times it, each basis on its own (the statements' own rule,
    ``on_shares`` in refresh/stages/quarterly/eps.py). NVIDIA's filings from
    its fiscal 2010 10-K to its second-quarter fiscal 2012 10-Q tag 549,574
    diluted shares for 549,574,000. A thousandth is put the other way. An
    EPS under five cents says too little to tell."""
    income = resolved.get("net_income", {})
    eps = resolved.get("eps_diluted", {})
    out: dict[Period, Figure] = {}
    for period, f in figures.items():
        moved: dict[str, Optional[Decimal]] = {}
        notes: list[str] = []
        for basis in ("value", "original_value"):
            count = getattr(f, basis)
            n = getattr(income.get(period), basis, None)
            e = getattr(eps.get(period), basis, None)
            moved[basis] = count
            if count is None or n is None or e is None or count == 0:
                continue
            e = Decimal(str(e))
            if abs(e) < Decimal("0.05"):
                continue
            ratio = Decimal(str(n)) / e / Decimal(str(count))
            if 300 < ratio < 3000:
                moved[basis] = Decimal(str(count)) * 1000
                notes.append("tagged in thousands, on shares")
            elif Decimal(1) / 3000 < ratio < Decimal(1) / 300:
                moved[basis] = Decimal(str(count)) / 1000
                notes.append("tagged a thousand times over, on shares")
        if not notes:
            out[period] = f
            continue
        out[period] = replace(
            f,
            value=moved["value"],
            original_value=moved["original_value"],
            source_quote=(
                f"{f.source_quote}; {notes[0]} (net income over diluted EPS)"
            ),
        )
    return out


def _on_its_scale(figure: Figure, reference: Mapping[Period, Figure]) -> Figure:
    """The figure with each basis left out that is :data:`SCALE_BOUND`
    times its period's reference or more, or that fraction or less: a count
    at another scale. A period with no reference keeps its figure."""
    ref = reference.get(figure.period)
    if ref is None:
        return figure
    for basis in ("value", "original_value"):
        amount = getattr(figure, basis)
        ref_amount = getattr(ref, basis)
        if amount is None or ref_amount is None or ref_amount <= 0:
            continue
        ratio = Decimal(str(amount)) / Decimal(str(ref_amount))
        if 1 / SCALE_BOUND < ratio < SCALE_BOUND:
            continue
        if basis == "value":
            figure = replace(figure, value=None)
        else:
            figure = replace(figure, original_value=None)
    if figure.original_value is None:
        figure = replace(figure, original_source=None, original_alternative=None)
    return figure


def fourth_quarter_counts(figures: Mapping[Period, Figure]) -> dict[Period, Figure]:
    """A weighted share count's fourth quarter backed out of its year: the
    statements give the 10-K's count for the year as the fourth quarter's,
    since a 10-K tags no count of the quarter alone, and a year's weighted
    count is the day-weighted average of its quarters', so Q4's is the
    year's times its days less Q1-Q3's times theirs, over Q4's days (the
    statements' own back-out for Q4 EPS, ``q4_from_shares``). Uber's 2019,
    its year of listing: 1,248 million for the year, 1,728 million for the
    fourth quarter. Each basis is backed out on its own, where the fourth
    quarter equals the year and Q1-Q3 are known; with no year end before it,
    the quarters count as equal. Where Q1-Q3 are there but a basis lacks
    one of them (a first filing's earlier quarters, reprints with no first
    print), the fourth quarter's figure there is the year's count, no
    quarter's, and it has none on that basis: Palantir's 979 million of 2020
    as first printed, SoFi's 527 million of 2021. A year with a quarter
    missing on both (the year before the first 10-K, from its comparatives)
    keeps the year's count as its fourth quarter's. A result more than a quarter off the third
    quarter's count is no quarter's (a quarter on another basis than the
    year), and the fourth quarter then has none on that basis, unless it
    is within a quarter of the next year's first quarter, on the same side
    of the third: a listing at the third quarter's end moves the count
    from the fourth on (Palantir's, on September 30, 2020: 905 million in
    the third quarter, 1,768 backed out of the year for the fourth, as its
    release printed 1,764, and 1,821 in the first of 2021)."""
    out = dict(figures)
    for (granularity, year, quarter), q4 in figures.items():
        if granularity != QUARTERLY or quarter != 4:
            continue
        annual = figures.get((YEARLY, year, YEAR))
        if annual is None:
            continue
        quarters = [figures.get((QUARTERLY, year, q)) for q in (1, 2, 3)]
        if any(f is None for f in quarters):
            continue
        following = figures.get((QUARTERLY, year + 1, 1))
        days = _quarter_days(figures.get((YEARLY, year - 1, YEAR)), quarters, q4)
        moved: dict[str, Optional[Decimal]] = {}
        backed_out = False
        for basis in ("value", "original_value"):
            own = getattr(q4, basis)
            whole = getattr(annual, basis)
            parts = [getattr(f, basis) for f in quarters if f is not None]
            moved[basis] = own
            if own is None or whole is None or own != whole:
                continue
            if None in parts:
                moved[basis] = None
                continue
            backed = (
                Decimal(str(whole)) * sum(days, Decimal(0))
                - sum((Decimal(str(v)) * d for v, d in zip(parts, days)), Decimal(0))
            ) / days[3]
            after = getattr(following, basis) if following is not None else None
            if _a_quarters_count(backed, Decimal(str(parts[2])), after):
                moved[basis] = backed.quantize(Decimal(1))
                backed_out = True
            else:
                moved[basis] = None
        if moved["value"] == q4.value and moved["original_value"] == q4.original_value:
            continue
        if moved["value"] is None and moved["original_value"] is None:
            del out[(granularity, year, quarter)]
            continue
        figure = replace(
            q4, value=moved["value"], original_value=moved["original_value"]
        )
        if moved["original_value"] is None:
            figure = replace(figure, original_source=None, original_alternative=None)
        if backed_out:
            total = sum(days, Decimal(0))
            figure = replace(
                figure,
                source_quote=(
                    f"{q4.source_quote}; the year's count, backed out to the fourth "
                    f"quarter's over {days[3]} of {total} days"
                    if days[3] != 1
                    else f"{q4.source_quote}; the year's count, backed out to the "
                    "fourth quarter's"
                ),
            )
        out[(granularity, year, quarter)] = figure
    return out


def _quarter_days(
    before: Optional[Figure], quarters: Sequence[Optional[Figure]], q4: Figure
) -> list[Decimal]:
    """The days of each quarter of the year, from the year end before it to
    the fourth quarter's end; all 1 where an end is not dated."""
    ends = [
        before.period_end if before else None,
        *(f.period_end if f is not None else None for f in quarters),
        q4.period_end,
    ]
    known = [e for e in ends if e is not None]
    if len(known) != len(ends):
        return [Decimal(1)] * 4
    return [Decimal((b - a).days) for a, b in zip(known, known[1:])]


def _a_quarters_count(
    backed: Decimal, third: Decimal, following: Optional[Decimal]
) -> bool:
    """Whether a fourth quarter's count backed out of its year is a
    quarter's (:func:`fourth_quarter_counts`): within a quarter of the third
    quarter's count, or of the next year's first quarter's on the same side
    of the third (a listing at the third quarter's end)."""
    if third <= 0:
        return False
    if abs(backed - third) <= third / 4:
        return True
    if following is None:
        return False
    after = Decimal(str(following))
    return (
        after > 0
        and abs(backed - after) <= after / 4
        and (backed - third) * (after - third) > 0
    )


def on_todays_count(
    spec: Input, figures: Mapping[Period, Figure], splits: Sequence[Split]
) -> dict[Period, Figure]:
    """Each per-share figure and share count on today's share count
    (docs/ratios.md, section 5, rule 1): a per-share figure divided by,
    and a count of shares multiplied by, every split effective after the
    day it was printed, each basis by its own print's day. Apple's fiscal
    2013 diluted EPS of 39.75, printed before its 7-for-1 and 4-for-1
    splits, is 1.42. A basis whose print day is not known, with a split
    after its period, has no figure."""
    if not splits:
        return dict(figures)
    out: dict[Period, Figure] = {}
    for period, f in figures.items():
        moved: dict[str, Optional[Decimal]] = {}
        applied: list[Split] = []
        for basis, day in (
            ("value", f.value_printed_on),
            ("original_value", f.printed_on),
        ):
            amount = getattr(f, basis)
            if amount is None:
                moved[basis] = None
                continue
            found = count_factor(day, f.period_end, splits)
            if found is None:
                moved[basis] = None
                continue
            factor, after = found
            moved[basis] = (
                Decimal(str(amount)) / factor
                if spec.unit == "per_share"
                else Decimal(str(amount)) * factor
            )
            applied.extend(s for s in after if s not in applied)
        if moved["value"] is None and moved["original_value"] is None:
            continue
        if not applied:
            out[period] = replace(
                f, value=moved["value"], original_value=moved["original_value"]
            )
            continue
        how = "divided" if spec.unit == "per_share" else "multiplied"
        note = f"; on today's share count, {how} by " + " and ".join(
            f"{s.new_shares}/{s.old_shares} ({s})" for s in applied
        )
        out[period] = replace(
            f,
            value=moved["value"],
            original_value=moved["original_value"],
            source_quote=f.source_quote + note,
        )
    return out


def _approximate(
    spec: Input, rows: Sequence[Source], figures: Mapping[Period, Figure]
) -> dict[Period, Figure]:
    """A figure of an alternative that stands in for one the company does
    not state is ``approximate``, on either basis: an alternative a row
    marks so (``approximate`` in ``ratio-input-sources.csv``: Walmart's
    intangible assets, of which it tags the indefinite-lived alone), and a
    balance read from an average (shares outstanding from the weighted
    average count, where a filing tags no count at a date)."""
    standing_in = {row.alternative for row in rows if row.approximate}
    if spec.kind == "balance":
        standing_in |= {
            row.alternative
            for row in rows
            if row.source == INPUT
            and row.concept in INPUTS
            and INPUTS[row.concept].kind == "average"
        }
    if not standing_in:
        return dict(figures)
    return {
        p: (
            replace(f, approximate=True)
            if f.alternative in standing_in or f.original_alternative in standing_in
            else f
        )
        for p, f in figures.items()
    }


def resolve(
    sources: Mapping[str, Sequence[Source]],
    readers: Readers,
    splits: Sequence[Split] = (),
) -> dict[str, dict[Period, Figure]]:
    """Every input the company's rows resolve, per-share figures and share
    counts on today's share count, with its trailing twelve months where
    it has them."""
    resolved: dict[str, dict[Period, Figure]] = {}
    for key in in_order(sources):
        spec = INPUTS[key]
        figures = resolve_input(spec, sources[key], readers, resolved)
        if key in WEIGHTED_COUNTS:
            figures = on_shares(figures, resolved)
        masked = [row for row in sources[key] if row.masks_years]
        if masked:
            figures = {
                p: f
                for p, f in figures.items()
                if not any(row.reads(p[1]) for row in masked)
            }
        resolved[key] = _approximate(spec, sources[key], figures)
    # An input row reads another input as its rows give it, so each input
    # is put on today's share count once, after every input is resolved,
    # and its trailing twelve months are summed after that, so a year that
    # straddles a split adds like to like.
    for key, figures in resolved.items():
        spec = INPUTS[key]
        if spec.unit in ("per_share", "shares"):
            figures = on_todays_count(spec, figures, splits)
        if key in WEIGHTED_COUNTS:
            figures = fourth_quarter_counts(figures)
        if spec.has_ttm:
            figures.update(trailing_twelve_months(spec, figures))
        resolved[key] = figures
    return resolved


def release_days(documents: pl.DataFrame) -> dict[date, str]:
    """The URL of the company's first EDGAR 8-K or 6-K document of each
    day, a release or letter before its exhibits: what its earnings
    releases are dated by (the prices' rule, ``release_documents``)."""
    rows = documents.filter(
        (pl.col("source") == "edgar")
        & (
            pl.col("form_type").str.starts_with("8-K")
            | pl.col("form_type").str.starts_with("6-K")
        )
    ).with_columns(
        (~pl.col("document_type").is_in(["release", "letter"])).alias("_exhibit")
    )
    found: dict[date, str] = {}
    for r in rows.sort("published_date", "_exhibit", "id").iter_rows(named=True):
        found.setdefault(r["published_date"], r["url"])
    return found


def release_prints(
    cells: pl.DataFrame, documents: pl.DataFrame
) -> dict[date, frozenset[QuarterPrint]]:
    """The columns of a quarter the company's EDGAR 8-K and 6-K documents
    print, by day (``prints_sql``'s rows, read from the frames): what tells
    a quarter's results release from the other releases filed after its
    end (:mod:`filings.core.releases`)."""
    own = documents.filter(
        (pl.col("source") == "edgar")
        & (
            pl.col("form_type").str.starts_with("8-K")
            | pl.col("form_type").str.starts_with("6-K")
        )
    ).select(pl.col("id").alias("document_id"), "published_date")
    if own.is_empty() or cells.is_empty():
        return {}
    rows = (
        cells.filter(
            (pl.col("column_kind") != "forecast")
            & (
                pl.col("period_months").is_in([3, 4])
                | pl.col("fiscal_label").str.contains(QUARTER_LABEL)
            )
        )
        .join(own, on="document_id")
        .select(
            "published_date",
            "period_end",
            "period_months",
            "fiscal_label",
            (
                pl.col("unit").is_in(list(AMOUNT_UNITS))
                & pl.col("row_label").str.contains(f"(?i){RESULTS_ROWS}")
            ).alias("results"),
        )
        .unique()
    )
    return by_day(list(rows.iter_rows()))


def own_filing_days(filings: pl.DataFrame) -> dict[tuple[int, int], date]:
    """The day each fiscal quarter's own periodic report was first filed:
    its 10-Q, or the year's 10-K or 20-F for the fourth quarter."""
    rows = filings.filter(
        (pl.col("id") > 0)
        & pl.col("fiscal_year").is_not_null()
        & pl.col("fiscal_quarter").is_not_null()
        & pl.col("form_type").str.contains(r"^(10-Q|10-K|20-F|40-F)")
    )
    found: dict[tuple[int, int], date] = {}
    for r in rows.sort("filing_date", "id").iter_rows(named=True):
        found.setdefault((r["fiscal_year"], r["fiscal_quarter"]), r["filing_date"])
    return found


def published_on(
    period: Period,
    figure: Figure,
    releases: Mapping[tuple[int, int], date],
    filed: Mapping[tuple[int, int], date],
) -> Optional[date]:
    """The day the period's results were published: its quarter's earnings
    release, else its own report's filing, else the day its figure was
    printed. A year is its fourth quarter's, a trailing twelve months its
    last quarter's.

    A release is dated by the calendar's end of the quarter, which before
    the first filing is an estimate: in a 53-week year it can fall a week
    before the figure's own period end (Costco's fiscal 2006, which ended
    September 3, and a document of August 30). A day on or before the
    figure's period end reports none of it, and is passed over, the
    figure's own print day too: an IR document that no release or filing
    dates keeps its feed's date, the quarter's end (Moody's 2000 and
    2001), and such a period has no publication day.
    """
    _, year, quarter = period
    key = (year, 4 if quarter == YEAR else quarter)
    end = figure.period_end
    for day in (releases.get(key), filed.get(key), figure.printed_on):
        if day is not None and (end is None or day > end):
            return day
    return None


def frame(
    company_id: int,
    resolved: Mapping[str, Mapping[Period, Figure]],
    releases: Mapping[tuple[int, int], date],
    filed: Mapping[tuple[int, int], date],
    schema: pl.Schema,
) -> pl.DataFrame:
    """``ratio_inputs`` rows, sorted by input and period."""
    order = {QUARTERLY: 0, TTM: 1, YEARLY: 2}
    rows: list[dict] = []
    for key in sorted(resolved):
        for period in sorted(resolved[key], key=lambda p: (order[p[0]], p[1], p[2])):
            f = resolved[key][period]
            rows.append(
                {
                    "company_id": company_id,
                    "input": key,
                    "granularity": period[0],
                    "fiscal_year": period[1],
                    "fiscal_quarter": period[2],
                    "period_end": f.period_end,
                    "value": f.value,
                    "original_value": f.original_value,
                    "currency": f.currency,
                    "source": f.source,
                    "alternative": f.alternative,
                    "original_source": f.original_source,
                    "original_alternative": f.original_alternative,
                    "concept": f.concept,
                    "filing_id": f.filing_id,
                    "original_filing_id": f.original_filing_id,
                    "source_url": f.source_url,
                    "source_quote": f.source_quote,
                    "printed_on": f.printed_on,
                    "published_on": published_on(period, f, releases, filed),
                    "approximate": f.approximate,
                }
            )
    return pl.DataFrame(rows, schema=schema)
