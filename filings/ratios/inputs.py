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
- ``input``: another input, already resolved (gross profit as revenue less
  cost of revenue);
- ``none``: nothing, and the input does not apply to the company (Visa
  prints no cost of revenue): its ratios are absent, by nature.

A company's rows for an input replace the global rows for it. A row's
``from_year`` and ``to_year`` bound the fiscal years it is read in.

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

from .catalog import INPUTS, Input

QUARTERLY = "quarterly"
TTM = "ttm"
YEARLY = "yearly"
#: ``fiscal_quarter`` of a fiscal year's row.
YEAR = 0

#: Where a row is read from.
LINE, STATEMENT, KPI, INPUT, NONE = "line", "statement", "kpi", "input", "none"
SOURCES = (LINE, STATEMENT, KPI, INPUT, NONE)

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

    def reads(self, fiscal_year: int) -> bool:
        return (self.from_year is None or fiscal_year >= self.from_year) and (
            self.to_year is None or fiscal_year <= self.to_year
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

    @property
    def shown(self) -> Optional[Decimal]:
        """The value the quote describes: the one shown, else the first print."""
        return self.value if self.value is not None else self.original_value


def sources_of(config: pl.DataFrame, company_id: int) -> dict[str, list[Source]]:
    """The rows each input of the company is read by: its own rows for an
    input where it has any, else the global ones (company 0). An input
    with a ``none`` row is left out, and so is one no row names."""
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
        )
        for r in config.filter(pl.col("company_id").is_in([0, company_id]))
        .sort("id")
        .iter_rows(named=True)
    ]
    by_input: dict[str, list[Source]] = {}
    for owner in (0, company_id):
        own: dict[str, list[Source]] = {}
        for row in rows:
            if row.company_id == owner:
                own.setdefault(row.input, []).append(row)
        by_input.update(own)
    unknown = sorted(set(by_input) - set(INPUTS))
    if unknown:
        raise KeyError(f"ratio_input_sources names inputs no catalog has: {unknown}")
    return {
        key: sorted(found, key=lambda s: (s.alternative, s.id))
        for key, found in by_input.items()
        if not any(s.source == NONE for s in found)
    }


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
        for row in sources.get(key, ()):
            if (
                row.source == INPUT
                and row.concept is not None
                and row.concept in sources
            ):
                visit(row.concept, (*path, key))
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
    currency = readers.currency if spec.unit in ("currency", "per_share") else None
    for frame, granularity in (
        (readers.quarterly_kpis, QUARTERLY),
        (readers.yearly_kpis, YEARLY),
    ):
        rows = frame.filter(
            (pl.col("kpi") == key)
            & (pl.col("axis").fill_null("") == "")
            & (pl.col("member").fill_null("") == "")
            & pl.col("value").is_not_null()
        ).sort("fiscal_year", *(["fiscal_quarter"] if granularity == QUARTERLY else []))
        for r in rows.iter_rows(named=True):
            quarter = r["fiscal_quarter"] if granularity == QUARTERLY else YEAR
            period: Period = (granularity, r["fiscal_year"], quarter)
            if period in out:
                continue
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
                later = (
                    printed is not None
                    and following is not None
                    and printed > following
                )
            first_print = r["source"] != "reprint" and not later
            out[period] = Figure(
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
    return out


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
    elif row.source == INPUT:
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


def _combined(
    period: Period,
    parts: Sequence[tuple[Source, Figure]],
    alternative: int,
    notes: Sequence[str],
) -> Figure:
    """An alternative's figure for one period from the figures of its rows."""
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
    )


def resolve_input(
    spec: Input,
    rows: Sequence[Source],
    readers: Readers,
    resolved: Mapping[str, Mapping[Period, Figure]],
) -> dict[Period, Figure]:
    """One input's figures for every period some alternative applies to,
    each basis from the first alternative that applies to it on that basis
    (:func:`_on_both_bases`)."""
    alternatives: dict[int, list[Source]] = {}
    for row in rows:
        alternatives.setdefault(row.alternative, []).append(row)
    shown: dict[Period, Figure] = {}
    first: dict[Period, Figure] = {}
    for alternative in sorted(alternatives):
        members = alternatives[alternative]
        read = [(row, _read(row, readers, spec, resolved)) for row in members]
        notes = list(dict.fromkeys(r.note for r in members if r.note))
        periods = sorted(
            {p for _, found in read for p in found} - (set(shown) & set(first))
        )
        for period in periods:
            if any(row.required and period not in found for row, found in read):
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
            if figure.value is not None and period not in shown:
                shown[period] = figure
            if figure.original_value is not None and period not in first:
                first[period] = figure
    return {
        period: _on_both_bases(shown.get(period), first.get(period))
        for period in sorted(set(shown) | set(first))
    }


def _next_quarter(year: int, quarter: int) -> tuple[int, int]:
    return (year + 1, 1) if quarter == 4 else (year, quarter + 1)


def trailing_twelve_months(
    spec: Input, figures: Mapping[Period, Figure]
) -> dict[Period, Figure]:
    """Each quarter that closes four consecutive fiscal quarters, all in
    one currency, as their sum on each basis: on a basis where one of the
    four has no figure, none."""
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
        printed = [f.printed_on for f in parts if f.printed_on is not None]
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
            alternative=None,
            original_source=(
                "calculated" if sums["original_value"] is not None else None
            ),
        )
    return out


def resolve(
    sources: Mapping[str, Sequence[Source]], readers: Readers
) -> dict[str, dict[Period, Figure]]:
    """Every input the company's rows resolve, with its trailing twelve
    months where it has them."""
    resolved: dict[str, dict[Period, Figure]] = {}
    for key in in_order(sources):
        spec = INPUTS[key]
        figures = resolve_input(spec, sources[key], readers, resolved)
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
    September 3, and a document of August 30). A document dated on or
    before the figure's period end reports none of it, and is passed over.
    """
    _, year, quarter = period
    key = (year, 4 if quarter == YEAR else quarter)
    release = releases.get(key)
    if (
        release is not None
        and figure.period_end is not None
        and release <= figure.period_end
    ):
        release = None
    return release or filed.get(key) or figure.printed_on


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
                }
            )
    return pl.DataFrame(rows, schema=schema)
