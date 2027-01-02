"""What a priced listing's daily market ratios divide by (docs/ratios.md,
section 8): one row of ``derived.valuation_bases`` per listing, basis and
day a base changes.

A day's bases are those of the latest fiscal period published before it:
its earnings release, else its own filing (``published_on``), takes effect
the day after, since most releases come out after the close and the stored
date has no time. A row's ``effective_date`` is a calendar day, and a bar
takes the latest row on or before its own day, so a new bar never needs a
row of its own: the bases change only with the filings, the documents and
the listing's actions (``make prices-ingest`` runs this group only for a
company whose split factors, dividends or period prices moved). On each
basis:

- ``as_known``: the figures known that day. A flow's trailing twelve
  months are the last fiscal year plus this year to date less the year to
  date a year before, as the latest filing of the period prints them
  (``year_to_date_lines``); after a 10-K, the year itself. A 10-K/A or
  10-Q/A replaces what it amends from the day after its filing. A balance
  is the period's as first printed. Where a filing's lines do not give an
  input (a period before the company's first XBRL filing, a 20-F filer's
  quarters, an input read from a KPI), its trailing twelve months as
  first printed (``ratio_inputs``) are read instead.

  The year and the year to date before must be on one basis. They are
  where the filing's year to date before is the one its own 10-Q filed,
  within rounding, or where the year's 10-K restated the year before it
  too, and so stood on the new basis (Apple's fiscal 2009 10-K/A, Uber's
  2020 10-K). Otherwise the filing restated the year to date before on a
  basis the year's 10-K does not share (Microsoft's fiscal 2018 10-Qs,
  restated for the revenue standard its fiscal 2017 10-K predates), and
  the trailing twelve months as first printed are read instead.

  Diluted EPS adds up over a year to date only where the share count held:
  across SoFi's 2021 merger with its SPAC the year less a year to date
  gave 0.47 a share over twelve months of losses. So a quarter's EPS read
  from the filings stands only where it moved with net income, as a
  restatement moves both: within 2 cents or 3% of the four quarters' EPS
  as first printed times the ratio of the two net incomes. Otherwise it is
  the four quarters' sum, the trailing EPS most providers show.
- ``restated``: every period as the statement tables show it, dated where
  it was first published, so a restatement is read back into the days
  before it, as most providers' charts do.

A field the latest period has no figure for on a basis keeps the one of
the quarter before it, up to :data:`CARRIED_QUARTERS` back: a quarter
printed only as a later filing's comparative has no first print. A period
is read for :data:`STALE_DAYS` after its end at most, a year and the
release rule's 100 days, by when even the same quarter a year later is out:
where nothing newer was published (Apple's fiscal 2001 fourth quarter to
fiscal 2002's, before its releases on EDGAR), the bases have no figures and
the ratios no value, rather than a TTM two years old. A period whose end
the fiscal calendar does not give is not read.

Per-share figures and share counts are on today's share count: the inputs
already are, and a year to date read from a filing is divided by every
split effective after that filing's day, as the inputs' rule 1 does
(section 5). A row's ``split_factor`` puts a close of any day it is in
effect on the same count, by the same splits on the provider's ex-dates
(:func:`~filings.splits.listing.valuation_splits`), so the daily query
reads no factor of the provider's, whose list can hold a spin-off. Dividends are the listing's own, each on today's share count,
from its ex-date to the ex-date of its successor a year on, else for 365
days (:func:`trailing_dividends`), so four quarterly dividends stay four
when an ex-date moves a few days in the year.

A row's ``approximate_fields`` names the bases that sum an input read from
a stand-in for a figure the company does not state (``approximate`` in
``ratio_inputs``): ``shares`` where shares outstanding are the weighted
average count, ``tangible_equity`` where Walmart's intangible assets are
its indefinite-lived alone. A daily ratio is approximate where it reads
one of them (``GET /ratios/``), as a period ratio is where it reads such
an input.

A row's ``currency`` is the company's reporting currency, which its bases
are in. A listing in another (TSMC's and ASML's US listings) has rows
where the USD rates of both currencies are stored: its dividends are per
share the statements count (``ordinary_per_unit``) and converted at each
ex-date's rate, and the daily query puts each close on that share and
currency by the rates of its own day (filings/db/ratios.py).
"""

from __future__ import annotations

from bisect import bisect_left
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import Decimal
from typing import Any, Iterable, Mapping, Optional, Sequence

import polars as pl

from filings.splits.listing import valuation_splits

from .inputs import (
    LINE,
    NONE,
    QUARTERLY,
    STATEMENT,
    TTM,
    YEAR,
    YEARLY,
    Source,
    Split,
    count_factor,
)
from .market import Rates, SplitFactors, conversion, dividends

AS_KNOWN = "as_known"
RESTATED = "restated"
BASES = (AS_KNOWN, RESTATED)

#: Days a dividend stays in the trailing dividends.
DIVIDEND_DAYS = 365
#: Days after a dividend within which another is its successor a year on,
#: which it leaves the trailing dividends for, sooner or later than
#: ``DIVIDEND_DAYS``: over a strict year Apple's November 8, 2024 dividend
#: beside November 10, 2023's counted five quarterly dividends for two days,
#: and November 12, 2026's beside November 10, 2025's three. A successor up
#: to a week late was declared before the year ran out (a dividend's notice
#: comes ten days or more before its record date), so the figures read
#: nothing a reader could not know that day.
SUCCESSOR_DAYS = (357, 372)
#: Quarters back a field reads from where its latest period has no figure.
CARRIED_QUARTERS = 3
#: Days after its end a period's figures are read for: a year and the
#: release rule's 100 days (``filings.core.releases``).
STALE_DAYS = 465
#: Decimal places a stored base keeps: those of the ``numeric`` columns.
_PLACES = Decimal(10) ** -10
#: How far a reprint may sit from the figure filed and restate nothing: a
#: share of it, or a rounding unit (millions beside thousands; a cent).
_REPRINT_SHARE = Decimal("0.001")
_REPRINT_AMOUNT = Decimal(500_000)
_REPRINT_PER_SHARE = Decimal("0.005")

#: Each flow base, as the inputs it adds up, each times its weight.
FLOWS: dict[str, tuple[tuple[str, int], ...]] = {
    "eps_ttm": (("eps_diluted", 1),),
    "revenue_ttm": (("revenue", 1),),
    "net_income_ttm": (("net_income", 1),),
    "ebit_ttm": (("operating_income", 1),),
    "ebitda_ttm": (("operating_income", 1), ("depreciation_amortization", 1)),
    "fcf_ttm": (("operating_cash_flow", 1), ("capital_expenditures", -1)),
    "ocf_ttm": (("operating_cash_flow", 1),),
    "repurchases_ttm": (("share_repurchases", 1),),
}

#: Each balance base, as the inputs it adds up at the period's end.
BALANCES: dict[str, tuple[tuple[str, int], ...]] = {
    "shares": (("shares_outstanding", 1),),
    "equity": (("equity", 1),),
    "tangible_equity": (("equity", 1), ("goodwill", -1), ("intangibles", -1)),
    "total_debt": (("total_debt", 1),),
    "cash_and_investments": (("cash", 1), ("short_term_investments", 1)),
    "noncontrolling_interest": (("noncontrolling_interest", 1),),
}

FIELDS = (*BALANCES, *FLOWS)

#: The inputs read on a share basis, put on today's count.
_PER_SHARE = frozenset({"eps_diluted"})
#: How far a filing's EPS may sit from the four quarters' EPS moved with
#: net income: the statements' EPS bounds (docs/ratios.md, section 5).
_EPS_CENTS = Decimal("0.02")
_EPS_SHARE = Decimal("0.03")

Quarter = tuple[int, int]


@dataclass(frozen=True)
class Read:
    """A base's figure, and whether an input it sums was read from a
    stand-in for a figure the company does not state."""

    value: Decimal
    approximate: bool = False


def _decimal(value: Any) -> Optional[Decimal]:
    return None if value is None else Decimal(str(value))


def _previous(quarter: Quarter) -> Quarter:
    year, q = quarter
    return (year - 1, 4) if q == 1 else (year, q - 1)


@dataclass(frozen=True)
class Filing:
    """A periodic filing that prints a year to date."""

    id: int
    form_type: str
    filing_date: date

    @property
    def is_amendment(self) -> bool:
        return self.form_type.endswith("/A")


class YearsToDate:
    """Each periodic filing's year-to-date lines, by fiscal period."""

    def __init__(self, lines: pl.DataFrame):
        self.filings: dict[Quarter, list[Filing]] = {}
        self.lines: dict[int, dict[tuple, list[tuple[Decimal, Optional[Decimal]]]]] = {}
        seen: set[int] = set()
        for r in lines.iter_rows(named=True):
            filing = r["filing_id"]
            if filing not in seen:
                seen.add(filing)
                self.filings.setdefault(
                    (r["fiscal_year"], r["fiscal_quarter"]), []
                ).append(Filing(filing, r["form_type"], r["filing_date"]))
            key = (
                (LINE, r["line"])
                if r["line"] is not None
                else (STATEMENT, r["statement"], r["concept"])
            )
            value = _decimal(r["value"])
            if value is None:
                continue
            self.lines.setdefault(filing, {}).setdefault(key, []).append(
                (value, _decimal(r["comparative_value"]))
            )
        for filed in self.filings.values():
            filed.sort(key=lambda f: (f.filing_date, f.id))

    def filing(self, quarter: Quarter, known_by: Optional[date]) -> Optional[Filing]:
        """The period's filing as known on ``known_by``: the latest amendment
        filed before it, else the original report. None for no filing."""
        filed = self.filings.get(quarter)
        if not filed:
            return None
        originals = [f for f in filed if not f.is_amendment]
        amended = [
            f
            for f in filed
            if f.is_amendment and (known_by is None or f.filing_date < known_by)
        ]
        if amended:
            return amended[-1]
        return originals[0] if originals else None

    def amendments(self) -> list[Filing]:
        return sorted(
            (f for filed in self.filings.values() for f in filed if f.is_amendment),
            key=lambda f: (f.filing_date, f.id),
        )

    def read(
        self, filing: Filing, row: Source
    ) -> Optional[tuple[Decimal, Optional[Decimal]]]:
        """The row's year to date and comparative in the filing: None where
        the filing prints none, or prints it twice at two amounts."""
        key = (
            (LINE, row.concept)
            if row.source == LINE
            else (STATEMENT, row.statement, row.concept)
        )
        found = set(self.lines.get(filing.id, {}).get(key, []))
        return found.pop() if len(found) == 1 else None


def _alternatives(rows: Sequence[Source], year: int) -> list[list[Source]]:
    """The input's alternatives that read in ``year``, in order."""
    by: dict[int, list[Source]] = {}
    for row in rows:
        if row.masks_years or not row.reads(year):
            continue
        by.setdefault(row.alternative, []).append(row)
    return [by[n] for n in sorted(by)]


def _stands_in(rows: Optional[Sequence[Source]]) -> bool:
    """Whether an alternative stands in for a figure the company does not
    state (``approximate`` in ``ratio-input-sources.csv``)."""
    return any(row.approximate for row in rows or ())


def _applies(rows: Sequence[Source], year: int) -> bool:
    """Whether the input applies in ``year``: no ``none`` row says it does
    not."""
    return not any(row.source == NONE and row.reads(year) for row in rows)


def _summed(
    rows: Sequence[Source], read: Any
) -> Optional[tuple[Decimal, Optional[Decimal]]]:
    """The alternative's sum on one filing, as the inputs add an
    alternative up: every required row has a figure, one at least has."""
    value = Decimal(0)
    comparative: Optional[Decimal] = Decimal(0)
    present = False
    for row in rows:
        got = read(row)
        if got is None:
            if row.required:
                return None
            continue
        present = True
        value += row.weight * got[0]
        comparative = (
            None
            if comparative is None or got[1] is None
            else comparative + row.weight * got[1]
        )
    return (value, comparative) if present else None


class Bases:
    """A company's bases per fiscal period, on each basis."""

    def __init__(
        self,
        inputs: pl.DataFrame,
        years_to_date: YearsToDate,
        sources: Mapping[str, Sequence[Source]],
        splits: Sequence[Split],
    ):
        self.rows: dict[tuple[str, str, int, int], dict[str, Any]] = {
            (r["input"], r["granularity"], r["fiscal_year"], r["fiscal_quarter"]): r
            for r in inputs.iter_rows(named=True)
        }
        self.years_to_date = years_to_date
        self.sources = sources
        self.splits = splits
        self._ttm: dict[tuple, Optional[Read]] = {}

    def _row(
        self, key: str, granularity: str, year: int, quarter: int
    ) -> Optional[dict]:
        return self.rows.get((key, granularity, year, quarter))

    def _figure(self, row: Optional[dict], basis: str) -> Optional[Decimal]:
        if row is None:
            return None
        return _decimal(row["original_value" if basis == AS_KNOWN else "value"])

    def _same(self, key: str, reprint: Decimal, filed: Decimal) -> bool:
        """Whether ``reprint`` restates nothing of ``filed``."""
        unit = _REPRINT_PER_SHARE if key in _PER_SHARE else _REPRINT_AMOUNT
        return abs(reprint - filed) <= max(abs(filed) * _REPRINT_SHARE, unit)

    def _one_basis(
        self,
        key: str,
        alternative: int,
        quarter: Quarter,
        current: Filing,
        comparative: Decimal,
        before: Filing,
        last_year: tuple[Decimal, Optional[Decimal]],
        known_by: Optional[date],
    ) -> bool:
        """Whether ``current``'s year to date before (``comparative``) is on
        the basis of the year's 10-K, ``before`` (``last_year``: its year
        and the year before it reprints). Per-share figures are compared
        on today's share count, so a split between is no restatement."""
        year, q = quarter
        rows = self.sources.get(key, ())

        def filed(at: Quarter) -> Optional[Decimal]:
            filing = self.years_to_date.filing(at, known_by)
            if filing is None:
                return None
            alternatives = {a[0].alternative: a for a in _alternatives(rows, at[0])}
            chosen = alternatives.get(alternative)
            if chosen is None or any(r.source not in (LINE, STATEMENT) for r in chosen):
                return None
            got = _summed(chosen, lambda row: self.years_to_date.read(filing, row))
            return None if got is None else self._on_todays_count(key, got[0], filing)

        year_ago = filed((year - 1, q))
        reprinted = self._on_todays_count(key, comparative, current)
        if year_ago is None or self._same(key, reprinted, year_ago):
            return True
        two_back = filed((year - 2, 4))
        return (
            last_year[1] is not None
            and two_back is not None
            and not self._same(
                key, self._on_todays_count(key, last_year[1], before), two_back
            )
        )

    def _on_todays_count(self, key: str, amount: Decimal, filing: Filing) -> Decimal:
        if key not in _PER_SHARE:
            return amount
        found = count_factor(filing.filing_date, None, self.splits)
        assert found is not None
        return amount / found[0]

    def _ttm_from_filings(
        self, key: str, quarter: Quarter, known_by: Optional[date]
    ) -> Optional[Read]:
        """The input's trailing twelve months to the quarter as its filings
        print them on ``known_by``, approximate where an alternative it
        read is marked so."""
        year, q = quarter
        rows = self.sources.get(key, ())
        current = self.years_to_date.filing(quarter, known_by)
        before = None if q == 4 else self.years_to_date.filing((year - 1, 4), known_by)
        if current is None or (q != 4 and before is None):
            return None
        # Every filing the result reads on ``known_by``, the ones
        # :meth:`_one_basis` checks the comparative against included: an
        # amendment of either, filed later, is another result.
        checked = (
            ()
            if q == 4
            else tuple(
                None if f is None else f.id
                for f in (
                    self.years_to_date.filing((year - 1, q), known_by),
                    self.years_to_date.filing((year - 2, 4), known_by),
                )
            )
        )
        cache = (key, quarter, current.id, before.id if before else None, checked)
        if cache in self._ttm:
            return self._ttm[cache]
        found: Optional[Read] = None
        prior_alternatives = (
            {alt[0].alternative: alt for alt in _alternatives(rows, year - 1)}
            if before is not None
            else {}
        )
        for alternative in _alternatives(rows, year):
            if any(row.source not in (LINE, STATEMENT) for row in alternative):
                # A KPI, a sum of other inputs, a note's tag: no filing's
                # lines give it.
                break
            now = _summed(
                alternative, lambda row: self.years_to_date.read(current, row)
            )
            if now is None:
                continue
            if q == 4:
                found = Read(
                    self._on_todays_count(key, now[0], current),
                    _stands_in(alternative),
                )
                break
            prior_rows = prior_alternatives.get(alternative[0].alternative)
            if now[1] is None or before is None or prior_rows is None:
                continue
            if any(row.source not in (LINE, STATEMENT) for row in prior_rows):
                break
            last_year = _summed(
                prior_rows, lambda row: self.years_to_date.read(before, row)
            )
            if last_year is None:
                continue
            if not self._one_basis(
                key,
                alternative[0].alternative,
                quarter,
                current,
                now[1],
                before,
                last_year,
                known_by,
            ):
                break
            found = Read(
                self._on_todays_count(key, last_year[0], before)
                + self._on_todays_count(key, now[0], current)
                - self._on_todays_count(key, now[1], current),
                _stands_in(alternative) or _stands_in(prior_rows),
            )
            break
        self._ttm[cache] = found
        return found

    def _read(self, row: Optional[dict], basis: str) -> Optional[Read]:
        value = self._figure(row, basis)
        if value is None:
            return None
        assert row is not None
        return Read(value, bool(row.get("approximate")))

    def flow(
        self, key: str, quarter: Quarter, basis: str, known_by: Optional[date]
    ) -> Optional[Read]:
        """The input's trailing twelve months to the quarter on the basis."""
        year, q = quarter
        if not _applies(self.sources.get(key, ()), year):
            return None
        if basis == AS_KNOWN:
            found = self._ttm_from_filings(key, quarter, known_by)
            if found is not None and key == "eps_diluted" and q != 4:
                if self._eps_with_net_income(found.value, quarter, known_by) is None:
                    found = None
            if found is not None:
                return found
        if q == 4:
            yearly = self._read(self._row(key, YEARLY, year, YEAR), basis)
            if yearly is not None:
                return yearly
        return self._read(self._row(key, TTM, year, q), basis)

    def _eps_with_net_income(
        self, eps: Decimal, quarter: Quarter, known_by: Optional[date]
    ) -> Optional[Decimal]:
        """The filings' trailing EPS where it moved with net income from the
        four quarters as first printed, else None (the quarters' sum)."""
        year, q = quarter
        summed = self._figure(self._row("eps_diluted", TTM, year, q), AS_KNOWN)
        if summed is None:
            return eps
        income_read = self._ttm_from_filings("net_income", quarter, known_by)
        income = None if income_read is None else income_read.value
        first = self._figure(self._row("net_income", TTM, year, q), AS_KNOWN)
        expected = (
            summed * income / first
            if income is not None and first is not None and first != 0
            else summed
        )
        close = abs(eps - expected) <= max(_EPS_CENTS, abs(expected) * _EPS_SHARE)
        return eps if close else None

    def balance(self, key: str, quarter: Quarter, basis: str) -> Optional[Read]:
        """The input's balance at the quarter's end on the basis."""
        year, q = quarter
        found = self._read(self._row(key, QUARTERLY, year, q), basis)
        if found is None and q == 4:
            found = self._read(self._row(key, YEARLY, year, YEAR), basis)
        return found

    def currency(self, quarter: Quarter) -> Optional[str]:
        """The company's reporting currency at the quarter: its revenue's."""
        year, q = quarter
        for key in ("revenue", "net_income", "total_assets"):
            for granularity, period in ((QUARTERLY, q), (TTM, q), (YEARLY, YEAR)):
                row = self._row(key, granularity, year, period)
                if row is not None and row["currency"]:
                    return str(row["currency"])
        return None

    def field(
        self, name: str, quarter: Quarter, basis: str, known_by: Optional[date]
    ) -> Optional[Read]:
        """A base at the quarter, or at the latest of the
        :data:`CARRIED_QUARTERS` before it that has one."""
        at = quarter
        for _ in range(CARRIED_QUARTERS + 1):
            total = self._sum(name, at, basis, known_by)
            if total is not None:
                return total
            at = _previous(at)
        return None

    def _sum(
        self, name: str, quarter: Quarter, basis: str, known_by: Optional[date]
    ) -> Optional[Read]:
        total = Decimal(0)
        approximate = False
        for key, weight in FLOWS.get(name) or BALANCES[name]:
            amount = (
                self.flow(key, quarter, basis, known_by)
                if name in FLOWS
                else self.balance(key, quarter, basis)
            )
            if amount is None:
                return None
            total += weight * amount.value
            approximate = approximate or amount.approximate
        return Read(total, approximate)


def published_quarters(inputs: pl.DataFrame) -> dict[Quarter, tuple[date, date]]:
    """Each fiscal quarter's publication day and end: its inputs'
    ``published_on`` and ``period_end``, a year's being its fourth
    quarter's. A quarter with neither is left out."""
    rows = inputs.filter(
        pl.col("published_on").is_not_null()
        & pl.col("period_end").is_not_null()
        & pl.col("granularity").is_in([QUARTERLY, YEARLY])
    ).select(
        "fiscal_year",
        pl.when(pl.col("fiscal_quarter") == YEAR)
        .then(pl.lit(4))
        .otherwise(pl.col("fiscal_quarter"))
        .alias("fiscal_quarter"),
        "published_on",
        "period_end",
    )
    out: dict[Quarter, tuple[date, date]] = {}
    for year, quarter, day, end in rows.iter_rows():
        key = (year, quarter)
        if key not in out:
            out[key] = (day, end)
        else:
            out[key] = (min(day, out[key][0]), max(end, out[key][1]))
    return out


def _stored(amount: Optional[Decimal]) -> Optional[Decimal]:
    return None if amount is None else amount.quantize(_PLACES)


def trailing_dividends(
    paid: Sequence[tuple[date, Decimal]],
) -> list[tuple[date, date, Decimal]]:
    """Each dividend with the day it goes ex and the day it leaves the
    trailing dividends: the ex-date of its successor a year on, the first
    dividend within ``SUCCESSOR_DAYS`` after it, else a year after it."""
    days = [day for day, _ in paid]
    soonest, latest = (timedelta(days=n) for n in SUCCESSOR_DAYS)
    out = []
    for i, (day, amount) in enumerate(paid):
        j = bisect_left(days, day + soonest, lo=i + 1)
        if j < len(days) and days[j] <= day + latest:
            leaves = days[j]
        else:
            leaves = day + timedelta(days=DIVIDEND_DAYS)
        out.append((day, leaves, amount))
    return out


def _from_first_bar(
    rows: list[dict[str, Any]], first_bar: date
) -> list[dict[str, Any]]:
    """The rows a bar can take: the last one in effect on the first bar,
    and every one after it."""
    start = 0
    for i, row in enumerate(rows):
        if row["effective_date"] <= first_bar:
            start = i
    return rows[start:]


@dataclass(frozen=True)
class Listing:
    """A priced listing as its bases read it: its currency, first bar and
    the company's shares one traded unit stands for."""

    ticker_id: int
    currency: Optional[str]
    first_bar: Optional[date]
    units: Decimal = Decimal(1)


def _converted(
    trailing: Sequence[tuple[date, date, Decimal]],
    source: Optional[str],
    target: Optional[str],
    rates: Rates,
    units: Decimal,
) -> list[tuple[date, date, Optional[Decimal]]]:
    """Each trailing dividend per share the statements count and in
    ``target``, at its ex-date's rates: None where they are not stored."""
    out: list[tuple[date, date, Optional[Decimal]]] = []
    for ex, leaves, amount in trailing:
        per_share = amount / units
        if source is None or target is None or source == target:
            out.append((ex, leaves, per_share))
            continue
        rate = conversion(rates, source, target, ex)
        out.append((ex, leaves, None if rate is None else per_share * rate.factor))
    return out


def listing_bases(
    company_id: int,
    ticker_id: int,
    currency: Optional[str],
    first_bar: Optional[date],
    paid: Sequence[tuple[date, Decimal]],
    bases: Bases,
    published: Mapping[Quarter, tuple[date, date]],
    factors: Optional[SplitFactors] = None,
    rates: Optional[Rates] = None,
    units: Decimal = Decimal(1),
) -> list[dict[str, Any]]:
    """The listing's rows, on each basis, one per day a base changes: the
    day after a period's publication or an amendment's filing, the day a
    period goes stale, a dividend's ex-date, the day it leaves the
    trailing dividends, and a split's ex-date, from which a close takes
    another factor to today's share count (``split_factor``)."""
    factors = factors if factors is not None else SplitFactors([])
    rates = rates or Rates()
    if first_bar is None or not published:
        return []
    events: dict[str, set[date]] = {basis: set() for basis in BASES}
    one_day = timedelta(days=1)
    stale = timedelta(days=STALE_DAYS)
    for day, end in published.values():
        for basis in BASES:
            events[basis].add(day + one_day)
            events[basis].add(end + stale)
    for filing in bases.years_to_date.amendments():
        events[AS_KNOWN].add(filing.filing_date + one_day)
    trailing = trailing_dividends(paid)
    in_currency: dict[Optional[str], list[tuple[date, date, Optional[Decimal]]]] = {}
    for day, leaves, _ in trailing:
        for when in (day, leaves):
            for basis in BASES:
                events[basis].add(when)
    for day in factors.days:
        for basis in BASES:
            events[basis].add(day)
    ordered = sorted(published.items(), key=lambda kv: kv[1][0])
    out: list[dict[str, Any]] = []
    for basis in BASES:
        last: Optional[tuple] = None
        rows: list[dict[str, Any]] = []
        for day in sorted(events[basis]):
            known = [q for q, (published_on, _) in ordered if published_on < day]
            if not known:
                continue
            quarter = max(known)
            current = day < published[quarter][1] + stale
            reporting = bases.currency(quarter)
            # A price in another currency than the statements, where the
            # rates of the two are not stored: a listing never convertible
            # has no rows; one whose statements moved to such a currency
            # gets a row of no bases, so the one before it does not stay in
            # effect.
            foreign = (
                currency is not None
                and reporting is not None
                and reporting != currency
                and not (rates.has(reporting) and rates.has(currency))
            )
            if foreign and last is None:
                continue
            if reporting not in in_currency:
                in_currency[reporting] = _converted(
                    trailing, currency, reporting, rates, units
                )
            held = [a for ex, leaves, a in in_currency[reporting] if ex <= day < leaves]
            dividends_ttm = (
                None
                if foreign or any(a is None for a in held)
                else _stored(sum((a for a in held if a is not None), Decimal(0)))
            )
            read = {
                name: (
                    bases.field(name, quarter, basis, day)
                    if current and not foreign
                    else None
                )
                for name in FIELDS
            }
            fields = {
                name: None if got is None else _stored(got.value)
                for name, got in read.items()
            }
            approximate = [
                name
                for name in FIELDS
                if (got := read[name]) is not None and got.approximate
            ]
            split_factor = factors.on(day)
            state = (
                quarter,
                reporting,
                split_factor,
                dividends_ttm,
                tuple(approximate),
                tuple(fields[name] for name in FIELDS),
            )
            if state == last:
                continue
            last = state
            rows.append(
                {
                    "company_id": company_id,
                    "ticker_id": ticker_id,
                    "basis": basis,
                    "effective_date": day,
                    "fiscal_year": quarter[0],
                    "fiscal_quarter": quarter[1],
                    "currency": reporting,
                    "split_factor": split_factor,
                    "dividends_ttm": dividends_ttm,
                    "approximate_fields": approximate,
                    **fields,
                }
            )
        out.extend(_from_first_bar(rows, first_bar))
    return out


def valuation_bases(
    company_id: int,
    inputs: pl.DataFrame,
    year_to_date_lines: pl.DataFrame,
    sources: Mapping[str, Sequence[Source]],
    splits: Sequence[Split],
    listings: Iterable[Listing | tuple[int, Optional[str], Optional[date]]],
    actions: pl.DataFrame,
    stock_splits: pl.DataFrame,
    first_period_end: Optional[date],
    schema: pl.Schema,
    last_filed: Optional[date] = None,
    rates: Optional[Rates] = None,
) -> pl.DataFrame:
    """Every priced listing's bases (``derived.valuation_bases``): each
    listing as its ticker id, currency, first bar and shares per unit, its
    closes and dividends put on today's count by :func:`valuation_splits`,
    a split after the last periodic report (``last_filed``) pending, and
    its dividends into the reporting currency by ``rates``."""
    published = published_quarters(inputs)
    bases = Bases(inputs, YearsToDate(year_to_date_lines), sources, splits)
    out: list[dict[str, Any]] = []
    read = [x if isinstance(x, Listing) else Listing(*x) for x in listings]
    for listing in sorted(read, key=lambda x: x.ticker_id):
        ticker_id, currency, first_bar = (
            listing.ticker_id,
            listing.currency,
            listing.first_bar,
        )
        own = actions.filter(pl.col("ticker_id") == ticker_id)
        factors = SplitFactors(
            valuation_splits(own, stock_splits, first_period_end, last_filed)
        )
        paid = dividends(own, factors)
        out.extend(
            listing_bases(
                company_id,
                ticker_id,
                currency,
                first_bar,
                paid,
                bases,
                published,
                factors,
                rates,
                listing.units,
            )
        )
    if not out:
        return pl.DataFrame(schema=schema)
    return (
        pl.DataFrame(out, schema=schema, orient="row")
        .select(schema.names())
        .sort("ticker_id", "basis", "effective_date")
    )
