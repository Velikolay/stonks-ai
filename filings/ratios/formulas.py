"""What a ratio is made of, and how it is computed from the inputs of one
period (docs/ratios.md, section 3).

A formula is data: a few kinds of expression over the inputs, each read at
a place relative to the ratio's period (its own span, its closing balance,
the average of its opening and closing balances, the trailing twelve
months). The stage computes every ratio from them, and the API lists from
the same expressions which input rows a value was computed from, so the
two never disagree.

A ratio is computed on each basis alone: ``value`` from the inputs as the
statement tables show them, ``original_value`` from the inputs as first
printed. A ratio has no value on a basis where an input it reads has none,
where its inputs are in two currencies, or where its denominator is zero
or negative (a P/E on a loss, a margin on no revenue), unless the
expression keeps a negative numerator (net debt to EBITDA).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Callable, Literal, Mapping, Optional, Sequence, Union

#: The ratio's own span: a fiscal quarter, the trailing twelve months to a
#: quarter, or a fiscal year.
QUARTERLY = "quarterly"
TTM = "ttm"
YEARLY = "yearly"
GRANULARITIES = (QUARTERLY, TTM, YEARLY)

#: Where an input is read, relative to the ratio's period:
#: ``span``, its figure over the ratio's own span (a flow);
#: ``close``, its balance at the period's end;
#: ``avg``, the mean of its balance at the span's start and at its end;
#: ``ttm``, its trailing twelve months to the period's end (a year's own
#: figure for a year), as a balance ratio over a quarter divides by.
Place = Literal["span", "close", "avg", "ttm"]

#: One input row: input, granularity, fiscal year, fiscal quarter (0 for a
#: year).
Ref = tuple[str, str, int, int]

#: A ratio's period: granularity, fiscal year, fiscal quarter.
Period = tuple[str, int, int]

#: Days in a span whose ends are not both dated.
DAYS_IN_YEAR = 365

PERCENT = Decimal(100)
ZERO = Decimal(0)


@dataclass(frozen=True)
class Row:
    """What a ratio reads of one input row."""

    value: Optional[Decimal]
    original_value: Optional[Decimal]
    currency: Optional[str]
    period_end: Optional[date]
    #: The row stands in for a figure the company does not print.
    approximate: bool = False


@dataclass(frozen=True)
class Sum:
    """Inputs added up, each times its weight, all read at one place."""

    place: Place
    terms: tuple[tuple[str, int], ...]

    @property
    def inputs(self) -> tuple[str, ...]:
        return tuple(key for key, _ in self.terms)


def of(place: Place, *keys: str) -> Sum:
    """``of("close", "total_debt", "-cash")``: a minus sign subtracts."""
    return Sum(
        place,
        tuple((k.lstrip("-"), -1 if k.startswith("-") else 1) for k in keys),
    )


@dataclass(frozen=True)
class Quotient:
    """``numerator / denominator``, as a percent, a multiple or days of the
    span. The denominator must be positive."""

    numerator: Sum
    denominator: Sum
    scale: Literal["percent", "multiple", "days"]


@dataclass(frozen=True)
class Amount:
    """A sum of inputs shown as an amount (free cash flow)."""

    amount: Sum


@dataclass(frozen=True)
class Growth:
    """The span's figure against the same span ``years`` before, in percent:
    over one year the change, over more the compound annual rate. The
    earlier figure must be positive. ``negated`` gives the fall as positive
    (the net buyback rate: a share count that shrinks by 2% is 2)."""

    of: Sum
    years: int = 1
    negated: bool = False


@dataclass(frozen=True)
class AfterTax:
    """A return after tax (ROIC): ``numerator x (1 - tax rate) /
    denominator``, in percent. The rate is the span's income tax over its
    income before tax, and the return has no value where income before tax
    is not positive or the rate is outside 0% to 50%."""

    numerator: Sum
    denominator: Sum
    tax: Sum
    pretax: Sum


@dataclass(frozen=True)
class Combination:
    """Other ratios of the same period added up, each times its weight (the
    cash conversion cycle). A part ``zero_where`` names, beside an input,
    counts as zero in a period where that input does not apply to the
    company (a ``none`` row of ``ratio-input-sources.csv`` says so for the
    period's fiscal year), and is not read: days inventory where a company
    holds no inventory. Missing elsewhere, the part leaves the combination
    with no value."""

    parts: tuple[tuple[str, int], ...]
    zero_where: tuple[tuple[str, str], ...] = ()


#: Whether an input applies to the company in a fiscal year: False where a
#: ``none`` row says it does not (:class:`Combination`).
Applies = Callable[[str, int], bool]


@dataclass(frozen=True)
class Change:
    """``now / then - 1``, in percent, of two sums read in one period (the
    consensus of the next fiscal year against the last one reported). The
    earlier figure must be positive."""

    now: Sum
    then: Sum


@dataclass(frozen=True)
class Over:
    """Another ratio of the same period over a sum of inputs, which must
    be positive (PEG: the forward P/E over the expected EPS growth)."""

    ratio: str
    by: Sum


Expression = Union[Quotient, Amount, Growth, AfterTax, Combination, Change, Over]


@dataclass(frozen=True)
class Result:
    """A ratio on one basis, with the two figures it divides."""

    value: Decimal
    numerator: Optional[Decimal]
    denominator: Optional[Decimal]


def shifted(period: Period, years: int) -> Period:
    granularity, year, quarter = period
    return (granularity, year - years, quarter)


def refs(place: Place, key: str, period: Period) -> list[Ref]:
    """The input rows a term reads for the ratio's period."""
    granularity, year, quarter = period
    if place == "span":
        return [(key, granularity, year, quarter)]
    if place == "ttm":
        return [(key, YEARLY if granularity == YEARLY else TTM, year, quarter)]
    balances = YEARLY if granularity == YEARLY else QUARTERLY
    close = (key, balances, year, quarter)
    if place == "close":
        return [close]
    return [(key, balances, year - 1, quarter), close]


def _sum_refs(total: Sum, period: Period) -> list[Ref]:
    return [r for key in total.inputs for r in refs(total.place, key, period)]


def references(
    expression: Expression,
    period: Period,
    expressions: Mapping[str, Expression],
    zero: frozenset[str] = frozenset(),
) -> list[Ref]:
    """Every input row the expression reads for the period, in order, once,
    leaving out a combination's parts that count as zero there
    (:func:`zero_parts`)."""
    if isinstance(expression, Quotient):
        found = _sum_refs(expression.numerator, period) + _sum_refs(
            expression.denominator, period
        )
    elif isinstance(expression, Amount):
        found = _sum_refs(expression.amount, period)
    elif isinstance(expression, Growth):
        found = _sum_refs(expression.of, period) + _sum_refs(
            expression.of, shifted(period, expression.years)
        )
    elif isinstance(expression, AfterTax):
        found = [
            r
            for part in (
                expression.numerator,
                expression.tax,
                expression.pretax,
                expression.denominator,
            )
            for r in _sum_refs(part, period)
        ]
    elif isinstance(expression, Change):
        found = _sum_refs(expression.now, period) + _sum_refs(expression.then, period)
    elif isinstance(expression, Over):
        found = references(
            expressions[expression.ratio], period, expressions
        ) + _sum_refs(expression.by, period)
    else:
        found = [
            r
            for key, _ in expression.parts
            if key not in zero
            for r in references(expressions[key], period, expressions)
        ]
    return list(dict.fromkeys(found))


def zero_parts(
    expression: Expression, period: Period, applies: Optional[Applies]
) -> frozenset[str]:
    """The parts of a combination that count as zero in the period: those
    whose named input does not apply to the company in its fiscal year
    (:class:`Combination`). None without ``applies``."""
    if not isinstance(expression, Combination) or applies is None:
        return frozenset()
    return frozenset(
        key for key, needed in expression.zero_where if not applies(needed, period[1])
    )


def inputs_of(
    expression: Expression, expressions: Mapping[str, Expression]
) -> tuple[str, ...]:
    """The input keys the expression reads, in order, once."""
    probe: Period = (YEARLY, 2000, 0)
    return tuple(
        dict.fromkeys(r[0] for r in references(expression, probe, expressions))
    )


Lookup = Callable[[Ref], Optional[Row]]


def _currency(rows: Sequence[Row]) -> tuple[bool, Optional[str]]:
    """Whether the rows' amounts share one currency, and which."""
    currencies = {r.currency for r in rows if r.currency is not None}
    return len(currencies) <= 1, (currencies.pop() if currencies else None)


def _figure(row: Row, basis: str) -> Optional[Decimal]:
    return row.value if basis == "value" else row.original_value


def _evaluate_sum(
    total: Sum, period: Period, lookup: Lookup, basis: str
) -> Optional[Decimal]:
    """The sum on one basis: at ``avg``, the mean of the opening and the
    closing sums, both complete."""
    if total.place == "avg":
        ends = []
        for which in (0, 1):
            amount = ZERO
            for key, weight in total.terms:
                row = lookup(refs("avg", key, period)[which])
                figure = _figure(row, basis) if row is not None else None
                if figure is None:
                    return None
                amount += weight * figure
            ends.append(amount)
        return (ends[0] + ends[1]) / 2
    amount = ZERO
    for key, weight in total.terms:
        (ref,) = refs(total.place, key, period)
        row = lookup(ref)
        figure = _figure(row, basis) if row is not None else None
        if figure is None:
            return None
        amount += weight * figure
    return amount


def span_days(period: Period, lookup: Lookup, keys: Sequence[str]) -> int:
    """The span's days, from the period end a year before to its own, read
    from the first of ``keys`` whose two balances are both dated; else 365.
    A 53-week year has 371."""
    for key in keys:
        opening, closing = (lookup(r) for r in refs("avg", key, period))
        if (
            opening is not None
            and closing is not None
            and opening.period_end is not None
            and closing.period_end is not None
        ):
            return (closing.period_end - opening.period_end).days
    return DAYS_IN_YEAR


def evaluate(
    expression: Expression,
    period: Period,
    lookup: Lookup,
    basis: str,
    expressions: Mapping[str, Expression],
    applies: Optional[Applies] = None,
) -> Optional[Result]:
    """The expression for the period on one basis (``value`` or
    ``original_value``), or None where it has no value there. ``applies``
    says where an input does not apply to the company, which makes a
    combination's part zero (:class:`Combination`)."""
    zero = zero_parts(expression, period, applies)
    rows = [lookup(r) for r in references(expression, period, expressions, zero)]
    if any(r is None for r in rows):
        return None
    same, _ = _currency([r for r in rows if r is not None])
    if not same:
        return None
    if isinstance(expression, Quotient):
        numerator = _evaluate_sum(expression.numerator, period, lookup, basis)
        denominator = _evaluate_sum(expression.denominator, period, lookup, basis)
        if numerator is None or denominator is None or denominator <= 0:
            return None
        quotient = numerator / denominator
        if expression.scale == "percent":
            quotient *= PERCENT
        elif expression.scale == "days":
            keys = [
                k
                for k in expression.numerator.inputs
                if expression.numerator.place == "avg"
            ]
            quotient *= span_days(period, lookup, keys)
        return Result(quotient, numerator, denominator)
    if isinstance(expression, Amount):
        amount = _evaluate_sum(expression.amount, period, lookup, basis)
        return Result(amount, amount, None) if amount is not None else None
    if isinstance(expression, Growth):
        now = _evaluate_sum(expression.of, period, lookup, basis)
        then = _evaluate_sum(
            expression.of, shifted(period, expression.years), lookup, basis
        )
        if now is None or then is None or then <= 0:
            return None
        sign = -1 if expression.negated else 1
        if expression.years == 1:
            return Result(sign * (now / then - 1) * PERCENT, now, then)
        if now <= 0:
            return None
        rate = (now / then) ** (Decimal(1) / Decimal(expression.years)) - 1
        return Result(sign * rate * PERCENT, now, then)
    if isinstance(expression, AfterTax):
        numerator = _evaluate_sum(expression.numerator, period, lookup, basis)
        denominator = _evaluate_sum(expression.denominator, period, lookup, basis)
        tax = _evaluate_sum(expression.tax, period, lookup, basis)
        pretax = _evaluate_sum(expression.pretax, period, lookup, basis)
        if (
            numerator is None
            or denominator is None
            or tax is None
            or pretax is None
            or denominator <= 0
            or pretax <= 0
        ):
            return None
        rate = tax / pretax
        if not ZERO <= rate <= Decimal("0.5"):
            return None
        after_tax = numerator * (1 - rate)
        return Result(after_tax / denominator * PERCENT, after_tax, denominator)
    if isinstance(expression, Change):
        now = _evaluate_sum(expression.now, period, lookup, basis)
        then = _evaluate_sum(expression.then, period, lookup, basis)
        if now is None or then is None or then <= 0:
            return None
        return Result((now / then - 1) * PERCENT, now, then)
    if isinstance(expression, Over):
        part = evaluate(
            expressions[expression.ratio], period, lookup, basis, expressions
        )
        by = _evaluate_sum(expression.by, period, lookup, basis)
        if part is None or by is None or by <= 0:
            return None
        return Result(part.value / by, part.value, by)
    total = ZERO
    for key, weight in expression.parts:
        if key in zero:
            continue
        part = evaluate(expressions[key], period, lookup, basis, expressions)
        if part is None:
            return None
        total += weight * part.value
    return Result(total, None, None)


def approximate_of(
    expression: Expression,
    period: Period,
    lookup: Lookup,
    expressions: Mapping[str, Expression],
) -> bool:
    """Whether an input row the expression reads for the period is
    approximate."""
    return any(
        row is not None and row.approximate
        for row in (lookup(r) for r in references(expression, period, expressions))
    )


def currency_of(
    expression: Expression,
    period: Period,
    lookup: Lookup,
    expressions: Mapping[str, Expression],
) -> Optional[str]:
    """The currency of the amounts the expression reads for the period."""
    rows = [lookup(r) for r in references(expression, period, expressions)]
    _, currency = _currency([r for r in rows if r is not None])
    return currency
