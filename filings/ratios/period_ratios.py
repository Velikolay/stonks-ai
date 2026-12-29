"""Every ratio of the catalog per company and fiscal period, from the
company's ratio inputs (docs/ratios.md, sections 3 and 8).

A ratio is computed for each period of its granularities where the inputs
it reads exist: a quarter, a trailing twelve months or a year the inputs
hold a row for. Each basis is computed alone, so a period can have a value
as the statement tables show it and none as first printed (a reprint, in
phase 1's sense), or the reverse.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any, Mapping, Optional

import polars as pl

from .catalog import EXPRESSIONS, RATIO_LIST, Ratio
from .formulas import (
    QUARTERLY,
    TTM,
    YEARLY,
    Applies,
    Period,
    Ref,
    Result,
    Row,
    approximate_of,
    currency_of,
    evaluate,
    references,
)

#: Decimal places a stored numerator or denominator keeps: those of the
#: ``numeric`` columns polars reads them into.
_PLACES = Decimal(10) ** -10

#: The input rows a ratio's own period is keyed by: a quarter's and a
#: trailing twelve months' balances are the quarter's.
_OWN_ROWS = {QUARTERLY: QUARTERLY, TTM: TTM, YEARLY: YEARLY}


def _decimal(value: Any) -> Optional[Decimal]:
    return None if value is None else Decimal(str(value))


def rows_of(inputs: pl.DataFrame) -> dict[Ref, Row]:
    """The company's input rows by input, granularity and period."""
    return {
        (r["input"], r["granularity"], r["fiscal_year"], r["fiscal_quarter"]): Row(
            value=_decimal(r["value"]),
            original_value=_decimal(r["original_value"]),
            currency=r["currency"],
            period_end=r["period_end"],
            approximate=bool(r.get("approximate")),
        )
        for r in inputs.iter_rows(named=True)
    }


def periods_of(rows: Mapping[Ref, Row], granularity: str) -> list[Period]:
    """Every period of the granularity some input has a row for."""
    own = _OWN_ROWS[granularity]
    return sorted(
        {(granularity, year, quarter) for _, g, year, quarter in rows if g == own}
    )


def _stored(amount: Optional[Decimal]) -> Optional[Decimal]:
    return None if amount is None else amount.quantize(_PLACES)


def _period_end(
    ratio: Ratio, period: Period, rows: Mapping[Ref, Row]
) -> Optional[date]:
    """The period's end: that of the first row the ratio reads at the
    period itself."""
    _, year, quarter = period
    for ref in references(ratio.expression, period, EXPRESSIONS):
        row = rows.get(ref)
        if ref[2:] == (year, quarter) and row is not None and row.period_end:
            return row.period_end
    return None


def compute(
    company_id: int,
    inputs: pl.DataFrame,
    schema: pl.Schema,
    applies: Optional[Applies] = None,
) -> pl.DataFrame:
    """Every ratio the company's inputs give, per period, on both bases.
    ``applies`` says where an input does not apply to the company, which
    makes a combination's part zero (the cash conversion cycle's days
    inventory where it holds none)."""
    rows = rows_of(inputs)
    periods = {g: periods_of(rows, g) for g in (QUARTERLY, TTM, YEARLY)}
    out: list[dict[str, Any]] = []
    for ratio in RATIO_LIST:
        for granularity in ratio.granularities:
            for period in periods[granularity]:
                shown: Optional[Result] = evaluate(
                    ratio.expression, period, rows.get, "value", EXPRESSIONS, applies
                )
                first: Optional[Result] = evaluate(
                    ratio.expression,
                    period,
                    rows.get,
                    "original_value",
                    EXPRESSIONS,
                    applies,
                )
                if shown is None and first is None:
                    continue
                out.append(
                    {
                        "company_id": company_id,
                        "ratio": ratio.key,
                        "granularity": granularity,
                        "fiscal_year": period[1],
                        "fiscal_quarter": period[2],
                        "period_end": _period_end(ratio, period, rows),
                        "value": float(shown.value) if shown else None,
                        "original_value": float(first.value) if first else None,
                        "numerator": _stored(shown.numerator) if shown else None,
                        "denominator": _stored(shown.denominator) if shown else None,
                        "original_numerator": (
                            _stored(first.numerator) if first else None
                        ),
                        "original_denominator": (
                            _stored(first.denominator) if first else None
                        ),
                        "currency": (
                            currency_of(ratio.expression, period, rows.get, EXPRESSIONS)
                            if ratio.unit in ("currency", "per_share")
                            else None
                        ),
                        "approximate": approximate_of(
                            ratio.expression, period, rows.get, EXPRESSIONS
                        ),
                    }
                )
    return (
        pl.DataFrame(out, schema=schema, orient="row")
        if out
        else pl.DataFrame(schema=schema)
    )
