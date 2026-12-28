"""The forward inputs (:data:`~filings.ratios.catalog.FORWARD_INPUTS`): the
analysts' consensus at each fiscal period's last close, from the forward
bases the estimates pipeline publishes (docs/estimates.md, section 12).

Each is read from the base in effect on the day of the period's close (the
``period_prices`` close the market inputs read), on the market inputs'
conventions, so a forward P/E at a period's end equals the daily one on
that day:

- per share the statements count, ``units`` to a traded unit, and on
  today's share count by the same splits the close is put on
  (:func:`~filings.ratios.market.valuation_splits`): the base's figures
  stand on the price provider's count, so each is multiplied by the
  close's factor over the base's ``split_factor``, which is 1 but where
  the two lists differ (S&P Global's spin-off, which the provider lists as
  a split);
- in the period's reporting currency, converted from the estimate's own
  (the listing's where it names none) at the rates of the close's day; a
  period the rates do not reach has no forward input;
- the next twelve months blended from ``fy1`` and ``fy2`` by the share of
  ``fy1`` still ahead on that day (:func:`~filings.market.estimates.
  forward.ahead_share`), as the daily query blends them;
- the expected growth in percent: the far year's yearly rate, else the
  long-term one.
"""

from __future__ import annotations

from bisect import bisect_right
from decimal import Decimal
from typing import Any, Mapping, Optional, Sequence

import polars as pl

from filings.market.estimates.forward import ahead_share, twelve_months

from .formulas import QUARTERLY, YEARLY, Period
from .inputs import Figure
from .market import PriceSplit, Rates, SplitFactors, conversion

ESTIMATES_SOURCE = "estimates"
_YEAR = 0


def _decimal(value: Any) -> Optional[Decimal]:
    return None if value is None else Decimal(str(value))


def _plain(amount: Decimal) -> str:
    return format(amount.normalize(), "f")


def _period(row: Mapping[str, Any]) -> Period:
    quarter = row["fiscal_quarter"]
    return (
        (YEARLY, row["fiscal_year"], _YEAR)
        if quarter == _YEAR
        else (QUARTERLY, row["fiscal_year"], quarter)
    )


def forward_figures(
    period_prices: pl.DataFrame,
    bases: pl.DataFrame,
    splits: Sequence[PriceSplit],
    symbol: Optional[str],
    currency: str,
    reporting: Optional[Mapping[Period, str]] = None,
    rates: Optional[Rates] = None,
    units: Decimal = Decimal(1),
) -> dict[str, dict[Period, Figure]]:
    """The forward inputs of the listing ``period_prices`` holds, per fiscal
    quarter and year it has a close for and a forward base on that day.
    ``bases`` are the listing's rows of ``forward_bases``; ``currency`` the
    listing's."""
    out: dict[str, dict[Period, Figure]] = {}
    if period_prices.is_empty() or bases.is_empty():
        return out
    rows = bases.sort("effective_date").to_dicts()
    days = [r["effective_date"] for r in rows]
    rates = rates or Rates()
    factors = SplitFactors(splits)
    latest = reporting[max(reporting, key=lambda p: p[1:])] if reporting else None
    name = symbol or "the listing"
    for r in period_prices.sort("fiscal_year", "fiscal_quarter").iter_rows(named=True):
        day = r["close_date"]
        i = bisect_right(days, day) - 1
        if i < 0:
            continue
        base = rows[i]
        period = _period(r)
        target = (reporting or {}).get(period, latest) or currency
        share = ahead_share(day, base["fy1_start"], base["fy1_end"])
        count = factors.on(day) / Decimal(str(base["split_factor"]))
        fy1 = base["fiscal_year"]
        known = (
            f"consensus of {name} known on {base['as_of']} ({base['origin']}), "
            f"in effect on {day}"
        )
        blend = (
            f"{_plain((share * 100).quantize(Decimal('0.01')))}% of FY{fy1} "
            f"ahead on {day}"
        )

        def add(
            key: str, value: Optional[Decimal], unit: Optional[str], quote: str
        ) -> None:
            if value is None:
                return
            out.setdefault(key, {})[period] = Figure(
                period=period,
                period_end=r["period_end"],
                value=value,
                original_value=value,
                currency=unit,
                source=ESTIMATES_SOURCE,
                concept=None,
                filing_id=None,
                original_filing_id=None,
                source_url=None,
                source_quote=f"{quote}: {known}",
                printed_on=day,
                original_source=ESTIMATES_SOURCE,
                approximate=bool(base["approximate"]),
            )

        eps = conversion(rates, base["eps_currency"] or currency, target, day)
        if eps is not None:
            scale = count / units * eps.factor
            notes = eps.quote
            if count != 1:
                notes += f", times {_plain(count)} for the splits since"
            if units != 1:
                notes += f", over {_plain(units)} shares a unit"

            def per_share(value: Any) -> Optional[Decimal]:
                found = _decimal(value)
                return None if found is None else found * scale

            fy1_eps, fy2_eps = _decimal(base["eps_fy1"]), _decimal(base["eps_fy2"])
            ntm = twelve_months(fy1_eps, fy2_eps, share)
            add(
                "forward_eps",
                None if ntm is None else ntm * scale,
                target,
                f"FY{fy1} {_shown(fy1_eps)} and FY{fy1 + 1} {_shown(fy2_eps)}, "
                f"{blend}{notes}",
            )
            add("forward_eps_fy1", per_share(fy1_eps), target, f"FY{fy1}{notes}")
            add("forward_eps_fy2", per_share(fy2_eps), target, f"FY{fy1 + 1}{notes}")
            add(
                "eps_year_ago",
                per_share(base["eps_year_ago"]),
                target,
                f"FY{fy1 - 1} as the provider gives it beside FY{fy1}{notes}",
            )
        revenue = conversion(rates, base["revenue_currency"] or currency, target, day)
        if revenue is not None:
            fy1_rev = _decimal(base["revenue_fy1"])
            fy2_rev = _decimal(base["revenue_fy2"])
            ntm = twelve_months(fy1_rev, fy2_rev, share)

            def amount(value: Optional[Decimal]) -> Optional[Decimal]:
                return None if value is None else value * revenue.factor

            add(
                "forward_revenue",
                amount(ntm),
                target,
                f"FY{fy1} {_shown(fy1_rev)} and FY{fy1 + 1} {_shown(fy2_rev)}, "
                f"{blend}{revenue.quote}",
            )
            add(
                "forward_revenue_fy1",
                amount(fy1_rev),
                target,
                f"FY{fy1}{revenue.quote}",
            )
            add(
                "forward_revenue_fy2",
                amount(fy2_rev),
                target,
                f"FY{fy1 + 1}{revenue.quote}",
            )
            add(
                "revenue_year_ago",
                amount(_decimal(base["revenue_year_ago"])),
                target,
                f"FY{fy1 - 1} as the provider gives it beside FY{fy1}{revenue.quote}",
            )
        far = _decimal(base["eps_growth_far"])
        long_term = _decimal(base["eps_growth_long_term"])
        if far is not None:
            add(
                "forward_eps_growth",
                far * 100,
                None,
                f"yearly from FY{fy1} {_shown(_decimal(base['eps_fy1']))} to "
                f"FY{base['far_year']} {_shown(_decimal(base['eps_far']))}",
            )
        elif long_term is not None:
            add(
                "forward_eps_growth",
                long_term * 100,
                None,
                "the long-term EPS growth rate",
            )
    return out


def _shown(value: Optional[Decimal]) -> str:
    return "none" if value is None else _plain(value)
