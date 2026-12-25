"""The prices pipeline: what the charts and the fiscal periods derive from
the bars as traded (docs/market-data.md).

- ``price_adjustments``: each listing's factors per ex-date, from its
  splits and dividends and the closes before them, which the chart API
  multiplies a bar by to put it on today's share count, with or without
  the dividends since reinvested.

The rules are in :mod:`filings.market.prices.adjust`. ``make
prices-ingest`` runs the group for the companies whose prices it changed;
a bar after the last ex-date has factor 1, so only a new action or a
corrected close before one moves a factor.
"""

from __future__ import annotations

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.pipelines import Pipeline, Stage
from filings.core.schemas import PRICE_ADJUSTMENTS
from filings.models.prices import PriceAction

from .adjust import factors, steps


def _actions(frame: pl.DataFrame) -> list[PriceAction]:
    return [
        PriceAction(
            ex_date=r["ex_date"],
            kind=r["kind"],
            new_shares=r["new_shares"],
            old_shares=r["old_shares"],
            amount=r["amount"],
            origin=r["origin"],
        )
        for r in frame.iter_rows(named=True)
    ]


def run_price_adjustments(data: CompanyData) -> pl.DataFrame:
    """One row per listing and ex-date: the factors of the bars before it."""
    bars = data.table("price_bars")
    actions = data.table("price_actions")
    rows = []
    for ticker_id in sorted(set(actions["ticker_id"].to_list())):
        closes = (
            bars.filter(pl.col("ticker_id") == ticker_id)
            .sort("trade_date")
            .select("trade_date", "close")
            .rows()
        )
        listed = _actions(actions.filter(pl.col("ticker_id") == ticker_id))
        for factor in factors(steps(closes, listed)):
            rows.append(
                (
                    data.company_id,
                    ticker_id,
                    factor.ex_date,
                    factor.split,
                    factor.total,
                )
            )
    return pl.DataFrame(rows, schema=PRICE_ADJUSTMENTS.schema, orient="row")


PRICES = Pipeline(
    "prices",
    (
        Stage(
            "price_adjustments",
            PRICE_ADJUSTMENTS,
            ("price_bars", "price_actions"),
            run_price_adjustments,
        ),
    ),
    config=(),
)
