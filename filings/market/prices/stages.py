"""The prices pipeline: what the charts and the fiscal periods derive from
the bars as traded (docs/market-data.md).

- ``price_adjustments``: each listing's factors per ex-date, from its
  splits and dividends and the closes before them, which the chart API
  multiplies a bar by to put it on today's share count, with or without
  the dividends since reinvested.
- ``period_prices``: each listing's prices per closed fiscal quarter and
  year of the company's calendar, on the keys of the KPI and statement
  tables.

The rules are in :mod:`filings.market.prices.adjust` and
:mod:`filings.market.prices.periods`. ``make prices-ingest`` runs the group
for the companies whose prices it changed, and every refresh of a company
runs it after the statements, so a filing that moves a quarter's end moves
its prices too.
"""

from __future__ import annotations

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of
from filings.core.pipelines import Pipeline, Stage
from filings.core.schemas import PERIOD_PRICES, PRICE_ADJUSTMENTS
from filings.models.prices import PriceAction

from .adjust import factors, steps
from .periods import YEAR, fiscal_periods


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


def _priced(daily: pl.DataFrame, periods: pl.DataFrame) -> pl.DataFrame:
    """One row per listing and period that holds a bar of ``daily``."""
    # On the share count of the period's last trading day.
    count = pl.col("split_factor") / pl.col("split_factor").last()
    return (
        # The join wants the bars in date order across listings, and the
        # roll-up each listing's in date order, its last bar last.
        daily.sort("trade_date", "ticker_id")
        .join_asof(
            periods, left_on="trade_date", right_on="period_end", strategy="forward"
        )
        .sort("ticker_id", "trade_date")
        .filter(pl.col("trade_date") >= pl.col("period_start"))
        .group_by(
            "ticker_id",
            "fiscal_year",
            "fiscal_quarter",
            "period_start",
            "period_end",
            maintain_order=True,
        )
        .agg(
            pl.col("trade_date").last().alias("close_date"),
            pl.col("close").last(),
            (pl.col("close").cast(pl.Float64) * count).mean().alias("average_close"),
            (pl.col("high").cast(pl.Float64) * count).max().alias("high"),
            (pl.col("low").cast(pl.Float64) * count).min().alias("low"),
            (pl.col("volume") / count).sum().round().cast(pl.Int64).alias("volume"),
            pl.len().cast(pl.Int32).alias("trading_days"),
            pl.col("split_factor").last(),
            pl.col("total_factor").last(),
        )
    )


def run_period_prices(data: CompanyData) -> pl.DataFrame:
    """One row per listing and closed fiscal quarter or year of the
    company's calendar that holds a bar.

    A period is closed once the listing has a bar on or after its end (a
    bar is stored only once final), so a quarter ending on a Saturday waits
    for the Monday. The close is the last bar's as traded; the average
    close, high, low and volume are put on that day's share count by each
    bar's split factor over its own, so a split inside the period moves
    none of them.
    """
    calendar = calendar_of(data.table("filings"))
    bars = data.table("price_bars")
    if calendar is None or bars.is_empty():
        return PERIOD_PRICES.empty()
    found = fiscal_periods(calendar)
    if not found:
        return PERIOD_PRICES.empty()
    periods = pl.DataFrame(
        [(p.fiscal_year, p.fiscal_quarter, p.start, p.end) for p in found],
        schema={
            "fiscal_year": pl.Int32,
            "fiscal_quarter": pl.Int32,
            "period_start": pl.Date,
            "period_end": pl.Date,
        },
        orient="row",
    ).sort("period_end")
    # A bar's factors are those of the first ex-date after it. Both frames
    # are sorted by date, so each listing's rows are too.
    adjustments = (
        data.table("price_adjustments")
        .select("ticker_id", "ex_date", "split_factor", "total_factor")
        .sort("ex_date")
    )
    daily = (
        bars.sort("trade_date", "ticker_id")
        .join_asof(
            adjustments,
            left_on="trade_date",
            right_on="ex_date",
            by="ticker_id",
            strategy="forward",
            allow_exact_matches=False,
            check_sortedness=False,
        )
        .with_columns(pl.col("split_factor", "total_factor").fill_null(1.0))
    )
    is_year = pl.col("fiscal_quarter") == YEAR
    last_bar = daily.group_by("ticker_id").agg(pl.col("trade_date").max().alias("last"))
    return (
        pl.concat(
            [
                _priced(daily, periods.filter(~is_year)),
                _priced(daily, periods.filter(is_year)),
            ]
        )
        .join(last_bar, on="ticker_id")
        .filter(pl.col("period_end") <= pl.col("last"))
        .with_columns(pl.lit(data.company_id, dtype=pl.Int32).alias("company_id"))
        .select(
            pl.col(name).cast(dtype) for name, dtype in PERIOD_PRICES.schema.items()
        )
        .sort("ticker_id", "fiscal_year", "fiscal_quarter")
    )


PRICES = Pipeline(
    "prices",
    (
        Stage(
            "price_adjustments",
            PRICE_ADJUSTMENTS,
            ("price_bars", "price_actions"),
            run_price_adjustments,
        ),
        Stage(
            "period_prices",
            PERIOD_PRICES,
            ("price_bars", "price_adjustments", "filings"),
            run_period_prices,
        ),
    ),
    config=(),
    publishes=("price_adjustments", "period_prices"),
)
