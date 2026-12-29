"""The ``ratios`` pipeline's record: its stages, in order, and the config
they read (docs/ratios.md, section 8): the inputs, then the ratios
computed from them, then what the daily market ratios divide by.

It follows the statements, the KPIs, the splits, the prices and the
estimates: a refresh that selects a stage of any of them runs this group
after them (``Pipeline.follows``), so its tables never lag what they are
computed from. The forward inputs are the analysts' consensus at each
period's close, from the forward bases the estimates publish
(:mod:`filings.ratios.forward`). Per-share figures and share counts are put on today's share count
by the splits the splits pipeline publishes (``stock_splits``), with the
splits the price provider alone lists before the company's first fiscal
period, and so are the market inputs' closes and dividends, read from the
prices pipeline's period closes and the listing's actions, per share the
statements count and in their currency by the stored USD rates.
"""

from __future__ import annotations

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of
from filings.core.pipelines import Pipeline, Stage
from filings.core.schemas import (
    PERIOD_RATIOS,
    RATIO_INPUT_SOURCES,
    RATIO_INPUTS,
    VALUATION_BASES,
)
from filings.market.prices.periods import YEAR, fiscal_periods, releases
from filings.splits.listing import (
    PriceSplit,
    first_period_end,
    last_filing_date,
    valuation_splits,
)

from .forward import forward_figures
from .inputs import (
    Split,
    frame,
    next_quarter_ends,
    not_applying,
    own_filing_days,
    readers,
    release_days,
    release_prints,
    resolve,
    sources_of,
    splits_of,
)
from .market import (
    Rates,
    first_listing,
    listing_of,
    market_figures,
    own_rows,
    provider_splits,
    reporting_currencies,
    units_of,
)
from .period_ratios import compute
from .valuation import Listing, valuation_bases

#: The currency of a listing ``raw.price_series`` states none for: the
#: daily query's (``_listing`` in filings/db/ratios.py) and the price
#: ingest's (``store_listing_rates``).
LISTED_DEFAULT = "USD"


def _listing_splits(data: CompanyData) -> list[PriceSplit]:
    """The splits the company's first listing's closes are put on today's
    count by (:func:`valuation_splits`)."""
    filings = data.table("filings")
    return valuation_splits(
        own_rows(
            data.table("price_actions"), first_listing(data.table("period_prices"))
        ),
        data.table("stock_splits"),
        first_period_end(filings),
        last_filing_date(filings),
    )


def _applied_splits(data: CompanyData, listing: list[PriceSplit]) -> list[Split]:
    """The splits per-share figures are put on today's count by: those the
    splits pipeline applies, and those the provider alone lists before the
    first fiscal period (:func:`provider_splits`)."""
    return sorted(
        splits_of(data.table("stock_splits")) + provider_splits(listing),
        key=lambda s: s.effective,
    )


def run_ratio_inputs(data: CompanyData) -> pl.DataFrame:
    """Each input of the company per quarter, trailing twelve months and
    fiscal year, on both bases, with the day its period was published."""
    filings = data.table("filings")
    documents = data.table("source_documents")
    listing_splits = _listing_splits(data)
    calendar = calendar_of(filings)
    quarters = [
        p
        for p in (fiscal_periods(calendar) if calendar is not None else [])
        if p.fiscal_quarter != YEAR
    ]
    resolved = resolve(
        sources_of(data.table("ratio_input_sources"), data.company_id),
        readers(
            data.table("statement_lines"),
            data.table("quarterly_kpis"),
            data.table("yearly_kpis"),
            filings,
            documents,
            next_quarter_ends(
                [(p.fiscal_year, p.fiscal_quarter, p.end) for p in quarters]
            ),
        ),
        _applied_splits(data, listing_splits),
    )
    prices = data.table("period_prices")
    listing = first_listing(prices)
    series = data.table("price_series")
    symbol, currency = listing_of(data.table("tickers"), series, listing)
    resolved.update(
        market_figures(
            own_rows(prices, listing),
            own_rows(data.table("price_actions"), listing),
            listing_splits,
            symbol,
            # A listing of no stated currency trades in dollars, as the
            # daily query and the rates the price ingest stores read it.
            currency or LISTED_DEFAULT,
            resolved.get("shares_outstanding", {}),
            reporting_currencies(resolved),
            Rates(data.table("usd_exchange_rates")),
            units_of(series, listing),
        )
    )
    resolved.update(
        forward_figures(
            own_rows(prices, listing),
            own_rows(data.table("forward_bases"), listing),
            listing_splits,
            symbol,
            currency or LISTED_DEFAULT,
            reporting_currencies(resolved),
            Rates(data.table("usd_exchange_rates")),
            units_of(series, listing),
        )
    )
    released = {
        key: day
        for key, (day, _) in releases(
            quarters,
            release_days(documents),
            release_prints(data.table("document_cells"), documents),
        ).items()
    }
    return frame(
        data.company_id,
        resolved,
        released,
        own_filing_days(filings),
        RATIO_INPUTS.schema,
    )


def run_period_ratios(data: CompanyData) -> pl.DataFrame:
    """Every ratio of the catalog per quarter, trailing twelve months and
    year, on both bases, from the company's inputs."""
    return compute(
        data.company_id,
        data.table("ratio_inputs"),
        PERIOD_RATIOS.schema,
        not_applying(data.table("ratio_input_sources"), data.company_id),
    )


def run_valuation_bases(data: CompanyData) -> pl.DataFrame:
    """What each priced listing's daily market ratios divide by, from each
    day a base changes, as known and restated."""
    series = data.table("price_series")
    return valuation_bases(
        data.company_id,
        data.table("ratio_inputs"),
        data.table("year_to_date_lines"),
        sources_of(data.table("ratio_input_sources"), data.company_id),
        _applied_splits(data, _listing_splits(data)),
        [
            Listing(
                r["ticker_id"],
                r["currency"].upper() if r["currency"] else LISTED_DEFAULT,
                r["first_bar_date"],
                units_of(series, r["ticker_id"]),
            )
            for r in series.iter_rows(named=True)
        ],
        data.table("price_actions"),
        data.table("stock_splits"),
        first_period_end(data.table("filings")),
        VALUATION_BASES.schema,
        last_filing_date(data.table("filings")),
        Rates(data.table("usd_exchange_rates")),
    )


RATIOS = Pipeline(
    "ratios",
    (
        Stage(
            "ratio_inputs",
            RATIO_INPUTS,
            (
                "statement_lines",
                "quarterly_kpis",
                "yearly_kpis",
                "filings",
                "source_documents",
                "document_cells",
                "stock_splits",
                "tickers",
                "price_series",
                "price_actions",
                "period_prices",
                "usd_exchange_rates",
                "forward_bases",
            ),
            run_ratio_inputs,
        ),
        Stage("period_ratios", PERIOD_RATIOS, ("ratio_inputs",), run_period_ratios),
        Stage(
            "valuation_bases",
            VALUATION_BASES,
            (
                "ratio_inputs",
                "year_to_date_lines",
                "stock_splits",
                "filings",
                "price_series",
                "price_actions",
                "period_prices",
                "usd_exchange_rates",
            ),
            run_valuation_bases,
        ),
    ),
    config=(RATIO_INPUT_SOURCES,),
    follows=("financials", "kpi", "splits", "prices", "estimates"),
)
