"""The ``ratios`` pipeline's record: its stages, in order, and the config
they read (docs/ratios.md, section 8): the inputs, then the ratios
computed from them.

It follows the statements, the KPIs and the splits: a refresh that
selects a stage of any of them runs this group after them
(``Pipeline.follows``), so its tables never lag what they are computed
from. Per-share figures and share counts are put on today's share count
by the splits the splits pipeline publishes (``stock_splits``).
"""

from __future__ import annotations

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of
from filings.core.pipelines import Pipeline, Stage
from filings.core.schemas import PERIOD_RATIOS, RATIO_INPUT_SOURCES, RATIO_INPUTS
from filings.market.prices.periods import YEAR, fiscal_periods, releases

from .inputs import (
    frame,
    next_quarter_ends,
    own_filing_days,
    readers,
    release_days,
    resolve,
    sources_of,
    splits_of,
)
from .period_ratios import compute


def run_ratio_inputs(data: CompanyData) -> pl.DataFrame:
    """Each input of the company per quarter, trailing twelve months and
    fiscal year, on both bases, with the day its period was published."""
    filings = data.table("filings")
    documents = data.table("source_documents")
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
        splits_of(data.table("stock_splits")),
    )
    released = {
        key: day
        for key, (day, _) in releases(quarters, release_days(documents)).items()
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
    return compute(data.company_id, data.table("ratio_inputs"), PERIOD_RATIOS.schema)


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
                "stock_splits",
            ),
            run_ratio_inputs,
        ),
        Stage("period_ratios", PERIOD_RATIOS, ("ratio_inputs",), run_period_ratios),
    ),
    config=(RATIO_INPUT_SOURCES,),
    follows=("financials", "kpi", "splits"),
)
