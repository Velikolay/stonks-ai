"""The statements pipeline: raw XBRL facts to the financial statement tables.

Its stages run in the order :data:`STATEMENTS` lists them, each reading the
tables before it. The KPI and splits pipelines read none of its tables but
``filing_splits`` and the frames ``filings.refresh.published`` builds.
"""

from filings.core import schemas as s
from filings.core.pipelines import Pipeline, Stage

from . import (
    concept_normalization,
    dimension_breakdowns,
    dimension_normalization,
    facts_normalized,
    facts_overridden,
    hierarchy_normalization,
    quarterly,
    splits,
    yearly,
)

STATEMENTS = Pipeline(
    "financials",
    (
        Stage(
            "facts_overridden",
            s.FINANCIAL_FACTS_OVERRIDDEN,
            ("financial_facts", "filings"),
            facts_overridden.run,
        ),
        Stage(
            "concept_normalization",
            s.CONCEPT_NORMALIZATION,
            (
                "financial_facts",
                "financial_fact_dimensions",
                "financial_facts_overridden",
            ),
            concept_normalization.run,
        ),
        Stage(
            "hierarchy_normalization",
            s.HIERARCHY_NORMALIZATION,
            ("concept_normalization",),
            hierarchy_normalization.run,
        ),
        Stage(
            "dimension_normalization",
            s.DIMENSION_NORMALIZATION,
            (
                "financial_facts",
                "financial_fact_dimensions",
                "financial_facts_overridden",
                "concept_normalization",
            ),
            dimension_normalization.run,
        ),
        Stage(
            "facts_normalized",
            s.FINANCIAL_FACTS_NORMALIZED,
            (
                "financial_facts",
                "financial_fact_dimensions",
                "filings",
                "financial_facts_overridden",
                "concept_normalization",
                "hierarchy_normalization",
                "dimension_normalization",
            ),
            facts_normalized.run,
        ),
        Stage(
            "dimension_breakdowns",
            s.DIMENSION_BREAKDOWNS,
            ("financial_facts_normalized", "filings", "financial_fact_dimensions"),
            dimension_breakdowns.run,
        ),
        Stage(
            "filing_splits",
            s.FILING_SPLITS,
            ("financial_facts", "filings"),
            splits.run_filing_splits,
        ),
        Stage(
            "quarterly_financials",
            s.QUARTERLY_FINANCIALS,
            (
                "financial_facts_normalized",
                "filings",
                "dimension_breakdowns",
                "filing_splits",
                # The Q4 EPS a 10-K tagged, from EDGAR's company facts: the
                # statements' one documents input (AGENTS.md).
                "source_documents",
                "document_cells",
            ),
            quarterly.run,
        ),
        Stage(
            "yearly_financials",
            s.YEARLY_FINANCIALS,
            ("financial_facts_normalized", "filings"),
            yearly.run,
        ),
    ),
    config=(
        s.FINANCIAL_FACTS_OVERRIDES,
        s.CONCEPT_NORMALIZATION_OVERRIDES,
        s.DIMENSION_NORMALIZATION_OVERRIDES,
        s.DIMENSION_BREAKDOWN_OVERRIDES,
        s.FINANCIAL_REWRITES,
        s.STOCK_SPLIT_OVERRIDES,
    ),
    publishes=(
        "filing_splits",
        "standard_lines",
        "segment_lines",
        "segment_members",
        "member_renames",
        "revenue_breakdowns",
        "statement_lines",
        "year_to_date_lines",
    ),
    isolated=False,
)
