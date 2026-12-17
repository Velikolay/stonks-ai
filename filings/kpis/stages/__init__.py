"""KPI stages: document cells and accepted extracted facts to KPI series.

``kpi_facts_normalized`` maps each table cell of a source document to a KPI
through ``kpi_mappings``, places its column in the company's fiscal calendar,
and keeps the first print of every period (later prints are duplicates).
``quarterly_kpis``, ``half_yearly_kpis`` and ``yearly_kpis`` derive the
missing periods by the KPI's aggregation, and ``kpi_guidance`` lines up each
guidance issue with the result it guided.

Every row carries the URL of the document that prints it and the text that
prints it, so any value can be checked against its source.
"""

from filings.core import schemas as s
from filings.core.pipelines import Pipeline, Stage

from . import guidance, normalized, periods

KPIS = Pipeline(
    "kpi",
    (
        Stage(
            "kpi_facts_normalized",
            s.KPI_FACTS_NORMALIZED,
            (
                "document_cells",
                "source_documents",
                "filings",
                "standard_lines",
                "segment_lines",
                "member_renames",
                "companies",
            ),
            normalized.run,
        ),
        Stage(
            "quarterly_kpis",
            s.QUARTERLY_KPIS,
            ("kpi_facts_normalized", "filings"),
            periods.run_quarterly,
        ),
        Stage(
            "half_yearly_kpis",
            s.HALF_YEARLY_KPIS,
            ("kpi_facts_normalized", "quarterly_kpis", "filings"),
            periods.run_half_yearly,
        ),
        Stage(
            "yearly_kpis",
            s.YEARLY_KPIS,
            ("kpi_facts_normalized", "quarterly_kpis", "filings"),
            periods.run_yearly,
        ),
        Stage(
            "kpi_guidance",
            s.KPI_GUIDANCE,
            (
                "document_cells",
                "source_documents",
                "filings",
                "kpi_facts_normalized",
                "quarterly_kpis",
                "yearly_kpis",
                "member_renames",
                "companies",
            ),
            guidance.run,
        ),
    ),
    config=(s.KPI_DEFINITIONS, s.KPI_MAPPINGS, s.KPI_PROSE_FACTS, s.KPI_MANUAL_FACTS),
    publishes=("quarterly_kpis", "half_yearly_kpis", "yearly_kpis", "kpi_guidance"),
)
