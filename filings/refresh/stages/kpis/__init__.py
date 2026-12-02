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
