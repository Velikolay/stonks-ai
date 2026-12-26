"""Ratios and derived metrics from the statements, the KPIs and prices
(docs/ratios.md).

The ``ratios`` pipeline reads what the other pipelines publish, never their
tables: the statements' ``statement_lines``, the KPI series. Its first stage,
``ratio_inputs``, resolves each input (revenue, total debt, cash) per period
by the lines ``ratio-input-sources.csv`` names (:mod:`.inputs`); the
catalog of inputs is :mod:`.catalog`.
"""
