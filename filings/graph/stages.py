"""The ``graph`` pipeline: one company's nodes, names and edges.

- ``graph_nodes``: the company, its segments, product lines and regions,
  and its KPI series (:mod:`filings.graph.nodes`).
- ``graph_names``: every name a node goes by (:mod:`filings.graph.names`).
- ``graph_edges``: what holds between them (:mod:`filings.graph.edges`).

It reads the statements only as they publish them (``segment_members``,
``revenue_breakdowns``, ``member_renames``), the KPI tables, and the
registrants ``make entities-ingest`` stores, so it follows the statements
and the KPIs: a refresh that runs either runs it after them. A failure
leaves its tables as they were and the other groups written.
"""

from __future__ import annotations

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.pipelines import Pipeline, Stage
from filings.core.schemas import GRAPH_EDGES, GRAPH_NAMES, GRAPH_NODES

from .edges import edges
from .names import names
from .nodes import kpi_series, nodes

#: The KPI tables a series is read from.
KPI_TABLES = ("quarterly_kpis", "half_yearly_kpis", "yearly_kpis")


def run_graph_nodes(data: CompanyData) -> pl.DataFrame:
    return nodes(
        data.company_id,
        data.table("companies"),
        data.table("filings"),
        data.table("filing_entities"),
        data.table("registrants"),
        data.table("segment_members"),
        data.table("revenue_breakdowns"),
        data.table("member_renames"),
        kpi_series(*(data.table(t) for t in KPI_TABLES)),
    )


def run_graph_names(data: CompanyData) -> pl.DataFrame:
    return names(
        data.company_id,
        data.table("graph_nodes"),
        data.table("companies"),
        data.table("filings"),
        data.table("filing_entities"),
        data.table("registrant_names"),
        data.table("member_renames"),
    )


def run_graph_edges(data: CompanyData) -> pl.DataFrame:
    return edges(
        data.company_id,
        data.table("graph_nodes"),
        data.table("graph_names"),
        data.table("segment_members"),
        data.table("revenue_breakdowns"),
    )


GRAPH = Pipeline(
    "graph",
    (
        Stage(
            "graph_nodes",
            GRAPH_NODES,
            (
                "companies",
                "filings",
                "filing_entities",
                "registrants",
                "segment_members",
                "revenue_breakdowns",
                "member_renames",
                *KPI_TABLES,
            ),
            run_graph_nodes,
        ),
        Stage(
            "graph_names",
            GRAPH_NAMES,
            (
                "graph_nodes",
                "companies",
                "filings",
                "filing_entities",
                "registrant_names",
                "member_renames",
            ),
            run_graph_names,
        ),
        Stage(
            "graph_edges",
            GRAPH_EDGES,
            ("graph_nodes", "graph_names", "segment_members", "revenue_breakdowns"),
            run_graph_edges,
        ),
    ),
    config=(),
    publishes=("graph_nodes", "graph_names", "graph_edges"),
    follows=("financials", "kpi"),
)
