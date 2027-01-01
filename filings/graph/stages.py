"""The ``graph`` pipeline: one company's nodes, names and edges.

- ``graph_mentions``: the relations its documents state that a reader or a
  rule accepted, each with the entity or activity it names
  (:mod:`filings.graph.mentions`).
- ``graph_nodes``: the company, its segments, product lines and regions,
  its KPI series, and the entities and activities its mentions name
  (:mod:`filings.graph.nodes`).
- ``graph_names``: every name a node goes by (:mod:`filings.graph.names`).
- ``graph_edges``: what holds between them (:mod:`filings.graph.edges`).
- ``graph_edge_evidence``: the mentions behind each relation they state.

It reads the statements only as they publish them (``segment_members``,
``revenue_breakdowns``, ``member_renames``), the KPI tables, the
registrants and identifiers ``make entities-ingest`` stores, and the
accepted mentions with the entity, alias and activity CSVs, so it follows
the statements and the KPIs: a refresh that runs either runs it after
them. A failure leaves its tables as they were and the other groups
written.
"""

from __future__ import annotations

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.pipelines import Pipeline, Stage
from filings.core.schemas import (
    ACTIVITIES,
    ENTITIES,
    ENTITY_ALIASES,
    GRAPH_EDGE_EVIDENCE,
    GRAPH_EDGES,
    GRAPH_MENTIONS,
    GRAPH_NAMES,
    GRAPH_NODES,
    RELATIONSHIP_MENTIONS,
)

from .edges import edge_evidence, edges
from .mentions import graph_mentions
from .names import names
from .nodes import kpi_series, nodes

#: The KPI tables a series is read from.
KPI_TABLES = ("quarterly_kpis", "half_yearly_kpis", "yearly_kpis")


def run_graph_mentions(data: CompanyData) -> pl.DataFrame:
    return graph_mentions(
        data.company_id,
        data.table("relationship_mentions"),
        data.table("entity_identifiers"),
        data.table("entities"),
        data.table("entity_aliases"),
        data.table("activities"),
    )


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
        data.table("graph_mentions"),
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
        data.table("graph_mentions"),
    )


def run_graph_edges(data: CompanyData) -> pl.DataFrame:
    return edges(
        data.company_id,
        data.table("graph_nodes"),
        data.table("graph_names"),
        data.table("segment_members"),
        data.table("revenue_breakdowns"),
        data.table("graph_mentions"),
    )


def run_graph_edge_evidence(data: CompanyData) -> pl.DataFrame:
    return edge_evidence(
        data.company_id,
        data.table("graph_mentions"),
        data.table("graph_nodes"),
        data.table("graph_names"),
    )


GRAPH = Pipeline(
    "graph",
    (
        Stage(
            "graph_mentions",
            GRAPH_MENTIONS,
            ("entity_identifiers",),
            run_graph_mentions,
        ),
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
                "graph_mentions",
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
                "graph_mentions",
            ),
            run_graph_names,
        ),
        Stage(
            "graph_edges",
            GRAPH_EDGES,
            (
                "graph_nodes",
                "graph_names",
                "segment_members",
                "revenue_breakdowns",
                "graph_mentions",
            ),
            run_graph_edges,
        ),
        Stage(
            "graph_edge_evidence",
            GRAPH_EDGE_EVIDENCE,
            ("graph_mentions", "graph_nodes", "graph_names"),
            run_graph_edge_evidence,
        ),
    ),
    config=(RELATIONSHIP_MENTIONS, ENTITIES, ENTITY_ALIASES, ACTIVITIES),
    publishes=("graph_nodes", "graph_names", "graph_edges", "graph_edge_evidence"),
    follows=("financials", "kpi"),
)
