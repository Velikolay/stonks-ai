"""The graph the API reads: a company's nodes and edges, the other
onboarded companies its edges name, the edges that name it, and evidence."""

from datetime import date

import pytest
from sqlalchemy import text

NVIDIA, AMD, HUAWEI, DATA_CENTER = 101, 102, 103, 104


def _node(conn, company_id, id, kind, name, source="filings", ref=""):
    conn.execute(
        text(
            "INSERT INTO derived.graph_nodes (id, company_id, kind, name, source, ref) "
            "VALUES (:id, :company_id, :kind, :name, :source, :ref)"
        ),
        dict(
            id=id, company_id=company_id, kind=kind, name=name, source=source, ref=ref
        ),
    )


def _edge(conn, id, company_id, subject, predicate, object_):
    conn.execute(
        text(
            "INSERT INTO derived.graph_edges (id, company_id, subject_id, predicate, "
            "object_id, first_year, last_year, source, basis) VALUES (:id, :company_id, "
            ":subject, :predicate, :object, 2025, 2025, 'mentions', 'named')"
        ),
        dict(
            id=id,
            company_id=company_id,
            subject=subject,
            predicate=predicate,
            object=object_,
        ),
    )
    conn.execute(
        text(
            "INSERT INTO derived.graph_edge_evidence (company_id, edge_id, mention_key, "
            "source_url, document_type, published_date, fiscal_year, quote, method) "
            "VALUES (:company_id, :id, :key, 'https://x/10k.htm#business', 'business', "
            ":day, 2025, 'We compete with them.', 'llm:m:1')"
        ),
        dict(company_id=company_id, id=id, key=f"k{id}", day=date(2026, 2, 4)),
    )


@pytest.fixture
def graphs(test_engine):
    with test_engine.begin() as conn:
        _node(conn, 8, NVIDIA, "company", "NVIDIA Corporation")
        _node(conn, 8, HUAWEI, "entity", "Huawei", "mentions", "huawei")
        _node(conn, 10, AMD, "company", "Advanced Micro Devices, Inc.")
        _node(conn, 10, DATA_CENTER, "segment", "Data Center", "statements")
        _edge(conn, 1, 8, NVIDIA, "competes_with", AMD)
        _edge(conn, 2, 8, NVIDIA, "competes_with", HUAWEI)
        _edge(conn, 3, 10, DATA_CENTER, "competes_with", NVIDIA)
    return test_engine


@pytest.mark.asyncio
async def test_an_edge_to_another_company_brings_its_node(db, graphs):
    graph = await db.graph.get_graph(8)
    assert [n["name"] for n in graph["nodes"]] == ["NVIDIA Corporation", "Huawei"]
    assert [(n["company_id"], n["name"]) for n in graph["linked_nodes"]] == [
        (10, "Advanced Micro Devices, Inc.")
    ]
    assert [e["id"] for e in graph["edges"]] == [1, 2]
    assert [(e["edge_id"], e["quote"]) for e in graph["evidence"]] == [
        (1, "We compete with them."),
        (2, "We compete with them."),
    ]


@pytest.mark.asyncio
async def test_incoming_edges_come_with_their_subjects(db, graphs):
    assert [e["id"] for e in (await db.graph.get_graph(8))["edges"]] == [1, 2]
    graph = await db.graph.get_graph(8, incoming=True)
    assert [e["id"] for e in graph["edges"]] == [1, 2, 3]
    assert [(n["company_id"], n["name"]) for n in graph["linked_nodes"]] == [
        (10, "Advanced Micro Devices, Inc."),
        (10, "Data Center"),
    ]
    assert [e["edge_id"] for e in graph["evidence"]] == [1, 2, 3]
