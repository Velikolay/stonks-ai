"""Entity graph endpoint: one company's nodes with their names, its edges
and their evidence, and the other companies' nodes its edges name."""

from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import graph

COMPANY, SEGMENT, METRIC, SPGI, HUAWEI = 9007199254740993, 11, 12, 13, 14


def _node(id, kind, name, **more):
    return dict(
        id=id,
        company_id=more.pop("company_id", 16),
        kind=kind,
        name=name,
        axis=more.pop("axis", ""),
        member=more.pop("member", ""),
        metric=more.pop("metric", None),
        unit=None,
        category=None,
        is_reporting_segment=more.pop("is_reporting_segment", False),
        sic=more.pop("sic", None),
        sic_description=None,
        first_year=2020,
        last_year=2024,
        source=more.pop("source", "statements"),
        ref=more.pop("ref", ""),
    )


def _edge(id, subject, predicate, object_, source="statements", company_id=16):
    return dict(
        id=id,
        company_id=company_id,
        subject_id=subject,
        predicate=predicate,
        object_id=object_,
        first_year=2008,
        last_year=2025,
        source=source,
        basis="...",
    )


def _client():
    rows = dict(
        nodes=[
            _node(
                COMPANY, "company", "Moody's Corporation", sic="7320", source="filings"
            ),
            _node(
                SEGMENT,
                "segment",
                "Moody's Investors Service",
                axis="Business Segment",
                member="Moody's Investors Service",
                is_reporting_segment=True,
            ),
            _node(METRIC, "metric", "Revenue: MIS", metric="revenue", source="kpis"),
        ],
        names=[
            dict(
                company_id=16,
                node_id=COMPANY,
                name="MOODYS CORP /DE/",
                source="registrant",
                valid_from=date(2000, 10, 1),
                valid_to=None,
            ),
            dict(
                company_id=16,
                node_id=SEGMENT,
                name="MIS",
                source="filed_label",
                valid_from=None,
                valid_to=None,
            ),
        ],
        edges=[
            _edge(21, COMPANY, "has_segment", SEGMENT),
            _edge(22, METRIC, "measures", SEGMENT, "kpis"),
            _edge(23, COMPANY, "benchmarks_against", SPGI, "mentions"),
        ],
        linked_nodes=[
            _node(SPGI, "company", "S&P Global Inc.", company_id=13, source="filings")
        ],
        evidence=[
            dict(
                company_id=16,
                edge_id=23,
                mention_key="k",
                source_url="https://www.sec.gov/mco-def14a.htm#compensation",
                document_type="proxy",
                published_date=date(2026, 3, 4),
                fiscal_year=2025,
                quote="For 2025, the peer companies were: … S&P Global Inc.",
                method="rule:peer-group",
            )
        ],
    )
    db = SimpleNamespace(
        companies=SimpleNamespace(
            get_company_by_ticker=AsyncMock(return_value=SimpleNamespace(id=16))
        ),
        graph=SimpleNamespace(get_graph=AsyncMock(return_value=rows)),
    )
    graph.set_filings_db(db)
    app = FastAPI()
    app.include_router(graph.router)
    return TestClient(app), db


def test_the_graph_serves_each_node_with_its_names_and_ids_as_text():
    client, db = _client()
    response = client.get("/graph/", params={"ticker": "mco"})
    assert response.status_code == 200
    db.graph.get_graph.assert_awaited_once_with(16, incoming=False)
    body = response.json()
    assert (body["ticker"], body["company_id"]) == ("MCO", 16)
    company = body["nodes"][0]
    # A 64-bit id is text, which JavaScript reads without losing digits.
    assert company["id"] == str(COMPANY)
    assert company["names"] == [
        {
            "name": "MOODYS CORP /DE/",
            "source": "registrant",
            "valid_from": "2000-10-01",
            "valid_to": None,
        }
    ]
    assert [e["predicate"] for e in body["edges"]] == [
        "has_segment",
        "measures",
        "benchmarks_against",
    ]
    assert body["edges"][0]["subject"] == str(COMPANY)
    assert body["edges"][0]["evidence"] == []


def test_a_peer_that_is_another_company_comes_with_its_node_and_quote():
    client, _ = _client()
    body = client.get("/graph/", params={"ticker": "MCO"}).json()
    peer = next(n for n in body["nodes"] if n["id"] == str(SPGI))
    assert (peer["company_id"], peer["kind"], peer["name"]) == (
        13,
        "company",
        "S&P Global Inc.",
    )
    [edge] = [e for e in body["edges"] if e["predicate"] == "benchmarks_against"]
    [evidence] = edge["evidence"]
    assert evidence["method"] == "rule:peer-group"
    assert evidence["published_date"] == "2026-03-04"
    assert evidence["source_link"].startswith(evidence["source_url"].split("#")[0])


def test_incoming_asks_for_the_edges_that_name_the_company():
    client, db = _client()
    client.get("/graph/", params={"ticker": "MCO", "incoming": "true"})
    db.graph.get_graph.assert_awaited_once_with(16, incoming=True)


def test_kinds_keep_those_nodes_and_the_edges_between_them():
    client, _ = _client()
    body = client.get(
        "/graph/", params={"ticker": "MCO", "kinds": "company,segment"}
    ).json()
    # The peer's company node is a company too, so its edge stays.
    assert [n["kind"] for n in body["nodes"]] == ["company", "segment", "company"]
    assert [e["predicate"] for e in body["edges"]] == [
        "has_segment",
        "benchmarks_against",
    ]


def test_an_unknown_ticker_is_not_found():
    client, db = _client()
    db.companies.get_company_by_ticker.return_value = None
    assert client.get("/graph/", params={"ticker": "ZZZZ"}).status_code == 404
