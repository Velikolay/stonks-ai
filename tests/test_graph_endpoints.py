"""Entity graph endpoint: one company's nodes with their names, and edges."""

from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import graph

COMPANY, SEGMENT, METRIC = 9007199254740993, 11, 12


def _node(id, kind, name, **more):
    return dict(
        id=id,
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
                node_id=COMPANY,
                name="MOODYS CORP /DE/",
                source="registrant",
                valid_from=date(2000, 10, 1),
                valid_to=None,
            ),
            dict(
                node_id=SEGMENT,
                name="MIS",
                source="filed_label",
                valid_from=None,
                valid_to=None,
            ),
        ],
        edges=[
            dict(
                id=21,
                subject_id=COMPANY,
                predicate="has_segment",
                object_id=SEGMENT,
                first_year=2008,
                last_year=2025,
                source="statements",
                basis="revenue on ...",
            ),
            dict(
                id=22,
                subject_id=METRIC,
                predicate="measures",
                object_id=SEGMENT,
                first_year=2008,
                last_year=2025,
                source="kpis",
                basis="KPI series revenue",
            ),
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
    db.graph.get_graph.assert_awaited_once_with(16)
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
    assert [e["predicate"] for e in body["edges"]] == ["has_segment", "measures"]
    assert body["edges"][0]["subject"] == str(COMPANY)


def test_kinds_keep_those_nodes_and_the_edges_between_them():
    client, _ = _client()
    body = client.get(
        "/graph/", params={"ticker": "MCO", "kinds": "company,segment"}
    ).json()
    assert [n["kind"] for n in body["nodes"]] == ["company", "segment"]
    assert [e["predicate"] for e in body["edges"]] == ["has_segment"]


def test_an_unknown_ticker_is_not_found():
    client, db = _client()
    db.companies.get_company_by_ticker.return_value = None
    assert client.get("/graph/", params={"ticker": "ZZZZ"}).status_code == 404
