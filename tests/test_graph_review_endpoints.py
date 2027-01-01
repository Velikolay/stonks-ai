"""Review of relationship mentions: list, decide, apply."""

from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import graph_review

MENTION = dict(
    id=7,
    mention_key="abc",
    company_id=10,
    predicate="competes_with",
    subject="Data Center",
    object="Nvidia Corporation",
    ticker="",
    detail="CPU and GPU server products",
    source_url="https://www.sec.gov/amd-20251227.htm#business",
    document_type="business",
    published_date=date(2026, 2, 4),
    fiscal_year=2025,
    quote="In the Data Center segment, we compete primarily against Nvidia Corporation.",
    method="llm:m:1",
    status="proposed",
    reason="",
    decided_by=None,
)


def _client():
    db = SimpleNamespace(
        companies=SimpleNamespace(
            get_company_by_ticker=AsyncMock(return_value=SimpleNamespace(id=10))
        ),
        relationship_review=SimpleNamespace(
            mentions=AsyncMock(return_value=[MENTION]),
            decide=AsyncMock(return_value=1),
        ),
        database_url="postgresql://x/y",
    )
    graph_review.set_filings_db(db)
    app = FastAPI()
    app.include_router(graph_review.router)
    return TestClient(app), db


def test_the_proposed_mentions_are_listed_with_a_link_to_their_quote():
    client, db = _client()
    response = client.get("/admin/graph-review/", params={"ticker": "amd"})
    assert response.status_code == 200
    db.relationship_review.mentions.assert_awaited_once_with(10, "proposed", None)
    [row] = response.json()
    assert (row["subject"], row["object"], row["published_date"]) == (
        "Data Center",
        "Nvidia Corporation",
        "2026-02-04",
    )
    assert row["source_link"].startswith("https://www.sec.gov/amd-20251227.htm#")


def test_all_statuses_and_a_predicate_narrow_the_list_and_an_unknown_one_is_refused():
    client, db = _client()
    client.get(
        "/admin/graph-review/",
        params={"ticker": "AMD", "status": "all", "predicate": "engaged_in"},
    )
    db.relationship_review.mentions.assert_awaited_once_with(10, None, "engaged_in")
    bad = client.get(
        "/admin/graph-review/", params={"ticker": "AMD", "predicate": "owns"}
    )
    assert bad.status_code == 422


def test_a_rejection_keeps_its_reason_and_an_accept_drops_one():
    client, db = _client()
    response = client.post(
        "/admin/graph-review/decide",
        params={"ticker": "AMD"},
        json={"ids": [7], "status": "rejected", "reason": "not a competitor"},
    )
    assert response.json() == {"updated": 1}
    db.relationship_review.decide.assert_awaited_once_with(
        10, [7], "rejected", decided_by="reader", reason="not a competitor"
    )
    db.relationship_review.decide.reset_mock()
    client.post(
        "/admin/graph-review/decide",
        params={"ticker": "AMD"},
        json={"ids": [7], "status": "accepted", "reason": "not a competitor"},
    )
    db.relationship_review.decide.assert_awaited_once_with(
        10, [7], "accepted", decided_by="reader", reason=""
    )
    refused = client.post(
        "/admin/graph-review/decide",
        params={"ticker": "AMD"},
        json={"ids": [7], "status": "rejected", "reason": "because"},
    )
    assert refused.status_code == 422


def test_apply_refreshes_the_company_s_graph():
    client, db = _client()
    report = SimpleNamespace(
        failures=[], results=[SimpleNamespace(stage="graph_edges", rows=12)]
    )
    with patch.object(
        graph_review, "refresh_companies", AsyncMock(return_value=report)
    ) as run:
        response = client.post("/admin/graph-review/apply", params={"ticker": "AMD"})
    assert response.json() == {"rows": {"graph_edges": 12}}
    run.assert_awaited_once_with(
        [10], database_url="postgresql://x/y", stages=["graph"], jobs=1
    )


def test_an_unknown_ticker_is_not_found():
    client, db = _client()
    db.companies.get_company_by_ticker.return_value = None
    assert (
        client.get("/admin/graph-review/", params={"ticker": "ZZZZ"}).status_code == 404
    )
