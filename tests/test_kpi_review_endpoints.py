"""KPI review endpoints: listing proposals and deciding them."""

from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import kpi_review


@pytest.fixture
def client():
    db = SimpleNamespace(
        companies=SimpleNamespace(
            get_company_by_ticker=AsyncMock(return_value=SimpleNamespace(id=7))
        ),
        kpi_review=SimpleNamespace(
            facts=AsyncMock(
                return_value=[
                    {
                        "id": 1,
                        "fact_key": "0123456789abcdef0123456789abcdef",
                        "kpi": "revenue",
                        "label": "Revenue",
                        "unit": "usd",
                        "kind": "guidance",
                        "fiscal_year": 2026,
                        "fiscal_quarter": 2,
                        "period_months": None,
                        "value": None,
                        "low": Decimal("10.5"),
                        "high": Decimal("11"),
                        "issued_date": date(2026, 4, 28),
                        "document_type": "release",
                        "source_url": "https://sec.gov/x.htm",
                        "quote": "Revenue of $10.5 to $11 billion.",
                        "status": "proposed",
                        "decided_by": None,
                        "reason": None,
                        "method": "llm",
                    }
                ]
            ),
            decide=AsyncMock(return_value=1),
        ),
    )
    kpi_review.set_filings_db(db)
    app = FastAPI()
    app.include_router(kpi_review.router)
    return TestClient(app), db


def test_proposals_are_listed_with_a_link_to_their_sentence(client):
    http, db = client
    response = http.get("/admin/kpi-review/", params={"ticker": "nflx"})
    assert response.status_code == 200
    (fact,) = response.json()
    assert fact["low"] == 10.5 and fact["issued_date"] == "2026-04-28"
    assert fact["source_link"].startswith("https://sec.gov/x.htm#:~:text=")
    db.kpi_review.facts.assert_awaited_with(7, "proposed", None, None)


def test_all_statuses_are_listed_in_one_call_for_the_review_filter(client):
    http, db = client
    response = http.get(
        "/admin/kpi-review/", params={"ticker": "NFLX", "status": "all"}
    )
    assert response.status_code == 200
    db.kpi_review.facts.assert_awaited_with(7, None, None, None)
    assert (
        http.get(
            "/admin/kpi-review/", params={"ticker": "NFLX", "status": "maybe"}
        ).status_code
        == 422
    )


def test_a_decision_sets_the_status_of_that_company_s_facts(client):
    http, db = client
    response = http.post(
        "/admin/kpi-review/decide",
        params={"ticker": "NFLX"},
        json={"ids": [1, 2], "status": "accepted"},
    )
    assert response.json() == {"updated": 1}
    db.kpi_review.decide.assert_awaited_with(
        7, [1, 2], "accepted", decided_by="reader", reason=""
    )


def test_a_rejection_carries_its_reason_and_an_unknown_reason_is_refused(client):
    http, db = client
    response = http.post(
        "/admin/kpi-review/decide",
        params={"ticker": "NFLX"},
        json={"ids": [1], "status": "rejected", "reason": "part"},
    )
    assert response.status_code == 200
    db.kpi_review.decide.assert_awaited_with(
        7, [1], "rejected", decided_by="reader", reason="part"
    )
    unknown = http.post(
        "/admin/kpi-review/decide",
        params={"ticker": "NFLX"},
        json={"ids": [1], "status": "rejected", "reason": "looks odd"},
    )
    assert unknown.status_code == 422
