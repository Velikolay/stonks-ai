"""Data issue endpoints: one report format for statements, segments and KPIs."""

from datetime import datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import issues


def _stored(**fields):
    row = {
        "id": 1,
        "company_id": 7,
        "area": "kpi",
        "issue_type": "bad_value",
        "statement": "",
        "metric": "total_memberships",
        "axis": "",
        "member": "",
        "kind": "guidance",
        "granularity": "quarterly",
        "fiscal_year": 2018,
        "fiscal_quarter": 3,
        "period_end": None,
        "value": Decimal("58.03"),
        "expected_value": None,
        "source_kind": "table",
        "source_url": "",
        "source_quote": "Total Memberships | Q3'18 Forecast | 58.03",
        "source_ref": "",
        "note": "",
        "detected_by": "reader",
        "status": "open",
        "cause": None,
        "resolution": "",
        "fix_ref": "",
        "created_at": datetime(2026, 12, 6, tzinfo=timezone.utc),
        "resolved_at": None,
    }
    return {**row, **fields}


@pytest.fixture
def client():
    db = SimpleNamespace(
        companies=SimpleNamespace(
            get_company_by_ticker=AsyncMock(return_value=SimpleNamespace(id=7))
        ),
        issues=SimpleNamespace(
            list=AsyncMock(return_value=[_stored()]),
            report=AsyncMock(return_value=_stored()),
            set_status=AsyncMock(return_value=_stored(status="resolved")),
        ),
    )
    issues.set_filings_db(db)
    app = FastAPI()
    app.include_router(issues.router)
    return TestClient(app), db


def test_a_report_is_stored_for_the_ticker_s_company(client):
    http, db = client
    response = http.post(
        "/admin/issues/",
        params={"ticker": "nflx"},
        json={
            "area": "kpi",
            "issue_type": "bad_value",
            "metric": "total_memberships",
            "kind": "guidance",
            "granularity": "quarterly",
            "fiscal_year": 2018,
            "fiscal_quarter": 3,
            "value": 58.03,
            "source_kind": "table",
            "source_quote": "Total Memberships | Q3'18 Forecast | 58.03",
            "detected_by": "reader",
        },
    )
    assert response.status_code == 200
    assert response.json()["value"] == 58.03
    company_id, report = db.issues.report.await_args.args
    assert company_id == 7 and report["metric"] == "total_memberships"
    # What the reader saw is stored with the issue, not looked up later.
    assert report["source_kind"] == "table" and "58.03" in report["source_quote"]


def test_a_statement_line_uses_the_same_format(client):
    http, db = client
    response = http.post(
        "/admin/issues/",
        params={"ticker": "MSFT"},
        json={
            "area": "segment",
            "issue_type": "gap",
            "statement": "Income Statement",
            "metric": "Revenue",
            "axis": "Product",
            "member": "Gaming",
            "granularity": "quarterly",
            "fiscal_year": 2014,
            "fiscal_quarter": 2,
            "period_end": "2013-12-31",
            "source_kind": "xbrl",
            "source_ref": "0001193125-14-017910 us-gaap:Revenues 2013-12-31",
        },
    )
    assert response.status_code == 200
    report = db.issues.report.await_args.args[1]
    assert report["member"] == "Gaming" and str(report["period_end"]) == "2013-12-31"


def test_a_report_must_say_what_it_is_about(client):
    http, _ = client
    for body in (
        {"area": "kpi", "issue_type": "missing"},
        {"area": "statement", "issue_type": "bad_value"},
        {"area": "kpi", "issue_type": "gap", "metric": "x", "granularity": "monthly"},
        {"area": "kpi", "issue_type": "gap", "metric": "x", "source_kind": "pdf"},
    ):
        response = http.post("/admin/issues/", params={"ticker": "NFLX"}, json=body)
        assert response.status_code == 422, body


def test_issues_are_listed_and_closed_with_a_resolution(client):
    http, db = client
    listed = http.get("/admin/issues/", params={"ticker": "NFLX", "status": "open"})
    assert [i["id"] for i in listed.json()] == [1]
    db.issues.list.assert_awaited_with(7, "open", None)
    closed = http.post(
        "/admin/issues/1/status",
        params={"ticker": "NFLX"},
        json={
            "status": "resolved",
            "cause": "parser",
            "resolution": "section path kept for rows under a blank line",
            "fix_ref": "PARSER_VERSION 14",
        },
    )
    assert closed.json()["status"] == "resolved"
    db.issues.set_status.assert_awaited_with(
        7,
        1,
        "resolved",
        "section path kept for rows under a blank line",
        "parser",
        "PARSER_VERSION 14",
    )
    unknown_cause = http.post(
        "/admin/issues/1/status",
        params={"ticker": "NFLX"},
        json={"status": "resolved", "cause": "gremlins"},
    )
    assert unknown_cause.status_code == 422
    db.issues.set_status.return_value = None
    missing = http.post(
        "/admin/issues/9/status", params={"ticker": "NFLX"}, json={"status": "open"}
    )
    assert missing.status_code == 404
