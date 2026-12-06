"""Data issues against the database: reported, closed with what fixed them,
and reopened when the fix did not hold."""

import pytest
from sqlalchemy import text


@pytest.fixture
def company(test_engine):
    with test_engine.begin() as conn:
        conn.execute(text("TRUNCATE review.data_issues RESTART IDENTITY"))
        conn.execute(text("TRUNCATE core.companies RESTART IDENTITY CASCADE"))
        conn.execute(text("INSERT INTO core.companies (name) VALUES ('Netflix')"))
    return 1


@pytest.mark.asyncio
async def test_an_issue_is_closed_with_its_cause_and_reopened_clean(db, company):
    issue = await db.issues.report(
        company,
        {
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
    assert issue["status"] == "open" and issue["source_kind"] == "table"

    closed = await db.issues.set_status(
        company, issue["id"], "resolved", "section path kept", "parser", "v14"
    )
    assert (closed["status"], closed["cause"], closed["fix_ref"]) == (
        "resolved",
        "parser",
        "v14",
    )
    assert closed["resolved_at"] is not None

    # A later status change that says nothing new keeps the outcome.
    kept = await db.issues.set_status(company, issue["id"], "dismissed")
    assert (kept["cause"], kept["resolution"]) == ("parser", "section path kept")

    reopened = await db.issues.set_status(company, issue["id"], "open")
    assert reopened["status"] == "open" and reopened["resolved_at"] is None
    assert (reopened["cause"], reopened["resolution"], reopened["fix_ref"]) == (
        None,
        "",
        "",
    )

    assert await db.issues.set_status(company + 1, issue["id"], "resolved") is None
