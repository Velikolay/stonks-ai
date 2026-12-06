"""KPI endpoints: series grouping, granularity validation and source links."""

from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import kpis


def _client(rows):
    db = SimpleNamespace(
        companies=SimpleNamespace(
            get_company_by_ticker=AsyncMock(return_value=SimpleNamespace(id=7))
        ),
        kpis=SimpleNamespace(get_kpis=AsyncMock(return_value=rows)),
    )
    kpis.set_filings_db(db)
    app = FastAPI()
    app.include_router(kpis.router)
    return TestClient(app), db


def _row(quarter, value, quote):
    return {
        "kpi": "paid_memberships",
        "label": "Paid Memberships",
        "category": "operating",
        "unit": "count",
        "aggregation": "stock",
        "axis": "",
        "member": "",
        "value": Decimal(value),
        "period_end": date(2025, 3 * quarter, 30),
        "fiscal_year": 2025,
        "fiscal_quarter": quarter,
        "source_type": "reported",
        "source_url": "https://sec.gov/q.htm",
        "source_quote": quote,
    }


def test_values_of_one_series_are_grouped_and_linked_to_their_text():
    client, db = _client(
        [
            _row(1, 300, "Paid memberships, end-of-period | Q1'25 | 300"),
            _row(2, 310, "= FY 2025 = 1 (https://sec.gov/a.htm)"),
        ]
    )
    response = client.get(
        "/kpis/", params={"ticker": "NFLX", "granularity": "quarterly"}
    )
    assert response.status_code == 200
    (series,) = response.json()
    assert series["aggregation"] == "stock"
    first, second = series["values"]
    assert first["source_link"] == (
        "https://sec.gov/q.htm#:~:text=Paid%20memberships%2C%20end%2Dof%2Dperiod"
    )
    # A calculated value names its components' URLs in its quote.
    assert second["source_link"] == "https://sec.gov/q.htm"
    assert db.kpis.get_kpis.await_args.args == (7, "quarterly")


def test_an_unknown_granularity_is_rejected_before_any_query():
    client, db = _client([])
    response = client.get("/kpis/", params={"ticker": "NFLX", "granularity": "weekly"})
    assert response.status_code == 400
    db.kpis.get_kpis.assert_not_awaited()


def test_a_guidance_issue_says_whether_a_table_printed_it():
    client, db = _client([])
    db.kpis.get_guidance = AsyncMock(
        return_value=[
            {
                "kpi": "revenue",
                "label": "Revenue",
                "unit": "usd",
                "axis": "",
                "member": "",
                "fiscal_year": 2021,
                "fiscal_quarter": 4,
                "issued_date": date(2021, 10, 19),
                "low": None,
                "high": None,
                "point": Decimal("7712000000"),
                "actual": None,
                "is_latest": True,
                "source": "table",
                "source_url": "https://sec.gov/l.htm",
                "source_quote": "Revenues | Q4'21 Forecast | 7,712",
            }
        ]
    )
    response = client.get("/kpis/guidance", params={"ticker": "NFLX"})
    assert response.status_code == 200
    (issue,) = response.json()
    assert issue["source"] == "table"
    assert issue["point"] == 7712000000


def test_a_value_s_source_kind_is_read_off_its_quote():
    kind = kpis.source_kind
    assert kind("calculated", "= FY 2025 = 1 (https://sec.gov/a.htm)") == "calculated"
    assert kind("reported", "Paid memberships | Q1'25 | 300") == "table"
    assert kind("reported", "us-gaap:IncomeTaxExpenseBenefit | Q1 2025 | 15") == "xbrl"
    assert kind("reported", "We ended the quarter with 300 million members.") == "prose"
