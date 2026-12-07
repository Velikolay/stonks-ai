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


def _row(quarter, value, quote, source="table", source_type="reported"):
    return {
        "kpi": "paid_memberships",
        "label": "Paid Memberships",
        "category": "operating",
        "unit": "count",
        "aggregation": "stock",
        "kpi_group": "operating",
        "display_order": None,
        "axis": "",
        "member": "",
        "value": Decimal(value),
        "period_end": date(2025, 3 * quarter, 30),
        "fiscal_year": 2025,
        "fiscal_quarter": quarter,
        "source": source,
        "source_type": source_type,
        "source_url": "https://sec.gov/q.htm",
        "source_quote": quote,
    }


def test_values_of_one_series_are_grouped_and_linked_to_their_text():
    client, db = _client(
        [
            _row(1, 300, "Paid memberships, end-of-period | Q1'25 | 300"),
            _row(
                2,
                310,
                "= FY 2025 = 1 (https://sec.gov/a.htm)",
                source_type="calculated",
            ),
            _row(
                3,
                320,
                "us-gaap:Revenues | 10-Q Q3 2025 | 320",
                source="statement",
            ),
        ]
    )
    response = client.get(
        "/kpis/", params={"ticker": "NFLX", "granularity": "quarterly"}
    )
    assert response.status_code == 200
    (series,) = response.json()
    assert series["aggregation"] == "stock"
    assert series["group"] == "operating"
    first, second, third = series["values"]
    assert (first["source"], first["source_kind"]) == ("table", "table")
    assert first["source_link"] == (
        "https://sec.gov/q.htm#:~:text=Paid%20memberships%2C%20end%2Dof%2Dperiod"
    )
    # A calculated value names its components' URLs in its quote.
    assert second["source_link"] == "https://sec.gov/q.htm"
    assert second["source_kind"] == "calculated"
    # A statement line links to its filing, which prints no such text.
    assert (third["source"], third["source_kind"]) == ("statement", "xbrl")
    assert third["source_link"] == "https://sec.gov/q.htm"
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


def test_a_value_s_source_kind_follows_its_source():
    kind = kpis.source_kind
    assert kind("table", "calculated") == "calculated"
    assert kind("table", "reported") == "table"
    assert kind("company_facts", "reported") == "xbrl"
    assert kind("statement", "reported") == "xbrl"
    assert kind("extracted", "reported") == "prose"
