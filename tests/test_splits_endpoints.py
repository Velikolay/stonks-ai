"""Stock split endpoint: one row per applied split, linked to its text."""

from datetime import date
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import splits


def _client(rows):
    db = SimpleNamespace(
        companies=SimpleNamespace(
            get_company_by_ticker=AsyncMock(return_value=SimpleNamespace(id=8))
        ),
        splits=SimpleNamespace(get_splits=AsyncMock(return_value=rows)),
    )
    splits.set_filings_db(db)
    app = FastAPI()
    app.include_router(splits.router)
    return TestClient(app), db


def test_a_split_is_served_with_its_period_and_a_link_to_its_sentence():
    client, db = _client(
        [
            {
                "effective_date": date(2007, 9, 10),
                "new_shares": 3,
                "old_shares": 2,
                "fiscal_year": 2008,
                "fiscal_quarter": 3,
                "source_url": "https://sec.gov/q308.htm",
                "quote": "(C) Reflects a three-for-two stock split on September 10, 2007.",
            }
        ]
    )
    response = client.get("/splits/", params={"ticker": "NVDA"})
    assert response.status_code == 200
    db.splits.get_splits.assert_awaited_once_with(8)
    (split,) = response.json()
    assert split["effective_date"] == "2007-09-10"
    assert (split["new_shares"], split["old_shares"]) == (3, 2)
    assert (split["fiscal_year"], split["fiscal_quarter"]) == (2008, 3)
    assert split["source_link"].startswith("https://sec.gov/q308.htm#:~:text=")


def test_the_kpi_api_no_longer_serves_splits():
    from api import kpis

    assert not any(r.path.endswith("/splits") for r in kpis.router.routes)
