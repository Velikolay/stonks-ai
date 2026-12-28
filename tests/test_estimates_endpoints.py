"""Estimates endpoints: a listing's consensus on a day, one period's
history, the status of every series, and the errors."""

from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import estimates
from filings.db.estimates import Listed, SeriesState
from filings.market.prices.ingest import Listing

DAY = date(2026, 12, 26)
CHECKED = datetime(2026, 12, 26, 21, 15, tzinfo=timezone.utc)


def _series(ticker_id=1, last=DAY, status="ok", error=None):
    return SeriesState(
        ticker_id=ticker_id,
        source="yahoo",
        symbol="AAPL",
        first_as_of=date(2026, 9, 27),
        last_as_of=last,
        next_earnings=date(2027, 1, 28),
        next_earnings_estimated=True,
        fetched_at=CHECKED,
        checked_at=CHECKED,
        status=status,
        error=error,
    )


def _row(metric, period, year, quarter, mean, as_of=DAY, origin="provider"):
    return {
        "metric": metric,
        "period": period,
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "period_end": date(year, 9, 26) if year else None,
        "provider_period_end": date(year, 9, 30) if year else None,
        "as_of": as_of,
        "seen_through": DAY,
        "mean": Decimal(mean),
        "low": None,
        "high": None,
        "analysts": 40,
        "year_ago": None,
        "currency": "USD",
        "origin": origin,
        "source": "yahoo",
        "split_factor": 1.0,
        "reported_on": None,
        "source_url": None,
        "quote": None,
    }


def _surprise(year, quarter, actual="1.65", basis="adjusted"):
    return {
        "company_id": 1,
        "ticker_id": 1,
        "source": "yahoo",
        "origin": "history",
        "metric": "eps",
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "period_end": date(2025, 3, 29),
        "reported_on": date(2025, 5, 1),
        "estimate": Decimal("1.63"),
        "actual": Decimal(actual),
        "surprise": Decimal(actual) - Decimal("1.63"),
        "surprise_pct": float((Decimal(actual) - Decimal("1.63")) / Decimal("1.63")),
        "currency": "USD",
        "split_factor": 1.0,
        "eps_diluted": Decimal("1.65"),
        "non_gaap_eps_diluted": None,
        "basis": basis,
        "as_of": DAY,
    }


def _client(
    rows=(), history=(), listed=True, series=None, listings=None, surprises=(), due=()
):
    db = SimpleNamespace(
        estimates=SimpleNamespace(
            listing_of=AsyncMock(return_value=Listed(1, 1, "AAPL") if listed else None),
            all_series=AsyncMock(
                return_value=[_series()] if series is None else series
            ),
            consensus=AsyncMock(return_value=list(rows)),
            history=AsyncMock(return_value=list(history)),
            surprises=AsyncMock(return_value=list(surprises)),
            due=AsyncMock(return_value=list(due)),
        ),
        prices=SimpleNamespace(),
    )
    estimates.set_filings_db(db)
    app = FastAPI()
    app.include_router(estimates.router)
    app.include_router(estimates.admin_router)
    return TestClient(app), db


def test_the_consensus_is_read_as_of_the_last_day_stored_in_order():
    rows = [
        _row("revenue", "year", 2027, 0, "528662792630"),
        _row("eps", "year", 2028, 0, "10.5986"),
        _row("eps", "quarter", 2027, 1, "2.91853"),
        _row("eps", "year", 2027, 0, "9.43394"),
    ]
    client, db = _client(rows)
    body = client.get("/estimates/", params={"ticker": "aapl"}).json()
    db.estimates.consensus.assert_awaited_once_with(1, DAY)
    assert body["ticker"] == "AAPL" and body["requested"] == "aapl"
    assert body["as_of"] == "2026-12-26"
    assert body["next_earnings"] == "2027-01-28"
    assert body["next_earnings_estimated"] is True
    assert [
        (e["metric"], e["period"], e["fiscal_year"]) for e in body["estimates"]
    ] == [
        ("eps", "quarter", 2027),
        ("eps", "year", 2027),
        ("eps", "year", 2028),
        ("revenue", "year", 2027),
    ]
    first = body["estimates"][1]
    assert first["mean"] == 9.43394 and first["analysts"] == 40
    assert first["period_end"] == "2027-09-26"
    assert first["provider_period_end"] == "2027-09-30"


def test_the_consensus_can_be_read_as_of_an_earlier_day():
    client, db = _client([_row("eps", "year", 2027, 0, "9.1", origin="trend")])
    body = client.get(
        "/estimates/", params={"ticker": "AAPL", "as_of": "2026-11-26"}
    ).json()
    db.estimates.consensus.assert_awaited_once_with(1, date(2026, 11, 26))
    assert body["estimates"][0]["origin"] == "trend"


def test_a_listing_never_asked_has_no_day_and_no_estimates():
    client, db = _client(series=[_series(last=None)])
    body = client.get("/estimates/", params={"ticker": "AAPL"}).json()
    assert body["as_of"] is None and body["estimates"] == []
    db.estimates.consensus.assert_not_awaited()


def test_a_ticker_without_estimates_is_404():
    client, _ = _client(listed=False)
    response = client.get("/estimates/", params={"ticker": "ZZZZ"})
    assert response.status_code == 404
    assert "ZZZZ" in response.json()["detail"]


def test_the_history_of_one_period_runs_by_day():
    history = [
        _row("eps", "year", 2027, 0, "9.1", as_of=date(2026, 9, 27), origin="trend"),
        _row("eps", "year", 2027, 0, "9.43394"),
    ]
    client, db = _client(history=history)
    body = client.get(
        "/estimates/history",
        params={
            "ticker": "AAPL",
            "metric": "eps",
            "fiscal_year": 2027,
            "fiscal_quarter": 0,
        },
    ).json()
    db.estimates.history.assert_awaited_once_with(1, "eps", 2027, 0)
    assert [s["mean"] for s in body["snapshots"]] == [9.1, 9.43394]
    assert body["period_end"] == "2027-09-26" and body["reported_on"] is None


def test_a_quarters_history_ends_at_its_actual():
    client, db = _client(
        history=[_row("eps", "quarter", 2025, 2, "1.61")],
        surprises=[_surprise(2025, 2)],
    )
    params = {"ticker": "AAPL", "metric": "eps", "fiscal_year": 2025}
    body = client.get(
        "/estimates/history", params={**params, "fiscal_quarter": 2}
    ).json()
    db.estimates.surprises.assert_awaited_once_with(1, 2025, 2)
    assert (
        body["surprise"]["actual"] == 1.65 and body["surprise"]["basis"] == "adjusted"
    )
    # A year has no surprise of its own.
    body = client.get(
        "/estimates/history", params={**params, "fiscal_quarter": 0}
    ).json()
    assert body["surprise"] is None
    # Nor has revenue, whose actuals the provider's record does not keep.
    body = client.get(
        "/estimates/history",
        params={**params, "metric": "revenue", "fiscal_quarter": 2},
    ).json()
    assert body["surprise"] is None


def test_the_surprises_run_by_quarter():
    client, db = _client(surprises=[_surprise(2025, 1, "2.40"), _surprise(2025, 2)])
    body = client.get("/estimates/surprises", params={"ticker": "aapl"}).json()
    db.estimates.surprises.assert_awaited_once_with(1)
    assert body["ticker"] == "AAPL" and body["requested"] == "aapl"
    assert [(q["fiscal_quarter"], q["actual"]) for q in body["quarters"]] == [
        (1, 2.40),
        (2, 1.65),
    ]
    first = body["quarters"][0]
    assert first["estimate"] == 1.63 and first["surprise"] == 0.77
    assert first["origin"] == "history" and first["as_of"] == "2026-12-26"
    assert client.get("/estimates/surprises", params={}).status_code == 422


def test_the_history_checks_its_period_against_its_metric():
    client, _ = _client()
    assert (
        client.get(
            "/estimates/history", params={"ticker": "AAPL", "metric": "eps"}
        ).status_code
        == 400
    )
    assert (
        client.get(
            "/estimates/history",
            params={
                "ticker": "AAPL",
                "metric": "eps_growth_long_term",
                "fiscal_year": 2027,
            },
        ).status_code
        == 400
    )
    long_term = client.get(
        "/estimates/history",
        params={"ticker": "AAPL", "metric": "eps_growth_long_term"},
    )
    assert long_term.status_code == 200
    assert (
        client.get(
            "/estimates/history",
            params={
                "ticker": "AAPL",
                "metric": "pe",
                "fiscal_year": 2027,
                "fiscal_quarter": 0,
            },
        ).status_code
        == 422
    )


def test_the_status_lists_every_priced_listing(monkeypatch):
    listings = [
        Listing(1, 1, "AAPL", "Nasdaq"),
        Listing(2, 2, "GOOGL", "Nasdaq"),
        Listing(3, 3, "AMZN", "Nasdaq"),
    ]

    async def resolve(prices, **kwargs):
        return listings, []

    monkeypatch.setattr(estimates, "resolve_listings", resolve)
    client, _ = _client(
        series=[
            _series(1),
            _series(
                2, last=date(2026, 12, 20), status="failed", error="HTTPError: 500"
            ),
        ]
    )
    body = client.get("/admin/estimates/status").json()
    assert body["counts"] == {"ok": 1, "failed": 1, "missing": 1}
    assert body["stale_days"] == 120
    assert body["checked_at"] == "2026-12-26T21:15:00+00:00"
    by_ticker = {s["ticker"]: s for s in body["series"]}
    assert by_ticker["AAPL"]["behind_days"] == 0
    assert by_ticker["GOOGL"]["behind_days"] == 6
    assert by_ticker["GOOGL"]["error"] == "HTTPError: 500"
    assert by_ticker["AMZN"]["status"] == "missing"
    assert body["due"] == []


def test_the_status_lists_the_listings_the_agent_tier_should_read(monkeypatch):
    async def resolve(prices, **kwargs):
        return [Listing(1, 1, "AAPL", "Nasdaq")], []

    monkeypatch.setattr(estimates, "resolve_listings", resolve)
    due = {
        "company_id": 1,
        "ticker": "AAPL",
        "reasons": "read before the last results",
        "provider_years": "2027, 2028",
        "far_years": "2029",
        "has_long_term_rate": True,
        "last_read": date(2026, 10, 1),
        "last_release": date(2026, 11, 2),
    }
    client, db = _client(due=[due])
    body = client.get("/admin/estimates/status").json()
    db.estimates.due.assert_awaited_once_with()
    assert body["due"] == [
        {**due, "last_read": "2026-10-01", "last_release": "2026-11-02"}
    ]
