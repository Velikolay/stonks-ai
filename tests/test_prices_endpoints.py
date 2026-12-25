"""Price endpoints: the window and interval a request resolves to, the
listing it is served from, the response's layout, its cache headers, and
the latest closes of several tickers."""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import prices
from filings.db.prices import LatestClose, PricedListing, SampledBar

AAPL = PricedListing(
    requested="AAPL",
    ticker_id=11,
    company_id=1,
    ticker="AAPL",
    exchange="Nasdaq",
    source="yahoo",
    currency="USD",
    first_bar_date=date(1980, 12, 12),
    last_bar_date=date(2026, 12, 24),
    final_through=date(2026, 12, 24),
    fetched_at=datetime(2026, 12, 24, 22, 0, tzinfo=timezone.utc),
    adjustments="0f3c",
)
MSFT = replace(AAPL, requested="MSFT", ticker_id=14, company_id=4, ticker="MSFT")
#: Alphabet's Class C successor has no bars of its own.
GOOGL = replace(AAPL, ticker_id=22, company_id=2, ticker="GOOGL")

BARS = [
    SampledBar(date(2020, 8, 28), 124.0, 125.5, 123.25, 124.807500000001, 4000),
    SampledBar(date(2020, 8, 31), 127.58, 131.0, 126.0, 129.04, 225_702_700),
]


def _client(listings=None, bars=BARS, previous=123.456789012, latest=None):
    known = {"AAPL": AAPL, "MSFT": MSFT, "GOOGM": GOOGL}
    if listings is not None:
        known = listings

    async def find(names):
        return {
            name: replace(known[name], requested=name)
            for name in names
            if name in known
        }

    db = SimpleNamespace(
        prices=SimpleNamespace(
            listings=AsyncMock(side_effect=find),
            bars=AsyncMock(return_value=bars),
            previous_close=AsyncMock(return_value=previous),
            latest=AsyncMock(return_value=latest or {}),
        )
    )
    prices.set_filings_db(db)
    app = FastAPI()
    app.include_router(prices.router)
    return TestClient(app), db


def test_a_ticker_gets_a_years_daily_split_adjusted_bars_by_default():
    client, db = _client()
    response = client.get("/prices/", params={"ticker": " aapl "})
    assert response.status_code == 200
    db.prices.listings.assert_awaited_once_with(["AAPL"])
    db.prices.bars.assert_awaited_once_with(
        11, date(2025, 12, 25), date(2026, 12, 24), "day", "split"
    )
    db.prices.previous_close.assert_awaited_once_with(11, date(2025, 12, 25), "split")

    body = response.json()
    assert {k: body[k] for k in ("ticker", "requested", "company_id", "source")} == {
        "ticker": "AAPL",
        "requested": "AAPL",
        "company_id": 1,
        "source": "yahoo",
    }
    assert (body["range"], body["start"], body["end"]) == (
        "1y",
        "2025-12-25",
        "2026-12-24",
    )
    assert (body["interval"], body["adjustment"]) == ("1d", "split")
    assert (body["exchange"], body["currency"]) == ("Nasdaq", "USD")
    assert body["final_through"] == "2026-12-24"
    assert body["previous_close"] == 123.45679
    assert body["columns"] == ["date", "open", "high", "low", "close", "volume"]
    assert body["bars"] == [
        ["2020-08-28", 124.0, 125.5, 123.25, 124.8075, 4000],
        ["2020-08-31", 127.58, 131.0, 126.0, 129.04, 225702700],
    ]
    assert response.headers["Cache-Control"] == "max-age=60"
    assert response.headers["ETag"].startswith('"')


def test_start_and_end_replace_the_range_and_one_alone_runs_to_the_bars_edge():
    client, db = _client()
    response = client.get(
        "/prices/",
        params={
            "ticker": "AAPL",
            "range": "5y",
            "start": "2020-08-24",
            "end": "2020-09-04",
            "adjustment": "none",
        },
    )
    body = response.json()
    assert (body["range"], body["start"], body["end"], body["interval"]) == (
        None,
        "2020-08-24",
        "2020-09-04",
        "1d",
    )
    db.prices.bars.assert_awaited_once_with(
        11, date(2020, 8, 24), date(2020, 9, 4), "day", "none"
    )

    body = client.get(
        "/prices/", params={"ticker": "AAPL", "start": "2020-01-01"}
    ).json()
    assert (body["start"], body["end"]) == ("2020-01-01", "2026-12-24")
    body = client.get("/prices/", params={"ticker": "AAPL", "end": "1981-01-31"}).json()
    assert (body["start"], body["end"]) == ("1980-12-12", "1981-01-31")


@pytest.mark.parametrize(
    "params, interval, unit",
    [
        ({"range": "all"}, "1mo", "month"),
        ({"range": "all", "max_points": 5000}, "1w", "week"),
        ({"range": "all", "max_points": 200}, "3mo", "quarter"),
        ({"range": "5y"}, "1w", "week"),
        ({"range": "ytd"}, "1d", "day"),
        ({"range": "all", "interval": "1y"}, "1y", "year"),
        ({"range": "1w", "interval": "1mo"}, "1mo", "month"),
    ],
)
def test_the_interval_fits_the_points_unless_the_request_names_one(
    params, interval, unit
):
    client, db = _client()
    body = client.get("/prices/", params={"ticker": "AAPL", **params}).json()
    assert body["interval"] == interval
    assert db.prices.bars.await_args.args[3] == unit


@pytest.mark.parametrize(
    "params",
    [
        {"start": "2021-01-02", "end": "2021-01-01"},
        {"start": "2030-01-01"},
        {"end": "1970-01-01"},
        {"range": "2y"},
        {"interval": "1h"},
        {"adjustment": "adjusted"},
        {"fields": "volume"},
        {"max_points": 10},
        {"max_points": 6000},
    ],
)
def test_a_request_the_bars_cannot_answer_is_unprocessable(params):
    client, db = _client()
    response = client.get("/prices/", params={"ticker": "AAPL", **params})
    assert response.status_code == 422
    db.prices.bars.assert_not_awaited()


def test_an_unknown_ticker_is_not_found():
    client, db = _client()
    response = client.get("/prices/", params={"ticker": "XYZ"})
    assert response.status_code == 404
    assert response.json()["detail"] == "No prices for XYZ"
    assert client.get("/prices/").status_code == 422


def test_a_ticker_with_no_bars_is_served_its_companys_listing():
    client, db = _client()
    body = client.get("/prices/", params={"ticker": "GOOGM"}).json()
    assert (body["requested"], body["ticker"], body["company_id"]) == (
        "GOOGM",
        "GOOGL",
        2,
    )
    assert db.prices.bars.await_args.args[0] == 22


def test_closes_alone_and_no_close_before_the_first_bar():
    client, _ = _client(previous=None)
    body = client.get(
        "/prices/", params={"ticker": "AAPL", "range": "all", "fields": "close"}
    ).json()
    assert body["columns"] == ["date", "close"]
    assert body["bars"] == [["2020-08-28", 124.8075], ["2020-08-31", 129.04]]
    assert body["previous_close"] is None


def test_a_repeat_request_with_the_etag_is_not_modified():
    client, db = _client()
    params = {"ticker": "AAPL", "range": "1m"}
    first = client.get("/prices/", params=params)
    etag = first.headers["ETag"]

    for sent in (etag, f"W/{etag}", f'"other", {etag}', "*"):
        again = client.get("/prices/", params=params, headers={"If-None-Match": sent})
        assert again.status_code == 304
        assert again.content == b""
        assert again.headers["ETag"] == etag
        assert again.headers["Cache-Control"] == "max-age=60"
    assert db.prices.bars.await_count == 1

    stale = client.get("/prices/", params=params, headers={"If-None-Match": '"x"'})
    assert stale.status_code == 200

    # Another basis, interval or fields is another response.
    tags = {
        client.get("/prices/", params={**params, **extra}).headers["ETag"]
        for extra in (
            {},
            {"adjustment": "total"},
            {"interval": "1w"},
            {"fields": "close"},
            {"range": "6m"},
        )
    }
    assert len(tags) == 5


def test_the_etag_changes_with_the_listings_bars_or_factors():
    params = {"ticker": "AAPL"}
    tags = set()
    for listing in (
        AAPL,
        replace(AAPL, fetched_at=datetime(2026, 12, 25, 22, 0, tzinfo=timezone.utc)),
        replace(AAPL, adjustments="9a1b"),
        replace(AAPL, final_through=date(2026, 12, 23)),
    ):
        client, _ = _client(listings={"AAPL": listing})
        tags.add(client.get("/prices/", params=params).headers["ETag"])
    assert len(tags) == 4


@pytest.mark.parametrize(
    "value, shown",
    [
        (124.807500000001, 124.8075),
        (0.12175000004, 0.12175),
        (0.000123456789, 0.00012345679),
        (123456.789123, 123456.79),
        (5.0, 5.0),
        (-3.14159265358, -3.1415927),
        (0.0, 0.0),
    ],
)
def test_a_price_keeps_eight_significant_digits_and_two_decimals(value, shown):
    assert prices.price(value) == shown


# --- /prices/latest ------------------------------------------------------------


def _latest():
    return {
        11: LatestClose(
            11, date(2026, 12, 24), 272.5, date(2026, 12, 23), 270.0000000001
        ),
        14: LatestClose(14, date(2026, 12, 24), 480.0, None, None),
    }


def test_latest_closes_come_in_the_order_asked_and_unknown_tickers_are_left_out():
    provisional = replace(MSFT, final_through=date(2026, 12, 23))
    client, db = _client(listings={"AAPL": AAPL, "MSFT": provisional}, latest=_latest())
    response = client.get("/prices/latest", params={"tickers": "msft, XYZ,aapl,MSFT"})
    assert response.status_code == 200
    db.prices.listings.assert_awaited_once_with(["MSFT", "XYZ", "AAPL"])
    db.prices.latest.assert_awaited_once_with([14, 11])

    msft, aapl = response.json()
    assert (msft["ticker"], msft["date"], msft["close"]) == (
        "MSFT",
        "2026-12-24",
        480.0,
    )
    assert (msft["previous_close"], msft["change"], msft["change_percent"]) == (
        None,
        None,
        None,
    )
    assert msft["provisional"] is True
    assert aapl == {
        "ticker": "AAPL",
        "requested": "AAPL",
        "company_id": 1,
        "currency": "USD",
        "date": "2026-12-24",
        "close": 272.5,
        "previous_date": "2026-12-23",
        "previous_close": 270.0,
        "change": 2.5,
        "change_percent": 0.9259,
        "provisional": False,
    }
    assert response.headers["Cache-Control"] == "max-age=60"

    etag = response.headers["ETag"]
    again = client.get(
        "/prices/latest",
        params={"tickers": "MSFT,XYZ,AAPL"},
        headers={"If-None-Match": etag},
    )
    assert again.status_code == 304
    assert db.prices.latest.await_count == 1


def test_latest_refuses_no_tickers_and_too_many():
    client, db = _client()
    assert client.get("/prices/latest", params={"tickers": " , "}).status_code == 422
    many = ",".join(f"T{i}" for i in range(prices.MAX_TICKERS + 1))
    assert client.get("/prices/latest", params={"tickers": many}).status_code == 422
    db.prices.listings.assert_not_awaited()

    response = client.get("/prices/latest", params={"tickers": "XYZ"})
    assert (response.status_code, response.json()) == (200, [])
