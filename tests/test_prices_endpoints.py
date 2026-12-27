"""Price endpoints: the window and interval a request resolves to, the
listing it is served from, the response's layout, its cache headers, the
latest closes of several tickers, and the fiscal link: prices per fiscal
period and the events a chart marks."""

from __future__ import annotations

from dataclasses import replace
from datetime import date, datetime, timezone
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import prices
from filings.core.releases import QuarterPrint
from filings.db.prices import (
    FilingEvent,
    LatestClose,
    PeriodPrice,
    PricedListing,
    SampledBar,
    SeriesState,
)
from filings.fiscal_periods import FilingPeriod, FiscalCalendar
from filings.market.prices.ingest import Listing
from filings.models.prices import DIVIDEND, SPLIT, PriceAction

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


def _client(
    listings=None,
    bars=BARS,
    previous=123.456789012,
    latest=None,
    periods=(),
    calendar=None,
    filings=(),
    releases=None,
    actions=(),
    prints=None,
):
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
            periods=AsyncMock(return_value=list(periods)),
            calendar=AsyncMock(return_value=calendar),
            filings=AsyncMock(return_value=list(filings)),
            release_documents=AsyncMock(return_value=releases or {}),
            release_prints=AsyncMock(return_value=prints or {}),
            actions=AsyncMock(return_value=list(actions)),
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


# --- /prices/periods ----------------------------------------------------------

#: Apple's fourth quarter of fiscal 2020 holds its 4-for-1 split, so its
#: factors are 1; the third is on the count before it.
Q3 = PeriodPrice(
    2020,
    3,
    date(2020, 3, 29),
    date(2020, 6, 27),
    date(2020, 6, 26),
    Decimal("353.630000"),
    306.5,
    372.38,
    236.9,
    2_352_180_000,
    63,
    0.25,
    0.24,
)
Q4 = PeriodPrice(
    2020,
    4,
    date(2020, 6, 28),
    date(2020, 9, 26),
    date(2020, 9, 25),
    Decimal("112.280000"),
    108.25663,
    137.98,
    87.82,
    10_866_728_800,
    63,
    1.0,
    0.99,
)
FY2020 = replace(Q4, fiscal_quarter=0, period_start=date(2019, 9, 29))


def test_periods_are_quarters_on_todays_share_count_by_default():
    client, db = _client(periods=[Q3, Q4])
    response = client.get("/prices/periods", params={"ticker": "aapl"})
    assert response.status_code == 200
    db.prices.periods.assert_awaited_once_with(11, False)
    body = response.json()
    assert {
        k: body[k] for k in ("ticker", "company_id", "granularity", "adjustment")
    } == {
        "ticker": "AAPL",
        "company_id": 1,
        "granularity": "quarterly",
        "adjustment": "split",
    }
    q3, q4 = body["periods"]
    assert q3 == {
        "fiscal_year": 2020,
        "fiscal_quarter": 3,
        "period_start": "2020-03-29",
        "period_end": "2020-06-27",
        "close_date": "2020-06-26",
        "close": 88.4075,
        "average_close": 76.625,
        "high": 93.095,
        "low": 59.225,
        "volume": 9_408_720_000,
        "trading_days": 63,
    }
    assert (q4["close"], q4["volume"]) == (112.28, 10_866_728_800)
    assert response.headers["Cache-Control"] == "max-age=60"


def test_periods_as_traded_and_with_dividends_reinvested():
    client, _ = _client(periods=[Q3])
    (traded,) = client.get(
        "/prices/periods", params={"ticker": "AAPL", "adjustment": "none"}
    ).json()["periods"]
    assert (traded["close"], traded["high"], traded["volume"]) == (
        353.63,
        372.38,
        2_352_180_000,
    )
    (total,) = client.get(
        "/prices/periods", params={"ticker": "AAPL", "adjustment": "total"}
    ).json()["periods"]
    # Prices take the total factor, volume the split factor alone.
    assert (total["close"], total["volume"]) == (84.8712, 9_408_720_000)


def test_yearly_periods_have_no_quarter():
    client, db = _client(periods=[FY2020])
    body = client.get(
        "/prices/periods", params={"ticker": "AAPL", "granularity": "yearly"}
    ).json()
    db.prices.periods.assert_awaited_once_with(11, True)
    (year,) = body["periods"]
    assert (year["fiscal_year"], year["fiscal_quarter"]) == (2020, None)
    assert year["period_start"] == "2019-09-29"


def test_periods_refuse_an_unknown_ticker_or_granularity():
    client, _ = _client(periods=[Q3])
    assert client.get("/prices/periods", params={"ticker": "XYZ"}).status_code == 404
    bad = client.get(
        "/prices/periods", params={"ticker": "AAPL", "granularity": "monthly"}
    )
    assert bad.status_code == 422


def test_a_periods_etag_follows_what_it_serves():
    client, _ = _client(periods=[Q3, Q4])
    first = client.get("/prices/periods", params={"ticker": "AAPL"})
    etag = first.headers["ETag"]
    again = client.get(
        "/prices/periods", params={"ticker": "AAPL"}, headers={"If-None-Match": etag}
    )
    assert again.status_code == 304 and again.headers["ETag"] == etag
    other = client.get(
        "/prices/periods", params={"ticker": "AAPL", "adjustment": "none"}
    )
    assert other.headers["ETag"] != etag

    moved, _ = _client(periods=[Q3, replace(Q4, close=Decimal("112.29"))])
    assert (
        moved.get("/prices/periods", params={"ticker": "AAPL"}).headers["ETag"] != etag
    )


# --- /prices/events -----------------------------------------------------------

CALENDAR = FiscalCalendar.of(
    [
        FilingPeriod(1, "10-K", date(2019, 9, 28), 2019, 4),
        FilingPeriod(2, "10-Q", date(2019, 12, 28), 2020, 1),
        FilingPeriod(3, "10-Q", date(2020, 3, 28), 2020, 2),
        FilingPeriod(4, "10-Q", date(2020, 6, 27), 2020, 3),
        FilingPeriod(5, "10-K", date(2020, 9, 26), 2020, 4),
    ]
)
FILED = [
    FilingEvent("10-Q", date(2020, 7, 31), date(2020, 6, 27), 2020, 3, "https://q3"),
    FilingEvent("10-K", date(2020, 10, 30), date(2020, 9, 26), 2020, 4, "https://k"),
]
RELEASES = {
    date(2020, 7, 30): "https://q3-release",
    date(2020, 10, 29): "https://q4-release",
}
ACTIONS = [
    PriceAction(date(2020, 8, 7), DIVIDEND, amount=Decimal("0.820000")),
    PriceAction(date(2020, 8, 31), SPLIT, Decimal("4"), Decimal("1")),
    PriceAction(date(2020, 10, 29), DIVIDEND, amount=Decimal("0.205000")),
]


def _events(**params):
    client, db = _client(
        calendar=CALENDAR, filings=FILED, releases=RELEASES, actions=ACTIONS
    )
    response = client.get("/prices/events", params={"ticker": "AAPL", **params})
    return response, db


def test_events_are_every_kind_by_date_each_in_its_fiscal_quarter():
    response, db = _events()
    assert response.status_code == 200
    events = response.json()["events"]
    assert [(e["date"], e["kind"], e["label"]) for e in events] == [
        ("2020-07-30", "earnings", "Q3 FY2020 results"),
        ("2020-07-31", "filing", "10-Q Q3 FY2020"),
        ("2020-08-07", "dividend", "Dividend 0.82 USD"),
        ("2020-08-31", "split", "4-for-1 split"),
        # One day's events come earnings, filing, split, dividend.
        ("2020-10-29", "earnings", "Q4 FY2020 results"),
        ("2020-10-29", "dividend", "Dividend 0.205 USD"),
        ("2020-10-30", "filing", "10-K FY2020"),
    ]
    by_label = {e["label"]: e for e in events}
    assert by_label["4-for-1 split"]["fiscal_quarter"] == 4
    assert (
        by_label["4-for-1 split"]["new_shares"],
        by_label["4-for-1 split"]["old_shares"],
    ) == (4.0, 1.0)
    assert by_label["Dividend 0.82 USD"]["amount"] == 0.82
    # A dividend after the year end is in the next year's first quarter.
    assert (
        by_label["Dividend 0.205 USD"]["fiscal_year"],
        by_label["Dividend 0.205 USD"]["fiscal_quarter"],
    ) == (2021, 1)
    assert by_label["Q4 FY2020 results"]["url"] == "https://q4-release"
    annual = by_label["10-K FY2020"]
    assert (annual["fiscal_year"], annual["fiscal_quarter"], annual["form_type"]) == (
        2020,
        None,
        "10-K",
    )
    db.prices.calendar.assert_awaited_once_with(1)
    db.prices.actions.assert_awaited_once_with(11)


def test_events_keep_to_the_window_and_the_kinds_asked():
    response, _ = _events(start="2020-08-01", end="2020-10-29")
    body = response.json()
    assert (body["start"], body["end"]) == ("2020-08-01", "2020-10-29")
    assert [e["date"] for e in body["events"]] == [
        "2020-08-07",
        "2020-08-31",
        "2020-10-29",
        "2020-10-29",
    ]

    response, db = _events(kinds="split, Dividend")
    assert {e["kind"] for e in response.json()["events"]} == {"split", "dividend"}
    db.prices.filings.assert_not_awaited()
    db.prices.release_documents.assert_not_awaited()


def test_an_earnings_marker_is_the_release_that_prints_the_quarter():
    """A sales release filed after the quarter's end prints its month, not
    the quarter's revenue: the marker waits for the release that does."""
    client, _ = _client(
        calendar=CALENDAR,
        releases={
            date(2020, 7, 2): "https://june-sales",
            **RELEASES,
        },
        prints={
            date(2020, 7, 2): frozenset(
                {QuarterPrint(date(2020, 6, 27), 1, None, True)}
            ),
            date(2020, 7, 30): frozenset(
                {QuarterPrint(date(2020, 6, 27), 3, None, True)}
            ),
        },
    )
    events = client.get(
        "/prices/events", params={"ticker": "AAPL", "kinds": "earnings"}
    ).json()["events"]
    assert [(e["date"], e["url"]) for e in events][0] == (
        "2020-07-30",
        "https://q3-release",
    )


def test_events_with_no_calendar_have_no_fiscal_period_and_no_releases():
    client, _ = _client(releases=RELEASES, actions=ACTIONS[1:2])
    (split,) = client.get("/prices/events", params={"ticker": "AAPL"}).json()["events"]
    assert (split["kind"], split["fiscal_year"], split["fiscal_quarter"]) == (
        "split",
        None,
        None,
    )


@pytest.mark.parametrize(
    "params, status",
    [
        ({"ticker": "XYZ"}, 404),
        ({"ticker": "AAPL", "kinds": "split,news"}, 422),
        ({"ticker": "AAPL", "kinds": ","}, 422),
        ({"ticker": "AAPL", "start": "2020-09-01", "end": "2020-08-01"}, 422),
    ],
)
def test_events_refuse_what_they_cannot_answer(params, status):
    client, _ = _client(calendar=CALENDAR)
    assert client.get("/prices/events", params=params).status_code == status


def test_an_events_etag_follows_what_it_serves():
    first, _ = _events()
    etag = first.headers["ETag"]
    client, _ = _client(
        calendar=CALENDAR, filings=FILED, releases=RELEASES, actions=ACTIONS
    )
    again = client.get(
        "/prices/events", params={"ticker": "AAPL"}, headers={"If-None-Match": etag}
    )
    assert again.status_code == 304
    fewer, _ = _events(kinds="split")
    assert fewer.headers["ETag"] != etag


# GET /admin/prices/status


def _status_client(monkeypatch, listings, problems, series):
    async def resolve(store, *, report_unstored=False):
        # The status lists every priced ticker core.tickers lacks, asked or not.
        assert report_unstored
        return list(listings), list(problems)

    monkeypatch.setattr(prices, "resolve_listings", resolve)
    db = SimpleNamespace(
        prices=SimpleNamespace(all_series=AsyncMock(return_value=series))
    )
    prices.set_filings_db(db)
    app = FastAPI()
    app.include_router(prices.admin_router)
    return TestClient(app)


def _series(ticker_id, final, status="ok", error=None, checked_hour=22):
    at = datetime(2026, 12, 24, checked_hour, tzinfo=timezone.utc)
    return SeriesState(
        ticker_id,
        "yahoo",
        "X",
        "USD",
        date(1980, 12, 12),
        final,
        final,
        at,
        at,
        status,
        error,
    )


def test_the_status_lists_every_priced_listing_and_how_far_behind_it_is(
    monkeypatch,
):
    listings = [
        Listing(11, 1, "AAPL", "Nasdaq"),
        Listing(18, 8, "NVDA", "Nasdaq"),
        Listing(30, 15, "WMT", "NYSE"),
        Listing(40, 21, "SOFI", "Nasdaq"),
    ]
    series = {
        11: _series(11, date(2026, 12, 24), checked_hour=23),
        18: _series(18, date(2026, 12, 21), "failed", "HTTP 429"),
        30: _series(30, date(2026, 12, 24)),
    }
    client = _status_client(
        monkeypatch, listings, ["GOOGM is priced but not in core.tickers"], series
    )

    response = client.get("/admin/prices/status")

    assert response.status_code == 200
    body = response.json()
    assert body["checked_at"] == "2026-12-24T23:00:00+00:00"
    assert body["counts"] == {"ok": 2, "failed": 1, "missing": 1}
    assert body["exchanges"] == [
        {"exchange": "NYSE", "listings": 1, "final_through": "2026-12-24"},
        {"exchange": "Nasdaq", "listings": 3, "final_through": "2026-12-24"},
    ]
    assert body["problems"] == ["GOOGM is priced but not in core.tickers"]
    rows = {r["ticker"]: r for r in body["series"]}
    assert [r["ticker"] for r in body["series"]] == ["AAPL", "NVDA", "WMT", "SOFI"]
    assert (rows["AAPL"]["status"], rows["AAPL"]["behind_days"]) == ("ok", 0)
    assert rows["NVDA"]["behind_days"] == 3 and rows["NVDA"]["error"] == "HTTP 429"
    assert rows["SOFI"]["status"] == "missing"
    assert rows["SOFI"]["final_through"] is None and rows["SOFI"]["behind_days"] is None


def test_the_status_of_an_empty_store_has_no_last_check(monkeypatch):
    client = _status_client(monkeypatch, [], [], {})
    body = client.get("/admin/prices/status").json()
    assert body == {
        "checked_at": None,
        "counts": {"ok": 0},
        "exchanges": [],
        "problems": [],
        "series": [],
    }
