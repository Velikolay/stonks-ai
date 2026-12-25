"""Yahoo's chart responses as bars as traded: recorded responses around
Apple's 2020 split and ASML's 2012 consolidation, and small built ones for
the rules about which bar is final."""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, Optional, Sequence
from zoneinfo import ZoneInfo

import pytest

from filings.market.http import NotFound
from filings.market.prices import yahoo
from filings.market.prices.provider import ProviderError, UnknownSymbol
from filings.market.prices.yahoo import YahooChart, chart_url, decimals, parse
from filings.models.prices import DIVIDEND, OVERRIDE, SPLIT, PriceAction

FIXTURES = Path(__file__).parent / "fixtures"
NEW_YORK = ZoneInfo("America/New_York")


def _fixture(name: str) -> Any:
    return json.loads((FIXTURES / name).read_text())


def _by_day(history):
    return {b.day: b for b in history.bars}


def test_apple_around_its_2020_split_is_as_traded():
    history = parse(
        _fixture("yahoo_aapl_2020-08.json"),
        "AAPL",
        date(2020, 8, 3),
        date(2020, 9, 4),
    )
    bars = _by_day(history)

    friday, monday = bars[date(2020, 8, 28)], bars[date(2020, 8, 31)]
    assert (friday.open, friday.high, friday.low, friday.close) == (
        Decimal("504.05"),
        Decimal("505.77"),
        Decimal("498.31"),
        Decimal("499.23"),
    )
    assert friday.volume == 46_907_500
    assert monday.close == Decimal("129.04")
    assert len(history.bars) == 25
    assert all(b.is_consistent for b in history.bars)
    assert [b.day for b in history.bars] == sorted(b.day for b in history.bars)

    assert history.actions == (
        PriceAction(date(2020, 8, 7), DIVIDEND, amount=Decimal("0.82")),
        PriceAction(
            date(2020, 8, 31), SPLIT, new_shares=Decimal(4), old_shares=Decimal(1)
        ),
    )
    assert history.currency == "USD"
    assert history.final_through == date(2020, 9, 4)


def test_yahoos_adjusted_closes_come_beside_the_bars():
    history = parse(
        _fixture("yahoo_aapl_2020-08.json"), "AAPL", date(2020, 8, 3), date(2020, 9, 4)
    )
    assert set(history.adjusted_closes) == {b.day for b in history.bars}
    # Adjusted for the split and every dividend since: below the close on
    # today's count, 499.23 / 4.
    assert 120 < history.adjusted_closes[date(2020, 8, 28)] < 124.8075
    window = parse(
        _fixture("yahoo_aapl_2020-08.json"),
        "AAPL",
        date(2020, 8, 24),
        date(2020, 8, 28),
    )
    assert set(window.adjusted_closes) == {b.day for b in window.bars}


def test_a_split_yahoo_does_not_list_is_applied_from_the_companys_row():
    body = _fixture("yahoo_asml_2012-11.json")
    consolidation = PriceAction(
        date(2012, 11, 29),
        SPLIT,
        new_shares=Decimal(77),
        old_shares=Decimal(100),
        origin=OVERRIDE,
    )
    as_served = _by_day(parse(body, "ASML", date(2012, 11, 19), date(2012, 12, 5)))
    as_traded = parse(
        body, "ASML", date(2012, 11, 19), date(2012, 12, 5), [consolidation]
    )
    bars = _by_day(as_traded)

    before, on = bars[date(2012, 11, 28)], bars[date(2012, 11, 29)]
    assert before.close == Decimal("59.25") and before.volume == 1_621_200
    assert on.close == Decimal("62.46") and on.volume == 3_158_400
    # Only the days before the ex-date move: Yahoo serves them on the
    # consolidated count, 100/77 of the price traded.
    assert as_served[date(2012, 11, 29)] == on
    assert float(as_served[date(2012, 11, 28)].close) * 77 / 100 == pytest.approx(
        float(before.close), abs=1e-4
    )
    # The override is no action of the provider's.
    assert [a.kind for a in as_traded.actions] == [DIVIDEND]
    assert as_traded.actions[0].ex_date == date(2012, 11, 29)


def test_an_override_on_a_day_yahoo_lists_a_split_is_not_applied_twice():
    stamp = int(datetime(2020, 8, 31, 9, 30, tzinfo=NEW_YORK).timestamp())
    body = _body(
        [
            (datetime(2020, 8, 28, 9, 30), 125.0),
            (datetime(2020, 8, 31, 9, 30), 129.04),
        ],
        events={"splits": {str(stamp): _split(stamp, 4, 1)}},
    )
    override = PriceAction(
        date(2020, 8, 31), SPLIT, Decimal(4), Decimal(1), origin=OVERRIDE
    )
    history = parse(body, "AAPL", None, date(2020, 8, 31), [override], _NOW)
    assert history.bars[0].close == Decimal("500.00")


def test_two_dividends_of_one_day_are_one_action():
    morning = int(datetime(2024, 1, 5, 9, 30, tzinfo=NEW_YORK).timestamp())
    evening = morning + 3600
    body = _body(
        [(datetime(2024, 1, 5, 9, 30), 100.0)],
        events={
            "dividends": {
                str(morning): {"date": morning, "amount": 1.0},
                str(evening): {"date": evening, "amount": 15.0},
            }
        },
    )
    history = parse(body, "COST", None, date(2024, 1, 5), now=_NOW)
    assert history.actions == (
        PriceAction(date(2024, 1, 5), DIVIDEND, amount=Decimal("16.0")),
    )


def test_decimals_keep_what_survives_yahoos_rounding():
    # 124.8075 (Apple's 2020-08-28 close, adjusted) times 4 keeps four
    # decimals: 499.2300.
    assert decimals(124.8075, Decimal(4)) == 4
    # A thousandfold factor leaves whole cents at best.
    assert decimals(0.1, Decimal(1000)) <= 3
    assert decimals(50.0, Decimal(1)) == 5
    # The store keeps six at most.
    assert decimals(10.0, Decimal("0.001")) == 6


def test_the_chart_request_reaches_the_end_date_and_all_history():
    url = chart_url("BRK-B", date(2024, 1, 2), date(2024, 1, 5), "query2")
    assert url.startswith("https://query2.finance.yahoo.com/v8/finance/chart/BRK-B?")
    assert "period1=1704153600" in url  # 2024-01-02 00:00 UTC
    assert "period2=1704499200" in url  # 2024-01-06 00:00 UTC
    assert url.endswith("&interval=1d&events=div%2Csplits")
    assert f"period1={yahoo.EARLIEST}" in chart_url("AAPL", None, date(2024, 1, 5))


def test_symbols_take_yahoos_dash_for_a_share_class():
    assert YahooChart(client=_Client([])).symbol_for(" brk.b ") == "BRK-B"


# Which bar is final -------------------------------------------------------

_NOW = datetime(2030, 1, 1, tzinfo=timezone.utc)


def _stamp(local: datetime) -> int:
    return int(local.replace(tzinfo=NEW_YORK).timestamp())


def _split(stamp: int, new: int, old: int) -> dict:
    return {"date": stamp, "numerator": new, "denominator": old}


def _body(
    days: Sequence[tuple[datetime, Optional[float]]],
    session: Optional[tuple[datetime, datetime]] = None,
    market_time: Optional[datetime] = None,
    events: Optional[dict] = None,
    granularity: str = "1d",
) -> dict:
    """A chart response with one price per day (open = high = low = close)."""
    closes = [close for _, close in days]
    meta: dict = {
        "currency": "USD",
        "exchangeTimezoneName": "America/New_York",
        "dataGranularity": granularity,
    }
    if session:
        meta["currentTradingPeriod"] = {
            "regular": {"start": _stamp(session[0]), "end": _stamp(session[1])}
        }
    if market_time:
        meta["regularMarketTime"] = _stamp(market_time)
    return {
        "chart": {
            "result": [
                {
                    "meta": meta,
                    "timestamp": [_stamp(day) for day, _ in days],
                    "events": events or {},
                    "indicators": {
                        "quote": [
                            {
                                "open": closes,
                                "high": closes,
                                "low": closes,
                                "close": closes,
                                "volume": [1000] * len(days),
                            }
                        ]
                    },
                }
            ],
            "error": None,
        }
    }


WEEK = [
    (datetime(2026, 12, 21, 9, 30), 10.0),
    (datetime(2026, 12, 22, 9, 30), 11.0),
    (datetime(2026, 12, 23, 9, 30), 12.0),
]
TUESDAY_SESSION = (datetime(2026, 12, 23, 9, 30), datetime(2026, 12, 23, 16, 0))


def _final(body: dict, now_local: datetime) -> Optional[date]:
    now = now_local.replace(tzinfo=NEW_YORK)
    return parse(body, "X", None, date(2026, 12, 31), now=now).final_through


def test_the_days_bar_is_final_once_the_session_has_closed_and_settled():
    closed = _body(WEEK, TUESDAY_SESSION, datetime(2026, 12, 23, 16, 0))
    assert _final(closed, datetime(2026, 12, 23, 16, 31)) == date(2026, 12, 23)
    assert _final(closed, datetime(2026, 12, 23, 16, 10)) == date(2026, 12, 22)


def test_a_session_whose_close_is_not_published_is_not_final():
    late = _body(WEEK, TUESDAY_SESSION, datetime(2026, 12, 23, 15, 59))
    assert _final(late, datetime(2026, 12, 23, 18, 0)) == date(2026, 12, 22)


def test_a_bar_with_no_close_yet_is_left_out():
    half_day = (datetime(2026, 12, 24, 9, 30), datetime(2026, 12, 24, 13, 0))
    body = _body(
        WEEK + [(datetime(2026, 12, 24, 9, 30), None)],
        half_day,
        datetime(2026, 12, 24, 13, 0),
    )
    history = parse(
        body, "X", None, date(2026, 12, 31), now=datetime(2026, 12, 25, tzinfo=NEW_YORK)
    )
    assert history.bars[-1].day == date(2026, 12, 23)
    assert history.final_through == date(2026, 12, 23)


def test_a_half_day_is_final_half_an_hour_after_its_early_close():
    half_day = (datetime(2026, 12, 24, 9, 30), datetime(2026, 12, 24, 13, 0))
    body = _body(
        WEEK + [(datetime(2026, 12, 24, 9, 30), 13.0)],
        half_day,
        datetime(2026, 12, 24, 13, 0),
    )
    assert _final(body, datetime(2026, 12, 24, 13, 31)) == date(2026, 12, 24)
    assert _final(body, datetime(2026, 12, 24, 13, 15)) == date(2026, 12, 23)


def test_bars_before_the_current_session_are_final():
    monday = (datetime(2026, 12, 28, 9, 30), datetime(2026, 12, 28, 16, 0))
    body = _body(WEEK, monday, datetime(2026, 12, 23, 16, 0))
    assert _final(body, datetime(2026, 12, 28, 8, 0)) == date(2026, 12, 23)


def test_without_a_session_a_bar_before_today_is_final():
    body = _body(WEEK)
    assert _final(body, datetime(2026, 12, 24, 1, 0)) == date(2026, 12, 23)
    assert _final(body, datetime(2026, 12, 23, 20, 0)) == date(2026, 12, 22)


def test_the_window_bounds_bars_actions_and_the_final_day():
    stamp = _stamp(datetime(2026, 12, 21, 9, 30))
    body = _body(WEEK, events={"splits": {str(stamp): _split(stamp, 2, 1)}})
    history = parse(body, "X", date(2026, 12, 22), date(2026, 12, 22), now=_NOW)
    assert [b.day for b in history.bars] == [date(2026, 12, 22)]
    assert history.actions == ()
    assert history.final_through == date(2026, 12, 22)


# Errors -------------------------------------------------------------------


def test_an_error_answer_is_a_provider_error():
    body = {"chart": {"result": None, "error": {"description": "No data found"}}}
    with pytest.raises(ProviderError, match="No data found"):
        parse(body, "X", None, date(2026, 12, 31))


def test_bars_other_than_daily_are_refused():
    with pytest.raises(ProviderError, match="not daily"):
        parse(_body(WEEK, granularity="1wk"), "X", None, date(2026, 12, 31))


class _Client:
    def __init__(self, answers: list) -> None:
        self.answers = answers
        self.urls: list = []

    def get_json(self, urls):
        self.urls.append(list(urls))
        answer = self.answers.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def test_an_unknown_symbol_is_said_so():
    provider = YahooChart(client=_Client([NotFound("404")]))  # type: ignore[arg-type]
    with pytest.raises(UnknownSymbol):
        provider.history("NOPE", None, date(2026, 12, 23))


def test_history_asks_both_hosts_and_parses_the_answer():
    client = _Client([_body(WEEK)])
    provider = YahooChart(client=client, clock=lambda: _NOW)  # type: ignore[arg-type]
    history = provider.history("X", date(2026, 12, 21), date(2026, 12, 23))
    assert [u.split("/")[2] for u in client.urls[0]] == [
        "query1.finance.yahoo.com",
        "query2.finance.yahoo.com",
    ]
    assert history.final_through == date(2026, 12, 23)
    assert history.bars[0].close == Decimal("10.00000")
