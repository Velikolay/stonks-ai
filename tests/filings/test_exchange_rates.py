"""Tests for a dated rate series."""

from datetime import date, datetime, timezone
from decimal import Decimal
from zoneinfo import ZoneInfo

import pytest
import requests

from filings.exchange_rates import convert_series, rate_on_or_before
from filings.market.rates import daily_rates, download_rates, h10_rows


class TestRateOnOrBefore:
    """A closed market uses the previous business day's rate."""

    def test_weekend_period_end_uses_the_prior_print(self):
        series = [
            (date(2024, 12, 30), Decimal("32.50")),
            (date(2024, 12, 31), Decimal("32.79")),
        ]
        assert rate_on_or_before(series, date(2024, 12, 31)) == Decimal("32.79")
        assert rate_on_or_before(series, date(2025, 1, 1)) == Decimal("32.79")
        assert rate_on_or_before(series, date(2024, 12, 29)) is None


class TestConvertSeries:
    """Every amount uses the rate on or before its own date."""

    def test_divides_each_amount(self):
        series = [(date(2024, 12, 31), Decimal("32.79"))]
        converted = convert_series([(date(2024, 12, 31), 2_894_307_700_000)], series)
        assert converted == [float(Decimal("2894307700000") / Decimal("32.79"))]

    def test_missing_rate_converts_nothing(self):
        series = [(date(2024, 12, 31), Decimal("0.96"))]
        assert (
            convert_series(
                [(date(2010, 12, 31), 100), (date(2024, 12, 31), 200)],
                series,
            )
            is None
        )


class _Response:
    """Minimal response for a scripted HTTP session."""

    def __init__(self, status_code: int, payload: dict, text: str = ""):
        self.status_code = status_code
        self._payload = payload
        self.text = text

    def json(self) -> dict:
        return self._payload

    def raise_for_status(self) -> None:
        if self.status_code >= 400:
            raise requests.HTTPError(response=self)


class _Session:
    """Records GET urls and answers from a handler."""

    def __init__(self, handler):
        self.calls: list[str] = []
        self._handler = handler

    def get(self, url: str, timeout: int = 30, headers: dict = None) -> _Response:
        self.calls.append(url)
        return self._handler(url)


def _stamp(day: date) -> int:
    return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())


def _yahoo(*bars: tuple) -> _Response:
    return _Response(
        200,
        {
            "chart": {
                "result": [
                    {
                        "timestamp": [_stamp(day) for day, _ in bars],
                        "indicators": {"quote": [{"close": [c for _, c in bars]}]},
                    }
                ]
            }
        },
    )


#: Two rows of an H.10 history page, as the Federal Reserve prints them.
H10_PAGE = """
<tr><th id="r1" headers="a1">27-DEC-24</th><td headers="a2 r1">32.7800</td></tr>
<tr><th id="r2" headers="a1">30-DEC-24</th><td headers="a2 r2">ND</td></tr>
<tr><th id="r3" headers="a1">31-DEC-24</th><td headers="a2 r3">32.7900</td></tr>
"""


class TestH10:
    """An H.10 page's rows, per US dollar."""

    def test_rows_skip_days_with_no_data(self):
        assert h10_rows("TWD", H10_PAGE, True) == [
            ("TWD", date(2024, 12, 27), Decimal("32.7800")),
            ("TWD", date(2024, 12, 31), Decimal("32.7900")),
        ]

    def test_a_currency_quoted_in_dollars_is_inverted(self):
        rows = h10_rows("EUR", H10_PAGE.replace("32.7", "1.0"), False)
        assert rows[0] == ("EUR", date(2024, 12, 27), Decimal("0.92592593"))


class TestDailyRates:
    """One source per currency, one request per span."""

    def test_the_ecb_span_is_one_request(self):
        def handler(url: str) -> _Response:
            return _Response(
                200,
                {"rates": {"2024-12-30": {"EUR": 0.9575}, "2024-12-31": {"EUR": 0.96}}},
            )

        session = _Session(handler)
        rows = daily_rates("EUR", date(2024, 12, 28), date(2024, 12, 31), session)
        assert rows == [
            ("EUR", date(2024, 12, 30), Decimal("0.95750000")),
            ("EUR", date(2024, 12, 31), Decimal("0.96000000")),
        ]
        assert session.calls == [
            "https://api.frankfurter.app/2024-12-28..2024-12-31?from=USD&to=EUR"
        ]

    def test_the_days_after_h10s_last_week_take_yahoos_close(self):
        def handler(url: str) -> _Response:
            if "federalreserve.gov" in url:
                return _Response(200, {}, H10_PAGE)
            return _yahoo((date(2025, 1, 2), 32.866999626159668))

        session = _Session(handler)
        rows = daily_rates("TWD", date(2024, 12, 27), date(2025, 1, 2), session)
        assert rows == [
            ("TWD", date(2024, 12, 27), Decimal("32.78000000")),
            ("TWD", date(2024, 12, 31), Decimal("32.79000000")),
            ("TWD", date(2025, 1, 2), Decimal("32.86699963")),
        ]
        assert "frankfurter" not in " ".join(session.calls)
        assert sum("finance.yahoo.com" in url for url in session.calls) == 1

    def test_a_currency_the_ecb_does_not_publish_falls_to_yahoo(self):
        def handler(url: str) -> _Response:
            if "frankfurter.app" in url:
                return _Response(404, {})
            return _yahoo((date(2024, 12, 31), 7.3))

        rows = daily_rates(
            "CNY", date(2024, 12, 30), date(2024, 12, 31), _Session(handler)
        )
        assert rows == [("CNY", date(2024, 12, 31), Decimal("7.30000000"))]

    def test_yahoos_bar_of_today_is_not_read(self):
        """Today's bar is partial (a weekend's, the week to come's)."""
        session = _Session(lambda url: _Response(404, {}))
        today = date.today()
        assert daily_rates("CNY", today, today, session) == []
        assert not any("yahoo" in url for url in session.calls)

    def test_yahoos_bars_are_dated_in_the_exchanges_zone(self):
        """Yahoo stamps a currency pair's bar at midnight in London, 23:00
        UTC the day before in summer time, and the day still trading at its
        latest print (a Monday's on Sunday evening): each is dated in
        London, and the London day still trading is left out."""
        now = int(datetime.now(timezone.utc).timestamp())
        london_today = datetime.now(ZoneInfo("Europe/London")).date()
        monday = date(2024, 7, 1)

        def handler(url: str) -> _Response:
            if "frankfurter.app" in url:
                return _Response(404, {})
            return _Response(
                200,
                {
                    "chart": {
                        "result": [
                            {
                                "meta": {"exchangeTimezoneName": "Europe/London"},
                                "timestamp": [_stamp(monday) - 3600, now],
                                "indicators": {"quote": [{"close": [32.504, 33.0]}]},
                            }
                        ]
                    }
                },
            )

        rows = daily_rates("CNY", date(2024, 6, 28), london_today, _Session(handler))
        assert rows == [("CNY", monday, Decimal("32.50400000"))]

    def test_an_h10_page_with_no_rates_is_a_failed_source(self):
        """A page whose layout no longer reads is not a span H.10 left
        unpublished: falling to Yahoo for it would replace H.10's rates."""

        def handler(url: str) -> _Response:
            if "federalreserve.gov" in url:
                return _Response(200, {}, "<html>moved</html>")
            return _yahoo((date(2024, 12, 31), 32.8))

        session = _Session(handler)
        with pytest.raises(requests.RequestException):
            daily_rates("TWD", date(2024, 12, 27), date(2024, 12, 31), session)
        assert not any("yahoo" in url for url in session.calls)

    def test_a_yahoo_host_with_no_closes_is_asked_of_the_other(self):
        def handler(url: str) -> _Response:
            if "frankfurter.app" in url:
                return _Response(404, {})
            if "query1." in url:
                return _yahoo()
            return _yahoo((date(2024, 12, 31), 7.3))

        session = _Session(handler)
        rows = daily_rates("CNY", date(2024, 12, 30), date(2024, 12, 31), session)
        assert rows == [("CNY", date(2024, 12, 31), Decimal("7.30000000"))]
        assert sum("finance.yahoo.com" in url for url in session.calls) == 2

    def test_a_failed_source_raises(self):
        def handler(url: str) -> _Response:
            return _Response(503, {})

        with pytest.raises(requests.HTTPError):
            daily_rates(
                "TWD", date(2024, 12, 27), date(2024, 12, 31), _Session(handler)
            )


class TestDownloadRates:
    """A period end takes the latest rate on or before it."""

    def test_weekend_reuses_the_business_day_before(self):
        def handler(url: str) -> _Response:
            return _Response(200, {"rates": {"2024-12-31": {"EUR": 0.96}}})

        session = _Session(handler)
        rows = download_rates(
            "EUR",
            [date(2025, 1, 1), date(2024, 12, 31), date(2099, 1, 1)],
            session,
        )
        assert rows == [("EUR", date(2024, 12, 31), Decimal("0.96000000"))]
        assert len(session.calls) == 1

    def test_a_failed_source_gives_no_rates(self):
        session = _Session(lambda url: _Response(503, {}))
        assert download_rates("TWD", [date(2024, 12, 31)], session) == []
