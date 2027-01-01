"""Yahoo's consensus adapter on recorded responses (2026-12-26): Apple's four
periods and their trend, TSM's two currencies, Costco's stale quarter, and
the crumb it asks with."""

from __future__ import annotations

import json
from datetime import date, datetime, timezone
from decimal import Decimal
from pathlib import Path
from typing import Any, List, Optional

import pytest

from filings.market.estimates import PROVIDERS, provider
from filings.market.estimates.provider import CrumbRefused, ProviderError, UnknownSymbol
from filings.market.estimates.yahoo import (
    CRUMB_URLS,
    MODULES,
    YahooEstimates,
    canonical,
    day_of,
    number,
    parse,
)
from filings.market.http import NotFound, Unauthorized
from filings.models.estimates import EPS, QUARTER, REVENUE, YEAR

FIXTURES = Path(__file__).parent / "fixtures"
AS_OF = date(2026, 12, 26)


def _body(ticker: str) -> Any:
    return json.loads((FIXTURES / f"yahoo_estimates_{ticker}.json").read_bytes())


def _consensus(ticker: str):
    return parse(_body(ticker), ticker.upper(), AS_OF, "https://example/x")


def _estimate(consensus, metric, period, end):
    (found,) = [
        e
        for e in consensus.estimates
        if (e.metric, e.period, e.period_end) == (metric, period, end)
    ]
    return found


def test_apple_has_two_quarters_and_two_years_of_eps_and_revenue():
    apple = _consensus("aapl")
    assert {(e.metric, e.period, e.period_end) for e in apple.estimates} == {
        (metric, span, end)
        for metric in (EPS, REVENUE)
        for span, end in (
            (QUARTER, date(2026, 12, 31)),
            (QUARTER, date(2027, 3, 31)),
            (YEAR, date(2027, 9, 30)),
            (YEAR, date(2028, 9, 30)),
        )
    }
    fy27 = _estimate(apple, EPS, YEAR, date(2027, 9, 30))
    assert (fy27.mean, fy27.low, fy27.high, fy27.analysts) == (
        Decimal("9.43394"),
        Decimal("8.16"),
        Decimal("10.28"),
        40,
    )
    assert (fy27.year_ago, fy27.currency) == (Decimal("8.98"), "USD")
    revenue = _estimate(apple, REVENUE, QUARTER, date(2026, 12, 31))
    assert revenue.mean == Decimal(156_576_228_620)
    assert revenue.analysts == 23


def test_the_trend_is_dated_back_from_the_day_of_the_response():
    apple = _consensus("aapl")
    fy27 = [p for p in apple.trend if p.period_end == date(2027, 9, 30)]
    assert {(p.day, p.mean) for p in fy27} == {
        (date(2026, 12, 19), Decimal("9.43644")),
        (date(2026, 11, 26), Decimal("9.42944")),
        (date(2026, 10, 27), Decimal("9.59083")),
        (date(2026, 9, 27), Decimal("9.60132")),
    }
    assert {p.metric for p in apple.trend} == {EPS}


def test_each_metric_keeps_its_own_currency():
    tsm = _consensus("tsm")
    year = date(2026, 12, 31)
    assert _estimate(tsm, EPS, YEAR, year).currency == "USD"
    assert _estimate(tsm, REVENUE, YEAR, year).currency == "TWD"
    # A quarter and a year that end on one day are two groups.
    assert _estimate(tsm, EPS, QUARTER, year).mean == Decimal("5.1641")


def test_a_reported_quarter_keeps_its_final_consensus_but_not_its_later_trend():
    costco = _consensus("cost")
    reported = date(2026, 11, 30)
    assert _estimate(costco, EPS, QUARTER, reported).mean == Decimal("4.94293")
    (actual,) = [a for a in costco.actuals if a.period_end == reported]
    assert (actual.reported_on, actual.actual, actual.estimate) == (
        date(2026, 12, 10),
        Decimal("5.66"),
        Decimal("4.94293"),
    )
    days = sorted(p.day for p in costco.trend if p.period_end == reported)
    assert days == [date(2026, 9, 27), date(2026, 10, 27), date(2026, 11, 26)]


def test_a_reported_year_keeps_no_trend_from_its_reported_day_on():
    # As Broadcom's 0y named fiscal 2026 after its fourth quarter was
    # reported: the year's results came out that day too.
    body = _body("aapl")
    trend = body["quoteSummary"]["result"][0]["earningsTrend"]["trend"]
    year = next(t for t in trend if t["period"] == "0y")
    year["endDate"] = "2026-09-30"  # reported on 2026-11-02
    consensus = parse(body, "AAPL", AS_OF, "u")
    days = sorted(
        p.day
        for p in consensus.trend
        if p.period == YEAR and p.period_end == date(2026, 9, 30)
    )
    assert days == [date(2026, 9, 27), date(2026, 10, 27)]
    assert _estimate(consensus, EPS, YEAR, date(2026, 9, 30)) is not None


def test_actuals_come_with_the_day_each_was_reported():
    apple = _consensus("aapl")
    assert [(a.period_end, a.reported_on, a.actual) for a in apple.actuals] == [
        (date(2025, 12, 31), date(2026, 1, 29), Decimal("2.84")),
        (date(2026, 3, 31), date(2026, 4, 30), Decimal("2.01")),
        (date(2026, 6, 30), date(2026, 7, 30), Decimal("2.02")),
        (date(2026, 9, 30), date(2026, 11, 2), Decimal("2.1")),
    ]
    assert apple.actuals[-1].estimate == Decimal("1.98483")
    assert (apple.next_earnings, apple.next_earnings_estimated) == (
        date(2027, 1, 28),
        True,
    )


def test_the_payload_is_the_response_as_received():
    # The fixture is the canonical response and the newline the repo's
    # end-of-file hook adds.
    raw = (FIXTURES / "yahoo_estimates_aapl.json").read_bytes()
    assert _consensus("aapl").payload == raw.rstrip(b"\n")
    assert raw.rstrip(b"\n") == canonical(json.loads(raw))


def test_a_period_with_no_analysts_or_no_mean_is_no_consensus():
    body = _body("aapl")
    trend = body["quoteSummary"]["result"][0]["earningsTrend"]["trend"]
    trend[0]["earningsEstimate"] = {"avg": {}, "numberOfAnalysts": {"raw": 0}}
    trend[1]["revenueEstimate"]["numberOfAnalysts"] = {"raw": 0}
    consensus = parse(body, "AAPL", AS_OF, "u")
    groups = {(e.metric, e.period_end) for e in consensus.estimates}
    assert (EPS, date(2026, 12, 31)) not in groups
    assert (REVENUE, date(2027, 3, 31)) not in groups
    assert len(consensus.estimates) == 6


def test_a_long_term_rate_is_read_where_yahoo_sends_one():
    body = _body("aapl")
    trend = body["quoteSummary"]["result"][0]["earningsTrend"]["trend"]
    trend.append({"period": "+5y", "endDate": None, "growth": {"raw": 0.12}})
    trend.append({"period": "-5y", "endDate": None, "growth": {"raw": 0.3}})
    consensus = parse(body, "AAPL", AS_OF, "u")
    rates = [e for e in consensus.estimates if e.period == "long_term"]
    assert [(r.metric, r.period_end, r.mean) for r in rates] == [
        ("eps_growth_long_term", None, Decimal("0.12"))
    ]


def test_an_error_answer_raises():
    error = {"quoteSummary": {"result": None, "error": {"description": "bad"}}}
    with pytest.raises(ProviderError, match="bad"):
        parse(error, "AAPL", AS_OF, "u")


def test_numbers_and_days_keep_what_was_sent():
    assert number({"raw": 2.91853}) == Decimal("2.91853")
    assert number({"raw": 156576228620}) == Decimal(156576228620)
    assert number({}) is None and number({"raw": float("nan")}) is None
    assert number({"raw": True}) is None
    assert day_of("2026-12-31") == date(2026, 12, 31)
    assert day_of({"raw": 1801170000, "fmt": "2027-01-28"}) == date(2027, 1, 28)
    # 2026-01-29 21:30 UTC is the afternoon in New York.
    assert day_of({"raw": 1769722200}) == date(2026, 1, 29)


class _Client:
    """Answers the adapter's requests from a script and records them."""

    def __init__(self, summaries: List[Any], crumbs: Optional[List[str]] = None):
        self.summaries = summaries
        self.crumbs = crumbs or ["crumb-1", "crumb-2"]
        self.calls: List[tuple] = []

    def visit(self, url: str) -> int:
        self.calls.append(("visit", url))
        return 404

    def get_text(self, urls, params=None) -> str:
        self.calls.append(("crumb", tuple(urls)))
        return self.crumbs.pop(0)

    def get_json(self, urls, params=None):
        self.calls.append(("summary", urls[0], dict(params or {})))
        answer = self.summaries.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer


def _clock() -> datetime:
    # 03:00 UTC on the 27th is still the 26th in New York.
    return datetime(2026, 12, 27, 3, 0, tzinfo=timezone.utc)


def test_the_crumb_is_fetched_once_and_sent_with_every_request():
    client = _Client([_body("aapl"), _body("tsm")])
    yahoo = YahooEstimates(client, clock=_clock)  # type: ignore[arg-type]
    apple = yahoo.consensus("AAPL")
    yahoo.consensus("TSM")
    kinds = [c[0] for c in client.calls]
    assert kinds == ["visit", "crumb", "summary", "summary"]
    assert client.calls[1][1] == CRUMB_URLS
    summaries = [c for c in client.calls if c[0] == "summary"]
    assert [s[2] for s in summaries] == [{"modules": MODULES, "crumb": "crumb-1"}] * 2
    assert apple.as_of == date(2026, 12, 26)
    assert "crumb" not in apple.url and apple.url.endswith(
        "earningsTrend%2CearningsHistory%2Cearnings%2CcalendarEvents%2CfinancialData%2CdefaultKeyStatistics%2CrecommendationTrend%2Cprice"
    )


def test_a_refused_crumb_is_fetched_again_once():
    client = _Client([Unauthorized("401 for x"), _body("aapl")])
    yahoo = YahooEstimates(client, clock=_clock)  # type: ignore[arg-type]
    assert yahoo.consensus("AAPL").estimates
    summaries = [c[2]["crumb"] for c in client.calls if c[0] == "summary"]
    assert summaries == ["crumb-1", "crumb-2"]
    assert [c[0] for c in client.calls].count("visit") == 2


def test_refused_twice_is_a_provider_error():
    client = _Client([Unauthorized("401"), Unauthorized("401")])
    yahoo = YahooEstimates(client, clock=_clock)  # type: ignore[arg-type]
    with pytest.raises(ProviderError, match="new crumb"):
        yahoo.consensus("AAPL")


def test_an_unknown_symbol_and_a_page_for_a_crumb_raise():
    yahoo = YahooEstimates(_Client([NotFound("x")]), clock=_clock)  # type: ignore[arg-type]
    with pytest.raises(UnknownSymbol):
        yahoo.consensus("NOSUCHTICKERZZ")
    page = YahooEstimates(  # type: ignore[arg-type]
        _Client([], crumbs=["<html>consent</html>"]), clock=_clock
    )
    with pytest.raises(ProviderError, match="no crumb"):
        page.consensus("AAPL")


def test_the_provider_is_chosen_by_name_or_environment(monkeypatch):
    assert set(PROVIDERS) == {"yahoo"}
    monkeypatch.setenv("ESTIMATES_PROVIDER", "Yahoo")
    assert provider().name == "yahoo"
    assert YahooEstimates().symbol_for(" brk.b ") == "BRK-B"
    with pytest.raises(ValueError, match="not one of"):
        provider("zacks")


class _Poster(_Client):
    """A client that also answers the record's POSTs."""

    def __init__(self, summaries: List[Any], pages: List[Any]):
        super().__init__(summaries)
        self.pages = pages

    def post_json(self, urls, body, params=None):
        self.calls.append(("record", urls[0], body, dict(params or {})))
        return self.pages.pop(0)


def test_a_summary_asks_the_modules_given_and_its_url_names_no_crumb():
    client = _Client([{"quoteSummary": {"result": [{}], "error": None}}])
    yahoo = YahooEstimates(client, clock=_clock)  # type: ignore[arg-type]
    body, url = yahoo.summary("KO", "earningsTrend,summaryDetail")
    assert body == {"quoteSummary": {"result": [{}], "error": None}}
    (asked,) = [c for c in client.calls if c[0] == "summary"]
    assert asked[2] == {"modules": "earningsTrend,summaryDetail", "crumb": "crumb-1"}
    assert url.endswith("/KO?modules=earningsTrend%2CsummaryDetail")
    assert yahoo.today() == date(2026, 12, 26)


def test_a_batch_quote_asks_every_symbol_at_once_and_raises_on_its_error():
    answer = {"quoteResponse": {"result": [{"symbol": "KO"}], "error": None}}
    client = _Client([answer, {"quoteResponse": {"result": [], "error": "bad"}}])
    yahoo = YahooEstimates(client, clock=_clock)  # type: ignore[arg-type]
    body, url = yahoo.batch_quote(["KO", "BRK-B"])
    assert body == answer
    assert client.calls[-1][2] == {"symbols": "KO,BRK-B", "crumb": "crumb-1"}
    assert "crumb" not in url and url.endswith("symbols=KO%2CBRK-B")
    with pytest.raises(ProviderError, match="batch quote: bad"):
        yahoo.batch_quote(["KO"])


def test_the_record_pages_are_kept_as_received():
    page = json.loads((FIXTURES / "yahoo_record_aapl.json").read_bytes())
    client = _Poster([], [page])
    yahoo = YahooEstimates(client, clock=_clock)  # type: ignore[arg-type]
    assert yahoo.record_pages("AAPL") == [page]
    (asked,) = [c for c in client.calls if c[0] == "record"]
    assert asked[3]["crumb"] == "crumb-1"
    # record() reads the same pages.
    again = YahooEstimates(_Poster([], [page]), clock=_clock)  # type: ignore[arg-type]
    assert again.record("AAPL").reports


def test_a_refused_crumb_page_is_a_refused_session():
    yahoo = YahooEstimates(  # type: ignore[arg-type]
        _Client([], crumbs=["<html>consent</html>"]), clock=_clock
    )
    with pytest.raises(CrumbRefused):
        yahoo.summary("AAPL")
