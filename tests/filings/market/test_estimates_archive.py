"""Yahoo's history (docs/estimates.md, section 10): its quarterly record,
and its estimates page as the Internet Archive kept it, in each of the four
layouts Yahoo printed it in, with the EPS trend each page printed. The
pages are cut from real copies: Apple's of October 2003, February 2005,
January 2020, January 2023 and January 2025, and TSMC's of April 2014."""

from __future__ import annotations

import json
from datetime import date, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Optional

import pytest

from filings.market.estimates import yahoo_archive as archive
from filings.market.estimates.ingest import by_week, year_end_month
from filings.market.estimates.yahoo import parse_record, record_query
from filings.models.estimates import (
    EPS,
    EPS_GROWTH_LONG_TERM,
    LONG_TERM,
    QUARTER,
    REVENUE,
    YEAR,
    Capture,
    Estimate,
    StoredRow,
    TrendPoint,
)

FIXTURES = Path(__file__).parent / "fixtures"


def _page(name: str, timestamp: str, symbol: str = "AAPL", year_end: Optional[int] = 9):
    capture = Capture(timestamp, f"https://finance.yahoo.com/quote/{symbol}/analysis")
    body = (FIXTURES / f"yahoo_archive_{name}.html").read_bytes()
    return archive.read_page(capture, body, symbol, year_end)


def _by(page, metric, period, end=None):
    found = [
        e
        for e in page.estimates
        if e.metric == metric
        and e.period == period
        and (end is None or e.period_end == end)
    ]
    assert len(found) == 1, (metric, period, end, page.estimates)
    return found[0]


# --- The quarterly record -------------------------------------------------


def test_the_record_keeps_quarters_reported_and_leaves_other_events_out():
    page = json.loads((FIXTURES / "yahoo_record_aapl.json").read_text())
    record = parse_record([page], "AAPL", date(2026, 12, 27), "https://x", "USD")
    days = [r.reported_on for r in record.reports]
    # 2025-02-27 is a shareholder meeting Yahoo only expected (event 11).
    assert date(2025, 2, 27) not in days
    assert days == sorted(days)
    last = record.reports[-1]
    assert (last.reported_on, last.actual, last.estimate, last.currency) == (
        date(2025, 5, 1),
        Decimal("1.65"),
        Decimal("1.63"),
        "USD",
    )
    # A report at midnight in New York (05:00 UTC) is that day's.
    assert record.reports[0].reported_on == date(1999, 10, 13)


def test_the_record_asks_for_its_columns():
    query = record_query("AAPL", 100)
    assert query["offset"] == 100
    assert {"startdatetime", "epsactual", "epsestimate"} <= set(query["includeFields"])
    assert query["query"] == {"operator": "eq", "operands": ["ticker", "AAPL"]}


# --- Listing the archive's copies ----------------------------------------


def test_only_the_symbols_own_page_is_a_copy_of_it():
    rows = [
        ["timestamp", "original", "statuscode", "mimetype"],
        ["20040413074954", "http://finance.yahoo.com/q/ae?s=aapl", "200", "text/html"],
        ["20040413090000", "http://finance.yahoo.com/q/ae?s=AAPL", "200", "text/html"],
        [
            "20050101000000",
            "http://finance.yahoo.com/q/ae?s=AAPL.MX",
            "200",
            "text/html",
        ],
        [
            "20060101000000",
            "http://finance.yahoo.com/q/ae?s=AAPL+Analyst",
            "200",
            "text/html",
        ],
        [
            "20180423000700",
            "https://finance.yahoo.com/quote/AAPL/analysis/",
            "200",
            "text/html",
        ],
        [
            "20190101000000",
            "https://finance.yahoo.com/quote/AAPLX/analysis",
            "200",
            "text/html",
        ],
        [
            "20190102000000",
            "https://finance.yahoo.com/quote/AAPL/analysis?p=AAPL",
            "200",
            "text/html",
        ],
        [
            "20190103000000",
            "https://finance.yahoo.com/quote/AAPL/analysis",
            "200",
            "image/png",
        ],
    ]
    found = archive.captures_of(rows, "AAPL")
    assert [c.timestamp for c in found] == [
        "20040413074954",  # the first of its day
        "20060101000000",
        "20180423000700",
        "20190102000000",
    ]


def test_a_copy_is_dated_in_new_york_and_read_as_received():
    capture = Capture("20180423000700", "https://finance.yahoo.com/quote/AAPL/analysis")
    assert archive.day_of(capture) == date(2018, 4, 22)
    assert capture.url == (
        "https://web.archive.org/web/20180423000700id_/"
        "https://finance.yahoo.com/quote/AAPL/analysis"
    )
    assert "id_" not in capture.link


def test_copies_are_taken_a_week_at_a_time():
    captures = [
        Capture(t, "u")
        for t in (
            "20240101120000",
            "20240103120000",
            "20240108120000",
            "20240102120000",
        )
    ]
    weeks = by_week(captures, archive.day_of)
    assert {k: [c.timestamp for c in v] for k, v in weeks.items()} == {
        (2024, 1): ["20240101120000", "20240102120000", "20240103120000"],
        (2024, 2): ["20240108120000"],
    }


def test_the_year_end_month_is_the_one_most_year_rows_name():
    def row(end):
        return StoredRow(1, "provider", (EPS, YEAR, end), end, end, ())

    rows = [row(date(2026, 9, 30)), row(date(2027, 9, 30)), row(date(2026, 10, 31))]
    assert year_end_month(rows) == 9
    assert year_end_month([]) is None


# --- The four layouts -----------------------------------------------------


def test_a_2005_table_page_names_its_periods_by_month():
    page = _page("aapl_2005", "20050217123519")
    assert page.layout == archive.TABLE
    assert page.as_of == date(2005, 2, 17)
    eps = _by(page, EPS, YEAR, date(2005, 9, 30))
    assert (eps.mean, eps.low, eps.high, eps.analysts, eps.year_ago) == (
        Decimal("2.05"),
        Decimal("1.85"),
        Decimal("2.25"),
        23,
        Decimal("0.74"),
    )
    assert _by(page, EPS, YEAR, date(2006, 9, 30)).mean == Decimal("2.41")
    revenue = _by(page, REVENUE, QUARTER, date(2005, 3, 31))
    assert revenue.mean == Decimal("3010000000")
    assert revenue.analysts == 18
    assert _by(page, EPS_GROWTH_LONG_TERM, LONG_TERM).mean == Decimal("0.200")
    # No currency printed before about 2010.
    assert eps.currency is None
    quotes = dict(page.quotes)
    assert quotes[eps.group] == (
        "Earnings Est | Current Year Sep-05: Avg. Estimate 2.05; No. of Analysts 23; "
        "Low Estimate 1.85; High Estimate 2.25; Year Ago EPS 0.74"
    )


def test_a_2003_page_names_no_period_so_its_periods_follow_its_history():
    page = _page("aapl_2003", "20031008222533")
    quarters = sorted(
        (e.period_end, e.mean)
        for e in page.estimates
        if e.metric == EPS and e.period == QUARTER
    )
    # The history's last quarter is June 2003, and the current quarter's
    # year-ago figure, 0.02, is the history's first actual (September 2002).
    assert quarters == [
        (date(2003, 9, 30), Decimal("0.07")),
        (date(2003, 12, 31), Decimal("0.13")),
    ]
    # The current year is the one the current quarter closes, fiscal 2003.
    eps = _by(page, EPS, YEAR, date(2003, 9, 30))
    assert (eps.mean, eps.analysts, eps.year_ago) == (
        Decimal("0.19"),
        13,
        Decimal("0.33"),
    )
    assert _by(page, EPS, YEAR, date(2004, 9, 30)).mean == Decimal("0.35")
    assert _by(page, REVENUE, YEAR, date(2004, 9, 30)).mean == Decimal("6800000000")
    assert dict(page.quotes)[eps.group] == (
        "Earnings Est | Current Year: Avg. Estimate 0.19; No. of Analysts 13; "
        "Low Estimate 0.17; High Estimate 0.20; Year Ago EPS 0.33"
    )
    assert _by(page, EPS_GROWTH_LONG_TERM, LONG_TERM).mean == Decimal("0.125")


def test_an_undated_year_ends_in_the_listings_year_end_month():
    # Years ending in January: the September quarter falls in the year
    # ending January 2004.
    page = _page("aapl_2003", "20031008222533", year_end=1)
    years = sorted(
        e.period_end for e in page.estimates if e.metric == EPS and e.period == YEAR
    )
    assert years == [date(2004, 1, 31), date(2005, 1, 31)]
    # Without the month a year with no period printed is left out.
    page = _page("aapl_2003", "20031008222533", year_end=None)
    assert not [e for e in page.estimates if e.period == YEAR]
    assert len([e for e in page.estimates if e.period == QUARTER]) == 4


def test_a_stored_payload_reads_as_its_page_did():
    page = _page("aapl_2003", "20031008222533")
    again = archive.read_payload(page.payload, "AAPL", page.as_of, 9)
    assert sorted(str(e) for e, _ in again) == sorted(str(e) for e in page.estimates)
    assert dict((e.group, q) for e, q in again) == dict(page.quotes)
    json_page = _page("aapl_2020", "20200128032341")
    again = archive.read_payload(json_page.payload, "AAPL", json_page.as_of)
    assert {e.group for e, _ in again} == {e.group for e in json_page.estimates}


def test_a_page_whose_quarters_do_not_follow_its_history_gives_none():
    body = (FIXTURES / "yahoo_archive_aapl_2003.html").read_text()
    # The current quarter's year-ago EPS no longer matches September 2002.
    broken = body.replace(
        "<span>Year Ago EPS</span>\n<span>0.02</span>",
        "<span>Year Ago EPS</span>\n<span>0.09</span>",
        1,
    )
    assert broken != body
    capture = Capture("20031008222533", "http://finance.yahoo.com/q/ae?s=AAPL")
    page = archive.read_page(capture, broken.encode(), "AAPL", 9)
    assert page is not None
    assert [e.metric for e in page.estimates] == [EPS_GROWTH_LONG_TERM]


def test_a_2014_page_names_its_currency_and_periods_by_short_years():
    page = _page("tsm_2014", "20140413090351", "TSM", 12)
    eps = _by(page, EPS, QUARTER, date(2014, 3, 31))
    assert (eps.mean, eps.analysts, eps.currency) == (Decimal("0.29"), 3, "USD")
    # TSMC's revenue in US dollars, where the live API gives New Taiwan.
    revenue = _by(page, REVENUE, YEAR, date(2015, 12, 31))
    assert (revenue.mean, revenue.currency) == (Decimal("25860000000"), "USD")


def test_a_2023_page_names_a_year_by_its_year_alone():
    page = _page("aapl_2023", "20230111160642")
    assert page.layout == archive.TABLE
    assert _by(page, EPS, QUARTER, date(2022, 12, 31)).mean == Decimal("1.97")
    assert _by(page, EPS, YEAR, date(2023, 9, 30)).mean == Decimal("6.19")
    assert _by(page, EPS, YEAR, date(2024, 9, 30)).analysts == 35
    assert _by(page, EPS_GROWTH_LONG_TERM, LONG_TERM).mean == Decimal("0.0873")


def test_a_year_alone_without_the_year_end_month_is_left_out():
    page = _page("aapl_2023", "20230111160642", year_end=None)
    assert not [e for e in page.estimates if e.period == YEAR]
    assert _by(page, EPS, QUARTER, date(2022, 12, 31)).mean == Decimal("1.97")


def test_years_that_do_not_follow_the_quarters_are_left_out():
    quarter = ("Current Qtr", QUARTER, date(2022, 12, 31), False)

    def year(end):
        return ("Current Year", YEAR, end, False)

    assert archive._years_ok(
        [quarter, year(date(2023, 9, 30)), year(date(2024, 9, 30))]
    )
    # A year that ended before the quarter Yahoo had not rolled past.
    assert archive._years_ok(
        [quarter, year(date(2022, 9, 30)), year(date(2023, 9, 30))]
    )
    # A year named by its start, or two years not a year apart.
    assert not archive._years_ok(
        [quarter, year(date(2022, 6, 30)), year(date(2023, 6, 30))]
    )
    assert not archive._years_ok(
        [quarter, year(date(2023, 9, 30)), year(date(2025, 9, 30))]
    )


def test_a_2020_page_carries_the_quote_summary_without_currencies():
    page = _page("aapl_2020", "20200128032341")
    assert page.layout == archive.APP_MAIN
    eps = _by(page, EPS, YEAR, date(2020, 9, 30))
    # Before the 2020 split, and in the price's currency.
    assert (eps.mean, eps.analysts, eps.currency) == (Decimal("13.14"), 42, "USD")
    assert _by(page, EPS_GROWTH_LONG_TERM, LONG_TERM).mean == Decimal("0.105399996")
    assert json.loads(page.payload)["layout"] == archive.APP_MAIN


def test_a_2025_page_embeds_the_response_it_fetched():
    page = _page("aapl_2025", "20250112150805")
    assert page.layout == archive.SVELTEKIT
    eps = _by(page, EPS, YEAR, date(2025, 9, 30))
    assert (eps.mean, eps.analysts, eps.currency) == (Decimal("7.38921"), 39, "USD")


def test_a_page_with_no_consensus_reads_as_nothing():
    capture = Capture("20190101000000", "https://finance.yahoo.com/quote/AAPL/analysis")
    body = b"<html><body><p>Before you continue to Yahoo</p></body></html>"
    assert archive.read_page(capture, body, "AAPL", 9) is None
    kept = json.loads(archive.unread(capture, body))
    assert kept["layout"] is None and kept["text"] == ["Before you continue to Yahoo"]


@pytest.mark.parametrize(
    "text, value",
    [
        ("0.43", Decimal("0.43")),
        ("-1.05", Decimal("-1.05")),
        ("(0.05)", Decimal("-0.05")),
        ("1.70B", Decimal("1700000000")),
        ("106B", Decimal("106000000000")),
        ("850.5M", Decimal("850500000")),
        ("12.5%", Decimal("0.125")),
        ("1,234.5", Decimal("1234.5")),
        ("N/A", None),
        ("", None),
        ("n.m.", None),
        ("NaN", None),
        ("Infinity", None),
        ("-inf", None),
    ],
)
def test_printed_figures(text, value):
    assert archive.figure(text) == value


class _Cdx:
    """Answers the listing of each page address, or fails it."""

    def __init__(self, answers):
        self.answers = answers

    def get_json(self, urls, params):
        answer = self.answers[params["url"]]
        if isinstance(answer, Exception):
            raise answer
        return answer


def test_a_listing_that_fails_for_one_page_reads_the_other():
    import requests

    from filings.market.estimates.provider import ProviderError

    newer = [
        ["timestamp", "original", "statuscode", "mimetype"],
        [
            "20190102000000",
            "https://finance.yahoo.com/quote/AAPL/analysis",
            "200",
            "text/html",
        ],
    ]
    source = archive.YahooArchive(
        _Cdx(
            {
                "finance.yahoo.com/q/ae?s=AAPL": requests.HTTPError("503"),
                "finance.yahoo.com/quote/AAPL/analysis": newer,
            }
        )
    )
    assert [c.timestamp for c in source.captures("AAPL")] == ["20190102000000"]

    down = archive.YahooArchive(
        _Cdx(
            {
                "finance.yahoo.com/q/ae?s=AAPL": requests.HTTPError("503"),
                "finance.yahoo.com/quote/AAPL/analysis": ValueError("no body"),
            }
        )
    )
    with pytest.raises(ProviderError, match="listed no copies"):
        down.captures("AAPL")


# --- The page's EPS trend ---------------------------------------------------


def _recalled(page, end: date) -> dict:
    return {
        p.day: (p.mean, p.currency, q)
        for p, q in page.recalled
        if p.group == (EPS, YEAR, end)
    }


def test_a_table_page_gives_its_eps_trend_with_the_row_it_was_read_from():
    page = _page("aapl_2023", "20230111160642")
    assert _recalled(page, date(2024, 9, 30)) == {
        date(2023, 1, 4): (
            Decimal("6.75"),
            "USD",
            "EPS Trend | Next Year 2024: 7 Days Ago 6.75",
        ),
        date(2022, 12, 12): (
            Decimal("6.8"),
            "USD",
            "EPS Trend | Next Year 2024: 30 Days Ago 6.8",
        ),
        date(2022, 11, 12): (
            Decimal("6.81"),
            "USD",
            "EPS Trend | Next Year 2024: 60 Days Ago 6.81",
        ),
        date(2022, 10, 13): (
            Decimal("6.89"),
            "USD",
            "EPS Trend | Next Year 2024: 90 Days Ago 6.89",
        ),
    }
    # Four days before the copy for each of its four periods, EPS only: the
    # current estimate is the page's own figure.
    assert len(page.recalled) == 16
    assert {p.metric for p, _ in page.recalled} == {EPS}


def test_a_page_to_2016_heads_its_trend_eps_trends():
    page = _page("aapl_2003", "20031008222533")
    found = _recalled(page, date(2004, 9, 30))
    assert {day: mean for day, (mean, _, _) in found.items()} == {
        date(2003, 10, 1): Decimal("0.35"),
        date(2003, 9, 8): Decimal("0.35"),
        date(2003, 8, 9): Decimal("0.34"),
        date(2003, 7, 10): Decimal("0.28"),
    }
    # The page names no currency, as its estimates have none.
    assert {currency for _, currency, _ in found.values()} == {None}
    assert found[date(2003, 7, 10)][2] == "EPS Trends | Next Year: 90 Days Ago 0.28"


def test_a_json_page_gives_its_eps_trend_in_the_price_currency():
    page = _page("aapl_2020", "20200128032341")
    found = _recalled(page, date(2021, 9, 30))
    assert found[date(2019, 10, 29)] == (Decimal("14.61"), "USD", "")
    assert len(page.recalled) == 16
    assert len(_page("aapl_2025", "20250112150805").recalled) == 16


def test_a_trend_column_that_does_not_line_up_with_the_estimates_is_left_out():
    body = (FIXTURES / "yahoo_archive_aapl_2023.html").read_text()
    # The trend's current estimate of the next year is no longer the EPS
    # table's 6.74: the column is not read, the others are.
    at = body.index("<span>Current Estimate</span>")
    cut = at + body[at:].index("<span>6.74</span>")
    broken = body[:cut] + "<span>6.70</span>" + body[cut + len("<span>6.74</span>") :]
    capture = Capture("20230111160642", "https://finance.yahoo.com/quote/AAPL/analysis")
    page = archive.read_page(capture, broken.encode(), "AAPL", 9)
    assert page is not None
    ends = {p.period_end for p, _ in page.recalled}
    assert date(2024, 9, 30) not in ends and date(2023, 9, 30) in ends
    # A year the estimates do not date (no year-end month) is not read either.
    page = _page("aapl_2023", "20230111160642", year_end=None)
    assert {p.period for p, _ in page.recalled} == {QUARTER}


def test_a_stored_payload_recalls_what_its_page_did():
    for name, timestamp in (
        ("aapl_2023", "20230111160642"),
        ("aapl_2020", "20200128032341"),
    ):
        page = _page(name, timestamp)
        again = archive.recall_payload(page.payload, "AAPL", page.as_of, 9)
        assert again == list(page.recalled)


def test_a_recalled_mean_its_own_neighbours_contradict_is_left_out():
    end = date(2023, 12, 31)
    copy = date(2023, 6, 27)

    def point(days: int, mean: str) -> tuple:
        day = copy - timedelta(days=days)
        return (TrendPoint(EPS, YEAR, end, day, Decimal(mean), "USD"), f"{days}")

    estimate = Estimate(EPS, YEAR, end, Decimal("9.86"), None, None, 20, None, "USD")
    # Moody's page of 2023-06-27: 66.67 sixty days back, 9.85 and 9.29 beside.
    points = [point(7, "9.86"), point(30, "9.85"), point(60, "66.67")]
    points.append(point(90, "9.29"))
    kept = archive.without_misprints(points, [estimate])
    assert [q for _, q in kept] == ["7", "30", "90"]
    # A move stands: the farthest figure, and a figure whose neighbours
    # disagree too.
    moved = [point(7, "9.86"), point(30, "9.85"), point(60, "9.80")]
    moved.append(point(90, "3.00"))
    assert archive.without_misprints(moved, [estimate]) == moved
    stepped = [point(7, "9.86"), point(30, "3.10"), point(60, "3.00")]
    assert archive.without_misprints(stepped, [estimate]) == stepped
    # The current estimate is the 7 days' neighbour.
    early = [point(7, "30.0"), point(30, "9.80")]
    assert archive.without_misprints(early, [estimate]) == early[1:]


def test_a_rows_address_names_the_copy_it_was_read_from():
    link = "https://web.archive.org/web/20140611183011/https://finance.yahoo.com/q/ae?s=AAPL"
    capture = Capture.from_link(link)
    assert capture == Capture("20140611183011", "https://finance.yahoo.com/q/ae?s=AAPL")
    assert capture is not None and capture.link == link
    assert Capture.from_link(capture.url) == capture
    assert archive.day_of(capture) == date(2014, 6, 11)
    for other in (None, "", "https://finance.yahoo.com/q/ae?s=AAPL"):
        assert Capture.from_link(other) is None
    assert Capture.from_link("https://web.archive.org/web/2014/x") is None
