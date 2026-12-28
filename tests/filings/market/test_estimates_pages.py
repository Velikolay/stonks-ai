"""Reading a consensus from public pages for the agent tier
(docs/estimates.md, section 11): :mod:`filings.market.estimates.pages` on
excerpts of the pages as they read on 2026-12-27."""

from __future__ import annotations

from decimal import Decimal

from filings.market.estimates.pages import (
    ANCHOR,
    FAR,
    RATE,
    Consensus,
    page_text,
    place_finviz,
    place_wallstreetzen,
    quarter_after,
    read_finviz,
    read_wallstreetzen,
    wallstreetzen_url,
)

APPLE_WSZ = page_text(
    "<div><p>On average, analysts forecast that AAPL's EPS will be $9.63 for "
    "2027, with the lowest EPS forecast at $8.00, and the highest EPS forecast "
    "at $10.75. On average, analysts forecast that AAPL's EPS will be $10.73 "
    "for 2028, with the lowest EPS forecast at $8.19, and the highest EPS "
    "forecast at $12.76. In 2029, AAPL's EPS is forecast to hit $11.88 (min: "
    "$8.37, max: $14.04).</p><script>var x = 'EPS will be $1 for 2030';</script>"
    "<h2>What is AAPL <span>'s</span> revenue in the next 3 years based on "
    "estimates from 44 analyst<span>s</span>?</h2> <div>Avg 1 year Forecast "
    "$539.0B +12.56%</div> <div>Avg 2 year Forecast $577.9B +20.69%</div> "
    "<div>Avg 3 year Forecast $609.4B +27.27%</div><p>Apple 's revenue in 2026 "
    "is $478,834,000,000 . On average, 44 Wall Street analysts forecast AAPL's "
    "revenue for 2027 to be $7,832,497,325,632,000</p></div>"
)

APPLE_YAHOO = [
    Consensus("eps", 2027, 1, Decimal("2.91853"), "USD"),
    Consensus("eps", 2027, 0, Decimal("9.43394"), "USD"),
    Consensus("eps", 2028, 0, Decimal("10.59860"), "USD"),
    Consensus("revenue", 2027, 0, Decimal("528653000000"), "USD"),
    Consensus("revenue", 2028, 0, Decimal("571316000000"), "USD"),
]


def test_wallstreetzen_prints_three_eps_years_and_three_revenue_boxes():
    prints = read_wallstreetzen(APPLE_WSZ)
    eps = [(p.year, p.mean, p.low, p.high) for p in prints if p.metric == "eps"]
    assert eps == [
        (2027, Decimal("9.63"), Decimal("8.00"), Decimal("10.75")),
        (2028, Decimal("10.73"), Decimal("8.19"), Decimal("12.76")),
        (2029, Decimal("11.88"), Decimal("8.37"), Decimal("14.04")),
    ]
    revenue = [(p.order, p.mean) for p in prints if p.metric == "revenue"]
    assert revenue == [
        (1, Decimal("539.0") * 10**9),
        (2, Decimal("577.9") * 10**9),
        (3, Decimal("609.4") * 10**9),
    ]
    # The quote is the page's own sentence; the garbled revenue sentence
    # and the script are not read.
    assert prints[2].quote == (
        "In 2029, AAPL's EPS is forecast to hit $11.88 (min: $8.37, max: $14.04)."
    )
    assert all(p.currency == "USD" for p in prints)


def test_a_page_whose_anchors_agree_gives_its_third_year():
    placed, problems = place_wallstreetzen(read_wallstreetzen(APPLE_WSZ), APPLE_YAHOO)
    assert problems == []
    got = {(p.printed.metric, p.fiscal_year): p for p in placed}
    assert {k: p.role for k, p in got.items()} == {
        ("eps", 2027): ANCHOR,
        ("eps", 2028): ANCHOR,
        ("eps", 2029): FAR,
        ("revenue", 2027): ANCHOR,
        ("revenue", 2028): ANCHOR,
        ("revenue", 2029): FAR,
    }
    assert round(got[("eps", 2027)].off or 0, 4) == 0.0208
    assert got[("eps", 2029)].printed.mean == Decimal("11.88")
    assert got[("eps", 2029)].fiscal_quarter == 0


def test_page_labels_a_year_late_are_read_on_the_providers_years():
    # Microsoft's boxes open on the fiscal year just closed.
    text = page_text(
        "What is MSFT 's revenue in the next 3 years based on estimates from 50 "
        "analysts? Avg 1 year Forecast $331.8B +5.0% Avg 2 year Forecast "
        "$385.0B +16.0% Avg 3 year Forecast $440.0B +32.6%"
    )
    yahoo = [
        Consensus("revenue", 2027, 0, Decimal("383000000000"), "USD"),
        Consensus("revenue", 2028, 0, Decimal("437000000000"), "USD"),
    ]
    placed, problems = place_wallstreetzen(read_wallstreetzen(text), yahoo)
    assert problems == []
    assert [(p.fiscal_year, p.role, p.printed.order) for p in placed] == [
        (2027, ANCHOR, 2),
        (2028, ANCHOR, 3),
    ]


def test_a_page_off_its_anchors_gives_nothing_of_that_metric():
    yahoo = [
        Consensus("eps", 2027, 0, Decimal("9.43394"), "USD"),
        Consensus("eps", 2028, 0, Decimal("11.50"), "USD"),
        Consensus("revenue", 2027, 0, Decimal("528653000000"), "USD"),
        Consensus("revenue", 2028, 0, Decimal("571316000000"), "USD"),
    ]
    placed, problems = place_wallstreetzen(read_wallstreetzen(APPLE_WSZ), yahoo)
    assert {p.printed.metric for p in placed} == {"revenue"}
    assert len(problems) == 1 and problems[0].startswith(
        "wallstreetzen eps: the page's figures for fiscal 2027 and 2028 are not "
        "within 5%"
    )


def test_another_currency_or_a_single_provider_year_reads_nothing():
    in_twd = [
        Consensus("revenue", 2026, 0, Decimal("539000000000"), "TWD"),
        Consensus("revenue", 2027, 0, Decimal("577900000000"), "TWD"),
        Consensus("eps", 2027, 0, Decimal("9.63"), "USD"),
    ]
    placed, problems = place_wallstreetzen(read_wallstreetzen(APPLE_WSZ), in_twd)
    assert placed == []
    assert any("names 1 fiscal year" in p for p in problems)
    assert any("revenue: the page prints USD, the provider TWD" in p for p in problems)


def test_a_page_with_no_forecast_says_so():
    assert place_wallstreetzen(
        read_wallstreetzen("ASML Holding stock"), APPLE_YAHOO
    ) == (
        [],
        ["wallstreetzen: the page prints no forecast"],
    )


APPLE_FINVIZ = page_text(
    "<td>EPS (ttm)</td><td>8.97</td><td>EPS next Y</td><td>10.48</td>"
    "<td>EPS next Q</td><td>2.90</td><td>EPS this Y</td><td>4.80%</td>"
    "<td>EPS next Y</td><td>11.33%</td><td>EPS next 5Y</td><td>8.56%</td>"
)


def test_finviz_gives_its_rate_where_its_next_quarter_and_year_agree():
    prints = read_finviz(APPLE_FINVIZ)
    assert [(p.quote, p.mean) for p in prints] == [
        ("EPS next Y 10.48", Decimal("10.48")),
        ("EPS next Q 2.90", Decimal("2.90")),
        ("EPS next 5Y 8.56%", Decimal("0.0856")),
    ]
    placed, problems = place_finviz(prints, APPLE_YAHOO)
    assert problems == []
    assert [(p.role, p.fiscal_year, p.fiscal_quarter) for p in placed] == [
        (ANCHOR, 2028, 0),
        (ANCHOR, 2027, 1),
        (RATE, None, None),
    ]
    assert placed[2].printed.currency is None


def test_finviz_rate_is_not_read_beside_an_eps_figure_off_the_provider():
    yahoo = [c for c in APPLE_YAHOO if c.fiscal_quarter == 0] + [
        Consensus("eps", 2027, 1, Decimal("3.40"), "USD")
    ]
    placed, problems = place_finviz(read_finviz(APPLE_FINVIZ), yahoo)
    assert [p.role for p in placed] == [ANCHOR]
    assert any("EPS next Q 2.90 is not within 5%" in p for p in problems)
    assert any("EPS next 5Y 8.56% is not read" in p for p in problems)


def test_finviz_next_quarter_is_the_one_after_the_latest_reported():
    # Yahoo names Costco's third quarter once its first was reported, and
    # no second: Finviz's next quarter is the second, set against nothing,
    # and its rate rests on the year, which agrees.
    yahoo = [c for c in APPLE_YAHOO if c.fiscal_quarter == 0] + [
        Consensus("eps", 2027, 3, Decimal("3.40"), "USD")
    ]
    placed, problems = place_finviz(read_finviz(APPLE_FINVIZ), yahoo, (2027, 2))
    assert [(p.role, p.fiscal_year, p.fiscal_quarter) for p in placed] == [
        (ANCHOR, 2028, 0),
        (RATE, None, None),
    ]
    assert problems == [
        "finviz: EPS next Q is fiscal 2027 Q2, which the provider has no figure "
        "for; not compared, not recorded"
    ]
    # Where the provider names that quarter, it is the one compared.
    placed, problems = place_finviz(read_finviz(APPLE_FINVIZ), APPLE_YAHOO, (2027, 1))
    assert problems == []
    assert [p.fiscal_quarter for p in placed] == [0, 1, None]
    assert quarter_after((2026, 4)) == (2027, 1)
    assert quarter_after((2027, 1)) == (2027, 2)


def test_the_forecast_page_of_a_listing():
    assert wallstreetzen_url("AAPL", "Nasdaq") == (
        "https://www.wallstreetzen.com/stocks/us/nasdaq/aapl/stock-forecast"
    )
