"""Ratio endpoints: the catalog, series by ratio, the two bases, components
and the errors; the daily market ratios, their caching and statistics, and
the latest ratios of several tickers."""

from datetime import date, datetime
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import ratios
from filings.db.prices import PricedListing
from filings.db.ratios import BASE_COLUMNS
from filings.ratios.catalog import DAILY_FIGURES, MARKET_RATIOS, RATIO_LIST, RATIOS


def _listing(ticker="AAPL", ticker_id=1, version="v1"):
    return PricedListing(
        ticker,
        ticker_id,
        1,
        ticker,
        "Nasdaq",
        "yahoo",
        "USD",
        date(1980, 12, 12),
        date(2026, 12, 24),
        date(2026, 12, 24),
        datetime(2026, 12, 24),
        version,
    )


BASES = [
    {
        "effective_date": date(2025, 10, 31),
        "fiscal_year": 2025,
        "fiscal_quarter": 4,
        "currency": "USD",
        "approximate_fields": [],
        "eps_ttm": Decimal("7.46"),
    },
    {
        "effective_date": date(2026, 1, 30),
        "fiscal_year": 2026,
        "fiscal_quarter": 1,
        "currency": "USD",
        # Shares outstanding from the weighted average count: the market
        # cap reads them, the P/E does not.
        "approximate_fields": ["shares"],
        "eps_ttm": Decimal("7.9"),
    },
]


def _client(rows=(), inputs=(), company=True, listings=None, bases=BASES, forward=()):
    found = {"AAPL": _listing()} if listings is None else listings
    db = SimpleNamespace(
        companies=SimpleNamespace(
            get_company_by_ticker=AsyncMock(
                return_value=SimpleNamespace(id=1) if company else None
            )
        ),
        prices=SimpleNamespace(
            listings=AsyncMock(
                side_effect=lambda names: {n: found[n] for n in names if n in found}
            )
        ),
        ratios=SimpleNamespace(
            get_period_ratios=AsyncMock(return_value=list(rows)),
            get_inputs=AsyncMock(return_value=list(inputs)),
            bases=AsyncMock(return_value=list(bases)),
            forward_bases=AsyncMock(return_value=list(forward)),
            # Each value, then whether P/E's EPS was at or below zero.
            daily=AsyncMock(
                return_value=[
                    (date(2026, 1, 2), 3.81234567e12, 36.123456789, 0),
                    (date(2026, 1, 9), 3.9e12, None, 1),
                ]
            ),
            daily_stats=AsyncMock(
                return_value={
                    "pe": {
                        "min": 30.0,
                        "max": 40.0,
                        "mean": 35.0,
                        "median": 34.5,
                        "p25": 32.1234567,
                        "p75": 37.0,
                        "percentile": 62.123456,
                    },
                    "market_cap": {
                        "min": 1e12,
                        "max": 4e12,
                        "mean": 2e12,
                        "median": 2e12,
                        "percentile": 99.0,
                    },
                }
            ),
            latest=AsyncMock(return_value={}),
            latest_period_ratios=AsyncMock(return_value=[]),
        ),
    )
    ratios.set_filings_db(db)
    app = FastAPI()
    app.include_router(ratios.router)
    return TestClient(app), db


def _ratio(ratio, year, value, original, numerator, denominator, quarter=0):
    return {
        "ratio": ratio,
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "period_end": date(year, 9, 28),
        "value": value,
        "original_value": original,
        "numerator": Decimal(numerator),
        "denominator": Decimal(denominator),
        "original_numerator": Decimal(numerator) if original is not None else None,
        "original_denominator": (
            Decimal(denominator) if original is not None else None
        ),
        "currency": None,
    }


def _input(key, year, value, source="statement"):
    return {
        "input": key,
        "granularity": "yearly",
        "fiscal_year": year,
        "fiscal_quarter": 0,
        "period_end": date(year, 9, 28),
        "value": Decimal(value),
        "original_value": Decimal(value),
        "currency": "USD",
        "source": source,
        "original_source": source,
        "source_url": "https://www.sec.gov/10k.htm",
        "source_quote": f"{key} | FY {year} | {value}",
    }


def test_the_catalog_lists_every_ratio_with_its_inputs_in_order():
    client, _ = _client()
    body = client.get("/ratios/catalog").json()
    assert [r["key"] for r in body] == [r.key for r in RATIO_LIST]
    roe = next(r for r in body if r["key"] == "roe")
    assert roe["inputs"] == ["net_income", "equity"]
    assert roe["granularities"] == ["ttm", "yearly"]
    assert roe["family"] == "period" and roe["unit"] == "percent"
    assert [r["display_order"] for r in body] == list(range(1, len(body) + 1))


def test_values_are_grouped_by_ratio_on_the_basis_asked_for():
    rows = [
        _ratio("gross_margin", 2023, 44.1, None, "1", "2"),
        _ratio("gross_margin", 2024, 46.2, 46.0, "1", "2"),
    ]
    client, db = _client(rows)
    body = client.get(
        "/ratios/periods",
        params={"ticker": "AAPL", "granularity": "yearly", "ratios": "gross_margin"},
    ).json()
    assert [s["ratio"] for s in body] == ["gross_margin"]
    assert [v["value"] for v in body[0]["values"]] == [44.1, 46.2]
    assert body[0]["values"][0]["original_value"] is None
    assert body[0]["basis"] == "restated"
    assert (
        "inputs" not in body[0]["values"][0] or body[0]["values"][0]["inputs"] is None
    )
    db.ratios.get_period_ratios.assert_awaited_once()
    db.ratios.get_inputs.assert_not_awaited()
    original = client.get(
        "/ratios/periods",
        params={
            "ticker": "AAPL",
            "granularity": "yearly",
            "ratios": "gross_margin",
            "basis": "original",
        },
    ).json()
    # A period with no first print is left out on the original basis.
    assert [v["value"] for v in original[0]["values"]] == [46.0]


def test_components_give_the_figures_divided_and_each_input_row_read():
    rows = [_ratio("roe", 2024, 157.4, 157.4, "93736", "59548")]
    inputs = [
        _input("net_income", 2024, "93736"),
        _input("equity", 2024, "56950"),
        _input("equity", 2023, "62146", source="kpi"),
        _input("revenue", 2024, "1"),
    ]
    client, db = _client(rows, inputs)
    body = client.get(
        "/ratios/periods",
        params={
            "ticker": "AAPL",
            "granularity": "yearly",
            "ratios": "roe",
            "components": "true",
            "fiscal_year_start": 2024,
        },
    ).json()
    value = body[0]["values"][0]
    assert (value["numerator"], value["denominator"]) == (93736.0, 59548.0)
    assert [(i["input"], i["fiscal_year"]) for i in value["inputs"]] == [
        ("net_income", 2024),
        ("equity", 2023),
        ("equity", 2024),
    ]
    assert value["inputs"][0]["label"] == "Net income"
    assert value["inputs"][0]["unit"] == "currency"
    # A statement line links to its filing; a KPI's quote scrolls to its row.
    assert value["inputs"][0]["source_link"] == "https://www.sec.gov/10k.htm"
    assert value["inputs"][1]["source_link"].startswith(
        "https://www.sec.gov/10k.htm#:~:text="
    )
    # The inputs are read from five years before the first asked, for a CAGR.
    assert db.ratios.get_inputs.await_args.kwargs["fiscal_year_start"] == 2019


def test_every_ratio_of_the_granularity_by_default():
    client, db = _client()
    client.get("/ratios/periods", params={"ticker": "AAPL", "granularity": "quarterly"})
    asked = db.ratios.get_period_ratios.await_args.args[2]
    assert "gross_margin" in asked and "roe" not in asked and "debt_to_equity" in asked


def test_unknown_ratios_tickers_and_granularities_are_refused():
    client, _ = _client()
    unknown = client.get(
        "/ratios/periods",
        params={"ticker": "AAPL", "granularity": "yearly", "ratios": "altman_z,roe"},
    )
    assert unknown.status_code == 422 and "altman_z" in unknown.json()["detail"]
    wrong = client.get(
        "/ratios/periods",
        params={"ticker": "AAPL", "granularity": "quarterly", "ratios": "roe"},
    )
    assert wrong.status_code == 422 and "roe (ttm, yearly)" in wrong.json()["detail"]
    assert (
        client.get(
            "/ratios/periods", params={"ticker": "AAPL", "granularity": "daily"}
        ).status_code
        == 422
    )
    client, _ = _client(company=False)
    assert (
        client.get(
            "/ratios/periods", params={"ticker": "ZZZZ", "granularity": "yearly"}
        ).status_code
        == 404
    )


def test_every_figure_a_market_ratio_holds_above_zero_has_words():
    for ratio in MARKET_RATIOS:
        for term in ratio.daily_positive:
            assert term in DAILY_FIGURES, (ratio.key, term)
    assert RATIOS["peg"].daily_figures == (
        "consensus EPS of the next twelve months or expected EPS growth"
    )
    assert RATIOS["market_cap"].daily_positive == ()


def test_the_catalog_names_the_market_family():
    client, _ = _client()
    body = {r["key"]: r for r in client.get("/ratios/catalog").json()}
    assert body["pe"]["family"] == "market" and body["pe"]["category"] == "valuation"
    assert body["roe"]["family"] == "period"
    assert {k for k, r in body.items() if r["family"] == "market"} == {
        r.key for r in MARKET_RATIOS
    }


def test_daily_ratios_are_rows_under_columns_with_the_bases_inside_the_window():
    client, db = _client()
    response = client.get(
        "/ratios/",
        params={
            "ticker": "aapl",
            "ratios": "market_cap,pe",
            "start": "2026-01-01",
            "end": "2026-06-30",
        },
    )
    assert response.status_code == 200
    body = response.json()
    assert body["columns"] == ["date", "market_cap", "pe"]
    # Catalog order, whatever order the request names them in.
    # The market cap needs no figure above zero, so it has no flag.
    expressions = db.ratios.daily.await_args.args[5]
    assert [k for k, _ in expressions] == [
        "market_cap",
        "pe",
        "pe__at_or_below_zero",
    ]
    assert dict(expressions)["pe"] == "CASE WHEN eps_ttm > 0 THEN p / eps_ttm END"
    assert (
        dict(expressions)["pe__at_or_below_zero"]
        == "CASE WHEN eps_ttm <= 0 THEN 1 ELSE 0 END"
    )
    # The flags say why a bar has no value, and stay out of the rows.
    assert body["rows"] == [
        ["2026-01-02", 3.81235e12, 36.1235],
        ["2026-01-09", 3.9e12, None],
    ]
    assert body["gaps"] == {
        "pe": [
            {
                "start": "2026-01-09",
                "end": "2026-01-09",
                "reason": "not_positive",
                "figures": "trailing EPS",
            }
        ]
    }
    assert body["basis"] == "as_known" and body["range"] is None
    assert body["currency"] == "USD" and body["requested"] == "AAPL"
    # The base that took effect in the window, not the one before it.
    assert body["bases"] == [
        {
            "effective_date": "2026-01-30",
            "fiscal_year": 2026,
            "fiscal_quarter": 1,
            "approximate": True,
            "approximate_ratios": ["market_cap"],
            "approximate_figures": ["shares outstanding"],
        }
    ]
    assert body["stats"] is None and not db.ratios.daily_stats.await_count
    assert response.headers["cache-control"] == "max-age=60"


def test_gaps_run_over_bars_with_no_value_and_break_where_the_reason_changes():
    """Amazon's 2023: no base before the window's first figures, then a
    trailing loss, a P/E again, and a forward P/E with no consensus."""
    pe, forward = ratios.RATIOS["pe"], ratios.RATIOS["forward_pe"]
    rows = [
        # day, P/E, forward P/E, P/E's flag, the forward P/E's flag
        (date(2023, 1, 27), None, None, 0, 0),
        (date(2023, 2, 3), None, 58.8, 1, 0),
        (date(2023, 2, 10), None, 59.0, 1, 0),
        (date(2023, 4, 28), 251.0, None, 0, 0),
        (date(2023, 5, 5), None, None, 1, 0),
    ]
    gaps = ratios.gaps_of([pe, forward], rows)
    assert [(g.start, g.end, g.reason, g.figures) for g in gaps["pe"]] == [
        ("2023-01-27", "2023-01-27", "no_figure", None),
        ("2023-02-03", "2023-02-10", "not_positive", "trailing EPS"),
        ("2023-05-05", "2023-05-05", "not_positive", "trailing EPS"),
    ]
    # A bar with a value between two without breaks the run.
    assert [(g.start, g.end, g.reason) for g in gaps["forward_pe"]] == [
        ("2023-01-27", "2023-01-27", "no_figure"),
        ("2023-04-28", "2023-05-05", "no_figure"),
    ]
    # A ratio with no figure to hold above zero has no flag: every gap is
    # one without figures.
    growth = ratios.RATIOS["expected_eps_growth_long_term"]
    assert growth.daily_below_zero is None
    (only,) = ratios.gaps_of([growth], [(date(2023, 1, 27), None)])[
        "expected_eps_growth_long_term"
    ]
    assert only.reason == "no_figure"


def test_stats_and_the_restated_basis_are_asked_for():
    client, db = _client()
    body = client.get(
        "/ratios/",
        params={"ticker": "AAPL", "ratios": "pe", "basis": "restated", "stats": True},
    ).json()
    assert db.ratios.daily.await_args.args[1] == "restated"
    assert db.ratios.bases.await_args.args == (1, "restated")
    assert body["stats"]["pe"]["percentile"] == 62.1235
    assert (body["stats"]["pe"]["p25"], body["stats"]["pe"]["p75"]) == (32.1235, 37.0)
    assert body["range"] == "1y" and body["interval"] in ("1d", "1w")


def test_an_etag_moves_with_the_bases_and_a_repeat_is_not_modified():
    client, db = _client()
    params = {"ticker": "AAPL", "ratios": "pe"}
    first = client.get("/ratios/", params=params)
    etag = first.headers["etag"]
    again = client.get("/ratios/", params=params, headers={"If-None-Match": etag})
    assert again.status_code == 304 and db.ratios.daily.await_count == 1
    # A refresh that moves a base, with the bars unchanged, moves the tag.
    moved = [dict(BASES[0]), {**BASES[1], "eps_ttm": Decimal("8.1")}]
    client, _ = _client(bases=moved)
    later = client.get("/ratios/", params=params, headers={"If-None-Match": etag})
    assert later.status_code == 200 and later.headers["etag"] != etag
    # So does a new consensus, which the forward ratios divide by.
    forward = [{"effective_date": date(2026, 1, 3), "as_of": date(2026, 1, 2)}]
    client, db = _client(forward=forward)
    newer = client.get("/ratios/", params=params, headers={"If-None-Match": etag})
    assert newer.status_code == 200 and newer.headers["etag"] != etag
    assert db.ratios.forward_bases.await_args.args == (1,)


def test_a_listing_in_another_currency_is_served_in_the_bases_and_versioned_by_rates():
    """TSMC's ADS trades in dollars beside bases in TWD: the response is in
    TWD, and its tag moves with the rates its closes are converted by."""
    in_twd = [{**b, "currency": "TWD"} for b in BASES]
    client, db = _client(listings={"TSM": _listing("TSM")}, bases=in_twd)
    db.ratios.rates_version = AsyncMock(return_value="r1")
    first = client.get("/ratios/", params={"ticker": "TSM", "ratios": "pe"})
    assert first.status_code == 200 and first.json()["currency"] == "TWD"
    codes = db.ratios.rates_version.await_args.args[0]
    assert sorted(codes) == ["TWD", "USD"]
    db.ratios.rates_version = AsyncMock(return_value="r2")
    later = client.get(
        "/ratios/",
        params={"ticker": "TSM", "ratios": "pe"},
        headers={"If-None-Match": first.headers["etag"]},
    )
    assert later.status_code == 200 and later.headers["etag"] != first.headers["etag"]


def test_daily_requests_are_refused_where_they_name_no_market_ratio():
    client, _ = _client()

    def asked(**params):
        return client.get("/ratios/", params={"ticker": "AAPL", **params})

    period = asked(ratios="pe,roe")
    assert period.status_code == 422 and "roe" in period.json()["detail"]
    assert "/ratios/periods" in period.json()["detail"]
    assert asked(ratios="altman_z").status_code == 422
    # PEG is a market ratio now: forward P/E over the expected growth.
    assert asked(ratios="peg").status_code == 200
    assert asked(ratios=" , ").status_code == 422
    eleven = ",".join(r.key for r in MARKET_RATIOS[:11])
    assert asked(ratios=eleven).status_code == 422
    assert asked().status_code == 422
    assert asked(ratios="pe", start="2027-01-01").status_code == 422
    assert (
        client.get("/ratios/", params={"ticker": "ZZZZ", "ratios": "pe"}).status_code
        == 404
    )


def test_latest_gives_each_tickers_market_and_ttm_ratios():
    listings = {"AAPL": _listing(), "MSFT": _listing("MSFT", 7)}
    client, db = _client(listings=listings)
    db.ratios.latest.return_value = {
        1: {
            "ticker_id": 1,
            "trade_date": date(2026, 12, 24),
            "fiscal_year": 2026,
            "fiscal_quarter": 4,
            "approximate_fields": [],
            "pe": 38.4933184,
        }
    }
    db.ratios.latest_period_ratios.return_value = [
        {
            "company_id": 1,
            "ratio": "roe",
            "fiscal_year": 2026,
            "fiscal_quarter": 4,
            "period_end": date(2026, 9, 26),
            "value": 142.256734,
            "original_value": 142.256734,
            "currency": None,
            "approximate": False,
        }
    ]
    response = client.get(
        "/ratios/latest", params={"tickers": "aapl,msft,zzzz", "ratios": "pe,roe"}
    )
    assert response.status_code == 200
    (apple,) = response.json()  # MSFT has no bar, ZZZZ no listing
    assert apple["date"] == "2026-12-24" and apple["market"] == {"pe": 38.4933}
    assert apple["ttm"]["roe"]["value"] == 142.257
    assert apple["ttm"]["roe"]["period_end"] == "2026-09-26"
    assert [k for k, _ in db.ratios.latest.await_args.args[2]] == ["pe"]
    assert db.ratios.latest_period_ratios.await_args.args[1:] == ("ttm", ["roe"])
    etag = response.headers["etag"]
    again = client.get(
        "/ratios/latest",
        params={"tickers": "aapl,msft,zzzz", "ratios": "pe,roe"},
        headers={"If-None-Match": etag},
    )
    assert again.status_code == 304


def test_a_ratio_is_approximate_only_where_it_reads_a_stand_in():
    """Walmart's tangible equity subtracts its indefinite-lived intangible
    assets alone: its P/tangible book reads it, its P/E does not."""
    client, db = _client(listings={"WMT": _listing("WMT", 15)})
    db.ratios.latest.return_value = {
        15: {
            "ticker_id": 15,
            "trade_date": date(2026, 12, 24),
            "fiscal_year": 2027,
            "fiscal_quarter": 3,
            "approximate_fields": ["tangible_equity"],
            "pe": 38.2,
            "p_tangible_book": 9.1,
        }
    }
    db.ratios.latest_period_ratios.return_value = []
    (walmart,) = client.get(
        "/ratios/latest", params={"tickers": "WMT", "ratios": "pe,p_tangible_book"}
    ).json()
    assert walmart["approximate"] is True
    assert walmart["approximate_ratios"] == ["p_tangible_book"]
    assert walmart["approximate_figures"] == ["tangible book equity"]
    (alone,) = client.get(
        "/ratios/latest", params={"tickers": "WMT", "ratios": "pe"}
    ).json()
    assert alone["approximate"] is False and alone["approximate_ratios"] == []
    assert alone["approximate_figures"] == []


def test_each_market_ratio_reads_only_base_columns_and_the_close():
    for ratio in MARKET_RATIOS:
        assert ratios.daily_reads(ratio) <= set(BASE_COLUMNS), ratio.key
    assert ratios.daily_reads(ratios.RATIOS["p_tangible_book"]) == {
        "shares",
        "tangible_equity",
    }
    assert ratios.daily_reads(ratios.RATIOS["pe"]) == {"eps_ttm"}


def test_latest_reads_every_market_and_ttm_ratio_by_default_and_refuses_others():
    client, db = _client()
    client.get("/ratios/latest", params={"tickers": "AAPL"})
    market = [k for k, _ in db.ratios.latest.await_args.args[2]]
    assert market == [r.key for r in MARKET_RATIOS]
    ttm = db.ratios.latest_period_ratios.await_args.args[2]
    assert "roe" in ttm and "pe" not in ttm and "debt_to_equity" not in ttm
    yearly_only = client.get(
        "/ratios/latest", params={"tickers": "AAPL", "ratios": "debt_to_equity"}
    )
    assert yearly_only.status_code == 422
    assert client.get("/ratios/latest", params={"tickers": ","}).status_code == 422
    many = ",".join(f"T{n}" for n in range(101))
    assert client.get("/ratios/latest", params={"tickers": many}).status_code == 422
