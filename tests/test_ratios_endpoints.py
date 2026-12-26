"""Ratio endpoints: the catalog, series by ratio, the two bases, components
and the errors."""

from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from unittest.mock import AsyncMock

from fastapi import FastAPI
from fastapi.testclient import TestClient

from api import ratios
from filings.ratios.catalog import RATIO_LIST


def _client(rows=(), inputs=(), company=True):
    db = SimpleNamespace(
        companies=SimpleNamespace(
            get_company_by_ticker=AsyncMock(
                return_value=SimpleNamespace(id=1) if company else None
            )
        ),
        ratios=SimpleNamespace(
            get_period_ratios=AsyncMock(return_value=list(rows)),
            get_inputs=AsyncMock(return_value=list(inputs)),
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
        params={"ticker": "AAPL", "granularity": "yearly", "ratios": "pe,roe"},
    )
    assert unknown.status_code == 422 and "pe" in unknown.json()["detail"]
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
