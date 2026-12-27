"""``make estimates-pages`` without the network or a database: a listing's
pages read through a fake fetch, the rows they propose, and appending them
to a company's ``manual-estimates.csv`` (docs/estimates.md, section 11)."""

from __future__ import annotations

import csv
from datetime import date
from decimal import Decimal

import requests

from filings.core.schemas import MANUAL_ESTIMATES
from filings.market.estimates.pages import Consensus
from filings.market.prices.ingest import Listing
from filings.scripts import estimate_pages, seed_overrides
from filings.scripts.estimate_pages import HEADER, append, csv_rows, read_listing

APPLE = Listing(ticker_id=1, company_id=1, ticker="AAPL", exchange="Nasdaq")
DAY = date(2026, 12, 27)
WSZ = (
    "<p>On average, analysts forecast that AAPL's EPS will be $9.63 for 2027, "
    "with the lowest EPS forecast at $8.00, and the highest EPS forecast at "
    "$10.75. On average, analysts forecast that AAPL's EPS will be $10.73 for "
    "2028, with the lowest EPS forecast at $8.19, and the highest EPS forecast "
    "at $12.76. In 2029, AAPL's EPS is forecast to hit $11.88 (min: $8.37, "
    "max: $14.04).</p>"
)
FINVIZ = "<td>EPS next Y</td><td>10.48</td><td>EPS next 5Y</td><td>8.56%</td>"
YAHOO = [
    Consensus("eps", 2027, 0, Decimal("9.43394"), "USD"),
    Consensus("eps", 2028, 0, Decimal("10.5986"), "USD"),
]


def _get(fetched: list[str]):
    def get(url: str) -> str:
        fetched.append(url)
        if "finviz" in url:
            return FINVIZ
        if "wallstreetzen" in url:
            return WSZ
        raise requests.ConnectionError("no such site")

    return get


def test_a_listing_is_read_once_a_day_and_proposes_its_rows(tmp_path):
    fetched: list[str] = []
    proposal = read_listing(APPLE, YAHOO, "yahoo", _get(fetched), tmp_path / "day")
    assert proposal.problems == []
    again = read_listing(APPLE, YAHOO, "yahoo", _get(fetched), tmp_path / "day")
    assert len(fetched) == 2 and len(again.placed) == len(proposal.placed)
    rows = csv_rows(proposal, DAY, taken=[100004])
    assert [r["id"] for r in rows] == ["100005", "100006", "100007", "100008", "100009"]
    assert [(r["source"], r["metric"], r["fiscal_year"]) for r in rows] == [
        ("finviz", "eps", "2028"),
        ("finviz", "eps_growth_long_term", ""),
        ("wallstreetzen", "eps", "2027"),
        ("wallstreetzen", "eps", "2028"),
        ("wallstreetzen", "eps", "2029"),
    ]
    far = rows[-1]
    assert (far["mean"], far["low"], far["high"]) == ("11.88", "8.37", "14.04")
    assert far["note"] == (
        "anchors fiscal 2027 +2.1%, fiscal 2028 +1.2% against yahoo of the same day"
    )
    assert rows[1]["mean"] == "0.0856" and rows[1]["currency"] == ""
    assert rows[2]["note"] == "anchor: yahoo 9.43394 (+2.1%)"


def test_a_page_that_does_not_answer_is_a_problem_not_a_failure(tmp_path):
    def get(url: str) -> str:
        raise requests.ConnectionError("refused")

    proposal = read_listing(APPLE, YAHOO, "yahoo", get, tmp_path)
    assert proposal.placed == []
    assert [p.split(":")[0] for p in proposal.problems] == ["wallstreetzen", "finviz"]


def test_appending_keeps_the_rows_there_and_the_loader_reads_the_file(tmp_path):
    proposal = read_listing(APPLE, YAHOO, "yahoo", _get([]), tmp_path / "day")
    path = tmp_path / "aapl" / "manual-estimates.csv"
    rows = csv_rows(proposal, DAY, taken=[])
    assert append(path, rows) == 5
    assert append(path, rows) == 0
    with path.open(encoding="utf-8", newline="") as handle:
        assert tuple(next(csv.reader(handle))) == HEADER
    parsed = seed_overrides.parse_manual_estimate_rows(path)
    assert [r["id"] for r in parsed] == [100000, 100001, 100002, 100003, 100004]
    assert seed_overrides.validate({"manual_estimates": parsed}, {0, 1}) == []


def test_the_reader_writes_the_columns_of_the_table_the_loader_fills():
    assert estimate_pages.MANUAL_ESTIMATES_CSV == "manual-estimates.csv"
    assert list(HEADER) == MANUAL_ESTIMATES.columns
