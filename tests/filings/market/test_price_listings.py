"""Which listings are priced, and the split rows of ``price-splits.csv``."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from filings.company_ids import first_tickers
from filings.market.prices.listings import (
    ordinary_per_unit,
    priced_tickers,
    unlisted_splits,
)
from filings.models.prices import OVERRIDE, SPLIT


def test_every_company_is_priced_on_its_first_ticker():
    priced = priced_tickers([])
    assert priced == {cid: [ticker] for cid, ticker in first_tickers().items()}
    assert priced[2] == ["GOOGL"]


def test_a_row_adds_another_listing_or_drops_the_primary():
    priced = priced_tickers(
        [
            {"company_id": "2", "ticker": "goog", "priced": "true"},
            {"company_id": "1", "ticker": "AAPL", "priced": "false"},
            {"company_id": "#3", "ticker": "AMZN", "priced": "false"},
        ]
    )
    assert priced[2] == ["GOOGL", "GOOG"]
    assert 1 not in priced
    assert priced[3] == ["AMZN"]


def test_the_repositorys_files_name_asmls_consolidation():
    splits = unlisted_splits()
    (consolidation,) = splits[(20, "ASML")]
    assert (consolidation.ex_date, consolidation.kind, consolidation.origin) == (
        date(2012, 11, 29),
        SPLIT,
        OVERRIDE,
    )
    assert consolidation.ratio == Decimal("0.77")


def test_a_listing_row_gives_its_shares_per_unit_blank_for_one():
    units = ordinary_per_unit(
        [
            {
                "company_id": "19",
                "ticker": "tsm",
                "priced": "true",
                "ordinary_per_unit": "5",
            },
            {
                "company_id": "2",
                "ticker": "GOOG",
                "priced": "true",
                "ordinary_per_unit": "",
            },
            {
                "company_id": "1",
                "ticker": "AAPL",
                "priced": "true",
                "ordinary_per_unit": "1",
            },
        ]
    )
    assert units == {(19, "TSM"): Decimal(5)}


def test_the_repositorys_files_give_tsmcs_ads_five_shares():
    assert ordinary_per_unit()[(19, "TSM")] == Decimal(5)
