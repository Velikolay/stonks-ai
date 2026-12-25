"""Yahoo itself, over the network: run by hand, and after the ingest fails.

PRICES_LIVE=1 pytest tests/filings/market/test_yahoo_live.py
"""

from __future__ import annotations

import os
from datetime import date
from decimal import Decimal

import pytest

from filings.market.prices.yahoo import YahooChart

pytestmark = pytest.mark.skipif(
    not os.getenv("PRICES_LIVE"), reason="reaches Yahoo; set PRICES_LIVE=1"
)


def test_apple_across_its_2020_split_is_as_traded():
    history = YahooChart().history("AAPL", date(2020, 8, 24), date(2020, 9, 4))
    closes = {b.day: b.close for b in history.bars}
    assert closes[date(2020, 8, 28)] == Decimal("499.23")
    assert closes[date(2020, 8, 31)] == Decimal("129.04")
    assert all(b.is_consistent for b in history.bars)
    assert history.final_through == date(2020, 9, 4)
    assert history.currency == "USD"
