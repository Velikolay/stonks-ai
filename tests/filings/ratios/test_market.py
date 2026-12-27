"""The market inputs: each period's close on today's share count, its
market capitalisation where the statements report in the listing's
currency, and the dividends that went ex in it, quoted as printed; and the
splits a close is put on today's count by, the filings' on the provider's
ex-dates."""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from decimal import Decimal

import polars as pl

from filings.core.schemas import PRICE_ACTIONS, STOCK_SPLITS, TABLES
from filings.ratios.inputs import QUARTERLY, YEAR, YEARLY, Figure
from filings.ratios.market import (
    PriceSplit,
    SplitFactors,
    market_figures,
    reporting_currencies,
    valuation_splits,
)

Q3 = (QUARTERLY, 2024, 3)
FY = (YEARLY, 2024, YEAR)


def _prices() -> pl.DataFrame:
    rows = [
        {
            "company_id": 1,
            "ticker_id": 10,
            "fiscal_year": 2024,
            "fiscal_quarter": 3,
            "period_start": date(2024, 6, 30),
            "period_end": date(2024, 9, 28),
            "close_date": date(2024, 9, 27),
            "close": Decimal("455.2000000000"),
            "split_factor": 0.5,
        },
        {
            "company_id": 1,
            "ticker_id": 10,
            "fiscal_year": 2024,
            "fiscal_quarter": YEAR,
            "period_start": date(2023, 10, 1),
            "period_end": date(2024, 9, 28),
            "close_date": date(2024, 9, 27),
            "close": Decimal("455.2000000000"),
            "split_factor": 0.5,
        },
    ]
    schema = TABLES["period_prices"].schema
    return pl.DataFrame(
        [{c: r.get(c) for c in schema.names()} for r in rows], schema=schema
    )


def _actions() -> pl.DataFrame:
    rows = [
        (date(2024, 8, 12), Decimal("0.2500000000")),
        (date(2024, 5, 10), Decimal("0.2400000000")),
    ]
    return pl.DataFrame(
        [
            {
                "ticker_id": 10,
                "ex_date": day,
                "kind": "dividend",
                "new_shares": None,
                "old_shares": None,
                "amount": amount,
                "origin": "provider",
            }
            for day, amount in rows
        ],
        schema=PRICE_ACTIONS.schema,
    )


def _shares(value: int, period=Q3) -> Figure:
    return Figure(
        period=period,
        period_end=date(2024, 9, 28),
        value=Decimal(value),
        original_value=Decimal(value),
        currency=None,
        source="kpi",
        concept=None,
        filing_id=None,
        original_filing_id=None,
        source_url="https://www.sec.gov/10q.htm",
        source_quote="dei:EntityCommonStockSharesOutstanding | 2024-10-18 | 1000",
        printed_on=date(2024, 10, 30),
    )


def _figures(reporting=None, splits=()):
    return market_figures(
        _prices(),
        _actions(),
        list(splits),
        "AAPL",
        "USD",
        {Q3: _shares(1000), FY: _shares(1000, FY)},
        reporting,
    )


def test_a_close_is_on_todays_share_count_and_quoted_as_printed():
    price = _figures(splits=[PriceSplit(date(2024, 10, 1), 2, 1)])["price"][Q3]
    assert price.value == Decimal("227.6") and price.currency == "USD"
    assert price.source_quote == (
        "close of AAPL on 2024-09-27: 455.2, times 0.5 for the splits since"
    )
    cap = _figures(splits=[PriceSplit(date(2024, 10, 1), 2, 1)])["market_cap"][Q3]
    assert cap.value == Decimal("227600") and cap.source == "calculated"
    # Without a split since, the close is as traded.
    assert _figures()["price"][Q3].value == Decimal("455.2")
    assert cap.source_quote.startswith("= 227.6 (close of AAPL")
    assert cap.source_url == "https://www.sec.gov/10q.htm"


def test_dividends_are_those_ex_in_the_period_without_trailing_zeros():
    quarter = _figures()["dividends_per_share"][Q3]
    assert quarter.value == Decimal("0.25")
    assert quarter.source_quote == (
        "dividends of AAPL ex 2024-06-30 to 2024-09-28: 0.25 (2024-08-12)"
    )
    year = _figures()["dividends_per_share"][FY]
    assert year.value == Decimal("0.49")
    assert "0.24 (2024-05-10) + 0.25 (2024-08-12)" in year.source_quote


def test_no_market_cap_where_the_statements_report_in_another_currency():
    """A depositary receipt of several shares (TSMC's ADR is five) trades in
    dollars beside statements in its own currency: neither the rate nor
    the ratio is stored, so no market cap; the price and dividends stay."""
    figures = _figures(reporting={Q3: "TWD", FY: "USD"})
    assert Q3 not in figures["market_cap"] and FY in figures["market_cap"]
    assert Q3 in figures["price"] and Q3 in figures["dividends_per_share"]


def test_the_reporting_currency_is_revenues_else_net_incomes_or_assets():
    def figure(currency):
        return replace(_shares(1), currency=currency)

    resolved = {
        "total_assets": {Q3: figure("EUR"), FY: figure("EUR")},
        "net_income": {FY: figure("USD")},
        "revenue": {Q3: figure("TWD"), FY: figure(None)},
    }
    assert reporting_currencies(resolved) == {Q3: "TWD", FY: "USD"}


def _split(day: date, new: int, old: int, origin: str = "provider") -> dict:
    return {
        "ticker_id": 10,
        "ex_date": day,
        "kind": "split",
        "new_shares": Decimal(new),
        "old_shares": Decimal(old),
        "amount": None,
        "origin": origin,
    }


def _provider(*splits: dict) -> pl.DataFrame:
    return pl.concat(
        [_actions(), pl.DataFrame(list(splits), schema=PRICE_ACTIONS.schema)]
    )


def _filed(*rows: tuple) -> pl.DataFrame:
    """Applied splits of ``derived.stock_splits``: (date, new, old, after,
    by)."""
    schema = STOCK_SPLITS.schema
    records = [
        {
            "company_id": 1,
            "effective_date": day,
            "new_shares": new,
            "old_shares": old,
            "after_date": after,
            "by_date": by,
            "is_applied": True,
        }
        for day, new, old, after, by in rows
    ]
    return pl.DataFrame(
        [{c: r.get(c) for c in schema.names()} for r in records], schema=schema
    )


FIRST = date(2009, 9, 26)


def test_a_split_both_lists_hold_takes_the_providers_ex_date():
    """Apple's 2005 split: the filings date it January 13, the day after
    its last release on the old count; the provider February 28, inside
    the filings' window."""
    filed = _filed((date(2005, 1, 13), 2, 1, date(2005, 1, 12), date(2005, 4, 13)))
    splits = valuation_splits(_provider(_split(date(2005, 2, 28), 2, 1)), filed, FIRST)
    assert splits == [PriceSplit(date(2005, 2, 28), 2, 1)]


def test_a_pair_at_two_ratios_takes_the_filings_ratio_on_the_providers_day():
    """Alphabet's 2014 Class C dividend: 2:1 in the filings, 1998:1000 for
    GOOGL."""
    filed = _filed((date(2014, 4, 2), 2, 1, date(2014, 3, 20), date(2014, 4, 2)))
    splits = valuation_splits(
        _provider(_split(date(2014, 4, 3), 1998, 1000)), filed, date(2004, 9, 30)
    )
    assert splits == [PriceSplit(date(2014, 4, 3), 2, 1)]


def test_a_provider_split_the_filings_do_not_show_counts_only_before_them():
    """S&P Global's 2026 spin-off of Mobility, listed as a split, is no
    share count; a split before the first period the filings report on
    cannot be in them, and stands."""
    actions = _provider(
        _split(date(1999, 3, 9), 2, 1),
        _split(date(2026, 7, 1), 1057, 1000),
        _split(date(2012, 11, 29), 77, 100, origin="override"),
    )
    splits = valuation_splits(actions, _filed(), FIRST)
    assert splits == [PriceSplit(date(1999, 3, 9), 2, 1)]
    # With no filings at all, every split of the provider's stands.
    assert len(valuation_splits(actions, _filed(), None)) == 3


def test_a_split_only_the_filings_show_stands_on_their_date():
    filed = _filed((date(2022, 8, 24), 3, 1, date(2022, 8, 1), date(2022, 10, 20)))
    assert valuation_splits(_actions(), filed, FIRST) == [
        PriceSplit(date(2022, 8, 24), 3, 1)
    ]


def test_a_provider_split_of_counts_that_are_not_whole_keeps_its_ratio():
    """The provider keeps a count that is not whole as it gives it (1.5 for
    one, a 3-for-2 split): its ratio stands, not the whole part of it."""
    actions = pl.concat(
        [
            _actions(),
            pl.DataFrame(
                [
                    {
                        **_split(date(1999, 3, 9), 1, 1),
                        "new_shares": Decimal("1.5"),
                    },
                    {
                        **_split(date(2000, 6, 1), 1, 1),
                        "new_shares": Decimal("0.5"),
                    },
                ],
                schema=PRICE_ACTIONS.schema,
            ),
        ]
    )
    splits = valuation_splits(actions, _filed(), FIRST)
    assert [(s.new_shares, s.old_shares) for s in splits] == [
        (Decimal("1.5"), 1),
        (Decimal("0.5"), 1),
    ]
    factors = SplitFactors(splits)
    # 1 / 1.5 before the first, times 1 / 0.5 before the second.
    assert factors.on(date(1999, 3, 8)) == Decimal(4) / 3
    assert factors.on(date(1999, 3, 9)) == Decimal(2)


def test_a_factor_is_old_over_new_of_every_split_after_the_day():
    factors = SplitFactors(
        [PriceSplit(date(2014, 6, 9), 7, 1), PriceSplit(date(2020, 8, 31), 4, 1)]
    )
    assert factors.on(date(2014, 6, 6)) == Decimal(1) / 28
    # The ex-date trades on the new count.
    assert factors.on(date(2014, 6, 9)) == Decimal("0.25")
    assert factors.on(date(2020, 8, 31)) == 1


def test_a_provider_split_after_the_last_report_is_pending():
    """Netflix's 10-for-1 of November 17, 2025, after its third-quarter
    10-Q and before any filing on the new count: the bases' EPS and shares
    are still on the count before it, so the closes after it go back on
    that count, and the closes before it stay as traded. Once a report is
    filed after it and the filings do not show it, it is no share count
    (the spin-off rule)."""
    actions = _provider(_split(date(2025, 11, 17), 10, 1))
    splits = valuation_splits(actions, _filed(), FIRST, date(2025, 10, 21))
    assert splits == [PriceSplit(date(2025, 11, 17), 10, 1, pending=True)]
    factors = SplitFactors(splits)
    assert factors.on(date(2025, 11, 14)) == 1
    assert factors.on(date(2025, 11, 17)) == 10
    assert factors.on(date(2026, 1, 2)) == 10
    assert valuation_splits(actions, _filed(), FIRST, date(2026, 1, 23)) == []


def test_a_pending_split_keeps_the_factors_of_the_splits_before_it():
    factors = SplitFactors(
        [
            PriceSplit(date(2015, 7, 15), 7, 1),
            PriceSplit(date(2025, 11, 17), 10, 1, pending=True),
        ]
    )
    assert factors.on(date(2015, 7, 14)) == Decimal(1) / 7
    assert factors.on(date(2015, 7, 15)) == 1
    assert factors.on(date(2025, 11, 17)) == 10
