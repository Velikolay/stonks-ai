"""The valuation bases: each day's trailing twelve months as known that
day (the last year plus this year to date less the year to date a year
before), the fall back to the four quarters as first printed where a
filing restated its comparative, an amendment from the day after its
filing, the EPS rule, stale periods, the trailing dividends and their
successors, the restated basis, a listing in another currency, and each
row's split factor, by the bases' own splits on the provider's ex-dates."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from typing import Any, Optional

import polars as pl
import pytest

from filings.core.schemas import (
    PRICE_ACTIONS,
    RATIO_INPUTS,
    STOCK_SPLITS,
    TABLES,
    VALUATION_BASES,
)
from filings.ratios.inputs import Source, Split
from filings.ratios.market import Rates
from filings.ratios.valuation import (
    STALE_DAYS,
    Listing,
    trailing_dividends,
    valuation_bases,
)
from filings.refresh.published import YEAR_TO_DATE_LINES

COMPANY, TICKER = 1, 10
#: Revenue is in millions of dollars, as filed.
M = 1_000_000
FY2023 = (date(2024, 2, 1), date(2023, 12, 31))
Q1_2024 = (date(2024, 5, 1), date(2024, 3, 31))


def _source(key: str, n: int = 1) -> Source:
    return Source(
        n, COMPANY, key, 1, "line", None, key, Decimal(1), False, None, None, None
    )


SOURCES = {key: [_source(key, n)] for n, key in enumerate(("revenue", "eps_diluted"))}


def _input(
    key: str,
    granularity: str,
    year: int,
    quarter: int,
    value: Any,
    original: Any = "same",
    published: Optional[tuple[date, date]] = None,
    currency: str = "USD",
) -> dict:
    return {
        "company_id": COMPANY,
        "input": key,
        "granularity": granularity,
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "period_end": published[1] if published else None,
        "value": Decimal(str(value)),
        "original_value": (
            Decimal(str(value))
            if original == "same"
            else None if original is None else Decimal(str(original))
        ),
        "currency": currency,
        "source": "statement",
        "published_on": published[0] if published else None,
        "approximate": False,
    }


def _inputs(*extra: dict, currency: str = "USD") -> pl.DataFrame:
    rows = [
        _input(
            "revenue", "yearly", 2023, 0, 400 * M, published=FY2023, currency=currency
        ),
        _input(
            "revenue",
            "quarterly",
            2024,
            1,
            110 * M,
            published=Q1_2024,
            currency=currency,
        ),
        # The four quarters as first printed, and as the tables show them.
        _input("revenue", "ttm", 2024, 1, 405 * M, 412 * M, currency=currency),
        _input("eps_diluted", "yearly", 2023, 0, "4.00", published=FY2023),
        _input("eps_diluted", "ttm", 2024, 1, "4.12"),
        _input("shares_outstanding", "quarterly", 2024, 1, 100, published=Q1_2024),
        _input("shares_outstanding", "yearly", 2023, 0, 98, published=FY2023),
        *extra,
    ]
    names = RATIO_INPUTS.schema.names()
    return pl.DataFrame(
        [{name: row.get(name) for name in names} for row in rows],
        schema=RATIO_INPUTS.schema,
    )


def _line(line, value, comparative, filing, form, filed, year, quarter) -> dict:
    return {
        "line": line,
        "statement": "Income Statement",
        "concept": f"us-gaap:{line}",
        "label": line,
        "unit": "usd",
        "value": Decimal(str(value)),
        "comparative_value": Decimal(str(comparative)),
        "filing_id": filing,
        "form_type": form,
        "filing_date": filed,
        "period_end": date(year, 3 * quarter, 28),
        "comparative_period_end": date(year - 1, 3 * quarter, 28),
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "period_months": 3 * quarter,
    }


def _filings(q1_comparative=100, eps_comparative="1.00", amended=None) -> pl.DataFrame:
    rows = [
        _line("revenue", 100 * M, 90 * M, 3, "10-Q", date(2023, 5, 2), 2023, 1),
        _line("eps_diluted", "1.00", "0.90", 3, "10-Q", date(2023, 5, 2), 2023, 1),
        _line("revenue", 400 * M, 360 * M, 1, "10-K", date(2024, 2, 2), 2023, 4),
        _line("eps_diluted", "4.00", "3.60", 1, "10-K", date(2024, 2, 2), 2023, 4),
        _line(
            "revenue", 110 * M, q1_comparative * M, 2, "10-Q", date(2024, 5, 2), 2024, 1
        ),
        _line(
            "eps_diluted", "1.10", eps_comparative, 2, "10-Q", date(2024, 5, 2), 2024, 1
        ),
    ]
    if amended is not None:
        rows.append(
            _line(
                "revenue", amended * M, 100 * M, 4, "10-Q/A", date(2024, 6, 15), 2024, 1
            )
        )
    return pl.DataFrame(rows, schema=YEAR_TO_DATE_LINES)


def _stock_splits(splits) -> pl.DataFrame:
    """``derived.stock_splits`` holding these applied splits."""
    rows = [
        {
            "company_id": COMPANY,
            "effective_date": s.effective,
            "new_shares": s.new_shares,
            "old_shares": s.old_shares,
            "after_date": s.effective - timedelta(days=20),
            "by_date": s.effective + timedelta(days=20),
            "is_applied": True,
        }
        for s in splits
    ]
    schema = STOCK_SPLITS.schema
    return pl.DataFrame(
        [{c: r.get(c) for c in schema.names()} for r in rows], schema=schema
    )


def _split_action(day: date, new: int, old: int) -> dict[str, Any]:
    return {
        "ticker_id": TICKER,
        "ex_date": day,
        "kind": "split",
        "new_shares": Decimal(new),
        "old_shares": Decimal(old),
        "amount": None,
        "origin": "provider",
    }


def _actions(*dividends: tuple[date, str]) -> pl.DataFrame:
    return pl.DataFrame(
        [
            {
                "ticker_id": TICKER,
                "ex_date": day,
                "kind": "dividend",
                "new_shares": None,
                "old_shares": None,
                "amount": Decimal(amount),
                "origin": "provider",
            }
            for day, amount in dividends
        ],
        schema=PRICE_ACTIONS.schema,
    )


def _bases(
    inputs=None,
    filings=None,
    actions=None,
    splits=(),
    currency="USD",
    first_bar=date(2020, 1, 2),
    rates=None,
    units=Decimal(1),
) -> pl.DataFrame:
    return valuation_bases(
        COMPANY,
        _inputs() if inputs is None else inputs,
        _filings() if filings is None else filings,
        SOURCES,
        list(splits),
        [Listing(TICKER, currency, first_bar, units)],
        _actions() if actions is None else actions,
        _stock_splits(splits),
        date(2019, 12, 31),
        VALUATION_BASES.schema,
        rates=rates,
    )


def _on(frame: pl.DataFrame, day: date, basis: str = "as_known") -> dict:
    """The row in effect on ``day``: the latest on or before it."""
    rows = frame.filter(
        (pl.col("basis") == basis) & (pl.col("effective_date") <= day)
    ).sort("effective_date")
    return rows.row(-1, named=True)


def test_a_quarter_is_the_year_plus_its_year_to_date_less_the_one_before():
    bases = _bases()
    year = _on(bases, date(2024, 3, 1))
    assert (year["fiscal_year"], year["fiscal_quarter"]) == (2023, 4)
    assert year["revenue_ttm"] == 400 * M and year["shares"] == 98
    # The day after the release, not the release's own day.
    assert _on(bases, date(2024, 5, 1))["fiscal_quarter"] == 4
    quarter = _on(bases, date(2024, 5, 2))
    assert (quarter["fiscal_year"], quarter["fiscal_quarter"]) == (2024, 1)
    assert quarter["revenue_ttm"] == 410 * M and quarter["shares"] == 100
    # Nothing before the first period's publication.
    assert bases["effective_date"].min() == date(2024, 2, 2)


def test_a_restated_comparative_falls_back_to_the_quarters_as_first_printed():
    # The 10-Q reprints the year-ago quarter at 95, where that quarter's own
    # 10-Q filed 100, and the year's 10-K did not restate the year before.
    bases = _bases(filings=_filings(q1_comparative=95))
    assert _on(bases, date(2024, 5, 2))["revenue_ttm"] == 412 * M


def test_an_amendment_of_the_year_ago_quarter_decides_the_basis_from_its_day():
    """The 10-Q reprints the year-ago quarter at 95 where its own 10-Q filed
    100; a 10-Q/A of that quarter filed later at 95 puts the two on one
    basis, so from the day after it the year to date is read again."""
    lines = pl.concat(
        [
            _filings(q1_comparative=95),
            pl.DataFrame(
                [
                    _line(
                        "revenue",
                        95 * M,
                        90 * M,
                        5,
                        "10-Q/A",
                        date(2024, 6, 15),
                        2023,
                        1,
                    )
                ],
                schema=YEAR_TO_DATE_LINES,
            ),
        ]
    )
    bases = _bases(filings=lines)
    assert _on(bases, date(2024, 6, 15))["revenue_ttm"] == 412 * M
    assert _on(bases, date(2024, 6, 16))["revenue_ttm"] == 415 * M


def test_an_amendment_takes_effect_the_day_after_its_filing_as_known_only():
    bases = _bases(filings=_filings(amended=115))
    assert _on(bases, date(2024, 6, 15))["revenue_ttm"] == 410 * M
    assert _on(bases, date(2024, 6, 16))["revenue_ttm"] == 415 * M
    restated = bases.filter(pl.col("basis") == "restated")
    assert date(2024, 6, 16) not in restated["effective_date"].to_list()
    assert _on(bases, date(2024, 6, 16), "restated")["revenue_ttm"] == 405 * M


def test_the_restated_basis_reads_the_tables_figures_from_first_publication():
    bases = _bases()
    assert _on(bases, date(2024, 3, 1), "restated")["revenue_ttm"] == 400 * M
    assert _on(bases, date(2024, 5, 2), "restated")["revenue_ttm"] == 405 * M


def test_eps_from_the_filings_stands_only_where_it_moved_with_net_income():
    # 4.00 + 1.10 - 1.00 is within 2 cents of the four quarters' 4.12.
    assert _on(_bases(), date(2024, 5, 2))["eps_ttm"] == Decimal("4.10")
    # Across a change in the share count the year less the year to date is
    # no trailing EPS: 4.00 + 1.10 - 0.50 against 4.12.
    filings = _filings(eps_comparative="0.50").with_columns(
        pl.when((pl.col("filing_id") == 3) & (pl.col("line") == "eps_diluted"))
        .then(pl.lit(Decimal("0.50")))
        .otherwise(pl.col("value"))
        .alias("value")
    )
    assert _on(_bases(filings=filings), date(2024, 5, 2))["eps_ttm"] == Decimal("4.12")


def test_a_per_share_figure_filed_before_a_split_is_put_on_todays_count():
    split = Split(date(2024, 4, 1), 2, 1)
    bases = _bases(splits=[split])
    # The 10-K was filed before the split: 4.00 a share is 2.00 today.
    assert _on(bases, date(2024, 3, 1))["eps_ttm"] == Decimal("2.00")


def test_a_close_takes_the_bases_splits_on_the_providers_ex_date():
    """The filings date a split the day after its last print on the old
    count (here 2024-04-01); the provider lists the day it traded on the
    new count (2024-04-03), and a row from that day carries the factor a
    close is put on today's count by."""
    split = Split(date(2024, 4, 1), 2, 1)
    actions = pl.concat(
        [
            _actions(),
            pl.DataFrame(
                [_split_action(date(2024, 4, 3), 2, 1)], schema=PRICE_ACTIONS.schema
            ),
        ]
    )
    bases = _bases(splits=[split], actions=actions)
    assert _on(bases, date(2024, 4, 2))["split_factor"] == Decimal("0.5")
    on_the_day = _on(bases, date(2024, 4, 3))
    assert on_the_day["effective_date"] == date(2024, 4, 3)
    assert on_the_day["split_factor"] == 1
    assert on_the_day["eps_ttm"] == _on(bases, date(2024, 4, 2))["eps_ttm"]


def test_a_split_the_filings_do_not_show_moves_no_close():
    """A provider's split the filings do not show after their first period
    (S&P Global's 2026 spin-off, listed as 1057:1000) is no share count:
    the closes before it stay as traded beside the EPS as filed."""
    actions = pl.concat(
        [
            _actions(),
            pl.DataFrame(
                [_split_action(date(2024, 4, 3), 1057, 1000)],
                schema=PRICE_ACTIONS.schema,
            ),
        ]
    )
    bases = _bases(actions=actions)
    assert set(bases["split_factor"].to_list()) == {1}


def test_a_period_goes_stale_a_year_and_a_hundred_days_after_its_end():
    bases = _bases()
    stale = Q1_2024[1] + timedelta(days=STALE_DAYS)
    assert _on(bases, stale - timedelta(days=1))["revenue_ttm"] == 410 * M
    row = _on(bases, stale)
    assert row["revenue_ttm"] is None and row["shares"] is None
    assert (row["fiscal_year"], row["fiscal_quarter"]) == (2024, 1)


def test_dividends_leave_for_their_successor_a_year_on_or_after_a_year():
    paid = [
        (date(2024, 3, 1), Decimal("0.25")),
        (date(2024, 6, 3), Decimal("0.25")),
        # Two days earlier in the year, and four days later.
        (date(2025, 2, 27), Decimal("0.26")),
        (date(2025, 6, 7), Decimal("0.26")),
    ]
    assert [(d, leaves) for d, leaves, _ in trailing_dividends(paid)] == [
        (date(2024, 3, 1), date(2025, 2, 27)),
        (date(2024, 6, 3), date(2025, 6, 7)),
        (date(2025, 2, 27), date(2026, 2, 27)),
        (date(2025, 6, 7), date(2026, 6, 7)),
    ]
    bases = _bases(actions=_actions(*((d, str(a)) for d, a in paid)))
    for day, expected in [
        (date(2024, 2, 29), "0"),
        (date(2024, 3, 1), "0.25"),
        (date(2024, 6, 3), "0.50"),
        (date(2025, 2, 27), "0.51"),
        # A strict year would have dropped June 3's on June 3 or 4.
        (date(2025, 6, 4), "0.51"),
        (date(2025, 6, 7), "0.52"),
        (date(2026, 6, 7), "0"),
    ]:
        assert _on(bases, day)["dividends_ttm"] == Decimal(expected), day


def test_a_listing_in_another_currency_with_no_rates_has_no_bases():
    assert _bases(inputs=_inputs(currency="TWD")).is_empty()
    assert not _bases().is_empty()


def test_a_listing_in_another_currency_has_its_dividends_on_a_share_in_it():
    """TSMC's ADS of five shares pays dollars beside statements in TWD:
    with the TWD rates stored the bases are in TWD, and each dividend is
    per common share at its ex-date's rate."""
    rates = Rates(
        pl.DataFrame(
            [
                {
                    "currency": "TWD",
                    "rate_date": date(2024, 3, 1),
                    "units_per_usd": Decimal(31),
                },
                {
                    "currency": "TWD",
                    "rate_date": date(2024, 6, 3),
                    "units_per_usd": Decimal(32),
                },
            ],
            schema=TABLES["usd_exchange_rates"].schema,
        )
    )
    paid = _actions((date(2024, 3, 1), "0.50"), (date(2024, 6, 3), "0.50"))
    bases = _bases(
        inputs=_inputs(currency="TWD"), actions=paid, rates=rates, units=Decimal(5)
    )
    row = _on(bases, date(2024, 6, 3))
    assert row["currency"] == "TWD"
    assert row["dividends_ttm"] == Decimal("0.1") * 31 + Decimal("0.1") * 32
    assert row["revenue_ttm"] is not None


def test_statements_that_move_to_another_currency_end_the_bases_before():
    """The year's bases stand in dollars; the quarter after it reports in
    euros, so from its release no base is in effect, not the year's."""
    names = RATIO_INPUTS.schema.names()
    inputs = _inputs().with_columns(
        pl.when((pl.col("granularity") != "yearly") & (pl.col("input") == "revenue"))
        .then(pl.lit("EUR"))
        .otherwise(pl.col("currency"))
        .alias("currency")
    )
    for basis in ("as_known", "restated"):
        year = _on(_bases(inputs=inputs.select(names)), date(2024, 3, 1), basis)
        assert year["revenue_ttm"] == 400 * M
        quarter = _on(_bases(inputs=inputs.select(names)), date(2024, 5, 2), basis)
        assert quarter["revenue_ttm"] is None and quarter["shares"] is None
        assert quarter["dividends_ttm"] is None


def test_rows_before_the_first_bar_are_the_one_in_effect_on_it():
    bases = _bases(first_bar=date(2024, 6, 1))
    days = bases.filter(pl.col("basis") == "as_known")["effective_date"].to_list()
    assert days[0] == date(2024, 5, 2)
    assert date(2024, 2, 2) not in days


def test_a_base_is_approximate_where_an_input_it_sums_stands_in():
    """Walmart's intangible assets are its indefinite-lived alone: its
    tangible equity is approximate, its equity not. Shares outstanding read
    from the weighted count in one quarter flag that quarter's shares."""
    standing_in = [
        {**_input("intangibles", "yearly", 2023, 0, 4 * M), "approximate": True},
        {**_input("intangibles", "quarterly", 2024, 1, 4 * M), "approximate": True},
    ]
    extra = [
        _input("equity", "yearly", 2023, 0, 90 * M),
        _input("equity", "quarterly", 2024, 1, 95 * M),
        _input("goodwill", "yearly", 2023, 0, 20 * M),
        _input("goodwill", "quarterly", 2024, 1, 20 * M),
        *standing_in,
    ]
    rows = _inputs(*extra).with_columns(
        approximate=pl.col("approximate")
        | (
            (pl.col("input") == "shares_outstanding")
            & (pl.col("granularity") == "quarterly")
        )
    )
    bases = _bases(inputs=rows)
    year = _on(bases, date(2024, 3, 1))
    assert year["tangible_equity"] == 66 * M and year["equity"] == 90 * M
    assert year["approximate_fields"] == ["tangible_equity"]
    quarter = _on(bases, date(2024, 5, 2))
    assert quarter["approximate_fields"] == ["shares", "tangible_equity"]
    restated = _on(bases, date(2024, 5, 2), "restated")
    assert restated["approximate_fields"] == ["shares", "tangible_equity"]


def test_a_flow_read_from_the_filings_is_approximate_where_its_row_is():
    """An alternative marked ``approximate`` in ratio-input-sources.csv
    flags the trailing twelve months the filings' lines give."""
    marked = Source(
        1,
        COMPANY,
        "revenue",
        1,
        "line",
        None,
        "revenue",
        Decimal(1),
        False,
        None,
        None,
        None,
        approximate=True,
    )
    frame = valuation_bases(
        COMPANY,
        _inputs(),
        _filings(),
        {**SOURCES, "revenue": [marked]},
        [],
        [Listing(TICKER, "USD", date(2020, 1, 2))],
        _actions(),
        _stock_splits(()),
        date(2019, 12, 31),
        VALUATION_BASES.schema,
    )
    quarter = _on(frame, date(2024, 5, 2))
    assert quarter["revenue_ttm"] == 410 * M
    assert quarter["approximate_fields"] == ["revenue_ttm"]
    # The EPS beside it reads no marked row.
    assert "eps_ttm" not in quarter["approximate_fields"]


@pytest.mark.parametrize("basis", ["as_known", "restated"])
def test_a_row_is_written_only_where_its_base_changes(basis):
    bases = _bases().filter(pl.col("basis") == basis)
    states = bases.drop("effective_date").rows()
    assert all(a != b for a, b in zip(states, states[1:]))
