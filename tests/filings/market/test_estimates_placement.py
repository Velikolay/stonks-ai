"""Placing the stored consensus on fiscal periods and today's share count
(docs/estimates.md, section 9): the rules of
:mod:`filings.market.estimates.placement` and the ``consensus_estimates``
stage on frames built by hand."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal
from fractions import Fraction

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.periods import calendar_of
from filings.core.schemas import (
    CONSENSUS_ESTIMATES,
    ESTIMATE_ACTUALS,
    ESTIMATE_REPORTS,
    ESTIMATE_SNAPSHOTS,
    FILINGS,
    MANUAL_ESTIMATES,
    PRICE_ACTIONS,
    PRICE_SERIES,
    STOCK_SPLITS,
    TICKERS,
)
from filings.market.estimates.placement import (
    Mean,
    ahead,
    place,
    reported_on,
    switch_day,
)
from filings.market.estimates.stages import (
    ESTIMATES,
    run_consensus_estimates,
    split_lists,
)
from filings.splits.counts import Switch, per_share_factor

from .filed_splits import filed_splits


def _filings(company_id: int, rows: list[tuple]) -> pl.DataFrame:
    return pl.DataFrame(
        [
            (id_, company_id, None, "edgar", f"{id_}", form, filed, end, year, q)
            for id_, form, filed, end, year, q in rows
        ],
        schema={
            k: v
            for k, v in FILINGS.schema.items()
            if k not in ("public_url", "is_shell")
        },
        orient="row",
    ).with_columns(
        pl.lit(None, pl.String).alias("public_url"), pl.lit(False).alias("is_shell")
    )


#: Apple's fiscal 2024 to 2026, on Saturdays.
APPLE = _filings(
    1,
    [
        (1, "10-K", date(2024, 11, 1), date(2024, 9, 28), 2024, 4),
        (2, "10-Q", date(2025, 1, 31), date(2024, 12, 28), 2025, 1),
        (3, "10-Q", date(2025, 5, 2), date(2025, 3, 29), 2025, 2),
        (4, "10-Q", date(2025, 8, 1), date(2025, 6, 28), 2025, 3),
        (5, "10-K", date(2025, 10, 31), date(2025, 9, 27), 2025, 4),
        (6, "10-Q", date(2026, 1, 30), date(2025, 12, 27), 2026, 1),
        (7, "10-Q", date(2026, 5, 1), date(2026, 3, 28), 2026, 2),
        (8, "10-Q", date(2026, 7, 31), date(2026, 6, 27), 2026, 3),
        (9, "10-K", date(2026, 10, 30), date(2026, 9, 26), 2026, 4),
    ],
)
#: Costco's 12, 12, 12 and 16-week quarters, fiscal 2025 to 2027.
COSTCO = _filings(
    17,
    [
        (11, "10-K", date(2025, 10, 8), date(2025, 8, 31), 2025, 4),
        (12, "10-Q", date(2025, 12, 17), date(2025, 11, 23), 2026, 1),
        (13, "10-Q", date(2026, 3, 11), date(2026, 2, 15), 2026, 2),
        (14, "10-Q", date(2026, 6, 3), date(2026, 5, 10), 2026, 3),
        (15, "10-K", date(2026, 10, 7), date(2026, 8, 30), 2026, 4),
        (16, "10-Q", date(2026, 12, 16), date(2026, 11, 22), 2027, 1),
    ],
)
#: Broadcom's fiscal years ending on the Sunday nearest October 31.
BROADCOM = _filings(
    14,
    [
        (21, "10-K", date(2024, 12, 20), date(2024, 11, 3), 2024, 4),
        (22, "10-K", date(2025, 12, 18), date(2025, 11, 2), 2025, 4),
    ],
)
#: Tesla's calendar years, around its 3-for-1 split of 2022-08-25.
TESLA = _filings(
    5,
    [
        (31, "10-K", date(2022, 2, 7), date(2021, 12, 31), 2021, 4),
        (32, "10-Q", date(2022, 7, 25), date(2022, 6, 30), 2022, 2),
        (33, "10-Q", date(2022, 10, 24), date(2022, 9, 30), 2022, 3),
        (34, "10-K", date(2023, 1, 31), date(2022, 12, 31), 2022, 4),
    ],
)


def _calendar(filings: pl.DataFrame):
    calendar = calendar_of(filings)
    assert calendar is not None
    return calendar


# --- Periods ------------------------------------------------------------------


def test_a_month_end_is_the_fiscal_period_it_stands_for():
    apple = ahead(_calendar(APPLE))
    # Yahoo's 0q, +1q, 0y and +1y on 2026-12-26. A quarter no 10-Q has
    # closed ends where the calendar estimates it, 13 weeks after a year end
    # extrapolated a few days late: Apple's first quarter ended on Dec 26.
    assert place(apple, "quarter", date(2026, 12, 31)) == (2027, 1, date(2026, 12, 28))
    assert place(apple, "quarter", date(2027, 3, 31)) == (2027, 2, date(2027, 3, 29))
    assert place(apple, "year", date(2027, 9, 30)) == (2027, 0, date(2027, 9, 26))
    assert place(apple, "year", date(2028, 9, 30)) == (2028, 0, date(2028, 9, 26))


def test_a_fourth_quarter_and_its_year_share_the_period_end():
    apple = ahead(_calendar(APPLE))
    assert place(apple, "quarter", date(2026, 9, 30)) == (2026, 4, date(2026, 9, 26))
    assert place(apple, "year", date(2026, 9, 30)) == (2026, 0, date(2026, 9, 26))


def test_a_week_based_quarter_takes_the_month_yahoo_names_it_by():
    """Costco's third quarter ends 21 days before the May 31 Yahoo gives."""
    costco = ahead(_calendar(COSTCO))
    assert place(costco, "quarter", date(2026, 11, 30)) == (2027, 1, date(2026, 11, 22))
    assert place(costco, "quarter", date(2027, 5, 31)) == (2027, 3, date(2027, 5, 10))
    assert place(costco, "year", date(2027, 8, 31)) == (2027, 0, date(2027, 8, 30))


def test_a_year_end_in_early_november_takes_the_october_month_end():
    broadcom = ahead(_calendar(BROADCOM))
    assert place(broadcom, "year", date(2025, 10, 31)) == (2025, 0, date(2025, 11, 2))
    assert place(broadcom, "year", date(2026, 10, 31)) == (2026, 0, date(2026, 11, 2))


def test_a_year_five_ahead_needs_the_extended_calendar():
    calendar = _calendar(APPLE)
    assert place(calendar, "year", date(2031, 9, 30)) is None
    assert place(ahead(calendar), "year", date(2031, 9, 30)) == (
        2031,
        0,
        date(2031, 9, 26),
    )


def test_a_date_no_period_ends_near_is_not_placed():
    apple = ahead(_calendar(APPLE))
    assert place(apple, "quarter", date(2027, 2, 14)) is None
    # A year must end on a fourth quarter.
    assert place(apple, "year", date(2026, 12, 31)) is None
    assert place(apple, "long_term", date(2026, 12, 31)) is None


def test_a_period_is_reported_by_the_provider_else_by_its_filing():
    provider = {(2027, 1): date(2027, 1, 28)}
    filed = {(2026, 3): date(2026, 7, 31), (2026, 4): date(2026, 10, 30)}
    assert reported_on((2027, 1), provider, filed) == date(2027, 1, 28)
    assert reported_on((2026, 3), provider, filed) == date(2026, 7, 31)
    # A year is reported with its fourth quarter.
    assert reported_on((2026, 0), provider, filed) == date(2026, 10, 30)
    assert reported_on((2027, 2), provider, filed) is None


# --- Share counts ---------------------------------------------------------------

EX = date(2022, 8, 25)


def _means(*rows: tuple[date, str]) -> list[Mean]:
    return [Mean(day, Decimal(value)) for day, value in rows]


def test_the_switch_is_the_first_snapshot_on_the_new_count():
    means = _means(
        (date(2022, 6, 1), "12.0"),
        (date(2022, 8, 10), "12.3"),
        (date(2022, 8, 29), "4.1"),
        (date(2022, 9, 30), "4.2"),
    )
    assert switch_day(means, EX, 3.0) == date(2022, 8, 29)


def test_a_provider_may_switch_before_the_ex_date():
    means = _means(
        (date(2022, 6, 1), "12.0"),
        (date(2022, 8, 18), "4.05"),
        (date(2022, 8, 26), "4.1"),
    )
    assert switch_day(means, EX, 3.0) == date(2022, 8, 18)


def test_one_side_missing_is_the_other_moved_by_the_ratio():
    # Only snapshots near the ex-date and after it: 12.1 is the old count.
    means = _means(
        (date(2022, 8, 20), "12.1"),
        (date(2022, 8, 31), "4.0"),
        (date(2022, 10, 3), "4.1"),
    )
    assert switch_day(means, EX, 3.0) == date(2022, 8, 31)


def test_without_snapshots_near_the_ex_date_the_switch_is_the_ex_date():
    means = _means((date(2022, 6, 1), "12.0"), (date(2022, 10, 3), "4.1"))
    assert switch_day(means, EX, 3.0) == EX


def test_none_moved_in_the_window_switches_at_its_end():
    means = _means(
        (date(2022, 6, 1), "12.0"),
        (date(2022, 9, 10), "12.2"),
        (date(2022, 10, 3), "4.1"),
    )
    assert switch_day(means, EX, 3.0) == EX + timedelta(days=30)


def test_a_loss_beside_a_profit_is_read_by_its_day():
    means = _means(
        (date(2022, 6, 1), "0.30"),
        (date(2022, 8, 20), "-0.05"),
        (date(2022, 8, 28), "-0.02"),
        (date(2022, 10, 3), "0.10"),
    )
    assert switch_day(means, EX, 3.0) == date(2022, 8, 28)


def test_a_figure_moves_onto_todays_count_by_every_later_split():
    apple = [
        Switch(date(2014, 6, 9), 7, 1),
        Switch(date(2020, 8, 31), 4, 1),
    ]
    assert per_share_factor(date(2013, 10, 30), apple) == Fraction(1, 28)
    assert per_share_factor(date(2014, 6, 9), apple) == Fraction(1, 4)
    assert per_share_factor(date(2020, 9, 1), apple) == 1
    assert Decimal("39.75") * 28 / 28 / 28 == Decimal("1.419642857142857142857142857")


# --- The stage ------------------------------------------------------------------


def _snapshots(*rows: tuple) -> pl.DataFrame:
    """(id, ticker, origin, metric, period, period_end, as_of, seen_through,
    mean, low, high, year_ago)"""
    return pl.DataFrame(
        [
            (
                id_,
                ticker,
                "yahoo",
                origin,
                metric,
                period,
                end,
                as_of,
                seen,
                Decimal(mean),
                Decimal(low) if low else None,
                Decimal(high) if high else None,
                20,
                Decimal(ago) if ago else None,
                "USD",
                None,
                None,
            )
            for (
                id_,
                ticker,
                origin,
                metric,
                period,
                end,
                as_of,
                seen,
                mean,
                low,
                high,
                ago,
            ) in rows
        ],
        schema=ESTIMATE_SNAPSHOTS.schema,
        orient="row",
    )


def _actuals(*rows: tuple) -> pl.DataFrame:
    """(id, ticker, period_end, reported_on)"""
    return pl.DataFrame(
        [
            (id_, ticker, "yahoo", "provider", "eps", end, on, on, None, None, "USD")
            for id_, ticker, end, on in rows
        ],
        schema=ESTIMATE_ACTUALS.schema,
        orient="row",
    )


def _actions(*rows: tuple) -> pl.DataFrame:
    return pl.DataFrame(
        [
            (ticker, day, "split", Decimal(new), Decimal(old), None, "provider")
            for ticker, day, new, old in rows
        ],
        schema=PRICE_ACTIONS.schema,
        orient="row",
    )


def _manual(*rows: tuple) -> pl.DataFrame:
    """(id, ticker, as_of, metric, fiscal_year, fiscal_quarter, mean, source)"""
    return pl.DataFrame(
        [
            (
                id_,
                1,
                ticker,
                as_of,
                metric,
                year,
                quarter,
                Decimal(mean),
                None,
                None,
                None,
                None if metric == "eps_growth_long_term" else "USD",
                source,
                f"https://{source}.example/{ticker}",
                f"{ticker} {metric} {year}: {mean}",
                None,
            )
            for id_, ticker, as_of, metric, year, quarter, mean, source in rows
        ],
        schema=MANUAL_ESTIMATES.schema,
        orient="row",
    )


def _run(
    company_id,
    filings,
    snapshots,
    actuals=None,
    actions=None,
    seed=None,
    reports=None,
    manual=None,
    first_bar=None,
    stock_splits=None,
) -> pl.DataFrame:
    data = CompanyData(company_id, shuffle_seed=seed)
    if first_bar is not None:
        data.put(
            PRICE_SERIES,
            pl.DataFrame(
                [(1, "USD", Decimal(1), first_bar, D, D)],
                schema=PRICE_SERIES.schema,
                orient="row",
            ),
        )
    if manual is not None:
        data.put(MANUAL_ESTIMATES, manual)
        data.put(
            TICKERS,
            pl.DataFrame(
                [(1, company_id, "AAPL", "NASDAQ")], schema=TICKERS.schema, orient="row"
            ),
        )
    data.put(FILINGS, filings)
    data.put(ESTIMATE_SNAPSHOTS, snapshots)
    data.put(ESTIMATE_ACTUALS, actuals if actuals is not None else _actuals())
    data.put(
        ESTIMATE_REPORTS, reports if reports is not None else ESTIMATE_REPORTS.empty()
    )
    listed = actions if actions is not None else _actions()
    data.put(PRICE_ACTIONS, listed)
    data.put(
        STOCK_SPLITS,
        stock_splits if stock_splits is not None else filed_splits(listed, company_id),
    )
    return run_consensus_estimates(data)


D = date(2026, 12, 26)
APPLE_SNAPSHOTS = _snapshots(
    (
        1,
        1,
        "provider",
        "eps",
        "quarter",
        date(2026, 12, 31),
        D,
        D,
        "2.91853",
        "2.84",
        "3.18",
        "2.84",
    ),
    (
        2,
        1,
        "provider",
        "eps",
        "year",
        date(2027, 9, 30),
        D,
        D,
        "9.43394",
        "8.16",
        "10.28",
        "8.98",
    ),
    (
        3,
        1,
        "trend",
        "eps",
        "year",
        date(2027, 9, 30),
        date(2026, 9, 27),
        date(2026, 9, 27),
        "9.1",
        None,
        None,
        None,
    ),
    # An archived page of the same day yields to the provider's response.
    (4, 1, "archive", "eps", "year", date(2027, 9, 30), D, D, "9.5", None, None, None),
    # The last quarter, already reported on the day.
    (
        5,
        1,
        "provider",
        "eps",
        "quarter",
        date(2026, 9, 30),
        date(2026, 10, 1),
        date(2026, 10, 29),
        "1.77",
        None,
        None,
        None,
    ),
    # A month end no quarter ends near.
    (
        6,
        1,
        "provider",
        "eps",
        "quarter",
        date(2027, 2, 14),
        D,
        D,
        "1.0",
        None,
        None,
        None,
    ),
    (
        7,
        1,
        "provider",
        "eps_growth_long_term",
        "long_term",
        None,
        D,
        D,
        "0.12",
        None,
        None,
        None,
    ),
)


def test_each_snapshot_is_placed_on_its_fiscal_period():
    out = _run(
        1,
        APPLE,
        APPLE_SNAPSHOTS,
        _actuals((1, 1, date(2026, 9, 30), date(2026, 10, 30))),
    )
    assert out.schema == CONSENSUS_ESTIMATES.schema
    rows = {r["snapshot_id"]: r for r in out.iter_rows(named=True)}
    assert sorted(rows) == [1, 2, 3, 5, 7]
    assert (rows[1]["fiscal_year"], rows[1]["fiscal_quarter"]) == (2027, 1)
    assert rows[1]["period_end"] == date(2026, 12, 28)
    assert rows[1]["provider_period_end"] == date(2026, 12, 31)
    assert (rows[2]["fiscal_year"], rows[2]["fiscal_quarter"]) == (2027, 0)
    assert rows[2]["mean"] == Decimal("9.43394") and rows[2]["split_factor"] == 1.0
    assert rows[3]["origin"] == "trend"
    assert rows[1]["reported_on"] is None
    # The fourth quarter of fiscal 2026 was reported on October 30.
    assert (rows[5]["fiscal_year"], rows[5]["fiscal_quarter"]) == (2026, 4)
    assert rows[5]["reported_on"] == date(2026, 10, 30)
    assert rows[7]["period"] == "long_term" and rows[7]["fiscal_year"] is None
    assert all(r["company_id"] == 1 for r in rows.values())


def test_a_quarter_without_a_provider_actual_is_reported_by_its_filing():
    snapshots = _snapshots(
        (
            1,
            1,
            "provider",
            "eps",
            "quarter",
            date(2026, 6, 30),
            date(2026, 5, 2),
            date(2026, 7, 30),
            "1.4",
            None,
            None,
            None,
        ),
        (
            2,
            1,
            "provider",
            "revenue",
            "year",
            date(2026, 9, 30),
            date(2026, 5, 2),
            date(2026, 7, 30),
            "4e11",
            None,
            None,
            None,
        ),
    )
    out = _run(1, APPLE, snapshots)
    assert out["reported_on"].to_list() == [date(2026, 7, 31), date(2026, 10, 30)]


def test_per_share_estimates_move_onto_todays_count_at_the_providers_switch():
    snapshots = _snapshots(
        (
            1,
            5,
            "provider",
            "eps",
            "year",
            date(2023, 12, 31),
            date(2022, 6, 1),
            date(2022, 6, 1),
            "12.0",
            "9.0",
            "15.0",
            "7.2",
        ),
        (
            2,
            5,
            "provider",
            "eps",
            "year",
            date(2023, 12, 31),
            date(2022, 8, 10),
            date(2022, 8, 28),
            "12.3",
            None,
            None,
            None,
        ),
        (
            3,
            5,
            "provider",
            "eps",
            "year",
            date(2023, 12, 31),
            date(2022, 8, 29),
            date(2022, 9, 29),
            "4.1",
            None,
            None,
            None,
        ),
        (
            4,
            5,
            "provider",
            "eps",
            "year",
            date(2023, 12, 31),
            date(2022, 9, 30),
            date(2022, 9, 30),
            "4.2",
            None,
            None,
            None,
        ),
        (
            5,
            5,
            "provider",
            "revenue",
            "year",
            date(2023, 12, 31),
            date(2022, 6, 1),
            date(2022, 6, 1),
            "1e11",
            None,
            None,
            None,
        ),
    )
    out = _run(5, TESLA, snapshots, actions=_actions((5, EX, 3, 1)))
    eps = out.filter(pl.col("metric") == "eps").sort("as_of")
    assert eps["mean"].to_list() == [
        Decimal("4"),
        Decimal("4.1"),
        Decimal("4.1"),
        Decimal("4.2"),
    ]
    assert eps["split_factor"].to_list() == [1 / 3, 1 / 3, 1.0, 1.0]
    first = eps.row(0, named=True)
    assert (first["low"], first["high"], first["year_ago"]) == (
        Decimal("3"),
        Decimal("5"),
        Decimal("2.4"),
    )
    revenue = out.filter(pl.col("metric") == "revenue").row(0, named=True)
    assert revenue["mean"] == Decimal("1e11") and revenue["split_factor"] == 1.0


def test_a_trend_point_on_a_day_the_provider_saw_is_left_out():
    # A restore merges a backup's provider row over the days a fresh
    # ingest's first trend points fell on: the provider saw those days whole.
    year = date(2027, 9, 30)
    snapshots = _snapshots(
        (
            1,
            1,
            "provider",
            "eps",
            "year",
            year,
            date(2026, 11, 1),
            D,
            "9.4",
            "8",
            "10",
            None,
        ),
        (
            2,
            1,
            "trend",
            "eps",
            "year",
            year,
            date(2026, 12, 19),
            date(2026, 12, 19),
            "9.4",
            None,
            None,
            None,
        ),
        # Before the provider's first day, and on another provider date.
        (
            3,
            1,
            "trend",
            "eps",
            "year",
            year,
            date(2026, 10, 27),
            date(2026, 10, 27),
            "9.5",
            None,
            None,
            None,
        ),
        (
            4,
            1,
            "trend",
            "eps",
            "year",
            date(2028, 9, 30),
            date(2026, 12, 19),
            date(2026, 12, 19),
            "10.6",
            None,
            None,
            None,
        ),
    )
    out = _run(1, APPLE, snapshots)
    assert sorted(out["snapshot_id"].to_list()) == [1, 3, 4]


def _year_row(id_, origin, as_of, seen, mean, end=date(2027, 9, 30)) -> tuple:
    return (id_, 1, origin, "eps", "year", end, as_of, seen, mean, None, None, None)


def test_an_archived_trend_point_stands_only_where_no_page_covers_its_day():
    snapshots = _snapshots(
        _year_row(1, "archive", date(2026, 11, 1), date(2026, 11, 8), "9.4"),
        # Inside the page's week: the page saw the day itself.
        _year_row(2, "archive_trend", date(2026, 11, 4), date(2026, 11, 4), "9.3"),
        # Before it, on no other row's day: the point stands.
        _year_row(3, "archive_trend", date(2026, 10, 2), date(2026, 10, 25), "9.5"),
        # On the day of another origin's row, that row stands.
        _year_row(4, "archive_trend", date(2026, 9, 2), date(2026, 9, 2), "9.6"),
        _year_row(5, "history", date(2026, 9, 2), date(2026, 9, 2), "9.7"),
        # A live trend point on the page's days is not the page's to cover.
        _year_row(6, "trend", date(2026, 11, 5), date(2026, 11, 5), "9.2"),
    )
    out = _run(1, APPLE, snapshots)
    assert sorted(out["snapshot_id"].to_list()) == [1, 3, 5, 6]
    assert out.filter(pl.col("snapshot_id") == 3)["origin"].to_list() == [
        "archive_trend"
    ]


def test_an_archived_trend_point_from_the_periods_results_on_is_left_out():
    # Apple's quarter to June 2026 is reported by its filing on July 31: a
    # page of August still prints its trend, which is no forecast then.
    quarter = date(2026, 6, 30)
    snapshots = _snapshots(
        (
            1,
            1,
            "archive_trend",
            "eps",
            "quarter",
            quarter,
            date(2026, 7, 30),
            date(2026, 7, 30),
            "1.4",
            None,
            None,
            None,
        ),
        (
            2,
            1,
            "archive_trend",
            "eps",
            "quarter",
            quarter,
            date(2026, 7, 31),
            date(2026, 7, 31),
            "1.41",
            None,
            None,
            None,
        ),
        (
            3,
            1,
            "archive_trend",
            "eps",
            "quarter",
            quarter,
            date(2026, 8, 6),
            date(2026, 8, 6),
            "1.42",
            None,
            None,
            None,
        ),
        # An archived page's own row of that day is the page's, and stays.
        (
            4,
            1,
            "archive",
            "eps",
            "quarter",
            quarter,
            date(2026, 8, 13),
            date(2026, 8, 13),
            "1.42",
            None,
            None,
            None,
        ),
    )
    out = _run(1, APPLE, snapshots)
    assert sorted(out["snapshot_id"].to_list()) == [1, 4]
    # The provider's actual, where it has one, dates the results.
    out = _run(
        1, APPLE, snapshots, actuals=_actuals((1, 1, quarter, date(2026, 7, 29)))
    )
    assert sorted(out["snapshot_id"].to_list()) == [4]


def _copied(snapshots: pl.DataFrame, copies: dict[int, str]) -> pl.DataFrame:
    """The rows' addresses: the archived copy each was read from, by id."""
    links = {
        i: f"https://web.archive.org/web/{stamp}/https://finance.yahoo.com/quote/TSLA/analysis"
        for i, stamp in copies.items()
    }
    return snapshots.with_columns(
        pl.col("id")
        .replace_strict(links, default=None, return_dtype=pl.String)
        .alias("source_url")
    )


def test_an_archived_trend_point_is_on_the_count_that_puts_it_beside_its_period():
    # Tesla's 3-for-1 split went ex on 2022-08-25. The pages of June and of
    # late September give the year on the counts of their days.
    year = date(2023, 12, 31)
    NEXT, AFTER = date(2025, 12, 31), date(2024, 12, 31)
    snapshots = _copied(
        _snapshots(
            _year_row(1, "archive", date(2022, 6, 1), date(2022, 6, 8), "12.0", year),
            _year_row(2, "archive", date(2022, 9, 20), date(2022, 9, 27), "4.2", year),
            # A copy after the split recalls July on the new count,
            _year_row(
                3, "archive_trend", date(2022, 7, 1), date(2022, 7, 1), "4.1", year
            ),
            # one before it June on June's,
            _year_row(
                4, "archive_trend", date(2022, 6, 15), date(2022, 6, 15), "12.1", year
            ),
            # and one after it the days after the split on the old count.
            _year_row(
                5, "archive_trend", date(2022, 8, 30), date(2022, 8, 30), "12.3", year
            ),
            # A recalled day with no page of its period to say which count.
            _year_row(
                6, "archive_trend", date(2022, 7, 1), date(2022, 7, 1), "4.1", NEXT
            ),
            # A period's own page the point stands beside on its own count.
            _year_row(7, "archive", date(2022, 6, 1), date(2022, 6, 1), "12.6", AFTER),
            _year_row(
                8, "archive_trend", date(2022, 7, 1), date(2022, 7, 1), "4.3", AFTER
            ),
        ),
        {
            1: "20220601150000",
            2: "20220920150000",
            3: "20220920150000",
            4: "20220715150000",
            5: "20220906150000",
            6: "20220920150000",
            7: "20220601150000",
            8: "20220920150000",
        },
    )
    out = _run(5, TESLA, snapshots, actions=_actions((5, EX, 3, 1)))
    means = dict(zip(out["snapshot_id"].to_list(), out["mean"].to_list()))
    assert means == {
        1: Decimal("4"),
        2: Decimal("4.2"),
        3: Decimal("4.1"),
        4: Decimal("4.0333333333"),
        5: Decimal("4.1"),
        7: Decimal("4.2"),
        8: Decimal("4.3"),
    }
    # The points take no part in the switch: the pages' own counts stand.
    factors = dict(zip(out["snapshot_id"].to_list(), out["split_factor"].to_list()))
    assert (factors[1], factors[2]) == (1 / 3, 1.0)


def test_a_company_without_a_calendar_or_snapshots_has_no_rows():
    assert _run(1, APPLE, _snapshots()).is_empty()
    assert _run(1, APPLE.clear(), APPLE_SNAPSHOTS).is_empty()


def test_the_rows_do_not_depend_on_the_order_they_load_in():
    plain = _run(1, APPLE, APPLE_SNAPSHOTS)
    for seed in (1, 2, 3):
        assert _run(1, APPLE, APPLE_SNAPSHOTS, seed=seed).equals(plain)


def test_the_pipeline_reads_raw_tables_and_publishes_its_tables():
    assert [s.name for s in ESTIMATES.stages] == [
        "consensus_estimates",
        "estimate_surprises",
        "forward_bases",
    ]
    assert ESTIMATES.publishes == (
        "consensus_estimates",
        "estimate_surprises",
        "forward_bases",
    )
    assert ESTIMATES.config == (MANUAL_ESTIMATES,)
    # The KPIs give the surprises' EPS, the splits which of the provider's
    # splits are a share count.
    assert ESTIMATES.follows == ("kpi", "splits")


APPLE_MANUAL = _manual(
    # A far year: no stored row names fiscal 2029.
    (100001, "AAPL", D, "eps", 2029, 0, "11.88", "wallstreetzen"),
    (100002, "AAPL", D, "revenue", 2029, 0, "520000000000", "wallstreetzen"),
    # The page's fiscal 2027, read on a day the provider's row covers: the
    # agent's check against the provider, not a figure of its own.
    (100003, "AAPL", D, "eps", 2027, 0, "9.63", "wallstreetzen"),
    # The same year read on a day no stored row covers (the provider
    # failed): it stands.
    (100004, "AAPL", date(2026, 12, 20), "eps", 2027, 0, "9.40", "yahoo"),
    # The provider's own rate covers D; Finviz's rate of another day stands.
    (100005, "AAPL", D, "eps_growth_long_term", None, None, "0.09", "finviz"),
    (
        100007,
        "AAPL",
        date(2026, 12, 22),
        "eps_growth_long_term",
        None,
        None,
        "0.0856",
        "finviz",
    ),
    # A ticker the company does not list.
    (100006, "XYZ", D, "eps", 2029, 0, "1.00", "wallstreetzen"),
)


def test_a_manual_estimate_is_placed_where_no_stored_row_covers_its_day():
    out = _run(1, APPLE, APPLE_SNAPSHOTS, manual=APPLE_MANUAL)
    rows = {r["snapshot_id"]: r for r in out.iter_rows(named=True)}
    assert {i for i in rows if i < 0} == {-100001, -100002, -100004, -100007}
    far = rows[-100001]
    assert (far["origin"], far["source"], far["period"]) == (
        "manual",
        "wallstreetzen",
        "year",
    )
    assert (far["fiscal_year"], far["fiscal_quarter"]) == (2029, 0)
    assert far["period_end"] == calendar_of(APPLE).extended(6).period_end_of(2029, 4)
    assert far["provider_period_end"] is None
    assert far["as_of"] == far["seen_through"] == D
    assert far["mean"] == Decimal("11.88") and far["split_factor"] == 1.0
    assert far["source_url"] == "https://wallstreetzen.example/AAPL"
    assert rows[-100004]["origin"] == "manual" and rows[-100004]["fiscal_year"] == 2027
    rate = rows[-100007]
    assert rate["period"] == "long_term" and rate["fiscal_year"] is None
    assert rate["mean"] == Decimal("0.0856") and rate["currency"] is None


def test_a_manual_eps_moves_onto_todays_count_by_the_splits_after_its_day():
    out = _run(
        1,
        APPLE,
        APPLE_SNAPSHOTS,
        actions=_actions((1, date(2027, 3, 1), 4, 1)),
        manual=APPLE_MANUAL,
    )
    rows = {r["snapshot_id"]: r for r in out.iter_rows(named=True)}
    assert rows[-100001]["mean"] == Decimal("2.97")
    assert rows[-100001]["split_factor"] == 0.25
    # Revenue is no per-share figure.
    assert rows[-100002]["mean"] == Decimal("520000000000")
    assert rows[-100002]["split_factor"] == 1.0


def test_manual_estimates_stand_without_any_stored_snapshot():
    out = _run(1, APPLE, _snapshots(), manual=APPLE_MANUAL)
    assert sorted(out["snapshot_id"].to_list()) == [
        -100007,
        -100005,
        -100004,
        -100003,
        -100002,
        -100001,
    ]


def test_manual_rows_do_not_depend_on_the_order_they_load_in():
    plain = _run(1, APPLE, APPLE_SNAPSHOTS, manual=APPLE_MANUAL)
    for seed in (1, 2, 3):
        assert _run(1, APPLE, APPLE_SNAPSHOTS, seed=seed, manual=APPLE_MANUAL).equals(
            plain
        )


def test_a_snapshot_dated_before_its_listing_traded_is_left_out():
    # Visa listed on 2008-03-19; the archive's pages for V from 2003 to
    # 2006 are Vivendi Universal's, its growth rate among them.
    early = _snapshots(
        (
            90,
            1,
            "archive",
            "eps_growth_long_term",
            "long_term",
            None,
            date(2005, 6, 1),
            date(2005, 6, 1),
            "0.22",
            None,
            None,
            None,
        )
    )
    snapshots = pl.concat([APPLE_SNAPSHOTS, early])
    unlisted = _run(1, APPLE, snapshots)
    assert 90 in unlisted["snapshot_id"].to_list()
    listed = _run(1, APPLE, snapshots, first_bar=date(2008, 3, 19))
    assert 90 not in listed["snapshot_id"].to_list()
    assert listed.height == unlisted.height - 1


def test_a_per_share_figure_moves_only_by_a_split_the_filings_show():
    """The estimates put a per-share figure on today's count by the splits
    the ratios put closes on it by: a split the filings show, on the
    provider's ex-date and at the filings' ratio (Alphabet's 2014 Class C
    dividend, 1998:1000 to the provider, 2:1 in the filings), and the
    provider's own only before the first fiscal period or after the last
    report. A split only the provider lists between them is none (S&P
    Global's 2026 spin-off of Mobility, 1057:1000)."""
    actions = _actions(
        (5, date(2020, 6, 1), "2", "1"),
        (5, date(2022, 4, 1), "1998", "1000"),
        (5, date(2022, 8, 25), "3", "1"),
        (5, date(2022, 11, 15), "1057", "1000"),
        (5, date(2023, 3, 1), "4", "1"),
    )
    filed = filed_splits(
        _actions((5, date(2022, 3, 30), "2", "1"), (5, date(2022, 8, 25), "3", "1")),
        5,
    )
    assert split_lists(actions, filed, TESLA)[5] == [
        (date(2020, 6, 1), 2, 1),
        (date(2022, 4, 1), 2, 1),
        (date(2022, 8, 25), 3, 1),
        (date(2023, 3, 1), 4, 1),
    ]


def test_a_listing_the_provider_lists_no_action_for_takes_the_filings_splits():
    """A listing with no split or dividend from the provider still takes the
    splits the filings show, on their own dates, as the ratios put its
    closes on them."""
    filed = filed_splits(_actions((5, date(2022, 8, 25), "3", "1")), 5)
    assert split_lists(_actions(), filed, TESLA) == {}
    assert split_lists(_actions(), filed, TESLA, [5])[5] == [(date(2022, 8, 25), 3, 1)]


def _other_site(
    frame: pl.DataFrame, copies: dict[int, tuple[str, str]]
) -> pl.DataFrame:
    """``frame`` with the rows of ``copies`` (id to site and copy timestamp)
    another site's, under its own source, with its copy's address."""
    site = {i: s for i, (s, _) in copies.items()}
    link = {
        i: f"https://web.archive.org/web/{t}/https://www.marketwatch.com/x"
        for i, (_, t) in copies.items()
    }
    return frame.with_columns(
        pl.col("id")
        .replace_strict(site, default=pl.col("source"), return_dtype=pl.String)
        .alias("source"),
        pl.col("id")
        .replace_strict(link, default=pl.col("source_url"), return_dtype=pl.String)
        .alias("source_url"),
    )


def test_another_sites_rows_keep_their_source_and_its_earlier_days_are_recalled():
    snapshots = _other_site(
        _snapshots(
            # A month before its copy, before fiscal 2026's results: stands.
            _year_row(
                1,
                "other_site",
                date(2026, 7, 30),
                date(2026, 7, 30),
                "8.7",
                date(2026, 9, 30),
            ),
            # A month before its copy, after the results of October 30.
            _year_row(
                2,
                "other_site",
                date(2026, 11, 2),
                date(2026, 11, 2),
                "8.8",
                date(2026, 9, 30),
            ),
            # A copy's own figure of its day is the page's, and stays.
            _year_row(
                3,
                "other_site",
                date(2026, 11, 5),
                date(2026, 11, 5),
                "8.9",
                date(2026, 9, 30),
            ),
            # The provider's page of the same day stands beside it.
            _year_row(
                4,
                "archive",
                date(2026, 7, 30),
                date(2026, 7, 30),
                "8.6",
                date(2026, 9, 30),
            ),
        ),
        {
            1: ("marketwatch", "20260830120000"),
            2: ("marketwatch", "20261202120000"),
            3: ("stockanalysis", "20261105120000"),
        },
    )
    out = _run(1, APPLE, snapshots)
    rows = {r["snapshot_id"]: r for r in out.iter_rows(named=True)}
    assert sorted(rows) == [1, 3, 4]
    assert (rows[1]["origin"], rows[1]["source"]) == ("other_site", "marketwatch")
    assert (rows[3]["origin"], rows[3]["source"]) == ("other_site", "stockanalysis")
    assert rows[4]["source"] == "yahoo"


def test_a_manual_estimate_stands_beside_another_sites_figure_of_its_day():
    # Fiscal 2027 on December 20, which no provider row covers: a site's
    # figure of that day does not stand in for the provider's check.
    snapshots = _other_site(
        pl.concat(
            [
                APPLE_SNAPSHOTS,
                _snapshots(
                    _year_row(
                        900, "other_site", date(2026, 12, 20), date(2026, 12, 20), "9.5"
                    )
                ),
            ]
        ),
        {900: ("stockanalysis", "20261220120000")},
    )
    out = _run(1, APPLE, snapshots, manual=APPLE_MANUAL)
    ids = set(out["snapshot_id"].to_list())
    assert {900, -100004} <= ids


def test_another_sites_trend_across_a_split_takes_the_count_that_lines_it_up():
    # Apple's 4-for-1 split on 2026-11-02: MarketWatch's copy of December 1
    # recalls November 1 on the new count, Barron's copy of November 3 on
    # the old one, as Walmart's did the day after its 2024 split.
    year = date(2027, 9, 30)
    snapshots = _other_site(
        _snapshots(
            _year_row(
                1, "archive", date(2026, 10, 28), date(2026, 10, 28), "9.6", year
            ),
            _year_row(
                2, "other_site", date(2026, 11, 1), date(2026, 11, 1), "2.41", year
            ),
            _year_row(
                3, "other_site", date(2026, 10, 3), date(2026, 10, 3), "9.62", year
            ),
            # With no figure of the period to line it up with: left out.
            _year_row(
                4,
                "other_site",
                date(2026, 11, 1),
                date(2026, 11, 1),
                "2.5",
                date(2028, 9, 30),
            ),
        ),
        {
            2: ("marketwatch", "20261201120000"),
            3: ("barrons", "20261103120000"),
            4: ("marketwatch", "20261201120000"),
        },
    )
    out = _run(1, APPLE, snapshots, actions=_actions((1, date(2026, 11, 2), 4, 1)))
    rows = {r["snapshot_id"]: r for r in out.iter_rows(named=True)}
    assert sorted(rows) == [1, 2, 3]
    assert rows[1]["split_factor"] == 0.25 and rows[1]["mean"] == Decimal("2.4")
    assert rows[2]["split_factor"] == 1.0 and rows[2]["mean"] == Decimal("2.41")
    assert rows[3]["split_factor"] == 0.25 and rows[3]["mean"] == Decimal("2.405")
