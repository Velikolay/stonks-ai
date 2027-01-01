"""What the forward ratios divide by (docs/estimates.md, section 12): the
rules of :mod:`filings.market.estimates.forward` and the ``forward_bases``
stage on frames built by hand."""

from __future__ import annotations

from datetime import date, timedelta
from decimal import Decimal

import polars as pl

from filings.core.inputs import CompanyData
from filings.core.schemas import (
    CONSENSUS_ESTIMATES,
    ESTIMATE_ACTUALS,
    ESTIMATE_REPORTS,
    FILINGS,
    FORWARD_BASES,
    PRICE_ACTIONS,
    PRICE_SERIES,
)
from filings.market.estimates.forward import (
    Snapshot,
    ahead_share,
    bases,
    first_open_year,
    twelve_months,
)
from filings.market.estimates.stages import run_forward_bases
from filings.models.estimates import STALE_DAYS
from filings.splits.counts import Switch

#: Apple's fiscal years 2018 to 2022, ending on the last Saturday of
#: September.
YEAR_ENDS = {
    2018: date(2018, 9, 29),
    2019: date(2019, 9, 28),
    2020: date(2020, 9, 26),
    2021: date(2021, 9, 25),
    2022: date(2022, 9, 24),
}
#: The day each year's results came out.
REPORTED = {
    2018: date(2018, 11, 1),
    2019: date(2019, 10, 30),
    2020: date(2020, 10, 29),
}


def _snap(
    id_: int,
    metric: str,
    year,
    as_of: date,
    mean: str,
    seen: date | None = None,
    *,
    ago: str | None = None,
    currency: str | None = "USD",
    origin: str = "archive",
    reported: date | None = None,
) -> Snapshot:
    return Snapshot(
        metric=metric,
        fiscal_year=year,
        as_of=as_of,
        seen_through=seen or as_of,
        mean=Decimal(mean),
        year_ago=Decimal(ago) if ago else None,
        currency=currency,
        origin=origin,
        snapshot_id=id_,
        reported_on=reported,
    )


def _on(rows, day: date):
    """The base in effect on ``day``."""
    found = [b for b in rows if b.effective_date <= day]
    return found[-1] if found else None


# --- The twelve months ahead --------------------------------------------------


def test_the_share_of_the_year_ahead_runs_from_one_to_nothing():
    start, end = date(2018, 9, 29), date(2019, 9, 28)
    assert ahead_share(start, start, end) == 1
    assert ahead_share(end, start, end) == 0
    assert ahead_share(end + timedelta(days=30), start, end) == 0
    assert ahead_share(start - timedelta(days=30), start, end) == 1
    assert ahead_share(date(2019, 6, 28), start, end) == Decimal(92) / Decimal(364)
    # A year the calendar gives no start counts 365 days.
    assert ahead_share(end - timedelta(days=73), None, end) == Decimal("0.2")


def test_the_twelve_months_blend_the_two_years_by_the_share_ahead():
    assert twelve_months(Decimal("11.43"), Decimal("12.62"), Decimal(1)) == Decimal(
        "11.43"
    )
    assert twelve_months(Decimal("11.43"), Decimal("12.62"), Decimal(0)) == Decimal(
        "12.62"
    )
    assert twelve_months(Decimal(10), Decimal(20), Decimal("0.25")) == Decimal("17.5")
    # A year with no weight need not be held; one with weight must.
    assert twelve_months(Decimal(10), None, Decimal(1)) == Decimal(10)
    assert twelve_months(None, Decimal(20), Decimal(0)) == Decimal(20)
    assert twelve_months(Decimal(10), None, Decimal("0.5")) is None


# --- The years ahead ----------------------------------------------------------


def test_the_first_open_year_rolls_on_the_day_of_its_results():
    # Known on the day the results came out, so in effect from the next.
    assert first_open_year(date(2019, 10, 29), YEAR_ENDS, REPORTED) == 2019
    assert first_open_year(date(2019, 10, 30), YEAR_ENDS, REPORTED) == 2020
    # Fiscal 2021's results are not dated: out the release window after
    # its end.
    end = YEAR_ENDS[2021]
    assert first_open_year(end + timedelta(days=100), YEAR_ENDS, REPORTED) == 2021
    assert first_open_year(end + timedelta(days=101), YEAR_ENDS, REPORTED) == 2022
    assert first_open_year(date(2030, 1, 1), YEAR_ENDS, REPORTED) is None


def test_a_base_takes_effect_the_day_after_its_consensus_is_known():
    june = date(2019, 6, 17)
    rows = bases(
        [
            _snap(1, "eps", 2019, june, "11.43", ago="11.91"),
            _snap(2, "eps", 2020, june, "12.62"),
            _snap(3, "revenue", 2019, june, "259e9", ago="265.6e9"),
            _snap(4, "revenue", 2020, june, "271e9"),
            _snap(5, "eps_growth_long_term", None, june, "0.12", currency=None),
        ],
        YEAR_ENDS,
        REPORTED,
        [],
        "USD",
    )
    assert _on(rows, june) is None
    base = _on(rows, june + timedelta(days=1))
    assert base is not None and base.effective_date == date(2019, 6, 18)
    assert (base.fiscal_year, base.fy1_start, base.fy1_end) == (
        2019,
        date(2018, 9, 29),
        date(2019, 9, 28),
    )
    assert (base.eps_fy1, base.eps_fy2, base.eps_year_ago) == (
        Decimal("11.43"),
        Decimal("12.62"),
        Decimal("11.91"),
    )
    assert (base.revenue_fy1, base.revenue_fy2, base.revenue_year_ago) == (
        Decimal("259e9"),
        Decimal("271e9"),
        Decimal("265.6e9"),
    )
    assert base.eps_growth_long_term == Decimal("0.12")
    assert (base.eps_currency, base.revenue_currency) == ("USD", "USD")
    assert (base.split_factor, base.as_of, base.origin) == (
        Decimal(1),
        june,
        "archive",
    )
    assert not base.approximate


def test_a_snapshot_is_read_for_the_stale_days_after_it_was_last_seen():
    seen = date(2019, 3, 1)
    rows = bases(
        [_snap(1, "eps", 2019, date(2019, 2, 1), "10", seen)],
        YEAR_ENDS,
        REPORTED,
        [],
        "USD",
    )
    last = seen + timedelta(days=STALE_DAYS)
    assert _on(rows, last + timedelta(days=1)).eps_fy1 == Decimal(10)
    # The day after the stale days the base is empty: the gap stays a gap.
    gone = _on(rows, last + timedelta(days=2))
    assert gone.empty and gone.eps_fy1 is None
    assert gone.effective_date == last + timedelta(days=2)
    # One empty row ends the figures; none follows it.
    assert sum(b.empty for b in rows) == 1


def test_another_sites_figure_is_read_only_where_no_other_is_known():
    june, july = date(2019, 6, 17), date(2019, 7, 15)
    rows = bases(
        [
            _snap(1, "eps", 2019, june, "11.43"),
            _snap(2, "eps", 2020, june, "12.62"),
            # A later site's page, while the provider's June page still
            # stands: the provider's figures stay.
            _snap(3, "eps", 2019, july, "11.9", origin="other_site"),
            _snap(4, "eps", 2020, july, "13.1", origin="other_site"),
        ],
        YEAR_ENDS,
        REPORTED,
        [],
        "USD",
    )
    base = _on(rows, july + timedelta(days=1))
    assert (base.eps_fy1, base.eps_fy2, base.origin) == (
        Decimal("11.43"),
        Decimal("12.62"),
        "archive",
    )
    # Once the provider's page is stale, the site's fills the days.
    after = june + timedelta(days=STALE_DAYS + 1)
    filled = _on(rows, after + timedelta(days=1))
    assert (filled.eps_fy1, filled.eps_fy2, filled.origin) == (
        Decimal("11.9"),
        Decimal("13.1"),
        "other_site",
    )
    # Each year is read on its own: a year the provider holds keeps its
    # figure beside a site's figure of the other.
    mixed = bases(
        [
            _snap(1, "eps", 2019, july, "11.43"),
            _snap(3, "eps", 2019, july, "11.9", origin="other_site"),
            _snap(4, "eps", 2020, july, "13.1", origin="other_site"),
        ],
        YEAR_ENDS,
        REPORTED,
        [],
        "USD",
    )
    base = _on(mixed, july + timedelta(days=1))
    assert (base.eps_fy1, base.eps_fy2) == (Decimal("11.43"), Decimal("13.1"))


def test_the_next_year_takes_over_the_day_after_the_results():
    rows = bases(
        [
            _snap(1, "eps", 2019, date(2019, 10, 1), "11.9"),
            _snap(2, "eps", 2020, date(2019, 10, 1), "12.9"),
            _snap(3, "eps", 2021, date(2019, 10, 1), "14.1"),
        ],
        YEAR_ENDS,
        REPORTED,
        [],
        "USD",
    )
    before = _on(rows, date(2019, 10, 30))
    after = _on(rows, date(2019, 10, 31))
    assert (before.fiscal_year, before.eps_fy1, before.eps_fy2) == (
        2019,
        Decimal("11.9"),
        Decimal("12.9"),
    )
    assert (after.fiscal_year, after.eps_fy1, after.eps_fy2) == (
        2020,
        Decimal("12.9"),
        Decimal("14.1"),
    )
    assert after.fy1_start == YEAR_ENDS[2019]


def test_a_year_reported_by_its_snapshot_is_not_read():
    """Yahoo shows a year it has reported for a while: its snapshot dates
    the results, and from them on it is no consensus."""
    rows = bases(
        [_snap(1, "eps", 2019, date(2019, 10, 1), "11.9", reported=date(2019, 10, 20))],
        YEAR_ENDS,
        {2018: date(2018, 11, 1)},
        [],
        "USD",
    )
    assert _on(rows, date(2019, 10, 20)).eps_fy1 == Decimal("11.9")
    assert _on(rows, date(2019, 10, 21)).eps_fy1 is None


def test_the_year_before_comes_from_the_latest_snapshot_that_gives_it():
    """Yahoo's trend points give a mean alone: the year before stays the
    one the provider's own row gave."""
    rows = bases(
        [
            _snap(1, "eps", 2019, date(2019, 5, 1), "11.0", ago="11.91"),
            _snap(2, "eps", 2019, date(2019, 6, 1), "11.4", origin="trend"),
        ],
        YEAR_ENDS,
        REPORTED,
        [],
        "USD",
    )
    base = _on(rows, date(2019, 6, 2))
    assert (base.eps_fy1, base.eps_year_ago, base.origin) == (
        Decimal("11.4"),
        Decimal("11.91"),
        "trend",
    )


def test_the_far_year_gives_a_yearly_growth_rate_from_the_first():
    day = date(2019, 6, 1)
    rows = bases(
        [
            _snap(1, "eps", 2019, day, "10"),
            _snap(2, "eps", 2020, day, "11"),
            _snap(3, "eps", 2022, day, "13.31", origin="manual"),
        ],
        YEAR_ENDS,
        REPORTED,
        [],
        "USD",
    )
    base = _on(rows, day + timedelta(days=1))
    assert (base.far_year, base.eps_far) == (2022, Decimal("13.31"))
    assert base.eps_growth_far == Decimal("0.1000000000")
    # A loss in the first year gives no rate.
    rows = bases(
        [_snap(1, "eps", 2019, day, "-1"), _snap(2, "eps", 2021, day, "2")],
        YEAR_ENDS,
        REPORTED,
        [],
        "USD",
    )
    base = _on(rows, day + timedelta(days=1))
    assert base.far_year == 2021 and base.eps_growth_far is None


def test_a_year_in_another_currency_is_not_read_beside_the_first():
    day = date(2019, 6, 1)
    rows = bases(
        [
            _snap(1, "eps", 2019, day, "5", currency="EUR"),
            _snap(2, "eps", 2020, day, "6", currency="USD"),
            _snap(3, "revenue", 2019, day, "20e9", currency="TWD"),
            _snap(4, "revenue", 2020, day, "22e9", currency="TWD"),
        ],
        YEAR_ENDS,
        REPORTED,
        [],
        "USD",
    )
    base = _on(rows, day + timedelta(days=1))
    assert (base.eps_currency, base.eps_fy1, base.eps_fy2) == ("EUR", Decimal(5), None)
    assert (base.revenue_currency, base.revenue_fy2) == ("TWD", Decimal("22e9"))


def test_an_estimate_that_names_no_currency_is_the_listings_and_approximate():
    day = date(2005, 6, 1)
    ends = {2004: date(2004, 9, 25), 2005: date(2005, 9, 24), 2006: date(2006, 9, 30)}
    rows = bases(
        [
            _snap(1, "eps", 2005, day, "1.5", currency=None),
            _snap(2, "eps", 2006, day, "1.8", currency="USD"),
        ],
        ends,
        {},
        [],
        "USD",
    )
    base = _on(rows, day + timedelta(days=1))
    assert (base.eps_fy1, base.eps_fy2, base.eps_currency) == (
        Decimal("1.5"),
        Decimal("1.8"),
        "USD",
    )
    assert base.approximate


def test_a_split_puts_the_closes_before_it_on_todays_count():
    """Apple's 4-for-1 split of 2020-08-31: a close before it is a quarter
    of the count the estimates stand on."""
    day = date(2020, 6, 1)
    rows = bases(
        [_snap(1, "eps", 2020, day, "3.2", date(2020, 9, 10))],
        YEAR_ENDS,
        REPORTED,
        [Switch(date(2020, 8, 31), 4, 1)],
        "USD",
    )
    assert _on(rows, date(2020, 8, 30)).split_factor == Decimal("0.25")
    after = _on(rows, date(2020, 8, 31))
    assert after.effective_date == date(2020, 8, 31) and after.split_factor == 1
    assert after.eps_fy1 == Decimal("3.2")


def test_a_day_that_changes_nothing_starts_no_row():
    day = date(2019, 6, 1)
    rows = bases(
        [
            _snap(1, "eps", 2019, day, "10", date(2019, 6, 20)),
            # A year past the far years: its day changes no base.
            _snap(2, "eps", 2026, date(2019, 6, 10), "30", date(2019, 6, 20)),
        ],
        YEAR_ENDS,
        REPORTED,
        [],
        "USD",
    )
    in_june = [b for b in rows if b.effective_date < date(2019, 7, 1)]
    assert len(in_june) == 1


# --- The stage ----------------------------------------------------------------


def _filings() -> pl.DataFrame:
    rows = [
        (1, "10-K", date(2018, 11, 5), date(2018, 9, 29), 2018, 4),
        (2, "10-Q", date(2019, 1, 30), date(2018, 12, 29), 2019, 1),
        (3, "10-Q", date(2019, 5, 1), date(2019, 3, 30), 2019, 2),
        (4, "10-Q", date(2019, 7, 31), date(2019, 6, 29), 2019, 3),
        (5, "10-K", date(2019, 10, 31), date(2019, 9, 28), 2019, 4),
    ]
    return pl.DataFrame(
        [
            (id_, 1, None, "edgar", f"{id_}", form, filed, end, year, q)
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


def _placed(*rows: tuple) -> pl.DataFrame:
    """(id, metric, fiscal_year, as_of, seen_through, mean, year_ago)"""
    out = []
    for id_, metric, year, as_of, seen, mean, ago in rows:
        row = {name: None for name in CONSENSUS_ESTIMATES.schema}
        row.update(
            snapshot_id=id_,
            company_id=1,
            ticker_id=1,
            metric=metric,
            period="year" if year else "long_term",
            fiscal_year=year,
            fiscal_quarter=0 if year else None,
            as_of=as_of,
            seen_through=seen,
            mean=Decimal(mean),
            year_ago=Decimal(ago) if ago else None,
            currency=None if metric == "eps_growth_long_term" else "USD",
            origin="archive",
        )
        out.append(row)
    return pl.DataFrame(out, schema=CONSENSUS_ESTIMATES.schema)


def _data(placed: pl.DataFrame, seed=None) -> CompanyData:
    data = CompanyData(1, shuffle_seed=seed)
    data.put(FILINGS, _filings())
    data.put(CONSENSUS_ESTIMATES, placed)
    data.put(ESTIMATE_ACTUALS, ESTIMATE_ACTUALS.empty())
    data.put(ESTIMATE_REPORTS, ESTIMATE_REPORTS.empty())
    data.put(PRICE_ACTIONS, PRICE_ACTIONS.empty())
    data.put(
        PRICE_SERIES,
        pl.DataFrame(
            [(1, "USD", Decimal(1), date(1980, 12, 12), None, None)],
            schema=PRICE_SERIES.schema,
            orient="row",
        ),
    )
    return data


JUNE_2019 = _placed(
    (1, "eps", 2019, date(2019, 6, 17), date(2019, 10, 31), "11.43", "11.91"),
    (2, "eps", 2020, date(2019, 6, 17), date(2019, 10, 31), "12.62", None),
    (
        3,
        "eps_growth_long_term",
        None,
        date(2019, 6, 17),
        date(2019, 6, 24),
        "0.12",
        None,
    ),
)


def test_the_stage_gives_each_listing_its_bases_from_the_placed_consensus():
    out = run_forward_bases(_data(JUNE_2019))
    assert out.schema == FORWARD_BASES.schema
    first = out.row(0, named=True)
    assert (first["company_id"], first["ticker_id"], first["effective_date"]) == (
        1,
        1,
        date(2019, 6, 18),
    )
    assert (first["fiscal_year"], first["fy1_end"]) == (2019, date(2019, 9, 28))
    assert (first["eps_fy1"], first["eps_fy2"], first["eps_growth_long_term"]) == (
        Decimal("11.43"),
        Decimal("12.62"),
        Decimal("0.12"),
    )
    # Fiscal 2019's 10-K, filed 2019-10-31, ends it as the first year from
    # the next day.
    rolled = out.filter(pl.col("effective_date") == date(2019, 11, 1)).row(
        0, named=True
    )
    assert (rolled["fiscal_year"], rolled["eps_fy1"]) == (2020, Decimal("12.62"))
    assert out.get_column("effective_date").is_sorted()


def test_the_stage_gives_nothing_without_a_calendar_or_a_consensus():
    assert run_forward_bases(_data(CONSENSUS_ESTIMATES.empty())).is_empty()
    data = _data(JUNE_2019)
    data.put(FILINGS, _filings().clear())
    assert run_forward_bases(data).is_empty()


def test_the_stage_does_not_depend_on_the_order_its_inputs_load_in():
    plain = run_forward_bases(_data(JUNE_2019))
    for seed in (1, 2, 3):
        assert run_forward_bases(_data(JUNE_2019, seed=seed)).equals(plain)
