"""Split arithmetic: the factor that puts a price back on its day's count,
and which of a company's split rows the provider now lists itself."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

from filings.market.prices.adjust import later_split_factors, with_unlisted
from filings.models.prices import DIVIDEND, OVERRIDE, SPLIT, PriceAction


def _split(day: date, new: int, old: int, origin: str = "provider") -> PriceAction:
    return PriceAction(
        day,
        SPLIT,
        new_shares=Decimal(new),
        old_shares=Decimal(old),
        origin=origin,  # type: ignore[arg-type]
    )


DAYS = [date(2020, 1, 2), date(2020, 6, 1), date(2020, 8, 28), date(2020, 8, 31)]


def test_no_split_leaves_every_day_on_its_count():
    assert later_split_factors(DAYS, []) == [Decimal(1)] * 4


def test_a_split_counts_for_the_days_before_its_ex_date_only():
    factors = later_split_factors(DAYS, [_split(date(2020, 8, 31), 4, 1)])
    assert factors == [Decimal(4), Decimal(4), Decimal(4), Decimal(1)]


def test_splits_multiply_and_a_reverse_split_divides():
    splits = [
        _split(date(2020, 6, 1), 2, 1),
        _split(date(2020, 8, 31), 77, 100),
        PriceAction(date(2020, 3, 1), DIVIDEND, amount=Decimal("0.5")),
    ]
    factors = later_split_factors(DAYS, splits)
    assert factors == [
        Decimal(2) * Decimal("0.77"),
        Decimal("0.77"),
        Decimal("0.77"),
        Decimal(1),
    ]


def test_a_split_before_the_first_day_changes_nothing():
    assert (
        later_split_factors(DAYS, [_split(date(2019, 1, 1), 2, 1)]) == [Decimal(1)] * 4
    )


def test_a_split_row_the_provider_now_lists_is_redundant():
    listed = [_split(date(2020, 8, 31), 4, 1)]
    same_day = _split(date(2020, 8, 31), 4, 1, OVERRIDE)
    other = _split(date(2012, 11, 29), 77, 100, OVERRIDE)
    splits, redundant = with_unlisted(listed, [same_day, other])
    assert splits == [other, listed[0]]
    assert redundant == [same_day]
