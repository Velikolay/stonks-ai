"""Split and dividend arithmetic: the factor that puts a price back on its
day's count, which of a company's split rows the provider now lists
itself, and the factors that put a bar on today's count with or without
the dividends since reinvested."""

from __future__ import annotations

import json
from datetime import date
from decimal import Decimal
from pathlib import Path

import pytest

from filings.market.prices.adjust import (
    disagreements,
    factor_on,
    factors,
    later_split_factors,
    steps,
    with_unlisted,
)
from filings.market.prices.yahoo import parse
from filings.models.prices import DIVIDEND, OVERRIDE, SPLIT, PriceAction

FIXTURES = Path(__file__).parent / "fixtures"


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


def _dividend(day: date, amount: str) -> PriceAction:
    return PriceAction(day, DIVIDEND, amount=Decimal(amount))


def _closes(*pairs: tuple[date, str]) -> list[tuple[date, Decimal]]:
    return [(day, Decimal(close)) for day, close in pairs]


CLOSES = _closes(
    (date(2020, 8, 5), "440.25"),
    (date(2020, 8, 6), "455.61"),
    (date(2020, 8, 7), "444.45"),
    (date(2020, 8, 28), "499.23"),
    (date(2020, 8, 31), "129.04"),
)


def test_no_actions_give_no_factors_and_every_bar_factor_one():
    assert factors(steps(CLOSES, [])) == []
    one = factor_on(date(2020, 8, 5), [])
    assert (one.split, one.total) == (1.0, 1.0)


def test_a_split_puts_the_bars_before_it_on_todays_count():
    table = factors(steps(CLOSES, [_split(date(2020, 8, 31), 4, 1)]))
    assert [(f.ex_date, f.split, f.total) for f in table] == [
        (date(2020, 8, 31), 0.25, 0.25)
    ]
    assert factor_on(date(2020, 8, 28), table).split == 0.25
    # The ex-date's own bar is on the new count already.
    assert factor_on(date(2020, 8, 31), table).split == 1.0
    assert 499.23 * factor_on(date(2020, 8, 28), table).split == 124.8075


def test_a_reverse_split_raises_the_prices_before_it():
    (factor,) = factors(steps(CLOSES, [_split(date(2020, 8, 31), 77, 100)]))
    assert factor.split == pytest.approx(100 / 77)


def test_a_dividend_is_set_against_the_close_before_its_ex_date():
    table = factors(
        steps(
            CLOSES,
            [_dividend(date(2020, 8, 7), "0.82"), _split(date(2020, 8, 31), 4, 1)],
        )
    )
    dividend, split = table
    assert (split.split, split.total) == (0.25, 0.25)
    assert dividend.split == 0.25
    # 0.82 paid on a share that closed at 455.61 the day before.
    assert dividend.total == pytest.approx(0.25 * (1 - 0.82 / 455.61))
    assert factor_on(date(2020, 8, 6), table) == dividend
    assert factor_on(date(2020, 8, 7), table) == split


def test_a_dividend_on_a_splits_day_is_on_the_count_before_the_split():
    # ASML's 2012 repayment: 11.87 a share before the 77-for-100 consolidation.
    closes = _closes((date(2012, 11, 28), "59.25"), (date(2012, 11, 29), "62.46"))
    (step,) = steps(
        closes,
        [_dividend(date(2012, 11, 29), "11.87"), _split(date(2012, 11, 29), 77, 100)],
    )
    assert step.with_split_and_dividend
    assert step.dividend == pytest.approx(1 - 11.87 / 59.25)
    assert step.split == pytest.approx(100 / 77)


def test_a_dividend_with_no_bar_before_it_or_as_large_as_the_close_is_no_step():
    found = steps(
        CLOSES,
        [_dividend(date(2020, 1, 2), "0.5"), _dividend(date(2020, 8, 28), "444.45")],
    )
    assert [(s.split, s.dividend) for s in found] == [(1.0, 1.0), (1.0, 1.0)]


def _yahoo(name: str, symbol: str, start: date, end: date, unlisted=()):
    body = json.loads((FIXTURES / name).read_text())
    return parse(body, symbol, start, end, unlisted)


def test_the_factors_give_yahoos_adjusted_closes_back():
    history = _yahoo(
        "yahoo_aapl_2020-08.json", "AAPL", date(2020, 8, 3), date(2020, 9, 4)
    )
    closes = [(b.day, b.close) for b in history.bars]
    table = factors(steps(closes, history.actions))
    # The fixture's window holds the August dividend and the split; later
    # dividends are outside it, so the adjusted closes after the split
    # stand on their own factor.
    after = history.adjusted_closes[date(2020, 9, 4)] / float(closes[-1][1])
    for day, close in closes:
        ours = float(close) * factor_on(day, table).total * after
        assert ours == pytest.approx(history.adjusted_closes[day], rel=2e-6), day
    assert (
        disagreements(closes, steps(closes, history.actions), history.adjusted_closes)
        == []
    )


def test_a_dividend_on_a_splits_day_is_no_disagreement():
    consolidation = _split(date(2012, 11, 29), 77, 100, OVERRIDE)
    history = _yahoo(
        "yahoo_asml_2012-11.json",
        "ASML",
        date(2012, 11, 19),
        date(2012, 12, 5),
        [consolidation],
    )
    closes = [(b.day, b.close) for b in history.bars]
    found = steps(closes, list(history.actions) + [consolidation])
    assert [s.with_split_and_dividend for s in found] == [True]
    assert disagreements(closes, found, history.adjusted_closes) == []


def test_a_dividend_the_provider_adjusts_otherwise_is_a_disagreement():
    history = _yahoo(
        "yahoo_aapl_2020-08.json", "AAPL", date(2020, 8, 3), date(2020, 9, 4)
    )
    closes = [(b.day, b.close) for b in history.bars]
    wrong = [
        _dividend(a.ex_date, "8.20") if a.kind == DIVIDEND else a
        for a in history.actions
    ]
    ((day, ours, theirs),) = disagreements(
        closes, steps(closes, wrong), history.adjusted_closes
    )
    assert day == date(2020, 8, 7)
    assert ours == pytest.approx(1 - 8.20 / 455.61, rel=1e-6)
    assert theirs == pytest.approx(1 - 0.82 / 455.61, rel=1e-5)
