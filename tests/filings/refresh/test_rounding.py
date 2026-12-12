"""Telling a rounded reprint from a real change (``rules.rounding``)."""

from decimal import Decimal

import polars as pl
import pytest

from filings.refresh.rules.rounding import (
    differs_beyond_reprint,
    reprint_tolerance_of,
    round_half_away,
    rounds_to,
)

D = pl.Decimal(38, 10)


def _eval(expr: pl.Expr, **columns: list) -> list:
    frame = pl.DataFrame(
        {name: pl.Series(values, dtype=D) for name, values in columns.items()}
    )
    return frame.select(expr.alias("out"))["out"].to_list()


@pytest.mark.parametrize(
    "value, tolerance",
    [
        (Decimal(5_951_000_000), Decimal(500_000)),  # whole millions
        (Decimal(5_951_782_000), Decimal(500)),  # whole thousands
        (Decimal(5_951_782_123), Decimal(0)),  # exact dollars
        (Decimal(0), Decimal(0)),  # zero looks rounded to nothing
    ],
)
def test_reprint_tolerance_is_half_the_unit_the_value_looks_rounded_to(
    value, tolerance
):
    assert reprint_tolerance_of(value) == tolerance


def test_halves_round_away_from_zero_as_filers_round():
    # polars rounds halves to even; a filer prints 2.5 as 3 and -2.5 as -3.
    out = _eval(
        round_half_away(pl.col("v")),
        v=[Decimal("2.5"), Decimal("-2.5"), Decimal("3.5"), Decimal("2.4")],
    )
    assert out == [Decimal(3), Decimal(-3), Decimal(4), Decimal(2)]


def test_a_reprint_in_millions_restates_nothing_within_half_a_million():
    out = _eval(
        differs_beyond_reprint(pl.col("original"), pl.col("reprint")),
        original=[Decimal(5_951_400_000), Decimal(5_951_600_000)],
        reprint=[Decimal(5_951_000_000), Decimal(5_951_000_000)],
    )
    assert out == [False, True]


def test_an_exact_reprint_restates_any_difference():
    out = _eval(
        differs_beyond_reprint(pl.col("original"), pl.col("reprint")),
        original=[Decimal(5_951_782_124)],
        reprint=[Decimal(5_951_782_123)],
    )
    assert out == [True]


def test_rounds_to_needs_the_finer_print_to_round_to_the_target():
    out = _eval(
        rounds_to(pl.col("value"), pl.col("target")),
        value=[
            Decimal(5_951_782_000),  # thousands that round to the millions
            Decimal(5_951_782_000),  # rounds to 5,952 million, not 5,951
            Decimal(1_234),  # equal is always a match
            Decimal(1_499),  # rounds to 1 thousand, but 50% off
        ],
        target=[
            Decimal(5_952_000_000),
            Decimal(5_951_000_000),
            Decimal(1_234),
            Decimal(1_000),
        ],
    )
    assert out == [True, False, True, False]


def test_rounds_to_never_matches_a_target_that_does_not_look_rounded():
    out = _eval(
        rounds_to(pl.col("value"), pl.col("target")),
        value=[Decimal(5_951_782_123)],
        target=[Decimal(5_951_782_120)],
    )
    assert out == [False]
