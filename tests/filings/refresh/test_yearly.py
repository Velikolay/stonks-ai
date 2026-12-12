"""The yearly layer's two bases (``stages.yearly.with_both_bases``).

A year shows the figure its own 10-K filed; ``restated_value`` is the first
later annual report's reprint when it differs by more than rounding.
"""

from datetime import date
from decimal import Decimal

import polars as pl

from filings.refresh.stages.yearly import with_both_bases

KEY = {
    "statement": "Income Statement",
    "normalized_label": "Revenue",
    "axis": "",
    "member": "",
}
CONCEPT = "us-gaap:Revenues"
YEAR_END = date(2019, 12, 31)


def _rows(value, is_abstract=False, filing_id=10, concept=CONCEPT):
    return pl.DataFrame(
        [
            {
                **KEY,
                "period_end": YEAR_END,
                "value": Decimal(value),
                "filing_id": filing_id,
                "is_abstract": is_abstract,
                "concept": concept,
            }
        ],
        schema_overrides={"value": pl.Decimal(38, 10)},
    )


def _later(*prints):
    """(value, filing_id, printed_in[, concept[, is_duplicate]]) per later print."""
    return pl.DataFrame(
        [
            {
                **KEY,
                "period_end": YEAR_END,
                "value": Decimal(v),
                "filing_id": f,
                "printed_in": p,
                "concept": rest[0] if rest else CONCEPT,
                "is_duplicate": rest[1] if len(rest) > 1 else False,
            }
            for v, f, p, *rest in prints
        ],
        schema_overrides={"value": pl.Decimal(38, 10)},
    )


def _bases(rows, later):
    out = with_both_bases(rows, later).row(0, named=True)
    return (
        out["value"],
        out["original_value"],
        out["restated_value"],
        out["restated_filing_id"],
    )


def test_a_reprint_beyond_rounding_is_kept_beside_the_figure_filed():
    # Uber's FY2020 10-K took 2019 revenue from 14,147 to 13,000 million.
    value, original, restated, restated_by = _bases(
        _rows(14_147_000_000),
        _later((13_000_000_000, 20, date(2020, 12, 31))),
    )
    assert value == original == Decimal(14_147_000_000)
    assert restated == Decimal(13_000_000_000)
    assert restated_by == 20


def test_a_reprint_within_a_tenth_of_a_percent_restates_nothing():
    _, _, restated, restated_by = _bases(
        _rows(5_951_782_000),
        _later((5_951_000_000, 20, date(2020, 12, 31))),
    )
    assert restated is None and restated_by is None


def test_the_same_amount_with_the_other_sign_is_presentation_not_restatement():
    _, _, restated, _ = _bases(
        _rows(-237_000_000),
        _later((237_000_000, 20, date(2020, 12, 31))),
    )
    assert restated is None


def test_the_first_later_report_is_the_reprint():
    _, _, restated, restated_by = _bases(
        _rows(100_000_000),
        _later(
            (90_000_000, 30, date(2021, 12, 31)),
            (95_000_000, 20, date(2020, 12, 31)),
        ),
    )
    assert (restated, restated_by) == (Decimal(95_000_000), 20)


def test_the_years_own_filing_is_no_reprint_of_it():
    _, _, restated, _ = _bases(
        _rows(100_000_000, filing_id=10),
        _later((90_000_000, 10, date(2020, 12, 31))),
    )
    assert restated is None


def test_a_header_has_no_value_on_either_basis():
    _, original, restated, _ = _bases(
        _rows(0, is_abstract=True),
        _later((90_000_000, 20, date(2020, 12, 31))),
    )
    assert original is None and restated is None


NEXT_YEAR = date(2020, 12, 31)


def test_a_report_printing_the_line_twice_reprints_the_rows_own_concept():
    """Two concepts under one caption: the other one is no reprint of it."""
    later = _later((130, 11, NEXT_YEAR, "us-gaap:OtherConcept"), (120, 11, NEXT_YEAR))
    assert _bases(_rows(100), later)[2] == Decimal(120)
    assert _bases(_rows(100), later.reverse())[2] == Decimal(120)


def test_a_report_that_retagged_the_line_reprints_the_line_it_kept():
    """Tesla's 2019 10-K: total revenue under a new concept, the old one a part.

    The year was filed under the old concept, which the report keeps for
    contract revenue alone.
    """
    old = "us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax"
    later = _later(
        (19_187, 11, NEXT_YEAR, old, True),
        (21_461, 11, NEXT_YEAR, CONCEPT, False),
    )
    assert _bases(_rows(21_461, concept=old), later)[2] is None
    assert _bases(_rows(21_461, concept=old), later.reverse())[2] is None


def test_a_print_of_the_figure_filed_wins_over_the_line_dedup_kept():
    """The report printed the year unchanged, under the line dedup dropped."""
    later = _later(
        (100, 11, NEXT_YEAR, CONCEPT, True),
        (140, 11, NEXT_YEAR, CONCEPT, False),
    )
    assert _bases(_rows(100), later)[2] is None
    assert _bases(_rows(100), later.reverse())[2] is None


def test_a_report_that_also_prints_the_figure_filed_restated_nothing():
    later = _later((100, 11, NEXT_YEAR), (140, 11, NEXT_YEAR))
    assert _bases(_rows(100), later)[2] is None
    assert _bases(_rows(100), later.reverse())[2] is None
