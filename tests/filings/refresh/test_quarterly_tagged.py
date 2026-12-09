"""Q4 EPS as the year's own 10-K tagged it (:mod:`...quarterly.tagged`)."""

from __future__ import annotations

from datetime import date
from decimal import Decimal

import polars as pl

from filings.refresh.stages.quarterly.tagged import with_tagged_q4

D = Decimal
YEAR_END = date(2011, 12, 31)
DILUTED = "us-gaap:EarningsPerShareDiluted"


def _table(source_type: str = "calculated") -> pl.DataFrame:
    return pl.DataFrame(
        {
            "id": ["q4"],
            "statement": ["Income Statement"],
            "concept": [DILUTED],
            "axis": [None],
            "fiscal_quarter": [4],
            "period_end": [YEAR_END],
            "value": [D("0.16")],
            "original_value": [D("0.16")],
            "source_type": [source_type],
            "filing_id": [9],
            "original_filing_id": [9],
        },
        schema_overrides={
            "value": pl.Decimal(38, 10),
            "original_value": pl.Decimal(38, 10),
            "axis": pl.Utf8,
        },
    )


FILINGS = pl.DataFrame(
    {
        "id": [1, 2],
        "number": ["0001141391-12-000003", "0001141391-14-000003"],
        "form_type": ["10-K", "10-K"],
        "fiscal_period_end": [YEAR_END, date(2013, 12, 31)],
        "filing_date": [date(2012, 2, 16), date(2014, 2, 13)],
    }
)
DOCUMENTS = pl.DataFrame(
    {
        "id": [10, 20],
        "accession": ["0001141391-12-000003", "0001141391-14-000003"],
        "document_type": ["xbrl", "xbrl"],
        "form_type": ["10-K", "10-K"],
    }
)


def _cells(*rows: tuple[int, int, str]) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "document_id": [r[0] for r in rows],
            "row_label": [DILUTED] * len(rows),
            "period_end": [YEAR_END] * len(rows),
            "period_months": [r[1] for r in rows],
            "value": [float(r[2]) for r in rows],
            "unit": ["per_share"] * len(rows),
        }
    )


def test_the_years_own_10k_q4_replaces_the_derived_one() -> None:
    """Mastercard's FY2011 10-K tagged Q4 diluted EPS 0.15; the year less
    nine months gave 0.16."""
    result = with_tagged_q4(
        _table(), FILINGS, DOCUMENTS, _cells((10, 3, "0.15"), (10, 12, "14.85"))
    )
    row = result.row(0, named=True)
    assert row["value"] == D("0.15")
    assert row["original_value"] == D("0.15")
    assert row["source_type"] == "10-K"
    assert row["filing_id"] == 1


def test_a_later_10ks_reprint_is_not_the_years_own() -> None:
    """The FY2013 10-K reprints 2011 on its post-split count."""
    result = with_tagged_q4(_table(), FILINGS, DOCUMENTS, _cells((20, 3, "0.015")))
    assert result["value"][0] == D("0.16")
    assert result["source_type"][0] == "calculated"


def test_a_reported_q4_is_left_as_filed() -> None:
    result = with_tagged_q4(_table("10-Q"), FILINGS, DOCUMENTS, _cells((10, 3, "0.15")))
    assert result["value"][0] == D("0.16")


def test_a_quarter_tagged_on_the_wrong_dates_is_not_used() -> None:
    """Amazon's FY2012 10-K tagged 2011's Q4, 0.38, on 2012's dates."""
    table = _table().with_columns(
        pl.lit(D("0.21")).cast(pl.Decimal(38, 10)).alias("value"),
        pl.lit(D("0.21")).cast(pl.Decimal(38, 10)).alias("original_value"),
    )
    result = with_tagged_q4(table, FILINGS, DOCUMENTS, _cells((10, 3, "0.38")))
    assert result["value"][0] == D("0.21")


def test_a_prior_filing_is_not_the_10k_that_closed_its_year() -> None:
    """A prior filing for 2011 copies the FY2012 10-K's accession, whose
    tag of 2011's fourth quarter is a reprint, not the year's own."""
    prior = pl.DataFrame(
        {
            "id": [-3],
            "number": ["0001141391-13-000003"],
            "form_type": ["10-K"],
            "fiscal_period_end": [YEAR_END],
            "filing_date": [date(2013, 2, 14)],
        }
    )
    documents = pl.concat(
        [
            DOCUMENTS,
            pl.DataFrame(
                {
                    "id": [30],
                    "accession": ["0001141391-13-000003"],
                    "document_type": ["xbrl"],
                    "form_type": ["10-K"],
                }
            ),
        ]
    )
    result = with_tagged_q4(
        _table(),
        FILINGS.filter(pl.col("id") == 2).vstack(prior),
        documents,
        _cells((30, 3, "0.15")),
    )
    assert result["source_type"][0] == "calculated"
