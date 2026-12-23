"""A table that prints the measures in its columns and the years in its rows
(``_year_rows``), and a span line over a header of measures or bases
(``_under_span_line``), parser 46.

Microsoft's constant currency reconciliations, fiscal 2015 to 2026, head the
columns "Three Months Ended December 31," over "Revenue | Operating Income |
Net Income | Diluted Earnings per Share" and print "2023 As Reported (GAAP)",
"2024 As Reported (GAAP)", "Percentage Change Y/Y (GAAP)", "Constant
Currency Impact" and "Percentage Change Y/Y Constant Currency" in the rows.
"""

from datetime import date

from filings.parsers.doc_tables import Grid, grid_cells

TITLE = "Financial Performance Constant Currency Reconciliation"


def _cells(rows, title=TITLE):
    return grid_cells(Grid(index=0, rows=rows, title=title))


def _by(cells):
    return {(c.row_label, c.column_header.split(" | ")[-1]): c for c in cells}


def test_the_rows_years_date_columns_of_a_span_and_its_day():
    """The 2023-2025 releases print the span in every column's header."""
    span = "Three Months Ended December 31,"
    cells = _by(
        _cells(
            [
                ["", span, span, span],
                [
                    "($ in millions, except per share amounts)",
                    "Revenue",
                    "Net Income",
                    "Diluted Earnings per Share",
                ],
                ["2023 As Reported (GAAP)", "$62,020", "$21,870", "$2.93"],
                ["2024 As Reported (GAAP)", "$69,632", "$24,108", "$3.23"],
                ["Percentage Change Y/Y (GAAP)", "12%", "10%", "10%"],
                ["Constant Currency Impact", "$171", "$14", "$0.00"],
                ["Percentage Change Y/Y Constant Currency", "12%", "10%", "10%"],
            ]
        )
    )
    revenue = cells[("2023 As Reported (GAAP)", "Revenue")]
    assert (revenue.column_kind, revenue.period_end, revenue.period_months) == (
        "period",
        date(2023, 12, 31),
        3,
    )
    assert cells[("2024 As Reported (GAAP)", "Revenue")].period_end == date(
        2024, 12, 31
    )
    growth = cells[("Percentage Change Y/Y Constant Currency", "Revenue")]
    assert (growth.column_kind, growth.period_end, growth.unit) == (
        "yoy",
        date(2024, 12, 31),
        "percent",
    )
    impact = cells[("Constant Currency Impact", "Revenue")]
    assert (impact.column_kind, impact.period_end) == ("other", date(2024, 12, 31))
    eps = cells[("2024 As Reported (GAAP)", "Diluted Earnings per Share")]
    assert (eps.unit, eps.scale) == ("per_share", 1), "the column names the measure"
    assert cells[("2023 As Reported (GAAP)", "Revenue")].scale == 1_000_000


def test_a_span_line_in_the_label_cell_heads_a_header_of_measures():
    """The fiscal 2015-2022 releases print the span alone above the
    measures; a non-GAAP row reads as a non-GAAP column would."""
    cells = _by(
        _cells(
            [
                ["Twelve Months Ended June 30,", "", ""],
                [
                    "($ in millions, except per share amounts)",
                    "Revenue",
                    "Operating Income",
                ],
                ["2017 As Reported (GAAP)", "$96,571", "$29,025"],
                ["2017 As Adjusted (non-GAAP)", "$96,571", "$29,331"],
                ["2018 As Reported (GAAP)", "$110,360", "$35,058"],
                ["Percentage Change Y/Y (GAAP)", "14%", "21%"],
            ]
        )
    )
    reported = cells[("2018 As Reported (GAAP)", "Operating Income")]
    assert reported.column_header == "Twelve Months Ended June 30 | Operating Income"
    assert (reported.column_kind, reported.period_end, reported.period_months) == (
        "period",
        date(2018, 6, 30),
        12,
    )
    adjusted = cells[("2017 As Adjusted (non-GAAP)", "Operating Income")]
    assert (adjusted.column_kind, adjusted.period_end) == ("other", date(2017, 6, 30))
    assert cells[("Percentage Change Y/Y (GAAP)", "Revenue")].column_kind == "yoy"


def test_a_span_line_over_years_and_bases_is_the_quarter_not_the_year():
    """The fiscal 2026 releases head "2026 | As Reported (GAAP)" under the
    span line, and the years had read as fiscal years."""
    cells = _cells(
        [
            ["Three Months Ended March 31,", "", "", ""],
            ["", "2026", "2025", "Percentage Change Y/Y"],
            ["($ in millions)", "As Reported (GAAP)", "As Reported (GAAP)", "GAAP"],
            ["Revenue", "$82,886", "$70,066", "18%"],
        ]
    )
    first = cells[0]
    assert (
        first.column_header == "Three Months Ended March 31 | 2026 | As Reported (GAAP)"
    )
    assert (first.period_end, first.period_months, first.fiscal_label) == (
        date(2026, 3, 31),
        3,
        None,
    )
    assert cells[1].period_end == date(2025, 3, 31)
    # A basis or member beside the year reads as a member column does
    # (``_measure_period``): only a mapping that names the column reads it.
    assert first.column_kind == "other"


def test_a_span_line_over_years_and_a_scale_dates_the_quarter():
    """Meta's 10-Q MD&A tables print "Three Months Ended March 31," over
    "2026 | 2025 | % change" beside "(in millions, except percentages)",
    and the years had read as fiscal years."""
    cells = _cells(
        [
            ["Three Months Ended March 31,", "", "", ""],
            ["", "2026", "2025", "% change"],
            [
                "",
                "(in millions, except percentages)",
                "(in millions, except percentages)",
                "",
            ],
            ["Advertising", "$ 41,392", "$ 41,392", "5 %"],
        ],
        title="Revenue",
    )
    first = cells[0]
    assert (first.column_kind, first.period_end, first.period_months) == (
        "period",
        date(2026, 3, 31),
        3,
    )


def test_a_dated_span_line_heads_change_columns():
    """The products' growth, fiscal 2016-2022, under "Three Months Ended
    June 30, 2018" alone in the label cell."""
    cells = _cells(
        [
            ["Three Months Ended June 30, 2018", "", ""],
            ["", "Percentage Change Y/Y (GAAP)", "Constant Currency Impact"],
            ["Azure", "89%", "(4)%"],
        ],
        title="Selected Product and Service Revenue Constant Currency Reconciliation",
    )
    assert [c.column_header for c in cells] == [
        "Three Months Ended June 30, 2018 | Percentage Change Y/Y (GAAP)",
        "Three Months Ended June 30, 2018 | Constant Currency Impact",
    ]
    assert {(c.period_end, c.period_months) for c in cells} == {(date(2018, 6, 30), 3)}


def test_a_schedule_of_years_is_not_dated_by_its_rows():
    """Tesla's notes and a schedule of amortization by year to come set no
    year against the one before: no change row, or more than two years."""
    notes = _cells(
        [
            ["", "Year Ended December 31,"],
            ["", "Total"],
            ["2018 Notes", "684,537"],
            ["2019 Notes", "928,050"],
            ["2021 Notes", "1,474,875"],
        ],
        title="Convertible notes",
    )
    assert {c.period_end for c in notes} == {None}
    amortization = _cells(
        [
            ["", "Three Months Ended"],
            ["", "March 31,"],
            ["2017", "32.3"],
            ["2018", "26.3"],
        ],
        title="Amortization",
    )
    assert {c.period_end for c in amortization} == {None}


def test_a_member_column_under_a_dated_span_line_is_no_period_column():
    """ASML's pro forma bridge heads its members and adjustments under
    "Three months ended Dec 31, 2013": dated, but only a mapping that names
    the column reads one, so an adjustment never reads as gross profit."""
    cells = _cells(
        [
            ["Three months ended Dec 31, 2013", "", ""],
            [
                "(in millions EUR)",
                "ASML excl. Cymer",
                "Effects Cymer acquisition: Amortization intangible assets",
            ],
            ["Gross profit", "804.2", "(9.9)"],
        ],
        title="ASML—Summary U.S. GAAP Consolidated Statements of Operations",
    )
    assert {(c.column_kind, c.period_end, c.period_months) for c in cells} == {
        ("other", date(2013, 12, 31), 3)
    }
