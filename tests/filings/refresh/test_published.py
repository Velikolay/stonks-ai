"""What the statements publish, and that the KPI pipeline reads nothing
else of theirs."""

from __future__ import annotations

import re
from decimal import Decimal
from pathlib import Path

import polars as pl

from filings.core import schemas
from filings.pg_schemas import SCHEMA_OF
from filings.refresh import pipeline, published

from .builders import company, frame

ROOT = Path(__file__).resolve().parents[3]
#: The KPI pipeline's code: its refresh stages, the extractor, its scripts.
KPI_CODE = sorted(
    [
        *(ROOT / "filings/kpis/stages").glob("*.py"),
        *(ROOT / "filings/kpis").glob("*.py"),
        *(ROOT / "filings/scripts").glob("kpi_*.py"),
    ]
)
#: The tables the statements pipeline writes.
STATEMENT_TABLES = [s.output.name for s in pipeline.STAGES if s.group == "financials"]


def _line(id, label, concept, value, quarter=None, **more):
    row = {
        "id": id,
        "normalized_label": label,
        "concept": concept,
        "value": value,
        "fiscal_year": 2025,
        "filing_id": 1,
        "period_end": "2025-09-30",
        "source_type": "reported",
        **more,
    }
    if quarter is not None:
        row["fiscal_quarter"] = quarter
    return row


def _quarterly(rows):
    return frame("quarterly_financials", rows)


def _yearly(rows):
    return frame("yearly_financials", rows)


# --- The contract -----------------------------------------------------------


def test_the_published_columns_are_fixed():
    """Changing a column is a change for every reader: do it on purpose."""
    assert dict(published.STANDARD_LINES) == {
        "line": pl.String,
        "concept": pl.String,
        "value": pl.Decimal(38, 10),
        "calculated": pl.Boolean,
        "reprint": pl.Boolean,
        "filing_id": pl.Int32,
        "period_end": pl.Date,
        "fiscal_year": pl.Int64,
        "fiscal_quarter": pl.Int64,
        "period_months": pl.Int64,
    }
    assert dict(published.SEGMENT_LINES) == {
        "line": pl.String,
        "axis": pl.String,
        "member": pl.String,
        **{k: v for k, v in published.STANDARD_LINES.items() if k != "line"},
    }
    assert published.SEGMENT_LINE_KEYS == ("revenue", "operating_income")
    assert dict(published.SEGMENT_MEMBERS) == {
        "axis": pl.String,
        "member": pl.String,
        "revenue_rows": pl.Int64,
        "first_revenue_year": pl.Int64,
        "last_revenue_year": pl.Int64,
        "first_year": pl.Int64,
        "last_year": pl.Int64,
        "has_operating_income": pl.Boolean,
        "reports_segment_measure": pl.Boolean,
    }
    assert dict(published.MEMBER_RENAMES) == {
        "axis": pl.String,
        "filed_label": pl.String,
        "member": pl.String,
    }
    assert dict(published.STATEMENT_LINES) == {
        "line": pl.String,
        "statement": pl.String,
        "concept": pl.String,
        "label": pl.String,
        "unit": pl.String,
        "value": pl.Decimal(38, 10),
        "original_value": pl.Decimal(38, 10),
        "calculated": pl.Boolean,
        "reprint": pl.Boolean,
        "filing_id": pl.Int32,
        "original_filing_id": pl.Int32,
        "period_end": pl.Date,
        "fiscal_year": pl.Int64,
        "fiscal_quarter": pl.Int64,
        "period_months": pl.Int64,
    }
    assert sorted(published.LINES) == [
        "eps_diluted",
        "gross_profit",
        "income_tax",
        "net_income",
        "operating_cash_flow",
        "operating_income",
        "pretax_income",
        "revenue",
    ]


def test_every_published_frame_is_built_from_statement_tables_and_keeps_its_columns():
    """A frame reads the statement tables and, beside them, reference
    tables of ``core`` (``year_to_date_lines`` reads each filing's form and
    fiscal period from ``core.filings``), never another pipeline's."""
    for view in published.VIEWS.values():
        statements = [s for s in view.sources if SCHEMA_OF.get(s) != "core"]
        assert statements and set(statements) <= set(STATEMENT_TABLES), view.name
        assert view.name not in schemas.TABLES, view.name
        empty = view.build(*[schemas.TABLES[s].empty() for s in view.sources])
        assert empty.schema == view.schema, view.name


def test_no_kpi_stage_reads_a_statement_table():
    for stage in pipeline.STAGES:
        if stage.group == "kpi":
            assert not set(stage.reads) & set(STATEMENT_TABLES), stage.name


def test_kpi_code_names_no_statement_table():
    """Not in SQL, not as a frame it asks for, not as the registry's
    constant (``YEARLY_FINANCIALS``): a published frame instead. What KPI
    code may import is held by ``tests/test_architecture.py``."""
    for path in KPI_CODE:
        text = path.read_text()
        named = [
            t for t in STATEMENT_TABLES if re.search(rf"\b{t}\b", text, re.IGNORECASE)
        ]
        assert not named, f"{path.name} names {named}"


def test_the_statement_names_are_the_parsers():
    from filings.parsers.sec_xbrl.parser import STATEMENTS

    assert published.STATEMENT_NAMES == tuple(spec.name for spec in STATEMENTS)


def test_a_line_is_known_by_its_statement_and_label():
    assert published.line_key("Income Statement", "Revenue") == "revenue"
    assert published.line_key("Cash Flow Statement", "Revenue") is None
    assert published.line_key(None, None) is None


# --- The lines --------------------------------------------------------------


def test_a_line_is_read_as_filed_and_a_reprint_is_marked():
    lines = published.standard_lines(
        _quarterly(
            [
                # Restated since: the figure first printed is the line.
                _line(1, "Revenue", "us-gaap:Revenues", 90, 1, original_value=100),
                # Before the first filing: only a later comparative has it.
                _line(
                    2,
                    "Revenue",
                    "us-gaap:Revenues",
                    80,
                    2,
                    restated_value=80,
                    fiscal_year=2024,
                ),
                # A segment's revenue and a header are no line.
                _line(3, "Revenue", "us-gaap:Revenues", 7, 1, axis="Product"),
                _line(4, "Revenue", "us-gaap:RevenuesAbstract", 0, 1, is_abstract=True),
            ]
        ),
        _yearly([_line(5, "Revenue", "us-gaap:Revenues", 400, original_value=400)]),
    ).sort("period_months", "fiscal_year")
    assert lines.schema == published.STANDARD_LINES
    assert lines.select(
        "line", "value", "reprint", "fiscal_year", "fiscal_quarter", "period_months"
    ).rows() == [
        ("revenue", Decimal(80), True, 2024, 2, 3),
        ("revenue", Decimal(100), False, 2025, 1, 3),
        # A year closes the fourth quarter.
        ("revenue", Decimal(400), False, 2025, 4, 12),
    ]


def test_statement_lines_give_every_line_on_both_bases_and_the_keyed_reading():
    """A line by its concept, and a line of LINES by its key too, read as
    standard_lines reads it: shown restated, first printed as filed."""
    quarterly = _quarterly(
        [
            # Revenue restated in a year that moved: shown 90, filed 100.
            _line(
                1,
                "Revenue",
                "us-gaap:Revenues",
                90,
                1,
                original_value=100,
                restated_value=90,
                original_filing_id=1,
                restated_filing_id=2,
                filing_id=2,
                unit="usd",
            ),
            _line(
                2,
                "Cost of Revenue",
                "us-gaap:CostOfRevenue",
                40,
                1,
                original_value=40,
                unit="usd",
            ),
            _line(
                3,
                "Revenue",
                "us-gaap:Revenues",
                7,
                1,
                axis="Product",
                original_value=7,
                unit="usd",
            ),
        ]
    )
    lines = published.statement_lines(quarterly, _yearly([]))
    assert lines.schema == published.STATEMENT_LINES
    keyed = published.standard_lines(quarterly, _yearly([]))
    assert lines.select(
        "line", "concept", "label", "value", "original_value", "unit"
    ).rows() == [
        ("revenue", "us-gaap:Revenues", "Revenue", Decimal(90), Decimal(100), "usd"),
        (
            None,
            "us-gaap:CostOfRevenue",
            "Cost of Revenue",
            Decimal(40),
            Decimal(40),
            "usd",
        ),
        (None, "us-gaap:Revenues", "Revenue", Decimal(90), Decimal(100), "usd"),
    ]
    # The keyed row's first print is standard_lines' value.
    assert keyed.get_column("value").to_list() == [Decimal(100)]


def test_segment_lines_are_revenue_and_operating_income_of_reporting_segments():
    # Walmart: operating income on each segment every quarter, revenue on the
    # segments from fiscal 2025 only, and a product line of revenue alone.
    product = {"axis": "Product"}
    lines = published.segment_lines(
        _quarterly(
            [
                _line(
                    1,
                    "Operating Income",
                    "us-gaap:OperatingIncomeLoss",
                    6_000,
                    1,
                    member="Walmart U.S.",
                    original_value=6_100,
                    **product,
                ),
                _line(
                    2,
                    "Revenue",
                    "us-gaap:Revenues",
                    120_000,
                    1,
                    member="Walmart U.S.",
                    original_value=120_000,
                    **product,
                ),
                _line(
                    3,
                    "Operating Income",
                    "us-gaap:OperatingIncomeLoss",
                    -500,
                    1,
                    member="Corporate and support",
                    original_value=-500,
                    **product,
                ),
                # A split of revenue alone: no segment.
                _line(
                    4,
                    "Revenue",
                    "us-gaap:Revenues",
                    70_000,
                    1,
                    member="Grocery",
                    original_value=70_000,
                    **product,
                ),
                # The undimensioned line is no segment's.
                _line(5, "Operating Income", "us-gaap:OperatingIncomeLoss", 7_000, 1),
            ]
        ),
        _yearly([]),
    )
    assert lines.schema == published.SEGMENT_LINES
    assert lines.select("line", "member", "value", "fiscal_quarter").rows() == [
        # As filed: the figure first printed, not the restated one.
        ("operating_income", "Corporate and support", Decimal(-500), 1),
        ("operating_income", "Walmart U.S.", Decimal(6_100), 1),
        ("revenue", "Walmart U.S.", Decimal(120_000), 1),
    ]
    assert published.standard_lines(_quarterly([]), _yearly([])).is_empty()


def test_net_income_is_the_parents_share_and_cash_flow_the_continuing_operations():
    lines = published.standard_lines(
        _quarterly(
            [
                # Q1 tags the parent's share itself, under another label.
                _line(1, "Net Income", "us-gaap:ProfitLoss", 110, 1),
                _line(2, "Net income to shareholders", "us-gaap:NetIncomeLoss", 100, 1),
                # Q2 only the consolidated line and the deduction.
                _line(3, "Net Income", "us-gaap:ProfitLoss", 1_160, 2),
                _line(
                    4,
                    "Noncontrolling interests",
                    published.TO_NONCONTROLLING[0],
                    88,
                    2,
                ),
                # Q3 nothing but the line.
                _line(5, "Net Income", "us-gaap:Other", 50, 3),
                _line(
                    6,
                    "Operating Cash Flow",
                    "us-gaap:NetCashProvidedByUsedInOperatingActivities",
                    7_709,
                    1,
                    statement="Cash Flow Statement",
                ),
                _line(
                    7,
                    "Operating cash flow, continuing operations",
                    published.CONTINUING_OPERATING,
                    6_493,
                    1,
                    statement="Cash Flow Statement",
                ),
            ]
        ),
        _yearly([]),
    )
    income = lines.filter(pl.col("line") == "net_income").sort("fiscal_quarter")
    assert income["value"].to_list() == [Decimal(100), Decimal(1_072), Decimal(50)]
    assert income["concept"].to_list() == [
        "us-gaap:NetIncomeLoss",
        "us-gaap:ProfitLoss less noncontrolling interests",
        "us-gaap:Other",
    ]
    cash = lines.filter(pl.col("line") == "operating_cash_flow")
    assert cash["value"].to_list() == [Decimal(6_493)]


def test_no_statement_rows_publish_no_lines():
    lines = published.standard_lines(_quarterly([]), _yearly([]))
    assert lines.is_empty() and lines.schema == published.STANDARD_LINES


# --- The members ------------------------------------------------------------


def _member(id, label, axis, member, year=2025):
    return _line(id, label, "c", 1, axis=axis, member=member, fiscal_year=year)


def test_members_say_what_they_carry():
    members = published.segment_members(
        _quarterly([]),
        _yearly(
            [
                _member(1, "Revenue", "Business Segment", "Cloud", 2024),
                _member(2, "Revenue", "Business Segment", "Cloud", 2025),
                _member(3, "Operating Income", "Business Segment", "Cloud"),
                # A product line: revenue, and no operating income.
                _member(4, "Revenue", "Product", "Search"),
                # On another line only, dated by it.
                _member(5, "Goodwill", "Business Segment", "Devices", 2023),
                _member(7, "Goodwill", "Business Segment", "Devices", 2024),
                # The undimensioned line is no member.
                _line(6, "Revenue", "c", 1),
            ]
        ),
    )
    assert members.schema == published.SEGMENT_MEMBERS
    assert members.rows() == [
        ("Business Segment", "Cloud", 2, 2024, 2025, 2024, 2025, True, False),
        ("Business Segment", "Devices", 0, None, None, 2023, 2024, False, False),
        ("Product", "Search", 1, 2025, 2025, 2025, 2025, False, False),
    ]


def _dimension(filed, name, axis="us-gaap:StatementBusinessSegmentsAxis"):
    return {
        "member": "m",
        "member_label": filed,
        "normalized_axis_label": axis,
        "normalized_member_label": name,
    }


def test_a_label_as_filed_renamed_on_its_axis_is_published():
    renames = published.member_renames(
        frame(
            "dimension_normalization",
            [
                # A raw segment axis is shown as Business Segment.
                _dimension("MIS", "Moody's Investors Service"),
                _dimension("MIS", "Moody's Investors Service"),
                # Its own name as filed is no rename.
                _dimension("Moody's Analytics", "Moody's Analytics"),
                # A label that names two members names neither.
                _dimension("Shared", "Alpha"),
                _dimension("Shared", "Beta"),
                # Nor one that is a member's name on the axis.
                _dimension("Beta", "Alpha"),
                # On another axis, the same label renames there alone.
                _dimension("Beta", "Beta region", "Geographical"),
                # No name given: no member the statements show.
                _dimension("Stray", None, "Geographical"),
            ],
        )
    )
    assert renames.schema == published.MEMBER_RENAMES
    assert renames.rows() == [
        ("Business Segment", "MIS", "Moody's Investors Service"),
        ("Geographical", "Beta", "Beta region"),
    ]


def test_a_period_with_two_rows_of_a_line_picks_the_same_one_in_any_order():
    rows = [
        _line(1, "Revenue", "us-gaap:Revenues", 100, 1, period_end="2025-09-27"),
        _line(2, "Revenue", "us-gaap:Revenues", 101, 1, period_end="2025-09-30"),
    ]
    for order in (rows, rows[::-1]):
        lines = published.standard_lines(_quarterly(order), _yearly([]))
        # The latest period end.
        assert lines["value"].to_list() == [Decimal(101)]


# --- Reading one in a refresh -----------------------------------------------


def test_a_stage_reads_a_published_frame_like_a_table():
    data = company(
        quarterly_financials=[_line(1, "Revenue", "us-gaap:Revenues", 100, 1)]
    )
    assert data.table("standard_lines")["value"].to_list() == [Decimal(100)]
    # A statement stage wrote the table again: the frame follows it.
    data.put(
        "quarterly_financials",
        _quarterly([_line(1, "Revenue", "us-gaap:Revenues", 120, 1)]),
    )
    assert data.table("standard_lines")["value"].to_list() == [Decimal(120)]
    # With no statement tables at all it is empty, not an error.
    assert company().table("member_renames").schema == published.MEMBER_RENAMES


def test_the_pipeline_loads_the_tables_a_published_frame_is_built_from():
    stage = next(s for s in pipeline.STAGES if s.name == "kpi_facts_normalized")
    tables = pipeline._tables_read(stage)
    assert {"quarterly_financials", "yearly_financials"} <= set(tables)
    assert "dimension_normalization" in tables
    assert set(tables) <= set(schemas.TABLES)


def test_a_segment_notes_measure_on_every_revenue_member_makes_them_segments():
    # Uber: Segment Adjusted EBITDA on Mobility and Delivery, no operating
    # income by segment and no undimensioned EBITDA line. A line whose name
    # says revenue (Broadcom's "Revenue reclassed amount"), one on some of
    # revenue's members only, and one with an undimensioned row are none.
    def member(id, label, name, value=100, axis="Product"):
        return _line(
            id,
            label,
            "us-gaap:Revenues" if label == "Revenue" else "uber:Measure",
            value,
            1,
            axis=axis,
            member=name,
            original_value=value,
        )

    rows = [
        member(1, "Revenue", "Mobility", 7_000),
        member(2, "Revenue", "Delivery", 4_000),
        member(3, "Segment Adjusted EBITDA", "Mobility", 2_000),
        member(4, "Segment Adjusted EBITDA", "Delivery", 900),
        member(5, "Revenue", "Americas", 5_000, axis="Geographical"),
        member(6, "Revenue", "Europe", 3_000, axis="Geographical"),
        member(7, "Revenue reclassed amount", "Americas", 10, axis="Geographical"),
        member(8, "Revenue reclassed amount", "Europe", 10, axis="Geographical"),
        member(9, "Revenue", "Grocery", 2_000, axis="Business Segment"),
        member(10, "Revenue", "Fuel", 1_000, axis="Business Segment"),
        member(11, "Contribution", "Grocery", 500, axis="Business Segment"),
        member(12, "Revenue", "Ads", 900, axis="Channel"),
        member(13, "Revenue", "Subscriptions", 800, axis="Channel"),
        member(14, "Gross profit", "Ads", 300, axis="Channel"),
        member(15, "Gross profit", "Subscriptions", 200, axis="Channel"),
        _line(16, "Gross profit", "us-gaap:GrossProfit", 500, 1),
    ]
    lines = published.segment_lines(_quarterly(rows), _yearly([]))
    assert lines.select("line", "member", "value").rows() == [
        ("revenue", "Delivery", Decimal(4_000)),
        ("revenue", "Mobility", Decimal(7_000)),
    ]
    # The members frame says so too, on the axis the measure is on, so the
    # extractor lists the segments the lines carry.
    yearly = _yearly([{**r, "fiscal_quarter": None} for r in rows])
    members = published.segment_members(_quarterly([]), yearly)
    assert members.filter(pl.col("reports_segment_measure")).select(
        "axis", "member"
    ).rows() == [("Product", "Delivery"), ("Product", "Mobility")]


def test_a_segment_measure_is_read_on_printed_rows_only():
    # A heading row under the measure's label, and a member a restatement
    # dropped (a row with no figure), do not hide the measure's segments.
    def member(id, label, name, value=100, **more):
        return _line(
            id,
            label,
            "us-gaap:Revenues" if label == "Revenue" else "uber:Measure",
            value,
            1,
            axis="Product",
            member=name,
            **{"original_value": value, **more},
        )

    rows = [
        member(1, "Revenue", "Mobility", 7_000),
        member(2, "Revenue", "Delivery", 4_000),
        member(3, "Revenue", "Freight", None, original_value=None),
        member(4, "Segment Adjusted EBITDA", "Mobility", 2_000),
        member(5, "Segment Adjusted EBITDA", "Delivery", 900),
        _line(
            6,
            "Segment Adjusted EBITDA",
            "uber:MeasureAbstract",
            None,
            1,
            is_abstract=True,
        ),
    ]
    lines = published.segment_lines(_quarterly(rows), _yearly([]))
    assert sorted(lines["member"].unique().to_list()) == ["Delivery", "Mobility"]


def test_the_income_tax_is_read_by_concept_and_does_not_move_a_year():
    """The provision's caption varies by filer; income before tax keeps its
    global label. Neither decides a year read restated: Uber's income
    before tax, near zero, overshoots its 10-K where revenue adds up."""
    tax = "us-gaap:IncomeTaxExpenseBenefit"
    pretax = "us-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesExtraordinaryItemsNoncontrollingInterest"
    label = "Income Before Tax from Continuing Operations"
    rows = [
        _line(
            1,
            "Provision for (benefit from) income taxes",
            tax,
            19,
            1,
            original_value=19,
        ),
        _line(2, "Some other tax line", "us-gaap:OtherTaxExpenseBenefit", 5, 1),
    ]
    # Income before tax: three quarters of 30 against a year of 10, the
    # fourth quarter restated since.
    for q in (1, 2, 3):
        rows.append(_line(10 + q, label, pretax, 30, q, original_value=30))
    rows.append(
        _line(14, label, pretax, -70, 4, original_value=-80, restated_value=-70)
    )
    rows.append(
        _line(
            20,
            "Revenue",
            "us-gaap:Revenues",
            100,
            4,
            original_value=90,
            restated_value=100,
        )
    )
    lines = published.standard_lines(_quarterly(rows), _yearly([]))
    got = {
        (r["line"], r["fiscal_quarter"]): r["value"]
        for r in lines.iter_rows(named=True)
    }
    assert got[("income_tax", 1)] == Decimal(19)
    assert got[("pretax_income", 4)] == Decimal(-80)
    # Revenue's year is not moved by income before tax: read as filed.
    assert got[("revenue", 4)] == Decimal(90)


def _fact(id, filing, value, comparative, period="YTD", **more):
    return {
        "id": id,
        "filing_id": filing,
        "concept": "us-gaap:Revenues",
        "label": "Revenue",
        "normalized_label": "Revenue",
        "value": value,
        "comparative_value": comparative,
        "period": period,
        "period_end": "2025-09-30",
        "comparative_period_end": "2024-09-30",
        **more,
    }


def _filing(id, form, quarter, end="2025-09-30", **more):
    return {
        "id": id,
        "form_type": form,
        "filing_date": "2025-10-30",
        "fiscal_period_end": end,
        "fiscal_year": 2025,
        "fiscal_quarter": quarter,
        "is_shell": False,
        **more,
    }


def test_year_to_date_lines_are_each_filings_own_year_to_date_and_comparative():
    """A third quarter's nine months beside the nine months a year back as
    it reprints them, by concept and by the key of LINES; the quarter
    printed beside them, a cut, a balance, another period and a shell's
    filing are not read."""
    facts = frame(
        "financial_facts_normalized",
        [
            _fact(1, 1, 300, 270),
            # The quarter beside it is a third quarter's, not its year to date.
            _fact(2, 1, 100, 90, period="Q", is_duplicate=True),
            _fact(3, 1, 120, 110, axis="Product", member="iPhone"),
            _fact(4, 1, 50, 45, statement="Balance Sheet", concept="us-gaap:Assets"),
            # A comparative period's own fact, printed for another day.
            _fact(5, 1, 270, 250, period_end="2024-09-30"),
            _fact(6, 2, 999, 1),
            _fact(7, 3, 400, 360, period_end="2025-12-31"),
        ],
    )
    filings = frame(
        "filings",
        [
            _filing(1, "10-Q", 3),
            _filing(2, "10-Q", 3, is_shell=True),
            _filing(3, "10-K", None, end="2025-12-31", filing_date="2026-02-01"),
        ],
    )
    lines = published.year_to_date_lines(facts, filings)
    assert lines.schema == published.YEAR_TO_DATE_LINES
    assert lines.select(
        "line",
        "concept",
        "filing_id",
        "value",
        "comparative_value",
        "fiscal_quarter",
        "period_months",
    ).sort("filing_id", "line", nulls_last=True).rows() == [
        ("revenue", "us-gaap:Revenues", 1, Decimal(300), Decimal(270), 3, 9),
        (None, "us-gaap:Revenues", 1, Decimal(300), Decimal(270), 3, 9),
        # A 10-K's year to date is its year, its fourth quarter's.
        ("revenue", "us-gaap:Revenues", 3, Decimal(400), Decimal(360), 4, 12),
        (None, "us-gaap:Revenues", 3, Decimal(400), Decimal(360), 4, 12),
    ]


def test_a_line_of_two_concepts_is_read_on_the_one_dedup_kept():
    """Tesla's 10-Qs print total revenues beside a partial revenue from
    contracts under one line: the line is the concept dedup kept, and a
    line none of whose concepts it kept keeps them all."""
    facts = frame(
        "financial_facts_normalized",
        [
            _fact(1, 1, 18756, 10389),
            _fact(
                2,
                1,
                1895,
                1100,
                concept="us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax",
                is_duplicate=True,
            ),
            _fact(
                3,
                1,
                40,
                30,
                concept="us-gaap:InterestExpense",
                label="Interest",
                normalized_label="Interest Expense",
                is_duplicate=True,
            ),
        ],
    )
    lines = published.year_to_date_lines(
        facts, frame("filings", [_filing(1, "10-Q", 3)])
    )
    assert sorted(
        lines.filter(pl.col("line").is_null()).select("concept", "value").rows()
    ) == [
        ("us-gaap:InterestExpense", Decimal(40)),
        ("us-gaap:Revenues", Decimal(18756)),
    ]


def test_a_line_printed_beside_a_rollup_of_its_concept_reads_the_print():
    """Costco's overrides make operating cash flow the parent of its non-cash
    lease expense, and the refresh adds a rollup of that one child beside
    the line printed: the line is the print, in any row order."""
    rows = [
        _fact(
            1,
            1,
            13335,
            11339,
            statement="Cash Flow Statement",
            concept="us-gaap:NetCashProvidedByUsedInOperatingActivities",
            normalized_label="Operating Cash Flow",
        ),
        _fact(
            2,
            1,
            303,
            315,
            statement="Cash Flow Statement",
            concept="us-gaap:NetCashProvidedByUsedInOperatingActivities",
            normalized_label="Operating Cash Flow",
            is_synthetic=True,
            is_duplicate=True,
        ),
    ]
    filings = frame("filings", [_filing(1, "10-Q", 3)])
    for order in (rows, rows[::-1]):
        lines = published.year_to_date_lines(
            frame("financial_facts_normalized", order), filings
        )
        assert lines.select("line", "value").sort("line", nulls_last=True).rows() == [
            ("operating_cash_flow", Decimal(13335)),
            (None, Decimal(13335)),
        ]


def test_revenue_breakdowns_are_the_revenue_lines_stored_sets_with_their_years():
    stored = pl.DataFrame(
        [
            (
                "Income Statement",
                "Revenue",
                "Product",
                "",
                ["Services", "Products"],
                [2019, 2025, 2020],
                "inferred",
            ),
            (
                "Income Statement",
                "Revenue",
                "Product",
                "Products",
                ["iPhone", "Mac", "iPad"],
                [2019, 2020],
                "override",
            ),
            ("Income Statement", "Revenue", "Product", None, [], [2019], "override"),
            (
                "Income Statement",
                "Cost of Revenue",
                "Product",
                "",
                ["Services", "Products"],
                [2019],
                "inferred",
            ),
            (
                "Balance Sheet",
                "Revenue",
                "Product",
                "",
                ["Services", "Products"],
                [2019],
                "inferred",
            ),
        ],
        schema={
            "statement": pl.String,
            "normalized_label": pl.String,
            "axis": pl.String,
            "parent_member": pl.String,
            "members": pl.List(pl.String),
            "fiscal_years": pl.List(pl.Int32),
            "source": pl.String,
        },
        orient="row",
    )
    out = published.revenue_breakdowns(stored)
    assert out.schema == published.REVENUE_BREAKDOWNS
    assert out.rows() == [
        ("Product", "", ["Products", "Services"], 2019, 2025, "inferred"),
        ("Product", "Products", ["Mac", "iPad", "iPhone"], 2019, 2020, "override"),
    ]
