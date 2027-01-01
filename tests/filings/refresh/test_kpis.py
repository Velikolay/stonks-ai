"""KPI stages: mapping cells, placing periods, dedup, derived quarters, guidance."""

from datetime import date
from decimal import Decimal

import polars as pl

from filings.core import schemas
from filings.fiscal_periods import FilingPeriod, FiscalCalendar
from filings.kpis.stages import guidance, normalized, periods
from filings.kpis.stages.calendar import resolve
from filings.refresh import pipeline

from .builders import company, frame

#: NVIDIA's calendar: fiscal years end on the last Sunday of January and are
#: named for the calendar year they end in.
NVIDIA_FILINGS = [
    {
        "id": 1,
        "form_type": "10-K",
        "fiscal_period_end": "2025-01-26",
        "fiscal_year": 2025,
        "fiscal_quarter": 4,
    },
    {
        "id": 2,
        "form_type": "10-Q",
        "fiscal_period_end": "2025-04-27",
        "fiscal_year": 2026,
        "fiscal_quarter": 1,
    },
    {
        "id": 3,
        "form_type": "10-Q",
        "fiscal_period_end": "2025-07-27",
        "fiscal_year": 2026,
        "fiscal_quarter": 2,
    },
    {
        "id": 4,
        "form_type": "10-Q",
        "fiscal_period_end": "2025-10-26",
        "fiscal_year": 2026,
        "fiscal_quarter": 3,
    },
    {
        "id": 5,
        "form_type": "10-K",
        "fiscal_period_end": "2026-01-25",
        "fiscal_year": 2026,
        "fiscal_quarter": 4,
    },
]

CALENDAR_FILINGS = [
    {
        "id": 1,
        "form_type": "10-K",
        "fiscal_period_end": "2024-12-31",
        "fiscal_year": 2024,
        "fiscal_quarter": 4,
    },
    {
        "id": 2,
        "form_type": "10-Q",
        "fiscal_period_end": "2025-03-31",
        "fiscal_year": 2025,
        "fiscal_quarter": 1,
    },
    {
        "id": 3,
        "form_type": "10-Q",
        "fiscal_period_end": "2025-06-30",
        "fiscal_year": 2025,
        "fiscal_quarter": 2,
    },
    {
        "id": 4,
        "form_type": "10-Q",
        "fiscal_period_end": "2025-09-30",
        "fiscal_year": 2025,
        "fiscal_quarter": 3,
    },
    {
        "id": 5,
        "form_type": "10-K",
        "fiscal_period_end": "2025-12-31",
        "fiscal_year": 2025,
        "fiscal_quarter": 4,
    },
]


def _calendar(rows):
    return FiscalCalendar.of(
        FilingPeriod(
            r["id"],
            r["form_type"],
            date.fromisoformat(r["fiscal_period_end"]),
            r["fiscal_year"],
            r["fiscal_quarter"],
        )
        for r in rows
    )


def test_calendar_places_a_52_53_week_quarter_and_its_label():
    cal = _calendar(NVIDIA_FILINGS)
    assert cal.period_of(date(2025, 10, 26)) == (2026, 3)
    assert cal.period_of(date(2026, 1, 25)) == (2026, 4)
    # A quarter no filing covers, a year later: whole quarters before the
    # extrapolated year end.
    assert cal.period_of(date(2026, 10, 25)) == (2027, 3)
    assert resolve(cal, None, None, "Q3 2026", stock=False) == (
        2026,
        3,
        3,
        date(2025, 10, 26),
    )
    assert resolve(cal, None, None, "FY 2026", stock=False) == (
        2026,
        4,
        12,
        date(2026, 1, 25),
    )


def test_a_quarter_before_the_filings_of_a_month_end_year_closes_on_a_month_end():
    # Microsoft's fiscal year ends on June 30; its releases reach back years
    # before its first 10-Q, where the quarter end is estimated.
    cal = _calendar(
        [
            {
                "id": 1,
                "form_type": "10-K",
                "fiscal_period_end": "2024-06-30",
                "fiscal_year": 2024,
                "fiscal_quarter": 4,
            },
            {
                "id": 2,
                "form_type": "10-Q",
                "fiscal_period_end": "2024-09-30",
                "fiscal_year": 2025,
                "fiscal_quarter": 1,
            },
        ]
    )
    assert [cal.period_end_of(2015, q) for q in (1, 2, 3, 4)] == [
        date(2014, 9, 30),
        date(2014, 12, 31),
        date(2015, 3, 31),
        date(2015, 6, 30),
    ]
    # NVIDIA's 52/53-week year: its 10-Qs end 13, 26 and 39 weeks after the
    # year end before, so the second quarter is 26 weeks after the estimated
    # year end (it ended on July 28, 2019; months before gave July 26).
    assert _calendar(NVIDIA_FILINGS).period_end_of(2020, 2) == date(2019, 7, 27)


def test_a_quarter_before_every_filing_is_estimated_from_the_year_ends():
    from filings.fiscal_periods import FilingPeriod, FiscalCalendar

    # Visa: a September year end, filings from fiscal 2009 only.
    cal = FiscalCalendar.of(
        [
            FilingPeriod(1, "10-K", date(2009, 9, 30), 2009, 4),
            FilingPeriod(2, "10-K", date(2010, 9, 30), 2010, 4),
        ]
    )
    assert cal.period_end_of(2008, 3) == date(2008, 6, 30)
    assert cal.period_end_of(2006, 1) == date(2005, 12, 31)


def test_resolve_needs_a_span_except_for_a_stock():
    cal = _calendar(CALENDAR_FILINGS)
    assert resolve(cal, date(2025, 9, 30), None, None, stock=False) is None
    assert resolve(cal, date(2025, 9, 30), None, None, stock=True) == (
        2025,
        3,
        0,
        date(2025, 9, 30),
    )
    assert resolve(cal, date(2025, 9, 30), 9, None, stock=False) == (
        2025,
        3,
        9,
        date(2025, 9, 30),
    )


DEFINITIONS = [
    {
        "company_id": 0,
        "kpi": "free_cash_flow",
        "label": "Free Cash Flow",
        "category": "non_gaap",
        "unit": "usd",
        "aggregation": "flow",
    },
    {
        "company_id": 1,
        "kpi": "paid_memberships",
        "label": "Paid Memberships",
        "category": "operating",
        "unit": "count",
        "aggregation": "stock",
    },
]
MAPPINGS = [
    {
        "id": 1,
        "company_id": 0,
        "kpi": "free_cash_flow",
        "row_pattern": "free cash flow.*",
        "weight": 1,
    },
    {
        "id": 2,
        "company_id": 1,
        "kpi": "paid_memberships",
        "row_pattern": r"paid memberships at end of period.*",
        "weight": 1,
    },
    # A narrower company row wins over the global one inside its section.
    {
        "id": 3,
        "company_id": 1,
        "kpi": "paid_memberships",
        "row_pattern": "free cash flow",
        "path_pattern": "memberships",
        "weight": 1,
    },
]
DOCUMENTS = [
    {
        "id": 10,
        "document_type": "release",
        "published_date": "2025-10-21",
        "url": "https://sec.gov/q3.htm",
        "source": "edgar",
        "content_type": "html",
        "sha256": "a",
        "size": 1,
        "is_image_only": False,
    },
    {
        "id": 11,
        "document_type": "release",
        "published_date": "2026-01-20",
        "url": "https://sec.gov/q4.htm",
        "source": "edgar",
        "content_type": "html",
        "sha256": "b",
        "size": 1,
        "is_image_only": False,
    },
]


def _cell(
    id,
    doc,
    label,
    header,
    value,
    *,
    end=None,
    months=None,
    fiscal=None,
    scale=1,
    path="",
    column=1,
):
    return {
        "id": id,
        "document_id": doc,
        "table_index": 0,
        "table_title": "",
        "row_index": id,
        "row_label": label,
        "row_path": path,
        "column_index": column,
        "column_header": header,
        "column_kind": "period",
        "period_end": end,
        "period_months": months,
        "fiscal_label": fiscal,
        "raw_text": str(value),
        "value": value,
        "unit": "currency",
        "scale": scale,
    }


def _data(cells, extracted=()):
    return company(
        filings=CALENDAR_FILINGS,
        source_documents=DOCUMENTS,
        document_cells=cells,
        kpi_definitions=DEFINITIONS,
        kpi_mappings=MAPPINGS,
        kpi_prose_facts=list(extracted),
    )


def test_cells_map_scale_place_and_keep_the_first_print():
    data = _data(
        [
            _cell(
                1,
                10,
                "Free cash flow (1)",
                "Three Months Ended | Sep 30, 2025",
                120,
                end="2025-09-30",
                months=3,
                scale=1_000_000,
            ),
            # The next release reprints Q3 at another value: kept as a duplicate.
            _cell(
                2, 11, "Free cash flow", "Q3'25", 125, fiscal="Q3 2025", scale=1_000_000
            ),
            _cell(
                3,
                11,
                "Paid memberships at end of period (in thousands)",
                "Q4'25",
                301_600,
                fiscal="Q4 2025",
                scale=1_000,
            ),
            _cell(4, 11, "Unmapped line", "Q4'25", 5, fiscal="Q4 2025"),
        ]
    )
    out = normalized.run(data)
    fcf = out.filter(pl.col("kpi") == "free_cash_flow").sort("published_date")
    assert fcf["value"].to_list() == [Decimal(120_000_000), Decimal(125_000_000)]
    assert fcf["is_duplicate"].to_list() == [False, True]
    assert fcf["fiscal_quarter"].to_list() == [3, 3]
    first = fcf.row(0, named=True)
    assert first["source_url"] == "https://sec.gov/q3.htm"
    assert (
        first["source_quote"]
        == "Free cash flow (1) | Three Months Ended | Sep 30, 2025 | 120"
    )
    members = out.filter(pl.col("kpi") == "paid_memberships").row(0, named=True)
    assert members["value"] == Decimal(301_600_000)
    assert (
        members["fiscal_year"],
        members["fiscal_quarter"],
        members["period_months"],
    ) == (2025, 4, 0)
    assert members["period_end"] == date(2025, 12, 31)
    assert out.height == 3


def test_a_sentence_read_as_cells_is_quoted_whole():
    # A count listed by place (documents/place_counts.py): no table, so a
    # negative table index, and the sentence is the table title.
    sentence = (
        "We currently operate 301,600 paid memberships, including 200,000 in "
        "the United States and 101,600 in Canada."
    )
    cell = {
        **_cell(
            1,
            11,
            "paid memberships at end of period",
            "",
            301_600,
            end="2025-12-31",
            months=0,
        ),
        "table_index": -1,
        "table_title": sentence,
        "row_path": "(sentence)",
        "unit": "count",
    }
    # The table mapping of the same row (mapping 2, no path pattern) does
    # not read a sentence, nor one whose path pattern only rules a table
    # out (the global non-GAAP rows' ^(?!.*segment)): only a mapping that
    # names its path does.
    assert normalized.run(_data([cell])).is_empty()
    tables_only = {
        "id": 3,
        "company_id": 1,
        "kpi": "paid_memberships",
        "row_pattern": r"paid memberships at end of period",
        "path_pattern": r"^(?!.*segment)",
        "document_type": None,
        "weight": 1,
    }
    assert not normalized.matching_mappings(
        [tables_only], cell["row_label"], "(sentence) > x", "release", sentence=True
    )
    sentences = {
        "id": 4,
        "company_id": 1,
        "kpi": "paid_memberships",
        "row_pattern": r"paid memberships at end of period",
        "path_pattern": r"^\(sentence\)",
        "weight": 1,
    }
    data = company(
        filings=CALENDAR_FILINGS,
        source_documents=DOCUMENTS,
        document_cells=[cell],
        kpi_definitions=DEFINITIONS,
        kpi_mappings=MAPPINGS + [sentences],
        kpi_prose_facts=[],
    )
    out = normalized.run(data)
    row = out.filter(pl.col("kpi") == "paid_memberships").row(0, named=True)
    assert row["mapping_id"] == 4
    assert row["source_quote"] == sentence
    assert (row["fiscal_year"], row["fiscal_quarter"], row["value"]) == (
        2025,
        4,
        Decimal(301_600),
    )


def test_path_pattern_and_company_rows_take_precedence():
    data = _data(
        [
            _cell(
                1,
                10,
                "Free cash flow",
                "Q3 2025",
                7,
                fiscal="Q3 2025",
                path="Streaming memberships",
            )
        ]
    )
    out = normalized.run(data)
    assert out["kpi"].to_list() == ["paid_memberships"]


def _flow(id, doc, header, value, fiscal, months):
    return _cell(id, doc, "Free cash flow", header, value, fiscal=fiscal, months=months)


def test_quarters_derive_from_year_to_date_and_q4_from_the_year():
    data = _data(
        [
            _flow(1, 10, "Q1", 10, "Q1 2025", 3),
            _flow(2, 10, "6M", 25, "Q2 2025", 6),
            _flow(3, 10, "9M", 45, "Q3 2025", 9),
            _flow(4, 11, "FY", 70, "FY 2025", 12),
        ]
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    quarterly = periods.run_quarterly(data)
    rows = {r["fiscal_quarter"]: r for r in quarterly.to_dicts()}
    assert {q: r["value"] for q, r in rows.items()} == {1: 10, 2: 15, 3: 20, 4: 25}
    assert rows[1]["source_type"] == "reported"
    assert rows[4]["source_type"] == "calculated"
    # The derived quarter names both components and their documents.
    assert rows[4]["source_url"] == "https://sec.gov/q4.htm"
    assert "FY 2025 = 70" in rows[4]["source_quote"]
    assert "https://sec.gov/q3.htm" in rows[4]["source_quote"]
    assert rows[4]["period_end"] == date(2025, 12, 31)
    data.put("quarterly_kpis", quarterly)
    yearly = periods.run_yearly(data).row(0, named=True)
    assert (yearly["value"], yearly["source_type"]) == (70, "reported")


def test_a_quarter_below_zero_by_its_parts_rounding_alone_is_zero():
    # NVIDIA's fiscal 2009: 123.9 million of repurchases in the first
    # quarter, 123,896 thousand for the half year, as the next 10-Q tags it.
    def derived(*cells: dict) -> dict[int, dict]:
        data = _data(list(cells))
        data.put("kpi_facts_normalized", normalized.run(data))
        return {r["fiscal_quarter"]: r for r in periods.run_quarterly(data).to_dicts()}

    rows = derived(
        _flow(1, 10, "Q1", Decimal("123.9"), "Q1 2025", 3),
        _flow(2, 10, "6M", Decimal("123.896"), "Q2 2025", 6),
    )
    assert rows[2]["value"] == 0
    assert rows[2]["source_quote"].endswith("= -0.004, within their rounding: 0")
    # Short of the year to date by more than rounding: the figure stays.
    rows = derived(
        _flow(1, 10, "Q1", 130, "Q1 2025", 3),
        _flow(2, 10, "6M", 120, "Q2 2025", 6),
    )
    assert rows[2]["value"] == -10
    # A series that prints figures below zero keeps its remainder.
    rows = derived(
        _flow(1, 10, "Q1", Decimal("123.9"), "Q1 2025", 3),
        _flow(2, 10, "6M", Decimal("123.896"), "Q2 2025", 6),
        _flow(3, 11, "Q1", -5, "Q1 2024", 3),
    )
    assert rows[2]["value"] == Decimal("-0.004")


def test_a_year_with_four_quarters_and_no_annual_print_is_their_sum():
    data = _data([_flow(i, 11, f"Q{i}", 10 * i, f"Q{i} 2025", 3) for i in range(1, 5)])
    data.put("kpi_facts_normalized", normalized.run(data))
    data.put("quarterly_kpis", periods.run_quarterly(data))
    yearly = periods.run_yearly(data).row(0, named=True)
    assert (yearly["value"], yearly["source_type"]) == (100, "calculated")
    assert yearly["source_quote"].startswith("= Q1 2025 = 10")


def test_a_stock_is_never_summed_into_a_year():
    data = _data(
        [
            _cell(
                i,
                10,
                "Paid memberships at end of period",
                f"Q{i}",
                100 + i,
                fiscal=f"Q{i} 2025",
                column=i,
            )
            for i in (1, 2, 3)
        ]
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    data.put("quarterly_kpis", periods.run_quarterly(data))
    assert periods.run_quarterly(data).height == 3
    assert periods.run_yearly(data).is_empty()


def _guidance(id, issued, low, high):
    return {
        "id": id,
        "company_id": 1,
        "kpi": "free_cash_flow",
        "axis": "",
        "member": "",
        "kind": "guidance",
        "fiscal_year": 2025,
        "fiscal_quarter": 4,
        "low": low,
        "high": high,
        "issued_date": issued,
        "source_url": f"https://ir.example.com/{id}.pdf",
        "quote": "We expect free cash flow of",
        "status": "accepted",
        "method": "manual",
    }


def test_guidance_keeps_every_issue_and_marks_the_last_before_the_result():
    data = _data(
        [_flow(1, 11, "Q4", 25, "Q4 2025", 3)],
        extracted=[
            _guidance(1, "2025-07-20", Decimal(20), Decimal(24)),
            _guidance(2, "2025-10-21", Decimal(22), Decimal(26)),
            # Issued after the result: a later restatement of the outlook.
            _guidance(3, "2026-02-01", Decimal(1), Decimal(2)),
        ],
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    data.put("quarterly_kpis", periods.run_quarterly(data))
    out = guidance.run(data).sort("issued_date")
    assert out["is_latest"].to_list() == [False, True, False]
    assert out["actual"].to_list() == [25, 25, 25]
    assert out["source_url"].to_list()[1] == "https://ir.example.com/2.pdf"


def test_a_period_that_had_not_ended_at_publication_is_not_a_result():
    # A forecast column, or a workbook's empty column for a future quarter.
    data = _data([_flow(1, 10, "Q4'25F", 30, "Q4 2025", 3)])
    assert normalized.run(data).is_empty()


def test_a_forecast_column_is_guidance_and_stands_for_the_same_prose():
    forecast = {
        **_flow(1, 10, "Q4'25 Forecast", 30, "Q4 2025", 3),
        "column_kind": "forecast",
    }
    # The same document's prose gives the figure too; a later one revises it.
    same = {**_guidance(1, "2025-10-21", None, None), "value": Decimal(30)}
    same["source_url"] = "https://sec.gov/q3.htm"
    later = _guidance(2, "2025-12-01", Decimal(28), Decimal(32))
    data = _data(
        [forecast, _flow(2, 11, "Q4", 31, "Q4 2025", 3)], extracted=[same, later]
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    data.put("quarterly_kpis", periods.run_quarterly(data))
    # The forecast is no result.
    assert data.table("kpi_facts_normalized")["value"].to_list() == [31]
    out = guidance.run(data).sort("issued_date")
    assert out["source"].to_list() == ["table", "extracted"]
    assert out["point"].to_list()[0] == 30
    assert out["source_quote"].to_list()[0] == "Free cash flow | Q4'25 Forecast | 30"
    assert out["is_latest"].to_list() == [False, True]


def _document(id, type, published, url, source="edgar"):
    return {
        "id": id,
        "document_type": type,
        "published_date": published,
        "url": url,
        "source": source,
        "content_type": "html",
        "sha256": str(id),
        "size": 1,
        "is_image_only": False,
    }


def _issues(*issues):
    """The stage's rows for guidance issues, each (date, low, high, URL,
    document type, source) in a document of its own."""
    documents, facts = [], []
    for i, (issued, low, high, url, type, source) in enumerate(issues, start=1):
        documents.append(_document(100 + i, type, issued, url.split("#")[0], source))
        facts.append(
            {**_guidance(i, issued, Decimal(low), Decimal(high)), "source_url": url}
        )
    data = company(
        filings=CALENDAR_FILINGS,
        source_documents=documents,
        document_cells=[],
        kpi_definitions=DEFINITIONS,
        kpi_mappings=MAPPINGS,
        kpi_prose_facts=facts,
    )
    return guidance.run(data).sort("issued_date", "source_url")


def test_an_outlook_repeated_in_one_report_cycle_is_one_issue():
    out = _issues(
        # The Q2 release and its call state the outlook the same day, the
        # IR copy of the release too: one issue, the EDGAR release's.
        ("2025-07-20", 20, 24, "https://ir.example.com/call.pdf", "transcript", "ir"),
        ("2025-07-20", 20, 24, "https://ir.example.com/q2.pdf", "release", "ir"),
        ("2025-07-20", 20, 24, "https://sec.gov/q2.htm", "release", "edgar"),
        # The Q2 10-Q's MD&A repeats it weeks later, before Q3 ends.
        ("2025-08-06", 20, 24, "https://sec.gov/q2-10q.htm#mdna", "mdna", "edgar"),
        # The Q3 release reaffirms it: a new issue, in a new cycle.
        ("2025-10-21", 20, 24, "https://sec.gov/q3.htm", "release", "edgar"),
    )
    assert out["issued_date"].to_list() == [date(2025, 7, 20), date(2025, 10, 21)]
    assert out["source_url"].to_list() == [
        "https://sec.gov/q2.htm",
        "https://sec.gov/q3.htm",
    ]
    assert out["is_latest"].to_list() == [False, True]


def test_an_outlook_changed_and_changed_back_in_one_cycle_stays_three_issues():
    out = _issues(
        ("2025-07-20", 20, 24, "https://sec.gov/q2.htm", "release", "edgar"),
        # Raised at an investor day, then cut back to the release's range.
        ("2025-08-01", 22, 26, "https://sec.gov/day.htm", "deck", "edgar"),
        ("2025-08-20", 20, 24, "https://sec.gov/8k.htm", "release", "edgar"),
        # The same day as the first, another range: two issues stay two.
        ("2025-07-20", 18, 22, "https://sec.gov/q2-call.htm", "transcript", "edgar"),
    )
    assert out.height == 4
    assert out.filter(pl.col("is_latest"))["low"].to_list() == [20]


def test_a_table_that_repeats_an_outlook_still_prints_it_for_kpi_propose():
    forecast = {
        **_flow(1, 10, "Q4'25 Forecast", 30, "Q4 2025", 3),
        "column_kind": "forecast",
    }
    # A day earlier in the cycle, another document gave the same outlook.
    earlier = {**_guidance(1, "2025-10-20", None, None), "value": Decimal(30)}
    data = _data([forecast], extracted=[earlier])
    data.put("kpi_facts_normalized", normalized.run(data))
    # The table's issue is the earlier one's repeat in kpi_guidance ...
    assert guidance.run(data)["source_url"].to_list() == [
        "https://ir.example.com/1.pdf"
    ]
    # ... and still the guidance its own document prints.
    assert guidance.table_forecasts(data) == {
        "https://sec.gov/q3.htm": frozenset({("free_cash_flow", 2025, 4)})
    }


def test_a_later_document_that_settles_one_of_two_ranges_is_an_issue():
    out = _issues(
        # Two copies of one pre-announcement give two ranges.
        ("2025-10-06", 351, 357, "https://ir.example.com/pre.pdf", "release", "ir"),
        ("2025-10-06", 353, 359, "https://sec.gov/pre.htm", "release", "edgar"),
        # The release gives one of them: it is the latest issue.
        ("2025-10-21", 351, 357, "https://sec.gov/q3.htm", "release", "edgar"),
        # Its call repeats both again a day later: one issue each.
        ("2025-10-22", 351, 357, "https://sec.gov/call.htm", "transcript", "edgar"),
    )
    assert out.height == 3
    latest = out.filter(pl.col("is_latest"))
    assert latest["source_url"].to_list() == ["https://sec.gov/q3.htm"]


def test_the_finer_print_of_one_document_wins():
    data = _data(
        [
            _cell(
                1, 10, "Free cash flow", "Q3'25", 66, fiscal="Q3 2025", scale=1_000_000
            ),
            _cell(
                2, 10, "Free cash flow", "Q3'25", 65_600, fiscal="Q3 2025", scale=1_000
            ),
        ]
    )
    out = normalized.run(data).sort("is_duplicate")
    assert out["value"].to_list() == [Decimal(65_600_000), Decimal(66_000_000)]


def test_a_bounded_ignore_row_blocks_a_mapping_only_inside_its_bounds():
    data = _data(
        [
            _flow(1, 10, "Q2", 5, "Q2 2025", 3),
            _flow(2, 10, "Q3", 7, "Q3 2025", 3),
        ]
    )
    blocked = [
        *MAPPINGS,
        {
            "id": 9,
            "company_id": 1,
            "kpi": "ignore",
            "row_pattern": "free cash flow",
            "weight": 1,
            "from_period": "2025-07-01",
            "to_period": "2025-09-30",
        },
    ]
    data.put("kpi_mappings", frame("kpi_mappings", blocked))
    out = normalized.run(data)
    assert out["fiscal_quarter"].to_list() == [2]


ANCHOR_DEFS = [
    *DEFINITIONS,
    {
        "company_id": 0,
        "kpi": "revenue",
        "label": "Revenue",
        "category": "anchor",
        "unit": "usd",
        "aggregation": "flow",
        "check_prints": True,
        "statement": "Income Statement",
        "statement_label": "Revenue",
    },
]
ANCHOR_MAPPINGS = [
    *MAPPINGS,
    {
        "id": 20,
        "company_id": 0,
        "kpi": "revenue",
        "row_pattern": "revenues?",
        "weight": 1,
    },
]
XBRL_REVENUE = [
    {
        "id": 1,
        "normalized_label": "Revenue",
        "concept": "us-gaap:Revenues",
        "fiscal_year": 2025,
        "fiscal_quarter": 3,
        "filing_id": 4,
        "value": 9_000_000_000,
    }
]
#: The calendar's filings with what a statement row names.
LINKED_FILINGS = [
    {**f, "public_url": f"https://sec.gov/{f['id']}.htm", "filing_date": "2025-11-01"}
    for f in CALENDAR_FILINGS
]


def _anchored(cells, xbrl=XBRL_REVENUE):
    """Every row, the statement's revenue included."""
    data = _data(cells)
    data.put("filings", frame("filings", LINKED_FILINGS))
    data.put("kpi_definitions", frame("kpi_definitions", ANCHOR_DEFS))
    data.put("kpi_mappings", frame("kpi_mappings", ANCHOR_MAPPINGS))
    data.put("quarterly_financials", frame("quarterly_financials", xbrl))
    return normalized.run(data)


def _printed(out):
    return out.filter(pl.col("source") != "statement")


def test_a_reprint_fills_only_a_slot_no_document_prints():
    """A period before the first XBRL filing, known only from a later
    filing's comparative (restated, nothing as filed), is no first print."""
    reprint = {
        **XBRL_REVENUE[0],
        "original_value": None,
        "restated_value": XBRL_REVENUE[0]["value"],
    }
    cell = _cell(1, 10, "Revenues", "Q3'25", 9_000, fiscal="Q3 2025")
    printed = _anchored([cell], xbrl=[reprint]).filter(~pl.col("is_duplicate"))
    assert printed.select("source", "value").rows() == [
        ("table", Decimal(9_000_000_000))
    ]

    alone = _anchored([], xbrl=[reprint]).filter(~pl.col("is_duplicate"))
    assert alone["source"].to_list() == ["statement"]
    assert "as reprinted in the 10-Q filed" in alone["source_quote"][0]


def _reprinted(row: dict, quarter: int, value: int) -> dict:
    """``row`` as a statement reprint of another quarter, as quoted by
    ``statements`` for a period before the first filing."""
    return {
        **row,
        "id": row["id"] + quarter,
        "fiscal_quarter": quarter,
        "period_months": 3,
        "value": Decimal(value),
        "source": "statement",
        "source_quote": (
            f"us-gaap:Revenues | Q{quarter} 2025, as reprinted in the 10-Q "
            f"filed 2026-08-01 | {value}"
        ),
    }


def test_a_reprint_neither_beats_nor_feeds_a_derived_quarter():
    # Walmart's fiscal 2009 third quarter: its release printed 98,642
    # million, which the next year's 10-Q reprinted restated as 98,345.
    data = _data(
        [
            _flow(1, 10, "Q1", 10, "Q1 2025", 3),
            _flow(2, 10, "6M", 25, "Q2 2025", 6),
        ]
    )
    rows = normalized.run(data)
    q1 = rows.filter(pl.col("period_months") == 3).row(0, named=True)
    reprints = pl.DataFrame(
        [_reprinted(q1, 2, 14), _reprinted(q1, 3, 20)], schema=rows.schema
    )
    data.put("kpi_facts_normalized", pl.concat([rows, reprints]))
    quarterly = periods.run_quarterly(data)
    assert quarterly.select("fiscal_quarter", "value", "source").rows() == [
        (1, Decimal(10), "table"),
        (2, Decimal(15), "table"),
        (3, Decimal(20), "statement"),
    ]


def test_a_year_as_filed_is_not_summed_onto_a_reprinted_fourth_quarter():
    # Releases print Q1, six and nine months; the year and its fourth
    # quarter exist only as reprints. Q1-Q3 as filed plus a Q4 derived from
    # the restated year is on no basis; the reprinted year stands.
    data = _data(
        [
            _flow(1, 10, "Q1", 10, "Q1 2025", 3),
            _flow(2, 10, "6M", 25, "Q2 2025", 6),
            _flow(3, 10, "9M", 45, "Q3 2025", 9),
        ]
    )
    rows = normalized.run(data)
    q1 = rows.filter(pl.col("period_months") == 3).row(0, named=True)
    year = {
        **_reprinted(q1, 4, 100),
        "id": q1["id"] + 40,
        "period_months": 12,
        "source_quote": (
            "us-gaap:Revenues | FY 2025, as reprinted in the 10-K filed "
            "2026-02-01 | 100"
        ),
    }
    q4 = {
        **_reprinted(q1, 4, 52),
        "source_type": "calculated",
        "source_quote": (
            "us-gaap:Revenues | FY 2025 less nine months (Q4), as reprinted "
            "in the 10-K filed 2026-02-01 | 52"
        ),
    }
    data.put(
        "kpi_facts_normalized",
        pl.concat([rows, pl.DataFrame([q4, year], schema=rows.schema)]),
    )
    data.put("quarterly_kpis", periods.run_quarterly(data))
    yearly = periods.run_yearly(data)
    assert yearly.select("value", "source").rows() == [(Decimal(100), "statement")]


def test_a_year_as_filed_does_not_sum_a_quarter_derived_from_a_reprint():
    # Visa's fiscal 2017: prose prints Q1, Q2 and Q4 rounded, and the
    # third quarter is the nine months its fiscal 2018 10-Q reprinted less
    # the half year. The quarters as filed hold no year; the reprinted year
    # stands, not 6,870 summed from them.
    data = _data(
        [
            _flow(1, 10, "Q1", 18, "Q1 2025", 3),
            _flow(2, 10, "6M", 35, "Q2 2025", 6),
            _flow(4, 11, "Q4", 17, "Q4 2025", 3),
        ]
    )
    rows = normalized.run(data)
    q1 = rows.filter(pl.col("period_months") == 3).row(0, named=True)
    nine = {
        **_reprinted(q1, 3, 52),
        "id": q1["id"] + 30,
        "period_months": 9,
        "source": "company_facts",
        "source_quote": (
            "us-gaap:PaymentsForRepurchaseOfCommonStock | 9 months | 52, as "
            "reprinted in the 10-Q filed 2026-08-01"
        ),
    }
    year = {
        **_reprinted(q1, 4, 69),
        "id": q1["id"] + 40,
        "period_months": 12,
        "source": "company_facts",
        "source_quote": (
            "us-gaap:PaymentsForRepurchaseOfCommonStock | 12 months | 69, as "
            "reprinted in the 10-K filed 2026-11-01"
        ),
    }
    data.put(
        "kpi_facts_normalized",
        pl.concat([rows, pl.DataFrame([nine, year], schema=rows.schema)]),
    )
    quarterly = periods.run_quarterly(data)
    q3 = quarterly.filter(pl.col("fiscal_quarter") == 3).row(0, named=True)
    assert q3["value"] == Decimal(17)
    assert "as reprinted in the 10-Q filed 2026-08-01" in q3["source_quote"]
    data.put("quarterly_kpis", quarterly)
    yearly = periods.run_yearly(data)
    assert yearly.select("value", "source").rows() == [(Decimal(69), "company_facts")]


def test_an_unstated_scale_is_read_from_the_anchor_that_matches_xbrl():
    out = _anchored(
        [
            # No scale printed anywhere: revenue 9,000 can only be millions.
            _cell(1, 10, "Revenues", "Q3'25", 9_000, fiscal="Q3 2025"),
            _cell(2, 10, "Free cash flow", "Q3'25", 1_200, fiscal="Q3 2025"),
            # No mapping matches this row, so it stays out.
            _cell(3, 10, "Adjusted free cash flow", "Q3'25", 5, fiscal="Q3 2025"),
        ]
    )
    values = dict(_printed(out).select("kpi", "value").iter_rows())
    assert values == {
        "revenue": Decimal(9_000_000_000),
        "free_cash_flow": Decimal(1_200_000_000),
    }


def test_a_stated_scale_that_matches_xbrl_scales_the_document_s_unstated_cells():
    # Moody's releases: the income statement says millions, the free cash
    # flow table says nothing.
    out = _anchored(
        [
            _cell(1, 10, "Revenues", "Q3'25", 9_000, fiscal="Q3 2025", scale=1_000_000),
            {
                **_cell(2, 10, "Free cash flow", "Q3'25", 1_200, fiscal="Q3 2025"),
                "table_index": 1,
            },
        ]
    )
    values = dict(_printed(out).select("kpi", "value").iter_rows())
    assert values["free_cash_flow"] == Decimal(1_200_000_000)


def test_a_cell_its_table_exempts_from_the_stated_scale_stays_as_printed():
    # Netflix's letters: "in thousands, except ARM" in one table, so the
    # thousands are no evidence for the table's own exception.
    out = _anchored(
        [
            _cell(1, 10, "Revenues", "Q3'25", 9_000_000, fiscal="Q3 2025", scale=1_000),
            _cell(2, 10, "Free cash flow", "Q3'25", 12, fiscal="Q3 2025"),
        ]
    )
    values = dict(_printed(out).select("kpi", "value").iter_rows())
    assert values["free_cash_flow"] == Decimal(12)


def test_an_unscaled_anchor_outweighs_a_stated_scale_beside_it():
    # A table in thousands that states it, beside unscaled tables in
    # millions: the unscaled print says what the unscaled tables are.
    out = _anchored(
        [
            _cell(1, 10, "Revenues", "Q3'25", 9_000_000, fiscal="Q3 2025", scale=1_000),
            {
                **_cell(2, 10, "Revenues", "Q3'25", 9_000, fiscal="Q3 2025"),
                "table_index": 1,
            },
            {
                **_cell(3, 10, "Free cash flow", "Q3'25", 1_200, fiscal="Q3 2025"),
                "table_index": 1,
            },
        ]
    )
    values = dict(_printed(out).select("kpi", "value").iter_rows())
    assert values["free_cash_flow"] == Decimal(1_200_000_000)


def test_a_document_no_statement_reaches_takes_the_scale_another_prints_at():
    # ASML's releases print "Net sales | Q3 2011 | 1,459" with no scale and
    # no quarterly statement to check it by; another document prints the
    # quarter in millions, so the release's unscaled cells are millions.
    release = [
        _cell(1, 10, "Revenues", "Q3'25", 9_001, fiscal="Q3 2025"),
        _cell(2, 10, "Free cash flow", "Q3'25", 1_200, fiscal="Q3 2025"),
    ]
    summary = {
        **_cell(3, 11, "Revenues", "Q3'25", 9_000, fiscal="Q3 2025", scale=1_000_000),
        "table_index": 1,
    }
    out = _printed(_anchored(release + [summary], xbrl=[]))
    by_document = {
        (r["document_id"], r["kpi"]): r["value"] for r in out.iter_rows(named=True)
    }
    assert by_document[(10, "revenue")] == Decimal(9_001_000_000)
    assert by_document[(10, "free_cash_flow")] == Decimal(1_200_000_000)

    # With no other print the document stays at its printed scale.
    alone = _printed(_anchored(release, xbrl=[]))
    assert set(alone["value"].to_list()) == {Decimal(9_001), Decimal(1_200)}


def test_a_segment_s_cell_does_not_set_a_document_s_scale():
    # A segment's revenue of 9,000 beside the company's 9 billion: it is no
    # evidence of millions, so the document stays at its printed scale.
    segment = _cell(1, 10, "Revenues", "Q3'25", 9_000, fiscal="Q3 2025")
    fcf = _cell(2, 10, "Free cash flow", "Q3'25", 1_200, fiscal="Q3 2025")
    mappings = [
        {**m, "axis": "Business Segment", "member": "Cloud"} if m["id"] == 20 else m
        for m in ANCHOR_MAPPINGS
    ]
    data = _data([segment, fcf])
    data.put("filings", frame("filings", LINKED_FILINGS))
    data.put("kpi_definitions", frame("kpi_definitions", ANCHOR_DEFS))
    data.put("kpi_mappings", frame("kpi_mappings", mappings))
    data.put("quarterly_financials", frame("quarterly_financials", XBRL_REVENUE))
    out = _printed(normalized.run(data))
    values = {(r["kpi"], r["member"]): r["value"] for r in out.iter_rows(named=True)}
    assert values == {
        ("revenue", "Cloud"): Decimal(9_000),
        ("free_cash_flow", ""): Decimal(1_200),
    }
    # And it is no other line's print: the segment keeps its own slot.
    assert out.filter(pl.col("kpi") == "revenue")["is_duplicate"].to_list() == [False]


def test_the_income_statement_wins_over_a_summary_table_in_one_document():
    # Avago's fiscal 2009 release: a "Financial Results" summary (non-GAAP,
    # without saying so) before the statement of operations, and no XBRL yet.
    summary = _cell(1, 10, "Revenue", "Q3'25", 9_100, fiscal="Q3 2025", scale=1_000_000)
    summary["table_title"] = "Fiscal Year 2025 Financial Results"
    statement = _cell(
        2, 10, "Revenue", "Q3'25", 8_900, fiscal="Q3 2025", scale=1_000_000
    )
    statement.update(
        table_index=4, table_title="CONDENSED CONSOLIDATED STATEMENTS OF OPERATIONS"
    )
    data = _data([summary, statement])
    data.put("kpi_definitions", frame("kpi_definitions", ANCHOR_DEFS))
    data.put("kpi_mappings", frame("kpi_mappings", ANCHOR_MAPPINGS))
    out = normalized.run(data).filter(~pl.col("is_duplicate"))
    assert out["value"].to_list() == [Decimal(8_900_000_000)]


def test_the_statement_figure_takes_the_slot_from_every_print():
    # A segment's revenue under the company's label, and a print 2% off.
    out = _anchored(
        [
            _cell(1, 10, "Revenue", "Q3'25", 5_500, fiscal="Q3 2025", scale=1_000_000),
            _cell(2, 11, "Revenues", "Q3'25", 8_800, fiscal="Q3 2025", scale=1_000_000),
        ]
    ).filter(~pl.col("is_duplicate"))
    assert out.select("value", "source").rows() == [
        (Decimal(9_000_000_000), "statement")
    ]


def test_net_income_is_the_parents_share():
    from filings.core.inputs import CompanyData
    from filings.kpis.stages.statements import statement_rows
    from filings.refresh.published import VIEWS

    defs = frame(
        "kpi_definitions",
        [
            {
                "kpi": "net_income",
                "label": "Net Income",
                "category": "anchor",
                "aggregation": "flow",
                "statement": "Income Statement",
                "statement_label": "Net Income",
            }
        ],
    )
    data = CompanyData(1, views=VIEWS)
    data.put(
        "filings",
        frame(
            "filings",
            [
                {
                    "id": 1,
                    "form_type": "10-Q",
                    "public_url": "https://sec.gov/1.htm",
                    "filing_date": "2025-11-01",
                }
            ],
        ),
    )
    data.put(
        "quarterly_financials",
        frame(
            "quarterly_financials",
            [
                # Q2: the statement's "Net Income" includes noncontrolling
                # interests, which it deducts on a line of their own.
                {
                    "id": 1,
                    "concept": "us-gaap:ProfitLoss",
                    "normalized_label": "Net Income",
                    "fiscal_year": 2025,
                    "filing_id": 1,
                    "fiscal_quarter": 2,
                    "value": 1_160,
                },
                {
                    "id": 2,
                    "concept": "us-gaap:IncomeLossFromContinuingOperationsAttributableToNoncontrollingEntity",
                    "normalized_label": "Less: net income attributable to noncontrolling interests",
                    "fiscal_year": 2025,
                    "filing_id": 1,
                    "fiscal_quarter": 2,
                    "value": 88,
                },
                # Q3: the parent's share is tagged.
                {
                    "id": 3,
                    "concept": "us-gaap:ProfitLoss",
                    "normalized_label": "Net Income",
                    "fiscal_year": 2025,
                    "filing_id": 1,
                    "fiscal_quarter": 3,
                    "value": 1_300,
                },
                {
                    "id": 4,
                    "concept": "us-gaap:NetIncomeLoss",
                    "normalized_label": "Net income attributable to the company",
                    "fiscal_year": 2025,
                    "filing_id": 1,
                    "fiscal_quarter": 3,
                    "value": 1_250,
                },
                # Q4: no split at all, so the line is read by its label.
                {
                    "id": 5,
                    "concept": "us-gaap:ProfitLoss",
                    "normalized_label": "Net Income",
                    "fiscal_year": 2025,
                    "filing_id": 1,
                    "fiscal_quarter": 4,
                    "value": 1_400,
                },
            ],
        ),
    )
    out = statement_rows(data, defs).sort("fiscal_quarter")
    assert [float(v) for v in out["value"]] == [1_072, 1_250, 1_400]
    assert out["period_months"].to_list() == [3, 3, 3]
    assert [q.split(" | ")[0] for q in out["source_quote"]] == [
        "us-gaap:ProfitLoss less noncontrolling interests",
        "us-gaap:NetIncomeLoss",
        "us-gaap:ProfitLoss",
    ]


def test_a_reporting_segments_statement_lines_are_its_kpis():
    # Walmart: each segment's operating income and revenue are the KPIs' on
    # the statements' member; corporate is bookkeeping; a segment's margin
    # is over its own revenue.
    from filings.core.inputs import CompanyData
    from filings.kpis.stages.statements import statement_rows
    from filings.refresh.published import VIEWS

    def bound(kpi, label, unit="usd"):
        return {
            "kpi": kpi,
            "label": kpi,
            "category": "anchor",
            "aggregation": "flow" if unit == "usd" else "rate",
            "unit": unit,
            "statement": "Income Statement",
            "statement_label": label,
        }

    defs = frame(
        "kpi_definitions",
        [
            bound("revenue", "Revenue"),
            bound("operating_income", "Operating Income"),
            bound("operating_margin", "Operating Income", "percent"),
        ],
    )
    data = CompanyData(1, views=VIEWS)
    data.put(
        "filings",
        frame(
            "filings",
            [
                {
                    "id": 1,
                    "form_type": "10-Q",
                    "public_url": "https://sec.gov/1.htm",
                    "filing_date": "2025-06-01",
                }
            ],
        ),
    )

    def row(id, label, concept, value, member=""):
        return {
            "id": id,
            "concept": concept,
            "normalized_label": label,
            "axis": "Product" if member else "",
            "member": member,
            "fiscal_year": 2026,
            "fiscal_quarter": 1,
            "filing_id": 1,
            "value": value,
            "original_value": value,
            "original_filing_id": 1,
        }

    data.put(
        "quarterly_financials",
        frame(
            "quarterly_financials",
            [
                row(1, "Revenue", "us-gaap:Revenues", 165_000),
                row(2, "Operating Income", "us-gaap:OperatingIncomeLoss", 7_000),
                row(3, "Revenue", "us-gaap:Revenues", 112_000, "Walmart U.S."),
                row(
                    4,
                    "Operating Income",
                    "us-gaap:OperatingIncomeLoss",
                    5_600,
                    "Walmart U.S.",
                ),
                row(
                    5,
                    "Operating Income",
                    "us-gaap:OperatingIncomeLoss",
                    -600,
                    "Corporate and support",
                ),
            ],
        ),
    )
    out = statement_rows(data, defs).sort("kpi", "member")
    assert out.select("kpi", "axis", "member", "value").rows() == [
        ("operating_income", "", "", Decimal(7_000)),
        ("operating_income", "Product", "Walmart U.S.", Decimal(5_600)),
        ("operating_margin", "", "", Decimal("4.24")),
        ("operating_margin", "Product", "Walmart U.S.", Decimal("5.00")),
        ("revenue", "", "", Decimal(165_000)),
        ("revenue", "Product", "Walmart U.S.", Decimal(112_000)),
    ]
    quote = out.filter(
        (pl.col("kpi") == "operating_income") & (pl.col("member") != "")
    )["source_quote"][0]
    assert quote.startswith("us-gaap:OperatingIncomeLoss [Product: Walmart U.S.] |")


def test_operating_cash_flow_is_the_continuing_operations_where_tagged_apart():
    # AMD's 2025: the statement prints continuing and discontinued operations
    # and their total; the release headlines continuing operations alone.
    from filings.core.inputs import CompanyData
    from filings.kpis.stages.statements import statement_rows
    from filings.refresh.published import VIEWS

    defs = frame(
        "kpi_definitions",
        [
            {
                "kpi": "operating_cash_flow",
                "label": "Operating Cash Flow",
                "category": "operating",
                "aggregation": "flow",
                "statement": "Cash Flow Statement",
                "statement_label": "Operating Cash Flow",
            }
        ],
    )
    data = CompanyData(1, views=VIEWS)
    data.put(
        "filings",
        frame(
            "filings",
            [
                {
                    "id": 1,
                    "form_type": "10-Q",
                    "public_url": "https://sec.gov/1.htm",
                    "filing_date": "2025-11-01",
                }
            ],
        ),
    )
    cfs = {"statement": "Cash Flow Statement", "fiscal_year": 2025, "filing_id": 1}
    data.put(
        "quarterly_financials",
        frame(
            "quarterly_financials",
            [
                {
                    **cfs,
                    "id": 1,
                    "concept": "us-gaap:NetCashProvidedByUsedInOperatingActivities",
                    "normalized_label": "Operating Cash Flow",
                    "fiscal_quarter": 2,
                    "value": 1_900,
                },
                {
                    **cfs,
                    "id": 2,
                    "concept": "us-gaap:NetCashProvidedByUsedInOperatingActivitiesContinuingOperations",
                    "normalized_label": "Net cash provided by operating activities of continuing operations",
                    "fiscal_quarter": 2,
                    "value": 1_500,
                },
                # Q1: one total, read by its label.
                {
                    **cfs,
                    "id": 3,
                    "concept": "us-gaap:NetCashProvidedByUsedInOperatingActivities",
                    "normalized_label": "Operating Cash Flow",
                    "fiscal_quarter": 1,
                    "value": 900,
                },
            ],
        ),
    )
    out = statement_rows(data, defs).sort("fiscal_quarter")
    assert [float(v) for v in out["value"]] == [900, 1_500]


def test_a_statement_quote_says_how_the_quarter_was_read():
    from filings.core.inputs import CompanyData
    from filings.kpis.stages.statements import statement_rows
    from filings.refresh.published import VIEWS

    bound = {"category": "anchor", "aggregation": "flow"}
    defs = frame(
        "kpi_definitions",
        [
            {
                **bound,
                "kpi": "revenue",
                "label": "Revenue",
                "statement": "Income Statement",
                "statement_label": "Revenue",
            },
            {
                **bound,
                "kpi": "gross_margin",
                "label": "Gross Margin",
                "unit": "percent",
                "statement": "Income Statement",
                "statement_label": "Gross Profit",
            },
        ],
    )
    data = CompanyData(1, views=VIEWS)
    data.put(
        "filings",
        frame(
            "filings",
            [
                {"id": 1, "form_type": "10-Q", "public_url": "https://sec.gov/1.htm"},
                {"id": 2, "form_type": "10-K", "public_url": "https://sec.gov/2.htm"},
            ],
        ),
    )

    def line(id, label, quarter, value, filing, source_type=None, **filed):
        return {
            "id": id,
            "concept": f"us-gaap:{label.replace(' ', '')}",
            "normalized_label": label,
            "fiscal_year": 2012,
            "fiscal_quarter": quarter,
            "filing_id": filing,
            "value": value,
            "source_type": source_type,
            **filed,
        }

    data.put(
        "quarterly_financials",
        frame(
            "quarterly_financials",
            [
                line(1, "Revenue", 1, 1_000, 1),
                # Next year's 10-Q restated the second quarter.
                line(2, "Revenue", 2, 900, 1, "calculated"),
                # And the third, which the table also holds as filed: a KPI
                # is the figure first printed.
                line(
                    6,
                    "Revenue",
                    3,
                    950,
                    3,
                    "calculated",
                    original_value=1_000,
                    original_filing_id=1,
                    restated_value=950,
                    restated_filing_id=3,
                ),
                line(3, "Revenue", 4, 1_200, 2, "calculated"),
                line(4, "Gross Profit", 1, 400, 1),
            ],
        ),
    )
    data.put(
        "yearly_financials",
        frame("yearly_financials", [line(5, "Revenue", None, 4_100, 2)]),
    )
    out = statement_rows(data, defs).sort("kpi", "fiscal_quarter", "period_months")
    assert out["source_quote"].to_list() == [
        "us-gaap:GrossProfit | 10-Q Q1 2012 | 400 / "
        "us-gaap:Revenue | 10-Q Q1 2012 | 1,000 = 40.00%",
        "us-gaap:Revenue | 10-Q Q1 2012 | 1,000",
        "us-gaap:Revenue | 10-Q Q2 2012, as restated | 900",
        "us-gaap:Revenue | 10-Q Q3 2012 | 1,000",
        "us-gaap:Revenue | 10-K FY 2012 less nine months (Q4) | 1,200",
        "us-gaap:Revenue | 10-K FY 2012 | 4,100",
    ]
    assert out["source_type"].to_list() == [
        "calculated",
        "reported",
        "calculated",
        "reported",
        "calculated",
        "reported",
    ]


def _filed_and_shown(revenue_year: int) -> dict[tuple, float]:
    """Operating income by quarter for a year the tables restated.

    Its quarters were filed at 100 and restated to 80; the 10-K is 400, so
    Q4 is 100 as filed and 160 as shown. Revenue was filed at 500 a quarter
    against a 10-K of ``revenue_year``.
    """
    from filings.core.inputs import CompanyData
    from filings.kpis.stages.statements import statement_rows
    from filings.refresh.published import VIEWS

    bound = {
        "category": "anchor",
        "aggregation": "flow",
        "statement": "Income Statement",
    }
    defs = frame(
        "kpi_definitions",
        [
            {
                **bound,
                "kpi": "revenue",
                "label": "Revenue",
                "statement_label": "Revenue",
            },
            {
                **bound,
                "kpi": "operating_income",
                "label": "Operating Income",
                "statement_label": "Operating Income",
            },
        ],
    )
    data = CompanyData(1, views=VIEWS)
    data.put(
        "filings",
        frame(
            "filings",
            [
                {"id": 1, "form_type": "10-Q", "public_url": "https://sec.gov/1.htm"},
                {"id": 2, "form_type": "10-K", "public_url": "https://sec.gov/2.htm"},
            ],
        ),
    )

    def line(id, label, quarter, shown, filed):
        return {
            "id": id,
            "concept": f"us-gaap:{label.replace(' ', '')}",
            "normalized_label": label,
            "fiscal_year": 2012,
            "fiscal_quarter": quarter,
            "filing_id": 2 if quarter == 4 else 1,
            "value": shown,
            "original_value": filed,
            "original_filing_id": 2 if quarter == 4 else 1,
            "restated_value": shown if shown != filed else None,
            "source_type": "calculated",
        }

    restated = (revenue_year - 3 * 450, revenue_year - 3 * 500)
    data.put(
        "quarterly_financials",
        frame(
            "quarterly_financials",
            [
                *(line(q, "Revenue", q, 450, 500) for q in (1, 2, 3)),
                line(4, "Revenue", 4, *restated),
                *(line(10 + q, "Operating Income", q, 80, 100) for q in (1, 2, 3)),
                line(14, "Operating Income", 4, 160, 100),
            ],
        ),
    )
    out = statement_rows(data, defs).filter(pl.col("kpi") == "operating_income")
    return {r["fiscal_quarter"]: float(r["value"]) for r in out.iter_rows(named=True)}


def test_a_restated_year_is_read_as_filed():
    """Tesla's 2024: the quarters its 10-Qs filed, and the 10-K less those."""
    assert _filed_and_shown(revenue_year=2_000) == {1: 100, 2: 100, 3: 100, 4: 100}


def test_a_year_whose_10k_left_out_a_business_is_read_as_restated():
    """S&P Global's 2012: revenue of 500 a quarter against a 10-K of 1,400.

    The 10-K is on another basis than its 10-Qs, so the 10-K less the
    quarters as filed is no figure for any line, and the year is read as
    the tables show it.
    """
    assert _filed_and_shown(revenue_year=1_400) == {1: 80, 2: 80, 3: 80, 4: 160}


def test_a_percent_cell_never_feeds_a_currency_kpi():
    cell = _cell(1, 10, "Revenues", "Q3'25", 100, fiscal="Q3 2025")
    cell["unit"] = "percent"
    assert _printed(_anchored([cell])).is_empty()


HOURS = [
    *DEFINITIONS,
    {
        "company_id": 1,
        "kpi": "hours_viewed",
        "label": "Hours Viewed",
        "category": "engagement",
        "unit": "hours",
        "aggregation": "flow",
    },
]


def _half(id, year, quarter, value):
    return {
        "id": id,
        "company_id": 1,
        "kpi": "hours_viewed",
        "axis": "",
        "member": "",
        "kind": "actual",
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "period_months": 6,
        "value": Decimal(value),
        "issued_date": "2026-01-20",
        "source_url": f"https://ir.example.com/h{id}.pdf",
        "quote": "members watched 96 billion hours",
        "status": "accepted",
        "method": "manual",
    }


def test_six_month_figures_are_halves_and_sum_to_the_year():
    data = _data([], extracted=[_half(1, 2025, 2, 95), _half(2, 2025, 4, 96)])
    data.put("kpi_definitions", frame("kpi_definitions", HOURS))
    data.put("kpi_facts_normalized", normalized.run(data))
    assert periods.run_quarterly(data).is_empty()
    halves = periods.run_half_yearly(data)
    assert halves.select("fiscal_half", "value", "period_end").rows() == [
        (1, Decimal(95), date(2025, 6, 30)),
        (2, Decimal(96), date(2025, 12, 31)),
    ]
    assert halves["source_url"].to_list()[1] == "https://ir.example.com/h2.pdf"
    data.put("quarterly_kpis", periods.run_quarterly(data))
    year = periods.run_yearly(data).row(0, named=True)
    assert (year["value"], year["source_type"]) == (191, "calculated")
    assert "H2 2025 = 96" in year["source_quote"]


def test_a_quarterly_series_with_a_six_month_column_has_no_halves():
    data = _data(
        [
            _flow(1, 10, "Q1", 10, "Q1 2025", 3),
            _flow(2, 10, "6M", 25, "Q2 2025", 6),
        ]
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    assert periods.run_half_yearly(data).is_empty()


def test_a_series_quarterly_years_ago_keeps_its_later_halves():
    # Netflix's hours viewed: quarterly in the 2015 letters, half-yearly from
    # the 2023 engagement report.
    quarter = {**_half(1, 2015, 3, 10), "period_months": 3}
    data = _data([], extracted=[quarter, _half(2, 2023, 4, 90), _half(3, 2024, 2, 94)])
    data.put("kpi_definitions", frame("kpi_definitions", HOURS))
    data.put("kpi_facts_normalized", normalized.run(data))
    assert periods.run_quarterly(data)["fiscal_year"].to_list() == [2015]
    halves = periods.run_half_yearly(data)
    assert halves.select("fiscal_year", "fiscal_half").rows() == [(2023, 2), (2024, 1)]


def test_a_year_with_calculated_quarters_has_no_halves():
    # NVIDIA's share repurchases in fiscal 2009: a printed first half, nine
    # months and the year, from which the quarterly stage derives Q3 and Q4.
    # A half beside them would be drawn on Q4's slot.
    first = _half(1, 2009, 2, 124)
    nine = {**_half(2, 2009, 3, 424), "period_months": 9}
    year = {**_half(3, 2009, 4, 424), "period_months": 12}
    data = _data([], extracted=[first, nine, year])
    data.put("kpi_definitions", frame("kpi_definitions", HOURS))
    data.put("kpi_facts_normalized", normalized.run(data))
    data.put("quarterly_kpis", periods.run_quarterly(data))
    assert sorted(periods.run_quarterly(data)["fiscal_quarter"].to_list()) == [3, 4]
    assert periods.run_half_yearly(data).is_empty()


def test_a_missing_first_half_is_the_year_less_the_second():
    full = {**_half(3, 2023, 4, 183), "period_months": 12}
    data = _data([], extracted=[_half(2, 2023, 4, 90), full])
    data.put("kpi_definitions", frame("kpi_definitions", HOURS))
    data.put("kpi_facts_normalized", normalized.run(data))
    halves = periods.run_half_yearly(data).sort("fiscal_half")
    assert halves.select("fiscal_half", "value", "source_type").rows() == [
        (1, Decimal(93), "calculated"),
        (2, Decimal(90), "reported"),
    ]
    assert halves["source_quote"][0].startswith("= FY 2023 = 183")
    # The year's document, but the first half closes the second quarter.
    assert halves["source_url"][0] == "https://ir.example.com/h3.pdf"
    assert halves["period_end"].to_list() == [date(2023, 6, 30), date(2023, 12, 31)]


GROWTH = [
    *DEFINITIONS,
    {
        "company_id": 1,
        "kpi": "paid_clicks_growth",
        "label": "Paid Clicks Growth",
        "category": "operating",
        "unit": "percent",
        "aggregation": "rate",
    },
]


def test_a_yoy_mapping_reads_change_columns_and_no_other_mapping_does():
    clicks = _cell(1, 10, "Aggregate paid clicks", "Change (YoY)", 31, fiscal="Q3 2025")
    clicks.update(column_kind="yoy", unit="percent", period_months=3)
    # The same row's period column is not the growth, and a period mapping
    # never reads a change column.
    level = _cell(2, 10, "Aggregate paid clicks", "Q3'25", 9, fiscal="Q3 2025")
    level["unit"] = "percent"
    fcf = _cell(3, 10, "Free cash flow", "Change (YoY)", 12, fiscal="Q3 2025")
    fcf.update(column_kind="yoy")
    data = company(
        filings=CALENDAR_FILINGS,
        source_documents=DOCUMENTS,
        document_cells=[clicks, level, fcf],
        kpi_definitions=GROWTH,
        kpi_mappings=[
            *MAPPINGS,
            {
                "id": 4,
                "company_id": 1,
                "kpi": "paid_clicks_growth",
                "row_pattern": "aggregate paid clicks",
                "column_kind": "yoy",
                "weight": 1,
            },
        ],
        kpi_prose_facts=[],
    )
    out = normalized.run(data)
    assert out.select("kpi", "value").rows() == [("paid_clicks_growth", Decimal(31))]


def test_an_other_mapping_reads_the_basis_column_its_pattern_names():
    # Costco's comparable sales: "16 Weeks" as reported beside "16 Weeks |
    # Adjusted*", excluding gasoline prices and foreign exchange.
    reported = _cell(1, 10, "Total Company", "Q3 2025", 9, fiscal="Q3 2025")
    adjusted = _cell(2, 10, "Total Company", "Q3 2025 | Adjusted*", 7, fiscal="Q3 2025")
    adjusted["column_kind"] = "other"
    for c in (reported, adjusted):
        c["unit"] = "percent"
    defs = [
        *DEFINITIONS,
        *(
            {
                "company_id": 1,
                "kpi": kpi,
                "label": kpi,
                "category": "operating",
                "unit": "percent",
                "aggregation": "rate",
            }
            for kpi in ("comp", "adjusted_comp")
        ),
    ]
    data = company(
        filings=CALENDAR_FILINGS,
        source_documents=DOCUMENTS,
        document_cells=[reported, adjusted],
        kpi_definitions=defs,
        kpi_mappings=[
            *MAPPINGS,
            {
                "id": 4,
                "company_id": 1,
                "kpi": "comp",
                "row_pattern": "total company",
                "weight": 1,
            },
            {
                "id": 5,
                "company_id": 1,
                "kpi": "adjusted_comp",
                "row_pattern": "total company",
                "column_kind": "other",
                "column_pattern": "adjusted",
                "weight": 1,
            },
        ],
        kpi_prose_facts=[],
    )
    out = normalized.run(data).sort("kpi")
    # The period mapping never reads the other column, nor the other mapping
    # the period one.
    assert out.select("kpi", "value").rows() == [
        ("adjusted_comp", Decimal(7)),
        ("comp", Decimal(9)),
    ]


def test_a_column_pattern_reads_the_measure_a_column_header_names():
    # Visa's operating data: the region in the row, the measure in the column.
    header = "For the 3 Months Ended September 30, 2025 | {}"

    def cell(id, label, measure, value):
        return _cell(id, 10, label, header.format(measure), value, fiscal="Q3 2025")

    volume = cell(1, "Visa Inc.", "Total Volume ($ billions)", 3500)
    cards = cell(2, "Visa Inc.", "Cards (millions)", 4900)
    growth = cell(3, "Visa Inc.", "Growth (Nominal USD)", 8)
    other = cell(4, "Free cash flow", "Total Volume", 70)
    defs = [
        *DEFINITIONS,
        *(
            {
                "company_id": 1,
                "kpi": kpi,
                "label": kpi,
                "category": "operating",
                "unit": "count",
                "aggregation": "flow",
            }
            for kpi in ("total_volume", "cards")
        ),
    ]
    data = company(
        filings=CALENDAR_FILINGS,
        source_documents=DOCUMENTS,
        document_cells=[volume, cards, growth, other],
        kpi_definitions=defs,
        kpi_mappings=[
            *MAPPINGS,
            {
                "id": 4,
                "company_id": 1,
                "kpi": "total_volume",
                "row_pattern": r"visa inc\.",
                "column_pattern": r"\| total volume",
                "weight": 1,
            },
            {
                "id": 5,
                "company_id": 1,
                "kpi": "cards",
                "row_pattern": r"visa inc\.",
                "column_pattern": r"\| cards",
                "weight": 1,
            },
        ],
        kpi_prose_facts=[],
    )
    out = normalized.run(data).sort("kpi")
    # The growth column matches neither; the free cash flow row keeps its
    # own mapping whatever its column says.
    assert out.select("kpi", "value").rows() == [
        ("cards", Decimal(4900)),
        ("free_cash_flow", Decimal(70)),
        ("total_volume", Decimal(3500)),
    ]


def test_a_failing_kpi_stage_skips_its_group_and_never_the_statements():
    def broken(data):
        raise ValueError("a KPI bug")

    stages = [
        pipeline.Stage(
            "kpi_facts_normalized", schemas.KPI_FACTS_NORMALIZED, (), broken, "kpi"
        ),
        pipeline.Stage(
            "quarterly_kpis",
            schemas.QUARTERLY_KPIS,
            (),
            lambda data: schemas.QUARTERLY_KPIS.empty(),
            "kpi",
        ),
        pipeline.Stage(
            "yearly_financials",
            schemas.YEARLY_FINANCIALS,
            (),
            lambda data: schemas.YEARLY_FINANCIALS.empty(),
            "financials",
        ),
    ]
    failures: list[pipeline.RefreshFailure] = []
    results = pipeline.run_stages(company(), stages, failures)
    assert [(f.group, f.stage) for f in failures] == [("kpi", "kpi_facts_normalized")]
    assert "a KPI bug" in failures[0].error
    assert [r.stage for r in results] == ["yearly_financials"]
    # The estimates (whose surprises read the KPI EPS), the ratios and the
    # graph (whose metrics are the KPI series) follow the KPIs: a KPI
    # refresh rebuilds them after it.
    assert [s.name for s in pipeline.select_stages(["kpi"])] == [
        "kpi_facts_normalized",
        "quarterly_kpis",
        "half_yearly_kpis",
        "yearly_kpis",
        "kpi_guidance",
        "consensus_estimates",
        "estimate_surprises",
        "forward_bases",
        "ratio_inputs",
        "period_ratios",
        "valuation_bases",
        "graph_mentions",
        "graph_nodes",
        "graph_names",
        "graph_edges",
        "graph_edge_evidence",
    ]


def test_position_in_a_document_orders_by_table_then_row():
    # A workbook sheet with more than a thousand rows: its row 1,500 still
    # comes before the next table's first row.
    long_sheet = _cell(1, 10, "Free cash flow", "Q3'25", 7, fiscal="Q3 2025")
    long_sheet["row_index"] = 1_500
    next_table = _cell(2, 10, "Free cash flow", "Q3'25", 8, fiscal="Q3 2025")
    next_table.update(table_index=1, row_index=0)
    out = normalized.run(_data([long_sheet, next_table])).sort("is_duplicate")
    assert out["value"].to_list() == [Decimal(7), Decimal(8)]


def _actual(id, kpi, year, quarter, value):
    return {
        "id": id,
        "company_id": 1,
        "kpi": kpi,
        "axis": "",
        "member": "",
        "kind": "actual",
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "value": value,
        "issued_date": f"{year}-12-31" if year < 2025 else "2026-01-20",
        "source_url": f"https://ir.example.com/a{id}.pdf",
        "quote": "free cash flow was",
        "status": "accepted",
        "method": "manual",
    }


#: More extracted figures than polars reads to infer a column's type.
MANY = 120


def test_extracted_values_keep_their_digits_past_the_rows_types_are_read_from():
    facts = [
        _actual(i, "free_cash_flow", 1900 + i, 1, Decimal(100 + i)) for i in range(MANY)
    ]
    facts.append(_actual(MANY, "free_cash_flow", 2025, 1, Decimal("2.35")))
    out = normalized.run(_data([], extracted=facts))
    last = out.filter(pl.col("fiscal_year") == 2025).row(0, named=True)
    assert last["value"] == Decimal("2.35")


def test_periods_take_documents_after_many_rows_without_one():
    # Extracted quarters carry no document; a table's quarter after them does.
    facts = [_actual(i, "free_cash_flow", 1900 + i, 1, Decimal(i)) for i in range(MANY)]
    cell = _cell(
        1, 11, "Paid memberships at end of period", "Q4'25", 300, fiscal="Q4 2025"
    )
    data = _data([cell], extracted=facts)
    data.put("kpi_facts_normalized", normalized.run(data))
    quarterly = periods.run_quarterly(data)
    data.put("quarterly_kpis", quarterly)
    yearly = periods.run_yearly(data)
    for table in (quarterly, yearly):
        members = table.filter(pl.col("kpi") == "paid_memberships")
        assert members["document_id"].to_list() == [11]


def test_guidance_takes_a_quarter_after_many_issues_for_years():
    issues = [
        {
            **_guidance(i, "2025-01-20", None, None),
            "fiscal_year": 1900 + i,
            "fiscal_quarter": None,
            "value": Decimal(i),
        }
        for i in range(MANY)
    ]
    issues.append(_guidance(MANY, "2025-10-21", Decimal(1), Decimal(2)))
    out = guidance.run(_data([], extracted=issues))
    assert out.height == MANY + 1
    assert out.filter(pl.col("fiscal_quarter").is_not_null()).height == 1


def test_a_balance_guided_for_the_year_is_resulted_by_its_year_end_print():
    members = _cell(
        1, 11, "Paid memberships at end of period", "Q4'25", 301, fiscal="Q4 2025"
    )
    outlook = {
        **_guidance(1, "2025-07-20", None, None),
        "kpi": "paid_memberships",
        "fiscal_quarter": None,
        "value": Decimal(300),
    }
    # Hand-entered after the result was published: never the latest issue.
    late = {**outlook, "id": 2, "issued_date": "2026-02-01", "value": Decimal(1)}
    data = _data([members], extracted=[outlook, late])
    data.put("kpi_facts_normalized", normalized.run(data))
    data.put("quarterly_kpis", periods.run_quarterly(data))
    data.put("yearly_kpis", periods.run_yearly(data))
    out = guidance.run(data).sort("issued_date")
    assert out["actual"].to_list() == [301, 301]
    assert out["is_latest"].to_list() == [True, False]


def _outlook_data(title, headers_values, label="Operating expenses"):
    defs = [
        {
            "company_id": 0,
            "kpi": kpi,
            "label": kpi,
            "category": "operating",
            "unit": "usd",
            "aggregation": "flow",
        }
        for kpi in ("operating_expenses", "non_gaap_operating_expenses")
    ]
    maps = [
        {
            "id": 1,
            "company_id": 0,
            "kpi": "operating_expenses",
            "row_pattern": "operating expenses",
            "path_pattern": "outlook",
            "weight": 1,
        }
    ]
    cells = [
        {
            **_cell(i, 10, label, header, value, scale=1_000_000, column=i),
            "table_title": title,
            "column_kind": "other",
            "row_index": 1,
        }
        for i, (header, value) in enumerate(headers_values, start=1)
    ]
    return company(
        filings=CALENDAR_FILINGS,
        source_documents=DOCUMENTS,
        document_cells=cells,
        kpi_definitions=defs,
        kpi_mappings=maps,
        kpi_prose_facts=[],
    )


def test_an_outlook_table_is_guidance_for_its_titles_period_on_each_columns_basis():
    data = _outlook_data(
        "Fourth Quarter Fiscal Year 2025 Business Outlook",
        [("GAAP", 1259), ("Reconciling Items", 385), ("Non-GAAP", 874)],
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    out = guidance.run(data).sort("kpi")
    assert out["kpi"].to_list() == ["non_gaap_operating_expenses", "operating_expenses"]
    assert out["point"].to_list() == [Decimal(874_000_000), Decimal(1_259_000_000)]
    assert out["fiscal_quarter"].to_list() == [4, 4]
    # Nothing of it is a result.
    assert data.table("kpi_facts_normalized").is_empty()


def test_an_outlook_tables_low_and_high_columns_are_one_range():
    data = _outlook_data("Fiscal Year 2026 Outlook", [("Low", 100), ("High", 120)])
    data.put("kpi_facts_normalized", normalized.run(data))
    out = guidance.run(data)
    assert out["low"].to_list() == [Decimal(100_000_000)]
    assert out["high"].to_list() == [Decimal(120_000_000)]
    assert out["fiscal_quarter"].to_list() == [None]
    # A title that names no period places nothing.
    data = _outlook_data(
        "Reconciliation of Non-GAAP Guidance", [("Low", 1), ("High", 2)]
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    assert guidance.run(data).is_empty()


def test_a_cell_that_prints_a_range_gives_its_ends_scaled_as_its_value():
    low, high = guidance._range("$305 - $315 million", Decimal(305_000_000), 305)
    assert (low, high) == (Decimal(305_000_000), Decimal(315_000_000))
    assert guidance._range("7.4% to 8.4%", Decimal("7.4"), Decimal("7.4")) == (
        Decimal("7.4"),
        Decimal("8.4"),
    )
    # A figure with a tolerance is one figure.
    assert guidance._range("$2.70 billion, plus or minus 2%", 2.7e9, 2.7) == (
        None,
        None,
    )


def test_a_point_plus_or_minus_a_tolerance_is_a_range():
    """Broadcom's outlook tables print "$3,533M +/- $75M" and "30.75% +/-
    1%", fiscal 2014-2019, and "47.5% plus/minus 100bps" in fiscal 2012:
    the cell is the low end, and the range runs to the point plus the
    tolerance."""
    assert guidance._range(
        "$3,533M +/- $75M", Decimal(3_458_000_000), Decimal(3458)
    ) == (Decimal(3_458_000_000), Decimal(3_608_000_000))
    assert guidance._range("$3,550 +/- $75M", Decimal(3_475_000_000), 3475) == (
        Decimal(3_475_000_000),
        Decimal(3_625_000_000),
    )
    assert guidance._range("30.75% +/- 1%", Decimal("29.75"), Decimal("29.75")) == (
        Decimal("29.75"),
        Decimal("31.75"),
    )
    assert guidance._range(
        "47.5% plus/minus 100bps", Decimal("46.5"), Decimal("46.5")
    ) == (Decimal("46.5"), Decimal("48.5"))


def test_a_table_guidance_amount_a_thousandfold_off_its_result_is_rescaled():
    issue = {"value": Decimal(416_000), "low": None, "high": None}
    assert guidance._rescaled(issue, Decimal(420_000_000))["value"] == Decimal(
        416_000_000
    )
    # Within a factor of two of its result, a forecast stands as printed.
    assert guidance._rescaled(issue, Decimal(500_000))["value"] == Decimal(416_000)


def test_a_two_row_outlook_header_names_the_basis_and_the_range_end():
    data = _outlook_data(
        "Fiscal Year 2026 Outlook", [("Non-GAAP | Low", 100), ("Non-GAAP | High", 120)]
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    out = guidance.run(data)
    assert out["kpi"].to_list() == ["non_gaap_operating_expenses"]
    assert out["low"].to_list() == [Decimal(100_000_000)]
    assert out["high"].to_list() == [Decimal(120_000_000)]


def test_a_range_with_a_scale_word_on_each_end_is_scaled_end_by_end():
    assert guidance._range(
        "$285 million - $295 million", Decimal(285_000_000), 285
    ) == (
        Decimal(285_000_000),
        Decimal(295_000_000),
    )
    assert guidance._range(
        "$950 million to $1.1 billion", Decimal(950_000_000), 950
    ) == (
        Decimal(950_000_000),
        Decimal(1_100_000_000),
    )
    # A mapping's weight of -1 keeps the ends in order.
    assert guidance._range("$285 - $295 million", Decimal(-285_000_000), 285) == (
        Decimal(-295_000_000),
        Decimal(-285_000_000),
    )


def test_a_ratio_cell_feeds_a_percent_kpi_only_through_a_scaled_mapping():
    rate = {
        "company_id": 0,
        "kpi": "effective_tax_rate",
        "label": "Effective Tax Rate",
        "category": "operating",
        "unit": "percent",
        "aggregation": "rate",
    }
    tagged = {
        "id": 9,
        "company_id": 0,
        "kpi": "effective_tax_rate",
        "row_pattern": "us-gaap:EffectiveIncomeTaxRateContinuingOperations",
        "weight": 1,
    }

    def run(mapping):
        cell = _cell(
            1,
            10,
            "us-gaap:EffectiveIncomeTaxRateContinuingOperations",
            "3 months ended September 30, 2025",
            Decimal("0.40"),
            end="2025-09-30",
            months=3,
        )
        cell["unit"] = "ratio"
        data = _data([cell])
        data.put("kpi_definitions", frame("kpi_definitions", [*DEFINITIONS, rate]))
        data.put("kpi_mappings", frame("kpi_mappings", [mapping]))
        return normalized.run(data)

    scaled = run({**tagged, "scale": 100})
    assert scaled["value"].to_list() == [Decimal("40")]
    # Unscaled, 0.40 is not a percentage: the cell is left out.
    assert run(tagged).is_empty()


def test_a_basis_point_cell_feeds_a_percent_kpi_through_a_scaled_mapping():
    # Walmart's segment tables print the eCommerce contribution to comp in
    # basis points ("~520 bps"); the KPI is in percentage points.
    contribution = {
        "company_id": 0,
        "kpi": "ecommerce_comp_contribution",
        "label": "eCommerce Contribution to Comp",
        "category": "operating",
        "unit": "percent",
        "aggregation": "rate",
    }
    mapping = {
        "id": 9,
        "company_id": 0,
        "kpi": "ecommerce_comp_contribution",
        "row_pattern": "ecommerce contribution to comp",
        "weight": 1,
    }

    def run(mapping):
        cell = _cell(
            1,
            10,
            "eCommerce contribution to comp",
            "Q4 FY26",
            Decimal("520"),
            end="2025-09-30",
            months=3,
        )
        cell["unit"] = "bps"
        data = _data([cell])
        data.put(
            "kpi_definitions", frame("kpi_definitions", [*DEFINITIONS, contribution])
        )
        data.put("kpi_mappings", frame("kpi_mappings", [mapping]))
        return normalized.run(data)

    assert run({**mapping, "scale": Decimal("0.01")})["value"].to_list() == [
        Decimal("5.2")
    ]
    assert run(mapping).is_empty()


def test_a_tagged_comparative_ranks_after_the_period_s_own_print():
    # Walmart's FY2010 second-quarter 10-Q tags FY2009's half year at
    # 10,164 million, where FY2009's own release printed 9,983: the tag of a
    # period its filing did not report on is a reprint. A tag of the
    # filing's own period still ranks before the tables.
    def tagged(doc, published, year, quarter):
        return {
            "id": doc,
            "document_type": "xbrl",
            "published_date": published,
            "url": f"https://sec.gov/{doc}-index.html",
            "source": "xbrl",
            "content_type": "json",
            "sha256": str(doc),
            "size": 1,
            "is_image_only": False,
            "fiscal_year": year,
            "fiscal_quarter": quarter,
        }

    def run(document, filings=None):
        data = _data(
            [
                _cell(
                    1,
                    10,
                    "Free cash flow",
                    "Three Months Ended | Sep 30, 2025",
                    120,
                    end="2025-09-30",
                    months=3,
                ),
                _cell(
                    2,
                    document["id"],
                    "Free cash flow",
                    "3 months",
                    125,
                    end="2025-09-30",
                    months=3,
                ),
            ]
        )
        data.put("source_documents", frame("source_documents", [*DOCUMENTS, document]))
        if filings:
            data.put("filings", frame("filings", [*CALENDAR_FILINGS, *filings]))
        out = normalized.run(data)
        return (
            out.filter(~pl.col("is_duplicate")).select("value", "source").row(0),
            out.filter(pl.col("source") == "company_facts")["source_quote"][0],
        )

    kept, quote = run({**tagged(12, "2026-10-30", 2026, 3), "form_type": "10-Q"})
    assert kept == (Decimal(120), "table")
    # Quoted as a reprint, which is how the period stage knows it.
    assert quote.endswith(", as reprinted in the 10-Q filed 2026-10-30")
    kept, quote = run(tagged(12, "2025-11-01", 2025, 3))
    assert kept == (Decimal(125), "company_facts")
    assert "reprinted" not in quote
    # A document stored before its filing's cover was corrected keeps the
    # old period; the filing's current one decides.
    stale = {**tagged(12, "2025-11-01", 2024, 3), "accession": "0001-25-000003"}
    filing = {
        "id": 9,
        "number": "0001-25-000003",
        "form_type": "10-Q",
        "fiscal_period_end": "2025-09-30",
        "fiscal_year": 2025,
        "fiscal_quarter": 3,
    }
    kept, quote = run(stale, [filing])
    assert kept == (Decimal(125), "company_facts")
    assert "reprinted" not in quote


MEMBERS = [
    *DEFINITIONS,
    {
        "company_id": 1,
        "kpi": "paid_memberships",
        "label": "Paid Memberships",
        "category": "engagement",
        "unit": "count",
        "aggregation": "stock",
    },
]


def _member(id, year, quarter, member, value, axis="Product"):
    return {
        **_actual(id, "paid_memberships", year, quarter, Decimal(value)),
        "axis": axis,
        "member": member,
    }


def _split_years(dvd_counts=True):
    """Streaming members by segment 2023-2025, a total printed from 2024 on:
    always domestic plus international, DVD apart."""
    facts, n = [], 0
    for year in (2023, 2024, 2025):
        for q in (1, 2, 3, 4):
            n += 3
            domestic, international = 20 + q, 5 + q
            facts += [
                _member(n, year, q, "Domestic Streaming", domestic),
                _member(n + 1, year, q, "International Streaming", international),
                _member(n + 2, year, q, "Domestic DVD", 8),
            ]
            if year >= 2024:
                facts.append(
                    _actual(
                        1000 + n,
                        "paid_memberships",
                        year,
                        q,
                        Decimal(domestic + international),
                    )
                )
    return facts


def test_a_total_is_calculated_from_the_split_its_printed_totals_prove():
    data = _data([], extracted=_split_years())
    data.put("kpi_definitions", frame("kpi_definitions", MEMBERS))
    data.put("kpi_facts_normalized", normalized.run(data))
    quarters = periods.run_quarterly(data)
    totals = quarters.filter((pl.col("axis") == "") & (pl.col("fiscal_year") == 2023))
    # Domestic + international streaming, not DVD: what 2024-2025 printed.
    assert totals.sort("fiscal_quarter")["value"].to_list() == [
        Decimal(27),
        Decimal(29),
        Decimal(31),
        Decimal(33),
    ]
    assert set(totals["source_type"]) == {"calculated"}
    assert totals["source_quote"][0].startswith("= Domestic Streaming 21 (")
    data.put("quarterly_kpis", quarters)
    years = periods.run_yearly(data).filter(pl.col("axis") == "")
    assert years.filter(pl.col("fiscal_year") == 2023)["value"].to_list() == [
        Decimal(33)
    ]


def test_a_split_with_too_little_evidence_fills_nothing():
    facts = [
        f for f in _split_years() if not (f["axis"] == "" and f["fiscal_year"] == 2025)
    ]
    # Totals printed for 2024 Q1-Q3 only: three quarters of evidence.
    facts = [f for f in facts if not (f["axis"] == "" and f["fiscal_quarter"] == 4)]
    data = _data([], extracted=facts)
    data.put("kpi_definitions", frame("kpi_definitions", MEMBERS))
    data.put("kpi_facts_normalized", normalized.run(data))
    quarters = periods.run_quarterly(data)
    assert quarters.filter(
        (pl.col("axis") == "") & (pl.col("source_type") == "calculated")
    ).is_empty()


AVERAGES = [
    *DEFINITIONS,
    {
        "company_id": 1,
        "kpi": "average_paid_memberships",
        "label": "Average Paid Memberships",
        "category": "engagement",
        "unit": "count",
        "aggregation": "average",
    },
    {
        "company_id": 1,
        "kpi": "average_revenue_per_membership",
        "label": "Average Revenue per Membership",
        "category": "operating",
        "unit": "usd",
        "aggregation": "average",
    },
]


def test_an_average_count_sums_and_a_per_member_average_is_weighted():
    facts, n = [], 0

    def add(kpi, year, q, member, value):
        nonlocal n
        n += 1
        row = _actual(n, kpi, year, q, Decimal(value))
        facts.append(
            {**row, "axis": "Geographical" if member else "", "member": member}
        )

    for year in (2024, 2025):
        for q in (1, 2, 3, 4):
            # Two regions: 100 members at $10 and 300 at $6.
            add("average_paid_memberships", year, q, "UCAN", 100 + q)
            add("average_paid_memberships", year, q, "APAC", 300)
            add("average_revenue_per_membership", year, q, "UCAN", "10.00")
            add("average_revenue_per_membership", year, q, "APAC", "6.00")
            if year == 2024:
                add("average_paid_memberships", year, q, "", 400 + q)
                weighted = (Decimal(10) * (100 + q) + Decimal(6) * 300) / (400 + q)
                add(
                    "average_revenue_per_membership",
                    year,
                    q,
                    "",
                    weighted.quantize(Decimal("0.01")),
                )
    data = _data([], extracted=facts)
    data.put("kpi_definitions", frame("kpi_definitions", AVERAGES))
    data.put("kpi_facts_normalized", normalized.run(data))
    quarters = periods.run_quarterly(data).filter(
        (pl.col("axis") == "")
        & (pl.col("fiscal_year") == 2025)
        & (pl.col("fiscal_quarter") == 1)
    )
    by_kpi = dict(quarters.select("kpi", "value").iter_rows())
    assert by_kpi["average_paid_memberships"] == Decimal(401)
    # (10 x 101 + 6 x 300) / 401 = 7.007..., to the cent as the regions print.
    assert by_kpi["average_revenue_per_membership"] == Decimal("7.01")


def _totals_2023(facts):
    data = _data([], extracted=facts)
    data.put("kpi_definitions", frame("kpi_definitions", MEMBERS))
    data.put("kpi_facts_normalized", normalized.run(data))
    return periods.run_quarterly(data).filter(
        (pl.col("axis") == "") & (pl.col("fiscal_year") == 2023)
    )


def test_one_quarter_that_contradicts_a_split_rejects_it():
    facts = _split_years()
    for f in facts:
        if f["axis"] == "" and (f["fiscal_year"], f["fiscal_quarter"]) == (2025, 2):
            f["value"] += 1  # a total the split does not reach
    assert _totals_2023(facts).is_empty()


def test_two_splits_that_fit_equally_fill_nothing():
    facts = _split_years()
    n = 5000
    for year in (2023, 2024, 2025):
        for q in (1, 2, 3, 4):
            n += 1
            # A member that is always zero: the split fits with and without it.
            facts.append(_member(n, year, q, "Other", 0))
    assert _totals_2023(facts).is_empty()


HEADLINE_DEFS = [
    *DEFINITIONS,
    *(
        {
            "company_id": 0,
            "kpi": kpi,
            "label": kpi,
            "category": category,
            "unit": unit,
            "aggregation": aggregation,
            "check_prints": anchor is not None,
            "statement": statement,
            "statement_label": line,
        }
        for kpi, category, unit, aggregation, anchor, statement, line in (
            (
                "revenue",
                "anchor",
                "usd",
                "flow",
                "Revenue",
                "Income Statement",
                "Revenue",
            ),
            (
                "operating_income",
                "anchor",
                "usd",
                "flow",
                "Operating Income",
                "Income Statement",
                "Operating Income",
            ),
            (
                "eps_diluted",
                "anchor",
                "usd_per_share",
                "rate",
                None,
                "Income Statement",
                "Diluted EPS",
            ),
            (
                "operating_margin",
                "operating",
                "percent",
                "rate",
                None,
                "Income Statement",
                "Operating Income",
            ),
            (
                "net_income",
                "anchor",
                "usd",
                "flow",
                "Net Income",
                "Income Statement",
                "Net Income",
            ),
        )
    ),
]


def _statement(
    id,
    label,
    concept,
    value,
    quarter,
    filing,
    calculated=False,
    statement="Income Statement",
):
    return {
        "id": id,
        "statement": statement,
        "normalized_label": label,
        "concept": concept,
        "value": value,
        "fiscal_year": 2025,
        "fiscal_quarter": quarter,
        "filing_id": filing,
        "period_end": "2025-09-30",
        "source_type": "calculated" if calculated else "reported",
    }


def test_the_statement_tables_win_but_not_a_calculated_per_share_quarter():
    filings = [
        {
            **f,
            "public_url": f"https://sec.gov/{f['id']}.htm",
            "filing_date": "2025-11-01",
        }
        for f in CALENDAR_FILINGS
    ]
    # The release prints Q3 revenue at 9.3 billion; the 10-Q filed 9,292
    # million. The next release prints Q4, which only the 10-K less nine
    # months gives.
    q3 = _cell(1, 10, "Revenue", "Q3'25", 9_300, fiscal="Q3 2025", scale=1_000_000)
    q4 = _cell(2, 11, "Revenue", "Q4'25", 9_900, fiscal="Q4 2025", scale=1_000_000)
    data = company(
        filings=filings,
        source_documents=DOCUMENTS,
        document_cells=[q3, q4],
        kpi_definitions=HEADLINE_DEFS,
        kpi_mappings=ANCHOR_MAPPINGS,
        kpi_prose_facts=[],
        quarterly_financials=[
            _statement(1, "Revenue", "us-gaap:Revenues", 9_292_000_000, 3, 4),
            _statement(
                2,
                "Operating Income",
                "us-gaap:OperatingIncomeLoss",
                2_323_000_000,
                3,
                4,
            ),
            _statement(3, "Diluted EPS", "us-gaap:EarningsPerShareDiluted", 1.25, 3, 4),
            _statement(
                4, "Revenue", "us-gaap:Revenues", 9_950_000_000, 4, 1, calculated=True
            ),
            # EPS is not additive: a Q4 as the year less nine months is no
            # figure, so the statements give none.
            _statement(
                5,
                "Diluted EPS",
                "us-gaap:EarningsPerShareDiluted",
                1.31,
                4,
                1,
                calculated=True,
            ),
        ],
    )
    out = normalized.run(data).filter(~pl.col("is_duplicate"))
    got = {
        (r["kpi"], r["fiscal_quarter"]): (r["value"], r["source"])
        for r in out.iter_rows(named=True)
    }
    assert got[("revenue", 3)] == (Decimal(9_292_000_000), "statement")
    # The statements' calculated Q4 is still theirs, ahead of the release.
    assert got[("revenue", 4)] == (Decimal(9_950_000_000), "statement")
    assert ("eps_diluted", 4) not in got
    assert got[("eps_diluted", 3)] == (Decimal("1.25"), "statement")
    assert got[("operating_margin", 3)] == (Decimal("25.00"), "statement")
    quote = out.filter(pl.col("kpi") == "revenue", pl.col("fiscal_quarter") == 3)[
        "source_quote"
    ][0]
    assert quote.startswith("us-gaap:Revenues | 10-Q Q3 2025 | 9,292,000,000")
    # Every row has an id, a filed one included: the table's key is not null.
    assert out["id"].null_count() == 0
    # A calculated quarter and a margin say so, and the quarterly table
    # keeps both the source and the type.
    types = {
        (r["kpi"], r["fiscal_quarter"]): r["source_type"]
        for r in out.iter_rows(named=True)
    }
    assert types[("revenue", 3)] == "reported"
    assert types[("revenue", 4)] == "calculated"
    assert types[("operating_margin", 3)] == "calculated"
    q4 = out.filter(pl.col("kpi") == "revenue", pl.col("fiscal_quarter") == 4)
    assert q4["source_quote"][0].startswith(
        "us-gaap:Revenues | 10-K FY 2025 less nine months (Q4)"
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    quarters = periods.run_quarterly(data).filter(pl.col("kpi") == "revenue")
    assert {
        r["fiscal_quarter"]: (r["source"], r["source_type"])
        for r in quarters.iter_rows(named=True)
    } == {3: ("statement", "reported"), 4: ("statement", "calculated")}


def test_a_line_of_another_statement_with_the_kpi_s_label_is_not_the_kpi():
    # Moody's and Costco print "Net Income" on the Cash Flow Statement too,
    # including noncontrolling interests: net income is bound to the Income
    # Statement's line, and a quarter only the Cash Flow Statement holds has
    # no statement figure.
    filings = [
        {
            **f,
            "public_url": f"https://sec.gov/{f['id']}.htm",
            "filing_date": "2025-11-01",
        }
        for f in CALENDAR_FILINGS
    ]
    data = company(
        filings=filings,
        source_documents=DOCUMENTS,
        document_cells=[],
        kpi_definitions=HEADLINE_DEFS,
        kpi_mappings=ANCHOR_MAPPINGS,
        kpi_prose_facts=[],
        quarterly_financials=[
            _statement(1, "Net Income", "us-gaap:ProfitLoss", 1_072, 3, 4),
            _statement(
                2,
                "Net Income",
                "us-gaap:ProfitLoss",
                1_160,
                3,
                4,
                statement="Cash Flow Statement",
            ),
            _statement(
                3,
                "Net Income",
                "us-gaap:ProfitLoss",
                1_210,
                2,
                4,
                statement="Cash Flow Statement",
            ),
        ],
    )
    out = normalized.run(data).filter(pl.col("kpi") == "net_income")
    assert out.select("fiscal_quarter", "value").rows() == [(3, Decimal(1_072))]


def test_a_calculated_quarter_every_print_contradicts_yields_to_the_print():
    # Apple's fiscal 2009 Q4: the year restated by its 10-K/A less nine months
    # filed on the old basis is 16.2 billion; the release printed 9.9.
    filings = [
        {
            **f,
            "public_url": f"https://sec.gov/{f['id']}.htm",
            "filing_date": "2026-02-01",
        }
        for f in CALENDAR_FILINGS
    ]
    q4 = _cell(1, 11, "Revenue", "Q4'25", 9_870, fiscal="Q4 2025", scale=1_000_000)
    data = company(
        filings=filings,
        source_documents=DOCUMENTS,
        document_cells=[q4],
        kpi_definitions=HEADLINE_DEFS,
        kpi_mappings=ANCHOR_MAPPINGS,
        kpi_prose_facts=[],
        quarterly_financials=[
            _statement(
                1, "Revenue", "us-gaap:Revenues", 16_238_000_000, 4, 1, calculated=True
            ),
        ],
    )
    out = normalized.run(data).filter(
        ~pl.col("is_duplicate"), pl.col("kpi") == "revenue"
    )
    assert out.select("value", "source").rows() == [(Decimal(9_870_000_000), "table")]


def test_a_later_document_does_not_contradict_a_calculated_quarter():
    # S&P Global's Q4 2009 operating income, 279.1 million as the 10-K less
    # nine months, reprinted at 293.0 in 2011: a later print is as often
    # recast or rounded, and only the period's own prints contradict.
    filings = [
        {
            **f,
            "public_url": f"https://sec.gov/{f['id']}.htm",
            "filing_date": "2026-02-01",
        }
        for f in CALENDAR_FILINGS
    ]
    later = {**DOCUMENTS[1], "id": 12, "published_date": "2026-05-01", "sha256": "c"}
    q4 = _cell(1, 12, "Revenue", "Q4'25", 293, fiscal="Q4 2025", scale=1_000_000)
    q1 = _cell(2, 12, "Revenue", "Q1'26", 5_000, fiscal="Q1 2026", scale=1_000_000)
    data = company(
        filings=filings,
        source_documents=[*DOCUMENTS, later],
        document_cells=[q4, q1],
        kpi_definitions=HEADLINE_DEFS,
        kpi_mappings=ANCHOR_MAPPINGS,
        kpi_prose_facts=[],
        quarterly_financials=[
            _statement(
                1, "Revenue", "us-gaap:Revenues", 279_100_000, 4, 1, calculated=True
            ),
        ],
    )
    out = normalized.run(data).filter(
        ~pl.col("is_duplicate"),
        pl.col("kpi") == "revenue",
        pl.col("fiscal_year") == 2025,
    )
    assert out.select("value", "source").rows() == [(Decimal(279_100_000), "statement")]


def test_a_quarter_s_own_documents_end_where_the_next_quarter_ends():
    # ASML's 2003: no quarter or year row closes Q2, and Q3's end had made
    # the July release, a quarter late, one of Q1's own documents.
    docs = [
        {**DOCUMENTS[0], "id": 20, "published_date": "2025-04-25", "sha256": "d"},
        {
            **DOCUMENTS[0],
            "id": 21,
            "published_date": "2025-07-25",
            "sha256": "e",
            "url": "https://sec.gov/q2.htm",
        },
        DOCUMENTS[0],
    ]
    reprint = _cell(1, 21, "Free cash flow", "Q1'25", 105, fiscal="Q1 2025", scale=1e6)
    q3 = _cell(2, 10, "Free cash flow", "Q3'25", 120, fiscal="Q3 2025", scale=1e6)
    own = {
        **_q3_fact(100_000_000),
        "fiscal_quarter": 1,
        "issued_date": "2025-04-25",
        "source_url": DOCUMENTS[0]["url"],
    }
    data = company(
        filings=CALENDAR_FILINGS,
        source_documents=docs,
        document_cells=[reprint, q3],
        kpi_definitions=DEFINITIONS,
        kpi_mappings=MAPPINGS,
        kpi_prose_facts=[own],
    )
    out = normalized.run(data).filter(
        ~pl.col("is_duplicate"), pl.col("fiscal_quarter") == 1
    )
    assert out.select("value", "source").rows() == [(Decimal(100_000_000), "extracted")]


def test_a_segments_calculated_quarter_every_print_contradicts_yields_to_prose():
    # AMD's 2022 Data Center: the 10-K less nine months filed partly on the
    # old segments is 1,161 million; the release said 444. The company's own
    # calculated quarter still ranks before prose.
    filings = [
        {
            **f,
            "public_url": f"https://sec.gov/{f['id']}.htm",
            "filing_date": "2026-02-01",
        }
        for f in CALENDAR_FILINGS
    ]

    def prose(id, member, value):
        return {
            **_guidance(id, "2026-01-31", None, None),
            "kpi": "operating_income",
            "kind": "actual",
            "axis": "Product" if member else "",
            "member": member,
            "value": Decimal(value),
            "quote": "Operating income was",
        }

    segment = {
        **_statement(
            2,
            "Operating Income",
            "us-gaap:OperatingIncomeLoss",
            1_161_000_000,
            4,
            1,
            calculated=True,
        ),
        "axis": "Product",
        "member": "Data Center",
    }
    data = company(
        filings=filings,
        source_documents=DOCUMENTS,
        document_cells=[],
        kpi_definitions=HEADLINE_DEFS,
        kpi_mappings=ANCHOR_MAPPINGS,
        kpi_prose_facts=[
            prose(1, "Data Center", 444_000_000),
            prose(2, "", 1_000_000_000),
        ],
        quarterly_financials=[
            _statement(
                1,
                "Operating Income",
                "us-gaap:OperatingIncomeLoss",
                1_250_000_000,
                4,
                1,
                calculated=True,
            ),
            segment,
        ],
    )
    out = normalized.run(data).filter(
        ~pl.col("is_duplicate"), pl.col("kpi") == "operating_income"
    )
    assert out.sort("member").select("member", "value", "source").rows() == [
        ("", Decimal(1_250_000_000), "statement"),
        ("Data Center", Decimal(444_000_000), "extracted"),
    ]


def _segment_dimension(
    member, filed, name, axis="us-gaap:StatementBusinessSegmentsAxis"
):
    return {
        "company_id": 1,
        "statement": "Income Statement",
        "normalized_label": "Revenue",
        "axis": axis,
        "member": member,
        "member_label": filed,
        "normalized_axis_label": "us-gaap:StatementBusinessSegmentsAxis",
        "normalized_member_label": name,
        "group_id": member,
        "source": "override",
        "overridden": True,
    }


def test_a_member_as_filed_reads_under_the_statements_name():
    # Moody's: the filings label its segments MIS and MA, an override names
    # them as the statements show them, and a mapping written on the release's
    # row and the model's answers still say MIS.
    mapping = {
        "id": 4,
        "company_id": 1,
        "kpi": "free_cash_flow",
        "row_pattern": "mis free cash flow",
        "axis": "Business Segment",
        "member": "MIS",
        "weight": 1,
    }
    prose = [
        {
            **_guidance(1, "2025-10-21", None, None),
            "kind": "actual",
            "axis": "Business Segment",
            "member": member,
            "fiscal_quarter": 3,
            "value": Decimal(value),
        }
        for member, value in [
            ("MIS", 40),
            ("Moody's Investors Service", 41),
            # Shown under its own label on the statements: kept.
            ("Other", 1),
            # A label as filed that names two members: left alone.
            ("Shared", 2),
        ]
    ]
    data = company(
        filings=CALENDAR_FILINGS,
        source_documents=DOCUMENTS,
        document_cells=[
            _cell(1, 10, "MIS free cash flow", "Q3 2025", 7, fiscal="Q3 2025")
        ],
        kpi_definitions=DEFINITIONS,
        kpi_mappings=[*MAPPINGS, mapping],
        kpi_prose_facts=prose,
        dimension_normalization=[
            _segment_dimension(
                "mco:MoodysInvestorsServiceMember", "MIS", "Moody's Investors Service"
            ),
            _segment_dimension("mco:OtherMember", "Other", "Other"),
            _segment_dimension("mco:AMember", "Shared", "Alpha"),
            _segment_dimension("mco:BMember", "Shared", "Beta"),
        ],
    )
    out = normalized.run(data).filter(pl.col("axis") == "Business Segment")
    assert sorted(out["member"].unique().to_list()) == [
        "Moody's Investors Service",
        "Other",
        "Shared",
    ]
    assert out.filter(pl.col("member") == "Moody's Investors Service").height == 3


def test_a_kpi_named_after_a_segment_reads_its_segment_facts_on_the_company():
    from filings.kpis.stages.facts import accepted_facts

    # Moody's "MIS Rated Issuance Growth": accepted on the segment, by its
    # filed name or the statements' one, before the extractor moved such
    # figures to the company.
    definition = {
        "company_id": 1,
        "kpi": "free_cash_flow",
        "label": "MIS Free Cash Flow",
        "category": "non_gaap",
        "unit": "usd",
        "aggregation": "flow",
    }
    prose = [
        {**_guidance(i, "2025-10-21", None, None), "axis": axis, "member": member}
        for i, (axis, member) in enumerate(
            [
                ("Business Segment", "MIS"),
                ("Business Segment", "Moody's Investors Service"),
                ("Business Segment", "Other"),
                ("", ""),
            ],
            start=1,
        )
    ]
    data = company(
        filings=CALENDAR_FILINGS,
        kpi_definitions=[*DEFINITIONS, definition],
        kpi_prose_facts=prose,
        dimension_normalization=[
            _segment_dimension(
                "mco:MoodysInvestorsServiceMember", "MIS", "Moody's Investors Service"
            ),
            _segment_dimension("mco:OtherMember", "Other", "Other"),
        ],
    )
    out = accepted_facts(data).sort("id")
    assert list(zip(out["axis"], out["member"])) == [
        ("", ""),
        ("", ""),
        ("Business Segment", "Other"),
        ("", ""),
    ]


def test_a_document_stating_one_guidance_twice_is_one_issue():
    # One release states it under the segment's heading and in its outlook,
    # and a KPI named after the segment reads both on the company.
    same = {"source_url": "https://ir.example.com/1.pdf"}
    data = _data(
        [_flow(1, 11, "Q4", 25, "Q4 2025", 3)],
        extracted=[
            {**_guidance(1, "2025-07-20", Decimal(20), Decimal(24)), **same},
            {**_guidance(2, "2025-07-20", Decimal(20), Decimal(24)), **same},
            # The prior range beside the raised one stays an issue of its own.
            {**_guidance(3, "2025-07-20", Decimal(18), Decimal(22)), **same},
        ],
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    data.put("quarterly_kpis", periods.run_quarterly(data))
    out = guidance.run(data).sort("low")
    assert out["low"].to_list() == [18, 20]


def test_a_segment_name_of_the_companys_own_words_does_not_move_its_facts():
    from filings.kpis.stages.facts import accepted_facts

    # S&P Global files its Ratings segment as "S&P": a KPI about S&P indices
    # does not name that segment.
    definition = {
        "company_id": 1,
        "kpi": "free_cash_flow",
        "label": "ETF Assets Linked to S&P Indices",
        "category": "operating",
        "unit": "usd",
        "aggregation": "flow",
    }
    prose = [
        {**_guidance(1, "2025-10-21", None, None), "axis": "Business Segment"}
        | {"member": "Ratings"}
    ]
    data = company(
        filings=CALENDAR_FILINGS,
        companies=[{"id": 1, "name": "S&P Global Inc.", "industry": None}],
        kpi_definitions=[*DEFINITIONS, definition],
        kpi_prose_facts=prose,
        dimension_normalization=[
            _segment_dimension("spgi:RatingsMember", "S&P", "Ratings")
        ],
    )
    out = accepted_facts(data)
    assert list(zip(out["axis"], out["member"])) == [("Business Segment", "Ratings")]


def _flow_member(id, year, quarter, member, value, months=3):
    return {
        **_actual(id, "free_cash_flow", year, quarter, Decimal(value)),
        "axis": "Product",
        "member": member,
        "period_months": months,
    }


def test_a_flow_year_totals_its_own_printed_split_before_its_quarters():
    # Walmart's fiscal 2009: net sales and membership income every quarter,
    # their total printed in 2024-2025 only, and the year's own release
    # printing the year's split at less than its quarters as first printed.
    facts, n = [], 0
    for year in (2023, 2024, 2025):
        for q in (1, 2, 3, 4):
            n += 2
            facts += [
                _flow_member(n, year, q, "Net sales", 100 + q),
                _flow_member(n + 1, year, q, "Membership", 10),
            ]
            if year >= 2024:
                facts.append(
                    {
                        **_actual(
                            1000 + n, "free_cash_flow", year, q, Decimal(110 + q)
                        ),
                        "period_months": 3,
                    }
                )
    facts += [
        _flow_member(500, 2023, 4, "Net sales", 405, months=12),
        _flow_member(501, 2023, 4, "Membership", 39, months=12),
    ]
    data = _data([], extracted=facts)
    data.put("kpi_facts_normalized", normalized.run(data))
    data.put("quarterly_kpis", periods.run_quarterly(data))
    years = periods.run_yearly(data).filter(pl.col("axis") == "")
    year = years.filter(pl.col("fiscal_year") == 2023).row(0, named=True)
    # 405 + 39, not the quarters' 111 + 112 + 113 + 114 = 450.
    assert year["value"] == Decimal(444)
    assert year["source_type"] == "calculated"
    assert year["source_quote"].startswith("= Membership 39 (")
    # A year that prints no split still sums its quarters.
    assert years.filter(pl.col("fiscal_year") == 2024)["value"].to_list() == [
        Decimal(450)
    ]


def _split_row(year, quarter, member, value, quote=None, source="table"):
    return {
        "company_id": 1,
        "kpi": "free_cash_flow",
        "label": "Free Cash Flow",
        "category": "non_gaap",
        "unit": "usd",
        "axis": "Product" if member else "",
        "member": member,
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "value": Decimal(value),
        "source": source,
        "source_type": "reported",
        "document_id": 1,
        "source_url": f"https://ir.example.com/{year}q{quarter}.htm",
        "source_quote": quote or f"{member or 'Total'} | Q{quarter} | {value}",
        "period_end": None,
    }


def test_a_total_from_a_split_with_a_reprinted_member_is_a_reprint():
    # Four quarters print the total beside A and B; 2023 Q1 prints A alone,
    # and B only as a later 10-Q's comparative.
    rows = []
    for q in (1, 2, 3, 4):
        rows += [
            _split_row(2024, q, "A", 10 + q),
            _split_row(2024, q, "B", 5),
            _split_row(2024, q, "", 15 + q),
        ]
    rows += [
        _split_row(2023, 1, "A", 9),
        _split_row(
            2023,
            1,
            "B",
            4,
            quote="B | 3 months | 4, as reprinted in the 10-Q filed 2024-05-01",
            source="company_facts",
        ),
    ]
    (total,) = periods.totals_from_splits(rows, {"free_cash_flow": "flow"})
    assert total["value"] == Decimal(13)
    assert total["source_quote"].endswith(", as reprinted in the 10-Q filed 2024-05-01")


def test_a_trailing_twelve_months_row_is_read_only_by_a_mapping_that_names_them():
    """Tesla's "Net income attributable to common stockholders – TTM (GAAP)"
    sits under a quarter's column; the global net income mapping does not
    take it, and Amazon's "Free cash flow -- TTM" mapping does."""
    quarterly = {
        "id": 3,
        "kpi": "net_income",
        "row_pattern": "net income( attributable to common stockholders)?.*",
    }
    trailing = {
        "id": 7,
        "kpi": "free_cash_flow_ttm",
        "row_pattern": "free cash flow ?(—|--) ?ttm",
    }
    blocker = {"id": 9, "kpi": normalized.IGNORE, "row_pattern": ".*"}
    rows = [
        {**m, "path_pattern": None, "document_type": None}
        for m in (quarterly, trailing, blocker)
    ]
    found = normalized.matching_mappings(
        rows,
        "Net income attributable to common stockholders – TTM (GAAP)",
        "",
        "release",
    )
    assert [m["id"] for m in found] == [9]
    found = normalized.matching_mappings(rows, "Free cash flow -- TTM", "", "release")
    assert [m["id"] for m in found] == [7, 9]
    found = normalized.matching_mappings(
        rows, "Net income attributable to common stockholders (GAAP)", "", "release"
    )
    assert [m["id"] for m in found] == [3, 9]


def test_a_sixteen_week_fourth_quarter_is_the_quarter():
    """Four months (16 or 17 weeks) closing the year are its fourth quarter;
    four months closing another quarter are no quarter."""
    cal = _calendar(NVIDIA_FILINGS)
    assert resolve(cal, date(2026, 1, 25), 4, None, stock=False) == (
        2026,
        4,
        3,
        date(2026, 1, 25),
    )
    assert resolve(cal, date(2025, 10, 26), 4, None, stock=False) == (
        2026,
        3,
        4,
        date(2025, 10, 26),
    )


def test_a_pdf_table_is_read_only_by_a_mapping_that_names_its_document_type():
    """A supplement's PDF tables mostly repeat an exhibit EDGAR holds as
    HTML; a company opts in where the PDF is the only copy (Visa's
    operational performance data from fiscal 2018)."""
    rows = [
        {
            "id": 1,
            "kpi": "cards",
            "row_pattern": "visa inc\\.?",
            "path_pattern": None,
            "document_type": None,
        },
        {
            "id": 2,
            "kpi": "cards",
            "row_pattern": "visa inc\\.?",
            "path_pattern": None,
            "document_type": "supplement",
        },
    ]
    found = normalized.matching_mappings(rows, "Visa Inc.", "", "supplement", True)
    assert [m["id"] for m in found] == [2]
    found = normalized.matching_mappings(rows, "Visa Inc.", "", "supplement")
    assert [m["id"] for m in found] == [1, 2]


DIVIDENDS = [
    *DEFINITIONS,
    {
        "company_id": 0,
        "kpi": "dividends_per_share",
        "label": "Dividends Declared per Share",
        "category": "operating",
        "unit": "usd_per_share",
        "aggregation": "flow",
    },
]
DIVIDEND_MAPPINGS = [
    *MAPPINGS,
    {
        "id": 4,
        "company_id": 0,
        "kpi": "dividends_per_share",
        "row_pattern": "cash dividends declared per share",
        "weight": 1,
    },
]


def _dividends(year_value):
    """Apple's fiscal 2020 on a calendar year: three quarters and the nine
    months filed before its 4-for-1 split, and the year as the 10-K filed
    after it tagged it."""

    def cell(id, doc, header, value, fiscal, months):
        label = "Cash dividends declared per share"
        return _cell(
            id, doc, label, header, Decimal(value), fiscal=fiscal, months=months
        )

    data = _data(
        [
            cell(1, 10, "Q1", "0.77", "Q1 2025", 3),
            cell(2, 10, "Q2", "0.77", "Q2 2025", 3),
            cell(3, 10, "Q3", "0.82", "Q3 2025", 3),
            cell(4, 10, "9M", "2.36", "Q3 2025", 9),
            cell(5, 11, "FY", year_value, "FY 2025", 12),
        ]
    )
    data.put("kpi_definitions", frame("kpi_definitions", DIVIDENDS))
    data.put("kpi_mappings", frame("kpi_mappings", DIVIDEND_MAPPINGS))
    data.put("kpi_facts_normalized", normalized.run(data))
    quarterly = periods.run_quarterly(data)
    data.put("quarterly_kpis", quarterly)
    return quarterly, periods.run_yearly(data)


def test_a_dividend_per_share_derives_its_fourth_quarter_from_the_year():
    quarterly, yearly = _dividends("3.18")
    assert dict(quarterly.select("fiscal_quarter", "value").rows())[4] == Decimal(
        "0.82"
    )
    assert yearly["value"].to_list() == [Decimal("3.18")]


def test_a_per_share_quarter_is_never_derived_below_zero():
    # 0.795 less 2.36: the year on the new share count, the nine months on
    # the old. The year stays as filed and the quarter is left out.
    quarterly, yearly = _dividends("0.795")
    assert quarterly["fiscal_quarter"].to_list() == [1, 2, 3]
    assert (yearly["value"].to_list(), yearly["source_type"].to_list()) == (
        [Decimal("0.795")],
        ["reported"],
    )


def test_a_per_share_quarter_derived_at_zero_between_two_prints_is_left_out():
    # A 2-for-1 split between the first quarter's filing and the half
    # year's: 0.10 for the half year on the new count less 0.10 on the old.
    def cell(id, doc, header, value, fiscal, months):
        label = "Cash dividends declared per share"
        return _cell(
            id, doc, label, header, Decimal(value), fiscal=fiscal, months=months
        )

    data = _data(
        [
            cell(1, 10, "Q1", "0.10", "Q1 2025", 3),
            cell(2, 11, "6M", "0.10", "Q2 2025", 6),
            cell(3, 10, "Q3", "0.05", "Q3 2025", 3),
        ]
    )
    data.put("kpi_definitions", frame("kpi_definitions", DIVIDENDS))
    data.put("kpi_mappings", frame("kpi_mappings", DIVIDEND_MAPPINGS))
    data.put("kpi_facts_normalized", normalized.run(data))
    quarterly = periods.run_quarterly(data)
    assert quarterly["fiscal_quarter"].to_list() == [1, 3]


def test_a_release_beats_a_same_day_transcript_unless_it_rounds_its_figure():
    # tsla C4: Meta's call says "approximately" where the release prints the
    # count. A release figure that is the call's rounded (S&P Global's "$2.6
    # trillion" beside "$2,601 billion") yields to the finer print.
    transcript = {
        "id": 12,
        "document_type": "transcript",
        "published_date": "2026-01-20",
        "url": "https://ir.example.com/call.pdf",
        "source": "ir",
        "content_type": "pdf",
        "sha256": "c",
        "size": 1,
        "is_image_only": False,
    }

    def fact(id, url, value):
        return {
            **_guidance(id, "2026-01-20", None, None),
            "kind": "actual",
            "value": Decimal(value),
            "source_url": url,
            "quote": "Free cash flow was",
        }

    def winner(release, call):
        data = company(
            filings=CALENDAR_FILINGS,
            source_documents=DOCUMENTS + [transcript],
            document_cells=[],
            kpi_definitions=DEFINITIONS,
            kpi_mappings=MAPPINGS,
            # The call's fact has the lower id, which would rank it first.
            kpi_prose_facts=[
                fact(1, "https://ir.example.com/call.pdf", call),
                fact(2, "https://sec.gov/q4.htm", release),
            ],
        )
        out = normalized.run(data).filter(~pl.col("is_duplicate"))
        return out.select("value", "source_url").row(0)

    assert winner(3_360_000_000, 3_400_000_000) == (
        Decimal(3_360_000_000),
        "https://sec.gov/q4.htm",
    )
    assert winner(2_600_000_000, 2_601_000_000) == (
        Decimal(2_601_000_000),
        "https://ir.example.com/call.pdf",
    )
    # Not a rounding of the call's figure: the release stays first.
    assert winner(1_600_000_000, 1_500_000_000)[1] == "https://sec.gov/q4.htm"


def _q3_fact(value):
    """Prose from the third quarter's release stating its free cash flow."""
    return {
        **_guidance(1, "2025-10-21", None, None),
        "kind": "actual",
        "fiscal_quarter": 3,
        "value": Decimal(value),
        "source_url": "https://sec.gov/q3.htm",
        "quote": "Free cash flow was",
    }


def _q3_winner(cells, extracted=()):
    """The third quarter's free cash flow kept, beside a fourth quarter the
    next release prints, which makes that release a later document."""
    q4 = _cell(99, 11, "Free cash flow", "Q4'25", 140, fiscal="Q4 2025", scale=1e6)
    out = normalized.run(_data([*cells, q4], extracted)).filter(
        ~pl.col("is_duplicate"), pl.col("fiscal_quarter") == 3
    )
    return out.select("value", "source", "source_url").row(0)


def test_a_period_s_own_document_beats_a_later_reprint_of_any_rank():
    # 12co D6 A: ASML's Q1 2003 release states a backlog of EUR 870 million
    # in prose; a 2004 table reprints 889, which had won as a table.
    reprint = _cell(1, 11, "Free cash flow", "Q3'25", 125, fiscal="Q3 2025", scale=1e6)
    assert _q3_winner([reprint], [_q3_fact(120_000_000)]) == (
        Decimal(120_000_000),
        "extracted",
        "https://sec.gov/q3.htm",
    )
    # With no print of its own, the reprint is the period's figure.
    assert _q3_winner([reprint])[0] == Decimal(125_000_000)
    # A table dated a day before the calendar's quarter end, where prose of
    # the same release is placed, is as much the period's own (ASML's
    # quarters end on a Sunday: "Sep 29, 2019" beside Q3's September 30).
    dated = _cell(
        2,
        10,
        "Free cash flow",
        "Three months ended | Sep 29, 2025",
        148,
        end="2025-09-29",
        months=3,
        scale=1e6,
    )
    assert _q3_winner([dated], [_q3_fact(154_000_000)])[:2] == (
        Decimal(148_000_000),
        "table",
    )


def test_a_print_yields_to_a_finer_print_it_rounds_whatever_its_rank_or_date():
    # 12co D5 B: Netflix's letter prints 94.36 million paid memberships,
    # its 10-Q filed later 94.363.
    def cell(id, doc, printed):
        return _cell(
            id,
            doc,
            "Free cash flow",
            "Q3'25",
            Decimal(printed),
            fiscal="Q3 2025",
            scale=1e6,
        )

    assert _q3_winner([cell(1, 10, "94.36"), cell(2, 11, "94.363")])[0] == Decimal(
        94_363_000
    )
    # A table's finer print beats the period's own prose, which rounds it.
    assert _q3_winner([cell(2, 11, "94.363")], [_q3_fact(94_400_000)])[:2] == (
        Decimal(94_363_000),
        "table",
    )
    # A workbook's stored float is no print: AMD's 44.9349903179732%.
    assert _q3_winner([cell(1, 10, "94.36"), cell(2, 11, "94.3634903")])[0] == Decimal(
        94_360_000
    )
    # "4,000" in millions is exact to the million: Microsoft's next release
    # reprinting the half year as 4,026 restated it, and the first stays.
    assert _q3_winner([cell(1, 10, "4000"), cell(2, 11, "4026")])[0] == Decimal(
        4_000_000_000
    )


def test_a_cell_s_unit_is_its_printed_last_digit():
    assert normalized._unit(Decimal(4e9), 0, 1e6) == Decimal(1e6)
    assert normalized._unit(Decimal("94363000"), 3, 1e6) == Decimal(1000)
    assert normalized._unit(Decimal(4e9)) == Decimal(1e9)
    assert not normalized._rounds_to(
        Decimal(4_026e6), Decimal(4e9), Decimal(1e6), Decimal(1e6)
    )


def test_a_figure_rounds_to_its_last_printed_digit():
    assert normalized._rounds_to(Decimal("0.3"), Decimal(0))
    assert normalized._rounds_to(Decimal("2601e9"), Decimal("2.6e12"))
    assert not normalized._rounds_to(Decimal("15"), Decimal("16"))
    assert not normalized._rounds_to(Decimal("2.6e12"), Decimal("2601e9"))
    # Trailing zeros are digits printed: 20% is no rounding of 15%, nor
    # $3 billion of $2.5 billion.
    assert not normalized._rounds_to(Decimal("15"), Decimal("20"))
    assert not normalized._rounds_to(Decimal("2.5e9"), Decimal("3e9"))
    # A single digit is rounded to itself.
    assert normalized._rounds_to(Decimal("8.7"), Decimal("9"))
    # Half up: Moody's 10-Q states 42.5% growth where its release says 43%.
    assert normalized._rounds_to(Decimal("42.5"), Decimal("43"))
    # A print of no more digits is no finer: Netflix's 2003 loss of $0.10 a
    # share, halved by its 2004 split, rounds back to it by coincidence.
    assert not normalized._rounds_to(Decimal("-0.05"), Decimal("-0.1"))


def test_a_split_adds_up_within_half_a_rounding_unit_per_part():
    """Netflix's letters print net additions to 0.01 million: US 0.90 and
    International 2.37 beside a total of 3.28, which misses by 0.01 million,
    more than 0.1% of the total and within half a unit per part."""
    m = Decimal(1_000_000)
    assert periods._adds_up(
        [Decimal("0.90") * m, Decimal("2.37") * m], Decimal("3.28") * m
    )
    assert not periods._adds_up(
        [Decimal("0.90") * m, Decimal("2.37") * m], Decimal("3.30") * m
    )
    # A member printed finer by a 10-Q, beside the letter's: 0.90 + 2.374
    # misses 3.28 by 0.006 million, within the letter's rounding.
    assert periods._adds_up(
        [Decimal("0.90") * m, Decimal("2.374") * m], Decimal("3.28") * m
    )
    # A member left out is no rounding: the cap is 1% of the total.
    assert not periods._adds_up([Decimal(900), Decimal(2300)], Decimal(3300))


def test_a_split_rounded_to_the_hundredth_fills_the_quarters_without_a_total():
    rows = []
    for q, (a, b, t) in enumerate(
        [
            ("0.90", "2.37", "3.28"),
            ("1.12", "2.40", "3.53"),
            ("0.16", "3.41", "3.56"),
            ("2.06", "2.53", "4.58"),
        ],
        start=1,
    ):
        m = Decimal(1_000_000)
        rows += [
            _split_row(2015, q, "A", Decimal(a) * m),
            _split_row(2015, q, "B", Decimal(b) * m),
            _split_row(2015, q, "", Decimal(t) * m),
        ]
    rows += [
        _split_row(2016, 1, "A", Decimal(2_230_000)),
        _split_row(2016, 1, "B", Decimal(4_510_000)),
    ]
    (total,) = periods.totals_from_splits(rows, {"free_cash_flow": "flow"})
    assert (total["fiscal_year"], total["value"]) == (2016, Decimal(6_740_000))


def test_a_missing_middle_quarter_is_the_nine_months_less_the_others():
    """Netflix's 2002 releases print each quarter and the nine months; no
    table of its second quarter is read."""
    data = _data(
        [
            _flow(1, 10, "Q1", 10, "Q1 2025", 3),
            _flow(2, 10, "Q3", 20, "Q3 2025", 3),
            _flow(3, 10, "9M", 45, "Q3 2025", 9),
        ]
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    rows = {r["fiscal_quarter"]: r for r in periods.run_quarterly(data).to_dicts()}
    assert {q: r["value"] for q, r in rows.items()} == {1: 10, 2: 15, 3: 20}
    assert rows[2]["source_type"] == "calculated"
    assert rows[2]["source_quote"].startswith("= 9M Q3 2025 = 45")
    # The quarter ends on its own day, not the nine months'.
    assert rows[2]["period_end"] != rows[3]["period_end"]


def test_a_missing_quarter_is_not_the_year_less_three_quarters():
    """The year less three quarters would mix a calculated fourth quarter or
    a reprint into the quarter; only a half year or nine months is read."""
    data = _data(
        [
            _flow(1, 10, "Q2", 20, "Q2 2025", 3),
            _flow(2, 10, "Q3", 30, "Q3 2025", 3),
            _flow(3, 10, "Q4", 40, "Q4 2025", 3),
            _flow(4, 10, "FY", 100, "FY 2025", 12),
        ]
    )
    data.put("kpi_facts_normalized", normalized.run(data))
    rows = {r["fiscal_quarter"]: r for r in periods.run_quarterly(data).to_dicts()}
    assert 1 not in rows


def test_a_bound_margin_without_statement_lines_is_its_line_over_revenue():
    defs = pl.DataFrame(
        [
            {
                "company_id": 0,
                "kpi": "revenue",
                "label": "Revenue",
                "category": "anchor",
                "unit": "usd",
                "statement": "Income Statement",
                "statement_label": "Revenue",
            },
            {
                "company_id": 0,
                "kpi": "gross_profit",
                "label": "Gross Profit",
                "category": "operating",
                "unit": "usd",
                "statement": None,
                "statement_label": None,
            },
            {
                "company_id": 0,
                "kpi": "gross_margin",
                "label": "Gross Margin",
                "category": "operating",
                "unit": "percent",
                "statement": "Income Statement",
                "statement_label": "Gross Profit",
            },
            {
                "company_id": 0,
                "kpi": "operating_income",
                "label": "Operating Income",
                "category": "anchor",
                "unit": "usd",
                "statement": "Income Statement",
                "statement_label": "Operating Income",
            },
            {
                "company_id": 0,
                "kpi": "operating_margin",
                "label": "Operating Margin",
                "category": "operating",
                "unit": "percent",
                "statement": "Income Statement",
                "statement_label": "Operating Income",
            },
            {
                "company_id": 0,
                "kpi": "income_tax",
                "label": "Income Tax",
                "category": "operating",
                "unit": "usd",
                "statement": "Income Statement",
                "statement_label": "Income Tax Expense (Benefit)",
            },
            {
                "company_id": 0,
                "kpi": "effective_tax_rate",
                "label": "Effective Tax Rate",
                "category": "operating",
                "unit": "percent",
                "statement": "Income Statement",
                "statement_label": "Income Tax Expense (Benefit)",
            },
        ]
    )
    margins = periods.bound_margins(defs)
    assert margins == {
        "gross_margin": "gross_profit",
        "operating_margin": "operating_income",
    }

    def row(kpi, value, quarter=1, label=None):
        return {
            "company_id": 1,
            "kpi": kpi,
            "label": label or kpi,
            "category": "x",
            "unit": "usd",
            "axis": "",
            "member": "",
            "value": Decimal(value),
            "fiscal_year": 2005,
            "fiscal_quarter": quarter,
            "source": "table",
            "source_type": "reported",
            "document_id": 1,
            "source_url": f"https://ir.example.com/{kpi}{quarter}.htm",
            "source_quote": f"{kpi} | Q{quarter} | {value}",
            "period_end": None,
        }

    labels = {
        k: {"kpi": k, "label": k, "category": "operating", "unit": "percent"}
        for k in margins
    }
    rows = [
        row("revenue", 400),
        row("gross_profit", 100),
        row("operating_income", 50),
        row("operating_margin", 12, quarter=1),  # printed: kept
        row("revenue", 0, quarter=2),
        row("gross_profit", 5, quarter=2),
    ]
    rows[3]["unit"] = "percent"
    (margin,) = periods.margins_from_series(rows, margins, labels)
    assert (margin["kpi"], margin["value"], margin["source_type"]) == (
        "gross_margin",
        Decimal("25.00"),
        "calculated",
    )
    assert margin["source_quote"].startswith(
        "= gross_profit 100 (https://ir.example.com/"
    )


TAX_RATE = {
    "company_id": 0,
    "kpi": "effective_tax_rate",
    "label": "Effective Tax Rate",
    "category": "operating",
    "unit": "percent",
    "aggregation": "rate",
    "statement": "Income Statement",
    "statement_label": "Income Tax Expense (Benefit)",
}


def _tax_lines(quarter, filing, tax, pretax, **more):
    """A quarter's provision, under a filer's own caption, and income
    before it, under its global label."""
    return [
        {
            "id": quarter * 10 + 1,
            "normalized_label": "Provision for (benefit from) income taxes",
            "concept": "us-gaap:IncomeTaxExpenseBenefit",
            "fiscal_year": 2025,
            "fiscal_quarter": quarter,
            "filing_id": filing,
            "value": tax,
            **more,
        },
        {
            "id": quarter * 10 + 2,
            "normalized_label": "Income Before Tax from Continuing Operations",
            "concept": "us-gaap:IncomeLossFromContinuingOperationsBeforeIncomeTaxesMinorityInterestAndIncomeLossFromEquityMethodInvestments",
            "fiscal_year": 2025,
            "fiscal_quarter": quarter,
            "filing_id": filing,
            "value": pretax,
            **more,
        },
    ]


def test_the_effective_tax_rate_fills_only_the_quarters_no_document_prints():
    """Uber's releases print no fourth quarter's tax rate before 2024: the
    provision over income before tax fills it, and a printed rate keeps its
    slot even where the division gives another figure."""
    printed = _cell(1, 10, "GAAP effective tax rate", "Q3'25", 14, fiscal="Q3 2025")
    printed["unit"] = "percent"
    data = _data([printed])
    data.put("filings", frame("filings", LINKED_FILINGS))
    data.put("kpi_definitions", frame("kpi_definitions", [*DEFINITIONS, TAX_RATE]))
    data.put(
        "kpi_mappings",
        frame(
            "kpi_mappings",
            [
                *MAPPINGS,
                {
                    "id": 30,
                    "company_id": 0,
                    "kpi": "effective_tax_rate",
                    "row_pattern": "gaap effective tax rate",
                    "weight": 1,
                },
            ],
        ),
    )
    data.put(
        "quarterly_financials",
        frame(
            "quarterly_financials",
            [
                # Q2: a loss before tax and a provision, a negative rate.
                *_tax_lines(2, 3, 19, -991),
                # Q3: the release prints 14%; the division gives 14.3%.
                *_tax_lines(3, 4, 65, 455),
            ],
        ),
    )
    out = normalized.run(data).filter(pl.col("kpi") == "effective_tax_rate")
    kept = {
        r["fiscal_quarter"]: (r["value"], r["source"])
        for r in out.filter(~pl.col("is_duplicate")).iter_rows(named=True)
    }
    assert kept == {2: (Decimal("-1.92"), "statement"), 3: (Decimal(14), "table")}
    q2 = out.filter(pl.col("fiscal_quarter") == 2).row(0, named=True)
    assert q2["source_type"] == "calculated"
    assert q2["source_quote"].startswith(
        "us-gaap:IncomeTaxExpenseBenefit | 10-Q Q2 2025"
    )
    assert q2["source_quote"].endswith(" = -1.92%")
    # The division stays beside the print, a duplicate.
    assert out.filter(pl.col("fiscal_quarter") == 3)["is_duplicate"].to_list() == [
        False,
        True,
    ]


def test_a_hedged_figure_yields_to_an_exact_print_on_its_side():
    # Visa's call: "We have over 2.1 billion cards outstanding", where its
    # supplement, a quarter late, counts 2,188 million.
    def fact(value, quote):
        return {**_q3_fact(value), "quote": quote}

    def cell(id, printed, doc=11):
        return _cell(
            id, doc, "Free cash flow", "Q3'25", printed, fiscal="Q3 2025", scale=1e6
        )

    over = fact(2_100_000_000, "Free cash flow was over $2.1 billion.")
    assert _q3_winner([cell(1, 2188)], [over])[:2] == (Decimal(2_188_000_000), "table")
    # A floor is no bound on a smaller figure, nor 5% off an estimate.
    assert _q3_winner([cell(1, 2050)], [over])[0] == Decimal(2_100_000_000)
    # A loss "of more than" a figure is a floor on its size.
    loss = fact(-2_000_000_000, "Free cash flow was negative, more than $2 billion.")
    assert _q3_winner([cell(1, -2080)], [loss])[0] == Decimal(-2_080_000_000)
    assert _q3_winner([cell(1, -1950)], [loss])[0] == Decimal(-2_000_000_000)
    # An estimate has no side: an exact amount within 5% replaces it.
    about = fact(367_500_000, "Free cash flow was approximately $367,500,000.")
    assert _q3_winner([cell(1, Decimal("367.656"))], [about])[0] == Decimal(367_656_000)
    assert _q3_winner([cell(1, 420)], [about])[0] == Decimal(367_500_000)
    # An estimated rate yields only to the period's own documents: a later
    # document's rate within 5% is as often a restatement.
    rates = [
        {**d, "unit": "percent"} if d["kpi"] == "free_cash_flow" else d
        for d in DEFINITIONS
    ]

    def rate_winner(doc):
        rate = {
            **cell(1, 59, doc=doc),
            "unit": "percent",
            "scale": 1,
            "raw_text": "59%",
        }
        q4 = {
            **_cell(99, 11, "Free cash flow", "Q4'25", 40, fiscal="Q4 2025"),
            "unit": "percent",
            "raw_text": "40%",
        }
        approx = {
            **fact(61, "Free cash flow grew approximately 61%."),
            "value": Decimal(61),
        }
        data = company(
            filings=CALENDAR_FILINGS,
            source_documents=DOCUMENTS,
            document_cells=[rate, q4],
            kpi_definitions=rates,
            kpi_mappings=MAPPINGS,
            kpi_prose_facts=[approx],
        )
        out = normalized.run(data).filter(
            ~pl.col("is_duplicate"), pl.col("fiscal_quarter") == 3
        )
        return out.select("value", "source").row(0)

    assert rate_winner(11) == (Decimal(61), "extracted")
    assert rate_winner(10) == (Decimal(59), "table")
    # A plain figure, or a hedge on another of the sentence's figures, stays.
    plain = fact(120_000_000, "Free cash flow was $120 million, up over 2024.")
    assert _q3_winner([cell(1, 125)], [plain])[0] == Decimal(120_000_000)
    assert normalized._hedge("grew 12% over 2012", Decimal(12)) is None
    assert normalized._hedge("more than 8,400 retail units", Decimal(8400)) == "floor"
    assert normalized._hedge("nearly 30%", Decimal(30)) == "ceiling"
    # A figure printed to its last digit is exact, hedged or not.
    assert normalized._hedge("approximately $271.1 million", Decimal("271.1")) is None
    assert normalized._hedge("approximately 17,253 employees", Decimal(17253)) is None


def test_a_cover_fact_is_placed_in_its_filing_s_own_period():
    # Apple's FY2023 10-K counts its shares on October 20, 2023, three weeks
    # after its September 30 year end: the cover's date is no period end,
    # and the filing names the period the count is its balance of.
    def run(year, quarter, day):
        document = {
            "id": 12,
            "document_type": "xbrl",
            "published_date": "2026-01-30",
            "url": "https://sec.gov/12-index.html",
            "source": "xbrl",
            "content_type": "json",
            "sha256": "12",
            "size": 1,
            "is_image_only": False,
            "fiscal_year": year,
            "fiscal_quarter": quarter,
        }
        cell = {
            **_cell(
                1,
                12,
                "dei:EntityCommonStockSharesOutstanding",
                f"{day} | shares",
                15_550_061_000,
                end=day,
                months=0,
            ),
            "unit": "count",
        }
        data = _data([cell])
        data.put("source_documents", frame("source_documents", [*DOCUMENTS, document]))
        data.put(
            "kpi_mappings",
            frame(
                "kpi_mappings",
                [
                    *MAPPINGS,
                    {
                        "id": 9,
                        "company_id": 1,
                        "kpi": "paid_memberships",
                        "row_pattern": "dei:EntityCommonStockSharesOutstanding",
                        "document_type": "xbrl",
                        "weight": 1,
                    },
                ],
            ),
        )
        out = normalized.run(data).filter(~pl.col("is_duplicate"))
        return out.select(
            "fiscal_year", "fiscal_quarter", "period_end", "value", "source_quote"
        ).row(0)

    year, quarter, end, value, quote = run(2025, 3, "2025-10-20")
    assert (year, quarter, end, value) == (
        2025,
        3,
        date(2025, 9, 30),
        Decimal(15_550_061_000),
    )
    # The quote keeps the day the count was taken.
    assert "2025-10-20" in quote
    # A 10-K's cover is its year end's.
    assert run(2025, 4, "2026-01-25")[:3] == (2025, 4, date(2025, 12, 31))
