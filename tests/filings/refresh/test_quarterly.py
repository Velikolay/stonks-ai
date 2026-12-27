"""Quarterly derivation: YTD differencing, Q4, backfill, restatement, rewrites."""

from __future__ import annotations

from decimal import Decimal
from typing import Any, Iterable, Optional

import polars as pl

from filings.refresh.stages import quarterly, yearly

from .builders import company

D = Decimal
QUARTER_ENDS = {1: "03-31", 2: "06-30", 3: "09-30", 4: "12-31"}


def filings(*years: int) -> list[dict]:
    """A 10-Q per quarter and a 10-K per year; ids are ``year * 10 + quarter``."""
    out = []
    for year in years:
        for q, end in QUARTER_ENDS.items():
            out.append(
                {
                    "id": year * 10 + q,
                    "filing_entity_id": 1,
                    "registry": "SEC",
                    "number": f"{year}-{q}",
                    "form_type": "10-K" if q == 4 else "10-Q",
                    "filing_date": f"{year + (q == 4)}-{'02-15' if q == 4 else '11-01' if q == 3 else end}",
                    "fiscal_period_end": f"{year}-{end}",
                    "fiscal_year": year,
                    "fiscal_quarter": q,
                }
            )
    return out


def row(
    id: int,
    year: int,
    quarter: int,
    value: Optional[int],
    period: Optional[str] = "YTD",
    filed_in: Optional[tuple[int, int]] = None,
    **extra: Any,
) -> dict:
    """A normalized row for ``year``/``quarter``, filed in its own period by default."""
    fy, fq = filed_in or (year, quarter)
    filing = fy * 10 + fq
    return {
        "id": id,
        "filing_id": filing,
        "fiscal_filing_id": year * 10 + quarter,
        "form_type": "10-K" if fq == 4 else "10-Q",
        "concept": extra.pop("concept", "us-gaap:Revenues"),
        "label": "Revenue",
        "normalized_label": extra.pop("normalized_label", "Revenue"),
        "value": value,
        "period_end": f"{year}-{QUARTER_ENDS[quarter]}",
        "period": period,
        **extra,
    }


def series(frame: pl.DataFrame, label: str = "Revenue") -> list[tuple]:
    rows = frame.filter((pl.col("normalized_label") == label) & ~pl.col("is_abstract"))
    return (
        rows.sort("period_end")
        .select(pl.col("period_end").cast(pl.String), "value", "source_type")
        .rows()
    )


def test_ytd_reduces_to_quarters_and_q4_is_the_remainder() -> None:
    """Filings tag the three-month column as a quarter, later ones as YTD."""
    data = company(
        filings=filings(2023),
        financial_facts_normalized=[
            row(1, 2023, 1, 100, period="Q"),
            row(2, 2023, 2, 250),
            row(3, 2023, 3, 400),
            row(4, 2023, 4, 600),
        ],
    )
    assert series(quarterly.run(data)) == [
        ("2023-03-31", D(100), "10-Q"),
        ("2023-06-30", D(150), "10-Q"),
        ("2023-09-30", D(150), "10-Q"),
        ("2023-12-31", D(200), "calculated"),
    ]


def test_published_quarters_beside_their_ytd_use_the_nine_months_for_q4() -> None:
    data = company(
        filings=filings(2023),
        financial_facts_normalized=[
            row(1, 2023, 1, 100, period="Q"),
            row(2, 2023, 2, 150, period="Q"),
            row(3, 2023, 3, 150, period="Q"),
            row(13, 2023, 3, 400, is_duplicate=True),
            row(4, 2023, 4, 640),
        ],
    )
    assert series(quarterly.run(data))[-1] == ("2023-12-31", D(240), "calculated")


def test_no_q4_without_the_first_three_quarters() -> None:
    """A member tagged only in Q1 and the 10-K is left without a Q4."""
    member = {"axis": "Geographical", "member": "Japan"}
    data = company(
        filings=filings(2023),
        financial_facts_normalized=[
            row(1, 2023, 1, 10, **member),
            row(4, 2023, 4, 90, **member),
        ],
    )
    out = quarterly.run(data)
    assert out.filter(pl.col("source_type") == "calculated").is_empty()


def test_balance_sheet_lines_pass_through_from_the_10k() -> None:
    bs = {
        "statement": "Balance Sheet",
        "concept": "us-gaap:Assets",
        "normalized_label": "Total Assets",
    }
    data = company(
        filings=filings(2023),
        financial_facts_normalized=[
            row(1, 2023, 1, 500, period=None, **bs),
            row(4, 2023, 4, 800, period=None, **bs),
        ],
    )
    assert series(quarterly.run(data), "Total Assets") == [
        ("2023-03-31", D(500), "10-Q"),
        ("2023-12-31", D(800), "10-K"),
    ]


def test_opening_ytd_reduces_with_next_years_comparative() -> None:
    """A series that starts at a six-month YTD is not shown, unless next year's
    filing prints the missing quarter as a comparative."""
    data = company(
        filings=filings(2023, 2024),
        financial_facts_normalized=[
            row(2, 2023, 2, 250),
            row(
                21,
                2024,
                1,
                120,
                comparative_value=100,
                comparative_period_end="2023-03-31",
            ),
        ],
    )
    values = dict((p, v) for p, v, _ in series(quarterly.run(data)))
    assert values["2023-06-30"] == D(150)
    assert "2023-03-31" not in values


def test_overshooting_quarters_move_onto_next_years_comparatives() -> None:
    """Own Q1-Q3 sum past the 10-K by more than 5%; the comparatives fit."""
    data = company(
        filings=filings(2023, 2024),
        financial_facts_normalized=[
            row(1, 2023, 1, 400, period="Q"),
            row(2, 2023, 2, 400, period="Q"),
            row(3, 2023, 3, 400, period="Q"),
            row(4, 2023, 4, 1000),
            *(
                row(
                    20 + q,
                    2024,
                    q,
                    300,
                    period="Q",
                    comparative_value=200,
                    comparative_period_end=f"2023-{QUARTER_ENDS[q]}",
                )
                for q in (1, 2, 3)
            ),
        ],
    )
    values = {
        p: (v, s) for p, v, s in series(quarterly.run(data)) if p.startswith("2023")
    }
    assert values["2023-03-31"] == (D(200), "calculated")
    assert values["2023-12-31"] == (D(400), "calculated")


def test_members_follow_a_moved_year_onto_the_reprint_that_adds_up() -> None:
    """The line's 2023 quarters move onto 2024's comparatives; so do its segments.

    The filed segments include a business the 10-K later discontinued (Old,
    200 a quarter). Next year's 10-Qs reprint each 2023 quarter without it,
    A 120 + B 80 = 200, the restated line, so those members replace the
    filed ones, and Q4 is the 10-K's members less the three restated quarters.
    """
    seg = {"axis": "Segment"}
    rows = [
        row(1, 2023, 1, 400, period="Q"),
        row(2, 2023, 2, 400, period="Q"),
        row(3, 2023, 3, 400, period="Q"),
        row(4, 2023, 4, 1000),
        row(5, 2023, 4, 600, member="A", **seg),
        row(6, 2023, 4, 400, member="B", **seg),
    ]
    for q in (1, 2, 3):
        end = f"2023-{QUARTER_ENDS[q]}"
        rows += [
            row(10 + q, 2023, q, 120, period="Q", member="A", **seg),
            row(20 + q, 2023, q, 80, period="Q", member="B", **seg),
            row(30 + q, 2023, q, 200, period="Q", member="Old", **seg),
            row(
                40 + q,
                2024,
                q,
                300,
                period="Q",
                comparative_value=200,
                comparative_period_end=end,
            ),
            row(
                50 + q,
                2023,
                q,
                120,
                period="Q",
                member="A",
                filed_in=(2024, q),
                is_duplicate=True,
                **seg,
            ),
            row(
                60 + q,
                2023,
                q,
                80,
                period="Q",
                member="B",
                filed_in=(2024, q),
                is_duplicate=True,
                **seg,
            ),
        ]
    data = company(filings=filings(2023, 2024), financial_facts_normalized=rows)
    out = quarterly.run(data).filter(pl.col("axis") == "Segment")
    got = {
        (r["member"], str(r["period_end"])): r["value"]
        for r in out.iter_rows(named=True)
        if str(r["period_end"]).startswith("2023")
    }
    # The member the reprint dropped keeps its filed figure and shows none.
    assert got[("Old", "2023-03-31")] is None
    filed = {
        (r["member"], str(r["period_end"])): r["original_value"]
        for r in out.iter_rows(named=True)
    }
    assert filed[("Old", "2023-03-31")] == D(200)
    assert filed[("A", "2023-06-30")] == D(120)
    # Q4 as filed is the 10-K's members less the filed quarters, as shown.
    assert filed[("A", "2023-12-31")] == D(600 - 360)
    assert got[("A", "2023-06-30")] == D(120)
    assert got[("B", "2023-09-30")] == D(80)
    assert got[("A", "2023-12-31")] == D(600 - 360)
    assert got[("B", "2023-12-31")] == D(400 - 240)
    # A member reprinted at the figure filed is not restated.
    later = {
        (r["member"], str(r["period_end"])): r["restated_value"]
        for r in out.iter_rows(named=True)
    }
    assert later[("A", "2023-06-30")] is None
    assert later[("A", "2023-12-31")] is None


def _moved_year(**extra: Any):
    """2023 filed at 400 a quarter; 2024's 10-Qs reprint 200 and the 10-K is 1,000."""
    return company(
        filings=filings(2023, 2024),
        financial_facts_normalized=[
            row(1, 2023, 1, 400, period="Q"),
            row(2, 2023, 2, 400, period="Q"),
            row(3, 2023, 3, 400, period="Q"),
            row(4, 2023, 4, 1000),
            *(
                row(
                    20 + q,
                    2024,
                    q,
                    300,
                    period="Q",
                    comparative_value=200,
                    comparative_period_end=f"2023-{QUARTER_ENDS[q]}",
                )
                for q in (1, 2, 3)
            ),
        ],
        **extra,
    )


def _bases(out: pl.DataFrame, year: str = "2023") -> dict[str, tuple]:
    rows = out.filter(~pl.col("is_abstract")).sort("period_end")
    return {
        str(r["period_end"]): (
            r["value"],
            r["original_value"],
            r["restated_value"],
            r["filing_id"],
            r["original_filing_id"],
            r["restated_filing_id"],
        )
        for r in rows.iter_rows(named=True)
        if str(r["period_end"]).startswith(year)
    }


def test_a_moved_quarter_keeps_the_figure_filed_and_names_both_filings() -> None:
    """The restated quarter is shown, sourced to next year's 10-Q that printed it.

    Q4 as filed is the 10-K less the quarters as filed, the figure the table
    held before the year moved.
    """
    got = _bases(quarterly.run(_moved_year()))
    assert got["2023-03-31"] == (D(200), D(400), D(200), 20241, 20231, 20241)
    assert got["2023-09-30"] == (D(200), D(400), D(200), 20243, 20233, 20243)
    assert got["2023-12-31"] == (D(400), D(-200), D(400), 20234, 20234, 20234)


def test_a_quarter_that_stays_as_filed_keeps_the_later_print_beside_it() -> None:
    """Next year's 10-Qs print 2023 otherwise but the year does not move.

    The 10-K a year later restated the year too, so nothing shows that this
    10-K stood on the comparatives' basis: the quarters stay as filed, with
    the later figure in ``restated_value``.
    """
    got = _bases(quarterly.run(_year_reprinted_and_not_moved()))
    assert got["2023-03-31"] == (D(100), D(100), D(90), 20231, 20231, 20241)
    assert got["2023-12-31"] == (D(100), D(100), None, 20234, 20234, None)


#: Three cash flow lines: the total, a line the next 10-Qs restated and one
#: they carved out of it. Per line: concept, the 2023 10-Qs' years to date
#: (None: not printed), the 2023 10-K, the 2024 10-Qs' reprints of 2023 and
#: the 2024 10-Qs' own years to date.
_CARVED_LINES = {
    "Operating Cash Flow": (
        "us-gaap:NetCashProvidedByUsedInOperatingActivities",
        (500, 1000, 1500),
        2000,
        (500, 1000, 1500),
        (600, 1200, 1800),
    ),
    "Depreciation and amortization": (
        "us-gaap:OtherDepreciationAndAmortization",
        (80, 160, 240),
        85,
        (20, 40, 60),
        (21, 42, 63),
    ),
    "Amortization of intangibles": (
        "us-gaap:AmortizationOfIntangibleAssets",
        None,
        245,
        (60, 120, 180),
        (61, 122, 183),
    ),
}


def _carved_year():
    """AMD's 2024 at a small scale: the 2023 10-Qs print depreciation and
    amortization at 80 a quarter with the amortization inside; the 10-K
    prints 85 of depreciation and 245 of amortization apart; the 2024
    10-Qs reprint 2023's quarters at 20 and 60, and the 2024 10-K the year."""
    facts = []
    for n, (label, (concept, filed, annual, reprints, own)) in enumerate(
        _CARVED_LINES.items()
    ):

        def fact(year: int, quarter: int, value: int, **extra: Any) -> dict:
            filing = year * 10 + quarter
            return row(
                (n + 1) * 100000 + filing,
                year,
                quarter,
                value,
                period="Q" if quarter == 1 else "YTD",
                statement="Cash Flow Statement",
                concept=concept,
                label=label,
                normalized_label=label,
                parent_id=None if n == 0 else 100000 + filing,
                **extra,
            )

        for q, value in enumerate(filed or (), start=1):
            facts.append(fact(2023, q, value))
        facts.append(fact(2023, 4, annual))
        for q, (value, reprint) in enumerate(zip(own, reprints), start=1):
            facts.append(
                fact(
                    2024,
                    q,
                    value,
                    comparative_value=reprint,
                    comparative_period_end=f"2023-{QUARTER_ENDS[q]}",
                )
            )
        facts.append(
            fact(
                2024,
                4,
                own[2] + 30,
                comparative_value=annual,
                comparative_period_end="2023-12-31",
            )
        )
    return company(filings=filings(2023, 2024), financial_facts_normalized=facts)


def test_a_line_next_years_10qs_carve_out_follows_the_line_it_left() -> None:
    """Depreciation moves onto 2024's reprints and the amortization they
    carved out of it follows: its reprints restated, zero as filed, so the
    two lines' Q4 add up to the same 90 on either basis."""
    out = quarterly.run(_carved_year())
    amortization = _bases(
        out.filter(pl.col("normalized_label") == "Amortization of intangibles")
    )
    depreciation = _bases(
        out.filter(pl.col("normalized_label") == "Depreciation and amortization")
    )
    assert amortization["2023-03-31"][:3] == (D(60), D(0), D(60))
    assert amortization["2023-09-30"][:5] == (D(60), D(0), D(60), 20243, 20233)
    assert amortization["2023-12-31"][:3] == (D(65), D(245), D(65))
    assert depreciation["2023-03-31"][:3] == (D(20), D(80), D(20))
    assert depreciation["2023-12-31"][:3] == (D(25), D(-155), D(25))
    # The total was reprinted unchanged and stays as filed.
    total = _bases(out.filter(pl.col("normalized_label") == "Operating Cash Flow"))
    assert [v[0] for v in total.values()] == [D(500)] * 4


def _year_reprinted_and_not_moved(**extra: Any):
    """2023 filed at 100 a quarter; 2024's 10-Qs reprint 90, its 10-K 360."""
    return company(
        filings=filings(2023, 2024),
        financial_facts_normalized=[
            row(1, 2023, 1, 100, period="Q"),
            row(2, 2023, 2, 100, period="Q"),
            row(3, 2023, 3, 100, period="Q"),
            row(4, 2023, 4, 400),
            *(
                row(
                    20 + q,
                    2024,
                    q,
                    300,
                    period="Q",
                    comparative_value=90,
                    comparative_period_end=f"2023-{QUARTER_ENDS[q]}",
                )
                for q in (1, 2, 3)
            ),
            row(
                24,
                2024,
                4,
                1200,
                comparative_value=360,
                comparative_period_end="2023-12-31",
            ),
        ],
        **extra,
    )


def test_a_rewrite_to_the_later_print_shows_it_and_keeps_the_figure_filed() -> None:
    """Setting a quarter to what next year's 10-Q printed picks that basis."""
    pick = {
        "id": 1,
        "statement": "Income Statement",
        "normalized_label": "Revenue",
        "axis": "",
        "member": "",
        "period_end": "2023-03-31",
        "granularity": "quarterly",
        "action": "set",
        "value": 90,
    }
    got = _bases(
        quarterly.run(_year_reprinted_and_not_moved(financial_rewrites=[pick]))
    )
    assert got["2023-03-31"] == (D(90), D(100), D(90), 20241, 20231, 20241)
    assert got["2023-06-30"] == (D(100), D(100), D(90), 20232, 20232, 20242)


def test_a_rewrite_edits_the_basis_shown() -> None:
    """Setting a restated quarter leaves the figure filed; one as filed, edits it."""

    def edit(period_end: str, value: int) -> dict:
        return {
            "id": int(value),
            "statement": "Income Statement",
            "normalized_label": "Revenue",
            "axis": "",
            "member": "",
            "period_end": period_end,
            "granularity": "quarterly",
            "action": "set",
            "value": value,
        }

    got = _bases(
        quarterly.run(
            _moved_year(
                financial_rewrites=[edit("2023-03-31", 210), edit("2024-03-31", 310)]
            )
        ),
        year="202",
    )
    assert got["2023-03-31"][:3] == (D(210), D(400), D(210))
    assert got["2024-03-31"][:3] == (D(310), D(310), None)


def test_a_member_added_to_a_restated_quarter_is_on_the_restated_basis() -> None:
    """The line's quarter shows the restated figure, so the new member does too."""
    add = {
        "id": 1,
        "statement": "Income Statement",
        "normalized_label": "Revenue",
        "axis": "Segment",
        "member": "Other",
        "period_end": "2023-03-31",
        "granularity": "quarterly",
        "action": "add",
        "value": 5,
    }
    out = quarterly.run(_moved_year(financial_rewrites=[add]))
    (added,) = out.filter(pl.col("member") == "Other").iter_rows(named=True)
    assert (added["value"], added["original_value"]) == (D(5), None)
    assert (added["restated_value"], added["restated_filing_id"]) == (D(5), 20241)


def test_quarterly_rewrites_delete_set_and_add() -> None:
    member = {"axis": "Geographical"}
    data = company(
        filings=filings(2023),
        financial_facts_normalized=[
            row(1, 2023, 1, 70, period="Q", member="US", **member),
            row(2, 2023, 1, 30, period="Q", member="Other", **member),
        ],
        financial_rewrites=[
            {
                "id": 1,
                "statement": "Income Statement",
                "normalized_label": "Revenue",
                "axis": "Geographical",
                "member": "Other",
                "period_end": "2023-03-31",
                "granularity": "quarterly",
                "action": "delete",
            },
            {
                "id": 2,
                "statement": "Income Statement",
                "normalized_label": "Revenue",
                "axis": "Geographical",
                "member": "US",
                "period_end": "2023-03-31",
                "granularity": "quarterly",
                "action": "set",
                "value": 71,
            },
            {
                "id": 3,
                "statement": "Income Statement",
                "normalized_label": "Revenue",
                "axis": "Geographical",
                "member": "Japan",
                "period_end": "2023-03-31",
                "granularity": "quarterly",
                "action": "add",
                "value": 5,
            },
        ],
    )
    out = quarterly.run(data)
    assert sorted(out.select("member", "value", "source_type").rows()) == [
        ("Japan", D(5), "calculated"),
        ("US", D(71), "calculated"),
    ]


def test_yearly_layer_keeps_annual_rows_in_their_fiscal_year() -> None:
    data = company(
        filings=filings(2022, 2023),
        financial_facts_normalized=[
            row(1, 2023, 4, 600),
            # 2022 printed as a comparative column of the 2023 10-K.
            row(2, 2022, 4, 500, filed_in=(2023, 4)),
        ],
    )
    out = yearly.run(data).sort("period_end")
    assert out.select("fiscal_year", "value").rows() == [(2022, D(500)), (2023, D(600))]


def test_a_year_keeps_the_figure_the_next_annual_report_reprinted() -> None:
    """The year shown stays as filed; the reprint is kept where it differs.

    A member's earlier year is a row of the later report that dedup hid, a
    line's the comparative beside the later year. A reprint within rounding
    of the figure filed, or the same amount with the other sign, restates
    nothing.
    """
    geo = {"axis": "Geographical"}
    data = company(
        filings=filings(2022, 2023),
        financial_facts_normalized=[
            row(1, 2022, 4, 500),
            row(2, 2022, 4, 300, member="US", **geo),
            row(3, 2022, 4, 200, member="Other", **geo),
            row(4, 2022, 4, 40, normalized_label="Taxes"),
            row(
                10,
                2023,
                4,
                600,
                comparative_value=480,
                comparative_period_end="2022-12-31",
            ),
            row(
                11,
                2023,
                4,
                50,
                normalized_label="Taxes",
                comparative_value=-40,
                comparative_period_end="2022-12-31",
            ),
            row(
                12,
                2022,
                4,
                280,
                member="US",
                filed_in=(2023, 4),
                is_duplicate=True,
                **geo,
            ),
            row(
                13,
                2022,
                4,
                200,
                member="Other",
                filed_in=(2023, 4),
                is_duplicate=True,
                **geo,
            ),
        ],
    )
    out = yearly.run(data).filter(pl.col("fiscal_year") == 2022)
    got = {
        (r["normalized_label"], r["member"]): (
            r["value"],
            r["original_value"],
            r["restated_value"],
            r["restated_filing_id"],
        )
        for r in out.iter_rows(named=True)
    }
    assert got == {
        ("Revenue", ""): (D(500), D(500), D(480), 20234),
        ("Revenue", "US"): (D(300), D(300), D(280), 20234),
        ("Revenue", "Other"): (D(200), D(200), None, None),
        ("Taxes", ""): (D(40), D(40), None, None),
    }


def _amendment_filing(id: int, filed: str) -> dict:
    return {
        "id": id,
        "filing_entity_id": 1,
        "registry": "SEC",
        "number": f"2023-{id}",
        "form_type": "10-K/A",
        "filing_date": filed,
        "fiscal_period_end": "2023-12-31",
        "fiscal_year": 2023,
        "fiscal_quarter": 4,
    }


def _amended_year(amended: int, facts: Iterable[dict] = (), **extra: Any):
    """2023's 10-Qs file 100 a quarter and the 10-K 400; a 10-K/A files ``amended``.

    The 10-K/A (id 20235) wins dedup, as amendments do. ``facts`` adds rows.
    """
    return company(
        filings=[*filings(2023), _amendment_filing(20235, "2024-04-30")],
        financial_facts_normalized=[
            row(1, 2023, 1, 100, period="Q"),
            row(2, 2023, 2, 100, period="Q"),
            row(3, 2023, 3, 100, period="Q"),
            row(4, 2023, 4, 400, is_duplicate=True),
            {
                **row(5, 2023, 4, amended),
                "filing_id": 20235,
                "form_type": "10-K/A",
            },
            *facts,
        ],
        **extra,
    )


def test_q4_of_a_year_an_amendment_restated_subtracts_from_the_original_10k() -> None:
    """The quarters were filed beside the 10-K, not its amendment.

    Apple's fiscal 2009 10-K/A applied new revenue rules to the year (42,905
    million against 36,537); the 10-K less the nine months its 10-Qs filed,
    9,870, is the fourth quarter Apple reported, where the amendment less
    them gave 16,238. The year itself stays the amendment's.
    """
    data = _amended_year(520)
    assert series(quarterly.run(data))[-1] == ("2023-12-31", D(100), "calculated")
    year = yearly.run(data).filter(~pl.col("is_abstract"))
    assert year["value"].to_list() == [D(520)]


def test_an_amendment_that_restated_nothing_is_the_year_q4_subtracts_from() -> None:
    """An amendment within rounding of the 10-K changes no basis."""
    data = _amended_year(400)
    assert series(quarterly.run(data))[-1] == ("2023-12-31", D(100), "calculated")


def _amended(id: int, value: int, filing_id: int = 20235, **extra: Any) -> dict:
    return {
        **row(id, 2023, 4, value, **extra),
        "filing_id": filing_id,
        "form_type": "10-K/A",
    }


def _other_income(
    id: int, concept: str = "us-gaap:OtherNonoperatingIncome"
) -> list[dict]:
    return [
        row(
            id + q,
            2023,
            q,
            10,
            period="Q",
            normalized_label="Other income",
            concept=concept,
        )
        for q in (1, 2, 3)
    ]


def test_a_line_only_the_restating_amendment_prints_keeps_its_q4() -> None:
    """Only slots the original 10-K also prints go back to it."""
    data = _amended_year(
        520, [*_other_income(10), _amended(20, 50, normalized_label="Other income")]
    )
    result = quarterly.run(data)
    assert series(result)[-1] == ("2023-12-31", D(100), "calculated")
    assert series(result, "Other income")[-1] == ("2023-12-31", D(20), "calculated")


def test_a_line_the_amendment_tags_with_another_concept_is_still_its_twin() -> None:
    """Dedup's slot is the label, not the concept."""
    data = _amended_year(
        520,
        [
            *_other_income(10),
            row(14, 2023, 4, 40, normalized_label="Other income", is_duplicate=True),
            _amended(
                20, 90, normalized_label="Other income", concept="us-gaap:OtherIncome"
            ),
        ],
    )
    assert series(quarterly.run(data), "Other income")[-1] == (
        "2023-12-31",
        D(10),
        "calculated",
    )


def test_with_two_restating_amendments_the_original_takes_the_winners_place() -> None:
    """An earlier amendment that lost dedup does not hide the original, in either order."""
    amendments = [
        _amendment_filing(20235, "2024-04-30"),
        _amendment_filing(20236, "2024-06-30"),
    ]
    for loser, winner in ((20235, 20236), (20236, 20235)):
        data = company(
            filings=[*filings(2023), *amendments],
            financial_facts_normalized=[
                row(1, 2023, 1, 100, period="Q"),
                row(2, 2023, 2, 100, period="Q"),
                row(3, 2023, 3, 100, period="Q"),
                row(4, 2023, 4, 400, is_duplicate=True),
                _amended(5, 520, filing_id=loser, is_duplicate=True),
                _amended(6, 530, filing_id=winner),
            ],
        )
        assert series(quarterly.run(data))[-1] == ("2023-12-31", D(100), "calculated")


def _eps_year(*splits: tuple[str, int]):
    """Tesla's 2022 diluted EPS: Q1 2.86 and Q2 1.95 filed before a split, Q3 0.95 after."""
    eps = {
        "concept": "us-gaap:EarningsPerShareDiluted",
        "normalized_label": "Diluted EPS",
    }
    return company(
        filings=filings(2022),
        financial_facts_normalized=[
            row(1, 2022, 1, D("2.86"), period="Q", **eps),
            row(2, 2022, 2, D("1.95"), period="Q", **eps),
            row(3, 2022, 3, D("0.95"), period="Q", **eps),
            row(4, 2022, 4, D("3.62"), **eps),
        ],
        filing_splits=[
            {
                "company_id": 1,
                "effective_date": day,
                "new_shares": new,
                "old_shares": 1,
                "is_applied": True,
            }
            for day, new in splits
        ],
    )


def test_q4_eps_puts_quarters_filed_before_a_split_on_the_10ks_share_count() -> None:
    """Tesla's 3-for-1 split of August 2022 fell between its Q2 and Q3 10-Qs.

    The 10-K's 3.62 is on the new count, so Q1 and Q2 are divided by three
    before they are subtracted: 3.62 - (0.95 + 0.65 + 0.95) = 1.07, the Q4
    Tesla reported, kept to four places. The quarters stay as filed.
    """
    rows = series(quarterly.run(_eps_year(("2022-08-24", 3))), "Diluted EPS")
    assert [v for _, v, _ in rows[:3]] == [D("2.86"), D("1.95"), D("0.95")]
    assert rows[-1] == ("2022-12-31", D("1.0667"), "calculated")


def test_q4_eps_puts_quarters_filed_before_a_reverse_split_on_the_10ks_count() -> None:
    """A 1-for-10 reverse split between the Q2 and Q3 10-Qs: Q1's -0.30 and
    Q2's -0.20 are -3.00 and -2.00 on the 10-K's count, so Q4 is
    -10.00 - (-3.00 - 2.00 - 2.50) = -2.50. The quarters stay as filed."""
    eps = {
        "concept": "us-gaap:EarningsPerShareDiluted",
        "normalized_label": "Diluted EPS",
    }
    data = company(
        filings=filings(2022),
        financial_facts_normalized=[
            row(1, 2022, 1, D("-0.30"), period="Q", **eps),
            row(2, 2022, 2, D("-0.20"), period="Q", **eps),
            row(3, 2022, 3, D("-2.50"), period="Q", **eps),
            row(4, 2022, 4, D("-10.00"), **eps),
        ],
        filing_splits=[
            {
                "company_id": 1,
                "effective_date": "2022-08-24",
                "new_shares": 1,
                "old_shares": 10,
                "is_applied": True,
            }
        ],
    )
    rows = series(quarterly.run(data), "Diluted EPS")
    assert [v for _, v, _ in rows[:3]] == [D("-0.30"), D("-0.20"), D("-2.50")]
    assert rows[-1][0] == "2022-12-31" and rows[-1][2] == "calculated"
    assert rows[-1][1] == D("-2.5")


def test_q4_eps_of_a_year_mixing_profit_and_loss_is_derived() -> None:
    """Amazon's 2012: 0.28, 0.01 and -0.60 sum past the year's -0.09.

    Quarters of mixed sign can, so the remainder stands: 0.22 against the
    0.21 Amazon reported.
    """
    eps = {
        "concept": "us-gaap:EarningsPerShareDiluted",
        "normalized_label": "Diluted EPS",
    }
    data = company(
        filings=filings(2012),
        financial_facts_normalized=[
            row(1, 2012, 1, D("0.28"), period="Q", **eps),
            row(2, 2012, 2, D("0.01"), period="Q", **eps),
            row(3, 2012, 3, D("-0.60"), period="Q", **eps),
            row(4, 2012, 4, D("-0.09"), **eps),
        ],
    )
    rows = series(quarterly.run(data), "Diluted EPS")
    assert rows[-1] == ("2012-12-31", D("0.22"), "calculated")


def test_q4_eps_subtracts_the_nine_months_the_q3_10q_printed() -> None:
    """Tesla's 2016: its share count grew 17% over the year.

    The quarters (-2.13, -2.09, 0.14) each divide by their own count, so
    the year less them gave -0.60. The Q3 10-Q's nine months divide by one
    count: -4.68 - (-3.94) = -0.74, against the -0.78 Tesla reported.
    """
    eps = {
        "concept": "us-gaap:EarningsPerShareDiluted",
        "normalized_label": "Diluted EPS",
    }
    data = company(
        filings=filings(2016),
        financial_facts_normalized=[
            row(1, 2016, 1, D("-2.13"), period="Q", **eps),
            row(2, 2016, 2, D("-2.09"), period="Q", **eps),
            row(3, 2016, 3, D("0.14"), period="Q", **eps),
            row(5, 2016, 3, D("-3.94"), is_duplicate=True, **eps),
            row(4, 2016, 4, D("-4.68"), **eps),
        ],
    )
    rows = series(quarterly.run(data), "Diluted EPS")
    assert [v for _, v, _ in rows[:3]] == [D("-2.13"), D("-2.09"), D("0.14")]
    assert rows[-1] == ("2016-12-31", D("-0.74"), "calculated")


def test_a_split_after_the_10k_leaves_q4_eps_as_it_was() -> None:
    """Every filing of the year counted the old shares."""
    data = _eps_year(("2023-06-01", 2))
    facts = data.table("financial_facts_normalized").with_columns(
        pl.when(pl.col("id") == 4)
        .then(D("6.40"))
        .otherwise(pl.col("value"))
        .alias("value")
    )
    data.put("financial_facts_normalized", facts)
    rows = series(quarterly.run(data), "Diluted EPS")
    assert rows[-1] == ("2022-12-31", D("0.64"), "calculated")


def test_a_line_whose_10qs_tag_no_per_share_unit_is_still_per_share() -> None:
    """S&P Global's 10-Qs tag dividends per share in ``usd``, its 10-K in
    ``usdPerShare``; a split long before leaves the Q4 as the quarters give it."""
    dividend = {
        "concept": "us-gaap:CommonStockDividendsPerShareDeclared",
        "normalized_label": "Cash Dividends Per Share",
    }
    data = company(
        filings=filings(2022),
        financial_facts_normalized=[
            row(1, 2022, 1, D("0.225"), period="Q", unit="usd", **dividend),
            row(2, 2022, 2, D("0.225"), period="Q", unit="usd", **dividend),
            row(3, 2022, 3, D("0.225"), period="Q", unit="usd", **dividend),
            row(4, 2022, 4, D("0.9"), unit="usdPerShare", **dividend),
        ],
        filing_splits=[
            {
                "company_id": 1,
                "effective_date": "2005-05-17",
                "new_shares": 2,
                "old_shares": 1,
                "is_applied": True,
            }
        ],
    )
    rows = series(quarterly.run(data), "Cash Dividends Per Share")
    assert rows[-1] == ("2022-12-31", D("0.225"), "calculated")


def test_a_per_share_section_header_does_not_make_its_line_per_share() -> None:
    """AMD's "Basic" share count shares its label with an
    ``EarningsPerShareBasicAbstract`` header; a split leaves it alone."""
    shares = {"concept": "x:SharesSold", "normalized_label": "Basic", "unit": "usd"}
    data = company(
        filings=filings(2022),
        financial_facts_normalized=[
            row(1, 2022, 1, 100, period="Q", **shares),
            row(2, 2022, 2, 100, period="Q", **shares),
            row(3, 2022, 3, 100, period="Q", **shares),
            row(4, 2022, 4, 400, **shares),
            row(
                5,
                2022,
                4,
                None,
                concept="us-gaap:EarningsPerShareBasicAbstract",
                normalized_label="Basic",
                is_abstract=True,
            ),
        ],
        filing_splits=[
            {
                "company_id": 1,
                "effective_date": "2022-08-24",
                "new_shares": 3,
                "old_shares": 1,
                "is_applied": True,
            }
        ],
    )
    assert series(quarterly.run(data), "Basic")[-1] == (
        "2022-12-31",
        D(100),
        "calculated",
    )
