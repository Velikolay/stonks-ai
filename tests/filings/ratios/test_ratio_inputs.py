"""The ratio inputs on frames built by hand: which alternative a period
takes, how parts add up, the two bases, the trailing twelve months, and
the day each period's figures were published."""

from __future__ import annotations

import calendar
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
from typing import Any, Optional

import polars as pl
import pytest

from filings.core.inputs import CompanyData
from filings.core.schemas import RATIO_INPUT_SOURCES, RATIO_INPUTS, TABLES
from filings.ratios import inputs
from filings.ratios.inputs import QUARTERLY, TTM, YEAR, YEARLY
from filings.ratios.stages import RATIOS, run_ratio_inputs
from filings.refresh.published import STATEMENT_LINES

COMPANY = 1
IS, BS, CF = "Income Statement", "Balance Sheet", "Cash Flow Statement"


def _end(year: int, quarter: int) -> date:
    month = 3 * quarter
    return date(year, month, calendar.monthrange(year, month)[1])


def _filing_id(year: int, quarter: int) -> int:
    return year * 10 + quarter


def _line(
    concept: str,
    year: int,
    quarter: int,
    value: Optional[str],
    *,
    months: int = 3,
    original: Optional[str] = "same",
    statement: str = IS,
    line: Optional[str] = None,
    unit: str = "usd",
    label: Optional[str] = None,
    filing: Optional[int] = None,
    calculated: bool = False,
    reprint: bool = False,
) -> dict[str, Any]:
    filing_id = filing if filing is not None else _filing_id(year, quarter)
    return {
        "line": line,
        "statement": statement,
        "concept": concept,
        "label": label or concept,
        "unit": unit,
        "value": None if value is None else Decimal(value),
        "original_value": (
            (None if value is None else Decimal(value))
            if original == "same"
            else (None if original is None else Decimal(original))
        ),
        "calculated": calculated,
        "reprint": reprint,
        "filing_id": filing_id,
        "original_filing_id": filing_id,
        "period_end": _end(year, quarter),
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "period_months": months,
    }


def _year(concept: str, year: int, value: str, **kw: Any) -> dict[str, Any]:
    return _line(concept, year, 4, value, months=12, **kw)


def _lines(*rows: dict[str, Any]) -> pl.DataFrame:
    return pl.DataFrame(list(rows), schema=STATEMENT_LINES)


def _filings(years: range) -> pl.DataFrame:
    rows = []
    for year in years:
        for quarter in (1, 2, 3, 4):
            end = _end(year, quarter)
            rows.append(
                {
                    "id": _filing_id(year, quarter),
                    "company_id": COMPANY,
                    "filing_entity_id": 1,
                    "registry": "SEC",
                    "number": str(_filing_id(year, quarter)),
                    "form_type": "10-K" if quarter == 4 else "10-Q",
                    "filing_date": end + timedelta(days=40 if quarter == 4 else 30),
                    "fiscal_period_end": end,
                    "fiscal_year": year,
                    "fiscal_quarter": quarter,
                    "public_url": f"https://sec.example/{_filing_id(year, quarter)}",
                    "is_shell": False,
                }
            )
    return pl.DataFrame(rows, schema=TABLES["filings"].schema)


def _documents(*rows: tuple[int, date, str, str]) -> pl.DataFrame:
    """(id, published, url, document type) of EDGAR 8-K exhibits."""
    return pl.DataFrame(
        [
            {
                "id": id,
                "company_id": COMPANY,
                "source": "edgar",
                "accession": str(id),
                "url": url,
                "form_type": "8-K",
                "document_type": kind,
                "published_date": day,
                "is_image_only": False,
            }
            for id, day, url, kind in rows
        ],
        schema=TABLES["source_documents"].schema,
    )


def _cells(*rows: tuple[int, str, str, Optional[date], Optional[str]]) -> pl.DataFrame:
    """(document id, row label, unit, period end, fiscal label) of
    three-month table cells."""
    return pl.DataFrame(
        [
            {
                "id": n,
                "document_id": document,
                "company_id": COMPANY,
                "row_label": label,
                "column_kind": "period",
                "period_end": end,
                "period_months": 3,
                "fiscal_label": fiscal,
                "unit": unit,
            }
            for n, (document, label, unit, end, fiscal) in enumerate(rows)
        ],
        schema=TABLES["document_cells"].schema,
    )


def _kpis(*rows: tuple[str, int, int, str, Optional[int], str]) -> pl.DataFrame:
    """(kpi, year, quarter, value, document id, url) of quarterly KPIs."""
    return pl.DataFrame(
        [
            {
                "id": n,
                "company_id": COMPANY,
                "kpi": kpi,
                "label": kpi,
                "category": "operating",
                "unit": "usd",
                "axis": "",
                "member": "",
                "value": Decimal(value),
                "period_end": _end(year, quarter),
                "fiscal_year": year,
                "fiscal_quarter": quarter,
                "source": "table",
                "source_type": "reported",
                "document_id": document,
                "source_url": url,
                "source_quote": f"{kpi} | Q{quarter} {year} | {value}",
            }
            for n, (kpi, year, quarter, value, document, url) in enumerate(rows, 1)
        ],
        schema=TABLES["quarterly_kpis"].schema,
    )


class Config:
    """``ratio_input_sources`` rows, numbered in the order they are added."""

    def __init__(self) -> None:
        self.rows: list[dict[str, Any]] = []

    def add(
        self,
        input: str,
        alternative: Optional[int],
        source: str,
        concept: Optional[str] = None,
        *,
        statement: Optional[str] = None,
        weight: Optional[str] = None,
        required: bool = False,
        company: int = 0,
        from_year: Optional[int] = None,
        to_year: Optional[int] = None,
        agrees_with: Optional[str] = None,
        approximate: bool = False,
        note: Optional[str] = None,
    ) -> "Config":
        self.rows.append(
            {
                "id": len(self.rows) + 1,
                "company_id": company,
                "input": input,
                "alternative": alternative,
                "source": source,
                "statement": statement,
                "concept": concept,
                "weight": Decimal(weight) if weight is not None else Decimal(1),
                "required": required,
                "from_year": from_year,
                "to_year": to_year,
                "agrees_with": agrees_with,
                "approximate": approximate,
                "note": note,
            }
        )
        return self

    def frame(self) -> pl.DataFrame:
        return pl.DataFrame(self.rows, schema=RATIO_INPUT_SOURCES.schema)


def _yearly_kpis(*rows: tuple[str, int, str]) -> pl.DataFrame:
    """(kpi, year, value) of yearly KPIs, as a 10-K's tagged facts give them."""
    return pl.DataFrame(
        [
            {
                "id": n,
                "company_id": COMPANY,
                "kpi": kpi,
                "label": kpi,
                "category": "input",
                "unit": "usd",
                "axis": "",
                "member": "",
                "value": Decimal(value),
                "period_end": _end(year, 4),
                "fiscal_year": year,
                "source": "company_facts",
                "source_type": "reported",
                "document_id": None,
                "source_url": f"https://sec.example/{_filing_id(year, 4)}",
                "source_quote": f"{kpi} | FY {year} | {value}",
            }
            for n, (kpi, year, value) in enumerate(rows, 1)
        ],
        schema=TABLES["yearly_kpis"].schema,
    )


def _resolve(
    config: Config,
    lines: pl.DataFrame,
    *,
    kpis: Optional[pl.DataFrame] = None,
    yearly_kpis: Optional[pl.DataFrame] = None,
    documents: Optional[pl.DataFrame] = None,
    years: range = range(2020, 2023),
    splits: tuple[inputs.Split, ...] = (),
) -> dict[str, dict[inputs.Period, inputs.Figure]]:
    return inputs.resolve(
        inputs.sources_of(config.frame(), COMPANY),
        inputs.readers(
            lines,
            kpis if kpis is not None else TABLES["quarterly_kpis"].empty(),
            yearly_kpis if yearly_kpis is not None else TABLES["yearly_kpis"].empty(),
            _filings(years),
            documents if documents is not None else TABLES["source_documents"].empty(),
            inputs.next_quarter_ends(
                [(y, q, _end(y, q)) for y in years for q in (1, 2, 3, 4)]
            ),
        ),
        splits,
    )


def _values(
    figures: dict[inputs.Period, inputs.Figure],
) -> dict[inputs.Period, Decimal]:
    return {p: f.value for p, f in figures.items() if f.value is not None}


def test_a_period_takes_the_first_alternative_that_prints_it():
    config = (
        Config()
        .add(
            "research_development",
            1,
            "statement",
            "us-gaap:ResearchAndDevelopmentExpense",
            statement=IS,
        )
        .add(
            "research_development",
            2,
            "statement",
            "acme:TechnologyExpense",
            statement=IS,
        )
    )
    lines = _lines(
        _line("acme:TechnologyExpense", 2020, 1, "9"),
        _line("acme:TechnologyExpense", 2020, 2, "10"),
        _line("us-gaap:ResearchAndDevelopmentExpense", 2020, 2, "11"),
    )
    found = _resolve(config, lines)["research_development"]
    assert _values(found) == {
        (QUARTERLY, 2020, 1): Decimal(9),
        (QUARTERLY, 2020, 2): Decimal(11),
    }
    assert found[(QUARTERLY, 2020, 1)].alternative == 2
    assert found[(QUARTERLY, 2020, 2)].alternative == 1
    assert found[(QUARTERLY, 2020, 2)].source == "statement"
    assert (
        found[(QUARTERLY, 2020, 2)].concept == "us-gaap:ResearchAndDevelopmentExpense"
    )


def test_parts_add_up_and_a_missing_part_counts_as_zero_unless_required():
    config = (
        Config()
        .add(
            "total_debt", 1, "statement", "us-gaap:LongTermDebtNoncurrent", statement=BS
        )
        .add("total_debt", 1, "statement", "us-gaap:LongTermDebtCurrent", statement=BS)
        .add(
            "depreciation_amortization",
            1,
            "statement",
            "us-gaap:Depreciation",
            statement=CF,
            required=True,
        )
        .add(
            "depreciation_amortization",
            1,
            "statement",
            "us-gaap:AmortizationOfIntangibleAssets",
            statement=CF,
            required=True,
        )
    )
    lines = _lines(
        _line("us-gaap:LongTermDebtNoncurrent", 2020, 1, "900", statement=BS),
        _line("us-gaap:LongTermDebtCurrent", 2020, 1, "100", statement=BS),
        _line("us-gaap:LongTermDebtNoncurrent", 2020, 2, "800", statement=BS),
        _line("us-gaap:Depreciation", 2020, 1, "30", statement=CF),
        _line("us-gaap:AmortizationOfIntangibleAssets", 2020, 1, "5", statement=CF),
        _line("us-gaap:Depreciation", 2020, 2, "31", statement=CF),
    )
    found = _resolve(config, lines)
    debt = found["total_debt"]
    assert _values(debt) == {
        (QUARTERLY, 2020, 1): Decimal(1000),
        (QUARTERLY, 2020, 2): Decimal(800),
    }
    first = debt[(QUARTERLY, 2020, 1)]
    assert first.source == "calculated"
    assert first.source_quote.startswith("= us-gaap:LongTermDebtNoncurrent")
    assert "+ us-gaap:LongTermDebtCurrent" in first.source_quote
    assert "https://sec.example/20201" in first.source_quote
    # The one part printed in Q2 is that print, as it is.
    assert debt[(QUARTERLY, 2020, 2)].source == "statement"
    # Amortization is required: Q2's depreciation alone is no figure.
    assert _values(found["depreciation_amortization"]) == {
        (QUARTERLY, 2020, 1): Decimal(35)
    }


def test_a_weight_subtracts_and_an_input_reads_another():
    config = (
        Config()
        .add("revenue", 1, "line", "revenue")
        .add("cost_of_revenue", 1, "statement", "us-gaap:CostOfRevenue", statement=IS)
        .add("gross_profit", 1, "statement", "us-gaap:GrossProfit", statement=IS)
        .add("gross_profit", 2, "input", "revenue", required=True)
        .add("gross_profit", 2, "input", "cost_of_revenue", weight="-1", required=True)
    )
    lines = _lines(
        _line("us-gaap:Revenues", 2020, 1, "100", line="revenue"),
        _line("us-gaap:Revenues", 2020, 2, "120", line="revenue"),
        _line("us-gaap:CostOfRevenue", 2020, 1, "60"),
        _line("us-gaap:CostOfRevenue", 2020, 2, "70"),
        _line("us-gaap:GrossProfit", 2020, 2, "51"),
    )
    found = _resolve(config, lines)
    gross = found["gross_profit"]
    assert _values(gross) == {
        (QUARTERLY, 2020, 1): Decimal(40),
        (QUARTERLY, 2020, 2): Decimal(51),
    }
    assert gross[(QUARTERLY, 2020, 1)].alternative == 2
    assert " - us-gaap:CostOfRevenue" in gross[(QUARTERLY, 2020, 1)].source_quote


def test_a_condition_of_weight_zero_gives_zero_where_its_line_is_printed():
    config = (
        Config()
        .add("total_assets", 1, "statement", "us-gaap:Assets", statement=BS)
        .add("total_debt", 1, "statement", "us-gaap:LongTermDebt", statement=BS)
        .add(
            "total_debt",
            2,
            "input",
            "total_assets",
            weight="0",
            required=True,
            note="No debt line printed",
        )
    )
    lines = _lines(
        _line("us-gaap:Assets", 2020, 1, "5000", statement=BS),
        _line("us-gaap:Assets", 2020, 2, "5100", statement=BS),
        _line("us-gaap:LongTermDebt", 2020, 2, "700", statement=BS),
    )
    debt = _resolve(config, lines)["total_debt"]
    assert _values(debt) == {
        (QUARTERLY, 2020, 1): Decimal(0),
        (QUARTERLY, 2020, 2): Decimal(700),
    }
    assert debt[(QUARTERLY, 2020, 1)].source_quote == "0: No debt line printed"
    assert debt[(QUARTERLY, 2020, 1)].alternative == 2


def test_company_rows_replace_the_global_ones_and_none_drops_the_input():
    config = (
        Config()
        .add(
            "research_development",
            1,
            "statement",
            "us-gaap:ResearchAndDevelopmentExpense",
            statement=IS,
        )
        .add("inventory", 1, "statement", "us-gaap:InventoryNet", statement=BS)
        .add(
            "interest_expense", 1, "statement", "us-gaap:InterestExpense", statement=IS
        )
        .add(
            "research_development",
            1,
            "statement",
            "acme:TechnologyExpense",
            statement=IS,
            company=COMPANY,
        )
        .add("inventory", None, "none", company=COMPANY, note="Holds no inventory")
        .add(
            "interest_expense",
            1,
            "statement",
            "us-gaap:InterestExpense",
            statement=IS,
            company=2,
        )
    )
    sources = inputs.sources_of(config.frame(), COMPANY)
    assert sorted(sources) == ["interest_expense", "research_development"]
    assert [s.concept for s in sources["research_development"]] == [
        "acme:TechnologyExpense"
    ]
    assert [s.company_id for s in sources["interest_expense"]] == [0]


def test_an_input_no_catalog_has_is_refused():
    config = Config().add("ebitda_margin", 1, "line", "revenue")
    with pytest.raises(KeyError, match="ebitda_margin"):
        inputs.sources_of(config.frame(), COMPANY)


def test_inputs_that_read_each_other_round_a_cycle_are_refused():
    config = (
        Config()
        .add("equity", 1, "input", "equity_incl_nci")
        .add("equity_incl_nci", 1, "input", "equity")
    )
    with pytest.raises(ValueError, match="cycle"):
        inputs.in_order(inputs.sources_of(config.frame(), COMPANY))


def test_an_input_comes_after_the_inputs_it_reads():
    config = (
        Config()
        .add("gross_profit", 1, "input", "revenue")
        .add("revenue", 1, "line", "revenue")
        .add("cost_of_revenue", 1, "input", "gross_profit")
    )
    order = inputs.in_order(inputs.sources_of(config.frame(), COMPANY))
    assert (
        order.index("revenue")
        < order.index("gross_profit")
        < order.index("cost_of_revenue")
    )


def test_a_row_is_read_only_within_its_years():
    config = (
        Config()
        .add(
            "interest_expense",
            1,
            "statement",
            "us-gaap:InterestExpense",
            statement=IS,
            weight="-1",
            to_year=2020,
        )
        .add(
            "interest_expense",
            1,
            "statement",
            "us-gaap:InterestExpense",
            statement=IS,
            from_year=2021,
        )
    )
    lines = _lines(
        _line("us-gaap:InterestExpense", 2020, 1, "-12"),
        _line("us-gaap:InterestExpense", 2021, 1, "13"),
    )
    assert _values(_resolve(config, lines)["interest_expense"]) == {
        (QUARTERLY, 2020, 1): Decimal(12),
        (QUARTERLY, 2021, 1): Decimal(13),
    }


def test_a_tagged_figure_is_read_where_the_statement_prints_no_line_at_its_amount():
    # 2019's balance sheet is in no table: its tag is a 10-Q's comparative,
    # and alone it would be a part of the debt read as the whole.
    config = (
        Config()
        .add(
            "long_term_debt",
            1,
            "statement",
            "us-gaap:LongTermDebtNoncurrent",
            statement=BS,
        )
        .add(
            "long_term_debt",
            1,
            "tagged",
            "tagged_long_term_debt_current",
            statement=BS,
        )
    )
    lines = _lines(
        _year("us-gaap:LongTermDebtNoncurrent", 2020, "900", statement=BS),
        _year("us-gaap:LongTermDebtNoncurrent", 2021, "800", statement=BS),
        # AMD's: the balance sheet prints the current portion as its
        # short-term borrowings, and the notes tag it as the current portion.
        _year("us-gaap:ShortTermBorrowings", 2021, "75", statement=BS),
    )
    tagged = _yearly_kpis(
        ("tagged_long_term_debt_current", 2019, "120"),
        ("tagged_long_term_debt_current", 2020, "100"),
        ("tagged_long_term_debt_current", 2021, "75"),
    )
    debt = _resolve(config, lines, yearly_kpis=tagged)["long_term_debt"]
    assert _values(debt) == {
        (YEARLY, 2020, YEAR): Decimal(1000),
        (YEARLY, 2021, YEAR): Decimal(800),
    }
    assert debt[(YEARLY, 2020, YEAR)].source == "calculated"
    assert debt[(YEARLY, 2021, YEAR)].source == "statement"


def test_a_quarter_short_of_a_material_part_of_a_sum_has_no_sum():
    config = (
        Config()
        .add(
            "long_term_debt",
            1,
            "statement",
            "us-gaap:LongTermDebtNoncurrent",
            statement=BS,
        )
        .add("short_term_debt", 1, "statement", "us-gaap:CommercialPaper", statement=BS)
        .add(
            "finance_lease_liabilities",
            1,
            "statement",
            "us-gaap:FinanceLeaseLiability",
            statement=BS,
        )
        .add("total_assets", 1, "statement", "us-gaap:Assets", statement=BS)
        .add("total_debt", 1, "input", "long_term_debt")
        .add("total_debt", 1, "input", "short_term_debt")
        .add("total_debt", 1, "input", "finance_lease_liabilities")
        .add("total_debt", 2, "input", "total_assets", weight="0", required=True)
    )
    years = [
        _year(concept, year, value, statement=BS)
        for year in (2020, 2021)
        for concept, value in (
            ("us-gaap:LongTermDebtNoncurrent", "800"),
            ("us-gaap:CommercialPaper", "10"),
            ("us-gaap:FinanceLeaseLiability", "200"),
            ("us-gaap:Assets", "5000"),
        )
    ]
    lines = _lines(
        *years,
        # The 10-Q folds the leases into other liabilities: a fifth of the
        # debt, so the quarter has no total.
        _line("us-gaap:LongTermDebtNoncurrent", 2021, 1, "790", statement=BS),
        _line("us-gaap:CommercialPaper", 2021, 1, "10", statement=BS),
        # Commercial paper is 1% of the year ends' debt: the quarter keeps
        # its total without it.
        _line("us-gaap:LongTermDebtNoncurrent", 2021, 2, "780", statement=BS),
        _line("us-gaap:FinanceLeaseLiability", 2021, 2, "190", statement=BS),
        # No block at all: the condition's zero is no total either.
        _line("us-gaap:Assets", 2021, 3, "5000", statement=BS),
        # After the last year end, that year alone says what is material.
        _line("us-gaap:LongTermDebtNoncurrent", 2022, 1, "770", statement=BS),
        _line("us-gaap:CommercialPaper", 2022, 1, "10", statement=BS),
    )
    debt = _resolve(config, lines)["total_debt"]
    assert _values(debt) == {
        (YEARLY, 2020, YEAR): Decimal(1010),
        (YEARLY, 2021, YEAR): Decimal(1010),
        (QUARTERLY, 2021, 2): Decimal(970),
    }


def test_a_part_subtracted_from_a_sum_is_missed_by_its_weight():
    config = (
        Config()
        .add("debt_principal", 1, "statement", "us-gaap:DebtPrincipal", statement=BS)
        .add("debt_discount", 1, "statement", "us-gaap:DebtDiscount", statement=BS)
        .add("debt_principal_net", 1, "input", "debt_principal", required=True)
        .add("debt_principal_net", 1, "input", "debt_discount", weight="-1")
    )
    years = [
        _year(concept, year, value, statement=BS)
        for year in (2020, 2021)
        for concept, value in (
            ("us-gaap:DebtPrincipal", "1000"),
            ("us-gaap:DebtDiscount", "100"),
        )
    ]
    lines = _lines(
        *years,
        # No discount: the principal alone is the year ends' net plus the
        # discount, so the quarter has no net principal.
        _line("us-gaap:DebtPrincipal", 2021, 1, "1000", statement=BS),
        _line("us-gaap:DebtPrincipal", 2021, 2, "1000", statement=BS),
        _line("us-gaap:DebtDiscount", 2021, 2, "98", statement=BS),
    )
    net = _resolve(config, lines)["debt_principal_net"]
    assert _values(net) == {
        (YEARLY, 2020, YEAR): Decimal(900),
        (YEARLY, 2021, YEAR): Decimal(900),
        (QUARTERLY, 2021, 2): Decimal(902),
    }


def _debt_and_leases() -> Config:
    return (
        Config()
        .add(
            "long_term_debt",
            1,
            "statement",
            "us-gaap:LongTermDebtNoncurrent",
            statement=BS,
        )
        .add(
            "finance_lease_liabilities",
            1,
            "statement",
            "us-gaap:FinanceLeaseLiability",
            statement=BS,
        )
        .add("total_debt", 1, "input", "long_term_debt")
        .add("total_debt", 1, "input", "finance_lease_liabilities")
    )


def test_a_quarter_short_on_one_basis_alone_loses_that_basis():
    lines = _lines(
        # The next 10-K restated the leases to a sliver: as shown the
        # quarter lacks nothing material, as first printed it lacks a fifth.
        _year("us-gaap:LongTermDebtNoncurrent", 2021, "800", statement=BS),
        _year(
            "us-gaap:FinanceLeaseLiability", 2021, "10", original="200", statement=BS
        ),
        _line("us-gaap:LongTermDebtNoncurrent", 2021, 1, "800", statement=BS),
    )
    quarter = _resolve(_debt_and_leases(), lines)["total_debt"][(QUARTERLY, 2021, 1)]
    assert quarter.value == Decimal(800)
    assert quarter.original_value is None
    assert quarter.original_alternative is None


def test_a_year_end_known_on_one_basis_is_read_on_the_other():
    lines = _lines(
        # The year before is known only as the next 10-K's comparative, with
        # no leases: the leases came during the year, and the quarter before
        # them lacks nothing, as first printed too.
        _year(
            "us-gaap:LongTermDebtNoncurrent",
            2020,
            "800",
            statement=BS,
            original=None,
            reprint=True,
        ),
        _year("us-gaap:LongTermDebtNoncurrent", 2021, "800", statement=BS),
        _year("us-gaap:FinanceLeaseLiability", 2021, "200", statement=BS),
        _line("us-gaap:LongTermDebtNoncurrent", 2021, 1, "800", statement=BS),
    )
    quarter = _resolve(_debt_and_leases(), lines)["total_debt"][(QUARTERLY, 2021, 1)]
    assert quarter.value == Decimal(800)
    assert quarter.original_value == Decimal(800)


def test_a_flow_quarter_without_a_part_keeps_its_sum():
    config = (
        Config()
        .add("net_income", 1, "statement", "us-gaap:NetIncomeLoss", statement=IS)
        .add(
            "depreciation_amortization",
            1,
            "statement",
            "us-gaap:DepreciationDepletionAndAmortization",
            statement=CF,
        )
        .add("operating_cash_flow", 1, "input", "net_income")
        .add("operating_cash_flow", 1, "input", "depreciation_amortization")
    )
    lines = _lines(
        _year("us-gaap:NetIncomeLoss", 2020, "800"),
        _year(
            "us-gaap:DepreciationDepletionAndAmortization", 2020, "200", statement=CF
        ),
        # A quarter is a fraction of its year, so a part it lacks is none
        # that quarter, not one it folded away.
        _line("us-gaap:NetIncomeLoss", 2021, 1, "200"),
    )
    flow = _resolve(config, lines)["operating_cash_flow"]
    assert flow[(QUARTERLY, 2021, 1)].value == Decimal(200)


def test_an_alternative_that_must_agree_is_taken_where_it_does_and_quarters_follow():
    config = (
        Config()
        .add(
            "long_term_debt",
            1,
            "statement",
            "us-gaap:LongTermDebtNoncurrent",
            statement=BS,
            agrees_with="debt_principal_net",
        )
        .add(
            "long_term_debt",
            1,
            "tagged",
            "tagged_long_term_debt_current",
            statement=BS,
            agrees_with="debt_principal_net",
        )
        .add(
            "long_term_debt",
            2,
            "statement",
            "us-gaap:LongTermDebtNoncurrent",
            statement=BS,
        )
        .add("debt_principal_net", 1, "kpi", "tagged_debt_principal")
    )
    lines = _lines(
        _year("us-gaap:LongTermDebtNoncurrent", 2019, "700", statement=BS),
        _year("us-gaap:LongTermDebtNoncurrent", 2020, "900", statement=BS),
        _year("us-gaap:LongTermDebtNoncurrent", 2021, "990", statement=BS),
        _line("us-gaap:LongTermDebtNoncurrent", 2020, 2, "950", statement=BS),
        _line("us-gaap:LongTermDebtNoncurrent", 2021, 2, "1000", statement=BS),
        _line("us-gaap:LongTermDebtNoncurrent", 2022, 1, "1010", statement=BS),
    )
    years = _yearly_kpis(
        ("tagged_long_term_debt_current", 2019, "100"),
        ("tagged_long_term_debt_current", 2020, "100"),
        ("tagged_long_term_debt_current", 2021, "100"),
        # The maturity table less the discount: 800 is 11% short of 2019's
        # 900, 1,000 and 1,090 agree with 2020's and 2021's.
        ("tagged_debt_principal", 2019, "900"),
        ("tagged_debt_principal", 2020, "1000"),
        ("tagged_debt_principal", 2021, "1095"),
    )
    quarters = _kpis(
        (
            "tagged_long_term_debt_current",
            2020,
            2,
            "100",
            None,
            "https://sec.example/20202",
        ),
        (
            "tagged_long_term_debt_current",
            2021,
            2,
            "100",
            None,
            "https://sec.example/20212",
        ),
        (
            "tagged_long_term_debt_current",
            2022,
            1,
            "100",
            None,
            "https://sec.example/20221",
        ),
    )
    debt = _resolve(
        config, lines, kpis=quarters, yearly_kpis=years, years=range(2019, 2023)
    )["long_term_debt"]
    assert _values(debt) == {
        (YEARLY, 2019, YEAR): Decimal(700),
        (YEARLY, 2020, YEAR): Decimal(1000),
        (YEARLY, 2021, YEAR): Decimal(1090),
        # 2019's year end refused the notes, so the quarter after it does too.
        (QUARTERLY, 2020, 2): Decimal(950),
        (QUARTERLY, 2021, 2): Decimal(1100),
        # After the last year end, the quarter follows that one.
        (QUARTERLY, 2022, 1): Decimal(1110),
    }
    assert {p: f.alternative for p, f in debt.items()} == {
        (YEARLY, 2019, YEAR): 2,
        (YEARLY, 2020, YEAR): 1,
        (YEARLY, 2021, YEAR): 1,
        (QUARTERLY, 2020, 2): 2,
        (QUARTERLY, 2021, 2): 1,
        (QUARTERLY, 2022, 1): 1,
    }


def test_a_none_row_bounded_by_years_drops_the_input_there_beside_the_global_rows():
    config = (
        Config()
        .add(
            "finance_lease_liabilities",
            1,
            "statement",
            "us-gaap:FinanceLeaseLiability",
            statement=BS,
        )
        .add(
            "finance_lease_liabilities",
            None,
            "none",
            company=COMPANY,
            from_year=2021,
            to_year=2021,
            note="Inside long-term debt in 2021",
        )
    )
    sources = inputs.sources_of(config.frame(), COMPANY)
    assert [(s.company_id, s.source) for s in sources["finance_lease_liabilities"]] == [
        (COMPANY, "none"),
        (0, "statement"),
    ]
    lines = _lines(
        *(
            _year("us-gaap:FinanceLeaseLiability", year, str(year - 2010), statement=BS)
            for year in (2020, 2021, 2022)
        )
    )
    assert _values(_resolve(config, lines)["finance_lease_liabilities"]) == {
        (YEARLY, 2020, YEAR): Decimal(10),
        (YEARLY, 2022, YEAR): Decimal(12),
    }


def test_a_magnitude_is_read_without_the_sign_its_filer_gave_it():
    config = Config().add("debt_discount", 1, "kpi", "tagged_debt_discount_net")
    tagged = _yearly_kpis(
        ("tagged_debt_discount_net", 2020, "-118"),
        ("tagged_debt_discount_net", 2021, "156"),
    )
    found = _resolve(config, _lines(), yearly_kpis=tagged)["debt_discount"]
    assert {p: (f.value, f.original_value) for p, f in found.items()} == {
        (YEARLY, 2020, YEAR): (Decimal(118), Decimal(118)),
        (YEARLY, 2021, YEAR): (Decimal(156), Decimal(156)),
    }


def test_each_figure_keeps_both_bases_and_quotes_the_restatement():
    config = Config().add("net_income", 1, "line", "net_income")
    lines = _lines(
        _line(
            "us-gaap:NetIncomeLoss", 2020, 1, "110", original="100", line="net_income"
        ),
        _line("us-gaap:NetIncomeLoss", 2020, 2, "90", original=None, line="net_income"),
    )
    found = _resolve(config, lines)["net_income"]
    first = found[(QUARTERLY, 2020, 1)]
    assert (first.value, first.original_value) == (Decimal(110), Decimal(100))
    assert first.source_quote.startswith("us-gaap:NetIncomeLoss | 10-Q Q1 2020 | 100")
    assert "restated as 110" in first.source_quote
    assert found[(QUARTERLY, 2020, 2)].original_value is None


def _reprint(concept: str, year: int, quarter: int, value: str, **kw: Any) -> dict:
    """A period the statements know only from the next year's 10-Q, which
    published.py gives as first printed with the ``reprint`` flag."""
    return _line(
        concept,
        year,
        quarter,
        value,
        reprint=True,
        filing=_filing_id(year + 1, quarter),
        **kw,
    )


def test_a_reprint_takes_its_first_print_from_the_kpi_the_period_printed():
    # Apple's first quarter of fiscal 2009: 11,880 million as its fiscal
    # 2010 10-Q reprinted it, restated; 10,167 as its release printed it.
    config = (
        Config()
        .add("revenue", 1, "line", "revenue")
        .add("revenue", 2, "kpi", "revenue")
    )
    lines = _lines(
        _reprint("us-gaap:SalesRevenueNet", 2020, 1, "11880", line="revenue"),
        _reprint("us-gaap:SalesRevenueNet", 2020, 2, "9084", line="revenue"),
    )
    kpis = _kpis(("revenue", 2020, 1, "10167", 7, "https://ir.example/q1"))
    documents = _documents((7, date(2020, 4, 22), "https://ir.example/q1", "release"))
    found = _resolve(config, lines, kpis=kpis, documents=documents)["revenue"]

    first = found[(QUARTERLY, 2020, 1)]
    assert (first.value, first.original_value) == (Decimal(11880), Decimal(10167))
    assert (first.source, first.alternative, first.concept) == (
        "statement",
        1,
        "us-gaap:SalesRevenueNet",
    )
    assert (first.original_source, first.original_alternative) == ("kpi", 2)
    assert first.filing_id == _filing_id(2021, 1)
    assert first.original_filing_id is None
    assert (first.source_url, first.printed_on) == (
        "https://ir.example/q1",
        date(2020, 4, 22),
    )
    assert first.source_quote == (
        "revenue | Q1 2020 | 10167; as the statements show it: "
        "us-gaap:SalesRevenueNet | Q1 2020, as reprinted in the 10-Q filed "
        "2021-04-30 | 11,880"
    )

    # No document printed the second quarter: it has no first print.
    second = found[(QUARTERLY, 2020, 2)]
    assert (second.value, second.original_value) == (Decimal(9084), None)
    assert (second.original_source, second.original_alternative) == (None, None)
    assert second.original_filing_id is None
    assert second.printed_on == date(2021, 7, 30)


def test_a_figure_printed_as_first_printed_keeps_both_bases_on_one_alternative():
    config = (
        Config()
        .add("revenue", 1, "line", "revenue")
        .add("revenue", 2, "kpi", "revenue")
    )
    lines = _lines(
        _line("us-gaap:Revenues", 2020, 1, "110", original="100", line="revenue")
    )
    kpis = _kpis(("revenue", 2020, 1, "99", 7, "https://ir.example/q1"))
    figure = _resolve(config, lines, kpis=kpis)["revenue"][(QUARTERLY, 2020, 1)]
    assert (figure.value, figure.original_value) == (Decimal(110), Decimal(100))
    assert (figure.alternative, figure.original_alternative) == (1, 1)
    assert figure.original_source == "statement"


def test_a_kpi_printed_after_the_next_quarter_ended_has_no_first_print():
    # Costco's fourth quarter of fiscal 2009 is read from its fiscal 2010
    # release, a comparative printed a year later: as first printed it is
    # not known, on the statements' basis it is.
    config = (
        Config()
        .add("revenue", 1, "line", "revenue")
        .add("revenue", 2, "kpi", "revenue")
    )
    lines = _lines(
        _reprint("us-gaap:Revenues", 2020, 4, "22378", line="revenue"),
    )
    kpis = _kpis(
        ("revenue", 2020, 4, "22378", 7, "https://ir.example/q4-2021"),
        ("revenue", 2021, 1, "16000", 8, "https://ir.example/q1-2021"),
    )
    documents = _documents(
        (7, date(2021, 4, 1), "https://ir.example/q4-2021", "release"),
        (8, date(2021, 6, 30), "https://ir.example/q1-2021", "release"),
    )
    found = _resolve(config, lines, kpis=kpis, documents=documents)["revenue"]
    fourth = found[(QUARTERLY, 2020, 4)]
    assert (fourth.value, fourth.original_value) == (Decimal(22378), None)
    assert fourth.source == "statement"
    # Published on the last day of the quarter after it: the period's own.
    first = found[(QUARTERLY, 2021, 1)]
    assert (first.value, first.original_value) == (Decimal(16000), Decimal(16000))


def test_a_document_that_names_its_period_is_its_own_whenever_it_came_out():
    # TSMC's 20-F reports on the year and is filed in April, after the next
    # first quarter ended; a document of the next quarter printing this one
    # as a comparative is no first print, however soon it came out.
    config = Config().add("capital_expenditures", 1, "kpi", "capital_expenditures")
    kpis = _kpis(
        ("capital_expenditures", 2020, 4, "30", 7, "https://sec.example/20-f"),
        ("capital_expenditures", 2021, 1, "12", 8, "https://ir.example/q2-deck"),
    )
    documents = _documents(
        (7, date(2021, 4, 20), "https://sec.example/20-f", "mdna"),
        (8, date(2021, 5, 1), "https://ir.example/q2-deck", "deck"),
    ).with_columns(
        pl.Series("fiscal_year", [2020, 2021], dtype=pl.Int32),
        pl.Series("fiscal_quarter", [4, 2], dtype=pl.Int32),
    )
    found = _resolve(config, _lines(), kpis=kpis, documents=documents)[
        "capital_expenditures"
    ]
    assert found[(QUARTERLY, 2020, 4)].original_value == Decimal(30)
    assert found[(QUARTERLY, 2021, 1)].original_value is None


def test_a_kpi_reprint_has_no_first_print():
    config = Config().add("eps_diluted", 1, "kpi", "eps_diluted")
    kpis = _kpis(("eps_diluted", 2020, 1, "0.96", None, "https://sec.example/20211"))
    kpis = kpis.with_columns(pl.lit("reprint").alias("source"))
    figure = _resolve(config, _lines(), kpis=kpis)["eps_diluted"][(QUARTERLY, 2020, 1)]
    assert (figure.value, figure.original_value) == (Decimal("0.96"), None)


def test_a_sum_with_a_reprinted_part_has_no_first_print():
    # The current portion was first printed as the next year's comparative:
    # as first printed the sum is not known, and the condition that a
    # balance sheet prints no debt line does not make it zero.
    config = (
        Config()
        .add(
            "total_debt", 1, "statement", "us-gaap:LongTermDebtNoncurrent", statement=BS
        )
        .add("total_debt", 1, "statement", "us-gaap:LongTermDebtCurrent", statement=BS)
        .add("total_debt", 2, "input", "total_assets", weight="0", required=True)
        .add("total_assets", 1, "statement", "us-gaap:Assets", statement=BS)
    )
    lines = _lines(
        _line("us-gaap:LongTermDebtNoncurrent", 2020, 1, "900", statement=BS),
        _reprint("us-gaap:LongTermDebtCurrent", 2020, 1, "100", statement=BS),
        _line("us-gaap:Assets", 2020, 1, "5000", statement=BS),
    )
    figure = _resolve(config, lines)["total_debt"][(QUARTERLY, 2020, 1)]
    assert (figure.value, figure.original_value) == (Decimal(1000), None)
    assert (figure.alternative, figure.original_alternative) == (1, None)


def test_a_first_print_in_another_currency_is_not_taken():
    config = (
        Config()
        .add("revenue", 1, "line", "revenue")
        .add("revenue", 2, "kpi", "revenue")
    )
    lines = _lines(
        # The company reports in dollars, so its KPIs are in dollars.
        _reprint("us-gaap:Revenues", 2020, 1, "500", line="revenue", unit="eur"),
        _line("us-gaap:Revenues", 2020, 2, "510", line="revenue", unit="usd"),
        _line("us-gaap:Revenues", 2020, 3, "520", line="revenue", unit="usd"),
    )
    kpis = _kpis(("revenue", 2020, 1, "480", 7, "https://ir.example/q1"))
    figure = _resolve(config, lines, kpis=kpis)["revenue"][(QUARTERLY, 2020, 1)]
    assert (figure.value, figure.currency, figure.original_value) == (
        Decimal(500),
        "EUR",
        None,
    )


def test_a_sum_is_on_each_basis_alone():
    config = (
        Config()
        .add(
            "total_debt", 1, "statement", "us-gaap:LongTermDebtNoncurrent", statement=BS
        )
        .add("total_debt", 1, "statement", "us-gaap:LongTermDebtCurrent", statement=BS)
    )
    lines = _lines(
        _line(
            "us-gaap:LongTermDebtNoncurrent",
            2020,
            1,
            "900",
            original="850",
            statement=BS,
        ),
        _line("us-gaap:LongTermDebtCurrent", 2020, 1, "100", statement=BS),
    )
    figure = _resolve(config, lines)["total_debt"][(QUARTERLY, 2020, 1)]
    assert (figure.value, figure.original_value) == (Decimal(1000), Decimal(950))


def test_trailing_twelve_months_sum_four_consecutive_quarters():
    config = Config().add("revenue", 1, "line", "revenue")
    quarters = [
        (2020, 2, "10"),
        (2020, 3, "11"),
        (2020, 4, "12"),
        (2021, 1, "13"),
        (2021, 2, "14"),
    ]
    lines = _lines(
        *(_line("us-gaap:Revenues", y, q, v, line="revenue") for y, q, v in quarters),
        _line("us-gaap:Revenues", 2021, 4, "20", line="revenue"),
    )
    found = _resolve(config, lines)["revenue"]
    ttm = {p: f for p, f in found.items() if p[0] == TTM}
    assert _values(ttm) == {
        (TTM, 2021, 1): Decimal(46),
        (TTM, 2021, 2): Decimal(50),
    }
    figure = ttm[(TTM, 2021, 1)]
    assert figure.source == "calculated"
    assert figure.period_end == date(2021, 3, 31)
    assert figure.source_quote.startswith(
        "= Q2 2020 = 10 (https://sec.example/20202) + Q3 2020 = 11"
    )


def test_trailing_twelve_months_are_none_on_a_basis_a_quarter_lacks():
    config = Config().add("revenue", 1, "line", "revenue")
    lines = _lines(
        _line("us-gaap:Revenues", 2020, 1, "10", line="revenue"),
        _line("us-gaap:Revenues", 2020, 2, "11", original=None, line="revenue"),
        _line("us-gaap:Revenues", 2020, 3, "12", line="revenue"),
        _line("us-gaap:Revenues", 2020, 4, "13", line="revenue"),
    )
    figure = _resolve(config, lines)["revenue"][(TTM, 2020, 4)]
    assert (figure.value, figure.original_value) == (Decimal(46), None)


def test_per_share_figures_add_up_and_share_counts_average_over_twelve_months():
    config = (
        Config()
        .add("eps_diluted", 1, "line", "eps_diluted")
        .add(
            "diluted_shares",
            1,
            "statement",
            "us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding",
            statement=IS,
        )
    )
    lines = _lines(
        *(
            _line(
                "us-gaap:EarningsPerShareDiluted",
                2020,
                q,
                "1.5",
                line="eps_diluted",
                unit="usdPerShare",
            )
            for q in (1, 2, 3, 4)
        ),
        *(
            _line(
                "us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding",
                2020,
                q,
                "1000",
                unit="shares",
            )
            for q in (1, 2, 3, 4)
        ),
    )
    found = _resolve(config, lines)
    assert found["eps_diluted"][(TTM, 2020, 4)].value == Decimal(6)
    shares = found["diluted_shares"][(TTM, 2020, 4)]
    assert shares.value == Decimal(1000)
    assert shares.source_quote.startswith("= (Q1 2020 = 1,000")
    assert shares.source_quote.endswith(") / 4")
    assert found["eps_diluted"][(QUARTERLY, 2020, 1)].currency == "USD"
    assert found["diluted_shares"][(QUARTERLY, 2020, 1)].currency is None


def test_per_share_figures_and_share_counts_are_put_on_todays_share_count():
    """Rule 1 of docs/ratios.md section 5: a 4-for-1 split effective in
    August 2021 divides the EPS printed before it and multiplies the share
    counts, by each print's own day; the trailing twelve months straddling
    it add like to like."""
    config = (
        Config()
        .add("eps_diluted", 1, "line", "eps_diluted")
        .add(
            "diluted_shares",
            1,
            "statement",
            "us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding",
            statement=IS,
        )
    )
    quarters = [(2021, q) for q in (1, 2, 3, 4)]
    eps = {(2021, 1): "4.00", (2021, 2): "4.00", (2021, 3): "1.00", (2021, 4): "1.00"}
    count = {(2021, 1): "100", (2021, 2): "100", (2021, 3): "400", (2021, 4): "400"}
    lines = _lines(
        *(
            _line(
                "us-gaap:EarningsPerShareDiluted",
                y,
                q,
                eps[(y, q)],
                line="eps_diluted",
                unit="usdPerShare",
            )
            for y, q in quarters
        ),
        *(
            _line(
                "us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding",
                y,
                q,
                count[(y, q)],
                unit="shares",
            )
            for y, q in quarters
        ),
    )
    split = inputs.Split(date(2021, 8, 31), 4, 1)
    found = _resolve(config, lines, splits=(split,))
    first = found["eps_diluted"][(QUARTERLY, 2021, 1)]
    assert (first.value, first.original_value) == (Decimal(1), Decimal(1))
    assert "divided by 4/1 (4-for-1 split of 2021-08-31)" in first.source_quote
    # Q3 was filed on October 30, after the split: on the new count already.
    assert found["eps_diluted"][(QUARTERLY, 2021, 3)].value == Decimal(1)
    assert found["eps_diluted"][(TTM, 2021, 4)].value == Decimal(4)
    assert found["diluted_shares"][(QUARTERLY, 2021, 2)].value == Decimal(400)
    assert found["diluted_shares"][(TTM, 2021, 4)].value == Decimal(400)


def test_a_restated_value_is_on_the_share_count_of_the_filing_that_restated_it():
    """The value shown is a later filing's, printed after the split, and
    the first print the period's own, before it: each basis by its day."""
    config = Config().add("eps_diluted", 1, "line", "eps_diluted")
    row = _line(
        "us-gaap:EarningsPerShareDiluted",
        2021,
        1,
        "1.00",
        original="4.00",
        line="eps_diluted",
        unit="usdPerShare",
    )
    row["filing_id"] = _filing_id(2022, 1)
    found = _resolve(
        config, _lines(row), splits=(inputs.Split(date(2021, 8, 31), 4, 1),)
    )
    figure = found["eps_diluted"][(QUARTERLY, 2021, 1)]
    assert (figure.value, figure.original_value) == (Decimal(1), Decimal(1))


def test_an_alternative_marked_approximate_marks_its_figures():
    """An alternative its row marks approximate stands in for a figure the
    company does not state (Walmart's intangible assets, of which it tags
    the indefinite-lived alone), and its figures say so; another
    alternative's do not."""
    config = (
        Config()
        .add(
            "intangibles",
            1,
            "statement",
            "us-gaap:IntangibleAssetsNetExcludingGoodwill",
            statement=BS,
        )
        .add(
            "intangibles",
            2,
            "statement",
            "us-gaap:IndefiniteLivedIntangibleAssetsExcludingGoodwill",
            statement=BS,
            required=True,
            approximate=True,
        )
    )
    lines = _lines(
        _year(
            "us-gaap:IntangibleAssetsNetExcludingGoodwill", 2021, "500", statement=BS
        ),
        _year(
            "us-gaap:IndefiniteLivedIntangibleAssetsExcludingGoodwill",
            2022,
            "430",
            statement=BS,
        ),
    )
    found = _resolve(config, lines)["intangibles"]
    stated, standing_in = found[(YEARLY, 2021, YEAR)], found[(YEARLY, 2022, YEAR)]
    assert (stated.value, stated.approximate) == (Decimal(500), False)
    assert (standing_in.value, standing_in.alternative, standing_in.approximate) == (
        Decimal(430),
        2,
        True,
    )


def test_a_cover_count_by_class_adds_up_and_a_weighted_count_is_approximate():
    """Alphabet's cover tags shares outstanding by class, which a members
    row adds up; where no count at a date is tagged, the weighted basic
    count stands in for it and is marked approximate."""
    config = (
        Config()
        .add(
            "basic_shares",
            1,
            "statement",
            "us-gaap:WeightedAverageNumberOfSharesOutstandingBasic",
            statement=IS,
        )
        .add(
            "shares_outstanding",
            1,
            "members",
            "tagged_shares_outstanding",
            required=True,
        )
        .add("shares_outstanding", 2, "kpi", "tagged_shares_outstanding", required=True)
        .add("shares_outstanding", 3, "input", "basic_shares", required=True)
    )
    lines = _lines(
        *(
            _line(
                "us-gaap:WeightedAverageNumberOfSharesOutstandingBasic",
                2020,
                q,
                "900",
                unit="shares",
            )
            for q in (1, 2, 3)
        )
    )
    rows = _kpis(
        ("tagged_shares_outstanding", 2020, 1, "600", None, "https://sec.example/a"),
        ("tagged_shares_outstanding", 2020, 1, "350", None, "https://sec.example/a"),
        ("tagged_shares_outstanding", 2020, 2, "940", None, "https://sec.example/b"),
        # Alphabet's 2009 10-Qs tag Class A without a class beside Class B.
        ("tagged_shares_outstanding", 2020, 4, "610", None, "https://sec.example/d"),
        ("tagged_shares_outstanding", 2020, 4, "345", None, "https://sec.example/d"),
        # A total beside its classes is no class of its own.
        ("tagged_shares_outstanding", 2021, 1, "960", None, "https://sec.example/e"),
        ("tagged_shares_outstanding", 2021, 1, "620", None, "https://sec.example/e"),
        ("tagged_shares_outstanding", 2021, 1, "340", None, "https://sec.example/e"),
    ).with_columns(
        pl.Series(
            "axis",
            [
                "Class of Stock",
                "Class of Stock",
                "",
                "",
                "Class of Stock",
                "",
                "Class of Stock",
                "Class of Stock",
            ],
        ),
        pl.Series(
            "member",
            ["Class A", "Class B", "", "", "Class B", "", "Class A", "Class B"],
        ),
    )
    found = _resolve(config, lines, kpis=rows)["shares_outstanding"]
    classes = found[(QUARTERLY, 2020, 1)]
    assert (classes.value, classes.alternative, classes.approximate) == (
        Decimal(950),
        1,
        False,
    )
    assert classes.source_quote.startswith("= Class A 600 + Class B 350")
    assert (
        found[(QUARTERLY, 2020, 2)].value,
        found[(QUARTERLY, 2020, 2)].alternative,
    ) == (
        Decimal(940),
        2,
    )
    weighted = found[(QUARTERLY, 2020, 3)]
    assert (weighted.value, weighted.approximate) == (Decimal(900), True)
    unclassed = found[(QUARTERLY, 2020, 4)]
    assert (unclassed.value, unclassed.alternative) == (Decimal(955), 1)
    assert unclassed.source_quote.startswith("= Class B 345 + without a class 610")
    assert found[(QUARTERLY, 2021, 1)].value == Decimal(960)


def test_an_alternative_whose_parts_are_in_two_currencies_does_not_apply():
    config = (
        Config()
        .add(
            "cash",
            1,
            "statement",
            "us-gaap:CashAndCashEquivalentsAtCarryingValue",
            statement=BS,
        )
        .add("cash", 1, "statement", "us-gaap:RestrictedCash", statement=BS)
        .add("cash", 2, "statement", "ifrs-full:CashAndCashEquivalents", statement=BS)
    )
    lines = _lines(
        _line(
            "us-gaap:CashAndCashEquivalentsAtCarryingValue",
            2020,
            1,
            "100",
            statement=BS,
            unit="usd",
        ),
        _line("us-gaap:RestrictedCash", 2020, 1, "5", statement=BS, unit="eur"),
        _line(
            "ifrs-full:CashAndCashEquivalents", 2020, 1, "90", statement=BS, unit="eur"
        ),
    )
    figure = _resolve(config, lines)["cash"][(QUARTERLY, 2020, 1)]
    assert (figure.value, figure.currency, figure.alternative) == (
        Decimal(90),
        "EUR",
        2,
    )


def test_a_year_is_the_twelve_months_line_and_quarter_zero():
    config = Config().add("revenue", 1, "line", "revenue")
    lines = _lines(
        _year("us-gaap:Revenues", 2020, "400", line="revenue"),
        _line("us-gaap:Revenues", 2020, 4, "105", line="revenue", calculated=True),
    )
    found = _resolve(config, lines)["revenue"]
    assert _values(found) == {
        (QUARTERLY, 2020, 4): Decimal(105),
        (YEARLY, 2020, YEAR): Decimal(400),
    }
    assert (
        found[(YEARLY, 2020, YEAR)].source_quote
        == "us-gaap:Revenues | 10-K FY 2020 | 400"
    )
    assert found[(QUARTERLY, 2020, 4)].source_quote.startswith(
        "us-gaap:Revenues | 10-K FY 2020 less nine months (Q4)"
    )


def test_a_kpi_fills_the_periods_no_statement_line_prints():
    config = (
        Config()
        .add(
            "capital_expenditures",
            1,
            "statement",
            "us-gaap:PaymentsToAcquirePropertyPlantAndEquipment",
            statement=CF,
        )
        .add("capital_expenditures", 2, "kpi", "capital_expenditures")
    )
    lines = _lines(
        _line(
            "us-gaap:PaymentsToAcquirePropertyPlantAndEquipment",
            2020,
            2,
            "50",
            statement=CF,
        )
    )
    kpis = _kpis(
        ("capital_expenditures", 2020, 1, "40", 7, "https://ir.example/q1"),
        ("capital_expenditures", 2020, 2, "51", 8, "https://ir.example/q2"),
    )
    documents = _documents((7, date(2020, 4, 25), "https://ir.example/q1", "release"))
    found = _resolve(config, lines, kpis=kpis, documents=documents)[
        "capital_expenditures"
    ]
    assert _values(found) == {
        (QUARTERLY, 2020, 1): Decimal(40),
        (QUARTERLY, 2020, 2): Decimal(50),
    }
    first = found[(QUARTERLY, 2020, 1)]
    assert (first.source, first.alternative, first.source_url) == (
        "kpi",
        2,
        "https://ir.example/q1",
    )
    assert first.printed_on == date(2020, 4, 25)
    assert first.original_value == Decimal(40)


def test_the_label_printed_in_most_periods_wins_a_period_with_two():
    config = Config().add("cash", 1, "statement", "us-gaap:Cash", statement=BS)
    lines = _lines(
        _line("us-gaap:Cash", 2020, 1, "10", statement=BS, label="Cash"),
        _line("us-gaap:Cash", 2020, 2, "11", statement=BS, label="Cash"),
        _line("us-gaap:Cash", 2020, 2, "99", statement=BS, label="Cash, end of period"),
    )
    found = _resolve(config, lines)["cash"]
    assert found[(QUARTERLY, 2020, 2)].value == Decimal(11)


def test_published_on_is_the_release_else_the_filing_else_the_print():
    figure = inputs.Figure(
        period=(QUARTERLY, 2020, 1),
        period_end=date(2020, 3, 31),
        value=Decimal(1),
        original_value=Decimal(1),
        currency="USD",
        source="kpi",
        concept=None,
        filing_id=None,
        original_filing_id=None,
        source_url=None,
        source_quote="",
        printed_on=date(2020, 6, 1),
    )
    releases = {(2020, 1): date(2020, 4, 20), (2020, 4): date(2021, 1, 25)}
    filed = {(2020, 1): date(2020, 4, 30), (2020, 2): date(2020, 7, 30)}
    assert inputs.published_on((QUARTERLY, 2020, 1), figure, releases, filed) == date(
        2020, 4, 20
    )
    assert inputs.published_on((QUARTERLY, 2020, 2), figure, releases, filed) == date(
        2020, 7, 30
    )
    assert inputs.published_on((QUARTERLY, 2020, 3), figure, releases, filed) == date(
        2020, 6, 1
    )
    # A year is published with its fourth quarter, a trailing year with its last quarter.
    assert inputs.published_on((YEARLY, 2020, YEAR), figure, releases, filed) == date(
        2021, 1, 25
    )
    assert inputs.published_on((TTM, 2020, 2), figure, releases, filed) == date(
        2020, 7, 30
    )
    # A release the calendar's estimated quarter end placed before the
    # figure's own period end (a 53-week year) reports none of it.
    late = replace(figure, period_end=date(2020, 4, 25))
    assert inputs.published_on((QUARTERLY, 2020, 1), late, releases, filed) == date(
        2020, 4, 30
    )
    # A figure printed on its period's last day (an IR document its feed
    # dates so, with no release or filing) has no publication day.
    on_end = replace(figure, printed_on=date(2020, 3, 31))
    assert inputs.published_on((QUARTERLY, 2020, 3), on_end, releases, filed) is None


def test_own_filing_days_are_the_periodic_reports_first_filed():
    filings = _filings(range(2020, 2021))
    amendment = filings.filter(pl.col("id") == 20201).with_columns(
        pl.lit(99).cast(pl.Int32).alias("id"),
        pl.lit("10-Q/A").alias("form_type"),
        pl.lit(date(2020, 9, 1)).alias("filing_date"),
    )
    prior = filings.filter(pl.col("id") == 20202).with_columns(
        pl.lit(-20202).cast(pl.Int32).alias("id"),
        pl.lit(date(2019, 1, 1)).alias("filing_date"),
    )
    days = inputs.own_filing_days(pl.concat([filings, amendment, prior]))
    assert days[(2020, 1)] == date(2020, 4, 30)
    assert days[(2020, 2)] == date(2020, 7, 30)
    assert days[(2020, 4)] == date(2021, 2, 9)


def test_a_release_day_is_dated_by_its_release_before_its_exhibits():
    documents = _documents(
        (2, date(2020, 4, 20), "https://sec.example/ex99-2", "deck"),
        (3, date(2020, 4, 20), "https://sec.example/ex99-1", "release"),
        (4, date(2020, 7, 20), "https://sec.example/ex99-3", "transcript"),
    )
    assert inputs.release_days(documents) == {
        date(2020, 4, 20): "https://sec.example/ex99-1",
        date(2020, 7, 20): "https://sec.example/ex99-3",
    }


@pytest.mark.parametrize(
    ("unit", "currency"),
    [
        ("usd", "USD"),
        ("usdPerShare", "USD"),
        ("twd", "TWD"),
        ("EUR", "EUR"),
        ("shares", None),
        ("pure", None),
        (None, None),
    ],
)
def test_currency_of_a_statement_unit(unit, currency):
    assert inputs.currency_of(unit) == currency


def test_the_reporting_currency_is_the_one_most_lines_are_in():
    lines = _lines(
        _line("a", 2020, 1, "1", unit="twd"),
        _line("b", 2020, 1, "1", unit="twd"),
        _line("c", 2020, 1, "1", unit="usd"),
        _line("d", 2020, 1, "1", unit="shares"),
    )
    assert inputs.reporting_currency(lines) == "TWD"


def _stage(seed: Optional[int] = None) -> pl.DataFrame:
    config = (
        Config()
        .add("revenue", 1, "line", "revenue")
        .add("total_assets", 1, "statement", "us-gaap:Assets", statement=BS)
    )
    lines = _lines(
        *(
            _line("us-gaap:Revenues", 2021, q, str(100 + q), line="revenue")
            for q in (1, 2, 3, 4)
        ),
        _year("us-gaap:Revenues", 2021, "410", line="revenue"),
        # One period under two labels, each printed once: the tie goes to
        # the first label by name, whatever order the rows come in.
        _line("us-gaap:Assets", 2021, 1, "5001", statement=BS, label="Total assets"),
        _line("us-gaap:Assets", 2021, 1, "5000", statement=BS, label="Assets"),
    )
    data = CompanyData(COMPANY, shuffle_seed=seed)
    data.put("ratio_input_sources", config.frame())
    data.put("statement_lines", lines)
    data.put("filings", _filings(range(2021, 2022)))
    data.put(
        "source_documents",
        _documents(
            # A deliveries release: the quarter's units, no revenue.
            (3, date(2021, 4, 2), "https://sec.example/q1-deliveries", "release"),
            (1, date(2021, 4, 22), "https://sec.example/q1-release", "release"),
            (2, date(2022, 1, 27), "https://sec.example/q4-release", "release"),
        ),
    )
    data.put(
        "document_cells",
        _cells(
            (3, "Total deliveries", "count", None, "Q1 2021"),
            (1, "Total revenues", "currency", date(2021, 3, 31), None),
        ),
    )
    return run_ratio_inputs(data)


def test_the_stage_writes_every_input_with_the_day_it_was_published():
    out = _stage()
    assert out.schema == RATIO_INPUTS.schema
    rows = {
        (r["input"], r["granularity"], r["fiscal_year"], r["fiscal_quarter"]): r
        for r in out.iter_rows(named=True)
    }
    assert set(rows) == {
        *(("revenue", QUARTERLY, 2021, q) for q in (1, 2, 3, 4)),
        ("revenue", TTM, 2021, 4),
        ("revenue", YEARLY, 2021, YEAR),
        ("total_assets", QUARTERLY, 2021, 1),
    }
    # The release that prints the quarter's revenue, not the deliveries.
    assert rows[("revenue", QUARTERLY, 2021, 1)]["published_on"] == date(2021, 4, 22)
    # No release for Q2: its 10-Q's day.
    assert rows[("revenue", QUARTERLY, 2021, 2)]["published_on"] == date(2021, 7, 30)
    assert rows[("revenue", YEARLY, 2021, YEAR)]["published_on"] == date(2022, 1, 27)
    assert rows[("revenue", TTM, 2021, 4)]["value"] == Decimal(410)
    assert rows[("revenue", QUARTERLY, 2021, 1)]["currency"] == "USD"
    assert rows[("total_assets", QUARTERLY, 2021, 1)]["value"] == Decimal(5000)
    assert out.get_column("company_id").unique().to_list() == [COMPANY]


def test_the_stage_gives_the_same_rows_whatever_order_its_inputs_come_in():
    plain = _stage()
    for seed in (1, 2, 3):
        assert _stage(seed).equals(plain)


def test_the_ratios_record_follows_every_pipeline_it_reads():
    assert RATIOS.follows == ("financials", "kpi", "splits", "prices", "estimates")
    assert [s.name for s in RATIOS.stages] == [
        "ratio_inputs",
        "period_ratios",
        "valuation_bases",
    ]
    assert [t.name for t in RATIOS.config] == ["ratio_input_sources"]


DILUTED = "us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding"
DILUTED_EPS = "us-gaap:EarningsPerShareDiluted"
NET_INCOME = "us-gaap:NetIncomeLoss"


def _share_config() -> Config:
    return (
        Config()
        .add("net_income", 1, "statement", NET_INCOME, statement=IS)
        .add("eps_diluted", 1, "statement", DILUTED_EPS, statement=IS)
        .add("diluted_shares", 1, "statement", DILUTED, statement=IS)
    )


def test_a_weighted_count_tagged_in_thousands_is_read_on_shares():
    """NVIDIA's filings from its fiscal 2010 10-K to its second-quarter
    fiscal 2012 10-Q tag 549,574 diluted shares for 549,574,000: the
    quarter's net income over its diluted EPS gives a thousand times the
    count."""
    lines = _lines(
        _line(NET_INCOME, 2020, 1, "137594000"),
        _line(DILUTED_EPS, 2020, 1, "0.23", unit="usdPerShare"),
        _line(DILUTED, 2020, 1, "590997", unit="shares"),
        # A count on shares stays as it is.
        _line(NET_INCOME, 2020, 2, "140000000"),
        _line(DILUTED_EPS, 2020, 2, "0.24", unit="usdPerShare"),
        _line(DILUTED, 2020, 2, "583000000", unit="shares"),
    )
    found = _resolve(_share_config(), lines)["diluted_shares"]
    thousands = found[(QUARTERLY, 2020, 1)]
    assert (thousands.value, thousands.original_value) == (
        Decimal(590_997_000),
        Decimal(590_997_000),
    )
    assert thousands.source_quote.endswith(
        "; tagged in thousands, on shares (net income over diluted EPS)"
    )
    assert found[(QUARTERLY, 2020, 2)].value == Decimal(583_000_000)


def test_a_divide_row_gives_the_count_a_per_share_figure_implies():
    """Alphabet tags its weighted counts only by class outside 2013-2015,
    and its classes earn the same per share: where no count is printed,
    the diluted count is net income over diluted EPS, approximate."""
    config = (
        _share_config()
        .add("diluted_shares", 2, "input", "net_income", required=True)
        .add("diluted_shares", 2, "divide", "eps_diluted", required=True)
    )
    lines = _lines(
        _line(NET_INCOME, 2020, 1, "6836000000"),
        _line(DILUTED_EPS, 2020, 1, "9.87", unit="usdPerShare"),
        # A printed count wins.
        _line(NET_INCOME, 2020, 2, "6959000000"),
        _line(DILUTED_EPS, 2020, 2, "10.13", unit="usdPerShare"),
        _line(DILUTED, 2020, 2, "687000000", unit="shares"),
        # An EPS within five cents of zero implies no count.
        _line(NET_INCOME, 2020, 3, "1000000"),
        _line(DILUTED_EPS, 2020, 3, "0.01", unit="usdPerShare"),
    )
    found = _resolve(config, lines)["diluted_shares"]
    implied = found[(QUARTERLY, 2020, 1)]
    assert implied.value == Decimal(6_836_000_000) / Decimal("9.87")
    assert implied.original_value == implied.value
    assert implied.approximate and implied.alternative == 2
    assert implied.source_quote.startswith("= (")
    assert ") / " in implied.source_quote
    printed = found[(QUARTERLY, 2020, 2)]
    assert (printed.value, printed.approximate) == (Decimal(687_000_000), False)
    assert (QUARTERLY, 2020, 3) not in found


def test_a_divide_row_is_required_whatever_its_column_says():
    """Without its divisor an alternative that divides has no figure: the
    net income alone is no share count."""
    config = (
        _share_config()
        .add("diluted_shares", 2, "input", "net_income", required=True)
        .add("diluted_shares", 2, "divide", "eps_diluted")
    )
    lines = _lines(_line(NET_INCOME, 2020, 1, "6836000000"))
    assert (QUARTERLY, 2020, 1) not in _resolve(config, lines)["diluted_shares"]


def test_a_count_at_a_date_at_another_scale_takes_the_next_alternative():
    """AMD's second-quarter 2012 cover tags 707,555,106 million shares: a
    count ten times its period's weighted basic count or more does not
    apply, and the balance sheet's count does."""
    config = (
        Config()
        .add(
            "basic_shares",
            1,
            "statement",
            "us-gaap:WeightedAverageNumberOfSharesOutstandingBasic",
            statement=IS,
        )
        .add("shares_outstanding", 1, "kpi", "tagged_shares_outstanding", required=True)
        .add(
            "shares_outstanding",
            2,
            "kpi",
            "tagged_common_shares_outstanding",
            required=True,
        )
    )
    lines = _lines(
        *(
            _line(
                "us-gaap:WeightedAverageNumberOfSharesOutstandingBasic",
                2020,
                q,
                "700000000",
                unit="shares",
            )
            for q in (1, 2)
        )
    )
    rows = _kpis(
        ("tagged_shares_outstanding", 2020, 1, "707555106000000", None, "https://a"),
        ("tagged_common_shares_outstanding", 2020, 1, "706000000", None, "https://b"),
        # A listing moves the count a few times over: it stands.
        ("tagged_shares_outstanding", 2020, 2, "2600000000", None, "https://c"),
    )
    found = _resolve(config, lines, kpis=rows)["shares_outstanding"]
    assert (
        found[(QUARTERLY, 2020, 1)].value,
        found[(QUARTERLY, 2020, 1)].alternative,
    ) == (
        Decimal(706_000_000),
        2,
    )
    assert found[(QUARTERLY, 2020, 2)].value == Decimal(2_600_000_000)


def test_a_weighted_count_s_fourth_quarter_is_backed_out_of_its_year():
    """A 10-K tags the year's weighted count alone, which the statements
    give as the fourth quarter's: Q4's is the year's times its days less
    Q1-Q3's times theirs, over Q4's days. Uber's 2019, its year of
    listing."""
    lines = _lines(
        _year(DILUTED, 2019, "1000", unit="shares"),
        _year(DILUTED, 2020, "1248", unit="shares"),
        _line(DILUTED, 2020, 1, "454", unit="shares"),
        _line(DILUTED, 2020, 2, "1111", unit="shares"),
        _line(DILUTED, 2020, 3, "1700", unit="shares"),
        _line(DILUTED, 2020, 4, "1248", unit="shares"),
        # Backed out more than a quarter off the third quarter's: no count.
        _year(DILUTED, 2021, "1800", unit="shares"),
        _line(DILUTED, 2021, 1, "1300", unit="shares"),
        _line(DILUTED, 2021, 2, "1300", unit="shares"),
        _line(DILUTED, 2021, 3, "1300", unit="shares"),
        _line(DILUTED, 2021, 4, "1800", unit="shares"),
    )
    found = _resolve(_share_config(), lines, years=range(2019, 2022))["diluted_shares"]
    q4 = found[(QUARTERLY, 2020, 4)]
    # 2020 is a leap year: 91, 91, 92 and 92 days of 366.
    expected = (Decimal(1248) * 366 - 454 * 91 - 1111 * 91 - 1700 * 92) / 92
    assert q4.value == expected.quantize(Decimal(1))
    assert "backed out to the fourth quarter's over 92 of 366 days" in q4.source_quote
    assert (QUARTERLY, 2021, 4) not in found
    # The trailing twelve months average the quarters, the fourth backed out.
    ttm = found[(inputs.TTM, 2020, 4)]
    assert ttm.value == (454 + 1111 + 1700 + q4.value) / 4


def _listing_lines(next_first: str) -> pl.DataFrame:
    return _lines(
        _year(DILUTED, 2019, "400", unit="shares"),
        _year(DILUTED, 2020, "871", unit="shares"),
        _line(DILUTED, 2020, 1, "400", unit="shares"),
        _line(DILUTED, 2020, 2, "400", unit="shares"),
        _line(DILUTED, 2020, 3, "905", unit="shares"),
        _line(DILUTED, 2020, 4, "871", unit="shares"),
        _line(DILUTED, 2021, 1, next_first, unit="shares"),
    )


def test_a_listing_s_fourth_quarter_count_follows_the_next_year():
    """A listing at the third quarter's end moves the count from the fourth
    quarter on: backed out of the year, Q4 is twice Q3's, which is no
    quarter's beside the third, and is one beside the next year's first
    (Palantir's 2020: 905 million in Q3, 1,768 backed out, 1,821 in Q1
    2021). A next first quarter that does not confirm it leaves no count."""
    found = _resolve(_share_config(), _listing_lines("1821"), years=range(2019, 2022))
    q4 = found["diluted_shares"][(QUARTERLY, 2020, 4)]
    expected = (Decimal(871) * 366 - 400 * 91 - 400 * 91 - 905 * 92) / 92
    assert q4.value == q4.original_value == expected.quantize(Decimal(1)) == 1769
    found = _resolve(_share_config(), _listing_lines("1000"), years=range(2019, 2022))
    assert (QUARTERLY, 2020, 4) not in found["diluted_shares"]


def test_a_fourth_quarter_count_with_a_quarter_never_first_printed():
    """Where Q1-Q3 are there but one has no first print (a reprint), the
    fourth quarter's figure as first printed is the year's count, no
    quarter's, so it has none, and nothing names where it came from; the
    value shown is still backed out (Palantir's 979 million of 2020, its
    year as first printed)."""
    lines = _lines(
        _year(DILUTED, 2019, "1000", unit="shares"),
        _year(DILUTED, 2020, "1248", unit="shares"),
        _line(DILUTED, 2020, 1, "454", unit="shares"),
        _line(DILUTED, 2020, 2, "1111", unit="shares", original=None),
        _line(DILUTED, 2020, 3, "1700", unit="shares"),
        _line(DILUTED, 2020, 4, "1248", unit="shares"),
    )
    found = _resolve(_share_config(), lines, years=range(2019, 2021))["diluted_shares"]
    q4 = found[(QUARTERLY, 2020, 4)]
    expected = (Decimal(1248) * 366 - 454 * 91 - 1111 * 91 - 1700 * 92) / 92
    assert q4.value == expected.quantize(Decimal(1))
    assert q4.original_value is None
    assert (q4.original_source, q4.original_alternative) == (None, None)
