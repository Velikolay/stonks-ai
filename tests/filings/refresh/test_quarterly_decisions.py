"""The quarterly decisions, called directly on plain records."""

from __future__ import annotations

from dataclasses import replace
from datetime import date
from decimal import Decimal
from typing import Any, Optional

import polars as pl

from filings.refresh.stages.quarterly.q4 import (
    AnnualMember,
    Filing,
    FirstThree,
    Q4Source,
    Quarter,
    first_three_quarters,
    member_q4,
    nine_month_source,
    rank_annual_filings,
    rebased_filings,
)
from filings.refresh.stages.quarterly.restatement import (
    Carved,
    Dropped,
    Reprint,
    YearBasis,
    carved_following,
    carved_years,
    dropped_years,
    in_whole_sections,
    moved_years,
    onto_reprints,
    reprint_adds_up,
    with_carved_quarters,
)
from filings.refresh.stages.quarterly.ytd import (
    Amount,
    CashFlowsFiled,
    Opening,
    annual_openings,
    cash_flows_filed,
    opening_comparative,
    reduce_series,
)

D = Decimal
SERIES = (1, "Income Statement", "Revenue", "", "")
Q1, Q2, Q3, FY = (
    date(2023, 3, 31),
    date(2023, 6, 30),
    date(2023, 9, 30),
    date(2023, 12, 31),
)


# --- YTD reduction -----------------------------------------------------------


def amount(row: int, end: date, period: str, value: int, **extra: Any) -> Amount:
    fields: dict[str, Any] = dict(
        series=SERIES,
        row_nr=row,
        period_end=end,
        period=period,
        value=D(value),
        anchor_value=None,
        fiscal_quarter={Q1: 1, Q2: 2, Q3: 3}[end],
        annual_period_end=FY,
        is_non_additive=False,
        is_per_share=False,
        is_prior=False,
    )
    fields.update(extra)
    return Amount(**fields)


def reduced(amounts: list[Amount]) -> list[tuple]:
    return [(r.value, r.drop_ytd, r.q3_ytd) for r in reduce_series(amounts)]


def test_ytd_totals_become_quarters() -> None:
    rows = [
        amount(0, Q1, "YTD", 100),
        amount(1, Q2, "YTD", 250),
        amount(2, Q3, "YTD", 450),
    ]
    # The opening YTD is not shown; the nine months are kept for Q4.
    assert reduced(rows) == [
        (D(100), True, None),
        (D(150), False, None),
        (D(200), False, D(450)),
    ]


def test_a_published_quarter_subtracts_its_own_ytd() -> None:
    rows = [
        amount(0, Q2, "Q", 150, anchor_value=D(250)),
        amount(1, Q3, "YTD", 450),
    ]
    assert [r.value for r in reduce_series(rows)] == [D(150), D(200)]


def test_a_ytd_without_the_quarter_before_is_dropped() -> None:
    rows = [amount(0, Q1, "Q", 100), amount(1, Q3, "YTD", 450)]
    assert reduced(rows)[1] == (D(450), True, D(450))


CASH_FLOW = (1, "Cash Flow Statement", "Proceeds from debt", "", "")
DEBT = "us-gaap:ProceedsFromIssuanceOfLongTermDebt"
FINANCING = "us-gaap:NetCashProvidedByUsedInFinancingActivities"
BALANCED = frozenset({(Q1, FINANCING), (Q2, FINANCING)})


def cash_amount(row: int, end: date, value: int, **extra: Any) -> Amount:
    fields: dict[str, Any] = dict(
        series=CASH_FLOW, concept=DEBT, fiscal_year=2023, parent_concept=FINANCING
    )
    return amount(row, end, "YTD", value, **{**fields, **extra})


def test_a_cash_flow_line_the_earlier_10qs_left_out_opens_at_its_quarter() -> None:
    # Apple's fiscal 2023: no debt issuance in the first two 10-Qs, whose
    # financing sections add up without it; 5,228 for nine months in the
    # third. The nine months are the quarter.
    filed = CashFlowsFiled({2023: frozenset({Q1, Q2})}, frozenset(), BALANCED)
    rows = [cash_amount(0, Q3, 5228)]
    assert [
        (r.value, r.drop_ytd, r.q3_ytd) for r in reduce_series(rows, cash_flows=filed)
    ] == [(D(5228), False, D(5228))]
    # Six months in the second 10-Q, nine in the third: Q2, then Q3 less it.
    rows = [cash_amount(0, Q2, 100), cash_amount(1, Q3, 250)]
    assert [r.value for r in reduce_series(rows, cash_flows=filed)] == [D(100), D(150)]


def test_a_16_week_fourth_quarter_keeps_the_nine_months_before_it() -> None:
    # Costco's fiscal 2014: 12, 12, 12 and 16 weeks. The first 10-Q prints
    # no dividends paid; the 24 weeks paid 137 million and the 36 weeks 273.
    # The 10-K, 112 days after the third quarter, subtracts those 273.
    q1, q2, q3, fy = (
        date(2013, 11, 24),
        date(2014, 2, 16),
        date(2014, 5, 11),
        date(2014, 8, 31),
    )
    balanced = frozenset({(q1, FINANCING), (q2, FINANCING)})
    filed = CashFlowsFiled({2014: frozenset({q1})}, frozenset(), balanced)

    def row(nr: int, end: date, value: int, year_end: date = fy) -> Amount:
        return Amount(
            series=CASH_FLOW,
            row_nr=nr,
            period_end=end,
            period="YTD",
            value=D(value),
            anchor_value=None,
            fiscal_quarter={q2: 2, q3: 3}[end],
            annual_period_end=year_end,
            is_non_additive=False,
            is_per_share=False,
            is_prior=False,
            concept=DEBT,
            fiscal_year=2014,
            parent_concept=FINANCING,
        )

    rows = [row(0, q2, 137), row(1, q3, 273)]
    assert [
        (r.value, r.drop_ytd, r.q3_ytd) for r in reduce_series(rows, cash_flows=filed)
    ] == [(D(137), False, None), (D(136), False, D(273))]
    # A year end more than 17 weeks after it is no fourth quarter's.
    rows = [row(0, q2, 137), row(1, q3, 273, year_end=date(2014, 9, 30))]
    assert [r.q3_ytd for r in reduce_series(rows, cash_flows=filed)] == [None, None]


OPERATING = "us-gaap:NetCashProvidedByUsedInOperatingActivities"
CONTINUING = "us-gaap:NetCashProvidedByUsedInOperatingActivitiesContinuingOperations"


def test_a_continuing_operations_line_opens_at_the_whole_line_before_it() -> None:
    # AMD's 2025: the first 10-Q prints operating cash flow, 939, and no
    # discontinued operations; the second prints the continuing operations'
    # half year, 2,401, beside the whole. Its second quarter is 1,462.
    series = (10, "Cash Flow Statement", "Operating, continuing", "", "")
    q1_only = {2025: frozenset({Q1})}
    filed = CashFlowsFiled(
        q1_only,
        frozenset({(Q1, OPERATING)}),
        amounts={(Q1, OPERATING): D(939)},
        comparatives={(Q2, OPERATING): D(1114)},
    )

    def first(cash_flows: CashFlowsFiled, **extra: Any) -> tuple:
        fields: dict[str, Any] = dict(
            series=series,
            concept=CONTINUING,
            fiscal_year=2025,
            parent_concept=None,
            comparative_value=D(1114),
        )
        rows = [amount(0, Q2, "YTD", 2401, **{**fields, **extra})]
        r = next(iter(reduce_series(rows, cash_flows=cash_flows)))
        return r.value, r.drop_ytd

    assert first(filed) == (D(1462), False)
    # The first 10-Q had discontinued operations, or printed the continuing
    # line itself, or was never stored: the half year opens nothing.
    assert first(replace(filed, discontinued=frozenset({Q1})))[1]
    # Unless the half year's whole is the continuing part (AMD's 2026: an
    # adjustment for discontinued operations in the first quarter, none of
    # their cash by the second).
    unchanged = replace(
        filed,
        discontinued=frozenset({Q1}),
        amounts={(Q1, OPERATING): D(939), (Q2, OPERATING): D(2401)},
    )
    assert first(unchanged) == (D(1462), False)
    assert first(replace(filed, printed=frozenset({(Q1, CONTINUING)})))[1]
    assert first(replace(filed, filed={2025: frozenset()}))[1]
    # A business long held, reclassified for every period shown: the
    # comparative a year back differs (S&P Global's Mobility in 2026).
    assert first(filed, comparative_value=D(-559))[1]
    assert first(replace(filed, comparatives={}))[1]
    # Only a continuing operations line opens at its whole.
    assert first(filed, concept=DEBT)[1]


def test_a_cash_flow_line_still_drops_without_proof_it_was_zero() -> None:
    def dropped(filed: CashFlowsFiled, **extra: Any) -> bool:
        rows = [cash_amount(0, Q3, 5228, **extra)]
        return next(iter(reduce_series(rows, cash_flows=filed))).drop_ytd

    both = {2023: frozenset({Q1, Q2})}
    assert not dropped(CashFlowsFiled(both, frozenset(), BALANCED))
    # The first 10-Q was never ingested.
    assert dropped(CashFlowsFiled({2023: frozenset({Q2})}, frozenset(), BALANCED))
    # An earlier 10-Q printed the concept, or the label, under another line.
    assert dropped(CashFlowsFiled(both, frozenset({(Q1, DEBT)}), BALANCED))
    assert dropped(
        CashFlowsFiled(both, frozenset({(Q2, "Proceeds from debt")}), BALANCED)
    )
    # The second 10-Q's financing section misses by a line it tagged and we
    # never stored (Walmart's fiscal 2019 bond issue).
    assert dropped(CashFlowsFiled(both, frozenset(), frozenset({(Q1, FINANCING)})))
    # The second 10-Q printed a line the third no longer prints: the new line
    # may be that one renamed (Moody's 2026 divestitures, 200 in both).
    old = (
        "us-gaap:ProceedsFromDivestitureOfBusinessesNetOfCashDivested",
        "Divestitures, net",
    )
    renamed = {
        (Q2, FINANCING): frozenset({old}),
        (Q3, FINANCING): frozenset({(DEBT, "Proceeds from debt")}),
    }
    assert dropped(CashFlowsFiled(both, frozenset(), BALANCED, renamed))
    kept = {**renamed, (Q3, FINANCING): frozenset({(DEBT, "Proceeds from debt"), old})}
    assert not dropped(CashFlowsFiled(both, frozenset(), BALANCED, kept))
    # Unless the second 10-Q printed that line at zero: it held nothing the
    # new line could have taken in (Palantir's assets held for sale in its
    # second fiscal 2021 10-Q).
    zero = {(Q2, old[0]): D(0)}
    assert not dropped(CashFlowsFiled(both, frozenset(), BALANCED, renamed, zero))
    assert dropped(
        CashFlowsFiled(both, frozenset(), BALANCED, renamed, {(Q2, old[0]): D(200)})
    )
    # A line with no total over it gives no such check.
    assert dropped(CashFlowsFiled(both, frozenset(), BALANCED), parent_concept=None)
    # A member, or another statement, says nothing about the quarter.
    filed = CashFlowsFiled(both, frozenset(), BALANCED)
    assert dropped(
        filed, series=(1, "Cash Flow Statement", "Proceeds from debt", "Segment", "A")
    )
    assert dropped(filed, series=SERIES)


def test_a_total_retagged_between_10qs_is_found_by_its_label() -> None:
    # Apple's fiscal 2014: the first 10-Q tags its financing total
    # NetCashProvidedByUsedInFinancingActivities, the third
    # ...ContinuingOperations, and prints the May 2014 bond issue, 11,960
    # million for nine months, as the quarter's.
    continuing = FINANCING + "ContinuingOperations"
    balanced = frozenset(
        {(Q1, FINANCING), (Q1, "Financing"), (Q2, FINANCING), (Q2, "Financing")}
    )
    filed = CashFlowsFiled({2023: frozenset({Q1, Q2})}, frozenset(), balanced)
    by_label = [
        cash_amount(0, Q3, 11960, parent_concept=continuing, parent_label="Financing")
    ]
    assert [r.value for r in reduce_series(by_label, cash_flows=filed)] == [D(11960)]
    by_concept_alone = [cash_amount(0, Q3, 11960, parent_concept=continuing)]
    assert next(iter(reduce_series(by_concept_alone, cash_flows=filed))).drop_ytd


def test_a_10k_line_the_three_10qs_left_out_had_nine_months_of_zero() -> None:
    # Microsoft's fiscal 2015: no asset impairments in its three 10-Qs, 7,498
    # million in the 10-K (the Nokia write-down), all of it the fourth
    # quarter's.
    balanced = frozenset({(Q1, FINANCING), (Q2, FINANCING), (Q3, FINANCING)})
    three = CashFlowsFiled({2023: frozenset({Q1, Q2, Q3})}, frozenset(), balanced)
    # The 10-K's year as the reduction reads a 10-Q's year to date.
    year = cash_amount(0, Q1, 7498, period_end=FY, fiscal_quarter=4)
    assert three.opening(year) == D(0)
    # A 10-Q missing, or one that printed the line, says nothing.
    two = CashFlowsFiled({2023: frozenset({Q1, Q2})}, frozenset(), balanced)
    assert two.opening(year) is None
    printed = CashFlowsFiled(three.filed, frozenset({(Q2, DEBT)}), balanced)
    assert printed.opening(year) is None
    # Next year's 10-Qs reprint the line's first nine months, by concept or
    # by label: the 10-Qs folded it into another line (Tesla's 2024 loss on
    # digital assets), and the 10-K's year is not the fourth quarter's.
    for name in (DEBT, "Proceeds from debt"):
        reprinted = CashFlowsFiled(
            three.filed, frozenset(), balanced, reprinted=frozenset({(Q3, name)})
        )
        assert reprinted.opening(year) is None
    # A later filing's reprint of another period says nothing.
    elsewhere = CashFlowsFiled(
        three.filed, frozenset(), balanced, reprinted=frozenset({(FY, DEBT)})
    )
    assert elsewhere.opening(year) == D(0)


def test_annual_openings_key_the_10k_line_by_its_member_year() -> None:
    balanced = frozenset({(Q1, FINANCING), (Q2, FINANCING), (Q3, FINANCING)})
    filed = CashFlowsFiled({2023: frozenset({Q1, Q2, Q3})}, frozenset(), balanced)
    annual = pl.DataFrame(
        {
            "company_id": [1, 1],
            "statement": ["Cash Flow Statement"] * 2,
            "normalized_label": ["Proceeds from debt", "Proceeds from debt"],
            "axis": ["", "Segment"],
            "member": ["", "A"],
            "fiscal_tag": [40, 40],
            "period_end": [FY, FY],
            "period": ["YTD", "YTD"],
            "value": [D(7498), D(7498)],
            "fiscal_quarter": [4, 4],
            "filing_id": [40, 40],
            "comparative_value": [None, None],
            "concept": [DEBT, DEBT],
            "fiscal_year": [2023, 2023],
            "parent_id": [9, 9],
            "is_abstract": [False, False],
        },
        schema_overrides={
            "value": pl.Decimal(38, 4),
            "comparative_value": pl.Decimal(38, 4),
        },
    )
    normalized = pl.DataFrame(
        {"id": [9], "concept": [FINANCING], "normalized_label": ["Financing"]}
    )
    # The member says nothing: a note tags it now and then.
    assert annual_openings(annual, normalized, filed) == {
        (1, "Cash Flow Statement", "Proceeds from debt", "", "", 40): D(0)
    }


Q1_NEXT = date(2024, 3, 31)


def _cf_fact(
    id: int,
    filing: int,
    end: date,
    concept: str,
    label: str,
    value: int,
    parent: Optional[int] = None,
    comparative: Optional[tuple[date, int]] = None,
) -> dict[str, object]:
    return dict(
        id=id,
        filing_id=filing,
        period_end=end,
        concept=concept,
        normalized_label=label,
        value=D(value),
        parent_id=parent,
        weight=1.0,
        statement="Cash Flow Statement",
        axis="",
        is_abstract=False,
        period="YTD",
        comparative_value=None if comparative is None else D(comparative[1]),
        comparative_period_end=None if comparative is None else comparative[0],
    )


def test_cash_flows_filed_reads_the_10k_sections_but_counts_10qs_alone() -> None:
    facts = [
        _cf_fact(1, 10, Q1, FINANCING, "Financing", -5),
        _cf_fact(2, 10, Q1, "us-gaap:PaymentsOfDividends", "Dividends", -5, 1),
        _cf_fact(3, 40, FY, FINANCING + "ContinuingOperations", "Financing", 7480),
        _cf_fact(4, 40, FY, "us-gaap:PaymentsOfDividends", "Dividends", -20, 3),
        _cf_fact(5, 40, FY, DEBT, "Proceeds from debt", 7500, 3),
        # Next year's first 10-Q reprints the first quarter's dividends, and
        # a line at zero, which says nothing.
        _cf_fact(
            6,
            50,
            Q1_NEXT,
            "us-gaap:PaymentsOfDividends",
            "Dividends",
            -6,
            None,
            (Q1, -5),
        ),
        _cf_fact(7, 50, Q1_NEXT, DEBT, "Proceeds from debt", 10, None, (Q1, 0)),
    ]
    normalized = pl.DataFrame(
        facts,
        schema_overrides={
            "value": pl.Decimal(38, 4),
            "comparative_value": pl.Decimal(38, 4),
        },
    )
    tags = pl.DataFrame(
        {
            "id": [10, 40, 50],
            "fiscal_quarter": [1, 4, 1],
            "fiscal_period_end": [Q1, FY, Q1_NEXT],
            "fiscal_year": [2023, 2023, 2024],
        }
    )
    filed = cash_flows_filed(normalized, tags)
    assert filed.filed == {2023: frozenset({Q1}), 2024: frozenset({Q1_NEXT})}
    assert filed.reprinted == {
        (Q1, "us-gaap:PaymentsOfDividends"),
        (Q1, "Dividends"),
    }
    assert {(Q1, FINANCING), (Q1, "Financing")} <= filed.balanced
    dividends = ("us-gaap:PaymentsOfDividends", "Dividends")
    assert dividends in filed.sections[(FY, "Financing")]
    assert filed._carried_on(Q1, FY, "Financing")


def test_share_counts_are_never_differenced() -> None:
    rows = [
        amount(0, Q1, "Q", 100, is_non_additive=True),
        amount(1, Q2, "YTD", 100, is_non_additive=True),
    ]
    assert reduced(rows)[1] == (D(100), False, None)


def test_only_a_complete_year_that_disagrees_puts_its_priors_off_basis() -> None:
    def hidden(rows: list[Amount]) -> list[tuple]:
        return [(r.drop_ytd, r.off_basis) for r in reduce_series(rows)][:-1]

    q3 = amount(9, Q3, "Q", 30, anchor_value=D(90))
    # Next year reprinted Q1 and Q2 at 38 and 39, where the nine months
    # less Q3 are 60: the reprints are on another basis.
    restated = [
        amount(0, Q1, "Q", 38, is_prior=True),
        amount(1, Q2, "Q", 39, is_prior=True),
        q3,
    ]
    assert hidden(restated) == [(True, True), (True, True)]
    # Without Q1 nothing can be told of Q2's basis.
    assert hidden([amount(1, Q2, "Q", 39, is_prior=True), q3]) == [(True, False)]


def test_opening_ytd_is_backfilled_from_a_later_comparative() -> None:
    def row(nr: int, end: date, period: str, comparative: Optional[date]) -> Opening:
        return Opening(
            SERIES, nr, nr, end, period, False, comparative is not None, comparative
        )

    rows = [row(0, Q2, "YTD", None), row(1, date(2024, 3, 31), "Q", Q1)]
    assert opening_comparative(rows) == (0, 1)
    assert opening_comparative([row(0, Q2, "Q", None), rows[1]]) is None


# --- Q1-Q3 per member-year ---------------------------------------------------


def quarter(fq: int, value: Optional[int], **extra: Any) -> Quarter:
    fields: dict[str, Any] = dict(
        member_year=(*SERIES, 10),
        filing_date=date(2023, 1, 1),
        is_comparative_backfill=False,
        is_prior=False,
        fiscal_quarter=fq,
        value=None if value is None else D(value),
        restated_value=None,
        drop_ytd=False,
        q3_ytd=None,
        prefer_ytd_anchor=False,
    )
    fields.update(extra)
    return Quarter(**fields)


def test_first_three_quarters_sum() -> None:
    assert (
        first_three_quarters([quarter(1, 1), quarter(2, 2), quarter(3, 3)]).value == 6
    )


def test_a_missing_quarter_falls_back_to_the_nine_months() -> None:
    rows = [quarter(1, 1), quarter(3, 3, q3_ytd=D(7))]
    assert first_three_quarters(rows).value == 7


def test_a_per_share_line_subtracts_its_own_nine_months() -> None:
    rows = [quarter(1, 1), quarter(2, 2), quarter(3, 3, q3_ytd=D(5))]
    assert first_three_quarters(rows).value == 6
    per_share = [quarter(q, q, per_share=True) for q in (1, 2)]
    per_share.append(quarter(3, 3, q3_ytd=D(5), per_share=True))
    assert first_three_quarters(per_share).value == 5
    backfilled = [quarter(q, q, per_share=True) for q in (1, 2)]
    backfilled.append(
        quarter(3, 3, q3_ytd=D(5), per_share=True, is_comparative_backfill=True)
    )
    assert first_three_quarters(backfilled).value == 6


def test_restated_quarters_win() -> None:
    rows = [quarter(q, q, restated_value=D(10)) for q in (1, 2, 3)]
    assert first_three_quarters(rows).value == 30


# --- Restatement -------------------------------------------------------------


def year(
    label: str, annual: int, own: int, comparative: int, **extra: Any
) -> YearBasis:
    fields: dict[str, Any] = dict(
        line=(1, "Income Statement", label),
        fiscal_tag=10,
        annual=D(annual),
        next_annual=None,
        own=D(own),
        comparative=D(comparative),
        replacements={},
    )
    fields.update(extra)
    return YearBasis(**fields)


def test_overshooting_quarters_move_and_a_reprinted_line_follows() -> None:
    revenue = year("Revenue", 1000, 1100, 700)
    cost = year("Cost", 600, 450, 420, next_annual=D(600))
    unchanged = year("Tax", 100, 75, 75, next_annual=D(100))
    moved = moved_years([revenue, cost, unchanged])
    assert [y.line[2] for y in moved] == ["Revenue", "Cost"]


def test_a_10k_on_next_year_s_basis_moves_its_quarters() -> None:
    # Uber's 2020 revenue: the 2021 10-K reprints the year as filed, the 2021
    # 10-Qs reprint the quarters lower, so Q4 is the 10-K less those.
    revenue = year("Revenue", 11139, 8913, 7974, next_annual=D(11139))
    assert moved_years([revenue]) == [revenue]
    # Restated by next year's 10-K too: the comparatives are on a basis the
    # 10-K is not.
    assert moved_years([year("Cost", 600, 450, 420, next_annual=D(610))]) == []


def test_a_year_with_prior_quarters_moves_only_when_it_can_follow() -> None:
    # Two of the own quarters are copies of the comparatives, so their total
    # overshooting the 10-K says nothing; next year's 10-K reprinting the
    # year unchanged still does.
    partial = year("Revenue", 1000, 1100, 700, partial=True)
    assert moved_years([partial]) == []
    partial.next_annual = D(1000)
    assert moved_years([partial]) == [partial]


def cash_year(label: str, own: int, comparative: int) -> YearBasis:
    return year(
        label,
        1000,
        own,
        comparative,
        line=(1, "Cash Flow Statement", label),
        next_annual=D(1000),
        by_ytd=True,
    )


INVESTING = "Investing Cash Flow"


def parents_of(*labels: str, weight: int = 1) -> dict[tuple, tuple[str, D]]:
    return {
        (1, "Cash Flow Statement", label, 10): (INVESTING, D(weight))
        for label in labels
    }


MAR, JUN, SEP = date(2021, 3, 31), date(2021, 6, 30), date(2021, 9, 30)


def dropped(label: str, nine: int, in_annual: bool) -> Dropped:
    """A line next year's 10-Qs left out of the year's reprint."""
    return Dropped(
        line=(1, "Cash Flow Statement", label),
        fiscal_tag=10,
        nine=D(nine),
        in_annual=in_annual,
        reprinted_by={MAR: 18, JUN: 19, SEP: 20},
    )


#: Meta's purchases of equity investments: 46 million in 2021's nine
#: months, which the 2022 10-Qs folded into other investing and both 10-Ks
#: print apart.
PURCHASES = dropped("Purchases", 46, in_annual=True)


def test_lines_stay_where_the_10k_printed_the_line_folded_into_them() -> None:
    # Other investing went from 160 to 206 in the reprint, investing
    # activities stayed as filed: the 10-K is on the basis filed.
    other = cash_year("Other investing", 160, 206)
    total = cash_year(INVESTING, -13399, -13399)
    parents = parents_of("Other investing", "Purchases")
    assert in_whole_sections([other], [other, total], parents, [PURCHASES]) == []


def test_a_folded_line_the_10k_left_out_follows_onto_nothing() -> None:
    # Alphabet's 2023: the 2024 10-Qs folded amortization of intangible
    # assets into depreciation and other items (subtracted), 373 million
    # net, and the 2023 10-K prints no amortization line.
    depreciation = cash_year("Depreciation", 10010, 8630)
    other = cash_year("Other items", -912, -2665)
    total = cash_year(INVESTING, 2000, 2000)
    parents = {
        **parents_of("Depreciation", "Amortization"),
        **parents_of("Other items", weight=-1),
    }
    years = [depreciation, other]
    amortization = dropped("Amortization", 373, in_annual=False)
    moved = in_whole_sections(years, [*years, total], parents, [amortization])
    assert moved[:2] == years
    [follower] = moved[2:]
    assert follower.line == amortization.line
    assert follower.replacements == {MAR: D(0), JUN: D(0), SEP: D(0)}
    assert follower.sources == {MAR: 18, JUN: 19, SEP: 20}


def test_a_line_left_out_that_does_not_account_for_the_change_holds_nothing() -> None:
    # NVIDIA's 2022 payables and accrued liabilities, -89 and +89: a
    # reclassification between lines moves whole, whatever else was left out.
    payables = cash_year("Accounts payable", 500, 411)
    accrued = cash_year("Accrued liabilities", 300, 389)
    total = cash_year(INVESTING, 2000, 2000)
    parents = parents_of("Accounts payable", "Accrued liabilities", "Purchases")
    years = [payables, accrued]
    assert in_whole_sections(years, [*years, total], parents, []) == years
    assert in_whole_sections(years, [*years, total], parents, [PURCHASES]) == years
    # S&P Global's 2019 taxes, 18 million from one line to another, beside a
    # legal settlements line of 1 million next year left out: no fold.
    settlements = dropped("Purchases", 1, in_annual=True)
    assert in_whole_sections(years, [*years, total], parents, [settlements]) == years


def test_lines_follow_a_total_next_year_restated() -> None:
    # S&P Global's 2012: next year's 10-Qs restated investing activities
    # without McGraw-Hill Education; the year stands on that basis, so its
    # lines follow, whatever line was left out.
    other = cash_year("Other investing", 160, 206)
    total = cash_year(INVESTING, -200, -150)
    parents = parents_of("Other investing", "Purchases")
    moved = in_whole_sections([other, total], [other, total], parents, [PURCHASES])
    assert moved == [other, total]


def test_a_reprint_that_puts_a_sign_right_is_no_move_between_lines() -> None:
    # Netflix's 2011 content additions: -1,344 filed, 1,344 reprinted.
    content = cash_year("Additions to content", -1344, 1344)
    other = cash_year("Other investing", 160, 206)
    total = cash_year(INVESTING, -2000, -2000)
    parents = parents_of("Additions to content", "Other investing", "Purchases")
    moved = in_whole_sections(
        [content, other], [content, other, total], parents, [PURCHASES]
    )
    assert moved == [content]


def test_a_subtotal_counts_toward_its_section_and_moves_on_its_own_terms() -> None:
    subtotal = cash_year("Securities, net", 100, 146)
    total = cash_year(INVESTING, 2000, 2000)
    parents = {
        **parents_of("Securities, net", "Purchases"),
        (1, "Cash Flow Statement", "Sales of securities", 10): (
            "Securities, net",
            D(1),
        ),
    }
    moved = in_whole_sections([subtotal], [subtotal, total], parents, [PURCHASES])
    assert moved == [subtotal]


def test_an_income_line_or_an_unreprinted_total_is_not_checked() -> None:
    revenue = year("Revenue", 1000, 1100, 700)
    other = cash_year("Other investing", 160, 206)
    parents = parents_of("Other investing", "Purchases")
    moved = in_whole_sections([revenue, other], [revenue, other], parents, [PURCHASES])
    assert moved == [revenue, other]


def carved(label: str, *quarters: int, annual: int = 2393) -> Carved:
    """A line next year's 10-Qs reprint for the year's quarters, which its
    own 10-Qs left out."""
    return Carved(
        line=(1, "Cash Flow Statement", label),
        fiscal_tag=10,
        annual=D(annual),
        reprints={
            end: Reprint(D(value), filing)
            for end, value, filing in zip((MAR, JUN, SEP), quarters, (18, 19, 20))
        },
    )


#: AMD's 2024 amortization of acquisition-related intangibles, inside
#: depreciation and amortization in its 2024 10-Qs.
AMORTIZATION = carved("Amortization", 622, 603, 585)


def test_a_line_carved_out_of_moved_lines_follows_onto_its_reprints() -> None:
    # AMD's 2024 depreciation and amortization: nine months of 2,309 filed,
    # 499 reprinted, the 1,810 the amortization reprinted takes.
    depreciation = cash_year("Depreciation", 2309, 499)
    total = cash_year(INVESTING, 1742, 1742)
    parents = parents_of("Depreciation", "Amortization")
    following = carved_following(
        [depreciation], [depreciation, total], parents, [AMORTIZATION]
    )
    assert following == [AMORTIZATION]
    year = onto_reprints(AMORTIZATION)
    assert year.replacements == {MAR: D(622), JUN: D(603), SEP: D(585)}
    assert year.sources == {MAR: 18, JUN: 19, SEP: 20}
    assert year.annual - year.comparative == D(583)


def test_a_carved_line_that_does_not_account_for_the_change_stays_out() -> None:
    total = cash_year(INVESTING, 1742, 1742)
    parents = parents_of("Depreciation", "Amortization")
    # The moved line lost another amount than the carved line reprinted.
    depreciation = cash_year("Depreciation", 2309, 1000)
    assert (
        carved_following([depreciation], [depreciation, total], parents, [AMORTIZATION])
        == []
    )
    # The section total was restated: the year moves on the total's terms.
    depreciation = cash_year("Depreciation", 2309, 499)
    restated = cash_year(INVESTING, 1742, 1500)
    assert (
        carved_following(
            [depreciation], [depreciation, restated], parents, [AMORTIZATION]
        )
        == []
    )
    # No line of its section moved.
    assert carved_following([], [total], parents, [AMORTIZATION]) == []


def test_carved_years_are_the_10k_lines_next_year_reprinted_and_the_10qs_left_out() -> (
    None
):
    discrete = pl.DataFrame(
        [
            _cash_row(
                label,
                period_end=end,
                fiscal_tag=10,
                fiscal_quarter=quarter,
                is_prior=False,
                is_comparative_backfill=False,
            )
            for label in ("Depreciation", INVESTING)
            for quarter, end in ((1, MAR), (2, JUN), (3, SEP))
        ]
    )
    quarters = pl.DataFrame(
        [
            _cash_row(
                label,
                period_end=date(end.year + 1, end.month, end.day),
                comparative_period_end=end,
                comparative_value=D(value),
                fiscal_year=2022,
                fiscal_quarter=quarter,
                period="Q" if quarter == 1 else "YTD",
                filing_id=filing_id,
            )
            for label, values in (
                ("Amortization", (622, 1225, 1810)),
                ("Depreciation", (162, 328, 499)),
            )
            for (quarter, end, filing_id), value in zip(
                ((1, MAR, 18), (2, JUN, 19), (3, SEP, 20)), values
            )
        ]
    )
    tagged = pl.DataFrame(
        [
            _cash_row(
                label,
                source_type="10-K",
                period="YTD",
                id=i,
                period_end=date(2021, 12, 31),
                fiscal_tag=10,
                value=D(value),
                comparative_period_end=None,
                comparative_value=None,
            )
            for i, (label, value) in enumerate(
                (("Depreciation", 671), ("Amortization", 2393), ("Purchases", 47))
            )
        ]
    )
    # Depreciation was filed in the year's 10-Qs; purchases were not reprinted.
    assert carved_years(quarters, discrete, tagged) == [AMORTIZATION]


def test_a_carved_line_is_zero_in_each_quarter_as_filed() -> None:
    discrete = pl.DataFrame(
        [
            _cash_row(
                INVESTING,
                id=100 + quarter,
                member="",
                concept="us-gaap:Total",
                filing_id=filing_id,
                period_end=end,
                period="Q" if quarter == 1 else "YTD",
                fiscal_tag=10,
                fiscal_quarter=quarter,
                value=D(500),
                q3_ytd=D(1742) if quarter == 3 else None,
                parent_id=None,
                is_prior=False,
                is_comparative_backfill=False,
            )
            for quarter, end, filing_id in ((1, MAR, 11), (2, JUN, 12), (3, SEP, 13))
        ]
        + [
            _cash_row(
                "Amortization",
                id=200,
                member="",
                concept="us-gaap:AmortizationOfIntangibleAssets",
                filing_id=18,
                period_end=date(2022, 3, 31),
                period="Q",
                fiscal_tag=30,
                fiscal_quarter=1,
                value=D(567),
                q3_ytd=None,
                parent_id=300,
                is_prior=False,
                is_comparative_backfill=False,
            )
        ]
    )
    parents = parents_of("Amortization")
    out, built = with_carved_quarters(discrete, [AMORTIZATION], parents)
    assert built == [AMORTIZATION]
    added = out.filter(
        (pl.col("normalized_label") == "Amortization") & (pl.col("fiscal_tag") == 10)
    ).sort("period_end")
    assert added.select(
        "period_end", "filing_id", "parent_id", "value", "q3_ytd", "concept"
    ).rows() == [
        (MAR, 11, 101, D(0), None, "us-gaap:AmortizationOfIntangibleAssets"),
        (JUN, 12, 102, D(0), None, "us-gaap:AmortizationOfIntangibleAssets"),
        (SEP, 13, 103, D(0), D(0), "us-gaap:AmortizationOfIntangibleAssets"),
    ]
    # A total with a quarter missing gives the line no quarters.
    short = discrete.filter(pl.col("id") != 102)
    assert with_carved_quarters(short, [AMORTIZATION], parents) == (short, [])


def _cash_row(label: str, **columns: object) -> dict[str, object]:
    return {
        "company_id": 1,
        "statement": "Cash Flow Statement",
        "normalized_label": label,
        "axis": "",
        "is_abstract": False,
        **columns,
    }


def test_dropped_years_are_the_lines_next_year_left_out() -> None:
    discrete = pl.DataFrame(
        [
            _cash_row(
                label,
                concept="us-gaap:X",
                unit="usd",
                period_end=SEP,
                fiscal_tag=10,
                fiscal_quarter=3,
                value=D(0),
                q3_ytd=D(ytd),
                is_prior=False,
                is_comparative_backfill=False,
                is_non_additive=False,
            )
            for label, ytd in (
                ("Other investing", 160),
                ("Purchases", 46),
                ("Amortization", 5),
            )
        ]
    )
    quarters = pl.DataFrame(
        [
            _cash_row(
                "Other investing",
                period_end=date(end.year + 1, end.month, end.day),
                comparative_period_end=end,
                comparative_value=D(206),
                fiscal_year=2022,
                fiscal_quarter=quarter,
                period="YTD",
                filing_id=filing_id,
            )
            for quarter, end, filing_id in ((1, MAR, 18), (2, JUN, 19), (3, SEP, 20))
        ]
    )
    tagged = pl.DataFrame(
        [
            _cash_row(
                label,
                source_type="10-K",
                period="YTD",
                id=i,
                period_end=date(2021, 12, 31),
                fiscal_tag=10,
                value=D(value),
                comparative_period_end=None,
                comparative_value=None,
            )
            for i, (label, value) in enumerate(
                (("Other investing", 284), ("Purchases", 47))
            )
        ]
    )
    # Other investing was reprinted; only the 10-K printed purchases.
    assert dropped_years(quarters, discrete, tagged) == [
        dropped("Purchases", 46, in_annual=True),
        dropped("Amortization", 5, in_annual=False),
    ]


def test_comparatives_that_reverse_the_year_do_not_move_it() -> None:
    assert moved_years([year("Revenue", 1000, 1100, 1200)]) == []


def test_comparatives_rounded_coarser_restate_nothing() -> None:
    # NVIDIA's fiscal 2015 operating income: three quarters filed in
    # thousands (527.853 million), reprinted in millions (527). The 0.853
    # million apart is past 0.1% of the year, but within the comparatives'
    # rounding of half a million each.
    rounded = year(
        "Operating Income",
        759_123_000,
        527_853_000,
        527_000_000,
        next_annual=D(759_123_000),
        rounding=D(1_500_000),
    )
    assert moved_years([rounded]) == []
    restated = year(
        "Operating Income",
        759_123_000,
        527_853_000,
        520_000_000,
        next_annual=D(759_123_000),
        rounding=D(1_500_000),
    )
    assert moved_years([restated]) == [restated]


# --- Choosing the 10-K for Q4 -----------------------------------------------


def annual_filing(
    id: int, filed: date, members: dict[str, int], **extra: Any
) -> Filing:
    f = Filing(id, filed, extra.get("is_amendment", False))
    for i, (member, value) in enumerate(members.items()):
        f.rows.append(
            AnnualMember(
                (),
                id * 10 + i,
                id * 10 + i,
                id,
                filed,
                f.is_amendment,
                False,
                member,
                D(value),
                True,
                False,
            )
        )
        f.values[member] = [D(value)]
    return f


def nine_month_filing(id: int, filed: date, members: dict[str, int]) -> Filing:
    return Filing(id, filed, values={m: [D(v)] for m, v in members.items()})


QUARTERS = {
    "A": FirstThree(D(60), date(2023, 11, 1)),
    "B": FirstThree(D(30), date(2023, 11, 1)),
}


def test_the_years_own_10k_ranks_before_a_later_recast() -> None:
    own = annual_filing(10, date(2024, 2, 1), {"A": 80, "B": 40})
    recast = annual_filing(20, date(2025, 2, 1), {"A": 70, "C": 50})
    ranked = rank_annual_filings(10, [recast, own], QUARTERS)
    assert [f.filing_id for f in ranked] == [10, 20]


def test_an_amendment_ranks_first() -> None:
    own = annual_filing(10, date(2024, 2, 1), {"A": 80, "B": 40})
    amended = annual_filing(11, date(2024, 3, 1), {"A": 80, "B": 40}, is_amendment=True)
    assert rank_annual_filings(10, [own, amended], QUARTERS)[0].filing_id == 11


def test_a_year_without_quarters_leaves_the_split_test_out() -> None:
    """Neither 10-K can be on a split no quarter was filed on; filing date decides."""
    early = annual_filing(10, date(2024, 2, 1), {"A": 80})
    late = annual_filing(20, date(2025, 2, 1), {"B": 0})
    ranked = rank_annual_filings(30, [early, late], {})
    assert [f.filing_id for f in ranked] == [20, 10]


def test_a_10k_pairs_with_the_10q_on_its_members() -> None:
    annual = annual_filing(10, date(2024, 2, 1), {"A": 80, "B": 40})
    same = nine_month_filing(5, date(2023, 11, 1), {"A": 60, "B": 30})
    other = nine_month_filing(6, date(2023, 11, 1), {"A": 60})
    assert nine_month_source(annual, [annual], [other, same]) is same


def test_a_rebased_latest_10k_takes_next_years_reprint_of_its_nine_months() -> None:
    """Broadcom's fiscal 2025 10-K moved revenue between members.

    No later 10-K confirms its basis yet; having reprinted the prior year at
    other values is what shows next year's 10-Q follows it.
    """
    annual = annual_filing(10, date(2025, 12, 18), {"Products": 44847, "S&S": 19040})
    own = nine_month_filing(5, date(2025, 9, 10), {"Products": 25934, "S&S": 19938})
    reprint = nine_month_filing(6, date(2026, 9, 10), {"Products": 31625, "S&S": 14247})
    assert nine_month_source(annual, [annual], [own, reprint], rebased=True) is reprint
    assert nine_month_source(annual, [annual], [own, reprint]) is own


def test_a_10k_that_reprints_an_earlier_year_differently_is_rebased() -> None:
    axis = ("co", "Income Statement", "Revenue", "Product")
    prior = annual_filing(1, date(2024, 12, 18), {"Products": 30359, "S&S": 21215})
    reprint = annual_filing(10, date(2025, 12, 18), {"Products": 34960, "S&S": 16614})
    same = annual_filing(11, date(2025, 12, 18), {"Products": 30359, "S&S": 21215})
    assert rebased_filings({(*axis, 1): [prior, reprint, same]}) == {(axis, 10)}


def test_only_the_first_ranked_10k_uses_nine_months_without_quarters() -> None:
    first = annual_filing(10, date(2024, 2, 1), {"C": 50})
    second = annual_filing(20, date(2025, 2, 1), {"D": 90})
    nines = nine_month_filing(5, date(2024, 11, 1), {"C": 35, "D": 60})
    sources = [Q4Source(first, 1, nines), Q4Source(second, 2, nines)]
    assert list(member_q4(sources, {})) == [(100, D(35))]


def test_a_member_s_restated_quarters_outrank_the_10q_s_nine_months() -> None:
    """Uber's 2020 US and Canada revenue: the quarters moved onto the 2021
    10-Qs' reprint, so Q4 is the 10-K less those, not less the nine months
    the 2020 10-Q filed on the old basis."""
    annual = annual_filing(10, date(2021, 3, 1), {"US&CAN": 6611})
    filed = nine_month_filing(5, date(2020, 11, 6), {"US&CAN": 5066})
    sources = [Q4Source(annual, 1, filed)]
    restated = {"US&CAN": FirstThree(D(4798), date(2020, 11, 6), restated=True)}
    assert list(member_q4(sources, restated)) == [(100, D(4798))]
    as_filed = {"US&CAN": FirstThree(D(5066), date(2020, 11, 6))}
    assert list(member_q4(sources, as_filed)) == [(100, D(5066))]


def test_a_known_split_adds_up_with_a_member_printed_beside_it() -> None:
    """Uber's 2021 10-Q reprint of Q1 2020: the split inferred from 2022 on
    lacks All Other revenue, and a fee split sits on the same axis."""
    reprint = {
        "Mobility": D(2467),
        "Delivery": D(527),
        "Freight": D(199),
        "All Other revenue": D(55),
        "Connection Services Fees": D(149),
        "Delivery Fees": D(1),
    }
    split = [["Delivery", "Freight", "Mobility"]]
    assert reprint_adds_up(reprint, D(3248), split)
    # Without a known split to start from, no subset is searched.
    assert not reprint_adds_up(reprint, D(3248), [])
    # The extra members must close the gap, not just exist.
    assert not reprint_adds_up(reprint, D(3300), split)


def test_a_reprint_that_only_rerounds_the_nine_months_is_not_a_new_split() -> None:
    """NVIDIA's fiscal 2016 third-quarter 10-Q reprinted fiscal 2015's
    segments in millions; the year's own thousands stay."""
    annual = annual_filing(10, date(2015, 3, 12), {"GPU": 1113350, "Tegra": -254435})
    own = nine_month_filing(5, date(2014, 11, 20), {"GPU": 770394, "Tegra": -169273})
    reprint = nine_month_filing(
        6, date(2015, 11, 19), {"GPU": 770000, "Tegra": -169000}
    )
    later = annual_filing(20, date(2016, 3, 17), {"GPU": 1113350, "Tegra": -254435})
    assert nine_month_source(annual, [annual, later], [own, reprint]) is own
