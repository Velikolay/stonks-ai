"""Two concepts printed side by side keep apart labels (rules/coexisting.py)."""

from __future__ import annotations

from datetime import date
from typing import Any

import polars as pl

from filings.refresh.rules.coexisting import caption, moved_periods
from filings.refresh.stages import facts_normalized, facts_overridden

from .builders import annual_filing, company

CFS = "Cash Flow Statement"
OTHER = "us-gaap:ProceedsFromPaymentsForOtherFinancingActivities"
CP = "us-gaap:ProceedsFromRepaymentsOfCommercialPaper"


def fact(id: int, filing: int, concept: str, label: str, year: int, value: int) -> dict:
    return {
        "id": id,
        "filing_id": filing,
        "form_type": "10-K",
        "statement": CFS,
        "concept": concept,
        "label": label,
        "value": value,
        "period_end": f"{year}-12-31",
        "period": "YTD",
    }


def override(concept: str, label: str, company_id: int = 0) -> dict[str, Any]:
    return {
        "company_id": company_id,
        "is_global": company_id == 0,
        "concept": concept,
        "statement": CFS,
        "normalized_label": label,
    }


def group(concept: str, label: str, group_id: str) -> dict[str, Any]:
    """An inferred ``concept_normalization`` row."""
    return {
        "statement": CFS,
        "concept": concept,
        "normalized_label": label,
        "group_id": group_id,
        "source": "chaining",
    }


def labels(facts: list[dict], **tables: Any) -> dict[int, str]:
    """Each fact's normalized label, by fact id."""
    years = sorted({(f["filing_id"], int(f["period_end"][:4])) for f in facts})
    data = company(
        financial_facts=facts,
        filings=[annual_filing(id, year) for id, year in dict(years).items()],
        **tables,
    )
    data.put("financial_facts_overridden", facts_overridden.run(data))
    rows = facts_normalized.run(data).filter(~pl.col("is_synthetic"))
    return dict(rows.select("id", "normalized_label").iter_rows())


def test_a_concept_chained_onto_an_overridden_line_it_sits_beside_moves_off() -> None:
    """Apple: commercial paper took other financing's label through a chain."""
    cp = "Proceeds from/(Repayments of) commercial paper, net"
    out = labels(
        [
            fact(1, 1, CP, cp, 2015, 2191),
            fact(2, 2, OTHER, "Other", 2023, -581),
            fact(3, 2, CP, cp, 2023, -3978),
        ],
        concept_normalization=[
            group(OTHER, "Other Financing Activities", "g"),
            group(CP, "Other Financing Activities", "g"),
        ],
        concept_normalization_overrides=[override(OTHER, "Other Financing Activities")],
    )
    # 2015, before other financing was printed, moves with the rest.
    assert out == {1: cp, 2: "Other Financing Activities", 3: cp}


def test_the_companys_own_override_is_never_moved() -> None:
    out = labels(
        [fact(1, 1, OTHER, "Other", 2023, -581), fact(2, 1, CP, "CP", 2023, -3978)],
        concept_normalization_overrides=[
            override(OTHER, "Other Financing Activities"),
            override(CP, "Commercial paper, net", company_id=1),
        ],
    )
    assert out == {1: "Other Financing Activities", 2: "Commercial paper, net"}


def test_a_repeated_caption_moves_the_line_with_the_most_recent_own_name() -> None:
    """Visa prints "Client incentives" for the amortization and the change."""
    amort = "v:AmortizationOfClientIncentives"
    change = "v:IncreaseDecreaseInClientIncentives"
    out = labels(
        [
            fact(1, 1, amort, "Amortization of client incentives", 2015, 50),
            fact(2, 1, change, "Volume and support incentives", 2014, -20),
            fact(3, 2, amort, "Client incentives (Note 3)", 2020, 60),
            fact(4, 2, change, "Client incentives", 2020, -30),
            fact(5, 3, amort, "Client incentives", 2023, 70),
            fact(6, 3, change, "Client incentives", 2023, -40),
        ],
        concept_normalization=[
            group(amort, "Client incentives", "amort"),
            group(change, "Client incentives", "change"),
        ],
    )
    assert out[4] == out[6] == "Client incentives"
    assert out[3] == out[5] == "Amortization of client incentives"


def test_two_concepts_with_one_amount_are_left_alone() -> None:
    """Dedup keeps either of two equal prints; nothing is lost."""
    out = labels(
        [
            fact(1, 1, "us-gaap:NetIncomeLoss", "Net income", 2023, 10),
            fact(2, 1, "us-gaap:ProfitLoss", "Net income", 2023, 10),
        ]
    )
    assert out == {1: "Net income", 2: "Net income"}


def test_a_renamed_line_moves_as_one() -> None:
    """Visa's 10-Qs and 10-Ks tag the change under two concepts of one group."""
    q, k, amort = "v:ChangeQ", "v:ChangeK", "v:Amortization"
    out = labels(
        [
            fact(1, 1, q, "Client incentives", 2022, -10),
            fact(2, 1, amort, "Client incentives", 2022, 50),
            fact(3, 2, k, "Change in client incentives", 2023, -12),
            fact(4, 2, amort, "Client incentives", 2023, 60),
            fact(5, 0, amort, "Amortization of client incentives", 2015, 40),
        ],
        concept_normalization=[
            group(q, "Client incentives", "change"),
            group(k, "Client incentives", "change"),
            group(amort, "Client incentives", "amort"),
        ],
    )
    assert out[1] == out[3] == "Change in client incentives"
    assert out[2] == out[4] == "Client incentives"


def test_of_two_globally_named_lines_the_longer_series_keeps_the_label() -> None:
    """AMD prints operating cash flow beside its continuing operations' from 2025."""
    total = "us-gaap:NetCashProvidedByUsedInOperatingActivities"
    continuing = (
        "us-gaap:NetCashProvidedByUsedInOperatingActivitiesContinuingOperations"
    )
    of_continuing = "Net cash provided by operating activities of continuing operations"
    out = labels(
        [
            fact(1, 1, total, "Net cash provided by operating activities", 2024, 3041),
            fact(2, 2, total, "Net cash provided by operating activities", 2025, 7700),
            fact(3, 2, continuing, of_continuing, 2025, 7500),
        ],
        concept_normalization_overrides=[
            override(total, "Operating Cash Flow"),
            override(continuing, "Operating Cash Flow"),
        ],
    )
    assert out == {1: "Operating Cash Flow", 2: "Operating Cash Flow", 3: of_continuing}


def test_a_concept_moves_only_where_it_was_a_line_of_its_own() -> None:
    """Broadcom: NetIncomeLoss is net income until 2016, and beside ProfitLoss once."""
    nil, pl_ = "us-gaap:NetIncomeLoss", "us-gaap:ProfitLoss"
    out = labels(
        [
            fact(1, 1, nil, "Net income", 2014, 263),
            fact(2, 2, nil, "Net income", 2015, 1364),
            fact(3, 3, pl_, "Net income (loss)", 2016, -1861),
            fact(4, 4, pl_, "Net income (loss)", 2017, 1784),
            fact(5, 4, nil, "Net income attributable to parent", 2017, 1692),
            fact(6, 5, pl_, "Net income", 2018, 12610),
            fact(7, 6, pl_, "Net income", 2019, 2724),
        ],
        concept_normalization=[
            group(nil, "Net income (loss)", "ni"),
            group(pl_, "Net income (loss)", "ni"),
        ],
    )
    assert out[5] == "Net income attributable to parent"
    assert {out[i] for i in (1, 2, 3, 4, 6, 7)} == {"Net income (loss)"}


def test_moved_periods() -> None:
    d = [date(y, 12, 31) for y in range(2010, 2020)]
    # Beside the others once out of five: only there.
    assert moved_periods(set(d[0:5]), set(d[4:10])) == {d[4]}
    # Beside them in most periods: before they begin as well.
    assert moved_periods(set(d[0:10]), set(d[3:10])) == set(d[0:10])
    # Inside their span, a period it alone covers stays with them.
    assert moved_periods({d[2], d[5], d[6]}, {d[0], d[1], d[3], d[5], d[6]}) == {
        d[5],
        d[6],
    }
    # Beside them at a year end only: the year's quarters move with it, and
    # not the year before (S&P Global's legal settlements).
    q = [date(2015, m, d) for m, d in ((3, 31), (6, 30), (9, 30), (12, 31))]
    years = {date(2014, 12, 31), date(2015, 12, 31), date(2016, 12, 31)}
    before, after = date(2014, 12, 31), date(2016, 3, 31)
    line = {before, *q, after}
    assert moved_periods(line, {q[3]}, years) == set(q)
    # Their year to date after a quarter claims it (Broadcom's dividends).
    line = {before, q[0], q[2], q[3], after, date(2016, 6, 30), date(2016, 9, 30)}
    assert moved_periods(line, {q[1], q[2], q[3]}, years) == {q[2], q[3]}
    # Quarters the others reprinted are theirs (Palantir's sales of securities).
    line = {before, q[0], q[1], q[2]}
    assert moved_periods(line, {q[2], q[3]}, years, {q[0], q[1], q[2]}) == {q[2]}


def test_note_references_are_not_part_of_a_caption() -> None:
    assert caption("Client incentives (Note 3)") == "Client incentives"
    assert caption("Payments (see Notes 2 and 17)") == "Payments"


CASH = "us-gaap:CashCashEquivalentsRestrictedCashAndRestrictedCashEquivalents"


def test_an_opening_balance_takes_its_own_line_and_the_closing_keeps_the_cash_line() -> (
    None
):
    """Apple's FY2025: one concept, one column, opened at 29,943 and closed at 35,934."""
    opening = fact(1, 1, CASH, "Cash, beginning balances", 2025, 29943)
    closing = fact(2, 1, CASH, "Cash, ending balances", 2025, 35934)
    opening["preferred_label"] = "periodStartLabel"
    closing["preferred_label"] = "periodEndLabel"
    cash = "Cash and Cash Equivalents"
    out = labels(
        [opening, closing],
        concept_normalization_overrides=[override(CASH, cash)],
    )
    assert out == {1: f"{cash} at Beginning of Period", 2: cash}


def uber_equity(*extra: tuple) -> dict[int, str]:
    """Uber's statement of equity captions its redeemable noncontrolling
    interests and its total equity "Ending balance" alike; its older 10-Ks
    called the first "Mezzanine equity, ending balance"."""
    mezz = (
        "us-gaap:TemporaryEquityCarryingAmount"
        "IncludingPortionAttributableToNoncontrollingInterests"
    )
    total = (
        "us-gaap:StockholdersEquityIncludingPortionAttributableToNoncontrollingInterest"
    )
    rows = [
        (
            1,
            1,
            mezz,
            "Mezzanine equity, beginning balance",
            2020,
            100,
            "periodStartLabel",
        ),
        (2, 1, mezz, "Mezzanine equity, ending balance", 2020, 90, "periodEndLabel"),
        (3, 1, total, "Beginning balance", 2020, 10000, "periodStartLabel"),
        (4, 1, total, "Ending balance", 2020, 12000, "periodEndLabel"),
        (5, 2, mezz, "Beginning balance", 2021, 90, "periodStartLabel"),
        (6, 2, mezz, "Ending balance", 2021, 80, "periodEndLabel"),
        (7, 2, total, "Beginning balance", 2021, 12000, "periodStartLabel"),
        (8, 2, total, "Ending balance", 2021, 15000, "periodEndLabel"),
        *extra,
    ]
    facts = []
    for id, filing_id, concept, label, year, value, role in rows:
        row = fact(id, filing_id, concept, label, year, value)
        row["statement"] = "Statement of Equity"
        row["preferred_label"] = role
        facts.append(row)
    return labels(facts)


def test_two_equity_balances_under_one_caption_stay_two_lines_with_their_openings() -> (
    None
):
    out = uber_equity()
    assert out[8] == "Ending balance"
    assert out[7] == "Beginning balance"
    assert out[6] == "Mezzanine equity, ending balance"
    assert out[5] == "Mezzanine equity, beginning balance"


def test_equity_balances_stay_apart_beside_a_line_under_their_caption() -> None:
    # A third amount under the same caption that is no balance does not
    # merge the two balances.
    issued = (
        9,
        2,
        "us-gaap:StockIssuedDuringPeriodValueNewIssues",
        "Ending balance",
        2021,
        7,
        None,
    )
    out = uber_equity(issued)
    assert out[8] == "Ending balance"
    assert out[6] == "Mezzanine equity, ending balance"


OCI = "Comprehensive Income"
AMORTIZATION = "us-gaap:OtherComprehensiveIncomeDefinedBenefitPlansNetUnamortizedGainLossArisingDuringPeriodNetOfTax"
ACTUARIAL = "us-gaap:OtherComprehensiveIncomeLossReclassificationAdjustmentFromAOCIPensionAndOtherPostretirementBenefitPlansNetOfTax"


def on_oci(row: dict) -> dict:
    return {**row, "statement": OCI}


def test_lines_another_statement_captions_apart_stay_apart() -> None:
    """Moody's comprehensive income: chaining gave the amortization of its
    pension losses and the year's net actuarial losses one label."""
    amortization = "Amortization of actuarial losses included in net income"
    out = labels(
        [
            on_oci(fact(1, 1, AMORTIZATION, amortization, 2014, 4)),
            on_oci(fact(2, 1, ACTUARIAL, "Net actuarial losses", 2014, -56)),
            on_oci(fact(3, 2, ACTUARIAL, amortization, 2024, -3)),
        ],
        concept_normalization=[
            on_oci(group(AMORTIZATION, amortization, "g")),
            on_oci(group(ACTUARIAL, amortization, "g")),
        ],
    )
    assert out[1] != out[2]
    assert {out[1], out[2]} == {amortization, "Net actuarial losses"}


def test_a_caption_another_statement_repeats_stays_one_label() -> None:
    """Comprehensive income's "Income tax effect" per component."""
    hedges = "us-gaap:OtherComprehensiveIncomeLossDerivativesQualifyingAsHedgesTax"
    pensions = "us-gaap:OtherComprehensiveIncomeLossPensionAndOtherPostretirementBenefitPlansTax"
    out = labels(
        [
            on_oci(fact(1, 1, hedges, "Income tax effect", 2023, 5)),
            on_oci(fact(2, 1, pensions, "Income tax effect", 2023, -7)),
        ]
    )
    assert out == {1: "Income tax effect", 2: "Income tax effect"}


def test_a_caption_two_lines_share_keeps_them_one_label() -> None:
    """Two concepts both printed as "Net income", one of them also under
    another caption, are not captioned apart."""
    a = "us-gaap:ProfitLoss"
    b = "us-gaap:NetIncomeLoss"
    out = labels(
        [
            on_oci(fact(1, 1, a, "Net income", 2023, 10)),
            on_oci(fact(2, 1, a, "Net income for EPS", 2022, 9)),
            on_oci(fact(3, 1, b, "Net income", 2023, 8)),
        ],
        concept_normalization=[
            on_oci(group(a, "Net income", "g")),
            on_oci(group(b, "Net income", "g")),
        ],
    )
    assert out[1] == out[3] == "Net income"


def on_income(row: dict) -> dict:
    return {**row, "statement": "Income Statement"}


def test_two_lines_global_overrides_name_alike_stay_one_line_elsewhere() -> None:
    """Tesla prints total revenues (``Revenues``) beside its revenue from
    contracts, which a global row also names Revenue: outside the cash flow
    statement that row decides, and the separation leaves them alone."""
    contracts = "us-gaap:RevenueFromContractWithCustomerExcludingAssessedTax"
    revenues = "us-gaap:Revenues"
    out = labels(
        [
            on_income(fact(1, 1, revenues, "Total revenues", 2023, 96773)),
            on_income(fact(2, 1, contracts, "Total automotive revenues", 2023, 82419)),
        ],
        concept_normalization_overrides=[
            on_income(override(revenues, "Revenue")),
            on_income(override(contracts, "Revenue")),
        ],
    )
    assert out == {1: "Revenue", 2: "Revenue"}
