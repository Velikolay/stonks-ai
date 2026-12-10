"""Periods before the first filing, built from the earliest filings' comparatives."""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any, Optional

import polars as pl

from filings.refresh.rules.prior_periods import attached_early_quarters
from filings.refresh.stages import facts_normalized, facts_overridden, quarterly, yearly

from .builders import company, frame

D = Decimal
ENDS = {1: "03-31", 2: "06-30", 3: "09-30", 4: "12-31"}


def filing(year: int, quarter: int, form: Optional[str] = None, **extra: Any) -> dict:
    """The filing for ``year``/``quarter``; ids are ``year * 10 + quarter``."""
    return {
        "id": extra.pop("id", year * 10 + quarter),
        "filing_entity_id": 1,
        "registry": "SEC",
        "number": str(year * 10 + quarter),
        "form_type": form or ("10-K" if quarter == 4 else "10-Q"),
        "filing_date": extra.pop(
            "filed", f"{year + 1}-02-15" if quarter == 4 else f"{year}-{ENDS[quarter]}"
        ),
        "fiscal_period_end": f"{year}-{ENDS[quarter]}",
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        **extra,
    }


def fact(
    id: int,
    filing: int,
    year: int,
    quarter: int,
    value: int,
    comparative: Optional[int],
    period: Optional[str] = "YTD",
    **extra: Any,
) -> dict:
    """A fact for the filing's own period, with its comparative a year back."""
    end = f"{year}-{ENDS[quarter]}"
    return {
        "id": id,
        "filing_id": filing,
        "form_type": extra.pop("form_type", "10-K" if quarter == 4 else "10-Q"),
        "concept": extra.pop("concept", "us-gaap:Revenues"),
        "label": extra.pop("label", "Revenue"),
        "value": value,
        "comparative_value": comparative,
        "period_end": end,
        "comparative_period_end": (
            f"{year - 1}-{ENDS[quarter]}" if comparative is not None else None
        ),
        "period": period,
        **extra,
    }


def run(**tables: Any) -> Any:
    data = company(**tables)
    data.put("financial_facts_overridden", facts_overridden.run(data))
    data.put("financial_facts_normalized", facts_normalized.run(data))
    return data


def revenue(frame: pl.DataFrame, label: str = "Revenue") -> list[tuple]:
    rows = frame.filter(
        (pl.col("normalized_label") == label)
        & (pl.col("axis") == "")
        & ~pl.col("is_abstract")
    )
    return (
        rows.sort("period_end")
        .select(pl.col("period_end").cast(pl.String), "value")
        .rows()
    )


def first_year_filed_from_q1() -> list[dict]:
    """Quarterly 10-Qs of 2010 and its 10-K, each printing 2009 beside it."""
    return [
        fact(1, 20101, 2010, 1, 30, 20, period="Q"),
        fact(2, 20102, 2010, 2, 31, 21, period="Q"),
        fact(3, 20102, 2010, 2, 61, 41),
        fact(4, 20103, 2010, 3, 32, 22, period="Q"),
        fact(5, 20103, 2010, 3, 93, 63),
        fact(6, 20104, 2010, 4, 130, 90),
    ]


def test_the_first_10k_comparative_is_the_prior_year() -> None:
    """The 10-K's prior-year column is placed in its own fiscal year."""
    data = run(
        filings=[filing(2010, 4)],
        financial_facts=[
            fact(1, 20104, 2010, 4, 130, 90, parent_id=2),
            fact(
                2,
                20104,
                2010,
                4,
                150,
                100,
                concept="us-gaap:GrossProfit",
                label="Gross",
            ),
        ],
    )
    out = yearly.run(data)
    assert revenue(out) == [("2009-12-31", D(90)), ("2010-12-31", D(130))]
    prior = out.filter(pl.col("period_end") == date(2009, 12, 31))
    assert set(prior["fiscal_year"]) == {2009}
    # A reprint: shown on the restated basis, sourced to the 10-K that
    # printed it, with no figure as filed.
    assert set(prior["filing_id"]) == {20104}
    assert set(prior["restated_filing_id"]) == {20104}
    assert prior["restated_value"].to_list() == prior["value"].to_list()
    assert prior["original_value"].is_null().all()
    own = out.filter(pl.col("period_end") == date(2010, 12, 31))
    assert own["original_value"].to_list() == own["value"].to_list()
    # The copy hangs below the copy of its parent, not the 2010 row.
    by_label = {r["normalized_label"]: r for r in prior.iter_rows(named=True)}
    assert by_label["Revenue"]["parent_id"] == by_label["Gross"]["id"]


def test_an_amendment_that_prints_one_statement_is_no_source_for_the_rest() -> None:
    """A 10-K/A that only tags a share count leaves the prior year to the 10-K."""
    options = dict(
        concept="us-gaap:Options",
        label="Options",
        unit="shares",
        statement="Statement of Equity",
    )
    data = run(
        filings=[filing(2010, q) for q in (1, 2, 3, 4)]
        + [filing(2010, 4, "10-K/A", id=2010400, filed="2011-05-01")],
        financial_facts=[
            *first_year_filed_from_q1(),
            fact(8, 20104, 2010, 4, 5, 721, **options),
            fact(9, 2010400, 2010, 4, 5, 712, form_type="10-K/A", **options),
        ],
    )
    assert revenue(yearly.run(data))[0] == ("2009-12-31", D(90))
    assert revenue(quarterly.run(data))[:4] == [
        ("2009-03-31", D(20)),
        ("2009-06-30", D(21)),
        ("2009-09-30", D(22)),
        ("2009-12-31", D(90 - 63)),
    ]


def test_a_year_of_prior_quarters_closes_on_the_prior_10k() -> None:
    """A company first filing in Q1 gets the year before: Q4 is the 10-K less nine months."""
    data = run(
        filings=[filing(2010, q) for q in (1, 2, 3, 4)],
        financial_facts=first_year_filed_from_q1(),
    )
    assert revenue(quarterly.run(data)) == [
        ("2009-03-31", D(20)),
        ("2009-06-30", D(21)),
        ("2009-09-30", D(22)),
        ("2009-12-31", D(90 - 63)),
        ("2010-03-31", D(30)),
        ("2010-06-30", D(31)),
        ("2010-09-30", D(32)),
        ("2010-12-31", D(130 - 93)),
    ]


def test_a_comparative_that_is_not_a_year_back_is_no_prior_period() -> None:
    late = fact(1, 20104, 2010, 4, 130, 90)
    late["comparative_period_end"] = "2010-06-30"
    data = run(filings=[filing(2010, 4)], financial_facts=[late])
    assert revenue(yearly.run(data)) == [("2010-12-31", D(130))]


def first_10q_in_q2(q1_reprint: int) -> list[dict]:
    """2010's first 10-Q is the second quarter; 2011's first quarter reprints Q1."""
    return [
        fact(2, 20102, 2010, 2, 31, None, period="Q"),
        fact(3, 20102, 2010, 2, 61, None),
        fact(4, 20103, 2010, 3, 32, None, period="Q"),
        fact(5, 20103, 2010, 3, 93, None),
        fact(6, 20104, 2010, 4, 130, None),
        fact(7, 20111, 2011, 1, 40, q1_reprint, period="Q"),
    ]


def q2_filer(q1_reprint: int) -> Any:
    return run(
        filings=[filing(2010, q) for q in (2, 3, 4)] + [filing(2011, 1)],
        financial_facts=first_10q_in_q2(q1_reprint),
    )


def test_a_prior_quarter_that_agrees_with_the_year_completes_it() -> None:
    out = quarterly.run(q2_filer(30))
    assert revenue(out)[:4] == [
        ("2010-03-31", D(30)),
        ("2010-06-30", D(31)),
        ("2010-09-30", D(32)),
        ("2010-12-31", D(37)),
    ]


def test_a_prior_quarter_on_another_basis_is_left_out() -> None:
    """Next year reprinted the quarter at 45; the year's own 10-Qs imply 30."""
    out = quarterly.run(q2_filer(45))
    assert revenue(out)[0] == ("2010-06-30", D(31))


def test_a_prior_quarter_rounded_coarser_takes_the_years_digits() -> None:
    """A reprint in millions keeps the year's own digits (30.4 from 61.4 - 31)."""
    facts = first_10q_in_q2(30_000_000)
    facts[0]["value"] = D(31_000_000)
    facts[1]["value"] = D(61_400_000)
    facts[2]["value"] = D(32_000_000)
    facts[3]["value"] = D(93_400_000)
    facts[4]["value"] = D(130_000_000)
    facts[5]["value"] = D(40_000_000)
    data = run(
        filings=[filing(2010, q) for q in (2, 3, 4)] + [filing(2011, 1)],
        financial_facts=facts,
    )
    assert revenue(quarterly.run(data))[0] == ("2010-03-31", D(30_400_000))


def test_quarters_printed_before_a_restating_amendment_stay_out() -> None:
    """The 10-K/A restated 2009 to 100, so the 10-Qs' reprints of 2009 are on the old basis.

    Without the rule, 2009's Q4 would be 100 less nine months filed before the
    restatement.
    """
    facts = [
        *first_year_filed_from_q1(),
        fact(7, 2010400, 2010, 4, 140, 100, form_type="10-K/A"),
    ]
    data = run(
        filings=[filing(2010, q) for q in (1, 2, 3, 4)]
        + [filing(2010, 4, "10-K/A", id=2010400, filed="2011-05-01")],
        financial_facts=facts,
    )
    assert revenue(yearly.run(data))[0] == ("2009-12-31", D(100))
    early = quarterly.run(data).filter(pl.col("period_end") < date(2010, 1, 1))
    assert early.is_empty()


def test_a_line_printed_twice_in_one_10k_is_no_restatement() -> None:
    """Cash at the start and end of the year share a concept (Microsoft's FY2010 10-K)."""
    cash = dict(concept="us-gaap:Cash", label="Cash", statement="Cash Flow Statement")
    facts = [
        *first_year_filed_from_q1(),
        fact(8, 20104, 2010, 4, 500, 400, period=None, **cash),
        fact(9, 20104, 2010, 4, 600, 450, period=None, **cash),
    ]
    data = run(filings=[filing(2010, q) for q in (1, 2, 3, 4)], financial_facts=facts)
    assert revenue(quarterly.run(data))[0] == ("2009-03-31", D(20))


def test_an_amendment_that_corrects_a_share_count_keeps_the_quarters() -> None:
    """Tesla's FY2011 10-K/A changed only the options exercised in 2010."""
    shares = dict(concept="us-gaap:Options", label="Options", unit="shares")
    facts = [
        *first_year_filed_from_q1(),
        fact(7, 2010400, 2010, 4, 130, 90, form_type="10-K/A"),
        fact(8, 20104, 2010, 4, 5, 721, **shares),
        fact(9, 2010400, 2010, 4, 5, 712, form_type="10-K/A", **shares),
    ]
    data = run(
        filings=[filing(2010, q) for q in (1, 2, 3, 4)]
        + [filing(2010, 4, "10-K/A", id=2010400, filed="2011-05-01")],
        financial_facts=facts,
    )
    assert revenue(quarterly.run(data))[0] == ("2009-03-31", D(20))


def test_an_amendment_that_restated_nothing_keeps_the_quarters() -> None:
    facts = [
        *first_year_filed_from_q1(),
        fact(7, 2010400, 2010, 4, 130, 90, form_type="10-K/A"),
    ]
    data = run(
        filings=[filing(2010, q) for q in (1, 2, 3, 4)]
        + [filing(2010, 4, "10-K/A", id=2010400, filed="2011-05-01")],
        financial_facts=facts,
    )
    assert revenue(quarterly.run(data))[3] == ("2009-12-31", D(27))


def test_a_balance_without_the_next_quarter_is_not_kept() -> None:
    """The prior 10-K's balance sheet is Q4 only when the first filing is Q1."""
    data = run(
        filings=[filing(2010, 2), filing(2010, 4)],
        financial_facts=[
            fact(1, 20102, 2010, 2, 500, None, statement="Balance Sheet", period=None),
            fact(2, 20104, 2010, 4, 600, 400, statement="Balance Sheet", period=None),
        ],
    )
    assert revenue(yearly.run(data))[0] == ("2009-12-31", D(400))
    assert revenue(quarterly.run(data)) == [
        ("2010-06-30", D(500)),
        ("2010-12-31", D(600)),
    ]


# --- The gap filter ------------------------------------------------------------


def quarter_row(id: int, year: int, quarter: int, **extra: Any) -> dict:
    return {
        "id": id,
        "filing_id": extra.pop("filing_id", year * 10 + quarter),
        "concept": "us-gaap:Revenues",
        "label": "Revenue",
        "normalized_label": "Revenue",
        "value": 1,
        "period_end": f"{year}-{extra.pop('end', ENDS[quarter])}",
        "fiscal_year": year,
        "fiscal_quarter": quarter,
        "source_type": "10-Q",
        **extra,
    }


def test_early_quarters_are_counted_not_measured_in_days() -> None:
    """A 16-week fourth quarter still follows the third (Costco)."""
    rows = frame(
        "quarterly_financials",
        [
            quarter_row(1, 2009, 3, end="05-10", filing_id=-1),
            quarter_row(2, 2009, 4, end="08-30", filing_id=-2),
            quarter_row(3, 2010, 1, end="11-22"),
        ],
    )
    filings = frame("filings", [filing(2010, 1) | {"fiscal_period_end": "2010-11-22"}])
    kept = attached_early_quarters(rows, filings, ["company_id", "normalized_label"])
    assert sorted(kept["id"]) == [1, 2, 3]


def test_an_early_quarter_behind_a_gap_is_dropped() -> None:
    rows = frame(
        "quarterly_financials",
        [
            quarter_row(1, 2009, 2, filing_id=-1),
            quarter_row(2, 2009, 4, filing_id=-2),
            quarter_row(3, 2010, 1),
        ],
    )
    filings = frame("filings", [filing(2010, 1)])
    kept = attached_early_quarters(rows, filings, ["company_id", "normalized_label"])
    assert sorted(kept["id"]) == [2, 3]


def test_a_prior_quarter_is_a_reprint_on_the_restated_basis() -> None:
    """No filing of its own: restated only, sourced to the 10-Q that printed it."""
    data = run(
        filings=[filing(2010, q) for q in (1, 2, 3, 4)],
        financial_facts=first_year_filed_from_q1(),
    )
    out = quarterly.run(data).filter(
        (pl.col("normalized_label") == "Revenue") & (pl.col("axis") == "")
    )
    prior = out.filter(pl.col("period_end") == date(2009, 3, 31)).row(0, named=True)
    assert prior["filing_id"] == prior["restated_filing_id"] == 20101
    assert prior["restated_value"] == prior["value"] == D(20)
    assert prior["original_value"] is None
    own = out.filter(pl.col("period_end") == date(2010, 3, 31)).row(0, named=True)
    assert own["original_value"] == own["value"] == D(30)
    assert own["restated_value"] is None


def eps_q2_filer(splits: list[dict]) -> Any:
    """2010's first 10-Q is Q2; 2011's first quarter reprints Q1's EPS."""
    eps = {"concept": "us-gaap:EarningsPerShareDiluted", "label": "Diluted EPS"}
    return run(
        filings=[filing(2010, q) for q in (2, 3, 4)] + [filing(2011, 1)],
        financial_facts=[
            fact(2, 20102, 2010, 2, D("0.31"), None, period="Q", **eps),
            fact(4, 20103, 2010, 3, D("0.32"), None, period="Q", **eps),
            fact(6, 20104, 2010, 4, D("1.30"), None, **eps),
            fact(7, 20111, 2011, 1, D("0.40"), D("0.30"), period="Q", **eps),
        ],
        filing_splits=splits,
    )


def test_a_prior_per_share_quarter_on_the_year_s_share_count_is_kept() -> None:
    out = quarterly.run(eps_q2_filer([]))
    assert revenue(out, "Diluted EPS")[0] == ("2010-03-31", D("0.30"))


def test_a_prior_per_share_quarter_across_a_split_is_left_out() -> None:
    """A split between the year's 10-Qs and next year's puts the reprint on
    another share count than the quarters beside it."""
    split = {
        "company_id": 1,
        "effective_date": "2010-12-01",
        "new_shares": 2,
        "old_shares": 1,
        "is_applied": True,
    }
    out = quarterly.run(eps_q2_filer([split]))
    assert revenue(out, "Diluted EPS")[0] == ("2010-06-30", D("0.31"))


# --- A year whose reprints stand on another basis -----------------------------


def reprinted_on_another_basis() -> Any:
    """Apple's fiscal 2009 in small: XBRL from Q3, 2011's 10-Qs reprint 2010 restated.

    Net income: Q3's nine months less the quarter are 61, the reprinted
    first two quarters 38 + 39. Other income adds up, and capital
    spending's nine months were reprinted as filed; net income on the cash
    flow statement was not (117 against 93), and EPS prints nothing to
    check against.
    """
    income = dict(concept="us-gaap:NetIncomeLoss", label="Net Income")
    other = dict(concept="us-gaap:OtherIncome", label="Other income")
    cash = dict(statement="Cash Flow Statement", **income)
    capex = dict(
        statement="Cash Flow Statement", concept="us-gaap:Capex", label="Capex"
    )
    eps = dict(
        concept="us-gaap:EarningsPerShareDiluted", label="EPS", unit="usd/shares"
    )
    facts = [
        fact(1, 20103, 2010, 3, 32, None, period="Q", **income),
        fact(2, 20103, 2010, 3, 93, None, **income),
        fact(3, 20104, 2010, 4, 130, None, **income),
        fact(4, 20111, 2011, 1, 40, 38, period="Q", **income),
        fact(5, 20112, 2011, 2, 41, 39, period="Q", **income),
        fact(6, 20112, 2011, 2, 81, 77, **income),
        fact(11, 20103, 2010, 3, 3, None, period="Q", **other),
        fact(12, 20103, 2010, 3, 9, None, **other),
        fact(13, 20104, 2010, 4, 12, None, **other),
        fact(14, 20111, 2011, 1, 3, 3, period="Q", **other),
        fact(15, 20112, 2011, 2, 3, 3, period="Q", **other),
        fact(16, 20112, 2011, 2, 6, 6, **other),
        fact(21, 20103, 2010, 3, 93, None, **cash),
        fact(22, 20104, 2010, 4, 130, None, **cash),
        fact(23, 20111, 2011, 1, 40, 38, period="Q", **cash),
        fact(24, 20112, 2011, 2, 81, 77, **cash),
        fact(25, 20113, 2011, 3, 125, 117, **cash),
        fact(26, 20103, 2010, 3, 9, None, **capex),
        fact(27, 20104, 2010, 4, 12, None, **capex),
        fact(28, 20111, 2011, 1, 4, 3, period="Q", **capex),
        fact(29, 20112, 2011, 2, 8, 6, **capex),
        fact(30, 20113, 2011, 3, 12, 9, **capex),
        fact(31, 20103, 2010, 3, D("0.32"), None, period="Q", **eps),
        fact(32, 20103, 2010, 3, D("0.93"), None, **eps),
        fact(33, 20104, 2010, 4, D("1.30"), None, **eps),
        fact(34, 20111, 2011, 1, D("0.40"), D("0.38"), period="Q", **eps),
        fact(35, 20112, 2011, 2, D("0.41"), D("0.39"), period="Q", **eps),
    ]
    return run(
        filings=[filing(2010, q) for q in (3, 4)]
        + [filing(2011, q) for q in (1, 2, 3)],
        financial_facts=facts,
    )


def year_2010(out: pl.DataFrame, label: str, statement: str) -> list[tuple]:
    rows = out.filter(
        (pl.col("normalized_label") == label)
        & (pl.col("statement") == statement)
        & (pl.col("period_end") < date(2011, 1, 1))
    )
    return (
        rows.sort("period_end").select(pl.col("period_end").cast(str), "value").rows()
    )


def test_lines_that_cannot_check_a_year_on_another_basis_keep_no_reprints() -> None:
    out = quarterly.run(reprinted_on_another_basis())
    assert year_2010(out, "Net Income", "Income Statement") == [
        ("2010-09-30", D(32)),
        ("2010-12-31", D(37)),
    ]
    # The cash flow statement's third quarter would be 93 - 77 = 16, the
    # nine months as filed less the half year as restated.
    assert year_2010(out, "Net Income", "Cash Flow Statement") == [
        ("2010-12-31", D(37)),
    ]
    assert [p for p, _ in year_2010(out, "EPS", "Income Statement")] == [
        "2010-09-30",
        "2010-12-31",
    ]
    # Capital spending's nine months were reprinted at the 9 filed, so the
    # restatement did not touch it and its reprints stay.
    assert year_2010(out, "Capex", "Cash Flow Statement") == [
        ("2010-03-31", D(3)),
        ("2010-06-30", D(3)),
        ("2010-09-30", D(3)),
        ("2010-12-31", D(3)),
    ]
    # Other income adds up to its own nine months, so its reprints stay.
    assert year_2010(out, "Other income", "Income Statement") == [
        ("2010-03-31", D(3)),
        ("2010-06-30", D(3)),
        ("2010-09-30", D(3)),
        ("2010-12-31", D(3)),
    ]


def test_a_prior_quarter_adds_up_with_an_own_six_months() -> None:
    """A Q2 10-Q that tagged only the six months (61) stands for its two
    quarters: the reprinted first quarter, 30, adds up to 93 less 32."""
    out = quarterly.run(
        run(
            filings=[filing(2010, q) for q in (2, 3, 4)] + [filing(2011, 1)],
            financial_facts=[
                fact(3, 20102, 2010, 2, 61, None),
                fact(4, 20103, 2010, 3, 32, None, period="Q"),
                fact(5, 20103, 2010, 3, 93, None),
                fact(6, 20104, 2010, 4, 130, None),
                fact(7, 20111, 2011, 1, 40, 30, period="Q"),
            ],
        )
    )
    assert revenue(out)[:4] == [
        ("2010-03-31", D(30)),
        ("2010-06-30", D(31)),
        ("2010-09-30", D(32)),
        ("2010-12-31", D(37)),
    ]


def test_income_available_to_common_does_not_contradict_a_year() -> None:
    """Quarters tagged as income available to common stockholders do not
    add up with net income's reprint, which says nothing of the year's
    basis: other lines keep their prior quarters."""
    own = dict(
        concept="us-gaap:NetIncomeLossAvailableToCommonStockholdersBasic",
        label="Net Income",
    )
    income = dict(concept="us-gaap:NetIncomeLoss", label="Net Income")
    capex = dict(
        statement="Cash Flow Statement", concept="us-gaap:Capex", label="Capex"
    )
    out = quarterly.run(
        run(
            filings=[filing(2010, q) for q in (2, 3, 4)] + [filing(2011, 1)],
            financial_facts=[
                fact(1, 20102, 2010, 2, 31, None, period="Q", **own),
                fact(2, 20102, 2010, 2, 60, None, **own),
                fact(3, 20103, 2010, 3, 32, None, period="Q", **own),
                fact(4, 20103, 2010, 3, 92, None, **own),
                fact(5, 20104, 2010, 4, 130, None, **income),
                fact(6, 20111, 2011, 1, 40, 30, period="Q", **income),
                fact(11, 20102, 2010, 2, 6, None, **capex),
                fact(12, 20103, 2010, 3, 9, None, **capex),
                fact(13, 20104, 2010, 4, 12, None, **capex),
                fact(14, 20111, 2011, 1, 4, 3, period="Q", **capex),
            ],
        )
    )
    assert [v for _, v in year_2010(out, "Capex", "Cash Flow Statement")] == [
        D(3),
        D(3),
        D(3),
        D(3),
    ]


def test_a_fourth_quarter_less_three_reprints_is_itself_a_reprint() -> None:
    """A company first filing a 10-K has its first year's quarters only as
    reprints, so that year's Q4 (130 less 93) has no figure as filed."""
    out = quarterly.run(
        run(
            filings=[filing(2010, 4)] + [filing(2011, q) for q in (1, 2, 3, 4)],
            financial_facts=[
                fact(6, 20104, 2010, 4, 130, 90),
                fact(7, 20111, 2011, 1, 40, 30, period="Q"),
                fact(8, 20112, 2011, 2, 41, 31, period="Q"),
                fact(9, 20112, 2011, 2, 81, 61),
                fact(10, 20113, 2011, 3, 42, 32, period="Q"),
                fact(11, 20113, 2011, 3, 123, 93),
                fact(12, 20114, 2011, 4, 170, 130),
            ],
        )
    )
    q4 = out.filter(pl.col("period_end") == date(2010, 12, 31)).row(0, named=True)
    assert (q4["value"], q4["original_value"], q4["restated_value"]) == (
        D(37),
        None,
        D(37),
    )
    assert q4["restated_filing_id"] == 20104


# --- A year that moves with prior quarters ------------------------------------


def restated_after_a_late_first_10q(
    shares: bool = False,
    cash_flow: bool = False,
    reprint_sign: int = 1,
    splits: tuple[dict, ...] = (),
    eps_reprints: tuple[str, str, str] = ("0.38", "0.39", "0.40"),
    amended_eps: bool = True,
    amended_income: str = "us-gaap:NetIncomeLoss",
    early_eps: str = "us-gaap:EarningsPerShareDiluted",
    q3_count: int = 100,
    annual_counts: bool = True,
    class_a: bool = False,
    nine_months_eps: bool = True,
    **tables: Any,
) -> Any:
    """Apple's fiscal 2009 in small: XBRL from Q3, a 10-K/A, restated reprints.

    The 10-K/A restated 2010 from 130 to 160, and 2011's 10-Qs reprint
    2010's quarters on that basis (38, 39, 40, where Q3 was filed at 32).
    Other income, a child of net income, the amendment left unchanged.
    With ``shares``, every quarter and year counts 100 basic and diluted
    shares. With ``cash_flow``, net income opens the cash flow statement, which the 10-Qs
    print year to date only. Without ``amended_eps`` the 10-K/A prints no
    EPS, ``amended_income`` is the concept it tags net income with, and
    ``early_eps`` the one 2011's first two 10-Qs tag EPS with.
    ``q3_count`` is the diluted count the Q3 10-Q filed; 2011's reprints
    it at 100. Without ``annual_counts`` the 10-K and 10-K/A tag no count
    for 2010. With ``class_a`` every EPS fact is also tagged for Class A.
    Without ``nine_months_eps`` the Q3 10-Q prints no nine-month EPS.
    """
    income = dict(concept="us-gaap:NetIncomeLoss", label="Net Income")
    other = dict(concept="us-gaap:OtherIncome", label="Other income")
    eps = dict(
        concept="us-gaap:EarningsPerShareDiluted", label="EPS", unit="usd/shares"
    )
    early = dict(eps, concept=early_eps)
    amended = dict(form_type="10-K/A")
    facts = [
        fact(1, 20103, 2010, 3, 32, None, period="Q", **income),
        fact(2, 20103, 2010, 3, 93, None, **income),
        fact(3, 20104, 2010, 4, 130, None, **income),
        fact(
            4,
            2010400,
            2010,
            4,
            160,
            None,
            **amended,
            **{**income, "concept": amended_income},
        ),
        fact(5, 20111, 2011, 1, 40, 38, period="Q", **income),
        fact(6, 20112, 2011, 2, 41, 39, period="Q", **income),
        fact(7, 20112, 2011, 2, 81, 77, **income),
        fact(8, 20113, 2011, 3, 42, 40, period="Q", **income),
        fact(9, 20113, 2011, 3, 123, 117, **income),
        fact(10, 20114, 2011, 4, 170, 160, **income),
        fact(11, 20103, 2010, 3, 3, None, period="Q", parent_id=1, **other),
        fact(12, 20103, 2010, 3, 9, None, parent_id=2, **other),
        fact(13, 20104, 2010, 4, 12, None, parent_id=3, **other),
        fact(14, 2010400, 2010, 4, 12, None, parent_id=4, **amended, **other),
        fact(21, 20103, 2010, 3, D("0.32"), None, period="Q", **eps),
        fact(22, 20103, 2010, 3, D("0.93"), None, **eps),
        fact(23, 20104, 2010, 4, D("1.30"), None, **eps),
        fact(25, 20111, 2011, 1, D("0.40"), D(eps_reprints[0]), period="Q", **early),
        fact(26, 20112, 2011, 2, D("0.41"), D(eps_reprints[1]), period="Q", **early),
        fact(27, 20113, 2011, 3, D("0.42"), D(eps_reprints[2]), period="Q", **eps),
    ]
    if not nine_months_eps:
        facts = [f for f in facts if f["id"] != 22]
    if amended_eps:
        facts.append(fact(24, 2010400, 2010, 4, D("1.60"), None, **amended, **eps))
    if class_a:
        cls = dict(axis="Class", member="ClassA", member_label="Class A")
        facts += [
            {**f, "id": f["id"] + 100, **cls}
            for f in list(facts)
            if f["concept"].startswith("us-gaap:EarningsPerShare")
        ]
        # 2011's 10-Qs print 2010's quarter by class beside their own.
        facts += [
            fact(130 + q, 20110 + q, 2010, q, D(v), None, period="Q", **eps, **cls)
            for q, v in zip((1, 2, 3), eps_reprints)
        ]
    if cash_flow:
        flow = dict(statement="Cash Flow Statement", **income)
        facts += [
            fact(41, 20103, 2010, 3, 93, None, **flow),
            fact(42, 20104, 2010, 4, 130, None, **flow),
            fact(43, 2010400, 2010, 4, 160, None, **amended, **flow),
            fact(44, 20111, 2011, 1, 40, 38 * reprint_sign, period="Q", **flow),
            fact(45, 20112, 2011, 2, 81, 77 * reprint_sign, **flow),
            fact(46, 20113, 2011, 3, 123, 117 * reprint_sign, **flow),
            fact(47, 20114, 2011, 4, 170, 160, **flow),
        ]
    if shares:
        count = dict(
            concept="us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding",
            label="Diluted shares",
            unit="shares",
        )
        facts += [
            fact(31, 20103, 2010, 3, q3_count, None, period="Q", **count),
            fact(32, 20103, 2010, 3, 100, None, **count),
            *(
                [
                    fact(33, 20104, 2010, 4, 100, None, **count),
                    fact(34, 2010400, 2010, 4, 100, None, **amended, **count),
                ]
                if annual_counts
                else []
            ),
            fact(35, 20111, 2011, 1, 100, 100, period="Q", **count),
            fact(36, 20112, 2011, 2, 100, 100, period="Q", **count),
            fact(37, 20113, 2011, 3, 100, 100, period="Q", **count),
            fact(38, 20114, 2011, 4, 100, 100, **count),
        ]
        basic = dict(
            count,
            concept="us-gaap:WeightedAverageNumberOfSharesOutstandingBasic",
            label="Basic shares",
        )
        facts += [
            fact(row_id + 20, filing_id, year, q, 100, comparative, **extra, **basic)
            for row_id, filing_id, year, q, comparative, extra in [
                (31, 20103, 2010, 3, None, dict(period="Q")),
                (32, 20103, 2010, 3, None, {}),
                *(
                    [
                        (33, 20104, 2010, 4, None, {}),
                        (34, 2010400, 2010, 4, None, amended),
                    ]
                    if annual_counts
                    else []
                ),
                (35, 20111, 2011, 1, 100, dict(period="Q")),
                (36, 20112, 2011, 2, 100, dict(period="Q")),
                (37, 20113, 2011, 3, 100, dict(period="Q")),
                (38, 20114, 2011, 4, 100, {}),
            ]
        ]
    return run(
        filings=[filing(2010, 3), filing(2010, 4)]
        + [filing(2010, 4, "10-K/A", id=2010400, filed="2011-03-01")]
        + [filing(2011, q) for q in (1, 2, 3, 4)],
        financial_facts=facts,
        filing_splits=list(splits),
        **tables,
    )


def moved_2010(out: pl.DataFrame, label: str) -> list[tuple]:
    rows = out.filter(
        (pl.col("normalized_label") == label)
        & (pl.col("period_end") < date(2011, 1, 1))
        & pl.col("value").is_not_null()
    )
    return rows.sort("period_end").select("value", "original_value").rows()


def test_a_year_with_prior_quarters_moves_onto_the_reprints() -> None:
    """Q4 is the 10-K/A less the reprints, not the 10-K/A less quarters filed before it."""
    out = quarterly.run(restated_after_a_late_first_10q())
    assert moved_2010(out, "Net Income") == [
        (D(38), None),
        (D(39), None),
        (D(40), D(32)),
        (D(160 - 117), D(130 - 93)),
    ]
    # A line the amendment left alone keeps the original 10-K's Q4, and
    # points at net income's Q4, which is the amendment's.
    other_q4 = out.filter(
        (pl.col("normalized_label") == "Other income")
        & (pl.col("period_end") == date(2010, 12, 31))
    )
    assert other_q4["value"].to_list() == [D(3)]
    assert set(other_q4["parent_id"]).issubset(set(out["id"]))


def test_per_share_reprints_of_an_off_basis_year_stay_out() -> None:
    """Without share counts no reprint can be checked, so EPS stays as filed."""
    out = quarterly.run(restated_after_a_late_first_10q())
    eps = out.filter(
        (pl.col("normalized_label") == "EPS")
        & (pl.col("period_end") < date(2011, 1, 1))
    )
    assert eps.sort("period_end")["period_end"].to_list() == [
        date(2010, 9, 30),
        date(2010, 12, 31),
    ]
    assert eps.sort("period_end")["value"][0] == D("0.32")


def test_eps_follows_a_moved_year_where_shares_check_the_reprints() -> None:
    """Each reprint is the restated income over the quarter's own count, so
    the quarters follow, and Q4 is the 10-K/A less them."""
    out = quarterly.run(restated_after_a_late_first_10q(shares=True))
    assert moved_2010(out, "EPS") == [
        (D("0.38"), None),
        (D("0.39"), None),
        (D("0.40"), D("0.32")),
        (D("1.60") - D("1.17"), D("1.30") - D("0.93")),
    ]


def test_a_moved_eps_q4_after_an_old_split_stays_on_one_count() -> None:
    """Every filing came after the split: the 10-K/A and the reprints are
    put on the count before it alike, and Q4 is their plain difference."""
    split = {
        "company_id": 1,
        "effective_date": "2005-06-01",
        "new_shares": 3,
        "old_shares": 1,
        "is_applied": True,
    }
    out = quarterly.run(restated_after_a_late_first_10q(shares=True, splits=(split,)))
    assert moved_2010(out, "EPS")[-1] == (D("0.43"), D("0.37"))


def test_eps_reprinted_across_a_split_stays_as_filed() -> None:
    """Reprints on twice the shares disagree with the quarter's own count."""
    out = quarterly.run(
        restated_after_a_late_first_10q(
            shares=True, eps_reprints=("0.19", "0.20", "0.20")
        )
    )
    eps = out.filter(
        (pl.col("normalized_label") == "EPS")
        & (pl.col("period_end") < date(2011, 1, 1))
    )
    assert sorted(eps["period_end"].to_list()) == [
        date(2010, 9, 30),
        date(2010, 12, 31),
    ]
    assert all(v == o for v, o in eps.select("value", "original_value").rows())


def test_a_cash_flow_line_follows_on_its_year_to_date_reprints() -> None:
    """The 10-Qs print cash flow year to date, so the year is decided on
    the nine months: 93 filed, 117 reprinted, and the quarters follow."""
    out = quarterly.run(restated_after_a_late_first_10q(cash_flow=True))
    rows = out.filter(
        (pl.col("statement") == "Cash Flow Statement")
        & (pl.col("period_end") < date(2011, 1, 1))
    )
    assert rows.sort("period_end").select("value", "original_value").rows() == [
        (D(38), None),
        (D(39), None),
        (D(40), None),
        (D(160 - 117), D(130 - 93)),
    ]


def test_a_cash_flow_reprint_with_the_other_sign_moves_nothing() -> None:
    """Nine months of 93 and a 10-K of 160 against a reprint of -117: the
    reprint is tagged with the other sign, so the quarters stay as filed."""
    out = quarterly.run(
        restated_after_a_late_first_10q(cash_flow=True, reprint_sign=-1)
    )
    rows = out.filter(
        (pl.col("statement") == "Cash Flow Statement")
        & (pl.col("period_end") < date(2011, 1, 1))
        & pl.col("value").is_not_null()
    )
    assert rows.select("value", "original_value").rows() == [(D(130 - 93), D(130 - 93))]


def test_eps_on_two_concepts_follows_once() -> None:
    """A label whose first quarters tag basic-and-diluted EPS and whose
    third tags diluted is one line: its year follows once, one row a quarter."""
    out = quarterly.run(
        restated_after_a_late_first_10q(
            shares=True, early_eps="us-gaap:EarningsPerShareBasicAndDiluted"
        )
    )
    eps = out.filter(
        (pl.col("normalized_label") == "EPS")
        & (pl.col("period_end") < date(2011, 1, 1))
    )
    assert eps.group_by("period_end").len()["len"].max() == 1
    assert moved_2010(out, "EPS")[-1] == (D("0.43"), D("0.37"))


def test_a_moved_line_amended_under_another_concept_has_one_q4() -> None:
    """The 10-K/A tags net income as ProfitLoss: Q4 is still one row, the
    amendment less the reprints beside the 10-K less the quarters filed."""
    out = quarterly.run(
        restated_after_a_late_first_10q(amended_income="us-gaap:ProfitLoss")
    )
    q4 = out.filter(
        (pl.col("normalized_label") == "Net Income")
        & (pl.col("period_end") == date(2010, 12, 31))
    )
    assert q4.select("value", "original_value").rows() == [(D(43), D(37))]


def test_eps_stays_as_filed_where_its_restated_q4_misses_the_shares() -> None:
    """The 10-K/A prints no EPS, so the reprints would leave Q4 at the
    original 1.30 less 1.17, 0.13, where 43 over 100 shares is 0.43."""
    out = quarterly.run(restated_after_a_late_first_10q(shares=True, amended_eps=False))
    eps = out.filter(
        (pl.col("normalized_label") == "EPS")
        & (pl.col("period_end") < date(2011, 1, 1))
    ).sort("period_end")
    assert eps.select("value", "original_value", "restated_value").rows() == [
        (D("0.32"), D("0.32"), D("0.40")),
        (D("0.37"), D("0.37"), None),
    ]


def test_a_reprint_with_the_other_sign_restates_nothing() -> None:
    """Next year's 10-Qs tag the quarters with the other sign: nothing is
    kept beside them as a later figure."""
    filings = [filing(2010, q) for q in (1, 2, 3, 4)] + [
        filing(2011, q) for q in (1, 2, 3)
    ]
    facts = [
        fact(q, 20100 + q, 2010, q, 29 + q, None, period="Q") for q in (1, 2, 3)
    ] + [fact(4, 20104, 2010, 4, 130, None)]
    facts += [
        fact(10 + q, 20110 + q, 2011, q, 39 + q, -(29 + q), period="Q")
        for q in (1, 2, 3)
    ]
    out = quarterly.run(run(filings=filings, financial_facts=facts))
    year = out.filter(pl.col("period_end") < date(2011, 1, 1)).sort("period_end")
    assert year.select("value", "restated_value").rows() == [
        (D(30), None),
        (D(31), None),
        (D(32), None),
        (D(37), None),
    ]


def next_10k_tag(value: str) -> dict:
    """The 2011 10-K's XBRL tagging 2010's fourth quarter of diluted EPS."""
    return dict(
        source_documents=[
            {
                "id": 1,
                "accession": "20114",
                "document_type": "xbrl",
                "form_type": "10-K",
            }
        ],
        document_cells=[
            {
                "document_id": 1,
                "row_label": "us-gaap:EarningsPerShareDiluted",
                "period_end": "2010-12-31",
                "period_months": 3,
                "value": float(value),
                "unit": "per_share",
            }
        ],
    )


def test_a_moved_eps_q4_is_the_next_10k_tag_where_it_agrees() -> None:
    out = quarterly.run(
        restated_after_a_late_first_10q(shares=True, **next_10k_tag("0.44"))
    )
    q4 = out.filter(
        (pl.col("normalized_label") == "EPS")
        & (pl.col("period_end") == date(2010, 12, 31))
    ).row(0, named=True)
    assert (q4["value"], q4["source_type"]) == (D("0.44"), "10-K")


def test_a_next_10k_tag_after_a_split_is_not_the_moved_q4() -> None:
    """A 5% stock dividend before the 2011 10-K puts its tag of 0.41 on
    another count than the 0.43 the amendment and the reprints give."""
    dividend = {
        "company_id": 1,
        "effective_date": "2011-12-01",
        "new_shares": 21,
        "old_shares": 20,
        "is_applied": True,
    }
    out = quarterly.run(
        restated_after_a_late_first_10q(
            shares=True, splits=(dividend,), **next_10k_tag("0.41")
        )
    )
    q4 = out.filter(
        (pl.col("normalized_label") == "EPS")
        & (pl.col("period_end") == date(2010, 12, 31))
    ).row(0, named=True)
    assert (q4["value"], q4["source_type"]) == (D("0.43"), "calculated")


def test_a_moved_eps_q4_backs_out_shares_on_the_reprinted_counts() -> None:
    """Meta's 2016 in small: the Q3 10-Q filed 98 diluted shares, which the
    2011 10-Q reprinted at 100 on the restated basis. On the count filed,
    Q4's count backs out at 102 and its EPS at 0.42; on the reprint, 0.43,
    which the 10-K/A less the reprints gives too."""
    out = quarterly.run(restated_after_a_late_first_10q(shares=True, q3_count=98))
    assert moved_2010(out, "EPS")[-1][0] == D("0.43")


def test_a_moved_eps_q4_nothing_confirms_stays_as_filed() -> None:
    """No count for the year: Q4 would be the 10-K/A less the reprints
    alone, so the year's EPS stays as filed."""
    out = quarterly.run(
        restated_after_a_late_first_10q(shares=True, annual_counts=False)
    )
    eps = out.filter(
        (pl.col("normalized_label") == "EPS")
        & (pl.col("period_end") < date(2011, 1, 1))
    ).sort("period_end")
    assert [v == o for v, o in eps.select("value", "original_value").rows()] == [
        True,
        True,
    ]


def test_a_moved_eps_q4_with_no_q4_as_filed_is_still_checked() -> None:
    """No nine months filed leaves no Q4 as filed, and the 10-K's 1.30 less
    the reprints is 0.13 where 43 over 100 shares is 0.43: the year goes
    back to its quarters as filed, which have no Q4."""
    out = quarterly.run(
        restated_after_a_late_first_10q(
            shares=True, amended_eps=False, nine_months_eps=False
        )
    )
    assert moved_2010(out, "EPS") == [(D("0.32"), D("0.32"))]


def test_a_year_back_on_its_quarters_as_filed_keeps_their_source() -> None:
    """The own 10-K tagged Q4 at 0.38, so the as-filed Q4 is that tag; when
    the restated Q4 fails, the tag is shown as the 10-K's, not as
    calculated."""
    out = quarterly.run(
        restated_after_a_late_first_10q(
            shares=True,
            amended_eps=False,
            source_documents=[
                {
                    "id": 1,
                    "accession": "20104",
                    "document_type": "xbrl",
                    "form_type": "10-K",
                }
            ],
            document_cells=[
                {
                    "document_id": 1,
                    "row_label": "us-gaap:EarningsPerShareDiluted",
                    "period_end": "2010-12-31",
                    "period_months": 3,
                    "value": 0.38,
                    "unit": "per_share",
                }
            ],
        )
    )
    q4 = out.filter(
        (pl.col("normalized_label") == "EPS")
        & (pl.col("period_end") == date(2010, 12, 31))
    ).row(0, named=True)
    assert (q4["value"], q4["source_type"]) == (D("0.38"), "10-K")


def test_a_child_of_a_line_amended_under_another_concept_has_its_parent() -> None:
    """The 10-K/A tags net income as ProfitLoss: other income's Q4 points
    at that row, and no row points outside the table."""
    out = quarterly.run(
        restated_after_a_late_first_10q(amended_income="us-gaap:ProfitLoss")
    )
    parents = set(out["parent_id"].drop_nulls())
    assert parents <= set(out["id"])
    q4 = out.filter(
        (pl.col("normalized_label") == "Other income")
        & (pl.col("period_end") == date(2010, 12, 31))
    ).row(0, named=True)
    parent = out.filter(pl.col("id") == q4["parent_id"]).row(0, named=True)
    assert parent["concept"] == "us-gaap:ProfitLoss"


def class_a_2010(out: pl.DataFrame) -> list[tuple]:
    rows = out.filter(
        (pl.col("member") == "Class A")
        & (pl.col("period_end") < date(2011, 1, 1))
        & pl.col("value").is_not_null()
    )
    return rows.sort("period_end").select("value", "original_value").rows()


def test_eps_by_class_follows_its_line() -> None:
    """Class A's reprints follow with the line, so its four quarters stand
    on one basis: Q4 is the 10-K/A less them, as the line's is."""
    out = quarterly.run(restated_after_a_late_first_10q(shares=True, class_a=True))
    assert class_a_2010(out) == [
        (D("0.38"), None),
        (D("0.39"), None),
        (D("0.40"), D("0.32")),
        (D("1.60") - D("1.17"), D("1.30") - D("0.93")),
    ]


def test_eps_by_class_goes_back_with_its_line() -> None:
    """Nothing confirms the line's restated Q4, so Class A stays as filed too."""
    out = quarterly.run(
        restated_after_a_late_first_10q(shares=True, amended_eps=False, class_a=True)
    )
    assert [v == o for v, o in class_a_2010(out)] == [True, True]


def parents_table(*rows: tuple) -> pl.DataFrame:
    return pl.DataFrame(
        [
            dict(
                id=i,
                parent_id=parent,
                statement="Comprehensive Income",
                concept=concept,
                normalized_label="FX",
                axis="",
                member="",
                period_end=date(2019, 9, 30),
            )
            for i, parent, concept in rows
        ]
    )


def test_a_row_whose_parent_shares_its_label_is_not_its_own_parent() -> None:
    """Amazon's FX translation is tagged under two concepts on one label,
    the duplicate the child's parent: the only row of that label is the
    child, which keeps its parent rather than pointing at itself."""
    facts = parents_table((4, None, "Fx"))
    rows = parents_table((2, 4, "ForeignCurrencyLoss"))
    out = quarterly.with_parents_in_table(rows, facts)
    assert out["parent_id"].to_list() == [4]


def test_a_row_whose_parent_left_points_at_its_twin() -> None:
    """The parent's line is in the table on its own concept, beside
    another concept of the label, and the row points there."""
    facts = parents_table((9, None, "Fx"))
    rows = parents_table((2, 9, "Child"), (6, None, "Other"), (5, None, "Fx"))
    rows = rows.with_columns(
        normalized_label=pl.when(pl.col("id") == 2)
        .then(pl.lit("Child"))
        .otherwise(pl.col("normalized_label"))
    )
    out = quarterly.with_parents_in_table(rows, facts)
    assert out.filter(pl.col("id") == 2)["parent_id"].to_list() == [5]
