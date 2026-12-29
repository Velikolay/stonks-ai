"""The inputs ratios are computed from, and the ratios (docs/ratios.md,
sections 3 and 4).

An input is one figure per company and period under one key. Which line,
concept or KPI it is read from is config (``ratio-input-sources.csv``);
what an input is, its kind and its unit, is here, and the loader refuses a
row that names an input this catalog lacks.

A ratio is a formula over the inputs (:mod:`filings.ratios.formulas`), the
spans it is computed for, and how the API labels it. A formula is code, so
a new ratio is a row here and a refresh, and the API serves this registry
so the UI holds no list of its own.

A market ratio holds a price (docs/ratios.md, section 3, Market ratios):
it is computed once per fiscal period at the period's last close, like any
other ratio, from the market inputs the stage reads from the company's
first priced listing (:data:`MARKET_INPUTS`), and every trading day from
the day's close and the bases known that day (``derived.valuation_bases``),
by the SQL expression it holds beside its formula (:attr:`Ratio.daily`).
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Literal, Optional

from .formulas import (
    QUARTERLY,
    TTM,
    YEARLY,
    AfterTax,
    Amount,
    Change,
    Combination,
    Expression,
    Growth,
    Over,
    Quotient,
    Sum,
    inputs_of,
    of,
)

#: A flow covers a span and adds up over quarters; a balance is at the
#: period's end; an average (a weighted share count) is over the span and
#: does not add up.
Kind = Literal["flow", "balance", "average"]
#: An amount in the company's reporting currency, one per share, a count of
#: shares, another count (employees), or a rate in percent (the consensus'
#: expected growth).
Unit = Literal["currency", "per_share", "shares", "count", "percent"]


@dataclass(frozen=True)
class Input:
    key: str
    label: str
    kind: Kind
    unit: Unit
    description: str
    #: Stored without its sign: filers tag it either way (an unamortized
    #: debt discount, which Alphabet's FY2024 10-K tags as -118 million and
    #: its FY2021 10-K as 156).
    magnitude: bool = False

    @property
    def has_ttm(self) -> bool:
        """A trailing twelve months is the sum of four quarters, of a flow:
        an amount, or a per-share figure, which is on today's share count
        first (docs/ratios.md, section 5), so a year that straddles a split
        adds like to like; and of an average (a weighted share count), the
        mean of its four quarters, which the per-share ratios divide by."""
        return (
            self.kind == "flow" and self.unit in ("currency", "per_share")
        ) or self.kind == "average"


def _flow(key: str, label: str, description: str) -> Input:
    return Input(key, label, "flow", "currency", description)


def _balance(key: str, label: str, description: str) -> Input:
    return Input(key, label, "balance", "currency", description)


INPUTS: dict[str, Input] = {
    i.key: i
    for i in (
        _flow("revenue", "Revenue", "Total revenues, as the statements read them"),
        _flow(
            "cost_of_revenue",
            "Cost of revenue",
            "Cost of revenue, of sales or of goods and services sold",
        ),
        _flow(
            "gross_profit",
            "Gross profit",
            "As tagged, else revenue less cost of revenue",
        ),
        _flow("operating_income", "Operating income", "Operating income (loss)"),
        _flow(
            "pretax_income",
            "Income before tax",
            "Income from continuing operations before income taxes",
        ),
        _flow("income_tax", "Income tax", "The provision for income taxes"),
        _flow(
            "net_income",
            "Net income",
            "Net income attributable to the parent, as the statements read it",
        ),
        _flow(
            "research_development",
            "Research and development",
            "Research and development expense",
        ),
        _flow("interest_expense", "Interest expense", "Interest expense, gross"),
        _flow(
            "depreciation_amortization",
            "Depreciation and amortization",
            "Depreciation and amortization, from the cash flow statement",
        ),
        _flow(
            "stock_based_compensation",
            "Stock-based compensation",
            "Share-based compensation added back on the cash flow statement",
        ),
        _flow(
            "operating_cash_flow",
            "Operating cash flow",
            "Net cash from operating activities, the continuing operations'",
        ),
        _flow(
            "capital_expenditures",
            "Capital expenditures",
            "Purchases of property and equipment, a positive amount",
        ),
        _flow(
            "dividends_paid",
            "Dividends paid",
            "Dividends paid to shareholders, a positive amount",
        ),
        _flow(
            "share_repurchases",
            "Share repurchases",
            "Common stock repurchased, a positive amount",
        ),
        Input(
            "eps_diluted",
            "Diluted EPS",
            "flow",
            "per_share",
            "Diluted earnings per share, as first printed, on today's share count",
        ),
        Input(
            "diluted_shares",
            "Diluted shares",
            "average",
            "shares",
            "Weighted average diluted shares outstanding",
        ),
        Input(
            "basic_shares",
            "Basic shares",
            "average",
            "shares",
            "Weighted average basic shares outstanding",
        ),
        Input(
            "shares_outstanding",
            "Shares outstanding",
            "balance",
            "shares",
            "Common shares outstanding, every class: the cover page's count "
            "a few weeks after the period, else the balance sheet's at its "
            "end, else the weighted basic count (approximate)",
        ),
        _balance("total_assets", "Total assets", "Total assets"),
        _balance("total_liabilities", "Total liabilities", "Total liabilities"),
        _balance(
            "equity",
            "Equity",
            "Stockholders' equity attributable to the parent",
        ),
        _balance(
            "noncontrolling_interest",
            "Noncontrolling interest",
            "Noncontrolling interests, redeemable ones included",
        ),
        _balance(
            "equity_incl_nci",
            "Total equity",
            "Equity including noncontrolling interests",
        ),
        _balance("current_assets", "Current assets", "Total current assets"),
        _balance(
            "current_liabilities", "Current liabilities", "Total current liabilities"
        ),
        _balance("cash", "Cash", "Cash and cash equivalents"),
        _balance(
            "short_term_investments",
            "Short-term investments",
            "Current marketable securities and short-term investments",
        ),
        _balance("receivables", "Receivables", "Accounts receivable, net, current"),
        _balance("inventory", "Inventory", "Inventories"),
        _balance("payables", "Payables", "Accounts payable, current"),
        _balance("goodwill", "Goodwill", "Goodwill"),
        _balance(
            "intangibles",
            "Intangible assets",
            "Intangible assets other than goodwill, net",
        ),
        _balance(
            "total_debt",
            "Total debt",
            "Long-term debt, short-term debt and finance leases; operating "
            "leases left out",
        ),
        _balance(
            "long_term_debt",
            "Long-term debt",
            "Notes, bonds and term loans, the current portion included, at "
            "carrying amount",
        ),
        _balance(
            "short_term_debt",
            "Short-term debt",
            "Commercial paper, bank borrowings and lines of credit",
        ),
        _balance(
            "finance_lease_liabilities",
            "Finance lease liabilities",
            "Finance lease liabilities, capital leases before ASC 842, and an "
            "IFRS filer's lease liabilities",
        ),
        _balance(
            "debt_principal",
            "Debt principal",
            "Principal of long-term debt: the maturity table's sum, else the "
            "gross amount the debt note tags",
        ),
        Input(
            "debt_discount",
            "Unamortized debt discount",
            "balance",
            "currency",
            "Unamortized discount, premium and issuance costs of long-term "
            "debt, net, without its sign",
            magnitude=True,
        ),
        _balance(
            "debt_principal_net",
            "Debt principal less discount",
            "Debt principal less the unamortized discount and costs: what "
            "long-term debt's carrying amount should be",
        ),
        _balance(
            "debt_fair_value",
            "Fair value of debt",
            "Fair value of long-term debt, as the notes tag it",
        ),
        _flow(
            "debt_net_issuance",
            "Net debt issuance",
            "Debt issued less debt repaid, from the cash flow statement; "
            "finance lease payments left out",
        ),
        Input(
            "employees",
            "Employees",
            "balance",
            "count",
            "Employees at the period's end",
        ),
        Input(
            "price",
            "Price",
            "balance",
            "per_share",
            "The close of the company's first priced listing on the period's "
            "last trading day, on today's share count",
        ),
        _balance(
            "market_cap",
            "Market capitalization",
            "The period's close times shares outstanding at its end, both on "
            "today's share count",
        ),
        Input(
            "dividends_per_share",
            "Dividends per share",
            "flow",
            "per_share",
            "Cash dividends per share with an ex-date in the period, from the "
            "listing's price actions, on today's share count",
        ),
        Input(
            "forward_eps",
            "Forward EPS",
            "balance",
            "per_share",
            "The analysts' consensus EPS for the twelve months after the "
            "period's last trading day, as known that day: the next fiscal "
            "year not yet reported blended with the one after by the share "
            "of it still ahead, on today's share count",
        ),
        Input(
            "forward_eps_fy1",
            "Consensus EPS, current fiscal year",
            "balance",
            "per_share",
            "The consensus EPS of the first fiscal year not yet reported on "
            "the period's last trading day",
        ),
        Input(
            "forward_eps_fy2",
            "Consensus EPS, next fiscal year",
            "balance",
            "per_share",
            "The consensus EPS of the fiscal year after it",
        ),
        Input(
            "eps_year_ago",
            "EPS a year ago, the consensus' basis",
            "balance",
            "per_share",
            "The last reported fiscal year's EPS as the estimates provider "
            "gives it beside the consensus, on the analysts' basis (often "
            "adjusted)",
        ),
        _balance(
            "forward_revenue",
            "Forward revenue",
            "The consensus revenue for the twelve months after the period's "
            "last trading day, blended as forward EPS is",
        ),
        _balance(
            "forward_revenue_fy1",
            "Consensus revenue, current fiscal year",
            "The consensus revenue of the first fiscal year not yet reported",
        ),
        _balance(
            "forward_revenue_fy2",
            "Consensus revenue, next fiscal year",
            "The consensus revenue of the fiscal year after it",
        ),
        _balance(
            "revenue_year_ago",
            "Revenue a year ago, the consensus' basis",
            "The last reported fiscal year's revenue as the estimates "
            "provider gives it beside the consensus",
        ),
        Input(
            "forward_eps_growth",
            "Expected EPS growth",
            "balance",
            "percent",
            "The yearly EPS growth the consensus expects: from the current "
            "fiscal year to the furthest of the third to fifth it holds, "
            "else the long-term rate the provider or a public page gives",
        ),
    )
}

#: The inputs read from the company's first priced listing, for every
#: priced company, and never from ``ratio-input-sources.csv``.
MARKET_INPUTS = ("price", "market_cap", "dividends_per_share")

#: The inputs read from the analysts' consensus of the company's first
#: priced listing at each period's last trading day (the estimates
#: pipeline's ``forward_bases``), and never from ``ratio-input-sources.csv``.
FORWARD_INPUTS = (
    "forward_eps",
    "forward_eps_fy1",
    "forward_eps_fy2",
    "eps_year_ago",
    "forward_revenue",
    "forward_revenue_fy1",
    "forward_revenue_fy2",
    "revenue_year_ago",
    "forward_eps_growth",
)


#: How a ratio reads: a percent (45.3 is 45.3%), a multiple (1.8x), days,
#: an amount in the company's reporting currency, or one per share in it,
#: on today's share count.
RatioUnit = Literal["percent", "multiple", "days", "currency", "per_share"]

CATEGORIES = (
    "profitability",
    "returns",
    "leverage",
    "liquidity",
    "efficiency",
    "cash_flow",
    "growth",
    "per_share",
    "payout",
    "valuation",
)

ALL_SPANS = (QUARTERLY, TTM, YEARLY)
LONG_SPANS = (TTM, YEARLY)
BALANCE_SPANS = (QUARTERLY, YEARLY)


@dataclass(frozen=True)
class Ratio:
    key: str
    label: str
    category: str
    unit: RatioUnit
    #: The granularities it is computed for: a return over an average
    #: balance needs a year's span, a balance ratio is at a quarter's end.
    granularities: tuple[str, ...]
    #: The formula as a reader sees it, over the input keys.
    formula: str
    expression: Expression
    description: str
    #: A market ratio's value on a trading day, as SQL over the day's price
    #: on today's share count (``p``) and the columns of the base known
    #: that day (``derived.valuation_bases``); None for a period ratio.
    daily: Optional[str] = None

    @property
    def daily_positive(self) -> tuple[str, ...]:
        """The figures the daily value needs above zero, as SQL: the terms of
        its leading ``CASE WHEN ... > 0`` (a quotient's denominator, PEG's
        two, a growth rate's base year). A day with no value where one of
        them is at or below zero is a loss or a deficit, not a day without
        figures; a ratio with no condition gives none."""
        found = _CONDITION.match(self.daily or "")
        if not found:
            return ()
        terms = found.group(1).split(" AND ")
        out = []
        for term in terms:
            positive = _POSITIVE.fullmatch(term)
            if not positive:
                raise ValueError(f"{self.key}: no positive term in {term!r}")
            out.append(positive.group(1))
        return tuple(out)

    @property
    def daily_below_zero(self) -> Optional[str]:
        """SQL that is 1 on a day where a figure of :attr:`daily_positive` is
        at or below zero, else 0 (a day with no such figure too), over the
        columns ``daily`` reads; none for a ratio with no condition."""
        terms = self.daily_positive
        if not terms:
            return None
        whens = " ".join(f"WHEN {t} <= 0 THEN 1" for t in terms)
        return f"CASE {whens} ELSE 0 END"

    @property
    def daily_figures(self) -> Optional[str]:
        """:attr:`daily_positive` in words (:data:`DAILY_FIGURES`): "trailing
        EPS" for a P/E."""
        terms = self.daily_positive
        return " or ".join(DAILY_FIGURES[t] for t in terms) if terms else None

    @property
    def family(self) -> str:
        """``period``: computed per fiscal period from fundamentals alone;
        ``market``: a price over a base, per fiscal period at its last
        close and every trading day."""
        return "period" if self.daily is None else "market"


def _ratio(
    key: str,
    label: str,
    category: str,
    unit: RatioUnit,
    granularities: tuple[str, ...],
    formula: str,
    expression: Expression,
    description: str,
) -> Ratio:
    return Ratio(
        key, label, category, unit, granularities, formula, expression, description
    )


def _of_revenue(key: str, label: str, *numerator: str, formula: str) -> Ratio:
    return _ratio(
        key,
        label,
        "profitability",
        "percent",
        ALL_SPANS,
        formula,
        Quotient(of("span", *numerator), of("span", "revenue"), "percent"),
        f"{label}: {formula}, over the span",
    )


def _growth(key: str, label: str, *keys: str, formula: str) -> Ratio:
    return _ratio(
        key,
        label,
        "growth",
        "percent",
        ALL_SPANS,
        formula,
        Growth(of("span", *keys)),
        f"{label}: the span against the same span a year before",
    )


def _per_share(
    key: str,
    label: str,
    granularities: tuple[str, ...],
    formula: str,
    amount: Sum,
    shares: Sum,
    description: str,
) -> Ratio:
    return _ratio(
        key,
        label,
        "per_share",
        "per_share",
        granularities,
        formula,
        Quotient(amount, shares, "multiple"),
        description,
    )


#: A market ratio's SQL reads the day's price on today's share count, ``p``,
#: and the base's columns by name (filings/db/ratios.py).
_MARKET_CAP = "(p * shares)"
_EV = "(p * shares + total_debt - cash_and_investments + noncontrolling_interest)"


def _over(numerator: str, denominator: str) -> str:
    """SQL for a quotient whose denominator must be positive."""
    return f"CASE WHEN {denominator} > 0 THEN {numerator} / {denominator} END"


#: A daily expression's condition, and one of its terms (``Ratio.daily_positive``).
_CONDITION = re.compile(r"CASE WHEN (.+?) THEN ")
_POSITIVE = re.compile(r"(.+) > 0")

#: Each figure a daily value needs above zero, in words: what the daily
#: chart says a day with no value lacked (``GET /ratios/``, its gaps).
DAILY_FIGURES: dict[str, str] = {
    "p": "the close",
    _MARKET_CAP: "market capitalization",
    "eps_ttm": "trailing EPS",
    "revenue_ttm": "trailing revenue",
    "equity": "book equity",
    "tangible_equity": "tangible book equity",
    "fcf_ttm": "trailing free cash flow",
    "ocf_ttm": "trailing operating cash flow",
    "ebitda_ttm": "trailing EBITDA",
    "ebit_ttm": "trailing EBIT",
    "eps_ntm": "consensus EPS of the next twelve months",
    "eps_fy1": "consensus EPS of the current fiscal year",
    "eps_fy2": "consensus EPS of the next fiscal year",
    "eps_growth": "expected EPS growth",
    "eps_year_ago": "EPS of the year before",
    "revenue_ntm": "consensus revenue of the next twelve months",
    "revenue_fy1": "consensus revenue of the current fiscal year",
    "revenue_year_ago": "revenue of the year before",
}


def _market(
    key: str,
    label: str,
    unit: RatioUnit,
    granularities: tuple[str, ...],
    formula: str,
    expression: Expression,
    daily: str,
    description: str,
    category: str = "valuation",
) -> Ratio:
    return Ratio(
        key,
        label,
        category,
        unit,
        granularities,
        formula,
        expression,
        description,
        daily=daily,
    )


def _expected(
    key: str, label: str, now: str, then: str, columns: tuple[str, str]
) -> Ratio:
    """The growth the consensus expects, from two of its figures known on
    one day (the inputs ``now`` and ``then``, the daily query's ``columns``);
    none where the earlier is not positive."""
    later, earlier = columns
    return _market(
        key,
        label,
        "percent",
        BALANCE_SPANS,
        f"{now} / {then} - 1",
        Change(of("close", now), of("close", then)),
        f"CASE WHEN {earlier} > 0 THEN ({later} / {earlier} - 1) * 100 END",
        f"{label}: the consensus known on the day; none where the year it "
        "grows from is not positive",
        category="growth",
    )


#: Enterprise value at the period's close, as a sum of inputs.
_ENTERPRISE = (
    "market_cap",
    "total_debt",
    "-cash",
    "-short_term_investments",
    "noncontrolling_interest",
)


def _ev_over(key: str, label: str, base: str, *terms: str, daily: str) -> Ratio:
    return _market(
        key,
        label,
        "multiple",
        LONG_SPANS,
        f"enterprise_value / {base} (TTM)",
        Quotient(of("close", *_ENTERPRISE), of("ttm", *terms), "multiple"),
        _over(_EV, daily),
        f"Enterprise value over the trailing twelve months' {base}; none "
        "where it is not positive",
    )


#: Every ratio, in the order the API lists them. Per-share figures and share
#: counts are on today's share count (docs/ratios.md, section 5), so EPS
#: growth, the per-share ratios and the net buyback rate run across splits.
RATIO_LIST: tuple[Ratio, ...] = (
    _of_revenue(
        "gross_margin", "Gross margin", "gross_profit", formula="gross_profit / revenue"
    ),
    _of_revenue(
        "operating_margin",
        "Operating margin",
        "operating_income",
        formula="operating_income / revenue",
    ),
    _of_revenue(
        "net_margin", "Net margin", "net_income", formula="net_income / revenue"
    ),
    _of_revenue(
        "ebitda_margin",
        "EBITDA margin",
        "operating_income",
        "depreciation_amortization",
        formula="(operating_income + depreciation_amortization) / revenue",
    ),
    _of_revenue(
        "fcf_margin",
        "Free cash flow margin",
        "operating_cash_flow",
        "-capital_expenditures",
        formula="(operating_cash_flow - capital_expenditures) / revenue",
    ),
    _ratio(
        "effective_tax_rate",
        "Effective tax rate",
        "profitability",
        "percent",
        ALL_SPANS,
        "income_tax / pretax_income",
        Quotient(of("span", "income_tax"), of("span", "pretax_income"), "percent"),
        "Income tax over income before tax; none where income before tax "
        "is not positive",
    ),
    _of_revenue(
        "rd_to_revenue",
        "R&D to revenue",
        "research_development",
        formula="research_development / revenue",
    ),
    _of_revenue(
        "sbc_to_revenue",
        "Stock-based compensation to revenue",
        "stock_based_compensation",
        formula="stock_based_compensation / revenue",
    ),
    _of_revenue(
        "capex_to_revenue",
        "Capital expenditures to revenue",
        "capital_expenditures",
        formula="capital_expenditures / revenue",
    ),
    _ratio(
        "roe",
        "Return on equity",
        "returns",
        "percent",
        LONG_SPANS,
        "net_income / avg equity",
        Quotient(of("span", "net_income"), of("avg", "equity"), "percent"),
        "Net income over the parent's equity, averaged over the span's start "
        "and end; none where that average is not positive",
    ),
    _ratio(
        "roa",
        "Return on assets",
        "returns",
        "percent",
        LONG_SPANS,
        "net_income / avg total_assets",
        Quotient(of("span", "net_income"), of("avg", "total_assets"), "percent"),
        "Net income over total assets, averaged over the span's start and end",
    ),
    _ratio(
        "roic",
        "Return on invested capital",
        "returns",
        "percent",
        LONG_SPANS,
        "operating_income x (1 - income_tax / pretax_income) / "
        "avg (total_debt + equity_incl_nci - cash - short_term_investments)",
        AfterTax(
            of("span", "operating_income"),
            of(
                "avg",
                "total_debt",
                "equity_incl_nci",
                "-cash",
                "-short_term_investments",
            ),
            of("span", "income_tax"),
            of("span", "pretax_income"),
        ),
        "Operating income after tax at the span's effective rate, over debt "
        "and equity less cash; none where the rate is outside 0% to 50%",
    ),
    _ratio(
        "roce",
        "Return on capital employed",
        "returns",
        "percent",
        LONG_SPANS,
        "operating_income / avg (total_assets - current_liabilities)",
        Quotient(
            of("span", "operating_income"),
            of("avg", "total_assets", "-current_liabilities"),
            "percent",
        ),
        "Operating income over total assets less current liabilities, "
        "averaged over the span's start and end",
    ),
    _ratio(
        "debt_to_equity",
        "Debt to equity",
        "leverage",
        "multiple",
        BALANCE_SPANS,
        "total_debt / equity_incl_nci",
        Quotient(of("close", "total_debt"), of("close", "equity_incl_nci"), "multiple"),
        "Total debt over total equity at the period's end; none where equity "
        "is not positive",
    ),
    _ratio(
        "net_debt_to_ebitda",
        "Net debt to EBITDA",
        "leverage",
        "multiple",
        BALANCE_SPANS,
        "(total_debt - cash - short_term_investments) / "
        "(operating_income + depreciation_amortization) (TTM)",
        Quotient(
            of("close", "total_debt", "-cash", "-short_term_investments"),
            of("ttm", "operating_income", "depreciation_amortization"),
            "multiple",
        ),
        "Net debt at the period's end over the trailing twelve months' EBITDA "
        "(a year's own for a year); negative means net cash and is kept",
    ),
    _ratio(
        "interest_coverage",
        "Interest coverage",
        "leverage",
        "multiple",
        LONG_SPANS,
        "operating_income / interest_expense",
        Quotient(
            of("span", "operating_income"), of("span", "interest_expense"), "multiple"
        ),
        "Operating income over gross interest expense",
    ),
    _ratio(
        "liabilities_to_assets",
        "Liabilities to assets",
        "leverage",
        "percent",
        BALANCE_SPANS,
        "total_liabilities / total_assets",
        Quotient(
            of("close", "total_liabilities"), of("close", "total_assets"), "percent"
        ),
        "Total liabilities over total assets at the period's end",
    ),
    _ratio(
        "current_ratio",
        "Current ratio",
        "liquidity",
        "multiple",
        BALANCE_SPANS,
        "current_assets / current_liabilities",
        Quotient(
            of("close", "current_assets"),
            of("close", "current_liabilities"),
            "multiple",
        ),
        "Current assets over current liabilities at the period's end",
    ),
    _ratio(
        "quick_ratio",
        "Quick ratio",
        "liquidity",
        "multiple",
        BALANCE_SPANS,
        "(cash + short_term_investments + receivables) / current_liabilities",
        Quotient(
            of("close", "cash", "short_term_investments", "receivables"),
            of("close", "current_liabilities"),
            "multiple",
        ),
        "Cash, short-term investments and receivables over current liabilities",
    ),
    _ratio(
        "asset_turnover",
        "Asset turnover",
        "efficiency",
        "multiple",
        LONG_SPANS,
        "revenue / avg total_assets",
        Quotient(of("span", "revenue"), of("avg", "total_assets"), "multiple"),
        "Revenue over total assets, averaged over the span's start and end",
    ),
    _ratio(
        "days_sales_outstanding",
        "Days sales outstanding",
        "efficiency",
        "days",
        LONG_SPANS,
        "avg receivables / revenue x days",
        Quotient(of("avg", "receivables"), of("span", "revenue"), "days"),
        "Average receivables over revenue, times the span's days",
    ),
    _ratio(
        "days_inventory",
        "Days inventory",
        "efficiency",
        "days",
        LONG_SPANS,
        "avg inventory / cost_of_revenue x days",
        Quotient(of("avg", "inventory"), of("span", "cost_of_revenue"), "days"),
        "Average inventory over cost of revenue, times the span's days",
    ),
    _ratio(
        "days_payable",
        "Days payable",
        "efficiency",
        "days",
        LONG_SPANS,
        "avg payables / cost_of_revenue x days",
        Quotient(of("avg", "payables"), of("span", "cost_of_revenue"), "days"),
        "Average payables over cost of revenue, times the span's days",
    ),
    _ratio(
        "cash_conversion_cycle",
        "Cash conversion cycle",
        "efficiency",
        "days",
        LONG_SPANS,
        "days_sales_outstanding + days_inventory - days_payable",
        Combination(
            (
                ("days_sales_outstanding", 1),
                ("days_inventory", 1),
                ("days_payable", -1),
            ),
            zero_where=(("days_inventory", "inventory"),),
        ),
        "Days sales outstanding plus days inventory less days payable; days "
        "inventory counts as zero where the company holds no inventory (a "
        "none row says so), and days inventory itself stays empty there",
    ),
    _ratio(
        "revenue_per_employee",
        "Revenue per employee",
        "efficiency",
        "currency",
        (YEARLY,),
        "revenue / employees",
        Quotient(of("span", "revenue"), of("close", "employees"), "multiple"),
        "The year's revenue over employees at the year's end",
    ),
    _ratio(
        "free_cash_flow",
        "Free cash flow",
        "cash_flow",
        "currency",
        ALL_SPANS,
        "operating_cash_flow - capital_expenditures",
        Amount(of("span", "operating_cash_flow", "-capital_expenditures")),
        "Operating cash flow less capital expenditures, on one definition for "
        "every company",
    ),
    _ratio(
        "fcf_conversion",
        "Free cash flow conversion",
        "cash_flow",
        "percent",
        LONG_SPANS,
        "(operating_cash_flow - capital_expenditures) / net_income",
        Quotient(
            of("span", "operating_cash_flow", "-capital_expenditures"),
            of("span", "net_income"),
            "percent",
        ),
        "Free cash flow over net income; none where net income is not positive",
    ),
    _growth("revenue_growth", "Revenue growth", "revenue", formula="revenue"),
    _growth(
        "operating_income_growth",
        "Operating income growth",
        "operating_income",
        formula="operating_income",
    ),
    _growth(
        "net_income_growth", "Net income growth", "net_income", formula="net_income"
    ),
    _growth(
        "eps_growth",
        "Diluted EPS growth",
        "eps_diluted",
        formula="eps_diluted, on today's share count",
    ),
    _growth(
        "fcf_growth",
        "Free cash flow growth",
        "operating_cash_flow",
        "-capital_expenditures",
        formula="operating_cash_flow - capital_expenditures",
    ),
    _ratio(
        "revenue_cagr_3y",
        "Revenue growth, 3-year CAGR",
        "growth",
        "percent",
        (YEARLY,),
        "(revenue / revenue three years before) ^ (1/3) - 1",
        Growth(of("span", "revenue"), years=3),
        "The compound annual growth of revenue over three fiscal years",
    ),
    _ratio(
        "revenue_cagr_5y",
        "Revenue growth, 5-year CAGR",
        "growth",
        "percent",
        (YEARLY,),
        "(revenue / revenue five years before) ^ (1/5) - 1",
        Growth(of("span", "revenue"), years=5),
        "The compound annual growth of revenue over five fiscal years",
    ),
    _ratio(
        "eps_cagr_3y",
        "Diluted EPS growth, 3-year CAGR",
        "growth",
        "percent",
        (YEARLY,),
        "(eps_diluted / eps_diluted three years before) ^ (1/3) - 1",
        Growth(of("span", "eps_diluted"), years=3),
        "The compound annual growth of diluted EPS over three fiscal years, "
        "on today's share count; none where either year is a loss",
    ),
    _ratio(
        "eps_cagr_5y",
        "Diluted EPS growth, 5-year CAGR",
        "growth",
        "percent",
        (YEARLY,),
        "(eps_diluted / eps_diluted five years before) ^ (1/5) - 1",
        Growth(of("span", "eps_diluted"), years=5),
        "The compound annual growth of diluted EPS over five fiscal years, "
        "on today's share count; none where either year is a loss",
    ),
    _per_share(
        "revenue_per_share",
        "Revenue per share",
        LONG_SPANS,
        "revenue / diluted_shares",
        of("span", "revenue"),
        of("span", "diluted_shares"),
        "Revenue over the span's weighted average diluted shares, on today's "
        "share count",
    ),
    _per_share(
        "fcf_per_share",
        "Free cash flow per share",
        LONG_SPANS,
        "(operating_cash_flow - capital_expenditures) / diluted_shares",
        of("span", "operating_cash_flow", "-capital_expenditures"),
        of("span", "diluted_shares"),
        "Free cash flow over the span's weighted average diluted shares, on "
        "today's share count",
    ),
    _per_share(
        "book_value_per_share",
        "Book value per share",
        BALANCE_SPANS,
        "equity / shares_outstanding",
        of("close", "equity"),
        of("close", "shares_outstanding"),
        "The parent's equity over shares outstanding at the period's end, on "
        "today's share count",
    ),
    _per_share(
        "tangible_book_value_per_share",
        "Tangible book value per share",
        BALANCE_SPANS,
        "(equity - goodwill - intangibles) / shares_outstanding",
        of("close", "equity", "-goodwill", "-intangibles"),
        of("close", "shares_outstanding"),
        "The parent's equity less goodwill and intangible assets over shares "
        "outstanding at the period's end, on today's share count",
    ),
    _ratio(
        "payout_ratio",
        "Payout ratio",
        "payout",
        "percent",
        LONG_SPANS,
        "dividends_paid / net_income",
        Quotient(of("span", "dividends_paid"), of("span", "net_income"), "percent"),
        "Dividends paid over net income; none where net income is not positive",
    ),
    _ratio(
        "net_buyback_rate",
        "Net buyback rate",
        "payout",
        "percent",
        BALANCE_SPANS,
        "-(shares_outstanding / shares_outstanding a year before - 1)",
        Growth(of("close", "shares_outstanding"), negated=True),
        "The fall in shares outstanding over a year, on today's share count: "
        "positive where buybacks exceed the shares issued, negative where "
        "the count grew",
    ),
    _market(
        "market_cap",
        "Market capitalization",
        "currency",
        BALANCE_SPANS,
        "price x shares_outstanding",
        Amount(of("close", "market_cap")),
        _MARKET_CAP,
        "The close times shares outstanding, every class, both on today's "
        "share count",
    ),
    _market(
        "enterprise_value",
        "Enterprise value",
        "currency",
        BALANCE_SPANS,
        "market_cap + total_debt - cash - short_term_investments "
        "+ noncontrolling_interest",
        Amount(of("close", *_ENTERPRISE)),
        _EV,
        "Market capitalization plus total debt and noncontrolling interests, "
        "less cash and short-term investments",
    ),
    _market(
        "pe",
        "P/E",
        "multiple",
        LONG_SPANS,
        "price / eps_diluted (TTM)",
        Quotient(of("close", "price"), of("ttm", "eps_diluted"), "multiple"),
        _over("p", "eps_ttm"),
        "The close over the trailing twelve months' diluted EPS, both on "
        "today's share count; none on a loss",
    ),
    _market(
        "ps",
        "P/S",
        "multiple",
        LONG_SPANS,
        "market_cap / revenue (TTM)",
        Quotient(of("close", "market_cap"), of("ttm", "revenue"), "multiple"),
        _over(_MARKET_CAP, "revenue_ttm"),
        "Market capitalization over the trailing twelve months' revenue",
    ),
    _market(
        "pb",
        "P/B",
        "multiple",
        BALANCE_SPANS,
        "market_cap / equity",
        Quotient(of("close", "market_cap"), of("close", "equity"), "multiple"),
        _over(_MARKET_CAP, "equity"),
        "Market capitalization over the parent's equity; none where equity "
        "is not positive",
    ),
    _market(
        "p_tangible_book",
        "P/tangible book",
        "multiple",
        BALANCE_SPANS,
        "market_cap / (equity - goodwill - intangibles)",
        Quotient(
            of("close", "market_cap"),
            of("close", "equity", "-goodwill", "-intangibles"),
            "multiple",
        ),
        _over(_MARKET_CAP, "tangible_equity"),
        "Market capitalization over the parent's equity less goodwill and "
        "intangible assets; none where that is not positive",
    ),
    _market(
        "p_fcf",
        "P/FCF",
        "multiple",
        LONG_SPANS,
        "market_cap / (operating_cash_flow - capital_expenditures) (TTM)",
        Quotient(
            of("close", "market_cap"),
            of("ttm", "operating_cash_flow", "-capital_expenditures"),
            "multiple",
        ),
        _over(_MARKET_CAP, "fcf_ttm"),
        "Market capitalization over the trailing twelve months' free cash "
        "flow; none where it is not positive",
    ),
    _market(
        "p_ocf",
        "P/OCF",
        "multiple",
        LONG_SPANS,
        "market_cap / operating_cash_flow (TTM)",
        Quotient(
            of("close", "market_cap"), of("ttm", "operating_cash_flow"), "multiple"
        ),
        _over(_MARKET_CAP, "ocf_ttm"),
        "Market capitalization over the trailing twelve months' operating " "cash flow",
    ),
    _ev_over("ev_sales", "EV/Sales", "revenue", "revenue", daily="revenue_ttm"),
    _ev_over(
        "ev_ebitda",
        "EV/EBITDA",
        "EBITDA",
        "operating_income",
        "depreciation_amortization",
        daily="ebitda_ttm",
    ),
    _ev_over(
        "ev_ebit", "EV/EBIT", "operating income", "operating_income", daily="ebit_ttm"
    ),
    _ev_over(
        "ev_fcf",
        "EV/FCF",
        "free cash flow",
        "operating_cash_flow",
        "-capital_expenditures",
        daily="fcf_ttm",
    ),
    _market(
        "earnings_yield",
        "Earnings yield",
        "percent",
        LONG_SPANS,
        "eps_diluted (TTM) / price",
        Quotient(of("ttm", "eps_diluted"), of("close", "price"), "percent"),
        _over("eps_ttm * 100", "p"),
        "The trailing twelve months' diluted EPS over the close; negative " "on a loss",
    ),
    _market(
        "fcf_yield",
        "FCF yield",
        "percent",
        LONG_SPANS,
        "(operating_cash_flow - capital_expenditures) (TTM) / market_cap",
        Quotient(
            of("ttm", "operating_cash_flow", "-capital_expenditures"),
            of("close", "market_cap"),
            "percent",
        ),
        _over("fcf_ttm * 100", _MARKET_CAP),
        "The trailing twelve months' free cash flow over market "
        "capitalization; negative where it is",
    ),
    _market(
        "dividend_yield",
        "Dividend yield",
        "percent",
        LONG_SPANS,
        "dividends_per_share (TTM) / price",
        Quotient(of("ttm", "dividends_per_share"), of("close", "price"), "percent"),
        _over("dividends_ttm * 100", "p"),
        "Dividends per share with an ex-date in the trailing twelve months "
        "(daily: the 365 days to the bar) over the close, from the listing's "
        "price actions",
    ),
    _market(
        "buyback_yield",
        "Buyback yield",
        "percent",
        LONG_SPANS,
        "share_repurchases (TTM) / market_cap",
        Quotient(of("ttm", "share_repurchases"), of("close", "market_cap"), "percent"),
        _over("repurchases_ttm * 100", _MARKET_CAP),
        "The trailing twelve months' share repurchases over market " "capitalization",
    ),
    _market(
        "shareholder_yield",
        "Shareholder yield",
        "percent",
        LONG_SPANS,
        "dividend_yield + buyback_yield",
        Combination((("dividend_yield", 1), ("buyback_yield", 1))),
        _over("(dividends_ttm * shares + repurchases_ttm) * 100", _MARKET_CAP),
        "The dividend yield plus the buyback yield",
    ),
    _market(
        "forward_pe",
        "Forward P/E",
        "multiple",
        BALANCE_SPANS,
        "price / forward_eps",
        Quotient(of("close", "price"), of("close", "forward_eps"), "multiple"),
        _over("pf", "eps_ntm"),
        "The close over the consensus EPS of the next twelve months known "
        "that day: the current fiscal year blended with the next by the "
        "share of it still ahead; none where it is not positive",
    ),
    _market(
        "forward_pe_fy1",
        "Forward P/E, current fiscal year",
        "multiple",
        BALANCE_SPANS,
        "price / forward_eps_fy1",
        Quotient(of("close", "price"), of("close", "forward_eps_fy1"), "multiple"),
        _over("pf", "eps_fy1"),
        "The close over the consensus EPS of the first fiscal year not yet " "reported",
    ),
    _market(
        "forward_pe_fy2",
        "Forward P/E, next fiscal year",
        "multiple",
        BALANCE_SPANS,
        "price / forward_eps_fy2",
        Quotient(of("close", "price"), of("close", "forward_eps_fy2"), "multiple"),
        _over("pf", "eps_fy2"),
        "The close over the consensus EPS of the fiscal year after it",
    ),
    _market(
        "peg",
        "PEG",
        "multiple",
        BALANCE_SPANS,
        "forward_pe / forward_eps_growth",
        Over("forward_pe", of("close", "forward_eps_growth")),
        "CASE WHEN eps_ntm > 0 AND eps_growth > 0 "
        "THEN pf / eps_ntm / (eps_growth * 100) END",
        "The forward P/E over the yearly EPS growth the consensus expects, "
        "in percent: to the furthest of the third to fifth fiscal year it "
        "holds, else the long-term rate; none where either is not positive",
    ),
    _market(
        "forward_ps",
        "Forward P/S",
        "multiple",
        BALANCE_SPANS,
        "market_cap / forward_revenue",
        Quotient(of("close", "market_cap"), of("close", "forward_revenue"), "multiple"),
        _over(_MARKET_CAP, "revenue_ntm"),
        "Market capitalization over the consensus revenue of the next twelve " "months",
    ),
    _market(
        "forward_ev_sales",
        "Forward EV/Sales",
        "multiple",
        BALANCE_SPANS,
        "enterprise_value / forward_revenue",
        Quotient(of("close", *_ENTERPRISE), of("close", "forward_revenue"), "multiple"),
        _over(_EV, "revenue_ntm"),
        "Enterprise value over the consensus revenue of the next twelve months",
    ),
    _expected(
        "expected_eps_growth",
        "Expected EPS growth, current fiscal year",
        "forward_eps_fy1",
        "eps_year_ago",
        ("eps_fy1", "eps_year_ago"),
    ),
    _expected(
        "expected_eps_growth_next",
        "Expected EPS growth, next fiscal year",
        "forward_eps_fy2",
        "forward_eps_fy1",
        ("eps_fy2", "eps_fy1"),
    ),
    _expected(
        "expected_revenue_growth",
        "Expected revenue growth, current fiscal year",
        "forward_revenue_fy1",
        "revenue_year_ago",
        ("revenue_fy1", "revenue_year_ago"),
    ),
    _expected(
        "expected_revenue_growth_next",
        "Expected revenue growth, next fiscal year",
        "forward_revenue_fy2",
        "forward_revenue_fy1",
        ("revenue_fy2", "revenue_fy1"),
    ),
    _market(
        "expected_eps_growth_long_term",
        "Expected EPS growth, long term",
        "percent",
        BALANCE_SPANS,
        "forward_eps_growth",
        Amount(of("close", "forward_eps_growth")),
        "eps_growth * 100",
        "The yearly EPS growth the consensus expects: from the current "
        "fiscal year to the furthest of the third to fifth it holds, else "
        "the long-term rate the provider or a public page gives",
        category="growth",
    ),
)

#: The ratios that hold a price.
MARKET_RATIOS: tuple[Ratio, ...] = tuple(r for r in RATIO_LIST if r.daily is not None)

RATIOS: dict[str, Ratio] = {r.key: r for r in RATIO_LIST}

#: Each ratio's expression by key, which a combination reads its parts from.
EXPRESSIONS: dict[str, Expression] = {r.key: r.expression for r in RATIO_LIST}


def ratio_inputs_of(ratio: Ratio) -> tuple[str, ...]:
    """The input keys a ratio reads."""
    return inputs_of(ratio.expression, EXPRESSIONS)
