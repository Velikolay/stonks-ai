"""The inputs ratios are computed from: one figure per company and period
under one key (docs/ratios.md, section 4).

Which line, concept or KPI an input is read from is config
(``ratio-input-sources.csv``); what an input is, its kind and its unit, is
here, and the loader refuses a row that names an input this catalog lacks.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Literal

#: A flow covers a span and adds up over quarters; a balance is at the
#: period's end; an average (a weighted share count) is over the span and
#: does not add up.
Kind = Literal["flow", "balance", "average"]
#: An amount in the company's reporting currency, one per share, a count of
#: shares, or another count (employees).
Unit = Literal["currency", "per_share", "shares", "count"]


@dataclass(frozen=True)
class Input:
    key: str
    label: str
    kind: Kind
    unit: Unit
    description: str

    @property
    def has_ttm(self) -> bool:
        """A trailing twelve months is the sum of four quarters: for
        amounts only, until per-share figures and share counts are put on
        one share count across splits (docs/ratios.md, section 5)."""
        return self.kind == "flow" and self.unit == "currency"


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
            "Diluted earnings per share, as first printed",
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
            "Short- and long-term borrowings, finance leases included where "
            "printed with the debt; operating leases left out",
        ),
        Input(
            "employees",
            "Employees",
            "balance",
            "count",
            "Employees at the period's end",
        ),
    )
}
