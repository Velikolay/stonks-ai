"""Add ratios: which line is which input, each input per period, and the ratios.

Config, replaced from ``ratio-input-sources.csv`` (``migrations/data/global/``
and each company's folder) by ``make overrides-load``:
``ratio_input_sources``, the lines, concepts and KPIs an input is read from,
in alternatives tried in order.

Derived, rebuilt by the refresh's ``ratios`` group (filings/ratios/):
``ratio_inputs``, one figure per company, input and period (quarter,
trailing twelve months, fiscal year), on the basis the statement tables
show and as first printed, with the filing or document it comes from and
the day the period's results were published; and ``period_ratios``, each
ratio of the catalog (filings/ratios/catalog.py) per company and period, on
both bases, with the two figures it divides; and ``valuation_bases``, what
each priced listing's bars are divided by from each day a base changes, the
figures known that day and every period as restated (docs/ratios.md).

Revision ID: 0012
Revises: 0011
Create Date: 2026-12-26 00:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0012"
down_revision = "0011"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "ratio_input_sources",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("input", sa.String(), nullable=False),
        # Alternatives are tried in ascending order; the rows of one are
        # added up, each times its weight.
        sa.Column("alternative", sa.Integer(), nullable=False),
        # 'line' (a key of the statements' published lines), 'statement' (a
        # concept on a statement), 'kpi' (the company's undimensioned KPI
        # series), 'members' (the sum of a KPI's members on one axis: a
        # cover page's shares outstanding by class), 'tagged' (a KPI of the
        # notes' tagged facts, left out where the statement prints its
        # amount), 'input' (another input) or 'none' (no such input here, in
        # the row's years where it names any).
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("statement", sa.String(), nullable=True),
        # The concept, line key, KPI key or input key the row reads.
        sa.Column("concept", sa.String(), nullable=True),
        sa.Column("weight", sa.Numeric(), nullable=False, server_default="1"),
        # The alternative applies only where this row has a value.
        sa.Column("required", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("from_year", sa.Integer(), nullable=True),
        sa.Column("to_year", sa.Integer(), nullable=True),
        # An input the alternative's figure must agree with, within 1%.
        sa.Column("agrees_with", sa.String(), nullable=True),
        # The alternative stands in for a figure the company does not state
        # (part of it), so its figures are marked approximate.
        sa.Column("approximate", sa.Boolean(), nullable=False, server_default="false"),
        sa.Column("note", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
            name="fk_ratio_input_sources_company_id",
        ),
        sa.CheckConstraint(
            "source IN ('line', 'statement', 'kpi', 'members', 'tagged', 'input', "
            "'divide', 'none')",
            name="ck_ratio_input_sources_source",
        ),
        sa.CheckConstraint(
            "alternative >= 1", name="ck_ratio_input_sources_alternative"
        ),
        sa.CheckConstraint(
            "(source = 'none') = (concept IS NULL)",
            name="ck_ratio_input_sources_concept",
        ),
        sa.CheckConstraint(
            "(source IN ('statement', 'tagged')) = (statement IS NOT NULL)",
            name="ck_ratio_input_sources_statement",
        ),
        sa.CheckConstraint(
            "from_year IS NULL OR to_year IS NULL OR from_year <= to_year",
            name="ck_ratio_input_sources_years",
        ),
        schema="config",
    )
    op.create_index(
        "ix_ratio_input_sources_company",
        "ratio_input_sources",
        ["company_id", "input"],
        schema="config",
    )

    op.create_table(
        "ratio_inputs",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("input", sa.String(), nullable=False),
        sa.Column("granularity", sa.String(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=False),
        # 0 for a year; a trailing twelve months is its last quarter's.
        sa.Column("fiscal_quarter", sa.Integer(), nullable=False),
        # Null for a KPI year before the fiscal calendar reaches, as there.
        sa.Column("period_end", sa.Date(), nullable=True),
        # As the statement tables show it (restated where a year moved),
        # and as first printed; either may be missing where the other is not.
        # A reprint (a period known only from a later filing's comparative)
        # has no first print.
        sa.Column("value", sa.Numeric(), nullable=True),
        sa.Column("original_value", sa.Numeric(), nullable=True),
        # ISO code of an amount, null for a count.
        sa.Column("currency", sa.String(length=3), nullable=True),
        # 'statement', 'kpi', 'calculated' (a sum of rows, a TTM), or
        # 'price' (a listing's close or dividends: the market inputs).
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("alternative", sa.Integer(), nullable=True),
        # Where original_value comes from: each basis takes the first
        # alternative that applies to it, so a reprinted value's first print
        # can come from a later alternative (a KPI the period's own
        # documents printed). Null where there is no first print.
        sa.Column("original_source", sa.String(), nullable=True),
        sa.Column("original_alternative", sa.Integer(), nullable=True),
        sa.Column("concept", sa.String(), nullable=True),
        sa.Column("filing_id", sa.Integer(), nullable=True),
        sa.Column("original_filing_id", sa.Integer(), nullable=True),
        sa.Column("source_url", sa.String(), nullable=True),
        sa.Column("source_quote", sa.String(), nullable=True),
        # The day the figure as first printed was filed or published.
        sa.Column("printed_on", sa.Date(), nullable=True),
        # The day the period's results were published: its earnings
        # release, else its own 10-Q, 10-K or 20-F.
        sa.Column("published_on", sa.Date(), nullable=True),
        # The figure stands in for one the company does not print: shares
        # outstanding read from the weighted average count. Per-share
        # figures and share counts are on today's share count.
        sa.Column("approximate", sa.Boolean(), nullable=False, server_default="false"),
        sa.PrimaryKeyConstraint(
            "company_id", "input", "granularity", "fiscal_year", "fiscal_quarter"
        ),
        sa.CheckConstraint(
            "granularity IN ('quarterly', 'ttm', 'yearly')",
            name="ck_ratio_inputs_granularity",
        ),
        sa.CheckConstraint(
            "fiscal_quarter BETWEEN 0 AND 4", name="ck_ratio_inputs_fiscal_quarter"
        ),
        sa.CheckConstraint(
            "source IN ('statement', 'kpi', 'calculated', 'price', 'estimates')",
            name="ck_ratio_inputs_source",
        ),
        schema="derived",
    )

    op.create_table(
        "period_ratios",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("ratio", sa.String(), nullable=False),
        sa.Column("granularity", sa.String(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=False),
        # 0 for a year; a trailing twelve months is its last quarter's.
        sa.Column("fiscal_quarter", sa.Integer(), nullable=False),
        sa.Column("period_end", sa.Date(), nullable=True),
        # From the inputs as the statement tables show them, and from the
        # inputs as first printed; either may be missing where the other is
        # not. A percent is stored as one (45.3 is 45.3%).
        sa.Column("value", sa.Float(), nullable=True),
        sa.Column("original_value", sa.Float(), nullable=True),
        # The two figures each basis divides: for a growth rate the span
        # and the same span a year before; an amount has no denominator.
        sa.Column("numerator", sa.Numeric(), nullable=True),
        sa.Column("denominator", sa.Numeric(), nullable=True),
        sa.Column("original_numerator", sa.Numeric(), nullable=True),
        sa.Column("original_denominator", sa.Numeric(), nullable=True),
        # ISO code of a ratio that is an amount or one per share, else null.
        sa.Column("currency", sa.String(length=3), nullable=True),
        # An input it reads is approximate.
        sa.Column("approximate", sa.Boolean(), nullable=False, server_default="false"),
        sa.PrimaryKeyConstraint(
            "company_id", "ratio", "granularity", "fiscal_year", "fiscal_quarter"
        ),
        sa.CheckConstraint(
            "granularity IN ('quarterly', 'ttm', 'yearly')",
            name="ck_period_ratios_granularity",
        ),
        sa.CheckConstraint(
            "fiscal_quarter BETWEEN 0 AND 4", name="ck_period_ratios_fiscal_quarter"
        ),
        schema="derived",
    )

    op.create_table(
        "valuation_bases",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        # 'as_known': the figures known on the day; 'restated': every
        # period as the statement tables show it, restatements read back.
        sa.Column("basis", sa.String(), nullable=False),
        # A base applies to the listing's bars on or after this day.
        sa.Column("effective_date", sa.Date(), nullable=False),
        # The latest fiscal period known that day.
        sa.Column("fiscal_year", sa.Integer(), nullable=False),
        sa.Column("fiscal_quarter", sa.Integer(), nullable=False),
        sa.Column("currency", sa.String(length=3), nullable=True),
        # What a close of a day the row is in effect is multiplied by to be
        # on today's share count: the splits stock_splits applies, on the
        # price provider's ex-dates.
        sa.Column("split_factor", sa.Numeric(), nullable=False, server_default="1"),
        # On today's share count: shares outstanding, the trailing twelve
        # months' diluted EPS, the dividends per share that went ex in the
        # trailing year.
        sa.Column("shares", sa.Numeric(), nullable=True),
        sa.Column("eps_ttm", sa.Numeric(), nullable=True),
        sa.Column("dividends_ttm", sa.Numeric(), nullable=True),
        # Trailing twelve months' flows, and balances at the period's end.
        sa.Column("revenue_ttm", sa.Numeric(), nullable=True),
        sa.Column("net_income_ttm", sa.Numeric(), nullable=True),
        sa.Column("ebit_ttm", sa.Numeric(), nullable=True),
        sa.Column("ebitda_ttm", sa.Numeric(), nullable=True),
        sa.Column("fcf_ttm", sa.Numeric(), nullable=True),
        sa.Column("ocf_ttm", sa.Numeric(), nullable=True),
        sa.Column("repurchases_ttm", sa.Numeric(), nullable=True),
        sa.Column("equity", sa.Numeric(), nullable=True),
        sa.Column("tangible_equity", sa.Numeric(), nullable=True),
        sa.Column("total_debt", sa.Numeric(), nullable=True),
        sa.Column("cash_and_investments", sa.Numeric(), nullable=True),
        sa.Column("noncontrolling_interest", sa.Numeric(), nullable=True),
        # The bases above that sum an input read from a stand-in for a
        # figure the company does not state: ``shares`` from the weighted
        # average count, ``tangible_equity`` from Walmart's indefinite-lived
        # intangibles alone. A daily ratio that reads one is approximate.
        sa.Column(
            "approximate_fields",
            sa.ARRAY(sa.String()),
            nullable=False,
            server_default="{}",
        ),
        sa.PrimaryKeyConstraint("ticker_id", "basis", "effective_date"),
        sa.CheckConstraint(
            "basis IN ('as_known', 'restated')", name="ck_valuation_bases_basis"
        ),
        schema="derived",
    )
    op.create_index(
        "ix_valuation_bases_company",
        "valuation_bases",
        ["company_id"],
        schema="derived",
    )

    # Rows come from migrations/data/{global,companies/*}/ratio-input-sources.csv,
    # loaded by ``make db-init`` / ``make overrides-load``
    # (filings.scripts.seed_overrides), which validates them.


def downgrade() -> None:
    op.drop_index(
        "ix_valuation_bases_company", table_name="valuation_bases", schema="derived"
    )
    op.drop_table("valuation_bases", schema="derived")
    op.drop_table("period_ratios", schema="derived")
    op.drop_table("ratio_inputs", schema="derived")
    op.drop_index(
        "ix_ratio_input_sources_company",
        table_name="ratio_input_sources",
        schema="config",
    )
    op.drop_table("ratio_input_sources", schema="config")
