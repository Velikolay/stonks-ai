"""Add analyst consensus estimates: snapshots as they stood each day.

Raw, written by ``make estimates-ingest`` and ``make estimates-restore``
only (filings/market/estimates/, docs/estimates.md):

- ``estimate_series``: one row per listing and provider, with how fresh it
  is;
- ``estimate_snapshots``: a run of days one metric of one period stood at
  the same consensus;
- ``estimate_actuals``: the provider's reported figures and the consensus
  each was set against;
- ``estimate_reports``: the provider's record of every quarter it reported,
  by the day it was reported (Yahoo's dates no period);
- ``estimate_payloads``: the responses they were read from, by their hash
  in the blob store.

A consensus cannot be fetched again for a past day, so these tables refer
to ``core.tickers`` on delete restrict: a ticker that has estimates is not
deleted with them.

Config, loaded from ``migrations/data/companies/*/manual-estimates.csv`` by
``make overrides-load``: ``manual_estimates``, the consensus an agent read
from a public page where the provider serves none (the
``source-consensus-estimates`` skill).

Derived, rebuilt by the ``estimates`` refresh group:

- ``consensus_estimates``: each snapshot placed on the company's fiscal
  quarter or year, its per-share figures on today's share count;
- ``estimate_surprises``: each fiscal quarter's final consensus against
  the provider's actual, and which of the company's EPS series the actual
  follows;
- ``forward_bases``: what each listing's forward ratios divide by, from
  each day it changes: the consensus of its next fiscal years as known the
  day before.

Revision ID: 0013
Revises: 0012
Create Date: 2026-12-26 00:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0013"
down_revision = "0012"
branch_labels = None
depends_on = None

#: Means keep the digits the provider sends (2.91853, 156576228620).
FIGURE = sa.Numeric()


def _series_key(table: str) -> sa.ForeignKeyConstraint:
    return sa.ForeignKeyConstraint(
        ["ticker_id", "source"],
        ["raw.estimate_series.ticker_id", "raw.estimate_series.source"],
        name=f"fk_{table}_series",
        ondelete="RESTRICT",
    )


def upgrade() -> None:
    op.create_table(
        "estimate_series",
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        # One provider per series: 'yahoo', and the symbol it was asked for.
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("symbol", sa.String(), nullable=False),
        # The first and last day a snapshot holds.
        sa.Column("first_as_of", sa.Date(), nullable=True),
        sa.Column("last_as_of", sa.Date(), nullable=True),
        sa.Column("next_earnings", sa.Date(), nullable=True),
        sa.Column("next_earnings_estimated", sa.Boolean(), nullable=True),
        # The last fetch that changed a row, and the last attempt.
        sa.Column("fetched_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "checked_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("error", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("ticker_id", "source"),
        sa.ForeignKeyConstraint(
            ["ticker_id"],
            ["core.tickers.id"],
            name="fk_estimate_series_ticker_id",
            ondelete="RESTRICT",
        ),
        sa.CheckConstraint(
            "status IN ('ok', 'failed')", name="ck_estimate_series_status"
        ),
        schema="raw",
    )

    op.create_table(
        "estimate_snapshots",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        # How it was observed: the live response, the provider's record of
        # an earlier day's mean, its quarterly history, an archived page,
        # the EPS trend that page printed ('archive_trend'), and another
        # site's archived page ('other_site', under that site's source).
        sa.Column("origin", sa.String(), nullable=False),
        sa.Column("metric", sa.String(), nullable=False),
        sa.Column("period", sa.String(), nullable=False),
        # The provider's period end (a month end at Yahoo); none for a
        # long-term rate.
        sa.Column("period_end", sa.Date(), nullable=True),
        # The first and last day the consensus stood at these values.
        sa.Column("as_of", sa.Date(), nullable=False),
        sa.Column("seen_through", sa.Date(), nullable=False),
        sa.Column("mean", FIGURE, nullable=False),
        sa.Column("low", FIGURE, nullable=True),
        sa.Column("high", FIGURE, nullable=True),
        sa.Column("analysts", sa.Integer(), nullable=True),
        sa.Column("year_ago", FIGURE, nullable=True),
        sa.Column("currency", sa.String(length=3), nullable=True),
        # An archived page's address and the text read from it.
        sa.Column("source_url", sa.String(), nullable=True),
        sa.Column("quote", sa.String(), nullable=True),
        sa.Column("payload_sha256", sa.String(length=64), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        _series_key("estimate_snapshots"),
        sa.UniqueConstraint(
            "ticker_id",
            "source",
            "origin",
            "metric",
            "period",
            "period_end",
            "as_of",
            name="uq_estimate_snapshots_day",
            postgresql_nulls_not_distinct=True,
        ),
        sa.CheckConstraint(
            "origin IN ('provider', 'trend', 'history', 'archive', 'archive_trend', "
            "'other_site')",
            name="ck_estimate_snapshots_origin",
        ),
        sa.CheckConstraint(
            "metric IN ('eps', 'revenue', 'eps_growth_long_term')",
            name="ck_estimate_snapshots_metric",
        ),
        sa.CheckConstraint(
            "(period IN ('quarter', 'year') AND period_end IS NOT NULL) "
            "OR (period = 'long_term' AND period_end IS NULL)",
            name="ck_estimate_snapshots_period",
        ),
        sa.CheckConstraint("seen_through >= as_of", name="ck_estimate_snapshots_span"),
        sa.CheckConstraint(
            "analysts IS NULL OR analysts > 0", name="ck_estimate_snapshots_analysts"
        ),
        schema="raw",
    )

    op.create_table(
        "estimate_actuals",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("origin", sa.String(), nullable=False),
        sa.Column("metric", sa.String(), nullable=False),
        sa.Column("period_end", sa.Date(), nullable=False),
        sa.Column("as_of", sa.Date(), nullable=False),
        sa.Column("seen_through", sa.Date(), nullable=False),
        sa.Column("reported_on", sa.Date(), nullable=True),
        # The provider's own figure (the street's basis) and the consensus
        # it set it against.
        sa.Column("actual", FIGURE, nullable=True),
        sa.Column("estimate", FIGURE, nullable=True),
        sa.Column("currency", sa.String(length=3), nullable=True),
        sa.Column("payload_sha256", sa.String(length=64), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        _series_key("estimate_actuals"),
        sa.UniqueConstraint(
            "ticker_id",
            "source",
            "origin",
            "metric",
            "period_end",
            "as_of",
            name="uq_estimate_actuals_day",
        ),
        sa.CheckConstraint(
            "origin IN ('provider', 'history', 'archive')",
            name="ck_estimate_actuals_origin",
        ),
        sa.CheckConstraint(
            "metric IN ('eps', 'revenue')", name="ck_estimate_actuals_metric"
        ),
        sa.CheckConstraint("seen_through >= as_of", name="ck_estimate_actuals_span"),
        schema="raw",
    )

    op.create_table(
        "estimate_reports",
        sa.Column("id", sa.BigInteger(), sa.Identity(), nullable=False),
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("origin", sa.String(), nullable=False),
        sa.Column("metric", sa.String(), nullable=False),
        # The day the quarter was reported, in New York: the record's only
        # date. The quarter is the one the company's calendar ends before it.
        sa.Column("reported_on", sa.Date(), nullable=False),
        # The first and last day the record was read at these values; its
        # figures are on the share count of as_of.
        sa.Column("as_of", sa.Date(), nullable=False),
        sa.Column("seen_through", sa.Date(), nullable=False),
        sa.Column("actual", FIGURE, nullable=True),
        sa.Column("estimate", FIGURE, nullable=True),
        sa.Column("currency", sa.String(length=3), nullable=True),
        sa.Column("payload_sha256", sa.String(length=64), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        _series_key("estimate_reports"),
        sa.UniqueConstraint(
            "ticker_id",
            "source",
            "origin",
            "metric",
            "reported_on",
            "as_of",
            name="uq_estimate_reports_day",
        ),
        sa.CheckConstraint(
            "origin IN ('history', 'archive')", name="ck_estimate_reports_origin"
        ),
        sa.CheckConstraint("metric IN ('eps')", name="ck_estimate_reports_metric"),
        sa.CheckConstraint("seen_through >= as_of", name="ck_estimate_reports_span"),
        sa.CheckConstraint(
            "actual IS NOT NULL OR estimate IS NOT NULL",
            name="ck_estimate_reports_figures",
        ),
        schema="raw",
    )

    op.create_table(
        "estimate_payloads",
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("kind", sa.String(), nullable=False),
        # The day the response stands for: a snapshot's as_of.
        sa.Column("observed_on", sa.Date(), nullable=False),
        sa.Column("fetched_at", sa.DateTime(timezone=True), nullable=False),
        # Without a session token.
        sa.Column("url", sa.String(), nullable=False),
        # gzipped canonical JSON in the blob store (DOCUMENT_STORE): a
        # quoteSummary response ('quote_summary'), the quarterly record
        # ('history'), an archived page as read ('archive') or read as nothing
        # ('archive_unread').
        sa.Column("sha256", sa.String(length=64), nullable=False),
        sa.PrimaryKeyConstraint("ticker_id", "source", "kind", "observed_on"),
        _series_key("estimate_payloads"),
        sa.CheckConstraint(
            "kind IN ('quote_summary', 'history', 'archive', 'archive_unread')",
            name="ck_estimate_payloads_kind",
        ),
        schema="raw",
    )

    # The consensus an agent read from a public page where the provider
    # serves none (fiscal years past its two, a long-term growth rate, a
    # listing it fails for), loaded from each company's
    # manual-estimates.csv by make overrides-load (docs/estimates.md,
    # section 11). Each row is one figure as the page printed it on as_of.
    op.create_table(
        "manual_estimates",
        sa.Column("id", sa.Integer(), autoincrement=False, nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("ticker", sa.String(), nullable=False),
        # The day the page was read.
        sa.Column("as_of", sa.Date(), nullable=False),
        sa.Column("metric", sa.String(), nullable=False),
        # The fiscal quarter (1-4) or year (0) as the company's calendar
        # names it; none for a long-term rate.
        sa.Column("fiscal_year", sa.Integer(), nullable=True),
        sa.Column("fiscal_quarter", sa.Integer(), nullable=True),
        # On the share count of as_of; a long-term rate as a fraction.
        sa.Column("mean", FIGURE, nullable=False),
        sa.Column("low", FIGURE, nullable=True),
        sa.Column("high", FIGURE, nullable=True),
        sa.Column("analysts", sa.Integer(), nullable=True),
        sa.Column("currency", sa.String(length=3), nullable=True),
        # The site the page is on: 'wallstreetzen', 'finviz', 'yahoo'.
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("source_url", sa.String(), nullable=False),
        # The page's own words for the figure.
        sa.Column("quote", sa.String(), nullable=False),
        # The second source and its figures, or why there is none.
        sa.Column("note", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
            name="fk_manual_estimates_company_id",
        ),
        sa.CheckConstraint(
            "metric IN ('eps', 'revenue', 'eps_growth_long_term')",
            name="ck_manual_estimates_metric",
        ),
        sa.CheckConstraint(
            "(metric = 'eps_growth_long_term' AND fiscal_year IS NULL "
            "AND fiscal_quarter IS NULL) OR (metric <> 'eps_growth_long_term' "
            "AND fiscal_year IS NOT NULL AND fiscal_quarter BETWEEN 0 AND 4)",
            name="ck_manual_estimates_period",
        ),
        sa.CheckConstraint(
            "(low IS NULL OR low <= mean) AND (high IS NULL OR high >= mean)",
            name="ck_manual_estimates_range",
        ),
        sa.CheckConstraint(
            "analysts IS NULL OR analysts > 0", name="ck_manual_estimates_analysts"
        ),
        schema="config",
    )

    op.create_table(
        "consensus_estimates",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        sa.Column("snapshot_id", sa.BigInteger(), autoincrement=False, nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("origin", sa.String(), nullable=False),
        sa.Column("metric", sa.String(), nullable=False),
        sa.Column("period", sa.String(), nullable=False),
        # The fiscal quarter (1-4) or year (0); none for a long-term rate.
        sa.Column("fiscal_year", sa.Integer(), nullable=True),
        sa.Column("fiscal_quarter", sa.Integer(), nullable=True),
        # The calendar's end of the period, and the provider's date for it.
        sa.Column("period_end", sa.Date(), nullable=True),
        sa.Column("provider_period_end", sa.Date(), nullable=True),
        sa.Column("as_of", sa.Date(), nullable=False),
        sa.Column("seen_through", sa.Date(), nullable=False),
        # On today's share count: the provider's figure times split_factor.
        sa.Column("mean", FIGURE, nullable=False),
        sa.Column("low", FIGURE, nullable=True),
        sa.Column("high", FIGURE, nullable=True),
        sa.Column("analysts", sa.Integer(), nullable=True),
        sa.Column("year_ago", FIGURE, nullable=True),
        sa.Column("currency", sa.String(length=3), nullable=True),
        sa.Column("split_factor", sa.Float(), nullable=False),
        # The day the period's results came out, where they have.
        sa.Column("reported_on", sa.Date(), nullable=True),
        sa.Column("source_url", sa.String(), nullable=True),
        sa.Column("quote", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("snapshot_id"),
        sa.CheckConstraint(
            "fiscal_quarter IS NULL OR fiscal_quarter BETWEEN 0 AND 4",
            name="ck_consensus_estimates_quarter",
        ),
        schema="derived",
    )
    op.create_index(
        "ix_consensus_estimates_company_id",
        "consensus_estimates",
        ["company_id"],
        schema="derived",
    )
    op.create_index(
        "ix_consensus_estimates_period",
        "consensus_estimates",
        ["ticker_id", "metric", "fiscal_year", "fiscal_quarter", "as_of"],
        schema="derived",
    )

    op.create_table(
        "estimate_surprises",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        # The live response's actual ('provider'), else the quarterly
        # record's ('history').
        sa.Column("origin", sa.String(), nullable=False),
        sa.Column("metric", sa.String(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=False),
        sa.Column("fiscal_quarter", sa.Integer(), nullable=False),
        sa.Column("period_end", sa.Date(), nullable=False),
        sa.Column("reported_on", sa.Date(), nullable=True),
        # On today's share count: the provider's figures times split_factor.
        sa.Column("estimate", FIGURE, nullable=True),
        sa.Column("actual", FIGURE, nullable=True),
        sa.Column("surprise", FIGURE, nullable=True),
        sa.Column("surprise_pct", sa.Float(), nullable=True),
        sa.Column("currency", sa.String(length=3), nullable=True),
        sa.Column("split_factor", sa.Float(), nullable=False),
        # The company's own EPS for the quarter as first printed, on today's
        # count: GAAP diluted and non-GAAP diluted (the KPI tables).
        sa.Column("eps_diluted", FIGURE, nullable=True),
        sa.Column("non_gaap_eps_diluted", FIGURE, nullable=True),
        # Which of the two the actual follows: 'gaap', 'adjusted' or
        # 'unknown'; none where the KPI tables hold neither.
        sa.Column("basis", sa.String(), nullable=True),
        sa.Column("as_of", sa.Date(), nullable=False),
        sa.PrimaryKeyConstraint(
            "ticker_id", "source", "metric", "fiscal_year", "fiscal_quarter"
        ),
        sa.CheckConstraint(
            "fiscal_quarter BETWEEN 1 AND 4", name="ck_estimate_surprises_quarter"
        ),
        sa.CheckConstraint(
            "basis IS NULL OR basis IN ('gaap', 'adjusted', 'unknown')",
            name="ck_estimate_surprises_basis",
        ),
        schema="derived",
    )
    op.create_index(
        "ix_estimate_surprises_company_id",
        "estimate_surprises",
        ["company_id"],
        schema="derived",
    )

    op.create_table(
        "forward_bases",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        sa.Column("effective_date", sa.Date(), nullable=False),
        # fy1, the first fiscal year not yet reported, from the end of the
        # year before it to its own: the twelve months ahead blend it with
        # fy2 by the share still ahead on each day.
        sa.Column("fiscal_year", sa.Integer(), nullable=False),
        sa.Column("fy1_start", sa.Date(), nullable=True),
        sa.Column("fy1_end", sa.Date(), nullable=False),
        # What a close on the row's days is multiplied by to stand on
        # today's share count, by the price provider's splits.
        sa.Column("split_factor", FIGURE, nullable=False),
        sa.Column("eps_currency", sa.String(length=3), nullable=True),
        sa.Column("eps_fy1", FIGURE, nullable=True),
        sa.Column("eps_fy2", FIGURE, nullable=True),
        sa.Column("eps_year_ago", FIGURE, nullable=True),
        # The furthest of fy3 to fy5 the consensus holds, and the yearly
        # rate from fy1 to it.
        sa.Column("far_year", sa.Integer(), nullable=True),
        sa.Column("eps_far", FIGURE, nullable=True),
        sa.Column("eps_growth_far", FIGURE, nullable=True),
        sa.Column("eps_growth_long_term", FIGURE, nullable=True),
        sa.Column("revenue_currency", sa.String(length=3), nullable=True),
        sa.Column("revenue_fy1", FIGURE, nullable=True),
        sa.Column("revenue_fy2", FIGURE, nullable=True),
        sa.Column("revenue_year_ago", FIGURE, nullable=True),
        # The latest day of the snapshots read, and where fy1's came from.
        sa.Column("as_of", sa.Date(), nullable=True),
        sa.Column("origin", sa.String(), nullable=True),
        # An estimate read names no currency (Yahoo's pages before 2010).
        sa.Column("approximate", sa.Boolean(), nullable=False),
        sa.PrimaryKeyConstraint("ticker_id", "effective_date"),
        schema="derived",
    )
    op.create_index(
        "ix_forward_bases_company_id",
        "forward_bases",
        ["company_id"],
        schema="derived",
    )


def downgrade() -> None:
    op.drop_table("forward_bases", schema="derived")
    op.drop_table("estimate_surprises", schema="derived")
    op.drop_table("consensus_estimates", schema="derived")
    op.drop_table("manual_estimates", schema="config")
    for table in (
        "estimate_payloads",
        "estimate_reports",
        "estimate_actuals",
        "estimate_snapshots",
        "estimate_series",
    ):
        op.drop_table(table, schema="raw")
