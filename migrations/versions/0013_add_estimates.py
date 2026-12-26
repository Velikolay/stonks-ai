"""Add analyst consensus estimates: snapshots as they stood each day.

Raw, written by ``make estimates-ingest`` and ``make estimates-restore``
only (filings/market/estimates/, docs/estimates.md):

- ``estimate_series``: one row per listing and provider, with how fresh it
  is;
- ``estimate_snapshots``: a run of days one metric of one period stood at
  the same consensus;
- ``estimate_actuals``: the provider's reported figures and the consensus
  each was set against;
- ``estimate_payloads``: the responses they were read from, by their hash
  in the blob store.

A consensus cannot be fetched again for a past day, so these tables refer
to ``core.tickers`` on delete restrict: a ticker that has estimates is not
deleted with them.

Derived, rebuilt by the ``estimates`` refresh group:

- ``consensus_estimates``: each snapshot placed on the company's fiscal
  quarter or year, its per-share figures on today's share count.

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
        # an earlier day's mean, its quarterly history, an archived page.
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
            "origin IN ('provider', 'trend', 'history', 'archive')",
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
        "estimate_payloads",
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("kind", sa.String(), nullable=False),
        # The day the response stands for: a snapshot's as_of.
        sa.Column("observed_on", sa.Date(), nullable=False),
        sa.Column("fetched_at", sa.DateTime(timezone=True), nullable=False),
        # Without a session token.
        sa.Column("url", sa.String(), nullable=False),
        # gzipped canonical JSON in the blob store (DOCUMENT_STORE).
        sa.Column("sha256", sa.String(length=64), nullable=False),
        sa.PrimaryKeyConstraint("ticker_id", "source", "kind", "observed_on"),
        _series_key("estimate_payloads"),
        schema="raw",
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


def downgrade() -> None:
    op.drop_table("consensus_estimates", schema="derived")
    for table in (
        "estimate_payloads",
        "estimate_actuals",
        "estimate_snapshots",
        "estimate_series",
    ):
        op.drop_table(table, schema="raw")
