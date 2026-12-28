"""Add daily market prices: bars as traded, actions, factors, fiscal periods.

Raw, written by ``make prices-ingest`` only (filings/market/prices/):
``price_series``, one row per priced listing of ``core.tickers`` with its
source and how fresh it is; ``price_bars``, a bar per trading day at the
prices and volume printed that day; ``price_actions``, the splits and cash
dividends the provider lists, and the splits a company's
``price-splits.csv`` adds. Adjusted prices are derived from these, never
downloaded (docs/market-data.md).

Derived, rebuilt by the refresh's ``prices`` group: ``price_adjustments``,
the factors per ex-date that put a bar on today's share count, with or
without the dividends since reinvested; ``period_prices``, each listing's
prices per closed fiscal quarter and year.

Revision ID: 0011
Revises: 0010
Create Date: 2026-12-25 00:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0011"
down_revision = "0010"
branch_labels = None
depends_on = None

PRICE = sa.Numeric(precision=18, scale=6)


def upgrade() -> None:
    op.create_table(
        "price_series",
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        # One series, one provider: 'yahoo', and the symbol it was asked for.
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("symbol", sa.String(), nullable=False),
        sa.Column("currency", sa.String(length=3), nullable=True),
        # The company's shares one traded unit stands for: 5 for TSMC's
        # ADS, 1 for a listing of the shares themselves
        # (price-listings.csv, which the ingest copies here).
        sa.Column(
            "ordinary_per_unit",
            sa.Numeric(precision=18, scale=6),
            nullable=False,
            server_default=sa.text("1"),
        ),
        sa.Column("first_bar_date", sa.Date(), nullable=True),
        sa.Column("last_bar_date", sa.Date(), nullable=True),
        # The last day whose bar is final; none after it is stored.
        sa.Column("final_through", sa.Date(), nullable=True),
        # The last fetch that stored bars, and the last attempt.
        sa.Column("fetched_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "checked_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("error", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("ticker_id"),
        # A ticker deleted takes its prices: the provider gives them again.
        sa.ForeignKeyConstraint(
            ["ticker_id"],
            ["core.tickers.id"],
            name="fk_price_series_ticker_id",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "status IN ('ok', 'failed', 'conflict')", name="ck_price_series_status"
        ),
        sa.CheckConstraint(
            "ordinary_per_unit > 0", name="ck_price_series_ordinary_per_unit"
        ),
        schema="raw",
    )

    op.create_table(
        "price_bars",
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        sa.Column("trade_date", sa.Date(), nullable=False),
        sa.Column("open", PRICE, nullable=False),
        sa.Column("high", PRICE, nullable=False),
        sa.Column("low", PRICE, nullable=False),
        sa.Column("close", PRICE, nullable=False),
        sa.Column("volume", sa.BigInteger(), nullable=False),
        sa.PrimaryKeyConstraint("ticker_id", "trade_date"),
        sa.ForeignKeyConstraint(
            ["ticker_id"],
            ["raw.price_series.ticker_id"],
            name="fk_price_bars_ticker_id",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "low > 0 AND low <= open AND low <= close "
            "AND high >= open AND high >= close AND volume >= 0",
            name="ck_price_bars_range",
        ),
        schema="raw",
    )

    op.create_table(
        "price_actions",
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        # Effective from the open of this day.
        sa.Column("ex_date", sa.Date(), nullable=False),
        sa.Column("kind", sa.String(), nullable=False),
        # A split: new_shares for every old_shares (4 for 1, 77 for 100).
        sa.Column("new_shares", sa.Numeric(), nullable=True),
        sa.Column("old_shares", sa.Numeric(), nullable=True),
        # A dividend per share, on the count of the day before ex_date.
        sa.Column("amount", PRICE, nullable=True),
        sa.Column("origin", sa.String(), nullable=False),
        sa.PrimaryKeyConstraint("ticker_id", "ex_date", "kind"),
        sa.ForeignKeyConstraint(
            ["ticker_id"],
            ["raw.price_series.ticker_id"],
            name="fk_price_actions_ticker_id",
            ondelete="CASCADE",
        ),
        sa.CheckConstraint(
            "(kind = 'split' AND new_shares > 0 AND old_shares > 0 "
            "AND amount IS NULL) OR (kind = 'dividend' AND amount IS NOT NULL "
            "AND new_shares IS NULL AND old_shares IS NULL AND origin = 'provider')",
            name="ck_price_actions_kind",
        ),
        sa.CheckConstraint(
            "origin IN ('provider', 'override')", name="ck_price_actions_origin"
        ),
        schema="raw",
    )

    # A bar dated before ex_date, and on or after the ex-date before it,
    # times split_factor is on today's share count; times total_factor it
    # also has every dividend since reinvested.
    op.create_table(
        "price_adjustments",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        sa.Column("ex_date", sa.Date(), nullable=False),
        sa.Column("split_factor", sa.Float(), nullable=False),
        sa.Column("total_factor", sa.Float(), nullable=False),
        sa.PrimaryKeyConstraint("ticker_id", "ex_date"),
        schema="derived",
    )
    op.create_index(
        "ix_price_adjustments_company_id",
        "price_adjustments",
        ["company_id"],
        schema="derived",
    )

    # fiscal_quarter 0 is the year. close is as traded on close_date, the
    # period's last trading day; average_close, high, low and volume cover
    # the period on close_date's share count, and the factors are
    # close_date's.
    op.create_table(
        "period_prices",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("ticker_id", sa.Integer(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=False),
        sa.Column("fiscal_quarter", sa.Integer(), nullable=False),
        sa.Column("period_start", sa.Date(), nullable=False),
        sa.Column("period_end", sa.Date(), nullable=False),
        sa.Column("close_date", sa.Date(), nullable=False),
        sa.Column("close", PRICE, nullable=False),
        sa.Column("average_close", sa.Float(), nullable=False),
        sa.Column("high", sa.Float(), nullable=False),
        sa.Column("low", sa.Float(), nullable=False),
        sa.Column("volume", sa.BigInteger(), nullable=False),
        sa.Column("trading_days", sa.Integer(), nullable=False),
        sa.Column("split_factor", sa.Float(), nullable=False),
        sa.Column("total_factor", sa.Float(), nullable=False),
        sa.PrimaryKeyConstraint("ticker_id", "fiscal_year", "fiscal_quarter"),
        sa.CheckConstraint(
            "fiscal_quarter BETWEEN 0 AND 4", name="ck_period_prices_quarter"
        ),
        schema="derived",
    )
    op.create_index(
        "ix_period_prices_company_id",
        "period_prices",
        ["company_id"],
        schema="derived",
    )


def downgrade() -> None:
    op.drop_table("period_prices", schema="derived")
    op.drop_table("price_adjustments", schema="derived")
    for table in ("price_actions", "price_bars", "price_series"):
        op.drop_table(table, schema="raw")
