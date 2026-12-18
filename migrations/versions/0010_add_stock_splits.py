"""Add stock splits: what each source shows, a person's word on them, and the merge.

Config, loaded from ``migrations/data/{global,companies/*}/stock-split-overrides.csv`` by ``make
overrides-load``: ``stock_split_overrides``, a pin that adds a split or fixes
its date, or a delete that vetoes one.

Docs: ``document_split_mentions``, each sentence of a stored document that
states a split, rebuilt by ``make documents-extract``.

Derived, written by the refresh (filings/splits/): ``filing_splits``, the
splits the filings' reprints show with the overrides, which the statements
read; ``document_splits``, those the releases' tables and sentences show; and
``stock_splits``, every source merged, which the per-share charts read.

Revision ID: 0010
Revises: 0009
Create Date: 2026-12-10 00:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0010"
down_revision = "0009"
branch_labels = None
depends_on = None


def _timestamps() -> list[sa.Column]:
    return [
        sa.Column(
            "created_at",
            sa.DateTime(),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    ]


def upgrade() -> None:
    # A person's word on a stock split, over what the filings and documents
    # show (filings/splits/resolve.py): a pin adds a split or fixes its date,
    # a delete vetoes one.
    op.create_table(
        "stock_split_overrides",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("effective_date", sa.Date(), nullable=False),
        # new_shares for old_shares: 7 for 1, or 1 for 10 for a reverse split.
        sa.Column("new_shares", sa.Integer(), nullable=False),
        sa.Column("old_shares", sa.Integer(), nullable=False),
        sa.Column(
            "action", sa.String(), nullable=False, server_default=sa.text("'pin'")
        ),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("quote", sa.String(), nullable=False),
        *_timestamps(),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
            name="fk_stock_split_overrides_company_id",
        ),
        sa.CheckConstraint(
            "action IN ('pin', 'delete')", name="ck_stock_split_overrides_action"
        ),
        schema="config",
    )

    op.execute(
        """
        CREATE TRIGGER update_stock_split_overrides_updated_at
        BEFORE UPDATE ON config.stock_split_overrides
        FOR EACH ROW
        EXECUTE FUNCTION update_updated_at_column();
        """
    )

    # Each sentence of a prose document that states a stock split, rebuilt
    # by `make documents-extract` (filings/documents/split_mentions.py).
    op.create_table(
        "document_split_mentions",
        sa.Column("id", sa.BigInteger(), nullable=False),
        sa.Column("document_id", sa.Integer(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("new_shares", sa.Integer(), nullable=False),
        sa.Column("old_shares", sa.Integer(), nullable=False),
        sa.Column("effective_date", sa.Date(), nullable=True),
        sa.Column("month_start", sa.Date(), nullable=True),
        sa.Column("month_end", sa.Date(), nullable=True),
        sa.Column("quote", sa.String(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["document_id"],
            ["docs.source_documents.id"],
            name="fk_document_split_mentions_document_id",
            ondelete="CASCADE",
        ),
        schema="docs",
    )
    op.create_index(
        "ix_document_split_mentions_company_id",
        "document_split_mentions",
        ["company_id"],
        schema="docs",
    )

    # Stock splits as the filings alone show them, which the statements read,
    # and from every source, which the KPI charts read (filings/splits/).
    for name in ("filing_splits", "stock_splits"):
        op.create_table(
            name,
            sa.Column("company_id", sa.Integer(), nullable=False),
            sa.Column("effective_date", sa.Date(), nullable=False),
            sa.Column("new_shares", sa.Integer(), nullable=False),
            sa.Column("old_shares", sa.Integer(), nullable=False),
            # The last print on the old count and the first on the new.
            sa.Column("after_date", sa.Date(), nullable=True),
            sa.Column("by_date", sa.Date(), nullable=True),
            sa.Column("sources", sa.String(), nullable=False),
            sa.Column("reprints", sa.Integer(), nullable=False),
            sa.Column("periods", sa.Integer(), nullable=False),
            sa.Column("is_confirmed", sa.Boolean(), nullable=False),
            sa.Column("is_applied", sa.Boolean(), nullable=False),
            sa.Column("override_id", sa.Integer(), nullable=True),
            sa.Column("conflict", sa.String(), nullable=False),
            sa.Column("source_url", sa.String(), nullable=False),
            sa.Column("quote", sa.String(), nullable=False),
            sa.Column("evidence_url", sa.String(), nullable=False),
            sa.Column("evidence_quote", sa.String(), nullable=False),
            sa.PrimaryKeyConstraint(
                "company_id", "effective_date", "new_shares", "old_shares"
            ),
            schema="derived",
        )
    op.create_table(
        "document_splits",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("new_shares", sa.Integer(), nullable=False),
        sa.Column("old_shares", sa.Integer(), nullable=False),
        sa.Column("after_date", sa.Date(), nullable=True),
        sa.Column("by_date", sa.Date(), nullable=True),
        sa.Column("stated_date", sa.Date(), nullable=True),
        sa.Column("month_start", sa.Date(), nullable=True),
        sa.Column("month_end", sa.Date(), nullable=True),
        sa.Column("first_published", sa.Date(), nullable=True),
        sa.Column("last_published", sa.Date(), nullable=True),
        sa.Column("is_confirmed", sa.Boolean(), nullable=False),
        sa.Column("reprints", sa.Integer(), nullable=False),
        sa.Column("periods", sa.Integer(), nullable=False),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("quote", sa.String(), nullable=False),
        schema="derived",
    )
    op.create_index(
        "ix_document_splits_company_id",
        "document_splits",
        ["company_id"],
        schema="derived",
    )


def downgrade() -> None:
    for table in ("stock_splits", "document_splits", "filing_splits"):
        op.drop_table(table, schema="derived")
    op.drop_table("document_split_mentions", schema="docs")
    op.execute(
        "DROP TRIGGER IF EXISTS update_stock_split_overrides_updated_at "
        "ON config.stock_split_overrides"
    )
    op.drop_table("stock_split_overrides", schema="config")
