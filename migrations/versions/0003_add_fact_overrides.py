"""Add fact overrides and fact dimensions tables

Revision ID: 0003
Revises: 0002
Create Date: 2026-03-01 10:00:00.000000

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "financial_fact_dimensions",
        sa.Column("fact_id", sa.BigInteger(), nullable=False),
        sa.Column("ordinal", sa.Integer(), nullable=False),
        sa.Column("axis", sa.String(), nullable=False),
        sa.Column("member", sa.String(), nullable=False),
        sa.Column("member_label", sa.String(), nullable=False),
        sa.Column(
            "is_default",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.ForeignKeyConstraint(
            ["fact_id"],
            ["raw.financial_facts.id"],
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("fact_id", "ordinal"),
        schema="raw",
    )

    # Create rewrite rules table
    op.create_table(
        "financial_facts_overrides",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("concept", sa.String(), nullable=False),
        sa.Column("statement", sa.String(), nullable=False),
        sa.Column("axis", sa.String(), nullable=True),
        sa.Column("member", sa.String(), nullable=True),
        sa.Column("label", sa.String(), nullable=True),
        sa.Column("form_type", sa.String(), nullable=True),
        sa.Column("from_period", sa.Date(), nullable=True),
        sa.Column("to_period", sa.Date(), nullable=True),
        sa.Column("from_filing_period", sa.Date(), nullable=True),
        sa.Column("to_filing_period", sa.Date(), nullable=True),
        sa.Column("is_global", sa.Boolean(), nullable=False),
        # override target
        sa.Column("to_concept", sa.String(), nullable=False),
        sa.Column("to_axis", sa.String(), nullable=True),
        sa.Column("to_member", sa.String(), nullable=True),
        sa.Column("to_member_label", sa.String(), nullable=True),
        sa.Column("to_weight", sa.Numeric(), nullable=True),
        sa.Column(
            "action",
            sa.String(),
            nullable=False,
            server_default="rewrite",
        ),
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
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
            name="fk_financial_facts_overrides_company_id",
        ),
        sa.CheckConstraint(
            "(to_axis IS NULL AND to_member IS NULL AND to_member_label IS NULL) "
            "OR (to_axis IS NOT NULL AND to_member IS NOT NULL AND to_member_label IS NOT NULL)",
            name="chk_ffo_dimension_target_all_or_none",
        ),
        sa.CheckConstraint(
            "action IN ('rewrite', 'clone')",
            name="ck_financial_facts_overrides_action",
        ),
        sa.CheckConstraint(
            "action <> 'clone' OR ("
            "to_axis IS NOT NULL AND to_member IS NOT NULL "
            "AND to_member_label IS NOT NULL)",
            name="ck_financial_facts_overrides_clone_target",
        ),
        # A global row is company 0's: the stages read either column.
        sa.CheckConstraint(
            "is_global = (company_id = 0)",
            name="ck_financial_facts_overrides_is_global",
        ),
        schema="config",
    )

    op.create_index(
        "ix_financial_facts_overrides_match",
        "financial_facts_overrides",
        [
            "company_id",
            "concept",
            "statement",
            "axis",
            "member",
            "label",
            "form_type",
            "from_period",
            "to_period",
        ],
        schema="config",
    )

    # Create trigger to update updated_at timestamp
    op.execute(
        """
        CREATE TRIGGER update_financial_facts_overrides_updated_at
        BEFORE UPDATE ON config.financial_facts_overrides
        FOR EACH ROW
        EXECUTE FUNCTION update_updated_at_column();
    """
    )

    # What each config table held when ``make overrides-load`` last wrote it,
    # as a hash: a table that no longer matches was edited since (through
    # the admin API or by hand), and the next load refuses to erase that
    # unless forced.
    # One row per table and company: a load can replace one company's rows,
    # and a hash says whether that company's were edited since.
    op.create_table(
        "override_loads",
        sa.Column("table_name", sa.String(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("content_hash", sa.String(), nullable=False),
        sa.Column("row_count", sa.Integer(), nullable=False),
        sa.Column(
            "loaded_at",
            sa.DateTime(),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
        sa.PrimaryKeyConstraint("table_name", "company_id"),
        schema="config",
    )

    # Rows come from migrations/data/{global,companies/*}/financial-facts-overrides.csv,
    # loaded by
    # ``make db-init`` / ``make overrides-load`` (filings.scripts.seed_overrides),
    # which validates them; the migration only creates the table.


def downgrade() -> None:
    op.drop_table("override_loads", schema="config")
    op.drop_table("financial_fact_dimensions", schema="raw")
    op.execute(
        "DROP TRIGGER IF EXISTS update_financial_facts_overrides_updated_at ON config.financial_facts_overrides"
    )
    op.drop_index(
        "ix_financial_facts_overrides_match",
        table_name="financial_facts_overrides",
        schema="config",
    )
    op.drop_table("financial_facts_overrides", schema="config")
