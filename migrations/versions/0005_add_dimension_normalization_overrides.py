"""Add dimension normalization, breakdown overrides, and dimension_breakdowns

Revision ID: 0005
Revises: 0004
Create Date: 2025-01-27 10:00:00.000000

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Create dimension normalization mapping table
    op.create_table(
        "dimension_normalization_overrides",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("axis", sa.String(), nullable=False),
        sa.Column("member", sa.String(), nullable=True),
        sa.Column("member_label", sa.String(), nullable=True),
        sa.Column("is_global", sa.Boolean(), nullable=False),
        sa.Column("normalized_axis_label", sa.String(), nullable=False),
        sa.Column("normalized_member_label", sa.String(), nullable=True),
        sa.Column("tags", sa.ARRAY(sa.String()), nullable=True),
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
            name="fk_dimension_normalization_overrides_company_id",
        ),
        # A global row is company 0's: the stages read either column.
        sa.CheckConstraint(
            "is_global = (company_id = 0)",
            name="ck_dimension_normalization_overrides_is_global",
        ),
        schema="config",
    )

    op.create_index(
        "ix_dimension_normalization_overrides_match",
        "dimension_normalization_overrides",
        ["company_id", "axis", "member", "member_label"],
        schema="config",
    )

    # Create trigger to update updated_at timestamp
    op.execute(
        """
        CREATE TRIGGER update_dimension_normalization_overrides_updated_at
        BEFORE UPDATE ON config.dimension_normalization_overrides
        FOR EACH ROW
        EXECUTE FUNCTION update_updated_at_column();
    """
    )

    # Rows come from migrations/data/{global,companies/*}/dimension-normalization-overrides.csv, loaded by
    # ``make db-init`` / ``make overrides-load`` (filings.scripts.seed_overrides),
    # which validates them; the migration only creates the table.

    # One row per breakdown: members of one axis that add up to a parent member,
    # or to the undimensioned line when parent_member is ''. A parent's rows
    # replace its inferred breakdowns; empty members leaves it without any.
    op.create_table(
        "dimension_breakdown_overrides",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("normalized_label", sa.String(), nullable=True),
        sa.Column("axis", sa.String(), nullable=False),
        sa.Column("parent_member", sa.String(), nullable=False),
        sa.Column("members", sa.ARRAY(sa.String()), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
            name="fk_dimension_breakdown_overrides_company_id",
        ),
        schema="config",
    )

    # Rows come from migrations/data/{global,companies/*}/dimension-breakdown-overrides.csv, loaded by
    # ``make db-init`` / ``make overrides-load`` (filings.scripts.seed_overrides),
    # which validates them; the migration only creates the table.

    # Derived breakdowns: sets of members that add up to a parent in the listed
    # fiscal years.
    op.create_table(
        "dimension_breakdowns",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("statement", sa.String(), nullable=False),
        sa.Column("normalized_label", sa.String(), nullable=False),
        sa.Column("axis", sa.String(), nullable=False),
        sa.Column("parent_member", sa.String(), nullable=False),
        sa.Column("members", sa.ARRAY(sa.String()), nullable=False),
        sa.Column("fiscal_years", sa.ARRAY(sa.Integer()), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.PrimaryKeyConstraint(
            "company_id",
            "statement",
            "normalized_label",
            "axis",
            "parent_member",
            "members",
        ),
        schema="derived",
    )


def downgrade() -> None:
    op.drop_table("dimension_breakdowns", schema="derived")
    op.drop_table("dimension_breakdown_overrides", schema="config")

    # Drop triggers
    op.execute(
        "DROP TRIGGER IF EXISTS update_dimension_normalization_overrides_updated_at ON config.dimension_normalization_overrides"
    )

    op.drop_index(
        "ix_dimension_normalization_overrides_match",
        table_name="dimension_normalization_overrides",
        schema="config",
    )

    # Drop dimension_normalization_overrides table
    op.drop_table("dimension_normalization_overrides", schema="config")
