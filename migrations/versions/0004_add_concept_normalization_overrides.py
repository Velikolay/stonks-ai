"""Add concept normalization overrides table

Revision ID: 0004
Revises: 0003
Create Date: 2025-01-27 10:00:00.000000

"""

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Create concept normalization mapping table
    op.create_table(
        "concept_normalization_overrides",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("concept", sa.String(), nullable=False),
        sa.Column("statement", sa.String(), nullable=False),
        sa.Column("normalized_label", sa.String(), nullable=False),
        sa.Column("is_abstract", sa.Boolean(), nullable=False),
        sa.Column("is_global", sa.Boolean(), nullable=False),
        sa.Column("description", sa.String(), nullable=True),
        sa.Column("unit", sa.String(), nullable=True),
        sa.Column("weight", sa.Numeric(), nullable=True),
        sa.Column("parent_concept", sa.String(), nullable=True),
        sa.Column("abstract_concept", sa.String(), nullable=True),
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
        sa.PrimaryKeyConstraint("company_id", "concept", "statement"),
        sa.ForeignKeyConstraint(
            ["abstract_concept", "statement", "company_id"],
            [
                "config.concept_normalization_overrides.concept",
                "config.concept_normalization_overrides.statement",
                "config.concept_normalization_overrides.company_id",
            ],
            name="fk_concept_normalization_overrides_abstract_concept",
        ),
        sa.ForeignKeyConstraint(
            ["parent_concept", "statement", "company_id"],
            [
                "config.concept_normalization_overrides.concept",
                "config.concept_normalization_overrides.statement",
                "config.concept_normalization_overrides.company_id",
            ],
            name="fk_concept_normalization_overrides_parent_concept",
        ),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
            name="fk_concept_normalization_overrides_company_id",
        ),
        # A global row is company 0's: the stages read either column.
        sa.CheckConstraint(
            "is_global = (company_id = 0)",
            name="ck_concept_normalization_overrides_is_global",
        ),
        schema="config",
    )

    # Create indexes for parent_concept and abstract_concept
    op.execute(
        """
        CREATE INDEX idx_concept_normalization_overrides_parent_concept ON config.concept_normalization_overrides (parent_concept, statement, company_id);
    """
    )

    op.execute(
        """
        CREATE INDEX idx_concept_normalization_overrides_abstract_concept ON config.concept_normalization_overrides (abstract_concept, statement, company_id);
    """
    )

    op.execute(
        """
        CREATE INDEX idx_concept_normalization_overrides_concept_statement ON config.concept_normalization_overrides (concept, statement);
    """
    )

    # Create trigger to update updated_at timestamp
    op.execute(
        """
        CREATE TRIGGER update_concept_normalization_overrides_updated_at
        BEFORE UPDATE ON config.concept_normalization_overrides
        FOR EACH ROW
        EXECUTE FUNCTION update_updated_at_column();
    """
    )

    # Rows come from migrations/data/{global,companies/*}/concept-normalization-overrides.csv, loaded by
    # ``make db-init`` / ``make overrides-load`` (filings.scripts.seed_overrides),
    # which validates them; the migration only creates the table.


def downgrade() -> None:
    # Drop triggers
    op.execute(
        "DROP TRIGGER IF EXISTS update_concept_normalization_overrides_updated_at ON config.concept_normalization_overrides"
    )

    # Drop indexes for parent_concept and abstract_concept
    op.execute(
        "DROP INDEX IF EXISTS config.idx_concept_normalization_overrides_parent_concept"
    )
    op.execute(
        "DROP INDEX IF EXISTS config.idx_concept_normalization_overrides_abstract_concept"
    )
    op.execute(
        "DROP INDEX IF EXISTS config.idx_concept_normalization_overrides_concept_statement"
    )

    # Drop concept_normalization_overrides table
    op.drop_table("concept_normalization_overrides", schema="config")
