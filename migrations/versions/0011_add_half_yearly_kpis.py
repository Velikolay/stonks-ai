"""Half-yearly KPIs, and engagement and retention as KPI categories.

Some KPIs are published twice a year (Netflix's hours viewed, in its
engagement report) or over a span a quarter and a year do not cover.
``kpi_extracted_facts.period_months`` states that span, and
``half_yearly_kpis`` holds the first and second half of a fiscal year.

Revision ID: 0011
Revises: 0010
Create Date: 2026-11-28 00:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0011"
down_revision = "0010"
branch_labels = None
depends_on = None

_CATEGORIES = "('operating', 'engagement', 'retention', 'non_gaap', 'anchor')"


def upgrade() -> None:
    op.add_column(
        "kpi_extracted_facts", sa.Column("period_months", sa.Integer(), nullable=True)
    )
    op.drop_constraint("ck_kpi_definitions_category", "kpi_definitions")
    op.create_check_constraint(
        "ck_kpi_definitions_category", "kpi_definitions", f"category IN {_CATEGORIES}"
    )
    op.create_table(
        "half_yearly_kpis",
        sa.Column("id", sa.BigInteger(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("kpi", sa.String(), nullable=False),
        sa.Column("label", sa.String(), nullable=False),
        sa.Column("category", sa.String(), nullable=False),
        sa.Column("unit", sa.String(), nullable=False),
        sa.Column("axis", sa.String(), nullable=False),
        sa.Column("member", sa.String(), nullable=False),
        sa.Column("value", sa.Numeric(), nullable=False),
        sa.Column("period_end", sa.Date(), nullable=True),
        sa.Column("fiscal_year", sa.Integer(), nullable=False),
        sa.Column("fiscal_half", sa.Integer(), nullable=False),
        sa.Column("source_type", sa.String(), nullable=False),
        sa.Column("document_id", sa.Integer(), nullable=True),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("source_quote", sa.String(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_half_yearly_kpis_company_id", "half_yearly_kpis", ["company_id"]
    )


def downgrade() -> None:
    op.drop_table("half_yearly_kpis")
    op.drop_constraint("ck_kpi_definitions_category", "kpi_definitions")
    op.create_check_constraint(
        "ck_kpi_definitions_category",
        "kpi_definitions",
        "category IN ('operating', 'non_gaap', 'anchor')",
    )
    op.drop_column("kpi_extracted_facts", "period_months")
