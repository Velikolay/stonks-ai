"""Which kind of column a KPI mapping reads.

A KPI that is itself a growth rate (Alphabet's paid clicks change) is
printed in year-over-year change columns ("Change from Q4 2014 to Q4 2015
(YoY)") that every other mapping must skip. ``kpi_mappings.column_kind`` is
``period`` (the default) or ``yoy``.

Revision ID: 0012
Revises: 0011
Create Date: 2026-11-28 00:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0012"
down_revision = "0011"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "kpi_mappings",
        sa.Column("column_kind", sa.String(), nullable=False, server_default="period"),
    )
    op.create_check_constraint(
        "ck_kpi_mappings_column_kind",
        "kpi_mappings",
        "column_kind IN ('period', 'yoy')",
    )


def downgrade() -> None:
    op.drop_constraint("ck_kpi_mappings_column_kind", "kpi_mappings")
    op.drop_column("kpi_mappings", "column_kind")
