"""The words a document uses for a KPI.

``kpi_definitions.quote_pattern`` is a regular expression for how prose
names the KPI ("paid subscriptions", "free cash flow|FCF"). The model tier
asks a passage about a KPI only when the passage matches, and keeps a
proposed fact only when its quote does.

Revision ID: 0013
Revises: 0012
Create Date: 2026-11-28 00:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0013"
down_revision = "0012"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "kpi_definitions", sa.Column("quote_pattern", sa.String(), nullable=True)
    )


def downgrade() -> None:
    op.drop_column("kpi_definitions", "quote_pattern")
