"""Where a guidance issue was read.

``kpi_guidance.source`` is ``table`` for a mapped table's forecast column
("Q4'21 Forecast") and ``extracted`` for accepted guidance in
``kpi_extracted_facts``.

Revision ID: 0014
Revises: 0013
Create Date: 2026-12-02 00:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0014"
down_revision = "0013"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column("kpi_guidance", sa.Column("source", sa.String(), nullable=True))


def downgrade() -> None:
    op.drop_column("kpi_guidance", "source")
