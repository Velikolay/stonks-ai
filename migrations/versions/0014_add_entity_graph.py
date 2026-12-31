"""Add the entity graph: registrants, and each company's nodes and edges.

Core, written by ``make entities-ingest`` and by ``make ingest`` for the
companies it loads (filings/entities/): ``registrants``, each registry
number's profile as EDGAR's submissions file gives it (name, kind, SIC
code, fiscal year end), and ``registrant_names``, every name it filed
under, current and former, with the days EDGAR gives them.

Derived, rebuilt by the refresh's ``graph`` group (filings/graph/):
``graph_nodes``, a company and each of its segments, product lines,
regions and KPI series; ``graph_names``, every name a node goes by; and
``graph_edges``, the relations between them (a company's segments, a line
that is part of another, the node a metric measures), each with the fiscal
years it held and what shows it (docs/entity-graph.md).

Revision ID: 0014
Revises: 0013
Create Date: 2026-12-31 00:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0014"
down_revision = "0013"
branch_labels = None
depends_on = None

NODE_KINDS = ("company", "segment", "product", "region", "reconciling", "metric")
PREDICATES = (
    "has_segment",
    "has_product",
    "operates_in",
    "has_reconciling_item",
    "part_of",
    "measures",
)


def _in(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN (" + ", ".join(f"'{v}'" for v in values) + ")"


def upgrade() -> None:
    # A registry number's profile from EDGAR's submissions file. Not only a
    # company's own filers: a counterparty that files with the SEC (a fund,
    # a supplier) gets one too, so there is no key to filing_entities.
    op.create_table(
        "registrants",
        sa.Column("registry", sa.String(), nullable=False),
        sa.Column("number", sa.String(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        # EDGAR's entityType: operating, investment, other.
        sa.Column("entity_type", sa.String(), nullable=True),
        # Standard Industrial Classification code and its title.
        sa.Column("sic", sa.String(), nullable=True),
        sa.Column("sic_description", sa.String(), nullable=True),
        sa.Column("state_of_incorporation", sa.String(), nullable=True),
        # MMDD, as EDGAR gives it: 0928 for Apple.
        sa.Column("fiscal_year_end", sa.String(), nullable=True),
        # The filer category: Large accelerated filer ...
        sa.Column("category", sa.String(), nullable=True),
        sa.Column("fetched_on", sa.Date(), nullable=False),
        sa.PrimaryKeyConstraint("registry", "number"),
        schema="core",
    )
    op.create_table(
        "registrant_names",
        sa.Column("registry", sa.String(), nullable=False),
        sa.Column("number", sa.String(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        # The registrant's name now; a former name carries EDGAR's days.
        sa.Column("is_current", sa.Boolean(), nullable=False),
        sa.Column("from_date", sa.Date(), nullable=True),
        sa.Column("to_date", sa.Date(), nullable=True),
        sa.PrimaryKeyConstraint("registry", "number", "name"),
        sa.ForeignKeyConstraint(
            ["registry", "number"],
            ["core.registrants.registry", "core.registrants.number"],
            name="fk_registrant_names_registrant",
            ondelete="CASCADE",
        ),
        schema="core",
    )

    op.create_table(
        "graph_nodes",
        # Hashed from the node's identity (filings/graph/nodes.py), so a
        # refresh gives every node the same id.
        sa.Column("id", sa.BigInteger(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("kind", sa.String(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("axis", sa.String(), nullable=False, server_default=""),
        sa.Column("member", sa.String(), nullable=False, server_default=""),
        sa.Column("metric", sa.String(), nullable=True),
        sa.Column("unit", sa.String(), nullable=True),
        sa.Column("category", sa.String(), nullable=True),
        sa.Column(
            "is_reporting_segment",
            sa.Boolean(),
            nullable=False,
            server_default="false",
        ),
        sa.Column("sic", sa.String(), nullable=True),
        sa.Column("sic_description", sa.String(), nullable=True),
        sa.Column("first_year", sa.Integer(), nullable=True),
        sa.Column("last_year", sa.Integer(), nullable=True),
        sa.Column("source", sa.String(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.CheckConstraint(_in("kind", NODE_KINDS), name="ck_graph_nodes_kind"),
        schema="derived",
    )
    op.create_index(
        "ix_graph_nodes_company", "graph_nodes", ["company_id"], schema="derived"
    )
    op.create_table(
        "graph_names",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("node_id", sa.BigInteger(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("valid_from", sa.Date(), nullable=True),
        sa.Column("valid_to", sa.Date(), nullable=True),
        sa.PrimaryKeyConstraint("company_id", "node_id", "name", "source"),
        schema="derived",
    )
    op.create_index(
        "ix_graph_names_name",
        "graph_names",
        [sa.text("lower(name)")],
        schema="derived",
    )
    op.create_table(
        "graph_edges",
        sa.Column("id", sa.BigInteger(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("subject_id", sa.BigInteger(), nullable=False),
        sa.Column("predicate", sa.String(), nullable=False),
        sa.Column("object_id", sa.BigInteger(), nullable=False),
        sa.Column("first_year", sa.Integer(), nullable=True),
        sa.Column("last_year", sa.Integer(), nullable=True),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("basis", sa.String(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.CheckConstraint(
            _in("predicate", PREDICATES), name="ck_graph_edges_predicate"
        ),
        schema="derived",
    )
    op.create_index(
        "ix_graph_edges_company", "graph_edges", ["company_id"], schema="derived"
    )
    op.create_index(
        "ix_graph_edges_object", "graph_edges", ["object_id"], schema="derived"
    )


def downgrade() -> None:
    op.drop_index("ix_graph_edges_object", table_name="graph_edges", schema="derived")
    op.drop_index("ix_graph_edges_company", table_name="graph_edges", schema="derived")
    op.drop_table("graph_edges", schema="derived")
    op.drop_index("ix_graph_names_name", table_name="graph_names", schema="derived")
    op.drop_table("graph_names", schema="derived")
    op.drop_index("ix_graph_nodes_company", table_name="graph_nodes", schema="derived")
    op.drop_table("graph_nodes", schema="derived")
    op.drop_table("registrant_names", schema="core")
    op.drop_table("registrants", schema="core")
