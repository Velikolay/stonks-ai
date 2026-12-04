"""Add the KPI pipeline: source documents, their table cells, KPI overrides and layers.

Raw: ``source_documents`` (earnings exhibits and IR documents, bytes kept in a
blob store outside the database) and ``document_facts`` (every numeric cell
of their tables, rebuilt by ``make documents-extract``).

Overrides, loaded from ``migrations/data`` by ``make overrides-load``:
``kpi_definitions``, ``kpi_mappings`` and ``kpi_extracted_facts``.

Derived, written by the refresh: ``kpi_facts_normalized``, ``quarterly_kpis``,
``half_yearly_kpis``, ``yearly_kpis`` and ``kpi_guidance``.

Columns added after the tables were first created (a definition's
``quote_pattern``, a mapping's ``column_kind``, an extracted fact's
``period_months``, a guidance issue's ``source``) sit at the end of their
tables, where the migrations that once added them put them.

Revision ID: 0009
Revises: 0008
Create Date: 2026-11-28 00:00:00.000000
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "0009"
down_revision = "0008"
branch_labels = None
depends_on = None

_AGGREGATIONS = ("flow", "stock", "rate", "average")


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


#: The schema of each table here (see filings/pg_schemas.py).
_SCHEMA = {
    "source_documents": "docs",
    "document_facts": "docs",
    "kpi_definitions": "config",
    "kpi_mappings": "config",
    "kpi_extracted_facts": "config",
    "kpi_facts_normalized": "derived",
    "quarterly_kpis": "derived",
    "yearly_kpis": "derived",
    "half_yearly_kpis": "derived",
    "kpi_guidance": "derived",
}


def upgrade() -> None:
    op.create_table(
        "source_documents",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("accession", sa.String(), nullable=True),
        sa.Column("url", sa.String(), nullable=False),
        sa.Column("form_type", sa.String(), nullable=True),
        sa.Column("items", sa.String(), nullable=True),
        sa.Column("exhibit_type", sa.String(), nullable=True),
        sa.Column("document_type", sa.String(), nullable=False),
        sa.Column("title", sa.String(), nullable=True),
        sa.Column("published_date", sa.Date(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=True),
        sa.Column("fiscal_quarter", sa.Integer(), nullable=True),
        sa.Column("content_type", sa.String(), nullable=False),
        sa.Column("sha256", sa.String(), nullable=False),
        sa.Column("size", sa.Integer(), nullable=False),
        sa.Column(
            "is_image_only", sa.Boolean(), nullable=False, server_default=sa.false()
        ),
        sa.Column("extracted_version", sa.Integer(), nullable=True),
        *_timestamps(),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"], ["core.companies.id"], name="fk_source_documents_company_id"
        ),
        sa.UniqueConstraint("company_id", "url", name="uq_source_documents_url"),
        sa.CheckConstraint(
            "source IN ('edgar', 'ir')", name="ck_source_documents_source"
        ),
        schema="docs",
    )
    op.create_index(
        "ix_source_documents_company_id",
        "source_documents",
        ["company_id"],
        schema="docs",
    )

    op.create_table(
        "document_facts",
        sa.Column("id", sa.BigInteger(), nullable=False),
        sa.Column("document_id", sa.Integer(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("table_index", sa.Integer(), nullable=False),
        sa.Column("table_title", sa.String(), nullable=False),
        sa.Column("row_index", sa.Integer(), nullable=False),
        sa.Column("row_label", sa.String(), nullable=False),
        sa.Column("row_path", sa.String(), nullable=False),
        sa.Column("column_index", sa.Integer(), nullable=False),
        sa.Column("column_header", sa.String(), nullable=False),
        sa.Column("column_kind", sa.String(), nullable=False),
        sa.Column("period_end", sa.Date(), nullable=True),
        sa.Column("period_months", sa.Integer(), nullable=True),
        sa.Column("fiscal_label", sa.String(), nullable=True),
        sa.Column("raw_text", sa.String(), nullable=False),
        sa.Column("value", sa.Numeric(), nullable=True),
        sa.Column("unit", sa.String(), nullable=False),
        sa.Column("currency", sa.String(), nullable=True),
        sa.Column("scale", sa.Numeric(), nullable=False),
        sa.Column("footnote", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["document_id"],
            ["docs.source_documents.id"],
            name="fk_document_facts_document_id",
            ondelete="CASCADE",
        ),
        schema="docs",
    )
    op.create_index(
        "ix_document_facts_company_id", "document_facts", ["company_id"], schema="docs"
    )
    op.create_index(
        "ix_document_facts_document_id",
        "document_facts",
        ["document_id"],
        schema="docs",
    )

    op.create_table(
        "kpi_definitions",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("kpi", sa.String(), nullable=False),
        sa.Column("label", sa.String(), nullable=False),
        sa.Column("category", sa.String(), nullable=False),
        sa.Column("unit", sa.String(), nullable=False),
        sa.Column("aggregation", sa.String(), nullable=False),
        sa.Column("anchor_label", sa.String(), nullable=True),
        sa.Column("description", sa.String(), nullable=True),
        *_timestamps(),
        sa.Column("quote_pattern", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("company_id", "kpi"),
        sa.ForeignKeyConstraint(
            ["company_id"], ["core.companies.id"], name="fk_kpi_definitions_company_id"
        ),
        sa.CheckConstraint(
            "aggregation IN ('flow', 'stock', 'rate', 'average')",
            name="ck_kpi_definitions_aggregation",
        ),
        sa.CheckConstraint(
            "category IN ('operating', 'engagement', 'retention', 'non_gaap', "
            "'anchor')",
            name="ck_kpi_definitions_category",
        ),
        schema="config",
    )

    op.create_table(
        "kpi_mappings",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("kpi", sa.String(), nullable=False),
        sa.Column("row_pattern", sa.String(), nullable=False),
        sa.Column("path_pattern", sa.String(), nullable=True),
        sa.Column("document_type", sa.String(), nullable=True),
        sa.Column("axis", sa.String(), nullable=False, server_default=""),
        sa.Column("member", sa.String(), nullable=False, server_default=""),
        sa.Column("scale", sa.Numeric(), nullable=True),
        sa.Column("weight", sa.Numeric(), nullable=False, server_default="1"),
        sa.Column("from_period", sa.Date(), nullable=True),
        sa.Column("to_period", sa.Date(), nullable=True),
        sa.Column("description", sa.String(), nullable=True),
        *_timestamps(),
        sa.Column("column_kind", sa.String(), nullable=False, server_default="period"),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"], ["core.companies.id"], name="fk_kpi_mappings_company_id"
        ),
        sa.CheckConstraint(
            "column_kind IN ('period', 'yoy')", name="ck_kpi_mappings_column_kind"
        ),
        schema="config",
    )

    op.create_table(
        "kpi_extracted_facts",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("kpi", sa.String(), nullable=False),
        sa.Column("axis", sa.String(), nullable=False, server_default=""),
        sa.Column("member", sa.String(), nullable=False, server_default=""),
        sa.Column("kind", sa.String(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=False),
        sa.Column("fiscal_quarter", sa.Integer(), nullable=True),
        sa.Column("value", sa.Numeric(), nullable=True),
        sa.Column("low", sa.Numeric(), nullable=True),
        sa.Column("high", sa.Numeric(), nullable=True),
        sa.Column("issued_date", sa.Date(), nullable=False),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("quote", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("method", sa.String(), nullable=False),
        *_timestamps(),
        sa.Column("period_months", sa.Integer(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
            name="fk_kpi_extracted_facts_company_id",
        ),
        sa.CheckConstraint(
            "kind IN ('actual', 'guidance')", name="ck_kpi_extracted_facts_kind"
        ),
        sa.CheckConstraint(
            "status IN ('accepted', 'proposed', 'rejected')",
            name="ck_kpi_extracted_facts_status",
        ),
        schema="config",
    )

    for table in ("source_documents", "kpi_definitions", "kpi_mappings"):
        op.execute(
            f"""
            CREATE TRIGGER update_{table}_updated_at
            BEFORE UPDATE ON {_SCHEMA[table]}.{table}
            FOR EACH ROW
            EXECUTE FUNCTION update_updated_at_column();
            """
        )

    op.create_table(
        "kpi_facts_normalized",
        sa.Column("id", sa.BigInteger(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("kpi", sa.String(), nullable=False),
        sa.Column("label", sa.String(), nullable=False),
        sa.Column("category", sa.String(), nullable=False),
        sa.Column("aggregation", sa.String(), nullable=False),
        sa.Column("unit", sa.String(), nullable=False),
        sa.Column("axis", sa.String(), nullable=False),
        sa.Column("member", sa.String(), nullable=False),
        sa.Column("value", sa.Numeric(), nullable=False),
        sa.Column("period_end", sa.Date(), nullable=True),
        sa.Column("period_months", sa.Integer(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=False),
        sa.Column("fiscal_quarter", sa.Integer(), nullable=False),
        sa.Column("document_id", sa.Integer(), nullable=True),
        sa.Column("document_fact_id", sa.BigInteger(), nullable=True),
        sa.Column("extracted_fact_id", sa.Integer(), nullable=True),
        sa.Column("mapping_id", sa.Integer(), nullable=True),
        sa.Column("published_date", sa.Date(), nullable=False),
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("source_quote", sa.String(), nullable=False),
        sa.Column("is_duplicate", sa.Boolean(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        schema="derived",
    )
    op.create_index(
        "ix_kpi_facts_normalized_company_id",
        "kpi_facts_normalized",
        ["company_id"],
        schema="derived",
    )

    for name, period in (
        ("quarterly_kpis", "fiscal_quarter"),
        ("yearly_kpis", None),
        ("half_yearly_kpis", "fiscal_half"),
    ):
        columns = [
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
        ]
        if period:
            columns.append(sa.Column(period, sa.Integer(), nullable=False))
        columns += [
            sa.Column("source_type", sa.String(), nullable=False),
            sa.Column("document_id", sa.Integer(), nullable=True),
            sa.Column("source_url", sa.String(), nullable=False),
            sa.Column("source_quote", sa.String(), nullable=False),
            sa.PrimaryKeyConstraint("id"),
        ]
        op.create_table(name, *columns, schema=_SCHEMA[name])
        op.create_index(
            f"ix_{name}_company_id", name, ["company_id"], schema=_SCHEMA[name]
        )

    op.create_table(
        "kpi_guidance",
        sa.Column("id", sa.BigInteger(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("kpi", sa.String(), nullable=False),
        sa.Column("label", sa.String(), nullable=False),
        sa.Column("unit", sa.String(), nullable=False),
        sa.Column("axis", sa.String(), nullable=False),
        sa.Column("member", sa.String(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=False),
        sa.Column("fiscal_quarter", sa.Integer(), nullable=True),
        sa.Column("issued_date", sa.Date(), nullable=False),
        sa.Column("low", sa.Numeric(), nullable=True),
        sa.Column("high", sa.Numeric(), nullable=True),
        sa.Column("point", sa.Numeric(), nullable=True),
        sa.Column("actual", sa.Numeric(), nullable=True),
        sa.Column("is_latest", sa.Boolean(), nullable=False),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("source_quote", sa.String(), nullable=False),
        sa.Column("source", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        schema="derived",
    )
    op.create_index(
        "ix_kpi_guidance_company_id", "kpi_guidance", ["company_id"], schema="derived"
    )


def downgrade() -> None:
    for table in (
        "kpi_guidance",
        "half_yearly_kpis",
        "yearly_kpis",
        "quarterly_kpis",
        "kpi_facts_normalized",
    ):
        op.drop_table(table, schema=_SCHEMA[table])
    for table in ("source_documents", "kpi_definitions", "kpi_mappings"):
        op.execute(
            f"DROP TRIGGER IF EXISTS update_{table}_updated_at "
            f"ON {_SCHEMA[table]}.{table}"
        )
    for table in (
        "kpi_extracted_facts",
        "kpi_mappings",
        "kpi_definitions",
        "document_facts",
        "source_documents",
    ):
        op.drop_table(table, schema=_SCHEMA[table])
