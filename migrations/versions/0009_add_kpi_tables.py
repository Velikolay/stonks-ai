"""Add the KPI pipeline: source documents, their table cells, KPI overrides and layers.

Raw: ``source_documents`` (earnings exhibits and IR documents, bytes kept in a
blob store outside the database) and ``document_cells`` (every numeric cell
of their tables, rebuilt by ``make documents-extract``).

Overrides, loaded from ``migrations/data`` by ``make overrides-load``:
``kpi_definitions``, ``kpi_mappings`` and ``kpi_manual_facts`` (figures
entered by hand or read by a one-off pattern, which no run regenerates).

Raw, in ``raw`` beside the XBRL facts: ``kpi_prose_facts``, the figures
the model read from prose, never edited once written. Review, in
``review``: ``kpi_fact_decisions``, a reader's or a rule's accept or reject
of one prose fact, keyed by the fact's ``fact_key`` (its KPI, period, source
and amounts), so a fact proposed again at another value is decided again.

Derived, written by the refresh: ``kpi_facts_normalized``, ``quarterly_kpis``,
``half_yearly_kpis``, ``yearly_kpis`` and ``kpi_guidance``.

Columns added after the tables were first created (a definition's
``quote_pattern``, a mapping's ``column_kind``, a guidance issue's
``source``) sit at the end of their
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
    "document_cells": "docs",
    "kpi_definitions": "config",
    "kpi_mappings": "config",
    "kpi_manual_facts": "config",
    "stock_split_overrides": "config",
    "document_split_mentions": "docs",
    "filing_splits": "derived",
    "document_splits": "derived",
    "stock_splits": "derived",
    "kpi_prose_facts": "raw",
    "kpi_fact_decisions": "review",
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
        "document_cells",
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
            name="fk_document_cells_document_id",
            ondelete="CASCADE",
        ),
        schema="docs",
    )
    op.create_index(
        "ix_document_cells_company_id", "document_cells", ["company_id"], schema="docs"
    )
    op.create_index(
        "ix_document_cells_document_id",
        "document_cells",
        ["document_id"],
        schema="docs",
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

    op.create_table(
        "kpi_definitions",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("kpi", sa.String(), nullable=False),
        sa.Column("label", sa.String(), nullable=False),
        sa.Column("category", sa.String(), nullable=False),
        sa.Column("unit", sa.String(), nullable=False),
        sa.Column("aggregation", sa.String(), nullable=False),
        # A document's print of the KPI is checked against its statement
        # line (the anchors: revenue, operating and net income): it reads a
        # table's unstated scale, and 17 and the model's checks use it.
        sa.Column(
            "check_prints",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
        ),
        sa.Column("description", sa.String(), nullable=True),
        *_timestamps(),
        sa.Column("quote_pattern", sa.String(), nullable=True),
        # The fiscal years the KPI's key stands for, inclusive; blank is
        # open. Netflix's subscribers end in 2011, when paid memberships
        # begin: a figure outside them is another key's.
        sa.Column("from_year", sa.Integer(), nullable=True),
        sa.Column("to_year", sa.Integer(), nullable=True),
        # The statement line the KPI's value is read from where the statement
        # tables hold it (Income Statement, Revenue). A percent KPI bound to
        # a line is that line as a share of revenue's line (gross margin).
        sa.Column("statement", sa.String(), nullable=True),
        sa.Column("statement_label", sa.String(), nullable=True),
        # Where the KPI page puts the KPI among the statement-bound results.
        sa.Column("display_order", sa.Integer(), nullable=True),
        sa.PrimaryKeyConstraint("company_id", "kpi"),
        sa.CheckConstraint(
            "(statement IS NULL) = (statement_label IS NULL)",
            name="ck_kpi_definitions_statement",
        ),
        sa.CheckConstraint(
            "NOT check_prints OR statement IS NOT NULL",
            name="ck_kpi_definitions_check_prints",
        ),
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
        sa.Column("column_pattern", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"], ["core.companies.id"], name="fk_kpi_mappings_company_id"
        ),
        sa.CheckConstraint(
            "column_kind IN ('period', 'yoy')", name="ck_kpi_mappings_column_kind"
        ),
        schema="config",
    )

    def fact_columns() -> list[sa.Column]:
        """What a figure read from prose states, and where."""
        return [
            sa.Column("company_id", sa.Integer(), nullable=False),
            sa.Column("kpi", sa.String(), nullable=False),
            sa.Column("axis", sa.String(), nullable=False, server_default=""),
            sa.Column("member", sa.String(), nullable=False, server_default=""),
            sa.Column("kind", sa.String(), nullable=False),
            sa.Column("fiscal_year", sa.Integer(), nullable=False),
            sa.Column("fiscal_quarter", sa.Integer(), nullable=True),
            # The span when it is not the quarter or the year: 6 with
            # fiscal_quarter 2 or 4 is the first or second half.
            sa.Column("period_months", sa.Integer(), nullable=True),
            sa.Column("value", sa.Numeric(), nullable=True),
            sa.Column("low", sa.Numeric(), nullable=True),
            sa.Column("high", sa.Numeric(), nullable=True),
            sa.Column("issued_date", sa.Date(), nullable=False),
            sa.Column("source_url", sa.String(), nullable=False),
        ]

    op.create_table(
        "kpi_prose_facts",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        *fact_columns(),
        sa.Column("quote", sa.String(), nullable=False),
        sa.Column("method", sa.String(), nullable=False),
        # md5 of the columns above (filings/kpis/facts_store.py): what makes
        # a fact the same fact, whatever run proposed it.
        sa.Column("fact_key", sa.String(length=32), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("fact_key", name="uq_kpi_prose_facts_fact_key"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
            name="fk_kpi_prose_facts_company_id",
        ),
        sa.CheckConstraint(
            "kind IN ('actual', 'guidance')", name="ck_kpi_prose_facts_kind"
        ),
        schema="raw",
    )
    op.create_index(
        "ix_kpi_prose_facts_company_id", "kpi_prose_facts", ["company_id"], schema="raw"
    )

    # A decision repeats what it decided, so it can be read, and applied
    # again to a fact proposed anew, without the row it was taken on.
    op.create_table(
        "kpi_fact_decisions",
        sa.Column("fact_key", sa.String(length=32), nullable=False),
        *fact_columns(),
        sa.Column("status", sa.String(), nullable=False),
        # "reader", or the rule that decided: "rule:kpi-accept".
        sa.Column("decided_by", sa.String(), nullable=False),
        # Why a fact was rejected, in the error names kpi-eval prints.
        sa.Column("reason", sa.String(), nullable=False, server_default=""),
        sa.Column(
            "decided_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.PrimaryKeyConstraint("fact_key"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
            name="fk_kpi_fact_decisions_company_id",
        ),
        sa.CheckConstraint(
            "status IN ('accepted', 'rejected')", name="ck_kpi_fact_decisions_status"
        ),
        schema="review",
    )
    op.create_index(
        "ix_kpi_fact_decisions_company_id",
        "kpi_fact_decisions",
        ["company_id"],
        schema="review",
    )

    op.create_table(
        "kpi_manual_facts",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        *fact_columns(),
        sa.Column("quote", sa.String(), nullable=False),
        # "manual" for a figure typed in, "pattern" for one a regular
        # expression read from a sentence the company repeats.
        sa.Column("method", sa.String(), nullable=False),
        *_timestamps(),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
            name="fk_kpi_manual_facts_company_id",
        ),
        sa.CheckConstraint(
            "kind IN ('actual', 'guidance')", name="ck_kpi_manual_facts_kind"
        ),
        schema="config",
    )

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
        sa.Column("document_cell_id", sa.BigInteger(), nullable=True),
        sa.Column("prose_fact_id", sa.Integer(), nullable=True),
        sa.Column("mapping_id", sa.Integer(), nullable=True),
        sa.Column("published_date", sa.Date(), nullable=False),
        # statement (quarterly_financials, yearly_financials), company_facts
        # (a fact a 10-Q or 10-K tagged), table (a document's table cell) or
        # extracted (prose, accepted or entered by hand).
        sa.Column("source", sa.String(), nullable=False),
        # reported as printed, or calculated: a statement quarter the
        # statement tables derive, or a margin of two statement lines.
        sa.Column("source_type", sa.String(), nullable=False),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("source_quote", sa.String(), nullable=False),
        sa.Column("is_duplicate", sa.Boolean(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.CheckConstraint(
            "source IN ('statement', 'company_facts', 'table', 'extracted')",
            name="ck_kpi_facts_normalized_source",
        ),
        sa.CheckConstraint(
            "source_type IN ('reported', 'calculated')",
            name="ck_kpi_facts_normalized_source_type",
        ),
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
            # The source of the figure, or of the larger figure a calculated
            # one starts from, as in kpi_facts_normalized.
            sa.Column("source", sa.String(), nullable=False),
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
    for table in (
        "stock_splits",
        "document_splits",
        "filing_splits",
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
        "stock_split_overrides",
        "kpi_manual_facts",
        "kpi_fact_decisions",
        "kpi_prose_facts",
        "kpi_mappings",
        "kpi_definitions",
        "document_split_mentions",
        "document_cells",
        "source_documents",
    ):
        op.drop_table(table, schema=_SCHEMA[table])
