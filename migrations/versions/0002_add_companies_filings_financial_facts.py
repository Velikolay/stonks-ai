"""Add companies, filings, and financial_facts tables

Revision ID: 0002
Revises: 0001
Create Date: 2024-12-19 12:00:00.000000

"""

import csv
from pathlib import Path

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


#: Tables live in a schema per layer (filings/pg_schemas.py): core reference
#: data, raw facts, raw docs, config loaded from migrations/data, derived
#: tables the refresh rebuilds, and review: what a person decided or
#: reported, which nothing can rebuild. Later migrations use them too.
SCHEMAS = ("core", "raw", "docs", "config", "derived", "review")

#: What a reported data issue is about, and what is wrong with it.
ISSUE_AREAS = ("statement", "segment", "kpi", "other")
ISSUE_TYPES = ("bad_value", "gap", "missing", "redundant", "other")
ISSUE_STATUSES = ("open", "resolved", "dismissed")
#: Where the value shown came from, which says where to look first.
ISSUE_SOURCE_KINDS = ("xbrl", "table", "prose", "calculated")
#: The layer that was at fault, set when the issue is closed.
ISSUE_CAUSES = (
    "source",
    "parser",
    "mapping",
    "override",
    "model",
    "derivation",
    "display",
    "not_a_defect",
)


def _in(column: str, values: tuple[str, ...]) -> str:
    return f"{column} IN ({', '.join(repr(v) for v in values)})"


def upgrade() -> None:
    for schema in SCHEMAS:
        op.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")

    # Create companies table
    companies_table = op.create_table(
        "companies",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("industry", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        schema="core",
    )
    # Company 0 owns global overrides. The remaining ids are the lock in
    # migrations/data/company-ids.csv, so override rows and ingest agree.
    op.execute(companies_table.insert().values(id=0, name="0", industry=None))
    csv_path = Path(__file__).parent.parent / "data" / "company-ids.csv"
    locked_names: dict[int, str] = {}
    with open(csv_path, encoding="utf-8") as handle:
        for row in csv.DictReader(handle):
            locked_names.setdefault(int(row["company_id"]), row["name"].strip())
    for company_id, name in sorted(locked_names.items()):
        op.execute(
            companies_table.insert().values(id=company_id, name=name, industry=None)
        )
    op.execute(
        sa.text(
            "SELECT setval('core.companies_id_seq', (SELECT MAX(id) FROM core.companies))"
        )
    )
    op.create_index(
        "ix_companies_name_prefix",
        "companies",
        [sa.text("lower(name)")],
        postgresql_ops={"lower": "text_pattern_ops"},
        schema="core",
    )

    # Create tickers table
    op.create_table(
        "tickers",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("ticker", sa.String(), nullable=False),
        sa.Column("exchange", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
        ),
        sa.UniqueConstraint("ticker", "exchange", name="uq_tickers_ticker_exchange"),
        schema="core",
    )
    op.create_index(
        "ix_tickers_ticker_prefix",
        "tickers",
        [sa.text("lower(ticker)")],
        postgresql_ops={"lower": "text_pattern_ops"},
        schema="core",
    )
    op.create_index("ix_tickers_company_id", "tickers", ["company_id"], schema="core")

    # Create filing registry table
    op.create_table(
        "filing_entities",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("registry", sa.String(), nullable=False),
        sa.Column("number", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
        ),
        sa.UniqueConstraint(
            "registry", "number", name="uq_filing_entities_registry_number"
        ),
        schema="core",
    )
    op.create_index(
        "ix_filing_entities_company_id",
        "filing_entities",
        ["company_id"],
        schema="core",
    )

    # Create filings table
    op.create_table(
        "filings",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("filing_entity_id", sa.Integer(), nullable=False),
        sa.Column("registry", sa.String(), nullable=False),
        sa.Column("number", sa.String(), nullable=False),
        sa.Column("form_type", sa.String(), nullable=False),
        sa.Column("filing_date", sa.Date(), nullable=False),
        sa.Column("fiscal_period_end", sa.Date(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=False),
        sa.Column("fiscal_quarter", sa.Integer(), nullable=False),
        sa.Column("public_url", sa.String(), nullable=True),
        # A filing whose cover declares a shell company: a SPAC files as a
        # shell until its merger closes, and the operating company then
        # reports under the SPAC's CIK. The refresh leaves shell filings out.
        sa.Column("is_shell", sa.Boolean(), nullable=False, server_default=sa.false()),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
        ),
        sa.ForeignKeyConstraint(
            ["filing_entity_id"],
            ["core.filing_entities.id"],
        ),
        sa.UniqueConstraint("registry", "number", name="uq_filings_registry_number"),
        schema="core",
    )
    op.create_index("ix_filings_company_id", "filings", ["company_id"], schema="core")

    # Create financial_facts table
    op.create_table(
        "financial_facts",
        sa.Column("id", sa.BigInteger(), autoincrement=True, nullable=False),
        sa.Column("filing_id", sa.Integer(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("form_type", sa.String(), nullable=False),
        sa.Column("concept", sa.String(), nullable=False),
        sa.Column("label", sa.String(), nullable=False),
        sa.Column("is_abstract", sa.Boolean(), nullable=False),
        sa.Column("value", sa.Numeric(), nullable=True),
        sa.Column("comparative_value", sa.Numeric(), nullable=True),
        sa.Column("weight", sa.Numeric(), nullable=True),
        sa.Column("print_sign", sa.Numeric(), nullable=True),
        sa.Column("preferred_label", sa.String(), nullable=True),
        sa.Column("unit", sa.String(), nullable=True),
        sa.Column("axis", sa.String(), nullable=False),
        sa.Column("member", sa.String(), nullable=False),
        sa.Column("member_label", sa.String(), nullable=False),
        sa.Column("statement", sa.String(), nullable=False),
        sa.Column("period_end", sa.Date(), nullable=False),
        sa.Column("comparative_period_end", sa.Date(), nullable=True),
        sa.Column("period", sa.Enum("YTD", "Q", name="period_type"), nullable=True),
        sa.Column("position", sa.Integer(), nullable=True),
        sa.Column("parent_id", sa.BigInteger(), nullable=True),
        sa.Column("abstract_id", sa.BigInteger(), nullable=True),
        sa.ForeignKeyConstraint(
            ["filing_id"],
            ["core.filings.id"],
        ),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["core.companies.id"],
        ),
        sa.ForeignKeyConstraint(
            ["parent_id"],
            ["raw.financial_facts.id"],
        ),
        sa.ForeignKeyConstraint(
            ["abstract_id"],
            ["raw.financial_facts.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
        schema="raw",
    )
    op.create_index(
        "ix_financial_facts_statement_concept",
        "financial_facts",
        ["statement", "concept"],
        schema="raw",
    )
    op.create_index(
        "ix_financial_facts_form_type", "financial_facts", ["form_type"], schema="raw"
    )
    op.create_index(
        "ix_financial_facts_company_id_statement_concept_filing_id",
        "financial_facts",
        ["company_id", "statement", "concept", "filing_id"],
        schema="raw",
    )
    # filing_id, parent_id, and abstract_id are checked once per row when a
    # filing is replaced. The composite index above cannot serve those lookups.
    op.create_index(
        "ix_financial_facts_filing_id", "financial_facts", ["filing_id"], schema="raw"
    )
    op.create_index(
        "ix_financial_facts_parent_id", "financial_facts", ["parent_id"], schema="raw"
    )
    op.create_index(
        "ix_financial_facts_abstract_id",
        "financial_facts",
        ["abstract_id"],
        schema="raw",
    )

    # A data issue, in one format for every area. What it is about (a
    # statement line, a segment member, a KPI) and the period locate the
    # value; the value, its source and its quote are what the reporter saw,
    # kept here because the derived tables are rebuilt; cause and fix_ref
    # record how it was closed.
    op.create_table(
        "data_issues",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("area", sa.String(), nullable=False),
        sa.Column("issue_type", sa.String(), nullable=False),
        # The statement of a line or member; blank for a KPI.
        sa.Column("statement", sa.String(), nullable=False, server_default=""),
        # The normalized label of a line, or the KPI's key; blank for a
        # missing one, which the note names.
        sa.Column("metric", sa.String(), nullable=False, server_default=""),
        sa.Column("axis", sa.String(), nullable=False, server_default=""),
        sa.Column("member", sa.String(), nullable=False, server_default=""),
        # A KPI's result or its guidance; blank for a statement line.
        sa.Column("kind", sa.String(), nullable=True),
        sa.Column("granularity", sa.String(), nullable=True),
        sa.Column("fiscal_year", sa.Integer(), nullable=True),
        sa.Column("fiscal_quarter", sa.Integer(), nullable=True),
        # Statement overrides and rewrites are keyed on the period's end.
        sa.Column("period_end", sa.Date(), nullable=True),
        sa.Column("value", sa.Numeric(), nullable=True),
        sa.Column("expected_value", sa.Numeric(), nullable=True),
        sa.Column("source_kind", sa.String(), nullable=True),
        sa.Column("source_url", sa.String(), nullable=False, server_default=""),
        # The text shown with the value: a table row, a sentence, the
        # arithmetic of a calculated value, an XBRL line as filed.
        sa.Column("source_quote", sa.String(), nullable=False, server_default=""),
        # A locator in the source's own terms: accession, concept and period
        # for XBRL; a prose fact's fact_key; blank where the URL and the
        # quote already pin a table cell.
        sa.Column("source_ref", sa.String(), nullable=False, server_default=""),
        sa.Column("note", sa.String(), nullable=False, server_default=""),
        # A reader, an agent, or the diagnostic that found it.
        sa.Column("detected_by", sa.String(), nullable=False, server_default=""),
        sa.Column("status", sa.String(), nullable=False, server_default="open"),
        sa.Column("cause", sa.String(), nullable=True),
        # What fixed it, or why it is not a defect.
        sa.Column("resolution", sa.String(), nullable=False, server_default=""),
        # The override row or commit that fixed it.
        sa.Column("fix_ref", sa.String(), nullable=False, server_default=""),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
        sa.PrimaryKeyConstraint("id"),
        sa.ForeignKeyConstraint(
            ["company_id"], ["core.companies.id"], name="fk_data_issues_company_id"
        ),
        sa.CheckConstraint(_in("area", ISSUE_AREAS), name="ck_data_issues_area"),
        sa.CheckConstraint(
            _in("issue_type", ISSUE_TYPES), name="ck_data_issues_issue_type"
        ),
        sa.CheckConstraint(_in("status", ISSUE_STATUSES), name="ck_data_issues_status"),
        sa.CheckConstraint(
            "granularity IS NULL OR granularity IN ('quarterly', 'yearly')",
            name="ck_data_issues_granularity",
        ),
        sa.CheckConstraint(
            "kind IS NULL OR kind IN ('actual', 'guidance')",
            name="ck_data_issues_kind",
        ),
        sa.CheckConstraint(
            "source_kind IS NULL OR " + _in("source_kind", ISSUE_SOURCE_KINDS),
            name="ck_data_issues_source_kind",
        ),
        sa.CheckConstraint(
            "cause IS NULL OR " + _in("cause", ISSUE_CAUSES),
            name="ck_data_issues_cause",
        ),
        schema="review",
    )
    op.create_index(
        "ix_data_issues_company_id_status",
        "data_issues",
        ["company_id", "status"],
        schema="review",
    )


def downgrade() -> None:
    op.drop_table("data_issues", schema="review")

    # Drop financial_facts table
    op.drop_index(
        "ix_financial_facts_company_id_statement_concept_filing_id",
        table_name="financial_facts",
        schema="raw",
    )
    op.drop_index(
        "ix_financial_facts_statement_concept",
        table_name="financial_facts",
        schema="raw",
    )
    op.drop_index(
        "ix_financial_facts_form_type", table_name="financial_facts", schema="raw"
    )
    op.drop_index(
        "ix_financial_facts_filing_id", table_name="financial_facts", schema="raw"
    )
    op.drop_index(
        "ix_financial_facts_parent_id", table_name="financial_facts", schema="raw"
    )
    op.drop_index(
        "ix_financial_facts_abstract_id", table_name="financial_facts", schema="raw"
    )
    op.drop_table("financial_facts", schema="raw")

    # Drop the enum type
    op.execute("DROP TYPE IF EXISTS period_type")

    # Drop filings table
    op.drop_index("ix_filings_company_id", table_name="filings", schema="core")
    op.drop_table("filings", schema="core")

    # Drop indexes
    op.drop_index("ix_tickers_company_id", table_name="tickers", schema="core")
    op.drop_index("ix_tickers_ticker_prefix", table_name="tickers", schema="core")
    op.drop_index("ix_companies_name_prefix", table_name="companies", schema="core")
    op.drop_index(
        "ix_filing_entities_company_id", table_name="filing_entities", schema="core"
    )

    # Drop filing_entities and tickers tables
    op.drop_table("filing_entities", schema="core")
    op.drop_table("tickers", schema="core")

    # Drop companies table
    op.drop_table("companies", schema="core")

    for schema in reversed(SCHEMAS):
        op.execute(f"DROP SCHEMA IF EXISTS {schema}")
