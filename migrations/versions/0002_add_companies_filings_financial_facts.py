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


def upgrade() -> None:
    # Create companies table
    companies_table = op.create_table(
        "companies",
        sa.Column("id", sa.Integer(), autoincrement=True, nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("industry", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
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
        sa.text("SELECT setval('companies_id_seq', (SELECT MAX(id) FROM companies))")
    )
    op.create_index(
        "ix_companies_name_prefix",
        "companies",
        [sa.text("lower(name)")],
        postgresql_ops={"lower": "text_pattern_ops"},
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
            ["companies.id"],
        ),
        sa.UniqueConstraint("ticker", "exchange", name="uq_tickers_ticker_exchange"),
    )
    op.create_index(
        "ix_tickers_ticker_prefix",
        "tickers",
        [sa.text("lower(ticker)")],
        postgresql_ops={"lower": "text_pattern_ops"},
    )
    op.create_index(
        "ix_tickers_company_id",
        "tickers",
        ["company_id"],
    )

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
            ["companies.id"],
        ),
        sa.UniqueConstraint(
            "registry", "number", name="uq_filing_entities_registry_number"
        ),
    )
    op.create_index(
        "ix_filing_entities_company_id",
        "filing_entities",
        ["company_id"],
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
            ["companies.id"],
        ),
        sa.ForeignKeyConstraint(
            ["filing_entity_id"],
            ["filing_entities.id"],
        ),
        sa.UniqueConstraint("registry", "number", name="uq_filings_registry_number"),
    )
    op.create_index(
        "ix_filings_company_id",
        "filings",
        ["company_id"],
    )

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
            ["filings.id"],
        ),
        sa.ForeignKeyConstraint(
            ["company_id"],
            ["companies.id"],
        ),
        sa.ForeignKeyConstraint(
            ["parent_id"],
            ["financial_facts.id"],
        ),
        sa.ForeignKeyConstraint(
            ["abstract_id"],
            ["financial_facts.id"],
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_financial_facts_statement_concept",
        "financial_facts",
        ["statement", "concept"],
    )
    op.create_index(
        "ix_financial_facts_form_type",
        "financial_facts",
        ["form_type"],
    )
    op.create_index(
        "ix_financial_facts_company_id_statement_concept_filing_id",
        "financial_facts",
        ["company_id", "statement", "concept", "filing_id"],
    )
    # filing_id, parent_id, and abstract_id are checked once per row when a
    # filing is replaced. The composite index above cannot serve those lookups.
    op.create_index(
        "ix_financial_facts_filing_id",
        "financial_facts",
        ["filing_id"],
    )
    op.create_index(
        "ix_financial_facts_parent_id",
        "financial_facts",
        ["parent_id"],
    )
    op.create_index(
        "ix_financial_facts_abstract_id",
        "financial_facts",
        ["abstract_id"],
    )


def downgrade() -> None:
    # Drop financial_facts table
    op.drop_index(
        "ix_financial_facts_company_id_statement_concept_filing_id",
        table_name="financial_facts",
    )
    op.drop_index("ix_financial_facts_statement_concept", table_name="financial_facts")
    op.drop_index("ix_financial_facts_form_type", table_name="financial_facts")
    op.drop_index("ix_financial_facts_filing_id", table_name="financial_facts")
    op.drop_index("ix_financial_facts_parent_id", table_name="financial_facts")
    op.drop_index("ix_financial_facts_abstract_id", table_name="financial_facts")
    op.drop_table("financial_facts")

    # Drop the enum type
    op.execute("DROP TYPE IF EXISTS period_type")

    # Drop filings table
    op.drop_index("ix_filings_company_id", table_name="filings")
    op.drop_table("filings")

    # Drop indexes
    op.drop_index("ix_tickers_company_id", table_name="tickers")
    op.drop_index("ix_tickers_ticker_prefix", table_name="tickers")
    op.drop_index("ix_companies_name_prefix", table_name="companies")
    op.drop_index("ix_filing_entities_company_id", table_name="filing_entities")

    # Drop filing_entities and tickers tables
    op.drop_table("filing_entities")
    op.drop_table("tickers")

    # Drop companies table
    op.drop_table("companies")
