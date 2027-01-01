"""Add the entity graph: registrants, entities, mentions, nodes and edges.

Core, written by ``make entities-ingest`` and by ``make ingest`` for the
companies it loads (filings/entities/): ``registrants``, each registry
number's profile as EDGAR's submissions file gives it (name, kind, SIC
code, fiscal year end), and ``registrant_names``, every name it filed
under, current and former, with the days EDGAR gives them;
``entity_identifiers``, every name, ticker and number an entity goes by
(the SEC's list of listed issuers, the registrants' names, EINs and
tickers, GLEIF's names for a pinned LEI), which a name printed in a
document is matched against.

Raw, written once by ``make graph-propose`` and never edited:
``relationship_mentions``, a relation a document states (a competitor it
names, a company of its peer group, an activity of a segment), with its
quote; and, written once by ``make graph-link``, ``entity_link_proposals``,
the entity the model chose for a name no rule resolves, among the
candidates it was shown. Review: ``relationship_decisions`` and
``entity_link_decisions``, the accept or reject of each, by a reader or a
rule. Config, from the CSVs: ``entities`` (counterparties no SEC filing
number names), ``entity_aliases`` (a name as printed and its entity, or
the line of an onboarded company it is) and ``activities`` (the taxonomy
a segment's business is tagged with).

Derived, rebuilt by the refresh's ``graph`` group (filings/graph/):
``graph_mentions``, each accepted mention with the entity its name
resolves to; ``graph_nodes``, a company and each of its segments, product
lines, regions and KPI series, and the entities and activities its
mentions name; ``graph_names``, every name a node goes by; ``graph_edges``,
the relations between them (a company's segments, a line that is part of
another, the node a metric measures, a competitor, a peer, an activity),
each with the fiscal years it held and what shows it; and
``graph_edge_evidence``, the mentions behind each relation
(docs/entity-graph.md).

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

NODE_KINDS = (
    "company",
    "segment",
    "product",
    "region",
    "reconciling",
    "metric",
    "entity",
    "activity",
)
PREDICATES = (
    "has_segment",
    "has_product",
    "operates_in",
    "has_reconciling_item",
    "part_of",
    "measures",
    "competes_with",
    "benchmarks_against",
    "engaged_in",
)
#: What a mention states; ``graph_edges`` holds the same predicates.
MENTION_PREDICATES = ("competes_with", "benchmarks_against", "engaged_in")
#: The schemes of an entity's identifiers.
SCHEMES = ("name", "ticker", "cik", "ein", "lei")
#: What an entity of ``entities.csv`` is.
ENTITY_KINDS = ("company", "fund", "person", "government", "organization")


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
    # Every name, ticker and number an entity goes by. An entity is an SEC
    # registrant (``cik:320193``) or a key of ``entities.csv`` (``huawei``);
    # ``company_id`` is set where the entity is an onboarded company.
    op.create_table(
        "entity_identifiers",
        sa.Column("entity", sa.String(), nullable=False),
        sa.Column("scheme", sa.String(), nullable=False),
        sa.Column("value", sa.String(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=True),
        # sec_tickers, registrant or gleif: where it was read.
        sa.Column("source", sa.String(), nullable=False),
        sa.Column("valid_from", sa.Date(), nullable=True),
        sa.Column("valid_to", sa.Date(), nullable=True),
        sa.Column("read_on", sa.Date(), nullable=False),
        sa.PrimaryKeyConstraint("entity", "scheme", "value", "source"),
        sa.CheckConstraint(_in("scheme", SCHEMES), name="ck_entity_identifiers_scheme"),
        schema="core",
    )
    op.create_index(
        "ix_entity_identifiers_value",
        "entity_identifiers",
        ["scheme", sa.text("lower(value)")],
        schema="core",
    )

    # A relation one document states, as the model or a rule read it:
    # written once by ``make graph-propose``, never edited. ``subject`` is
    # '' for the company or the name of one of its lines; ``object`` the
    # name as printed (a competitor, a peer) or an activity's key.
    op.create_table(
        "relationship_mentions",
        sa.Column("id", sa.Integer(), sa.Identity(), nullable=False),
        sa.Column("mention_key", sa.String(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("predicate", sa.String(), nullable=False),
        sa.Column("subject", sa.String(), nullable=False, server_default=""),
        sa.Column("object", sa.String(), nullable=False),
        # A ticker printed beside the name: "Cisco Systems, Inc. (CSCO)".
        sa.Column("ticker", sa.String(), nullable=False, server_default=""),
        # What the document says of it: the market two compete in, the
        # name of the peer group.
        sa.Column("detail", sa.String(), nullable=False, server_default=""),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("document_type", sa.String(), nullable=False),
        sa.Column("published_date", sa.Date(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=True),
        sa.Column("quote", sa.Text(), nullable=False),
        # rule:peer-group, or llm:<model>:<prompt version>.
        sa.Column("method", sa.String(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("mention_key", name="uq_relationship_mentions_key"),
        sa.CheckConstraint(
            _in("predicate", MENTION_PREDICATES),
            name="ck_relationship_mentions_predicate",
        ),
        schema="raw",
    )
    op.create_index(
        "ix_relationship_mentions_company",
        "relationship_mentions",
        ["company_id"],
        schema="raw",
    )
    op.create_table(
        "relationship_decisions",
        sa.Column("mention_key", sa.String(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("predicate", sa.String(), nullable=False),
        sa.Column("subject", sa.String(), nullable=False),
        sa.Column("object", sa.String(), nullable=False),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("decided_by", sa.String(), nullable=False),
        sa.Column("reason", sa.String(), nullable=False, server_default=""),
        sa.Column(
            "decided_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.PrimaryKeyConstraint("mention_key"),
        sa.CheckConstraint(
            "status IN ('accepted', 'rejected')",
            name="ck_relationship_decisions_status",
        ),
        schema="review",
    )

    # The entity linker's proposals (phase 3): for a name no rule resolves,
    # the entity the model chose among the candidates shown, or none.
    # Written once by ``make graph-link``, never edited; keyed by the
    # mentioning company, the name and the entity chosen with its line.
    op.create_table(
        "entity_link_proposals",
        sa.Column("id", sa.Integer(), sa.Identity(), nullable=False),
        sa.Column("proposal_key", sa.String(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        # The name as printed, and the mention it was asked of.
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("predicate", sa.String(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=True),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("quote", sa.Text(), nullable=False),
        # cik:<number>, lei:<LEI>, an entities.csv key, or none; the line of
        # an onboarded company it is, if one.
        sa.Column("entity", sa.String(), nullable=False),
        sa.Column("entity_name", sa.String(), nullable=False, server_default=""),
        sa.Column("member", sa.String(), nullable=False, server_default=""),
        # False where the model read the name as no company at all.
        sa.Column("is_company", sa.Boolean(), nullable=False),
        # The candidates shown, in order, as a JSON list: entity, member,
        # name, source, detail and how each was found.
        sa.Column("candidates", sa.Text(), nullable=False),
        # llm:<model>:<prompt version>.
        sa.Column("method", sa.String(), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint("proposal_key", name="uq_entity_link_proposals_key"),
        schema="raw",
    )
    op.create_index(
        "ix_entity_link_proposals_company",
        "entity_link_proposals",
        ["company_id"],
        schema="raw",
    )
    op.create_table(
        "entity_link_decisions",
        sa.Column("proposal_key", sa.String(), nullable=False),
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("entity", sa.String(), nullable=False),
        sa.Column("member", sa.String(), nullable=False, server_default=""),
        sa.Column("status", sa.String(), nullable=False),
        sa.Column("decided_by", sa.String(), nullable=False),
        sa.Column("reason", sa.String(), nullable=False, server_default=""),
        sa.Column(
            "decided_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.PrimaryKeyConstraint("proposal_key"),
        sa.CheckConstraint(
            "status IN ('accepted', 'rejected')",
            name="ck_entity_link_decisions_status",
        ),
        schema="review",
    )

    # Counterparties no SEC filing number names (``entities.csv``, global).
    op.create_table(
        "entities",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("key", sa.String(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("kind", sa.String(), nullable=False),
        sa.Column("country", sa.String(), nullable=True),
        sa.Column("lei", sa.String(), nullable=True),
        sa.Column("note", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("company_id", "key"),
        sa.CheckConstraint(_in("kind", ENTITY_KINDS), name="ck_entities_kind"),
        schema="config",
    )
    # A name as printed and its entity (``entity-aliases.csv``): a key of
    # ``entities.csv``, ``cik:<number>``, or ``none`` for a name that is no
    # entity, and the line of an onboarded company it is, if one ("Sam's
    # Club"). Company 0's rows hold for every document; a company's for its
    # own, optionally for some fiscal years.
    op.create_table(
        "entity_aliases",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("entity", sa.String(), nullable=False),
        sa.Column("member", sa.String(), nullable=False, server_default=""),
        sa.Column("from_year", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("to_year", sa.Integer(), nullable=True),
        sa.Column("note", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("company_id", "name", "from_year"),
        schema="config",
    )
    # The activities a segment's business is tagged with (``activities.csv``).
    op.create_table(
        "activities",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("key", sa.String(), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("parent", sa.String(), nullable=True),
        sa.Column("description", sa.String(), nullable=False),
        # The words a document describes it with, a regular expression.
        sa.Column("pattern", sa.String(), nullable=False),
        # The closest NAIC System 2022 code, for a standard label.
        sa.Column("naics", sa.String(), nullable=True),
        sa.PrimaryKeyConstraint("company_id", "key"),
        schema="config",
    )

    # Each accepted mention with the entity its name resolves to.
    op.create_table(
        "graph_mentions",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("mention_key", sa.String(), nullable=False),
        sa.Column("predicate", sa.String(), nullable=False),
        sa.Column("subject", sa.String(), nullable=False),
        sa.Column("object", sa.String(), nullable=False),
        sa.Column("ticker", sa.String(), nullable=False),
        sa.Column("detail", sa.String(), nullable=False),
        # The entity or activity it names; '' where the name resolves to
        # none, which the diagnostic lists.
        sa.Column("entity", sa.String(), nullable=False),
        # alias, ticker, name, activity, or '' for none.
        sa.Column("resolved_by", sa.String(), nullable=False),
        # The name its node shows, and the onboarded company it is, if any.
        sa.Column("entity_name", sa.String(), nullable=False),
        sa.Column("entity_company_id", sa.Integer(), nullable=True),
        # The line of that company it names ("Sam's Club"), or ''.
        sa.Column("entity_member", sa.String(), nullable=False, server_default=""),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("document_type", sa.String(), nullable=False),
        sa.Column("published_date", sa.Date(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=True),
        sa.Column("quote", sa.Text(), nullable=False),
        sa.Column("method", sa.String(), nullable=False),
        sa.PrimaryKeyConstraint("company_id", "mention_key"),
        schema="derived",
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
        # An entity node's entity (``cik:50863``, ``huawei``), an activity
        # node's key; '' for the others.
        sa.Column("ref", sa.String(), nullable=False, server_default=""),
        # An entity or activity is a node of every company that names it.
        sa.PrimaryKeyConstraint("company_id", "id"),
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
    # The mentions behind each relation an accepted mention shows.
    op.create_table(
        "graph_edge_evidence",
        sa.Column("company_id", sa.Integer(), nullable=False),
        sa.Column("edge_id", sa.BigInteger(), nullable=False),
        sa.Column("mention_key", sa.String(), nullable=False),
        sa.Column("source_url", sa.String(), nullable=False),
        sa.Column("document_type", sa.String(), nullable=False),
        sa.Column("published_date", sa.Date(), nullable=False),
        sa.Column("fiscal_year", sa.Integer(), nullable=True),
        sa.Column("quote", sa.Text(), nullable=False),
        sa.Column("method", sa.String(), nullable=False),
        sa.PrimaryKeyConstraint("company_id", "edge_id", "mention_key"),
        schema="derived",
    )


def downgrade() -> None:
    op.drop_table("graph_edge_evidence", schema="derived")
    op.drop_index("ix_graph_edges_object", table_name="graph_edges", schema="derived")
    op.drop_index("ix_graph_edges_company", table_name="graph_edges", schema="derived")
    op.drop_table("graph_edges", schema="derived")
    op.drop_index("ix_graph_names_name", table_name="graph_names", schema="derived")
    op.drop_table("graph_names", schema="derived")
    op.drop_index("ix_graph_nodes_company", table_name="graph_nodes", schema="derived")
    op.drop_table("graph_nodes", schema="derived")
    op.drop_table("graph_mentions", schema="derived")
    op.drop_table("activities", schema="config")
    op.drop_table("entity_aliases", schema="config")
    op.drop_table("entities", schema="config")
    op.drop_table("entity_link_decisions", schema="review")
    op.drop_index(
        "ix_entity_link_proposals_company",
        table_name="entity_link_proposals",
        schema="raw",
    )
    op.drop_table("entity_link_proposals", schema="raw")
    op.drop_table("relationship_decisions", schema="review")
    op.drop_index(
        "ix_relationship_mentions_company",
        table_name="relationship_mentions",
        schema="raw",
    )
    op.drop_table("relationship_mentions", schema="raw")
    op.drop_index(
        "ix_entity_identifiers_value", table_name="entity_identifiers", schema="core"
    )
    op.drop_table("entity_identifiers", schema="core")
    op.drop_table("registrant_names", schema="core")
    op.drop_table("registrants", schema="core")
