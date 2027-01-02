"""Polars schemas for every table the refresh reads or writes.

Column order matches the database, so a frame can be copied into its table
as is. ``numeric`` columns are ``Decimal(38, 10)``: the stored values have at
most five decimals and stay below 10^13, and the arithmetic must be exact.
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Mapping, Optional

import polars as pl

from filings.pg_schemas import qualified, schema_of

DECIMAL = pl.Decimal(38, 10)
STR = pl.String()
INT = pl.Int32()
BIGINT = pl.Int64()
BOOL = pl.Boolean()
DATE = pl.Date()
TIMESTAMP = pl.Datetime("us")
FLOAT = pl.Float64()


@dataclass(frozen=True)
class Table:
    """A table's schema and how to scope it to one company.

    ``company_column`` filters directly; ``company_filter`` is a SQL
    condition on ``$1`` for a table without one. ``scope`` is a condition
    every load applies, with or without a company.
    """

    name: str
    schema: pl.Schema
    company_column: Optional[str] = "company_id"
    company_filter: Optional[str] = None
    scope: Optional[str] = None

    @property
    def schema_name(self) -> str:
        """The Postgres schema the table lives in."""
        return schema_of(self.name)

    @property
    def qualified(self) -> str:
        """``schema.table``, for SQL."""
        return qualified(self.name)

    @property
    def columns(self) -> list[str]:
        return list(self.schema.names())

    @property
    def order_by(self) -> str:
        """SQL that orders the rows the same way on every load.

        By ``id`` where the table has one, else by every column, so no stage
        sees the rows in the order Postgres happened to return them.
        """
        if "id" in self.columns:
            return '"id"'
        return ", ".join(str(i) for i in range(1, len(self.columns) + 1))

    @property
    def dtypes(self) -> Mapping[Any, pl.DataType]:
        return dtypes_of(self.schema)

    def empty(self) -> pl.DataFrame:
        return pl.DataFrame(schema=self.schema)

    def conform(self, frame: pl.DataFrame) -> pl.DataFrame:
        """``frame`` with exactly this table's columns, in order, and types."""
        return frame.select(self.columns).cast(self.dtypes)


def dtypes_of(schema: pl.Schema) -> Mapping[Any, pl.DataType]:
    """A schema as the column-to-type mapping ``DataFrame.cast`` accepts."""
    return dict(schema)


def _table(
    table_name: str,
    /,
    company_column: Optional[str] = "company_id",
    scope: Optional[str] = None,
    **cols: pl.DataType,
) -> Table:
    return Table(table_name, pl.Schema(cols), company_column, scope=scope)


#: Shell-company filings (a SPAC before its merger) are stored but never
#: read: they describe the trust, not the business that later files under
#: the same CIK. Every raw table keyed by filing drops them on load.
NOT_SHELL = "NOT is_shell"
NOT_SHELL_FACT = "filing_id NOT IN (SELECT id FROM core.filings WHERE is_shell)"


# --- Raw inputs -------------------------------------------------------------

COMPANIES = _table("companies", company_column="id", id=INT, name=STR, industry=STR)

FILINGS = _table(
    "filings",
    scope=NOT_SHELL,
    id=INT,
    company_id=INT,
    filing_entity_id=INT,
    registry=STR,
    number=STR,
    form_type=STR,
    filing_date=DATE,
    fiscal_period_end=DATE,
    fiscal_year=INT,
    fiscal_quarter=INT,
    public_url=STR,
    is_shell=BOOL,
)

FINANCIAL_FACTS = _table(
    "financial_facts",
    scope=NOT_SHELL_FACT,
    id=BIGINT,
    filing_id=INT,
    company_id=INT,
    form_type=STR,
    concept=STR,
    label=STR,
    is_abstract=BOOL,
    value=DECIMAL,
    comparative_value=DECIMAL,
    weight=DECIMAL,
    print_sign=DECIMAL,
    preferred_label=STR,
    unit=STR,
    axis=STR,
    member=STR,
    member_label=STR,
    statement=STR,
    period_end=DATE,
    comparative_period_end=DATE,
    period=STR,
    position=INT,
    parent_id=BIGINT,
    abstract_id=BIGINT,
)

FINANCIAL_FACT_DIMENSIONS = Table(
    "financial_fact_dimensions",
    pl.Schema(
        {
            "fact_id": BIGINT,
            "ordinal": INT,
            "axis": STR,
            "member": STR,
            "member_label": STR,
            "is_default": BOOL,
        }
    ),
    company_column=None,
    company_filter="fact_id IN (SELECT id FROM raw.financial_facts WHERE company_id = $1)",
    scope=(
        "fact_id IN (SELECT id FROM raw.financial_facts WHERE " + NOT_SHELL_FACT + ")"
    ),
)

#: A listing's daily bars and actions, as traded (``make prices-ingest``),
#: keyed by ticker: a company's rows are its tickers'.
_OWN_TICKERS = "ticker_id IN (SELECT id FROM core.tickers WHERE company_id = $1)"

#: A company's tickers, and each priced one's series: its currency and the
#: days its bars cover (``make prices-ingest``).
TICKERS = _table("tickers", id=INT, company_id=INT, ticker=STR, exchange=STR)

#: Each registry number (an SEC CIK) a company files under: Alphabet's two,
#: Google Inc.'s and its own.
FILING_ENTITIES = _table(
    "filing_entities", id=INT, registry=STR, number=STR, status=STR, company_id=INT
)
#: A registry number's own filings: its ``filing_entities`` rows.
_OWN_REGISTRANTS = (
    "(registry, number) IN "
    "(SELECT registry, number FROM core.filing_entities WHERE company_id = $1)"
)
#: Each registrant's profile as EDGAR's submissions file gives it
#: (``make entities-ingest``): its name, kind, SIC code and fiscal year end.
REGISTRANTS = Table(
    "registrants",
    pl.Schema(
        {
            "registry": STR,
            "number": STR,
            "name": STR,
            "entity_type": STR,
            "sic": STR,
            "sic_description": STR,
            "state_of_incorporation": STR,
            "fiscal_year_end": STR,
            "category": STR,
            "fetched_on": DATE,
        }
    ),
    company_column=None,
    company_filter=_OWN_REGISTRANTS,
)
#: Every name a registrant filed under: its current one and its former
#: ones, with the days EDGAR gives them (Meta's "Facebook Inc" to
#: 2021-10-27).
REGISTRANT_NAMES = Table(
    "registrant_names",
    pl.Schema(
        {
            "registry": STR,
            "number": STR,
            "name": STR,
            "is_current": BOOL,
            "from_date": DATE,
            "to_date": DATE,
        }
    ),
    company_column=None,
    company_filter=_OWN_REGISTRANTS,
)

#: Every name, ticker and number an entity goes by, which a name printed in
#: a document is matched against (:mod:`filings.graph.resolve`). Loaded
#: whole: it names every listed issuer, not one company's filers.
ENTITY_IDENTIFIERS = _table(
    "entity_identifiers",
    company_column=None,
    entity=STR,
    scheme=STR,
    value=STR,
    company_id=INT,
    source=STR,
    valid_from=DATE,
    valid_to=DATE,
    read_on=DATE,
)

PRICE_SERIES = Table(
    "price_series",
    pl.Schema(
        {
            "ticker_id": INT,
            "currency": STR,
            "ordinary_per_unit": DECIMAL,
            "first_bar_date": DATE,
            "last_bar_date": DATE,
            "final_through": DATE,
        }
    ),
    company_column=None,
    company_filter=_OWN_TICKERS,
)

#: The daily USD rates (``core.usd_exchange_rates``): those of the
#: currencies the company's listings trade in or its facts are tagged in,
#: by which the ratios put a close in the reporting currency. A fact's
#: currency is the three letters that end its unit ref, before any
#: ``PerShare`` (``eur``, ``twdPerShare``, ``iso4217_JPY``, ``U_EUR``), as
#: ``canonical_unit`` and ``currency_code`` read it: the raw facts keep
#: the ref as filed.
USD_EXCHANGE_RATES = Table(
    "usd_exchange_rates",
    pl.Schema({"currency": STR, "rate_date": DATE, "units_per_usd": DECIMAL}),
    company_column=None,
    company_filter=(
        "(currency IN (SELECT upper(s.currency) FROM raw.price_series s "
        "JOIN core.tickers t ON t.id = s.ticker_id WHERE t.company_id = $1 "
        "AND s.currency IS NOT NULL) "
        "OR currency IN (SELECT DISTINCT upper(substring(lower(btrim(unit)) "
        "FROM '([a-z]{3})(?:pershare)?$')) "
        "FROM raw.financial_facts WHERE company_id = $1 AND unit IS NOT NULL))"
    ),
)

PRICE_BARS = Table(
    "price_bars",
    pl.Schema(
        {
            "ticker_id": INT,
            "trade_date": DATE,
            "open": DECIMAL,
            "high": DECIMAL,
            "low": DECIMAL,
            "close": DECIMAL,
            "volume": BIGINT,
        }
    ),
    company_column=None,
    company_filter=_OWN_TICKERS,
)

PRICE_ACTIONS = Table(
    "price_actions",
    pl.Schema(
        {
            "ticker_id": INT,
            "ex_date": DATE,
            "kind": STR,
            "new_shares": DECIMAL,
            "old_shares": DECIMAL,
            "amount": DECIMAL,
            "origin": STR,
        }
    ),
    company_column=None,
    company_filter=_OWN_TICKERS,
)

#: A listing's analyst consensus as it stood each day, and the provider's
#: actuals (``make estimates-ingest``, docs/estimates.md), keyed by ticker.
ESTIMATE_SNAPSHOTS = Table(
    "estimate_snapshots",
    pl.Schema(
        {
            "id": BIGINT,
            "ticker_id": INT,
            "source": STR,
            "origin": STR,
            "metric": STR,
            "period": STR,
            "period_end": DATE,
            "as_of": DATE,
            "seen_through": DATE,
            "mean": DECIMAL,
            "low": DECIMAL,
            "high": DECIMAL,
            "analysts": INT,
            "year_ago": DECIMAL,
            "currency": STR,
            "source_url": STR,
            "quote": STR,
        }
    ),
    company_column=None,
    company_filter=_OWN_TICKERS,
)

ESTIMATE_ACTUALS = Table(
    "estimate_actuals",
    pl.Schema(
        {
            "id": BIGINT,
            "ticker_id": INT,
            "source": STR,
            "origin": STR,
            "metric": STR,
            "period_end": DATE,
            "as_of": DATE,
            "reported_on": DATE,
            "actual": DECIMAL,
            "estimate": DECIMAL,
            "currency": STR,
        }
    ),
    company_column=None,
    company_filter=_OWN_TICKERS,
)

#: The provider's record of each quarter it reported, dated by the day it
#: was reported alone (Yahoo's quarterly record, docs/estimates.md
#: section 10); its figures stand on the share count of ``as_of``.
ESTIMATE_REPORTS = Table(
    "estimate_reports",
    pl.Schema(
        {
            "id": BIGINT,
            "ticker_id": INT,
            "source": STR,
            "origin": STR,
            "metric": STR,
            "reported_on": DATE,
            "as_of": DATE,
            "actual": DECIMAL,
            "estimate": DECIMAL,
            "currency": STR,
        }
    ),
    company_column=None,
    company_filter=_OWN_TICKERS,
)

SOURCE_DOCUMENTS = _table(
    "source_documents",
    id=INT,
    company_id=INT,
    source=STR,
    accession=STR,
    url=STR,
    form_type=STR,
    items=STR,
    exhibit_type=STR,
    document_type=STR,
    title=STR,
    published_date=DATE,
    fiscal_year=INT,
    fiscal_quarter=INT,
    content_type=STR,
    sha256=STR,
    size=INT,
    is_image_only=BOOL,
    extracted_version=INT,
)

#: Each sentence of a company's prose documents that states a split, as
#: ``make documents-extract`` read it (:mod:`filings.documents.split_mentions`).
DOCUMENT_SPLIT_MENTIONS = _table(
    "document_split_mentions",
    id=BIGINT,
    document_id=INT,
    company_id=INT,
    new_shares=INT,
    old_shares=INT,
    effective_date=DATE,
    month_start=DATE,
    month_end=DATE,
    quote=STR,
)

DOCUMENT_CELLS = _table(
    "document_cells",
    id=BIGINT,
    document_id=INT,
    company_id=INT,
    table_index=INT,
    table_title=STR,
    row_index=INT,
    row_label=STR,
    row_path=STR,
    column_index=INT,
    column_header=STR,
    column_kind=STR,
    period_end=DATE,
    period_months=INT,
    fiscal_label=STR,
    raw_text=STR,
    value=DECIMAL,
    unit=STR,
    currency=STR,
    scale=DECIMAL,
    footnote=STR,
)

# --- Overrides (global and company rows; loaded once per run) ---------------

FINANCIAL_FACTS_OVERRIDES = _table(
    "financial_facts_overrides",
    company_column=None,
    id=INT,
    company_id=INT,
    concept=STR,
    statement=STR,
    axis=STR,
    member=STR,
    label=STR,
    form_type=STR,
    from_period=DATE,
    to_period=DATE,
    is_global=BOOL,
    to_concept=STR,
    to_axis=STR,
    to_member=STR,
    to_member_label=STR,
    to_weight=DECIMAL,
    created_at=TIMESTAMP,
    updated_at=TIMESTAMP,
    action=STR,
    from_filing_period=DATE,
    to_filing_period=DATE,
)

CONCEPT_NORMALIZATION_OVERRIDES = _table(
    "concept_normalization_overrides",
    company_column=None,
    company_id=INT,
    concept=STR,
    statement=STR,
    normalized_label=STR,
    is_abstract=BOOL,
    is_global=BOOL,
    description=STR,
    unit=STR,
    weight=DECIMAL,
    parent_concept=STR,
    abstract_concept=STR,
    created_at=TIMESTAMP,
    updated_at=TIMESTAMP,
)

DIMENSION_NORMALIZATION_OVERRIDES = _table(
    "dimension_normalization_overrides",
    company_column=None,
    id=INT,
    company_id=INT,
    axis=STR,
    member=STR,
    member_label=STR,
    is_global=BOOL,
    normalized_axis_label=STR,
    normalized_member_label=STR,
    tags=pl.List(STR),
    created_at=TIMESTAMP,
    updated_at=TIMESTAMP,
)

DIMENSION_BREAKDOWN_OVERRIDES = _table(
    "dimension_breakdown_overrides",
    company_column=None,
    id=INT,
    company_id=INT,
    normalized_label=STR,
    axis=STR,
    parent_member=STR,
    members=pl.List(STR),
)

FINANCIAL_REWRITES = _table(
    "financial_rewrites",
    company_column=None,
    id=INT,
    company_id=INT,
    statement=STR,
    normalized_label=STR,
    axis=STR,
    member=STR,
    period_end=DATE,
    granularity=STR,
    action=STR,
    value=DECIMAL,
    created_at=TIMESTAMP,
    updated_at=TIMESTAMP,
)

KPI_DEFINITIONS = _table(
    "kpi_definitions",
    company_column=None,
    company_id=INT,
    kpi=STR,
    label=STR,
    category=STR,
    unit=STR,
    aggregation=STR,
    check_prints=BOOL,
    description=STR,
    statement=STR,
    statement_label=STR,
    display_order=INT,
)

KPI_MAPPINGS = _table(
    "kpi_mappings",
    company_column=None,
    id=INT,
    company_id=INT,
    kpi=STR,
    row_pattern=STR,
    path_pattern=STR,
    document_type=STR,
    axis=STR,
    member=STR,
    scale=DECIMAL,
    weight=DECIMAL,
    from_period=DATE,
    to_period=DATE,
    column_kind=STR,
    column_pattern=STR,
    description=STR,
)

#: Typed loosely: ``_table`` takes them as keyword arguments.
_FACT_COLUMNS: dict[str, Any] = dict(
    id=INT,
    company_id=INT,
    kpi=STR,
    axis=STR,
    member=STR,
    kind=STR,
    fiscal_year=INT,
    fiscal_quarter=INT,
    period_months=INT,
    value=DECIMAL,
    low=DECIMAL,
    high=DECIMAL,
    issued_date=DATE,
    source_url=STR,
    quote=STR,
    method=STR,
)

#: The refresh reads the prose facts a reader or a rule accepted, never a
#: proposal: the decision lives in ``review.kpi_fact_decisions``.
ACCEPTED = (
    "fact_key IN (SELECT fact_key FROM review.kpi_fact_decisions "
    "WHERE status = 'accepted')"
)

KPI_PROSE_FACTS = _table(
    "kpi_prose_facts", company_column=None, scope=ACCEPTED, **_FACT_COLUMNS
)

KPI_MANUAL_FACTS = _table("kpi_manual_facts", company_column=None, **_FACT_COLUMNS)

#: Each stock split: per-share amounts filed before it are on the old count.
#: ``stock-split-overrides.csv``: a pin adds a split or fixes its date, a
#: delete vetoes one (:mod:`filings.splits.resolve`).
STOCK_SPLIT_OVERRIDES = _table(
    "stock_split_overrides",
    company_column=None,
    id=INT,
    company_id=INT,
    effective_date=DATE,
    new_shares=INT,
    old_shares=INT,
    action=STR,
    source_url=STR,
    quote=STR,
)

#: Where each ratio input is read from (``ratio-input-sources.csv``,
#: :mod:`filings.ratios.inputs`): an input is its first ``alternative`` with
#: a value in the period, the sum of its rows times ``weight``. A company's
#: rows for an input replace the global ones.
RATIO_INPUT_SOURCES = _table(
    "ratio_input_sources",
    company_column=None,
    id=INT,
    company_id=INT,
    input=STR,
    alternative=INT,
    source=STR,
    statement=STR,
    concept=STR,
    weight=DECIMAL,
    required=BOOL,
    from_year=INT,
    to_year=INT,
    agrees_with=STR,
    approximate=BOOL,
    note=STR,
)

#: The consensus an agent read from a public page where the provider serves
#: none (``manual-estimates.csv``, docs/estimates.md section 11): one figure
#: of one fiscal period, or a long-term growth rate, as printed on ``as_of``.
MANUAL_ESTIMATES = _table(
    "manual_estimates",
    company_column=None,
    id=INT,
    company_id=INT,
    ticker=STR,
    as_of=DATE,
    metric=STR,
    fiscal_year=INT,
    fiscal_quarter=INT,
    mean=DECIMAL,
    low=DECIMAL,
    high=DECIMAL,
    analysts=INT,
    currency=STR,
    source=STR,
    source_url=STR,
    quote=STR,
    note=STR,
)

# --- Derived tables, in pipeline order --------------------------------------

FINANCIAL_FACTS_OVERRIDDEN = _table(
    "financial_facts_overridden",
    id=BIGINT,
    company_id=INT,
    statement=STR,
    concept=STR,
    axis=STR,
    member=STR,
    member_label=STR,
    weight=DECIMAL,
    fact_override_id=INT,
    source_fact_id=BIGINT,
)

CONCEPT_NORMALIZATION = _table(
    "concept_normalization",
    company_id=INT,
    statement=STR,
    concept=STR,
    normalized_label=STR,
    weight=DECIMAL,
    unit=STR,
    group_id=STR,
    source=STR,
    overridden=BOOL,
)

HIERARCHY_NORMALIZATION = _table(
    "hierarchy_normalization",
    company_id=INT,
    statement=STR,
    concept=STR,
    parent_concept=STR,
    concept_source=STR,
    parent_concept_source=STR,
)

DIMENSION_NORMALIZATION = _table(
    "dimension_normalization",
    company_id=INT,
    statement=STR,
    normalized_label=STR,
    axis=STR,
    member=STR,
    member_label=STR,
    normalized_axis_label=STR,
    normalized_member_label=STR,
    group_id=STR,
    source=STR,
    overridden=BOOL,
    override_priority=STR,
    override_level=STR,
)

FINANCIAL_FACTS_NORMALIZED = _table(
    "financial_facts_normalized",
    id=BIGINT,
    company_id=INT,
    filing_id=INT,
    form_type=STR,
    concept=STR,
    label=STR,
    normalized_label=STR,
    is_abstract=BOOL,
    value=DECIMAL,
    comparative_value=DECIMAL,
    weight=DECIMAL,
    print_sign=DECIMAL,
    preferred_label=STR,
    unit=STR,
    axis=STR,
    member=STR,
    statement=STR,
    period_end=DATE,
    comparative_period_end=DATE,
    period=STR,
    position=INT,
    parent_id=BIGINT,
    abstract_id=BIGINT,
    is_synthetic=BOOL,
    is_duplicate=BOOL,
    fiscal_filing_id=INT,
)

DIMENSION_BREAKDOWNS = _table(
    "dimension_breakdowns",
    company_id=INT,
    statement=STR,
    normalized_label=STR,
    axis=STR,
    parent_member=STR,
    members=pl.List(STR),
    fiscal_years=pl.List(INT),
    source=STR,
)

QUARTERLY_FINANCIALS = _table(
    "quarterly_financials",
    id=BIGINT,
    parent_id=BIGINT,
    company_id=INT,
    filing_id=INT,
    concept=STR,
    label=STR,
    normalized_label=STR,
    value=DECIMAL,
    original_value=DECIMAL,
    restated_value=DECIMAL,
    original_filing_id=INT,
    restated_filing_id=INT,
    weight=DECIMAL,
    print_sign=DECIMAL,
    unit=STR,
    axis=STR,
    member=STR,
    statement=STR,
    abstract_id=BIGINT,
    period_end=DATE,
    fiscal_year=INT,
    fiscal_quarter=INT,
    position=INT,
    is_abstract=BOOL,
    is_synthetic=BOOL,
    source_type=STR,
)

YEARLY_FINANCIALS = _table(
    "yearly_financials",
    id=BIGINT,
    parent_id=BIGINT,
    company_id=INT,
    filing_id=INT,
    concept=STR,
    label=STR,
    normalized_label=STR,
    value=DECIMAL,
    original_value=DECIMAL,
    restated_value=DECIMAL,
    original_filing_id=INT,
    restated_filing_id=INT,
    unit=STR,
    weight=DECIMAL,
    print_sign=DECIMAL,
    axis=STR,
    member=STR,
    statement=STR,
    abstract_id=BIGINT,
    period_end=DATE,
    fiscal_year=INT,
    position=INT,
    is_abstract=BOOL,
    is_synthetic=BOOL,
    source_type=STR,
)

KPI_FACTS_NORMALIZED = _table(
    "kpi_facts_normalized",
    id=BIGINT,
    company_id=INT,
    kpi=STR,
    label=STR,
    category=STR,
    aggregation=STR,
    unit=STR,
    axis=STR,
    member=STR,
    value=DECIMAL,
    period_end=DATE,
    period_months=INT,
    fiscal_year=INT,
    fiscal_quarter=INT,
    document_id=INT,
    document_cell_id=BIGINT,
    prose_fact_id=INT,
    mapping_id=INT,
    published_date=DATE,
    source=STR,
    source_type=STR,
    source_url=STR,
    source_quote=STR,
    is_duplicate=BOOL,
)

QUARTERLY_KPIS = _table(
    "quarterly_kpis",
    id=BIGINT,
    company_id=INT,
    kpi=STR,
    label=STR,
    category=STR,
    unit=STR,
    axis=STR,
    member=STR,
    value=DECIMAL,
    period_end=DATE,
    fiscal_year=INT,
    fiscal_quarter=INT,
    source=STR,
    source_type=STR,
    document_id=INT,
    source_url=STR,
    source_quote=STR,
)

YEARLY_KPIS = _table(
    "yearly_kpis",
    id=BIGINT,
    company_id=INT,
    kpi=STR,
    label=STR,
    category=STR,
    unit=STR,
    axis=STR,
    member=STR,
    value=DECIMAL,
    period_end=DATE,
    fiscal_year=INT,
    source=STR,
    source_type=STR,
    document_id=INT,
    source_url=STR,
    source_quote=STR,
)

HALF_YEARLY_KPIS = _table(
    "half_yearly_kpis",
    id=BIGINT,
    company_id=INT,
    kpi=STR,
    label=STR,
    category=STR,
    unit=STR,
    axis=STR,
    member=STR,
    value=DECIMAL,
    period_end=DATE,
    fiscal_year=INT,
    fiscal_half=INT,
    source=STR,
    source_type=STR,
    document_id=INT,
    source_url=STR,
    source_quote=STR,
)

KPI_GUIDANCE = _table(
    "kpi_guidance",
    id=BIGINT,
    company_id=INT,
    kpi=STR,
    label=STR,
    unit=STR,
    axis=STR,
    member=STR,
    fiscal_year=INT,
    fiscal_quarter=INT,
    issued_date=DATE,
    low=DECIMAL,
    high=DECIMAL,
    point=DECIMAL,
    actual=DECIMAL,
    is_latest=BOOL,
    source_url=STR,
    source_quote=STR,
    source=STR,
)

#: A stock split as one source shows it, judged with the overrides
#: (:mod:`filings.splits.resolve`): ``filing_splits`` from the filings
#: alone, which the statements read; ``stock_splits`` from every source,
#: which the KPI charts read. ``after_date`` and ``by_date`` are the last
#: print on the old count and the first on the new; ``evidence_url`` and
#: ``evidence_quote`` the sources' own, beside the quote shown.
_SPLIT_COLUMNS: dict[str, pl.DataType] = dict(
    company_id=INT,
    effective_date=DATE,
    new_shares=INT,
    old_shares=INT,
    after_date=DATE,
    by_date=DATE,
    sources=STR,
    reprints=INT,
    periods=INT,
    is_confirmed=BOOL,
    is_applied=BOOL,
    override_id=INT,
    conflict=STR,
    source_url=STR,
    quote=STR,
    evidence_url=STR,
    evidence_quote=STR,
)
FILING_SPLITS = Table("filing_splits", pl.Schema(_SPLIT_COLUMNS))
STOCK_SPLITS = Table("stock_splits", pl.Schema(_SPLIT_COLUMNS))

#: The documents' evidence alone: the releases' reprints and the sentences.
DOCUMENT_SPLITS = _table(
    "document_splits",
    company_id=INT,
    source=STR,
    new_shares=INT,
    old_shares=INT,
    after_date=DATE,
    by_date=DATE,
    stated_date=DATE,
    month_start=DATE,
    month_end=DATE,
    first_published=DATE,
    last_published=DATE,
    is_confirmed=BOOL,
    reprints=INT,
    periods=INT,
    source_url=STR,
    quote=STR,
)

#: A listing's price factors per ex-date (:mod:`filings.market.prices.stages`):
#: a bar before ``ex_date``, and on or after the ex-date before it, times
#: ``split_factor`` is on today's share count, times ``total_factor`` also
#: has every dividend since reinvested.
PRICE_ADJUSTMENTS = _table(
    "price_adjustments",
    company_id=INT,
    ticker_id=INT,
    ex_date=DATE,
    split_factor=FLOAT,
    total_factor=FLOAT,
)

#: A listing's prices per closed fiscal quarter (1-4) and year (0): the
#: close as traded on the period's last trading day, and the average close,
#: high, low and volume on that day's share count; the factors put them on
#: today's.
PERIOD_PRICES = _table(
    "period_prices",
    company_id=INT,
    ticker_id=INT,
    fiscal_year=INT,
    fiscal_quarter=INT,
    period_start=DATE,
    period_end=DATE,
    close_date=DATE,
    close=DECIMAL,
    average_close=FLOAT,
    high=FLOAT,
    low=FLOAT,
    volume=BIGINT,
    trading_days=INT,
    split_factor=FLOAT,
    total_factor=FLOAT,
)

#: Each consensus snapshot placed on the company's fiscal calendar
#: (:mod:`filings.market.estimates.stages`): a quarter (1-4) or year (0)
#: from ``as_of`` through ``seen_through``, or a long-term growth rate
#: (no period). A per-share figure is on today's share count: the provider's
#: times ``split_factor``. ``reported_on`` is the day the period's results
#: came out, where they have; a row from that day on is its final
#: consensus. One row per snapshot, its id ``snapshot_id``.
CONSENSUS_ESTIMATES = _table(
    "consensus_estimates",
    company_id=INT,
    ticker_id=INT,
    snapshot_id=BIGINT,
    source=STR,
    origin=STR,
    metric=STR,
    period=STR,
    fiscal_year=INT,
    fiscal_quarter=INT,
    period_end=DATE,
    provider_period_end=DATE,
    as_of=DATE,
    seen_through=DATE,
    mean=DECIMAL,
    low=DECIMAL,
    high=DECIMAL,
    analysts=INT,
    year_ago=DECIMAL,
    currency=STR,
    split_factor=FLOAT,
    reported_on=DATE,
    source_url=STR,
    quote=STR,
)

#: Each fiscal quarter's final consensus against the provider's actual
#: (:mod:`filings.market.estimates.surprises`), both on today's share count,
#: beside the company's own diluted EPS as first printed, GAAP and
#: non-GAAP, and ``basis``: which of the two the actual follows
#: (``gaap``, ``adjusted``, ``unknown``; none where neither is printed).
ESTIMATE_SURPRISES = _table(
    "estimate_surprises",
    company_id=INT,
    ticker_id=INT,
    source=STR,
    origin=STR,
    metric=STR,
    fiscal_year=INT,
    fiscal_quarter=INT,
    period_end=DATE,
    reported_on=DATE,
    estimate=DECIMAL,
    actual=DECIMAL,
    surprise=DECIMAL,
    surprise_pct=FLOAT,
    currency=STR,
    split_factor=FLOAT,
    eps_diluted=DECIMAL,
    non_gaap_eps_diluted=DECIMAL,
    basis=STR,
    as_of=DATE,
)

#: What a listing's forward ratios divide by, from each day it changes
#: (:mod:`filings.market.estimates.forward`): the consensus of ``fy1``, the
#: first fiscal year not yet reported, of the year after it and of the
#: furthest year held up to ``fy5``, with the long-term rate, as known the
#: day before ``effective_date``. Per-share figures are on today's share
#: count by the price provider's splits, and ``split_factor`` puts a close
#: of the row's days on it. Each metric is in its own currency, the
#: listing's where it is none. The twelve months ahead are blended from
#: ``fy1`` and ``fy2`` by the share of ``fy1`` still ahead on each day,
#: from ``fy1_start`` to ``fy1_end``, where they are read.
FORWARD_BASES = _table(
    "forward_bases",
    company_id=INT,
    ticker_id=INT,
    effective_date=DATE,
    fiscal_year=INT,
    fy1_start=DATE,
    fy1_end=DATE,
    split_factor=DECIMAL,
    eps_currency=STR,
    eps_fy1=DECIMAL,
    eps_fy2=DECIMAL,
    eps_year_ago=DECIMAL,
    far_year=INT,
    eps_far=DECIMAL,
    eps_growth_far=DECIMAL,
    eps_growth_long_term=DECIMAL,
    revenue_currency=STR,
    revenue_fy1=DECIMAL,
    revenue_fy2=DECIMAL,
    revenue_year_ago=DECIMAL,
    as_of=DATE,
    origin=STR,
    approximate=BOOL,
)

#: Each ratio input of a company per fiscal quarter (1-4), trailing twelve
#: months to a quarter (``ttm``) and year (0), on both bases: ``value`` as
#: the statement tables show it, ``original_value`` as first printed
#: (:mod:`filings.ratios.inputs`). ``printed_on`` is the date of the
#: document that printed the first print, ``published_on`` the day the
#: period's results came out: its earnings release, else its filing.
#: Per-share figures and share counts are on today's share count.
#: ``approximate`` marks a figure that stands in for one the company does
#: not print: shares outstanding read from the weighted average count.
RATIO_INPUTS = _table(
    "ratio_inputs",
    company_id=INT,
    input=STR,
    granularity=STR,
    fiscal_year=INT,
    fiscal_quarter=INT,
    period_end=DATE,
    value=DECIMAL,
    original_value=DECIMAL,
    currency=STR,
    source=STR,
    alternative=INT,
    original_source=STR,
    original_alternative=INT,
    concept=STR,
    filing_id=INT,
    original_filing_id=INT,
    source_url=STR,
    source_quote=STR,
    printed_on=DATE,
    published_on=DATE,
    approximate=BOOL,
)

#: Each ratio of a company per fiscal quarter, trailing twelve months and
#: year, on both bases (:mod:`filings.ratios.period_ratios`): ``value`` from
#: the inputs as the statement tables show them, ``original_value`` from the
#: inputs as first printed, each with the two figures it divides.
#: ``currency`` is the amounts' (null where no input is an amount), and
#: ``approximate`` marks a ratio an approximate input enters.
PERIOD_RATIOS = _table(
    "period_ratios",
    company_id=INT,
    ratio=STR,
    granularity=STR,
    fiscal_year=INT,
    fiscal_quarter=INT,
    period_end=DATE,
    value=FLOAT,
    original_value=FLOAT,
    numerator=DECIMAL,
    denominator=DECIMAL,
    original_numerator=DECIMAL,
    original_denominator=DECIMAL,
    currency=STR,
    approximate=BOOL,
)

#: What a priced listing's bars on or after ``effective_date`` are divided by,
#: on each basis (:mod:`filings.ratios.valuation`): ``as_known`` the bases
#: known that day, ``restated`` every period as the statement tables show
#: it. Amounts are in ``currency``; ``shares``, ``eps_ttm`` and
#: ``dividends_ttm`` are on today's share count.
VALUATION_BASES = _table(
    "valuation_bases",
    company_id=INT,
    ticker_id=INT,
    basis=STR,
    effective_date=DATE,
    fiscal_year=INT,
    fiscal_quarter=INT,
    currency=STR,
    split_factor=DECIMAL,
    shares=DECIMAL,
    eps_ttm=DECIMAL,
    dividends_ttm=DECIMAL,
    revenue_ttm=DECIMAL,
    net_income_ttm=DECIMAL,
    ebit_ttm=DECIMAL,
    ebitda_ttm=DECIMAL,
    fcf_ttm=DECIMAL,
    ocf_ttm=DECIMAL,
    repurchases_ttm=DECIMAL,
    equity=DECIMAL,
    tangible_equity=DECIMAL,
    total_debt=DECIMAL,
    cash_and_investments=DECIMAL,
    noncontrolling_interest=DECIMAL,
    approximate_fields=pl.List(STR),
)

# --- The entity graph (filings/graph/) ----------------------------------------

#: The refresh reads the mentions a reader or a rule accepted, never a
#: proposal: the decision lives in ``review.relationship_decisions``.
ACCEPTED_MENTIONS = (
    "mention_key IN (SELECT mention_key FROM review.relationship_decisions "
    "WHERE status = 'accepted')"
)
_MENTION_COLUMNS: dict[str, pl.DataType] = dict(
    mention_key=STR,
    company_id=INT,
    # competes_with, benchmarks_against or engaged_in.
    predicate=STR,
    # '' for the company, else the name of one of its lines.
    subject=STR,
    # The name as printed, or an activity's key.
    object=STR,
    ticker=STR,
    detail=STR,
    source_url=STR,
    document_type=STR,
    published_date=DATE,
    fiscal_year=INT,
    quote=STR,
    method=STR,
)
#: A relation a document states, as ``make graph-propose`` read it.
RELATIONSHIP_MENTIONS = _table(
    "relationship_mentions",
    company_column=None,
    scope=ACCEPTED_MENTIONS,
    id=INT,
    **_MENTION_COLUMNS,
)
#: Counterparties no SEC filing number names (``entities.csv``, global).
ENTITIES = _table(
    "entities",
    company_column=None,
    company_id=INT,
    key=STR,
    name=STR,
    kind=STR,
    country=STR,
    lei=STR,
    note=STR,
)
#: A name as printed and the entity it is (``entity-aliases.csv``).
ENTITY_ALIASES = _table(
    "entity_aliases",
    company_column=None,
    company_id=INT,
    name=STR,
    entity=STR,
    # The onboarded company's line the name is ("Sam's Club"), or ''.
    member=STR,
    from_year=INT,
    to_year=INT,
    note=STR,
)
#: The activities a company's or a line's business is tagged with
#: (``activities.csv``, global).
ACTIVITIES = _table(
    "activities",
    company_column=None,
    company_id=INT,
    key=STR,
    name=STR,
    parent=STR,
    description=STR,
    pattern=STR,
    naics=STR,
)

#: Each accepted mention of the company, with the entity or activity its
#: name resolves to ('' for none).
GRAPH_MENTIONS = _table(
    "graph_mentions",
    company_id=INT,
    mention_key=STR,
    predicate=STR,
    subject=STR,
    object=STR,
    ticker=STR,
    detail=STR,
    entity=STR,
    # alias, ticker, name, activity, or '' where it resolves to none.
    resolved_by=STR,
    # The name its node shows, and the onboarded company it is, if any.
    entity_name=STR,
    entity_company_id=INT,
    # The line of that company it names, as its graph's node does, or ''.
    entity_member=STR,
    source_url=STR,
    document_type=STR,
    published_date=DATE,
    fiscal_year=INT,
    quote=STR,
    method=STR,
)

#: A company, and each of its segments, product lines, regions and metrics.
GRAPH_NODES = _table(
    "graph_nodes",
    id=BIGINT,
    company_id=INT,
    # company, segment, product, region, reconciling, metric, entity or
    # activity.
    kind=STR,
    name=STR,
    # A member's axis and name, a metric's cut; '' for none.
    axis=STR,
    member=STR,
    # A metric's KPI key, unit and category; null for the others.
    metric=STR,
    unit=STR,
    category=STR,
    # Operating income or a segment note's measure is reported on it.
    is_reporting_segment=BOOL,
    # A company's SIC code, of the registry number of its latest filing.
    sic=STR,
    sic_description=STR,
    first_year=INT,
    last_year=INT,
    # What the node is read from: filings, statements, kpis or mentions.
    source=STR,
    # An entity node's entity (cik:50863, huawei), an activity's key; ''.
    ref=STR,
)
#: Every name a node goes by: a company's registrants' names, current and
#: former, and a member's labels as filed.
GRAPH_NAMES = _table(
    "graph_names",
    company_id=INT,
    node_id=BIGINT,
    name=STR,
    # company, registrant, former_name, statements, kpis or filed_label.
    source=STR,
    valid_from=DATE,
    valid_to=DATE,
)
#: A relation of two nodes, in the fiscal years it held, and what shows it.
GRAPH_EDGES = _table(
    "graph_edges",
    id=BIGINT,
    company_id=INT,
    subject_id=BIGINT,
    # has_segment, has_product, operates_in, has_reconciling_item, part_of,
    # measures, competes_with, benchmarks_against or engaged_in.
    predicate=STR,
    object_id=BIGINT,
    first_year=INT,
    last_year=INT,
    source=STR,
    # What shows it, in words: the breakdown or series it is read from.
    basis=STR,
)
#: The accepted mentions behind each relation a document states.
GRAPH_EDGE_EVIDENCE = _table(
    "graph_edge_evidence",
    company_id=INT,
    edge_id=BIGINT,
    mention_key=STR,
    source_url=STR,
    document_type=STR,
    published_date=DATE,
    fiscal_year=INT,
    quote=STR,
    method=STR,
)

#: Override tables, loaded once per run and shared by every company.
OVERRIDE_TABLES: tuple[Table, ...] = (
    FINANCIAL_FACTS_OVERRIDES,
    CONCEPT_NORMALIZATION_OVERRIDES,
    DIMENSION_NORMALIZATION_OVERRIDES,
    DIMENSION_BREAKDOWN_OVERRIDES,
    FINANCIAL_REWRITES,
    KPI_DEFINITIONS,
    KPI_MAPPINGS,
    KPI_PROSE_FACTS,
    KPI_MANUAL_FACTS,
    STOCK_SPLIT_OVERRIDES,
    RATIO_INPUT_SOURCES,
    MANUAL_ESTIMATES,
    RELATIONSHIP_MENTIONS,
    ENTITIES,
    ENTITY_ALIASES,
    ACTIVITIES,
)

#: Tables the refresh writes, in pipeline order.
DERIVED_TABLES: tuple[Table, ...] = (
    FINANCIAL_FACTS_OVERRIDDEN,
    CONCEPT_NORMALIZATION,
    HIERARCHY_NORMALIZATION,
    DIMENSION_NORMALIZATION,
    FINANCIAL_FACTS_NORMALIZED,
    DIMENSION_BREAKDOWNS,
    FILING_SPLITS,
    QUARTERLY_FINANCIALS,
    YEARLY_FINANCIALS,
    KPI_FACTS_NORMALIZED,
    QUARTERLY_KPIS,
    HALF_YEARLY_KPIS,
    YEARLY_KPIS,
    KPI_GUIDANCE,
    DOCUMENT_SPLITS,
    STOCK_SPLITS,
    PRICE_ADJUSTMENTS,
    PERIOD_PRICES,
    CONSENSUS_ESTIMATES,
    ESTIMATE_SURPRISES,
    FORWARD_BASES,
    RATIO_INPUTS,
    PERIOD_RATIOS,
    VALUATION_BASES,
    GRAPH_MENTIONS,
    GRAPH_NODES,
    GRAPH_NAMES,
    GRAPH_EDGES,
    GRAPH_EDGE_EVIDENCE,
)

#: Primary key per derived table, used to diff two refreshes row by row.
PRIMARY_KEYS: dict[str, tuple[str, ...]] = {
    "financial_facts_overridden": ("id",),
    "concept_normalization": ("company_id", "statement", "concept"),
    "hierarchy_normalization": ("company_id", "statement", "concept", "parent_concept"),
    "dimension_normalization": (
        "company_id",
        "statement",
        "normalized_label",
        "axis",
        "member",
        "member_label",
    ),
    "financial_facts_normalized": ("id",),
    "dimension_breakdowns": (
        "company_id",
        "statement",
        "normalized_label",
        "axis",
        "parent_member",
        "members",
    ),
    "quarterly_financials": ("id",),
    "yearly_financials": ("id",),
    "kpi_facts_normalized": ("id",),
    "quarterly_kpis": ("id",),
    "half_yearly_kpis": ("id",),
    "yearly_kpis": ("id",),
    "kpi_guidance": ("id",),
    "filing_splits": ("company_id", "effective_date", "new_shares", "old_shares"),
    "document_splits": (
        "company_id",
        "source",
        "new_shares",
        "old_shares",
        "after_date",
        "stated_date",
        "month_start",
    ),
    "stock_splits": ("company_id", "effective_date", "new_shares", "old_shares"),
    "price_adjustments": ("ticker_id", "ex_date"),
    "period_prices": ("ticker_id", "fiscal_year", "fiscal_quarter"),
    "consensus_estimates": ("snapshot_id",),
    "estimate_surprises": (
        "ticker_id",
        "source",
        "metric",
        "fiscal_year",
        "fiscal_quarter",
    ),
    "ratio_inputs": (
        "company_id",
        "input",
        "granularity",
        "fiscal_year",
        "fiscal_quarter",
    ),
    "period_ratios": (
        "company_id",
        "ratio",
        "granularity",
        "fiscal_year",
        "fiscal_quarter",
    ),
    "valuation_bases": ("ticker_id", "basis", "effective_date"),
    "forward_bases": ("ticker_id", "effective_date"),
    "graph_mentions": ("company_id", "mention_key"),
    "graph_nodes": ("company_id", "id"),
    "graph_names": ("company_id", "node_id", "name", "source"),
    "graph_edges": ("id",),
    "graph_edge_evidence": ("company_id", "edge_id", "mention_key"),
}

TABLES: dict[str, Table] = {
    t.name: t
    for t in (
        COMPANIES,
        FILINGS,
        FINANCIAL_FACTS,
        FINANCIAL_FACT_DIMENSIONS,
        SOURCE_DOCUMENTS,
        DOCUMENT_CELLS,
        DOCUMENT_SPLIT_MENTIONS,
        TICKERS,
        FILING_ENTITIES,
        REGISTRANTS,
        REGISTRANT_NAMES,
        ENTITY_IDENTIFIERS,
        PRICE_SERIES,
        USD_EXCHANGE_RATES,
        PRICE_BARS,
        PRICE_ACTIONS,
        ESTIMATE_SNAPSHOTS,
        ESTIMATE_ACTUALS,
        ESTIMATE_REPORTS,
        *OVERRIDE_TABLES,
        *DERIVED_TABLES,
    )
}
