"""Database operations package."""

from __future__ import annotations

import logging
from typing import Optional, Sequence

from sqlalchemy import MetaData
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

from ..models import FilingCreate, FinancialFactCreate
from ..pg_schemas import Reflected, reflect
from .companies import CompanyOperationsAsync
from .concept_normalization_overrides import (
    ConceptNormalizationOverridesOperationsAsync,
)
from .dimension_breakdowns import DimensionBreakdownsOperationsAsync
from .dimension_normalization_overrides import (
    DimensionNormalizationOverridesOperationsAsync,
)
from .entities import EntityOperationsAsync
from .entity_links import EntityLinkReviewOperationsAsync
from .estimates import EstimateOperationsAsync
from .exchange_rates import ExchangeRateOperationsAsync
from .filings import FilingOperationsAsync
from .financial_facts import FinancialFactOperationsAsync
from .financial_facts_overrides import FinancialFactsOverridesOperationsAsync
from .graph import GraphOperationsAsync
from .issues import IssueOperationsAsync
from .kpis import KpiReviewOperationsAsync, KpisOperationsAsync
from .prices import PriceOperationsAsync
from .quarterly_financials import QuarterlyFinancialsOperationsAsync
from .ratios import RatiosOperationsAsync
from .registrants import RegistrantOperationsAsync
from .relationships import RelationshipReviewOperationsAsync
from .splits import SplitsOperationsAsync
from .yearly_financials import YearlyFinancialsOperationsAsync

logger = logging.getLogger(__name__)


def _to_async_url(database_url: str) -> str:
    """Convert sync database URL to async (postgresql+asyncpg)."""
    if database_url.startswith("postgresql://"):
        return database_url.replace("postgresql://", "postgresql+asyncpg://", 1)
    if database_url.startswith("postgresql+pg8000://"):
        return database_url.replace("postgresql+pg8000://", "postgresql+asyncpg://", 1)
    return database_url


class AsyncFilingsDatabase:
    """Unified async database interface combining all native async operations."""

    def __init__(self, database_url: str):
        """Initialize async engine and all operation classes."""
        async_url = _to_async_url(database_url)
        self._engine: AsyncEngine = create_async_engine(async_url)
        self._metadata = MetaData()
        self._tables = Reflected({})

    async def _reflect_metadata(self) -> None:
        """Reflect the pipeline tables of every schema, by bare name."""
        async with self._engine.connect() as conn:
            tables = await conn.run_sync(
                lambda sync_conn: reflect(sync_conn, self._metadata)
            )
        self._tables = Reflected(tables)

    async def initialize(self) -> None:
        """Reflect metadata and create operation instances. Call after construction."""
        await self._reflect_metadata()
        self.companies = CompanyOperationsAsync(self._engine, self._tables)
        self.filings = FilingOperationsAsync(self._engine, self._tables)
        self.financial_facts = FinancialFactOperationsAsync(self._engine, self._tables)
        self.quarterly_financials = QuarterlyFinancialsOperationsAsync(
            self._engine, self._tables
        )
        self.yearly_financials = YearlyFinancialsOperationsAsync(
            self._engine, self._tables
        )
        self.dimension_breakdowns = DimensionBreakdownsOperationsAsync(
            self._engine, self._tables
        )
        self.concept_normalization_overrides = (
            ConceptNormalizationOverridesOperationsAsync(self._engine, self._tables)
        )
        self.dimension_normalization_overrides = (
            DimensionNormalizationOverridesOperationsAsync(self._engine, self._tables)
        )
        self.financial_facts_overrides = FinancialFactsOverridesOperationsAsync(
            self._engine, self._tables
        )
        self.exchange_rates = ExchangeRateOperationsAsync(self._engine, self._tables)
        self.kpis = KpisOperationsAsync(self._engine, self._tables)
        self.kpi_review = KpiReviewOperationsAsync(self._engine)
        self.splits = SplitsOperationsAsync(self._engine)
        self.prices = PriceOperationsAsync(self._engine)
        self.ratios = RatiosOperationsAsync(self._engine)
        self.registrants = RegistrantOperationsAsync(self._engine)
        self.entities = EntityOperationsAsync(self._engine)
        self.graph = GraphOperationsAsync(self._engine)
        self.relationship_review = RelationshipReviewOperationsAsync(self._engine)
        self.entity_link_review = EntityLinkReviewOperationsAsync(self._engine)
        self.estimates = EstimateOperationsAsync(self._engine)
        self.issues = IssueOperationsAsync(self._engine)

    async def store_filing(
        self,
        filing: FilingCreate,
        facts: Sequence[FinancialFactCreate],
        replace_id: Optional[int] = None,
    ) -> tuple[int, int]:
        """Store a filing and its facts in one transaction: ``(filing id, facts)``.

        ``replace_id`` names a stored filing this one replaces (a re-ingest
        with ``--override``); its facts and row go in the same transaction,
        so a failure keeps the filing as it was stored. Raises on any
        database error, after rolling everything back.
        """
        async with self._engine.begin() as conn:
            if replace_id is not None:
                facts_table = self._tables.tables["financial_facts"]
                filings_table = self._tables.tables["filings"]
                await conn.execute(
                    facts_table.delete().where(facts_table.c.filing_id == replace_id)
                )
                await conn.execute(
                    filings_table.delete().where(filings_table.c.id == replace_id)
                )
            filing_id = await self.filings.insert_filing_on(conn, filing)
            for fact in facts:
                fact.filing_id = filing_id
            inserted = await self.financial_facts.insert_facts_on(conn, list(facts))
        return filing_id, len(inserted)

    @property
    def database_url(self) -> str:
        """The URL this database was opened with, password included."""
        return self._engine.url.render_as_string(hide_password=False)

    async def aclose(self) -> None:
        """Dispose of the async engine."""
        await self._engine.dispose()
        logger.info("Async database connection closed")

    @property
    def engine(self) -> AsyncEngine:
        """Return the async engine."""
        return self._engine


__all__ = [
    "AsyncFilingsDatabase",
    "CompanyOperationsAsync",
    "ConceptNormalizationOverridesOperationsAsync",
    "DimensionBreakdownsOperationsAsync",
    "DimensionNormalizationOverridesOperationsAsync",
    "EstimateOperationsAsync",
    "FilingOperationsAsync",
    "FinancialFactOperationsAsync",
    "FinancialFactsOverridesOperationsAsync",
    "KpiReviewOperationsAsync",
    "IssueOperationsAsync",
    "KpisOperationsAsync",
    "PriceOperationsAsync",
    "QuarterlyFinancialsOperationsAsync",
    "RelationshipReviewOperationsAsync",
    "EntityLinkReviewOperationsAsync",
    "YearlyFinancialsOperationsAsync",
]
