"""Async financial facts database operations."""

import logging
from typing import Optional, cast

from sqlalchemy import func, insert, select, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from filings.models import FinancialFact, FinancialFactCreate, PeriodType

from ..pg_schemas import Reflected

logger = logging.getLogger(__name__)


class FinancialFactOperationsAsync:
    """Async financial facts database operations."""

    def __init__(self, engine: AsyncEngine, metadata: Reflected):
        """Initialize with async engine and metadata."""
        self.engine = engine
        self.financial_facts_table = metadata.tables["financial_facts"]
        self.filings_table = metadata.tables["filings"]
        self.dimensions_table = metadata.tables["financial_fact_dimensions"]

    async def insert_financial_fact(self, fact: FinancialFact) -> Optional[int]:
        """Insert a new financial fact and return its ID."""
        try:
            async with self.engine.connect() as conn:
                stmt = (
                    insert(self.financial_facts_table)
                    .values(
                        parent_id=fact.parent_id,
                        abstract_id=fact.abstract_id,
                        company_id=fact.company_id,
                        filing_id=fact.filing_id,
                        form_type=fact.form_type,
                        concept=fact.concept,
                        label=fact.label,
                        is_abstract=fact.is_abstract,
                        value=fact.value,
                        comparative_value=fact.comparative_value,
                        weight=fact.weight,
                        print_sign=fact.print_sign,
                        preferred_label=fact.preferred_label,
                        unit=fact.unit,
                        axis=fact.axis if fact.axis is not None else "",
                        member=fact.member if fact.member is not None else "",
                        member_label=(
                            fact.member_label if fact.member_label is not None else ""
                        ),
                        statement=fact.statement if fact.statement is not None else "",
                        period_end=fact.period_end,
                        comparative_period_end=fact.comparative_period_end,
                        period=fact.period.value if fact.period is not None else None,
                        position=fact.position,
                    )
                    .returning(self.financial_facts_table.c.id)
                )

                result = await conn.execute(stmt)
                fact_id: Optional[int] = result.scalar()
                if fact_id is None:
                    await conn.rollback()
                    return None

                await conn.commit()
                logger.info(f"Inserted financial fact with ID: {fact_id}")
                return fact_id

        except SQLAlchemyError as e:
            logger.error(f"Error inserting financial fact: {e}")
            return None

    async def insert_financial_facts_batch(
        self, facts: list[FinancialFactCreate]
    ) -> list[int]:
        """Insert multiple financial facts and return their IDs."""
        try:
            async with self.engine.connect() as conn:
                fact_ids = await self.insert_facts_on(conn, facts)
                await conn.commit()
                logger.info(f"Inserted {len(fact_ids)} financial facts")
                return fact_ids

        except SQLAlchemyError as e:
            logger.error(f"Error inserting financial facts batch: {e}")
            return []

    async def insert_facts_on(
        self, conn: AsyncConnection, facts: list[FinancialFactCreate]
    ) -> list[int]:
        """Insert ``facts`` and their dimensions on ``conn``, in its transaction."""
        fact_ids: list[int] = []
        # Keyed by fact key; a fact with no parent looks up None and finds none.
        key_id_map: dict[Optional[str], int] = {}
        for fact in facts:
            stmt = (
                insert(self.financial_facts_table)
                .values(
                    company_id=fact.company_id,
                    filing_id=fact.filing_id,
                    form_type=fact.form_type,
                    concept=fact.concept,
                    label=fact.label,
                    is_abstract=fact.is_abstract,
                    value=fact.value,
                    comparative_value=fact.comparative_value,
                    weight=fact.weight,
                    print_sign=fact.print_sign,
                    preferred_label=fact.preferred_label,
                    unit=fact.unit,
                    axis=fact.axis if fact.axis is not None else "",
                    member=fact.member if fact.member is not None else "",
                    member_label=(
                        fact.member_label if fact.member_label is not None else ""
                    ),
                    statement=(fact.statement if fact.statement is not None else ""),
                    period_end=fact.period_end,
                    comparative_period_end=fact.comparative_period_end,
                    period=(fact.period.value if fact.period is not None else None),
                    position=fact.position,
                )
                .returning(self.financial_facts_table.c.id)
            )
            result = await conn.execute(stmt)
            # INSERT ... RETURNING yields the new id.
            fact_id = cast(int, result.scalar())
            fact_ids.append(fact_id)
            key_id_map[fact.key] = fact_id
            if fact.dimensions:
                await conn.execute(
                    insert(self.dimensions_table),
                    [
                        {
                            "fact_id": fact_id,
                            "ordinal": ordinal,
                            "axis": dimension.axis,
                            "member": dimension.member,
                            "member_label": dimension.member_label,
                            "is_default": dimension.is_default,
                        }
                        for ordinal, dimension in enumerate(fact.dimensions)
                    ],
                )
        for fact, id_val in zip(facts, fact_ids):
            if fact.abstract_key or fact.parent_key:
                parent_id = key_id_map.get(fact.parent_key)
                abstract_id = key_id_map.get(fact.abstract_key)
                await conn.execute(
                    update(self.financial_facts_table)
                    .where(self.financial_facts_table.c.id == id_val)
                    .values(parent_id=parent_id, abstract_id=abstract_id)
                )
        return fact_ids

    async def get_financial_facts_by_filing(
        self, filing_id: int
    ) -> list[FinancialFact]:
        """Get all financial facts for a filing."""
        try:
            async with self.engine.connect() as conn:
                stmt = select(self.financial_facts_table).where(
                    self.financial_facts_table.c.filing_id == filing_id
                )

                result = await conn.execute(stmt)

                facts = []
                for row in result:
                    facts.append(
                        FinancialFact(
                            id=row.id,
                            parent_id=row.parent_id,
                            abstract_id=row.abstract_id,
                            company_id=row.company_id,
                            filing_id=row.filing_id,
                            form_type=row.form_type,
                            concept=row.concept,
                            label=row.label,
                            is_abstract=row.is_abstract,
                            value=row.value,
                            comparative_value=row.comparative_value,
                            weight=row.weight,
                            print_sign=row.print_sign,
                            preferred_label=row.preferred_label,
                            unit=row.unit,
                            axis=row.axis if row.axis else None,
                            member=row.member if row.member else None,
                            member_label=row.member_label if row.member_label else None,
                            statement=row.statement if row.statement else None,
                            period_end=row.period_end,
                            comparative_period_end=row.comparative_period_end,
                            period=(
                                PeriodType(row.period)
                                if row.period is not None
                                else None
                            ),
                            position=row.position,
                        )
                    )
                return facts

        except SQLAlchemyError as e:
            logger.error(f"Error getting financial facts by filing: {e}")
            return []

    async def get_financial_facts_by_concept(
        self, company_id: int, concept: str, limit: int = 10
    ) -> list[FinancialFact]:
        """Get financial facts by company and concept."""
        try:
            async with self.engine.connect() as conn:
                stmt = (
                    select(self.financial_facts_table)
                    .join(
                        self.filings_table,
                        self.financial_facts_table.c.filing_id
                        == self.filings_table.c.id,
                    )
                    .where(
                        (self.filings_table.c.company_id == company_id)
                        & (self.financial_facts_table.c.concept == concept)
                    )
                    .order_by(self.filings_table.c.filing_date.desc())
                    .limit(limit)
                )

                result = await conn.execute(stmt)

                facts = []
                for row in result:
                    facts.append(
                        FinancialFact(
                            id=row.id,
                            parent_id=row.parent_id,
                            abstract_id=row.abstract_id,
                            company_id=row.company_id,
                            filing_id=row.filing_id,
                            form_type=row.form_type,
                            concept=row.concept,
                            label=row.label,
                            is_abstract=row.is_abstract,
                            value=row.value,
                            comparative_value=row.comparative_value,
                            weight=row.weight,
                            print_sign=row.print_sign,
                            preferred_label=row.preferred_label,
                            unit=row.unit,
                            axis=row.axis if row.axis else None,
                            member=row.member if row.member else None,
                            member_label=row.member_label if row.member_label else None,
                            statement=row.statement if row.statement else None,
                            period_end=row.period_end,
                            comparative_period_end=row.comparative_period_end,
                            period=(
                                PeriodType(row.period)
                                if row.period is not None
                                else None
                            ),
                            position=row.position,
                        )
                    )
                return facts

        except SQLAlchemyError as e:
            logger.error(f"Error getting financial facts by concept: {e}")
            return []

    async def get_financial_facts_by_filing_id(
        self, filing_id: int
    ) -> list[FinancialFact]:
        """Get all financial facts for a specific filing."""
        try:
            async with self.engine.connect() as conn:
                stmt = select(self.financial_facts_table).where(
                    self.financial_facts_table.c.filing_id == filing_id
                )
                result = await conn.execute(stmt)
                rows = result.fetchall()

                facts = []
                for row in rows:
                    fact = FinancialFact(
                        id=row.id,
                        parent_id=row.parent_id,
                        abstract_id=row.abstract_id,
                        company_id=row.company_id,
                        filing_id=row.filing_id,
                        form_type=row.form_type,
                        concept=row.concept,
                        is_abstract=row.is_abstract,
                        label=row.label,
                        value=row.value,
                        comparative_value=row.comparative_value,
                        weight=row.weight,
                        print_sign=row.print_sign,
                        preferred_label=row.preferred_label,
                        unit=row.unit,
                        axis=row.axis if row.axis else None,
                        member=row.member if row.member else None,
                        member_label=row.member_label if row.member_label else None,
                        statement=row.statement if row.statement else None,
                        period_end=row.period_end,
                        comparative_period_end=row.comparative_period_end,
                        period=(
                            PeriodType(row.period) if row.period is not None else None
                        ),
                        position=row.position,
                    )
                    facts.append(fact)

                logger.info(
                    f"Retrieved {len(facts)} financial facts for filing {filing_id}"
                )
                return facts

        except SQLAlchemyError as e:
            logger.error(
                f"Error retrieving financial facts for filing {filing_id}: {e}"
            )
            return []

    async def count_facts_by_filing_id(self, filing_id: int) -> int:
        """How many facts are stored for a filing."""
        async with self.engine.connect() as conn:
            stmt = select(func.count()).where(
                self.financial_facts_table.c.filing_id == filing_id
            )
            return int((await conn.execute(stmt)).scalar_one())

    async def stored_statements(self, filing_id: int) -> set[str]:
        """The statements a filing's stored facts belong to."""
        async with self.engine.connect() as conn:
            stmt = (
                select(self.financial_facts_table.c.statement)
                .where(self.financial_facts_table.c.filing_id == filing_id)
                .distinct()
            )
            return {row[0] for row in await conn.execute(stmt) if row[0]}

    async def delete_facts_by_filing_id(self, filing_id: int) -> bool:
        """Delete all financial facts for a specific filing."""
        try:
            async with self.engine.connect() as conn:
                stmt = self.financial_facts_table.delete().where(
                    self.financial_facts_table.c.filing_id == filing_id
                )
                result = await conn.execute(stmt)
                deleted_count = result.rowcount
                await conn.commit()

                logger.info(
                    f"Deleted {deleted_count} financial facts for filing {filing_id}"
                )
                return True

        except SQLAlchemyError as e:
            logger.error(f"Error deleting financial facts for filing {filing_id}: {e}")
            return False
