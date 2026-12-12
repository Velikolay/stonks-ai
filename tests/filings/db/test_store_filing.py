"""A filing and its facts are stored, and replaced, in one transaction."""

import uuid
from datetime import date
from decimal import Decimal

import pytest

from filings import FinancialFactCreate, PeriodType


def _fact(company_id: int, value: str) -> FinancialFactCreate:
    return FinancialFactCreate(
        key=str(uuid.uuid4()),
        company_id=company_id,
        filing_id=0,
        form_type="10-Q",
        concept="us-gaap:Revenues",
        label="Revenues",
        is_abstract=False,
        value=Decimal(value),
        unit="USD",
        statement="Income Statement",
        period_end=date(2024, 9, 28),
        period=PeriodType.Q,
    )


async def _filing_for(db, sample_company, sample_filing):
    company = await db.companies.get_or_create_company(sample_company)
    sample_filing.company_id = company.id
    sample_filing.filing_entity_id = (
        await db.companies.get_or_create_filing_entities_id(
            company_id=company.id, registry="SEC", number="0000320193", status="active"
        )
    )
    return company, sample_filing


@pytest.mark.asyncio
async def test_a_replacement_swaps_filing_and_facts(db, sample_company, sample_filing):
    company, filing = await _filing_for(db, sample_company, sample_filing)
    first_id, stored = await db.store_filing(filing, [_fact(company.id, "1")])
    assert stored == 1

    second_id, stored = await db.store_filing(
        filing, [_fact(company.id, "2"), _fact(company.id, "3")], replace_id=first_id
    )

    assert stored == 2
    assert await db.filings.get_filing_by_id(first_id) is None
    facts = await db.financial_facts.get_financial_facts_by_filing(second_id)
    assert sorted(f.value for f in facts) == [Decimal("2"), Decimal("3")]
    assert await db.financial_facts.count_facts_by_filing_id(second_id) == 2


@pytest.mark.asyncio
async def test_a_failed_replacement_keeps_the_stored_filing(
    db, sample_company, sample_filing
):
    """Before, the old facts were deleted first and lost when the insert failed."""
    company, filing = await _filing_for(db, sample_company, sample_filing)
    first_id, _ = await db.store_filing(filing, [_fact(company.id, "1")])
    broken = _fact(company.id, "2")
    broken.company_id = -1  # no such company: the insert violates its key

    with pytest.raises(Exception):
        await db.store_filing(filing, [broken], replace_id=first_id)

    assert await db.filings.get_filing_by_id(first_id) is not None
    assert await db.financial_facts.count_facts_by_filing_id(first_id) == 1


@pytest.mark.asyncio
async def test_a_filing_with_no_facts_is_stored(db, sample_company, sample_filing):
    """A Part III 10-K/A is kept, so it is not downloaded again."""
    _, filing = await _filing_for(db, sample_company, sample_filing)
    filing_id, stored = await db.store_filing(filing, [])
    assert stored == 0
    assert await db.filings.get_filing_by_id(filing_id) is not None
