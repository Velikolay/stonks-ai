"""Stock splits: ``GET /splits`` lists a company's splits from every source,
merged (``derived.stock_splits``, filings/splits/), each with the document
that states or shows it, for marking per-share charts."""

from __future__ import annotations

from typing import List, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from api.sources import source_link
from filings.db import AsyncFilingsDatabase

router = APIRouter(prefix="/splits", tags=["splits"])

filings_db: Optional[AsyncFilingsDatabase] = None


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    global filings_db
    filings_db = db


async def _company_id(ticker: str) -> int:
    if not filings_db:
        raise HTTPException(status_code=500, detail="Database not available")
    company = await filings_db.companies.get_company_by_ticker(ticker)
    if not company:
        raise HTTPException(status_code=404, detail=f"Company {ticker} not found")
    return company.id


class StockSplit(BaseModel):
    effective_date: str
    #: new_shares for old_shares: 7 for 1, or 1 for 10 in a reverse split.
    new_shares: int
    old_shares: int
    #: The fiscal period the split falls in; per-share figures from it on
    #: are on the new share count, those before it as first printed.
    fiscal_year: Optional[int]
    fiscal_quarter: Optional[int]
    source_url: str
    source_quote: str
    source_link: str


@router.get("/", response_model=List[StockSplit])
async def get_splits(
    ticker: str = Query(..., description="Company ticker symbol"),
) -> List[StockSplit]:
    """The company's stock splits, for marking per-share charts."""
    company_id = await _company_id(ticker)
    assert filings_db is not None
    return [
        StockSplit(
            effective_date=r["effective_date"].isoformat(),
            new_shares=r["new_shares"],
            old_shares=r["old_shares"],
            fiscal_year=r["fiscal_year"],
            fiscal_quarter=r["fiscal_quarter"],
            source_url=r["source_url"],
            source_quote=r["quote"],
            source_link=source_link(r["source_url"], r["quote"]),
        )
        for r in await filings_db.splits.get_splits(company_id)
    ]
