"""FastAPI application serving the SEC filings data: statements, KPIs, splits,
daily prices, analyst consensus and ratios."""

import logging
import os
from contextlib import asynccontextmanager
from typing import AsyncIterator, Optional

from dotenv import load_dotenv
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from api.admin import router as admin_router
from api.admin import set_filings_db as set_admin_filings_db
from api.companies import router as companies_router
from api.companies import set_filings_db as set_companies_filings_db
from api.estimates import admin_router as estimates_admin_router
from api.estimates import router as estimates_router
from api.estimates import set_filings_db as set_estimates_filings_db
from api.financials import router as financials_router
from api.financials import set_filings_db
from api.graph import router as graph_router
from api.graph import set_filings_db as set_graph_filings_db
from api.graph_review import router as graph_review_router
from api.graph_review import set_filings_db as set_graph_review_filings_db
from api.issues import router as issues_router
from api.issues import set_filings_db as set_issues_filings_db
from api.kpi_review import router as kpi_review_router
from api.kpi_review import set_filings_db as set_kpi_review_filings_db
from api.kpis import router as kpis_router
from api.kpis import set_filings_db as set_kpis_filings_db
from api.prices import admin_router as prices_admin_router
from api.prices import router as prices_router
from api.prices import set_filings_db as set_prices_filings_db
from api.ratios import router as ratios_router
from api.ratios import set_filings_db as set_ratios_filings_db
from api.splits import router as splits_router
from api.splits import set_filings_db as set_splits_filings_db
from filings.db import AsyncFilingsDatabase

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

filings_db: Optional[AsyncFilingsDatabase] = None


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    """Connect the filings database, or refuse to start without it.

    Every router reads this database, so serving without it would answer
    every request with an error.
    """
    global filings_db
    database_url = os.getenv("DATABASE_URL")
    if not database_url:
        raise RuntimeError("DATABASE_URL environment variable is required")

    filings_db = AsyncFilingsDatabase(database_url)
    await filings_db.initialize()
    for set_db in (
        set_filings_db,
        set_admin_filings_db,
        set_companies_filings_db,
        set_kpis_filings_db,
        set_splits_filings_db,
        set_prices_filings_db,
        set_estimates_filings_db,
        set_ratios_filings_db,
        set_kpi_review_filings_db,
        set_issues_filings_db,
        set_graph_filings_db,
        set_graph_review_filings_db,
    ):
        set_db(filings_db)
    logger.info("FilingsDatabase initialized")

    yield

    await filings_db.aclose()
    logger.info("FilingsDatabase connection closed")


app = FastAPI(
    title="Stonks AI filings API",
    description=(
        "Statements, segments, KPIs and stock splits from SEC filings, "
        "daily prices, analyst consensus, ratios and each company's entity graph"
    ),
    version="1.0.0",
    lifespan=lifespan,
)

# Configure CORS
app.add_middleware(
    CORSMiddleware,
    # CORS_ORIGINS is a comma-separated list, for a UI served elsewhere.
    allow_origins=[
        origin.strip()
        for origin in os.getenv("CORS_ORIGINS", "http://localhost:3000").split(",")
        if origin.strip()
    ],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/")
async def health_check() -> dict:
    """Health check endpoint."""
    return {"message": "Stonks AI filings API is running"}


# Include routers
app.include_router(financials_router)
app.include_router(admin_router)
app.include_router(companies_router)
app.include_router(kpis_router)
app.include_router(splits_router)
app.include_router(prices_router)
app.include_router(prices_admin_router)
app.include_router(estimates_router)
app.include_router(estimates_admin_router)
app.include_router(ratios_router)
app.include_router(kpi_review_router)
app.include_router(issues_router)
app.include_router(graph_router)
app.include_router(graph_review_router)
