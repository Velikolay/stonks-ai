"""Run the refresh stages for a set of companies.

Per company: load the tables the selected stages read, run the stages in
order in memory (each one's output feeds the next), then replace the
company's rows in every written table inside one transaction. A stage run on
its own reads its upstream tables from the database instead, which is how a
single stage is rerun or debugged. Companies never read each other's rows, so
several run at once.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Optional, Sequence

import asyncpg
import polars as pl

from .inputs import CompanyData, Trace
from .io import db
from .io import schemas as s
from .io.schemas import OVERRIDE_TABLES, TABLES, Table
from .stages import (
    concept_normalization,
    dimension_breakdowns,
    dimension_normalization,
    facts_normalized,
    facts_overridden,
    hierarchy_normalization,
    quarterly,
    splits,
    yearly,
)
from .stages.kpis import guidance as kpi_guidance
from .stages.kpis import normalized as kpi_normalized
from .stages.kpis import periods as kpi_periods

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class Stage:
    """One step of the refresh: reads company tables, returns one table."""

    name: str
    output: Table
    reads: tuple[str, ...]
    run: Callable[[CompanyData], pl.DataFrame]
    #: Stages of one group are written in one transaction. A failing ``kpi``
    #: or ``splits`` stage is logged and leaves its group's tables as they
    #: were, so a KPI or document bug never blocks the financial statements.
    group: str = "financials"


#: Every stage, in the order they must run.
STAGES: tuple[Stage, ...] = (
    Stage(
        "facts_overridden",
        s.FINANCIAL_FACTS_OVERRIDDEN,
        ("financial_facts", "filings"),
        facts_overridden.run,
    ),
    Stage(
        "concept_normalization",
        s.CONCEPT_NORMALIZATION,
        ("financial_facts", "financial_fact_dimensions", "financial_facts_overridden"),
        concept_normalization.run,
    ),
    Stage(
        "hierarchy_normalization",
        s.HIERARCHY_NORMALIZATION,
        ("concept_normalization",),
        hierarchy_normalization.run,
    ),
    Stage(
        "dimension_normalization",
        s.DIMENSION_NORMALIZATION,
        (
            "financial_facts",
            "financial_fact_dimensions",
            "financial_facts_overridden",
            "concept_normalization",
        ),
        dimension_normalization.run,
    ),
    Stage(
        "facts_normalized",
        s.FINANCIAL_FACTS_NORMALIZED,
        (
            "financial_facts",
            "financial_fact_dimensions",
            "filings",
            "financial_facts_overridden",
            "concept_normalization",
            "hierarchy_normalization",
            "dimension_normalization",
        ),
        facts_normalized.run,
    ),
    Stage(
        "dimension_breakdowns",
        s.DIMENSION_BREAKDOWNS,
        ("financial_facts_normalized", "filings", "financial_fact_dimensions"),
        dimension_breakdowns.run,
    ),
    Stage(
        "filing_splits",
        s.FILING_SPLITS,
        ("financial_facts", "filings"),
        splits.run_filing_splits,
    ),
    Stage(
        "quarterly_financials",
        s.QUARTERLY_FINANCIALS,
        (
            "financial_facts_normalized",
            "filings",
            "dimension_breakdowns",
            "filing_splits",
            "source_documents",
            "document_cells",
        ),
        quarterly.run,
    ),
    Stage(
        "yearly_financials",
        s.YEARLY_FINANCIALS,
        ("financial_facts_normalized", "filings"),
        yearly.run,
    ),
    Stage(
        "kpi_facts_normalized",
        s.KPI_FACTS_NORMALIZED,
        (
            "document_cells",
            "source_documents",
            "filings",
            "quarterly_financials",
            "yearly_financials",
        ),
        kpi_normalized.run,
        group="kpi",
    ),
    Stage(
        "quarterly_kpis",
        s.QUARTERLY_KPIS,
        ("kpi_facts_normalized", "filings"),
        kpi_periods.run_quarterly,
        group="kpi",
    ),
    Stage(
        "half_yearly_kpis",
        s.HALF_YEARLY_KPIS,
        ("kpi_facts_normalized", "quarterly_kpis", "filings"),
        kpi_periods.run_half_yearly,
        group="kpi",
    ),
    Stage(
        "yearly_kpis",
        s.YEARLY_KPIS,
        ("kpi_facts_normalized", "quarterly_kpis", "filings"),
        kpi_periods.run_yearly,
        group="kpi",
    ),
    Stage(
        "kpi_guidance",
        s.KPI_GUIDANCE,
        (
            "document_cells",
            "source_documents",
            "filings",
            "kpi_facts_normalized",
            "quarterly_kpis",
            "yearly_kpis",
        ),
        kpi_guidance.run,
        group="kpi",
    ),
    Stage(
        "document_splits",
        s.DOCUMENT_SPLITS,
        ("document_cells", "source_documents", "document_split_mentions"),
        splits.run_document_splits,
        group="splits",
    ),
    Stage(
        "stock_splits",
        s.STOCK_SPLITS,
        ("filing_splits", "document_splits", "filings"),
        splits.run_stock_splits,
        group="splits",
    ),
)

STAGE_NAMES = tuple(stage.name for stage in STAGES)
#: Group names select every stage of the group: ``--stages kpi``.
STAGE_GROUPS = tuple(dict.fromkeys(stage.group for stage in STAGES))


@dataclass(frozen=True)
class StageResult:
    company_id: int
    stage: str
    rows: int
    seconds: float


def select_stages(names: Optional[Sequence[str]]) -> list[Stage]:
    """The named stages (or groups) in pipeline order, or all of them."""
    if not names:
        return list(STAGES)
    unknown = set(names) - set(STAGE_NAMES) - set(STAGE_GROUPS)
    if unknown:
        raise ValueError(
            f"Unknown stages {sorted(unknown)}; choose from "
            f"{STAGE_NAMES} or a group of {STAGE_GROUPS}"
        )
    return [stage for stage in STAGES if stage.name in names or stage.group in names]


async def load_overrides(conn: asyncpg.Connection) -> dict[str, pl.DataFrame]:
    """The override tables, whole: every company reads the global rows."""
    return {table.name: await db.load(conn, table) for table in OVERRIDE_TABLES}


#: Groups whose failure is logged instead of failing the company.
ISOLATED_GROUPS = ("kpi", "splits")


def run_stages(
    data: CompanyData, stages: Sequence[Stage], failed: Optional[set[str]] = None
) -> list[StageResult]:
    """Run ``stages`` on loaded data, storing each output back into ``data``.

    A stage of an isolated group that raises is logged, its group's later
    stages are skipped, and the group's name is added to ``failed``.
    """
    results = []
    failed = failed if failed is not None else set()
    for stage in stages:
        if stage.group in failed:
            continue
        data.stage = stage.name
        started = time.perf_counter()
        try:
            output = stage.run(data).select(stage.output.columns)
        except Exception:
            if stage.group not in ISOLATED_GROUPS:
                raise
            logger.exception(
                "company %s: stage %s failed; %s tables left as they were",
                data.company_id,
                stage.name,
                stage.group,
            )
            failed.add(stage.group)
            continue
        data.put(stage.output, output)
        results.append(
            StageResult(
                data.company_id,
                stage.name,
                output.height,
                time.perf_counter() - started,
            )
        )
    data.stage = None
    return results


async def refresh_company(
    pool: asyncpg.Pool,
    company_id: int,
    stages: Sequence[Stage],
    overrides: dict[str, pl.DataFrame],
    dump_dir: Optional[Path] = None,
) -> list[StageResult]:
    """Load, compute and write one company."""
    data = CompanyData(company_id, dict(overrides), Trace(enabled=dump_dir is not None))
    produced = {stage.output.name for stage in stages}
    async with pool.acquire() as conn:
        for stage in stages:
            for name in stage.reads:
                if name not in data and name not in produced:
                    data.put(name, await db.load(conn, TABLES[name], company_id))
            produced.discard(stage.output.name)

        failed: set[str] = set()
        results = await asyncio.to_thread(run_stages, data, stages, failed)

        for group in dict.fromkeys(stage.group for stage in stages):
            if group in failed:
                continue
            try:
                async with conn.transaction():
                    for stage in stages:
                        if stage.group == group:
                            await db.replace_company_rows(
                                conn,
                                stage.output,
                                company_id,
                                data.table(stage.output.name),
                            )
            except Exception:
                if group not in ISOLATED_GROUPS:
                    raise
                logger.exception(
                    "company %s: writing the %s tables failed; left as they were",
                    company_id,
                    group,
                )
                failed.add(group)

    if dump_dir is not None:
        company_dir = dump_dir / str(company_id)
        data.trace.write(company_dir)
        for stage in stages:
            if stage.group in failed:
                continue
            data.table(stage.output.name).write_parquet(
                company_dir / f"{stage.output.name}.parquet"
            )
    for r in results:
        logger.info(
            "company %s %-28s %7d rows %6.2fs", r.company_id, r.stage, r.rows, r.seconds
        )
    return results


async def refresh_companies(
    company_ids: Sequence[int],
    database_url: Optional[str] = None,
    stages: Optional[Sequence[str]] = None,
    jobs: int = 4,
    dump_dir: Optional[Path] = None,
) -> list[StageResult]:
    """Refresh ``company_ids``; each company is written in its own transaction."""
    if not company_ids:
        return []
    selected = select_stages(stages)
    dsn = db.to_dsn(database_url or db.database_url_from_env())
    async with asyncpg.create_pool(dsn, min_size=1, max_size=max(1, jobs)) as pool:
        async with pool.acquire() as conn:
            overrides = await load_overrides(conn)
        gate = asyncio.Semaphore(max(1, jobs))

        async def one(company_id: int) -> list[StageResult]:
            async with gate:
                return await refresh_company(
                    pool, company_id, selected, overrides, dump_dir
                )

        batches = await asyncio.gather(*(one(c) for c in company_ids))
    return [r for batch in batches for r in batch]


async def all_company_ids(database_url: Optional[str] = None) -> list[int]:
    """Every company with an id above 0, the global override owner."""
    dsn = db.to_dsn(database_url or db.database_url_from_env())
    conn = await asyncpg.connect(dsn)
    try:
        rows = await conn.fetch(
            "SELECT id FROM core.companies WHERE id > 0 ORDER BY id"
        )
    finally:
        await conn.close()
    return [r["id"] for r in rows]
