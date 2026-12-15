"""Run the refresh stages for a set of companies.

Per company: load the tables the selected stages read, run the stages in
order in memory (each one's output feeds the next), then replace the
company's rows in each group's tables (financials, kpi, splits), one
transaction per group. A stage run on its own reads its upstream tables from
the database instead, which is how a single stage is rerun or debugged.
Companies never read each other's rows, so several run at once, and one
company's failure never stops another's: every failure is returned in the
:class:`RefreshReport`.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Callable, Optional, Sequence

import asyncpg
import polars as pl

from filings.core import db
from filings.core import schemas as s
from filings.core.inputs import CompanyData, Trace
from filings.core.schemas import OVERRIDE_TABLES, TABLES, Table
from filings.kpis.stages import guidance as kpi_guidance
from filings.kpis.stages import normalized as kpi_normalized
from filings.kpis.stages import periods as kpi_periods
from filings.splits import stages as split_stages

from .published import VIEWS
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

#: What a stage can raise. A panic inside polars is a ``BaseException``, so
#: ``except Exception`` let it end every company's refresh.
ERRORS = (Exception, pl.exceptions.PanicException)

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
            "standard_lines",
            "member_renames",
            "companies",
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
            "member_renames",
            "companies",
        ),
        kpi_guidance.run,
        group="kpi",
    ),
    Stage(
        "document_splits",
        s.DOCUMENT_SPLITS,
        ("document_cells", "source_documents", "document_split_mentions"),
        split_stages.run_document_splits,
        group="splits",
    ),
    Stage(
        "stock_splits",
        s.STOCK_SPLITS,
        ("filing_splits", "document_splits", "filings"),
        split_stages.run_stock_splits,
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


@dataclass(frozen=True)
class RefreshFailure:
    """A group of stages one company could not compute or write.

    Its tables keep the rows they had. A ``financials`` failure leaves every
    group of the company unwritten, since the others read its tables.
    """

    company_id: int
    group: str
    stage: Optional[str]
    error: str

    def __str__(self) -> str:
        where = f"stage {self.stage}" if self.stage else "loading or writing"
        return f"company {self.company_id} {self.group} ({where}): {self.error}"


@dataclass
class RefreshReport:
    """What a refresh computed, and every company and group that failed."""

    results: list[StageResult] = field(default_factory=list)
    failures: list[RefreshFailure] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.failures

    def extend(self, other: "RefreshReport") -> None:
        self.results.extend(other.results)
        self.failures.extend(other.failures)

    def raise_for_failures(self) -> None:
        if self.failures:
            raise RefreshError(self.failures)


class RefreshError(RuntimeError):
    """A refresh in which some company or group failed."""

    def __init__(self, failures: Sequence[RefreshFailure]):
        self.failures = list(failures)
        super().__init__(
            "refresh failed for " + "; ".join(str(failure) for failure in self.failures)
        )


def _error(exc: BaseException) -> str:
    return f"{type(exc).__name__}: {exc}"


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


#: Groups whose failure leaves the company's other groups to be written.
ISOLATED_GROUPS = ("kpi", "splits")
#: Tables every stage may read: the override and config tables, loaded once
#: for every company.
SHARED_TABLES = frozenset(table.name for table in OVERRIDE_TABLES)


def _tables_read(stage: Stage) -> list[str]:
    """The stored tables ``stage`` reads: each name it declares, a
    published frame's as the tables it is built from."""
    names: list[str] = []
    for name in stage.reads:
        view = VIEWS.get(name)
        names.extend(view.sources if view else (name,))
    return list(dict.fromkeys(names))


class StageFailed(Exception):
    """A stage of a group that is not isolated raised; ``__cause__`` says why."""

    def __init__(self, stage: Stage):
        self.stage = stage
        super().__init__(f"stage {stage.name} failed")


def run_stages(
    data: CompanyData,
    stages: Sequence[Stage],
    failures: Optional[list[RefreshFailure]] = None,
) -> list[StageResult]:
    """Run ``stages`` on loaded data, storing each output back into ``data``.

    A stage of an isolated group that raises is logged, its group's later
    stages are skipped, and the group is added to ``failures``. Any other
    stage that raises raises :class:`StageFailed`. A stage that reads a table
    it does not declare in ``Stage.reads`` raises too.
    """
    results = []
    failures = failures if failures is not None else []
    for stage in stages:
        if any(f.group == stage.group for f in failures):
            continue
        data.stage = stage.name
        data.readable = SHARED_TABLES | set(stage.reads)
        started = time.perf_counter()
        try:
            output = stage.run(data).select(stage.output.columns)
        except ERRORS as exc:
            if stage.group not in ISOLATED_GROUPS:
                data.stage = data.readable = None
                raise StageFailed(stage) from exc
            logger.exception(
                "company %s: stage %s failed; %s tables left as they were",
                data.company_id,
                stage.name,
                stage.group,
            )
            failures.append(
                RefreshFailure(data.company_id, stage.group, stage.name, _error(exc))
            )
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
    data.stage = data.readable = None
    return results


async def refresh_company(
    pool: asyncpg.Pool,
    company_id: int,
    stages: Sequence[Stage],
    overrides: dict[str, pl.DataFrame],
    dump_dir: Optional[Path] = None,
    shuffle_seed: Optional[int] = None,
) -> RefreshReport:
    """Load, compute and write one company, one transaction per group.

    Raises when a ``financials`` stage, or writing its tables, fails: no
    group of the company is written then. An isolated group that fails is
    in the report, and the other groups are written.
    """
    data = CompanyData(
        company_id,
        trace=Trace(enabled=dump_dir is not None),
        shuffle_seed=shuffle_seed,
        views=VIEWS,
    )
    for name, frame in overrides.items():
        data.put(name, frame)
    produced = {stage.output.name for stage in stages}
    async with pool.acquire() as conn:
        for stage in stages:
            for name in _tables_read(stage):
                if name not in data and name not in produced:
                    data.put(name, await db.load(conn, TABLES[name], company_id))
            produced.discard(stage.output.name)

        failures: list[RefreshFailure] = []
        results = await asyncio.to_thread(run_stages, data, stages, failures)

        for group in dict.fromkeys(stage.group for stage in stages):
            if any(f.group == group for f in failures):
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
            except Exception as exc:
                if group not in ISOLATED_GROUPS:
                    raise
                logger.exception(
                    "company %s: writing the %s tables failed; left as they were",
                    company_id,
                    group,
                )
                failures.append(RefreshFailure(company_id, group, None, _error(exc)))

    if dump_dir is not None:
        company_dir = dump_dir / str(company_id)
        data.trace.write(company_dir)
        for stage in stages:
            if any(f.group == stage.group for f in failures):
                continue
            data.table(stage.output.name).write_parquet(
                company_dir / f"{stage.output.name}.parquet"
            )
    for r in results:
        logger.info(
            "company %s %-28s %7d rows %6.2fs", r.company_id, r.stage, r.rows, r.seconds
        )
    return RefreshReport(results, failures)


async def refresh_companies(
    company_ids: Sequence[int],
    database_url: Optional[str] = None,
    stages: Optional[Sequence[str]] = None,
    jobs: int = 4,
    dump_dir: Optional[Path] = None,
    shuffle_seed: Optional[int] = None,
) -> RefreshReport:
    """Refresh ``company_ids``, each company on its own; never raises for one.

    Every company runs to its end whatever another does. The report lists
    each company and group that failed, whose tables keep the rows they
    had; callers decide what a failure means (:meth:`RefreshReport.ok`,
    :meth:`RefreshReport.raise_for_failures`). ``shuffle_seed`` shuffles
    every table a stage reads, loaded or computed, to test that no result
    depends on the order of rows.
    """
    report = RefreshReport()
    if not company_ids:
        return report
    selected = select_stages(stages)
    dsn = db.to_dsn(database_url or db.database_url_from_env())
    async with asyncpg.create_pool(dsn, min_size=1, max_size=max(1, jobs)) as pool:
        async with pool.acquire() as conn:
            overrides = await load_overrides(conn)
        gate = asyncio.Semaphore(max(1, jobs))

        async def one(company_id: int) -> RefreshReport:
            async with gate:
                try:
                    return await refresh_company(
                        pool, company_id, selected, overrides, dump_dir, shuffle_seed
                    )
                except StageFailed as exc:
                    cause = exc.__cause__ or exc
                    logger.error(
                        "company %s: %s; nothing written",
                        company_id,
                        exc,
                        exc_info=(type(cause), cause, cause.__traceback__),
                    )
                    failure = RefreshFailure(
                        company_id, exc.stage.group, exc.stage.name, _error(cause)
                    )
                except ERRORS as exc:
                    logger.exception("company %s: refresh failed", company_id)
                    failure = RefreshFailure(
                        company_id, "financials", None, _error(exc)
                    )
                return RefreshReport(failures=[failure])

        for company_report in await asyncio.gather(*(one(c) for c in company_ids)):
            report.extend(company_report)
    return report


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
