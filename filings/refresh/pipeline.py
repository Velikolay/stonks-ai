"""Run the refresh stages for a set of companies.

Per company: load the tables the selected stages read, run the stages in
order in memory (each one's output feeds the next), then replace the
company's rows in each group's tables (financials, kpi, splits, prices,
estimates, ratios, graph), one transaction per group. A stage run on its own reads its upstream tables from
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
from typing import Optional, Sequence

import asyncpg
import polars as pl

from filings.core import db
from filings.core.inputs import CompanyData, Trace
from filings.core.pipelines import Pipeline, Stage
from filings.core.schemas import TABLES
from filings.graph.stages import GRAPH
from filings.kpis.stages import KPIS
from filings.market.estimates.stages import ESTIMATES
from filings.market.prices.stages import PRICES
from filings.ratios.stages import RATIOS
from filings.splits.stages import SPLITS

from .published import VIEWS
from .stages import STATEMENTS

#: What a stage can raise. A panic inside polars is a ``BaseException``, so
#: ``except Exception`` let it end every company's refresh.
ERRORS = (Exception, pl.exceptions.PanicException)

logger = logging.getLogger(__name__)

#: Every pipeline, in the order they run: each reads only the ones before.
PIPELINES: tuple[Pipeline, ...] = (
    STATEMENTS,
    KPIS,
    SPLITS,
    PRICES,
    ESTIMATES,
    RATIOS,
    GRAPH,
)
PIPELINE_OF = {pipeline.name: pipeline for pipeline in PIPELINES}

#: Every stage, in the order they must run.
STAGES: tuple[Stage, ...] = tuple(
    stage for pipeline in PIPELINES for stage in pipeline.stages
)

STAGE_NAMES = tuple(stage.name for stage in STAGES)
#: Group names select every stage of the group: ``--stages kpi``.
STAGE_GROUPS = tuple(pipeline.name for pipeline in PIPELINES)
#: Groups whose failure leaves the company's other groups to be written.
ISOLATED_GROUPS = tuple(p.name for p in PIPELINES if p.isolated)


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


def select_stages(
    names: Optional[Sequence[str]], *, follow: bool = True
) -> list[Stage]:
    """The named stages (or groups) in pipeline order, or all of them.

    A pipeline that follows a group with a stage selected comes along
    whole (``Pipeline.follows``): ``STAGES=kpi`` runs the ratios after the
    KPIs, so the ratios are never built on tables older than the run.
    ``follow`` False leaves them out, for a caller that decides itself
    which companies' followers changed: ``make prices-ingest`` runs the
    ratios only where the prices they read moved.
    """
    if not names:
        return list(STAGES)
    unknown = set(names) - set(STAGE_NAMES) - set(STAGE_GROUPS)
    if unknown:
        raise ValueError(
            f"Unknown stages {sorted(unknown)}; choose from "
            f"{STAGE_NAMES} or a group of {STAGE_GROUPS}"
        )
    chosen = {s.name for s in STAGES if s.name in names or s.group in names}
    if not follow:
        return [stage for stage in STAGES if stage.name in chosen]
    groups = {s.group for s in STAGES if s.name in chosen}
    # In run order, so a pipeline following one that came along comes too.
    for pipeline in PIPELINES:
        if pipeline.name not in groups and groups & set(pipeline.follows):
            groups.add(pipeline.name)
            chosen.update(s.name for s in pipeline.stages)
    return [stage for stage in STAGES if stage.name in chosen]


def config_tables(stages: Sequence[Stage]) -> list[str]:
    """The config tables the pipelines of ``stages`` read, in load order."""
    names: list[str] = []
    for group in dict.fromkeys(stage.group for stage in stages):
        names.extend(table.name for table in PIPELINE_OF[group].config)
    return list(dict.fromkeys(names))


async def load_overrides(
    conn: asyncpg.Connection,
    stages: Optional[Sequence[Stage]] = None,
    company_id: int = 0,
) -> dict[str, pl.DataFrame]:
    """One owner's rows of the config tables the pipelines of ``stages``
    belong to (all, by default): the global rows (company 0), which every
    company reads, or one company's. They are read in one snapshot, so a
    load committing meanwhile is seen in every table or in none."""
    async with conn.transaction(isolation="repeatable_read", readonly=True):
        return {
            name: await db.load(
                conn, TABLES[name], where=f"company_id = {int(company_id)}"
            )
            for name in config_tables(STAGES if stages is None else stages)
        }


def _with_own_overrides(
    shared: dict[str, pl.DataFrame], own: dict[str, pl.DataFrame]
) -> dict[str, pl.DataFrame]:
    """The global rows with one company's beside them, in the order a whole
    table loads (``Table.order_by``)."""
    joined = {}
    for name, frame in shared.items():
        both = pl.concat([frame, own[name]], how="vertical") if name in own else frame
        # A table with ids loads in id order; the others put company_id first.
        joined[name] = both.sort("id") if "id" in both.columns else both
    return joined


def _tables_read(stage: Stage) -> list[str]:
    """The stored tables ``stage`` reads: each name it declares, a
    published frame's as the tables it is built from."""
    names: list[str] = []
    for name in stage.reads:
        view = VIEWS.get(name)
        names.extend(view.sources if view else (name,))
    return list(dict.fromkeys(names))


def readable(stage: Stage) -> frozenset[str]:
    """What ``stage`` may read: its declared reads and its pipeline's config."""
    owner = PIPELINE_OF.get(stage.group)
    if owner is None:
        raise ValueError(
            f"stage {stage.name} belongs to no pipeline (group {stage.group!r}); "
            "declare it in a Pipeline record"
        )
    return owner.config_names | frozenset(stage.reads)


def _unbuilt(
    stage: Stage, stages: Sequence[Stage], failures: Sequence[RefreshFailure]
) -> Optional[tuple[str, str]]:
    """A table ``stage`` reads that a stage of a failed group was to build
    in this run, and that group."""
    failed = {f.group for f in failures}
    built = {s.output.name: s.group for s in stages if s.group in failed}
    for name in _tables_read(stage):
        if name in built:
            return name, built[name]
    return None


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
        lost = _unbuilt(stage, stages, failures)
        if lost is not None:
            # What the failed group should have built is not in ``data``:
            # read as empty, it would overwrite this group's rows with less.
            table, group = lost
            logger.error(
                "company %s: stage %s not run: it reads %s, which the %s group "
                "failed to build; %s tables left as they were",
                data.company_id,
                stage.name,
                table,
                group,
                stage.group,
            )
            failures.append(
                RefreshFailure(
                    data.company_id,
                    stage.group,
                    stage.name,
                    f"not run: reads {table}, which the {group} group failed to build",
                )
            )
            continue
        data.stage = stage.name
        data.readable = readable(stage)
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


async def load_inputs(
    conn: asyncpg.Connection,
    data: CompanyData,
    stages: Sequence[Stage],
    overrides: dict[str, pl.DataFrame],
) -> None:
    """Put in ``data`` what ``stages`` read for its company: ``overrides``,
    the global config rows, with the company's own beside them, and each
    stored table a stage reads that no stage of them before it produces.

    A reader outside a refresh (``kpi-propose``) loads a stage's inputs as
    a refresh does, so it reads what that stage would compute.
    """
    produced = {stage.output.name for stage in stages}
    own = await load_overrides(conn, stages, data.company_id)
    for name, frame in _with_own_overrides(overrides, own).items():
        data.put(name, frame)
    for stage in stages:
        for name in _tables_read(stage):
            if name not in data and name not in produced:
                data.put(name, await db.load(conn, TABLES[name], data.company_id))
        produced.discard(stage.output.name)


async def refresh_company(
    pool: asyncpg.Pool,
    company_id: int,
    stages: Sequence[Stage],
    overrides: dict[str, pl.DataFrame],
    dump_dir: Optional[Path] = None,
    shuffle_seed: Optional[int] = None,
) -> RefreshReport:
    """Load, compute and write one company, one transaction per group.

    ``overrides`` are the global config rows; the company's own are read
    here, under its lock (:func:`filings.core.db.company_lock`), which is
    held until its tables are written. Raises when a ``financials`` stage, or writing its tables, fails: no
    group of the company is written then. An isolated group that fails is
    in the report, and the other groups are written.
    """
    data = CompanyData(
        company_id,
        trace=Trace(enabled=dump_dir is not None),
        shuffle_seed=shuffle_seed,
        views=VIEWS,
    )
    async with pool.acquire() as conn, db.company_lock(
        conn,
        company_id,
        waiting=lambda: logger.info(
            "company %s: waiting for another load or refresh of it", company_id
        ),
    ):
        # The company's own rows are read under its lock, so a load of them
        # that committed before this company's turn is the one it reads.
        await load_inputs(conn, data, stages, overrides)

        failures: list[RefreshFailure] = []
        results = await asyncio.to_thread(run_stages, data, stages, failures)

        for group in dict.fromkeys(stage.group for stage in stages):
            if any(f.group == group for f in failures):
                continue
            # A group computed from tables an earlier group then failed to
            # write is not written either: its rows would describe tables
            # that keep their old rows (the ratios over a KPI write that
            # rolled back).
            lost = next(
                (
                    (stage, found)
                    for stage in stages
                    if stage.group == group
                    and (found := _unbuilt(stage, stages, failures)) is not None
                ),
                None,
            )
            if lost is not None:
                stage, (table, failed) = lost
                logger.error(
                    "company %s: %s tables not written: stage %s reads %s, which "
                    "the %s group did not write; left as they were",
                    company_id,
                    group,
                    stage.name,
                    table,
                    failed,
                )
                failures.append(
                    RefreshFailure(
                        company_id,
                        group,
                        stage.name,
                        f"not written: reads {table}, which the {failed} group "
                        "did not write",
                    )
                )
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
    *,
    follow: bool = True,
) -> RefreshReport:
    """Refresh ``company_ids``, each company on its own; never raises for one.

    Every company runs to its end whatever another does. The report lists
    each company and group that failed, whose tables keep the rows they
    had; callers decide what a failure means (:meth:`RefreshReport.ok`,
    :meth:`RefreshReport.raise_for_failures`). ``shuffle_seed`` shuffles
    every table a stage reads, loaded or computed, to test that no result
    depends on the order of rows. ``follow`` is :func:`select_stages`'.
    """
    report = RefreshReport()
    if not company_ids:
        return report
    selected = select_stages(stages, follow=follow)
    dsn = db.to_dsn(database_url or db.database_url_from_env())
    async with asyncpg.create_pool(dsn, min_size=1, max_size=max(1, jobs)) as pool:
        async with pool.acquire() as conn:
            overrides = await load_overrides(conn, selected)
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
