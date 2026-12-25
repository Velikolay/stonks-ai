"""A refresh names every failure, and a stage reads only what it declares."""

import pytest

from filings.core import schemas
from filings.core.inputs import CompanyData
from filings.refresh import pipeline, published


def _stage(name, output, reads, run, group="financials"):
    return pipeline.Stage(name, output, reads, run, group)


def test_a_statement_stage_that_raises_names_itself():
    def broken(data):
        raise ValueError("a dedup bug")

    stages = [_stage("yearly_financials", schemas.YEARLY_FINANCIALS, (), broken)]
    with pytest.raises(pipeline.StageFailed) as raised:
        pipeline.run_stages(CompanyData(1), stages)
    assert raised.value.stage.name == "yearly_financials"
    assert isinstance(raised.value.__cause__, ValueError)


def test_a_stage_cannot_read_a_table_it_does_not_declare():
    """Run alone, it would read that table as empty and write wrong rows."""

    def reads_filings(data):
        data.table("filings")
        return schemas.YEARLY_FINANCIALS.empty()

    data = CompanyData(1, {"filings": schemas.TABLES["filings"].empty()})
    undeclared = [
        _stage("yearly_financials", schemas.YEARLY_FINANCIALS, (), reads_filings)
    ]
    with pytest.raises(pipeline.StageFailed) as raised:
        pipeline.run_stages(data, undeclared)
    assert "does not declare" in str(raised.value.__cause__)

    declared = [
        _stage(
            "yearly_financials", schemas.YEARLY_FINANCIALS, ("filings",), reads_filings
        )
    ]
    assert [r.stage for r in pipeline.run_stages(data, declared)] == [
        "yearly_financials"
    ]
    assert data.readable is None


def test_a_stage_reads_its_own_pipelines_config():
    def reads_rewrites(data):
        data.table("financial_rewrites")
        return schemas.YEARLY_FINANCIALS.empty()

    stages = [
        _stage("yearly_financials", schemas.YEARLY_FINANCIALS, (), reads_rewrites)
    ]
    assert len(pipeline.run_stages(CompanyData(1), stages)) == 1


def test_a_stage_cannot_read_another_pipelines_config():
    """A KPI stage reading a statement override would read nothing when
    ``STAGES=kpi`` runs alone, since that run loads only the KPIs' config."""

    def reads_rewrites(data):
        data.table("financial_rewrites")
        return schemas.QUARTERLY_KPIS.empty()

    failures: list = []
    kpi = [_stage("quarterly_kpis", schemas.QUARTERLY_KPIS, (), reads_rewrites, "kpi")]
    assert pipeline.run_stages(CompanyData(1), kpi, failures) == []
    assert "does not declare" in failures[0].error


def test_a_narrow_refresh_loads_only_its_pipelines_config():
    assert pipeline.config_tables(pipeline.select_stages(["kpi"])) == [
        "kpi_definitions",
        "kpi_mappings",
        "kpi_prose_facts",
        "kpi_manual_facts",
    ]
    assert pipeline.config_tables(pipeline.select_stages(["splits"])) == [
        "stock_split_overrides"
    ]
    everything = pipeline.config_tables(pipeline.STAGES)
    assert set(everything) == {t.name for t in schemas.OVERRIDE_TABLES}


def test_each_pipeline_names_its_stages_group():
    for record in pipeline.PIPELINES:
        assert {stage.group for stage in record.stages} == {record.name}
    assert pipeline.STAGE_GROUPS == ("financials", "kpi", "splits", "prices")
    assert pipeline.ISOLATED_GROUPS == ("kpi", "splits", "prices")


def test_every_stage_declares_the_tables_it_is_given():
    """Each name in ``reads`` is a table the registry knows, or a frame
    another pipeline publishes."""
    known = set(schemas.TABLES) | set(published.VIEWS)
    for stage in pipeline.STAGES:
        assert set(stage.reads) <= known, stage.name


def test_a_report_raises_with_every_failure():
    report = pipeline.RefreshReport(
        failures=[
            pipeline.RefreshFailure(3, "financials", "facts_normalized", "KeyError: x"),
            pipeline.RefreshFailure(5, "kpi", None, "DeadlockDetected: y"),
        ]
    )
    assert not report.ok
    with pytest.raises(
        pipeline.RefreshError, match="company 3 financials.*company 5 kpi"
    ):
        report.raise_for_failures()


def test_a_polars_panic_is_a_stage_failure():
    """A panic is a ``BaseException``; it must not end every company's run."""
    import polars as pl

    def panics(data):
        raise pl.exceptions.PanicException("index out of bounds")

    stages = [_stage("yearly_financials", schemas.YEARLY_FINANCIALS, (), panics)]
    with pytest.raises(pipeline.StageFailed):
        pipeline.run_stages(CompanyData(1), stages)

    kpi = [_stage("kpi_periods", schemas.YEARLY_FINANCIALS, (), panics, group="kpi")]
    failures = []
    assert pipeline.run_stages(CompanyData(1), kpi, failures) == []
    assert [f.group for f in failures] == ["kpi"]


def test_a_stage_no_pipeline_owns_is_named():
    orphan = pipeline.Stage(
        "yearly_financials",
        schemas.YEARLY_FINANCIALS,
        (),
        lambda data: schemas.YEARLY_FINANCIALS.empty(),
    )
    with pytest.raises(ValueError, match="belongs to no pipeline"):
        pipeline.run_stages(CompanyData(1), [orphan])
