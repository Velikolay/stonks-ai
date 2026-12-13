"""A refresh names every failure, and a stage reads only what it declares."""

import pytest

from filings.refresh import pipeline, published
from filings.refresh.inputs import CompanyData
from filings.refresh.io import schemas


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


def test_override_tables_are_readable_by_every_stage():
    def reads_overrides(data):
        data.table("financial_rewrites")
        return schemas.YEARLY_FINANCIALS.empty()

    stages = [
        _stage("yearly_financials", schemas.YEARLY_FINANCIALS, (), reads_overrides)
    ]
    assert len(pipeline.run_stages(CompanyData(1), stages)) == 1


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
