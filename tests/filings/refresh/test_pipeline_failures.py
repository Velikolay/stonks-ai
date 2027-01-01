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
    """``STAGES=kpi`` brings the estimates, the ratios and the graph, which
    follow the KPIs, and their config (the graph's accepted mentions and
    its entity, alias and activity CSVs); no statement override."""
    assert pipeline.config_tables(pipeline.select_stages(["kpi"])) == [
        "kpi_definitions",
        "kpi_mappings",
        "kpi_prose_facts",
        "kpi_manual_facts",
        "manual_estimates",
        "ratio_input_sources",
        "relationship_mentions",
        "entities",
        "entity_aliases",
        "activities",
    ]
    # The estimates and the ratios follow the splits too: a per-share figure
    # is put on today's share count by them.
    assert pipeline.config_tables(pipeline.select_stages(["splits"])) == [
        "stock_split_overrides",
        "manual_estimates",
        "ratio_input_sources",
    ]
    everything = pipeline.config_tables(pipeline.STAGES)
    assert set(everything) == {t.name for t in schemas.OVERRIDE_TABLES}


def test_each_pipeline_names_its_stages_group():
    for record in pipeline.PIPELINES:
        assert {stage.group for stage in record.stages} == {record.name}
    assert pipeline.STAGE_GROUPS == (
        "financials",
        "kpi",
        "splits",
        "prices",
        "estimates",
        "ratios",
        "graph",
    )
    assert pipeline.ISOLATED_GROUPS == (
        "kpi",
        "splits",
        "prices",
        "estimates",
        "ratios",
        "graph",
    )


def _groups(names):
    return list(dict.fromkeys(s.group for s in pipeline.select_stages(names)))


def test_a_refresh_of_what_the_ratios_read_runs_the_ratios_too():
    """The ratios follow the statements, the KPIs, the splits, the prices
    and the estimates: one stage of any brings the whole group, after
    them. The estimates follow the KPIs, whose EPS their surprises read,
    and the splits, which say which of the provider's splits are a share
    count."""
    assert _groups(["kpi"]) == ["kpi", "estimates", "ratios", "graph"]
    assert _groups(["quarterly_financials"]) == ["financials", "ratios", "graph"]
    assert [s.name for s in pipeline.select_stages(["quarterly_financials"])] == [
        "quarterly_financials",
        "ratio_inputs",
        "period_ratios",
        "valuation_bases",
        "graph_mentions",
        "graph_nodes",
        "graph_names",
        "graph_edges",
        "graph_edge_evidence",
    ]
    assert _groups(["splits"]) == ["splits", "estimates", "ratios"]
    assert _groups(["prices"]) == ["prices", "ratios"]
    assert _groups(["estimates"]) == ["estimates", "ratios"]
    assert _groups(["ratios"]) == ["ratios"]
    assert _groups(["ratios", "kpi"]) == ["kpi", "estimates", "ratios", "graph"]
    # The graph follows the statements and the KPIs, whose members and
    # series it is built from, and nothing after them.
    assert _groups(["graph"]) == ["graph"]
    # A caller that decides the followers itself: make prices-ingest.
    assert [s.name for s in pipeline.select_stages(["prices"], follow=False)] == [
        "price_adjustments",
        "period_prices",
    ]


def test_a_stage_whose_input_a_failed_group_was_to_build_is_not_run():
    """A failed KPI group leaves its tables unbuilt in memory: the ratios
    would read them as empty and write fewer rows over good ones."""
    ran = []

    def broken(data):
        raise ValueError("a KPI bug")

    def ratios(data):
        ran.append(data.table("quarterly_kpis").height)
        return schemas.RATIO_INPUTS.empty()

    stages = [
        _stage("quarterly_kpis", schemas.QUARTERLY_KPIS, (), broken, "kpi"),
        _stage(
            "ratio_inputs",
            schemas.RATIO_INPUTS,
            ("quarterly_kpis",),
            ratios,
            "ratios",
        ),
    ]
    failures: list = []
    assert pipeline.run_stages(CompanyData(1), stages, failures) == []
    assert ran == []
    assert [(f.group, f.stage) for f in failures] == [
        ("kpi", "quarterly_kpis"),
        ("ratios", "ratio_inputs"),
    ]
    assert "quarterly_kpis, which the kpi group failed" in failures[1].error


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
