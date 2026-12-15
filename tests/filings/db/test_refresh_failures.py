"""One company's failure never stops another's, and it is reported."""

import asyncio
import dataclasses

from sqlalchemy import text

from filings.refresh import pipeline
from filings.refresh.stages import yearly


def test_a_failing_company_leaves_the_others_written(
    test_engine, test_db_url, monkeypatch
):
    with test_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO core.companies (id, name) VALUES (1, 'A'), (2, 'B')")
        )

    def yearly_unless_2(data):
        if data.company_id == 2:
            raise ValueError("a yearly bug")
        return yearly.run(data)

    monkeypatch.setattr(
        pipeline,
        "STAGES",
        tuple(
            (
                dataclasses.replace(stage, run=yearly_unless_2)
                if stage.name == "yearly_financials"
                else stage
            )
            for stage in pipeline.STAGES
        ),
    )

    report = asyncio.run(
        pipeline.refresh_companies([2, 1], database_url=test_db_url, jobs=2)
    )

    assert [(f.company_id, f.group, f.stage) for f in report.failures] == [
        (2, "financials", "yearly_financials")
    ]
    assert "a yearly bug" in report.failures[0].error
    stages_of_1 = {r.stage for r in report.results if r.company_id == 1}
    assert stages_of_1 == set(pipeline.STAGE_NAMES)
    assert not any(r.company_id == 2 for r in report.results)
