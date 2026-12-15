"""Run every stage under the read check, as the pipeline does.

Unit tests call a stage's ``run`` directly, where nothing sets
``CompanyData.readable``, so a stage that began reading a table its record
does not list (another pipeline's config, an undeclared input) passed here
and failed only in a refresh. Each stage's function is wrapped for the test
to set it: a test that runs a stage reads only what a refresh would let it.
"""

import functools
import sys

import pytest

from filings.refresh import pipeline


def _checked(run, stage):
    allowed = pipeline.readable(stage)

    @functools.wraps(run)
    def checked(data, *args, **kwargs):
        if data.readable is not None:  # run_stages set it already
            return run(data, *args, **kwargs)
        data.stage, data.readable = stage.name, allowed
        try:
            return run(data, *args, **kwargs)
        finally:
            data.stage = data.readable = None

    return checked


@pytest.fixture(autouse=True)
def _stages_read_only_what_they_declare(monkeypatch):
    for stage in pipeline.STAGES:
        module = sys.modules[stage.run.__module__]
        monkeypatch.setattr(module, stage.run.__name__, _checked(stage.run, stage))
