"""The ingest script's retries and failure count."""

import pytest

from filings.scripts import ingest as ingest_script
from filings.sec_xbrl_filings_loader import FilingProblem


class _Loader:
    """Returns the queued results of ``load_company_filings`` in turn."""

    def __init__(self, *results: dict):
        self.results = list(results)
        self.calls = 0

    async def load_company_filings(self, **_):
        self.calls += 1
        return self.results.pop(0)


_FAILED = FilingProblem("0000000000-24-000001", "failed", "XBRL could not be read")
_PARTIAL = FilingProblem("0000000000-24-000002", "partial", "cash_flow: KeyError()")


@pytest.mark.asyncio
async def test_a_failed_filing_is_retried_until_it_loads():
    """The failed read was not stored, so the next attempt downloads it."""
    loader = _Loader({"problems": [_FAILED]}, {"problems": []})
    result = await ingest_script._load_with_retry(
        loader, "AAPL", "10-K", 0, False, retries=3, delay=0
    )
    assert loader.calls == 2
    assert result["problems"] == []


@pytest.mark.asyncio
async def test_a_filing_that_keeps_failing_is_returned_failed():
    loader = _Loader(*({"problems": [_FAILED]} for _ in range(3)))
    result = await ingest_script._load_with_retry(
        loader, "AAPL", "10-K", 0, False, retries=3, delay=0
    )
    assert loader.calls == 3
    assert result["problems"] == [_FAILED]


@pytest.mark.asyncio
async def test_a_partial_filing_is_not_retried():
    """Its statements that parsed are stored; a re-read gives the same."""
    loader = _Loader({"problems": [_PARTIAL]})
    await ingest_script._load_with_retry(
        loader, "AAPL", "10-K", 0, False, retries=3, delay=0
    )
    assert loader.calls == 1


@pytest.mark.asyncio
async def test_an_override_is_not_rerun_for_a_failed_filing():
    """Re-running ``--override`` would download every filing again."""
    loader = _Loader({"problems": [_FAILED]})
    await ingest_script._load_with_retry(
        loader, "AAPL", "10-K", 0, True, retries=3, delay=0
    )
    assert loader.calls == 1


@pytest.mark.asyncio
async def test_a_partial_filing_stays_reported_after_a_retry():
    """The retry skips the partial filing as stored, and its report stays."""
    loader = _Loader({"problems": [_FAILED, _PARTIAL]}, {"problems": []})
    result = await ingest_script._load_with_retry(
        loader, "AAPL", "10-K", 0, False, retries=3, delay=0
    )
    assert loader.calls == 2
    assert result["problems"] == [_PARTIAL]


@pytest.mark.asyncio
async def test_a_company_level_error_keeps_the_filing_problems():
    loader = _Loader(
        *({"error": "EDGAR down", "problems": [_PARTIAL]} for _ in range(2))
    )
    result = await ingest_script._load_with_retry(
        loader, "AAPL", "10-K", 0, False, retries=2, delay=0
    )
    assert result["error"] == "EDGAR down"
    assert result["problems"] == [_PARTIAL]
