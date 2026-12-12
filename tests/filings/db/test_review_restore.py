"""A review backup restores into an empty review schema, and nowhere else.

``make review-backup`` dumps the decisions and reported issues, which
nothing rebuilds; ``make review-restore`` must bring them back whole, keep
the next id past the restored ones, and refuse to load on top of rows.
"""

import shutil
import subprocess

import pytest
from sqlalchemy import text

from filings.scripts.review_restore import TABLES, RestoreError, restore

ISSUE = {
    "area": "kpi",
    "issue_type": "bad_value",
    "metric": "total_memberships",
    "kind": "guidance",
    "granularity": "quarterly",
    "fiscal_year": 2018,
    "fiscal_quarter": 3,
    "value": 58.03,
    "source_kind": "table",
    "source_quote": "Total Memberships | Q3'18 | 58.03",
    "detected_by": "reader",
}


@pytest.fixture
def empty_review(test_engine):
    with test_engine.begin() as conn:
        for table in TABLES:
            conn.execute(text(f"TRUNCATE {table} RESTART IDENTITY CASCADE"))
        conn.execute(text("TRUNCATE core.companies RESTART IDENTITY CASCADE"))
        conn.execute(text("INSERT INTO core.companies (name) VALUES ('Netflix')"))
    return test_engine


def _dump(url: str, path) -> None:
    if not shutil.which("pg_dump"):
        pytest.skip("pg_dump is not installed")
    done = subprocess.run(
        ["pg_dump", url, "-Fc", "-t", "raw.kpi_prose_facts", "-t", "review.*"]
        + ["-f", str(path)],
        capture_output=True,
        text=True,
    )
    if "server version mismatch" in done.stderr:
        pytest.skip("pg_dump is older than the server")
    assert done.returncode == 0, done.stderr


@pytest.mark.asyncio
async def test_a_backup_restores_whole_and_new_ids_follow_it(
    db, empty_review, test_db_url, tmp_path
):
    first = await db.issues.report(1, ISSUE)
    second = await db.issues.report(1, {**ISSUE, "fiscal_quarter": 4})
    dump = tmp_path / "review.dump"
    _dump(test_db_url, dump)

    with pytest.raises(RestoreError, match="not empty"):
        await restore(dump, test_db_url)

    with empty_review.begin() as conn:
        for table in TABLES:
            conn.execute(text(f"TRUNCATE {table} RESTART IDENTITY CASCADE"))
    counts = await restore(dump, test_db_url)
    assert counts["review.data_issues"] == 2

    third = await db.issues.report(1, {**ISSUE, "fiscal_quarter": 2})
    assert third["id"] > max(first["id"], second["id"])


@pytest.mark.asyncio
async def test_a_missing_file_is_refused(test_db_url, tmp_path):
    with pytest.raises(RestoreError, match="not a file"):
        await restore(tmp_path / "none.dump", test_db_url)
