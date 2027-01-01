"""A review backup restores into an empty review schema, and nowhere else.

``make review-backup`` dumps the decisions and reported issues, which
nothing rebuilds; ``make review-restore`` must bring them back whole, keep
the next id past the restored ones, and refuse to load on top of rows.
"""

import shutil
from pathlib import Path

import asyncpg
import pytest
from sqlalchemy import text

from filings.core import db as refresh_db
from filings.graph import mentions_store
from filings.scripts.review_restore import (
    TABLES,
    RestoreError,
    _reset_sequences,
    backup,
    pg_env,
    restore,
)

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


def _dump(url: str, dest) -> "Path":
    """What ``make review-backup`` writes, through the same function."""
    if not shutil.which("pg_dump"):
        pytest.skip("pg_dump is not installed")
    try:
        return backup(dest, url)
    except RestoreError as error:
        if "server version mismatch" in str(error):
            pytest.skip("pg_dump is older than the server")
        raise


@pytest.mark.asyncio
async def test_a_backup_restores_whole_and_new_ids_follow_it(
    db, empty_review, test_db_url, tmp_path
):
    first = await db.issues.report(1, ISSUE)
    second = await db.issues.report(1, {**ISSUE, "fiscal_quarter": 4})
    dump = _dump(test_db_url, tmp_path)

    with pytest.raises(RestoreError, match="not empty"):
        await restore(dump, test_db_url)

    with empty_review.begin() as conn:
        for table in TABLES:
            conn.execute(text(f"TRUNCATE {table} RESTART IDENTITY CASCADE"))
    counts = await restore(dump, test_db_url)
    assert counts["review.data_issues"] == 2

    third = await db.issues.report(1, {**ISSUE, "fiscal_quarter": 2})
    assert third["id"] > max(first["id"], second["id"])


def test_the_backup_holds_the_relationship_mentions_and_their_decisions():
    assert "raw.relationship_mentions" in TABLES
    assert "review.relationship_decisions" in TABLES


@pytest.mark.asyncio
async def test_a_decided_mention_restores_with_its_decision(
    empty_review, test_db_url, tmp_path
):
    mention = {
        "company_id": 1,
        "predicate": "competes_with",
        "subject": "",
        "object": "Disney",
        "ticker": "",
        "detail": "",
        "source_url": "https://example.com/10k.htm#business",
        "document_type": "business",
        "published_date": "2026-01-27",
        "fiscal_year": 2025,
        "quote": "We compete with Disney.",
        "method": "llm:m:1",
    }
    conn = await asyncpg.connect(refresh_db.to_dsn(test_db_url))
    try:
        await mentions_store.insert(conn, [mention])
        [row] = await mentions_store.load(conn, [1])
        await mentions_store.decide(conn, [row["id"]], "accepted", "reader")
    finally:
        await conn.close()
    dump = _dump(test_db_url, tmp_path)
    with empty_review.begin() as sync:
        for table in TABLES:
            sync.execute(text(f"TRUNCATE {table} RESTART IDENTITY CASCADE"))
    counts = await restore(dump, test_db_url)
    assert counts["raw.relationship_mentions"] == 1
    assert counts["review.relationship_decisions"] == 1
    conn = await asyncpg.connect(refresh_db.to_dsn(test_db_url))
    try:
        [row] = await mentions_store.load(conn, [1])
        assert (row["object"], row["status"]) == ("Disney", "accepted")
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_a_missing_file_is_refused(test_db_url, tmp_path):
    with pytest.raises(RestoreError, match="not a file"):
        await restore(tmp_path / "none.dump", test_db_url)


@pytest.mark.asyncio
async def test_sequences_move_past_the_highest_id(db, empty_review, test_db_url):
    """A restore inserts ids; the next report must not reuse one."""
    with empty_review.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO review.data_issues (id, company_id, area, issue_type, "
                "metric, granularity, fiscal_year, detected_by) VALUES (500, 1, "
                "'kpi', 'bad_value', 'm', 'quarterly', 2018, 'reader')"
            )
        )
    conn = await asyncpg.connect(refresh_db.to_dsn(test_db_url))
    try:
        await _reset_sequences(conn)
    finally:
        await conn.close()
    issue = await db.issues.report(1, ISSUE)
    assert issue["id"] == 501


def test_the_password_goes_in_the_environment_not_the_command_line():
    bare, env = pg_env("postgresql://rag_user:p%40ss@localhost:5432/rag_db")
    assert bare == "postgresql://rag_user@localhost:5432/rag_db"
    assert env["PGPASSWORD"] == "p@ss"
    assert pg_env("postgresql://localhost/rag_db")[0] == "postgresql://localhost/rag_db"
