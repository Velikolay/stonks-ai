"""Prose facts and their decisions: a fact is written once, a decision is
kept apart and follows the fact's key, and a re-run replaces only what
nobody decided."""

from datetime import date
from decimal import Decimal

import asyncpg
import pytest
from sqlalchemy import text

from filings.kpis import facts_store


def _fact(value, quarter=1, url="https://example.com/q1.htm", method="llm:m:v1"):
    return {
        "company_id": 1,
        "kpi": "gross_bookings",
        "axis": "",
        "member": "",
        "kind": "guidance",
        "fiscal_year": 2026,
        "fiscal_quarter": quarter,
        "period_months": None,
        "value": value,
        "low": None,
        "high": None,
        "issued_date": "2026-02-04",
        "source_url": url,
        "quote": f"Gross Bookings of ${value}.",
        "method": method,
    }


@pytest.fixture
async def conn(test_engine, test_db_url):
    with test_engine.begin() as sync:
        sync.execute(text("TRUNCATE review.kpi_fact_decisions, raw.kpi_prose_facts"))
        sync.execute(text("TRUNCATE core.companies RESTART IDENTITY CASCADE"))
        sync.execute(text("INSERT INTO core.companies (name) VALUES ('Uber')"))
        sync.execute(
            text(
                "INSERT INTO docs.source_documents (company_id, url, sha256, size, "
                "content_type, document_type, source, published_date) VALUES "
                "(1, 'https://example.com/q1.htm', 'a', 1, 'html', 'release', "
                "'edgar', '2026-02-04')"
            )
        )
    connection = await asyncpg.connect(test_db_url)
    try:
        yield connection
    finally:
        await connection.close()


def test_one_figure_has_one_key_whatever_its_spelling():
    assert facts_store.fact_key(_fact(Decimal("3130000000.00"))) == (
        facts_store.fact_key(_fact(Decimal("3.13E+9")))
    )
    assert facts_store.fact_key(_fact(Decimal("1"))) != (
        facts_store.fact_key(_fact(Decimal("2")))
    )


@pytest.mark.asyncio
async def test_a_fact_is_stored_once_and_is_proposed_until_decided(conn):
    assert await facts_store.insert(conn, [_fact(Decimal("37"))]) == 1
    assert await facts_store.insert(conn, [_fact(Decimal("37.0"))]) == 0
    (row,) = await facts_store.load(conn, [1])
    assert row["status"] == "proposed"

    await facts_store.decide(conn, [row["id"]], "rejected", "reader", "part")
    (row,) = await facts_store.load(conn, [1])
    assert row["status"] == "rejected"
    decision = await conn.fetchrow("SELECT * FROM review.kpi_fact_decisions")
    assert (decision["decided_by"], decision["reason"]) == ("reader", "part")
    # The fact itself is never edited.
    assert await conn.fetchval("SELECT value FROM raw.kpi_prose_facts") == 37

    await facts_store.decide(conn, [row["id"]], "proposed", "reader")
    (row,) = await facts_store.load(conn, [1])
    assert row["status"] == "proposed"


@pytest.mark.asyncio
async def test_another_value_is_a_new_fact_decided_on_its_own(conn):
    await facts_store.insert(conn, [_fact(Decimal("37"))])
    (wrong,) = await facts_store.load(conn, [1])
    await facts_store.decide(conn, [wrong["id"]], "rejected", "reader", "period")
    # A later run reads the same sentence right: the rejection of the wrong
    # figure does not keep the right one out.
    assert await facts_store.insert(conn, [_fact(Decimal("38"))]) == 1
    statuses = {r["value"]: r["status"] for r in await facts_store.load(conn, [1])}
    assert statuses == {37: "rejected", 38: "proposed"}


@pytest.mark.asyncio
async def test_a_rerun_replaces_only_what_nobody_decided(conn):
    await facts_store.insert(
        conn,
        [_fact(Decimal("37"), 1), _fact(Decimal("40"), 2), _fact(Decimal("41"), 3)],
    )
    first, _, third = await facts_store.load(conn, [1])
    await facts_store.decide(conn, [first["id"]], "accepted", "rule:kpi-accept")
    await facts_store.decide(conn, [third["id"]], "rejected", "reader", "part")
    deleted = await facts_store.delete_undecided(
        conn, [1], ["release"], date(2026, 1, 1), date(2026, 12, 31)
    )
    assert deleted == 1
    kept = {r["value"]: r["status"] for r in await facts_store.load(conn, [1])}
    assert kept == {37: "accepted", 41: "rejected"}


@pytest.mark.asyncio
async def test_a_company_s_decision_cannot_reach_another_s_fact(conn):
    await facts_store.insert(conn, [_fact(Decimal("37"))])
    (row,) = await facts_store.load(conn, [1])
    assert (
        await facts_store.decide(conn, [row["id"]], "accepted", "reader", company_id=2)
        == 0
    )


@pytest.mark.asyncio
async def test_a_rule_never_replaces_a_reader_s_decision(conn):
    await facts_store.insert(conn, [_fact(Decimal("37"))])
    (row,) = await facts_store.load(conn, [1])
    await facts_store.decide(conn, [row["id"]], "rejected", "reader", "part")
    # A rule run that read the fact as proposed before the reader decided.
    assert (
        await facts_store.decide(conn, [row["id"]], "accepted", "rule:kpi-accept") == 0
    )
    decision = await conn.fetchrow(
        "SELECT status, decided_by FROM review.kpi_fact_decisions"
    )
    assert tuple(decision) == ("rejected", "reader")


@pytest.mark.asyncio
async def test_a_rerun_leaves_facts_outside_its_scope(conn):
    other_doc = "https://example.com/call.htm"
    await conn.execute(
        "INSERT INTO docs.source_documents (company_id, url, sha256, size, "
        "content_type, document_type, source, published_date) VALUES "
        "(1, $1, 'b', 1, 'html', 'transcript', 'ir', '2026-02-04')",
        other_doc,
    )
    await facts_store.insert(
        conn,
        [
            _fact(Decimal("37"), 1),  # in scope
            _fact(Decimal("38"), 2, url=other_doc),  # another document type
            {**_fact(Decimal("39"), 3), "kpi": "trips"},  # another KPI
            _fact(Decimal("40"), 4, method="pattern"),  # not the model's
            {**_fact(Decimal("41"), 1), "issued_date": "2025-02-04"},  # earlier
        ],
    )
    deleted = await facts_store.delete_undecided(
        conn,
        [1],
        ["release"],
        date(2026, 1, 1),
        date(2026, 12, 31),
        ["gross_bookings"],
    )
    assert deleted == 1
    left = sorted(r["value"] for r in await facts_store.load(conn, [1]))
    assert left == [38, 39, 40, 41]
