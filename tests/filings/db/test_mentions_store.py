"""Relationship mentions and their decisions: a mention is written once, a
decision follows its key, a rule decides only what nobody has, and a re-run
replaces only what nobody decided."""

import asyncpg
import pytest
from sqlalchemy import text

from filings.graph import mentions_store


def _mention(
    name, method="llm:m:1", url="https://example.com/10k.htm#business", quote=None
):
    return {
        "company_id": 1,
        "predicate": "competes_with",
        "subject": "",
        "object": name,
        "ticker": "",
        "detail": "",
        "source_url": url,
        "document_type": "business",
        "published_date": "2026-02-04",
        "fiscal_year": 2025,
        "quote": quote or f"We compete with {name}.",
        "method": method,
    }


@pytest.fixture
async def conn(test_engine, test_db_url):
    with test_engine.begin() as sync:
        sync.execute(
            text("TRUNCATE review.relationship_decisions, raw.relationship_mentions")
        )
    connection = await asyncpg.connect(test_db_url)
    try:
        yield connection
    finally:
        await connection.close()


def test_a_mention_s_key_is_its_statement_and_document_not_its_quote():
    a = mentions_store.mention_key(_mention("Intel"))
    assert a == mentions_store.mention_key(_mention("Intel", quote="Intel competes."))
    assert a != mentions_store.mention_key(
        _mention("Intel", url="https://example.com/b")
    )


async def test_a_mention_is_written_once_and_keeps_its_decision(conn):
    assert await mentions_store.insert(conn, [_mention("Intel"), _mention("AMD")]) == 2
    assert await mentions_store.insert(conn, [_mention("Intel", quote="Again.")]) == 0
    rows = await mentions_store.load(conn, [1])
    intel = next(r for r in rows if r["object"] == "Intel")
    assert (
        await mentions_store.decide(
            conn, [intel["id"]], "rejected", "reader", "not a competitor"
        )
        == 1
    )
    # A run deletes only what nobody decided, then writes it anew.
    assert await mentions_store.delete_undecided(conn, [1], ["competes_with"]) == 1
    await mentions_store.insert(conn, [_mention("Intel"), _mention("AMD")])
    rows = {r["object"]: r for r in await mentions_store.load(conn, [1])}
    assert (
        rows["Intel"]["status"] == "rejected"
        and rows["Intel"]["reason"] == "not a competitor"
    )
    assert rows["AMD"]["status"] == "proposed"


async def test_a_rule_accepts_only_what_nobody_decided(conn):
    await mentions_store.insert(
        conn,
        [
            _mention("Intel", method="rule:peer-group"),
            _mention("Cisco", method="rule:peer-group"),
        ],
    )
    rows = {r["object"]: r for r in await mentions_store.load(conn, [1])}
    await mentions_store.decide(
        conn, [rows["Intel"]["id"]], "rejected", "reader", "other"
    )
    assert await mentions_store.accept_by_rule(conn, [1], "rule:peer-group") == 1
    rows = {r["object"]: r for r in await mentions_store.load(conn, [1])}
    assert rows["Intel"]["status"] == "rejected"
    assert rows["Cisco"]["status"] == "accepted"
    assert rows["Cisco"]["decided_by"] == "rule:peer-group"
    # Reopened, the mention is proposed again.
    await mentions_store.decide(conn, [rows["Intel"]["id"]], "proposed", "reader")
    rows = {r["object"]: r for r in await mentions_store.load(conn, [1])}
    assert rows["Intel"]["status"] == "proposed"


async def test_the_review_lists_by_status_and_decides_one_company_s_mentions_only(
    conn, db
):
    other = {**_mention("Intel"), "company_id": 2}
    await mentions_store.insert(conn, [_mention("Intel"), _mention("AMD"), other])
    rows = await db.relationship_review.mentions(1)
    assert [r["object"] for r in rows] == ["Intel", "AMD"]
    intel, amd = rows
    [theirs] = await mentions_store.load(conn, [2])
    # Another company's id is out of reach.
    assert (
        await db.relationship_review.decide(1, [amd["id"], theirs["id"]], "accepted")
        == 1
    )
    assert [
        r["object"] for r in await db.relationship_review.mentions(1, "accepted")
    ] == ["AMD"]
    assert [
        r["object"] for r in await db.relationship_review.mentions(1, "proposed")
    ] == ["Intel"]
    assert (await mentions_store.load(conn, [2]))[0]["status"] == "proposed"


async def test_a_rule_settles_only_its_own_decisions_in_the_documents_it_read(conn):
    rule = "rule:peer-group"
    proxy = "https://example.com/proxy-2025.htm"
    other = "https://example.com/proxy-2024.htm"
    heading = _mention("Peer Group Companies", method=rule, url=proxy)
    cisco = _mention("Cisco", method=rule, url=proxy)
    intel = _mention("Intel", method=rule, url=proxy)
    older = _mention("IBM", method=rule, url=other)
    await mentions_store.insert(conn, [heading, cisco, intel, older])
    assert await mentions_store.accept_by_rule(conn, [1], rule) == 4
    rows = {r["object"]: r for r in await mentions_store.load(conn, [1])}
    # A reader's rejection of Intel is theirs to keep.
    await mentions_store.decide(
        conn, [rows["Intel"]["id"]], "rejected", "reader", "other"
    )

    # Read again, the proxy gives Cisco alone: the heading the rule accepted
    # is withdrawn; IBM, in a proxy not read, and Intel stay as they were.
    key = mentions_store.mention_key
    assert await mentions_store.settle_by_rule(
        conn, 1, rule, [proxy], [key(cisco)]
    ) == (1, 0)
    rows = {r["object"]: r for r in await mentions_store.load(conn, [1])}
    assert rows["Peer Group Companies"]["status"] == "rejected"
    assert rows["Peer Group Companies"]["reason"] == mentions_store.NOT_READ
    assert rows["Peer Group Companies"]["decided_by"] == rule
    assert rows["Cisco"]["status"] == "accepted"
    assert rows["IBM"]["status"] == "accepted"
    assert (rows["Intel"]["status"], rows["Intel"]["decided_by"]) == (
        "rejected",
        "reader",
    )

    # Read again as before, the rule accepts what it withdrew, and nothing
    # a reader decided.
    read = [key(heading), key(cisco), key(intel)]
    assert await mentions_store.settle_by_rule(conn, 1, rule, [proxy], read) == (0, 1)
    rows = {r["object"]: r for r in await mentions_store.load(conn, [1])}
    assert (
        rows["Peer Group Companies"]["status"],
        rows["Peer Group Companies"]["reason"],
    ) == (
        "accepted",
        "",
    )
    assert rows["Intel"]["status"] == "rejected"
