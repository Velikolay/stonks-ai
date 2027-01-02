"""The entity linker's proposals and their decisions: a proposal is written
once, a decision follows its key, a rule decides only what nobody has, a
re-run replaces only what nobody decided, and an accepted link is exported
to the alias and entity files."""

import asyncpg
import pytest
from sqlalchemy import text

from filings.entities.gleif import LeiRecord
from filings.graph import link, links_store
from filings.graph.link import Candidate, Unmatched
from filings.scripts import graph_link

WALMART, TARGET = "cik:104169", "cik:27419"


def _unmatched(name, company_id=17):
    return Unmatched(
        company_id=company_id,
        company="Costco Wholesale Corporation",
        predicate="competes_with",
        name=name,
        fiscal_year=2025,
        quote=f"We compete with {name}.",
        source_url="https://example.com/10k#business",
    )


def _proposal(name, candidates, choice, company_id=17):
    return link.proposal(
        _unmatched(name, company_id),
        candidates,
        {"choice": choice, "is_company": True},
        "llm:m:1",
    )


TARGETS = [
    Candidate(TARGET, "TARGET CORP", link.SEC, "CIK 27419; SIC 5331", "key"),
    Candidate(
        "cik:1712189", "Target Hospitality Corp.", link.SEC, "CIK 1712189", "key"
    ),
]
SAMS = [
    Candidate(
        WALMART,
        "Sam's Club (Walmart Inc.)",
        link.LINE,
        "a segment",
        "line",
        "Sam's Club",
    )
]
BJS = [
    Candidate(
        "cik:1531152", "BJ's Wholesale Club Holdings, Inc.", link.SEC, "", "prefix"
    )
]


@pytest.fixture
async def conn(test_engine, test_db_url):
    with test_engine.begin() as sync:
        sync.execute(
            text("TRUNCATE review.entity_link_decisions, raw.entity_link_proposals")
        )
    connection = await asyncpg.connect(test_db_url)
    try:
        yield connection
    finally:
        await connection.close()


async def test_a_proposal_is_written_once_and_keeps_its_decision(conn):
    target = _proposal("Target", TARGETS, 1)
    rows = [link.proposal_row(p) for p in (target, _proposal("Sam's Club", SAMS, 1))]
    assert await links_store.insert(conn, rows) == 2
    # The same answer to the same name is the same proposal.
    assert (
        await links_store.insert(
            conn, [link.proposal_row(_proposal("TARGET", TARGETS, 1))]
        )
        == 0
    )
    stored = {r["name"]: r for r in await links_store.load(conn, [17])}
    assert stored["Sam's Club"]["member"] == "Sam's Club"
    assert stored["Sam's Club"]["candidates"][0]["source"] == "line"
    assert link.proposal_of(stored["Target"]) == target
    assert await links_store.asked(conn, [17]) == {(17, "target"), (17, "sam's club")}
    await links_store.decide(
        conn, [stored["Target"]["id"]], "rejected", "reader", "another entity"
    )
    # A run deletes only what nobody decided.
    assert await links_store.delete_undecided(conn, [17]) == 1
    left = await links_store.load(conn, [17])
    assert [(r["name"], r["status"], r["reason"]) for r in left] == [
        ("Target", "rejected", "another entity")
    ]
    # Another answer to the name is another proposal, decided apart.
    await links_store.insert(conn, [link.proposal_row(_proposal("Target", TARGETS, 2))])
    assert [r["status"] for r in await links_store.load(conn, [17])] == [
        "rejected",
        "proposed",
    ]
    assert [r["name"] for r in await links_store.load(conn, None, "proposed")] == [
        "Target"
    ]


async def test_a_rule_accepts_only_one_candidate_nobody_decided(conn):
    bjs = _proposal("BJ's", BJS, 1)
    target = _proposal("Target", TARGETS, 1)
    await links_store.insert(conn, [link.proposal_row(p) for p in (bjs, target)])
    assert await graph_link.accept_by_rule(conn, [bjs, target]) == 1
    stored = {r["name"]: r for r in await links_store.load(conn, [17])}
    assert (stored["BJ's"]["status"], stored["BJ's"]["decided_by"]) == (
        "accepted",
        graph_link.RULE,
    )
    assert stored["Target"]["status"] == "proposed"
    # A reader's rejection stays whatever the rule finds again.
    await links_store.decide(
        conn, [stored["BJ's"]["id"]], "rejected", "reader", "other"
    )
    assert await graph_link.accept_by_rule(conn, [bjs]) == 0
    assert (await links_store.load(conn, [17], "rejected"))[0]["name"] == "BJ's"
    # Reopened, it is proposed again; another company's ids are out of reach.
    assert (
        await links_store.decide(conn, [stored["BJ's"]["id"]], "proposed", "reader")
        == 1
    )
    assert (
        await links_store.decide(
            conn, [stored["BJ's"]["id"]], "accepted", "reader", company_id=15
        )
        == 0
    )


async def test_a_reader_s_choice_is_a_proposal_of_its_own_accepted_and_the_model_s_rejected(
    conn,
):
    target = _proposal("Target", TARGETS, 2)
    await links_store.insert(conn, [link.proposal_row(target)])
    [stored] = await links_store.load(conn, [17])
    # Another of its candidates.
    new_id = await links_store.choose(
        conn, stored["id"], link.proposal_key, TARGET, "TARGET CORP", company_id=17
    )
    rows = {r["id"]: r for r in await links_store.load(conn, [17])}
    assert (rows[stored["id"]]["status"], rows[stored["id"]]["reason"]) == (
        "rejected",
        "another entity",
    )
    chosen = rows[new_id]
    assert (
        chosen["entity"],
        chosen["status"],
        chosen["decided_by"],
        chosen["method"],
    ) == (TARGET, "accepted", "reader", "reader")
    assert chosen["candidates"] == rows[stored["id"]]["candidates"]
    assert link.proposal_of(chosen).picked.name == "TARGET CORP"
    # An entity the candidates lack joins them, so the export names it.
    other = await links_store.choose(
        conn,
        stored["id"],
        link.proposal_key,
        "cik:999",
        "TARGET HOLDINGS",
        company_id=17,
    )
    rows = {r["id"]: r for r in await links_store.load(conn, [17])}
    p = link.proposal_of(rows[other])
    assert (p.picked.name, p.picked.source) == ("TARGET HOLDINGS", "reader")
    # One link a name: the earlier choice is rejected.
    assert rows[new_id]["status"] == "rejected"
    assert [r["entity"] for r in rows.values() if r["status"] == "accepted"] == [
        "cik:999"
    ]
    # Choosing a proposal's own answer accepts it again; another company's
    # is out of reach.
    again = await links_store.choose(
        conn, new_id, link.proposal_key, TARGET, "TARGET CORP", company_id=17
    )
    assert again == new_id
    accepted = [r["entity"] for r in await links_store.load(conn, [17], "accepted")]
    assert accepted == [TARGET]
    assert (
        await links_store.choose(
            conn, new_id, link.proposal_key, TARGET, "TARGET CORP", company_id=15
        )
        is None
    )


def test_accepted_links_become_aliases_and_entities_beside_what_the_files_hold(
    monkeypatch, tmp_path
):
    from filings.core import override_files

    monkeypatch.setattr(
        override_files, "path", lambda name, owner: tmp_path / str(owner) / name
    )
    target = _proposal("Target", TARGETS, 1)
    sams = _proposal("Sam's Club", SAMS, 1)
    bjs = _proposal("BJ's", BJS, 1)
    openai = _proposal(
        "OpenAI",
        [
            Candidate(
                "lei:TESTLEI0000000000042",
                "OpenAI Group PBC",
                link.GLEIF,
                "US",
                "gleif",
            )
        ],
        1,
    )
    again = _proposal(
        "OpenAI Group",
        [
            Candidate(
                "lei:TESTLEI0000000000042",
                "OpenAI Group PBC",
                link.GLEIF,
                "US",
                "gleif",
            )
        ],
        1,
    )
    held = _proposal("Kroger", [Candidate("cik:56873", "KROGER CO", link.SEC)], 1)
    files = {
        0: (
            ["company_id", "name", "entity", "member", "from_year", "to_year", "note"],
            [dict(company_id="0", name="Kroger", entity="cik:56873", from_year="")],
        ),
        17: ([], []),
    }
    out = graph_link.export_rows(
        [target, sams, bjs, openai, again, held],
        {bjs.key: graph_link.RULE},
        files,
        [],
        lambda lei: LeiRecord(lei, "OpenAI Group PBC", (), "US", "ACTIVE"),
    )
    assert out.kept == 1
    own = tmp_path / "17" / "entity-aliases.csv"
    shared = tmp_path / "0" / "entity-aliases.csv"
    assert [(r["name"], r["entity"], r["member"]) for r in out.aliases[own]] == [
        ("Sam's Club", WALMART, "Sam's Club"),
        ("Target", TARGET, ""),
    ]
    assert [(r["name"], r["entity"]) for r in out.aliases[shared]] == [
        ("BJ's", "cik:1531152"),
        ("OpenAI Group", "openai"),
    ]
    assert "rule:one-candidate" in out.aliases[shared][0]["note"]
    assert [(e["key"], e["lei"], e["country"]) for e in out.entities] == [
        ("openai", "TESTLEI0000000000042", "US")
    ]

    # A second export, beside the rows the first one wrote, adds nothing: the
    # pinned entity bears "OpenAI" as printed, so no alias is written for it.
    for path, rows in out.aliases.items():
        files[int(path.parent.name)][1].extend(rows)
    second = graph_link.export_rows(
        [target, sams, bjs, openai, again, held],
        {bjs.key: graph_link.RULE},
        files,
        out.entities,
        lambda lei: LeiRecord(lei, "OpenAI Group PBC", (), "US", "ACTIVE"),
    )
    assert second.aliases == {} and second.entities == []
    assert second.kept == 6
