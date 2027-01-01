"""Diagnostic 23's sections on mentions, as they read the test database:
an accepted name no rule resolves, an accepted mention no edge cites, and
the mentions no decision accepts or rejects yet."""

from sqlalchemy import text
from sqlalchemy.engine import Engine

from filings.refresh.parity.snapshot import diagnostic_queries


def _section(engine: Engine, title: str, columns: str) -> list[tuple]:
    sql = next(
        q
        for f, t, q in diagnostic_queries()
        if f == "23_graph.sql" and t.startswith(title)
    )
    with engine.connect() as conn:
        return [
            tuple(r) for r in conn.execute(text(f"SELECT {columns} FROM ({sql}) q"))
        ]


def _mention(
    key: str, object_: str, entity: str, subject: str = "", company=None
) -> dict:
    return {
        "company_id": 8,
        "mention_key": key,
        "predicate": "competes_with",
        "subject": subject,
        "object": object_,
        "ticker": "",
        "detail": "",
        "entity": entity,
        "resolved_by": "name" if entity else "",
        "entity_name": object_ if entity else "",
        "entity_company_id": company,
        "source_url": "https://www.sec.gov/10k.htm#business",
        "document_type": "business",
        "published_date": "2026-02-25",
        "fiscal_year": 2026,
        "quote": f"We compete with {object_}.",
        "method": "llm:m:1",
    }


def _insert(conn, table: str, rows: list[dict]) -> None:
    columns = list(rows[0])
    conn.execute(
        text(
            f"INSERT INTO {table} ({', '.join(columns)}) "
            f"VALUES ({', '.join(':' + c for c in columns)})"
        ),
        rows,
    )


def test_23_lists_unresolved_and_uncited_accepted_mentions_and_the_review_queue(
    test_engine,
):
    # The tables are empty: conftest's clean_tables truncates them.
    with test_engine.begin() as conn:
        _insert(
            conn,
            "derived.graph_mentions",
            [
                # Cited by an edge: no row.
                _mention("a", "Intel", "cik:50863"),
                # A name no rule resolves.
                _mention("b", "Huawei", ""),
                # Aliased to none, and the company itself: no edge, no row.
                _mention("c", "regional banks", "none"),
                _mention("d", "NVIDIA", "cik:1045810", company=8),
                # Resolved, with a subject the graph no longer names.
                _mention("e", "Cisco", "cik:858877", subject="Networking"),
            ],
        )
        _insert(
            conn,
            "derived.graph_edge_evidence",
            [
                {
                    "company_id": 8,
                    "edge_id": 1,
                    "mention_key": "a",
                    "source_url": "https://www.sec.gov/10k.htm#business",
                    "document_type": "business",
                    "published_date": "2026-02-25",
                    "fiscal_year": 2026,
                    "quote": "We compete with Intel.",
                    "method": "llm:m:1",
                }
            ],
        )
        raw = [
            {
                k: v
                for k, v in _mention(key, name, "").items()
                if k
                not in ("entity", "resolved_by", "entity_name", "entity_company_id")
            }
            for key, name in (("a", "Intel"), ("f", "Arm"), ("g", "Qualcomm"))
        ]
        _insert(conn, "raw.relationship_mentions", raw)
        _insert(
            conn,
            "review.relationship_decisions",
            [
                {
                    "mention_key": "a",
                    "company_id": 8,
                    "predicate": "competes_with",
                    "subject": "",
                    "object": "Intel",
                    "source_url": "https://www.sec.gov/10k.htm#business",
                    "status": "accepted",
                    "decided_by": "reader",
                }
            ],
        )

    assert _section(
        test_engine,
        "Accepted mentions whose name is no entity",
        "company_id, object, mentions",
    ) == [(8, "Huawei", 1)]
    assert _section(
        test_engine,
        "Accepted mentions that state no edge",
        "company_id, subject, object",
    ) == [(8, "Networking", "Cisco")]
    assert _section(
        test_engine, "Mentions awaiting review", "company_id, predicate, mentions"
    ) == [(8, "competes_with", 2)]
