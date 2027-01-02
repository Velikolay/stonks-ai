"""Entities' identifiers: the SEC's listings and pinned LEIs' names stored."""

from datetime import date

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from filings.entities import identifiers
from filings.entities.gleif import LeiRecord
from filings.entities.listed import Listing
from filings.scripts.entities import store_leis, store_listings

TODAY = date(2027, 1, 1)


def _seed(engine: Engine) -> None:
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO core.companies (id, name) VALUES (2, 'Alphabet')")
        )
        conn.execute(
            text(
                "INSERT INTO core.filing_entities (id, registry, number, status, company_id) "
                "VALUES (1, 'SEC', '1652044', 'active', 2)"
            )
        )
        for key, lei in (
            ("openai", "TESTLEI0000000000042"),
            ("foxconn", "TESTLEI0000000000077"),
        ):
            conn.execute(
                text(
                    "INSERT INTO config.entities (company_id, key, name, kind, lei) "
                    "VALUES (0, :key, :key, 'company', :lei)"
                ),
                {"key": key, "lei": lei},
            )


def _stored(engine: Engine, source: str) -> list[tuple]:
    with engine.connect() as conn:
        return [
            tuple(r)
            for r in conn.execute(
                text(
                    "SELECT entity, scheme, value, company_id FROM core.entity_identifiers "
                    "WHERE source = :source ORDER BY 1, 2, 3"
                ),
                {"source": source},
            )
        ]


@pytest.mark.asyncio
async def test_listings_replace_the_source_and_name_the_onboarded_company(
    db, test_engine
):
    _seed(test_engine)
    first = [
        Listing(1652044, "Alphabet Inc.", "GOOGL", "Nasdaq"),
        Listing(1652044, "Alphabet Inc.", "GOOG", "Nasdaq"),
        Listing(1018724, "AMAZON COM INC", "AMZN", "Nasdaq"),
    ]
    assert await store_listings(db, lambda: first, TODAY) == 5
    assert _stored(test_engine, identifiers.SEC_TICKERS) == [
        ("cik:1018724", "name", "AMAZON COM INC", None),
        ("cik:1018724", "ticker", "AMZN", None),
        ("cik:1652044", "name", "Alphabet Inc.", 2),
        ("cik:1652044", "ticker", "GOOG", 2),
        ("cik:1652044", "ticker", "GOOGL", 2),
    ]
    # A listing gone from the list loses its rows.
    assert await store_listings(db, lambda: first[:1], TODAY) == 2
    assert _stored(test_engine, identifiers.SEC_TICKERS) == [
        ("cik:1652044", "name", "Alphabet Inc.", 2),
        ("cik:1652044", "ticker", "GOOGL", 2),
    ]


def _record(lei: str) -> LeiRecord:
    names = {
        "TESTLEI0000000000042": ("OpenAI Global, LLC", ("OpenAI",)),
        "TESTLEI0000000000077": ("Hon Hai Precision Industry Co., Ltd.", ("Foxconn",)),
    }[lei]
    return LeiRecord(lei=lei, legal_name=names[0], other_names=names[1])


@pytest.mark.asyncio
async def test_a_failed_lei_keeps_its_rows_and_the_others_are_replaced(db, test_engine):
    _seed(test_engine)
    written, failures = await store_leis(db, _record, TODAY)
    assert (written, failures) == (6, [])
    assert [r[:3] for r in _stored(test_engine, identifiers.GLEIF)] == [
        ("foxconn", "lei", "TESTLEI0000000000077"),
        ("foxconn", "name", "Foxconn"),
        ("foxconn", "name", "Hon Hai Precision Industry Co., Ltd."),
        ("openai", "lei", "TESTLEI0000000000042"),
        ("openai", "name", "OpenAI"),
        ("openai", "name", "OpenAI Global, LLC"),
    ]

    def openai_fails(lei: str) -> LeiRecord:
        if lei == "TESTLEI0000000000042":
            raise RuntimeError("503")
        return LeiRecord(lei=lei, legal_name="Hon Hai Precision Industry Co., Ltd.")

    written, failures = await store_leis(db, openai_fails, TODAY)
    assert written == 2
    assert failures == ["entity openai, LEI TESTLEI0000000000042: 503"]
    assert [r[:3] for r in _stored(test_engine, identifiers.GLEIF)] == [
        ("foxconn", "lei", "TESTLEI0000000000077"),
        ("foxconn", "name", "Hon Hai Precision Industry Co., Ltd."),
        ("openai", "lei", "TESTLEI0000000000042"),
        ("openai", "name", "OpenAI"),
        ("openai", "name", "OpenAI Global, LLC"),
    ]

    # Once every pinned LEI is read, an LEI no longer pinned loses its rows.
    with test_engine.begin() as conn:
        conn.execute(text("DELETE FROM config.entities WHERE key = 'openai'"))
    assert await store_leis(db, _record, TODAY) == (3, [])
    assert {r[0] for r in _stored(test_engine, identifiers.GLEIF)} == {"foxconn"}


@pytest.mark.asyncio
async def test_the_links_eval_s_index_reads_filed_data_alone(
    db, test_engine, test_db_url
):
    """The golden links were labelled against filed data alone, so the
    eval's index leaves out the rows the linker's accepted links exported
    (entities.csv, entity-aliases.csv) and GLEIF's names of pinned
    entities, which would answer its own questions."""
    import asyncpg

    from filings.graph.resolve import resolve
    from filings.scripts.graph_propose import name_index

    _seed(test_engine)
    await store_listings(
        db,
        lambda: [Listing(909832, "COSTCO WHOLESALE CORP /NEW", "COST", "Nasdaq")],
        TODAY,
    )
    await store_leis(db, _record, TODAY)
    with test_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO config.entity_aliases (company_id, name, entity, member, "
                "from_year) VALUES (2, 'Costco', 'cik:909832', '', 0)"
            )
        )
    conn = await asyncpg.connect(test_db_url)
    try:
        curated = await name_index(conn, 2)
        filed = await name_index(conn, 2, curated=False)
    finally:
        await conn.close()
    assert resolve(curated, 2, "Costco") == ("cik:909832", "alias")
    assert resolve(curated, 2, "Foxconn")[0] == "foxconn"
    assert resolve(filed, 2, "Costco") == ("", "")
    assert resolve(filed, 2, "Foxconn") == ("", "")
    assert resolve(filed, 2, "Costco Wholesale Corporation")[0] == "cik:909832"
