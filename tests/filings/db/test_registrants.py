"""Registrants' profiles: storing them, and the graph refresh reading them."""

import asyncio
from dataclasses import replace
from datetime import date

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from filings.entities.submissions import Registrant, RegistrantName
from filings.refresh.parity.snapshot import diagnostic_queries
from filings.refresh.pipeline import RefreshFailure, RefreshReport
from filings.scripts import entities
from filings.scripts.entities import store_registrants

ALPHABET = Registrant(
    registry="SEC",
    number="1652044",
    name="Alphabet Inc.",
    entity_type="operating",
    sic="7370",
    sic_description="Services-Computer Programming, Data Processing, Etc.",
    state_of_incorporation="DE",
    fiscal_year_end="1231",
    category="Large accelerated filer",
    names=(
        RegistrantName("Alphabet Inc.", True),
        RegistrantName(
            "Google Holdings Inc.", False, date(2015, 7, 23), date(2015, 9, 1)
        ),
    ),
)
GOOGLE = Registrant(
    registry="SEC",
    number="1288776",
    name="GOOGLE INC.",
    sic="7370",
    names=(RegistrantName("GOOGLE INC.", True),),
)


def _seed(engine: Engine) -> None:
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO core.companies (id, name) VALUES (1, 'Alphabet')")
        )
        for entity, number in ((1, "1288776"), (2, "1652044"), (3, "99")):
            company = 1 if entity < 3 else 0
            conn.execute(
                text(
                    "INSERT INTO core.filing_entities (id, registry, number, status, company_id) "
                    "VALUES (:id, 'SEC', :number, 'active', :company)"
                ),
                {"id": entity, "number": number, "company": company},
            )
        for filing, entity, day, year in (
            (1, 1, "2015-02-01", 2014),
            (2, 2, "2016-02-11", 2015),
        ):
            conn.execute(
                text(
                    "INSERT INTO core.filings (id, company_id, filing_entity_id, registry, "
                    "number, form_type, filing_date, fiscal_period_end, fiscal_year, "
                    "fiscal_quarter) VALUES (:id, 1, :entity, 'SEC', :acc, '10-K', :day, "
                    ":end, :year, 4)"
                ),
                {
                    "id": filing,
                    "entity": entity,
                    "acc": f"acc-{filing}",
                    "day": day,
                    "end": f"{year}-12-31",
                    "year": year,
                },
            )


def _profile(r: Registrant) -> tuple[dict, list[dict]]:
    from dataclasses import asdict

    return (
        {k: v for k, v in asdict(r).items() if k != "names"},
        [asdict(n) for n in r.names],
    )


@pytest.mark.asyncio
async def test_a_profile_is_stored_once_and_a_change_is_reported(db, test_engine):
    _seed(test_engine)
    assert await db.registrants.filers([1]) == [
        (1, "SEC", "1288776"),
        (1, "SEC", "1652044"),
    ]
    assert len(await db.registrants.filers()) == 3

    profile, names = _profile(ALPHABET)
    assert await db.registrants.store(profile, names, date(2026, 12, 31))
    assert not await db.registrants.store(profile, names, date(2027, 1, 1))
    assert await db.registrants.store(
        {**profile, "sic": "7372"}, names, date(2027, 1, 2)
    )
    assert await db.registrants.store(
        {**profile, "sic": "7372"}, names[:1], date(2027, 1, 3)
    )
    with test_engine.connect() as conn:
        stored = conn.execute(
            text(
                "SELECT sic, fetched_on FROM core.registrants WHERE number = '1652044'"
            )
        ).one()
        kept = (
            conn.execute(
                text("SELECT name FROM core.registrant_names WHERE number = '1652044'")
            )
            .scalars()
            .all()
        )
    assert tuple(stored) == ("7372", date(2027, 1, 3))
    assert kept == ["Alphabet Inc."]


@pytest.mark.asyncio
async def test_one_failing_registrant_does_not_stop_the_others(db, test_engine):
    _seed(test_engine)

    def fetch(cik: int) -> Registrant:
        if cik == 1288776:
            raise RuntimeError("EDGAR said no")
        return ALPHABET

    changed, failures = await store_registrants(db, [1], fetch, date(2026, 12, 31))
    assert changed == {1}
    assert failures == ["company 1, SEC 1288776: EDGAR said no"]
    changed, failures = await store_registrants(
        db, [1], lambda cik: ALPHABET if cik == 1652044 else GOOGLE
    )
    assert changed == {1} and failures == []
    changed, _ = await store_registrants(
        db, [1], lambda cik: ALPHABET if cik == 1652044 else GOOGLE
    )
    assert changed == set()


def test_the_graph_refresh_reads_the_companys_registrants(
    test_db_url, test_engine, refresh
):
    _seed(test_engine)

    async def store() -> None:
        from filings.db import AsyncFilingsDatabase

        database = AsyncFilingsDatabase(test_db_url)
        await database.initialize()
        try:
            await store_registrants(
                database, [1], lambda cik: ALPHABET if cik == 1652044 else GOOGLE
            )
        finally:
            await database.aclose()

    asyncio.run(store())
    refresh(stages=["graph"])
    with test_engine.connect() as conn:
        company = conn.execute(
            text(
                "SELECT name, sic, first_year, last_year FROM derived.graph_nodes "
                "WHERE company_id = 1 AND kind = 'company'"
            )
        ).one()
        names = conn.execute(
            text(
                "SELECT name, source, valid_from, valid_to FROM derived.graph_names "
                "WHERE company_id = 1"
            )
        ).all()
    names = sorted(names, key=lambda n: n[0].casefold())
    assert tuple(company) == ("Alphabet", "7370", 2014, 2015)
    assert [tuple(n) for n in names] == [
        ("Alphabet", "company", None, None),
        ("Alphabet Inc.", "registrant", date(2016, 2, 11), None),
        ("Google Holdings Inc.", "former_name", date(2015, 7, 23), date(2015, 9, 1)),
        # A number no later filing used holds to its last filing.
        ("GOOGLE INC.", "registrant", date(2015, 2, 1), date(2015, 2, 1)),
    ]


def _offline(monkeypatch) -> None:
    """The run's two downloads (the SEC's listed issuers, GLEIF) as empty."""

    async def no_listings(database, *args, **kwargs):
        return 0

    async def no_leis(database, *args, **kwargs):
        return 0, []

    monkeypatch.setattr(entities, "store_listings", no_listings)
    monkeypatch.setattr(entities, "store_leis", no_leis)


def test_every_run_rebuilds_the_graph_of_every_company_it_covers(
    test_db_url, test_engine, monkeypatch
):
    # Profiles stored and their rebuild failed: the next run finds nothing
    # changed and still rebuilds, so the graph catches up.
    _seed(test_engine)
    calls: list[tuple[list[int], list[str]]] = []
    reports = [
        RefreshReport(failures=[RefreshFailure(1, "graph", "graph_nodes", "boom")]),
        RefreshReport(),
    ]

    async def unchanged(database, company_ids=None):
        return set(), []

    async def refresh(company_ids, database_url, stages):
        calls.append((list(company_ids), list(stages)))
        return reports.pop(0)

    _offline(monkeypatch)
    monkeypatch.setattr(entities, "store_registrants", unchanged)
    monkeypatch.setattr(entities, "refresh_companies", refresh)
    assert asyncio.run(entities.ingest(test_db_url, [1], refresh=True)) == 1
    assert asyncio.run(entities.ingest(test_db_url, [1], refresh=True)) == 0
    assert calls == [([1], ["graph"]), ([1], ["graph"])]
    assert asyncio.run(entities.ingest(test_db_url, [1], refresh=False)) == 0
    assert len(calls) == 2


def test_a_failed_download_is_reported_and_the_graph_still_rebuilt(
    test_db_url, test_engine, monkeypatch
):
    _seed(test_engine)
    calls: list[list[int]] = []

    async def unchanged(database, company_ids=None):
        return set(), []

    async def unreachable(database, *args, **kwargs):
        raise ConnectionError("sec.gov unreachable")

    async def refresh(company_ids, database_url, stages):
        calls.append(list(company_ids))
        return RefreshReport()

    _offline(monkeypatch)
    monkeypatch.setattr(entities, "store_registrants", unchanged)
    monkeypatch.setattr(entities, "store_listings", unreachable)
    monkeypatch.setattr(entities, "refresh_companies", refresh)
    assert asyncio.run(entities.ingest(test_db_url, [1], refresh=True)) == 1
    assert calls == [[1]]


def _store(url: str, *profiles: Registrant) -> None:
    """Store ``profiles`` as company 1's filers' (by number)."""
    from filings.db import AsyncFilingsDatabase

    by_number = {int(p.number): p for p in profiles}

    async def store() -> None:
        database = AsyncFilingsDatabase(url)
        await database.initialize()
        try:
            await store_registrants(database, [1], by_number.__getitem__)
        finally:
            await database.aclose()

    asyncio.run(store())


def _off_their_profile(engine: Engine) -> list[tuple]:
    """Diagnostic 23's first section, as it reads the test database."""
    sql = next(
        q
        for f, title, q in diagnostic_queries()
        if f == "23_graph.sql" and title.startswith("Companies with filings")
    )
    with engine.connect() as conn:
        rows = conn.execute(
            text(f"SELECT company_id, sic, profile_sic, profile_name FROM ({sql}) q")
        )
        return [tuple(r) for r in rows]


def test_23_lists_a_graph_off_its_stored_profile_until_it_is_rebuilt(
    test_db_url, test_engine, refresh
):
    _seed(test_engine)
    _store(test_db_url, ALPHABET, GOOGLE)
    refresh(stages=["graph"])
    assert _off_their_profile(test_engine) == []
    # A new current name of the latest filing's number, stored and not built.
    renamed = replace(
        ALPHABET,
        name="Alphabet Holdings Inc.",
        names=(RegistrantName("Alphabet Holdings Inc.", True), *ALPHABET.names[1:]),
    )
    _store(test_db_url, renamed, GOOGLE)
    assert _off_their_profile(test_engine) == [
        (1, "7370", "7370", "Alphabet Holdings Inc.")
    ]
    refresh(stages=["graph"])
    assert _off_their_profile(test_engine) == []
    # A new SIC code likewise.
    _store(test_db_url, replace(renamed, sic="7372"), GOOGLE)
    assert _off_their_profile(test_engine) == [
        (1, "7370", "7372", "Alphabet Holdings Inc.")
    ]
    refresh(stages=["graph"])
    assert _off_their_profile(test_engine) == []
