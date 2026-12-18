"""A load refuses to erase override rows edited since the last load.

``make overrides-load`` replaces each table with its CSVs, whole or one
company's rows (``COMPANY_IDS=``). The admin API can edit the same tables,
so each load records a hash per table and company of what it wrote in
``config.override_loads``; a company whose rows no longer hash to it was
edited, and its load refuses unless forced. Another company's load goes on.
"""

import asyncio

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from filings.scripts.seed_overrides import SeedError, seed

TABLE = "config.dimension_breakdown_overrides"


@pytest.fixture(autouse=True)
def no_recorded_loads(test_engine: Engine):
    """Each test starts with no hashes: the cleanup between tests empties
    the override tables, which a hash an earlier test recorded would read
    as an edit."""
    with test_engine.begin() as conn:
        conn.execute(text("DROP TABLE IF EXISTS config.override_loads"))


def _seed(url: str, **kwargs) -> None:
    asyncio.run(seed(["breakdowns"], database_url=url, **kwargs))


def _edit(engine: Engine) -> None:
    """A row the admin API could have added, which no CSV holds."""
    with engine.begin() as conn:
        conn.execute(
            text(
                f"INSERT INTO {TABLE} (company_id, normalized_label, axis, "
                "parent_member, members) VALUES (0, 'Edited', 'Product', '', "
                "ARRAY['A', 'B'])"
            )
        )


def _edited_rows(engine: Engine) -> int:
    with engine.connect() as conn:
        return conn.execute(
            text(f"SELECT count(*) FROM {TABLE} WHERE normalized_label = 'Edited'")
        ).scalar_one()


def test_a_load_records_the_hash_and_a_second_load_is_allowed(
    test_engine: Engine, test_db_url: str
):
    _seed(test_db_url, dry_run=False)
    _seed(test_db_url, dry_run=False)
    with test_engine.connect() as conn:
        recorded = conn.execute(
            text(
                "SELECT sum(row_count) FROM config.override_loads "
                "WHERE table_name = 'dimension_breakdown_overrides'"
            )
        ).scalar_one()
        stands = conn.execute(text(f"SELECT count(*) FROM {TABLE}")).scalar_one()
    assert recorded == stands


def test_a_table_edited_since_the_last_load_is_refused_unless_forced(
    test_engine: Engine, test_db_url: str
):
    _seed(test_db_url, dry_run=False)
    _edit(test_engine)

    with pytest.raises(SeedError, match="changed since the last load"):
        _seed(test_db_url, dry_run=False)
    assert _edited_rows(test_engine) == 1, "a refused load writes nothing"

    with pytest.raises(SeedError, match="would erase"):
        _seed(test_db_url, dry_run=True)
    assert _edited_rows(test_engine) == 1

    _seed(test_db_url, dry_run=False, force=True)
    assert _edited_rows(test_engine) == 0
    _seed(test_db_url, dry_run=False)


def test_a_database_migrated_before_the_table_gains_it_on_the_next_load(
    test_engine: Engine, test_db_url: str
):
    """Revision 0003 was edited in place: a database at head may lack it
    (the fixture drops it)."""
    _seed(test_db_url, dry_run=False)
    with test_engine.connect() as conn:
        assert (
            conn.execute(
                text("SELECT count(*) FROM config.override_loads")
            ).scalar_one()
            >= 1
        )


def _companies(engine: Engine, *ids: int) -> None:
    with engine.begin() as conn:
        for company in ids:
            conn.execute(
                text(
                    "INSERT INTO core.companies (id, name) VALUES (:id, :name) "
                    "ON CONFLICT (id) DO NOTHING"
                ),
                {"id": company, "name": f"company {company}"},
            )


def _rows(engine: Engine, company: int) -> int:
    with engine.connect() as conn:
        return conn.execute(
            text(f"SELECT count(*) FROM {TABLE} WHERE company_id = :c"), {"c": company}
        ).scalar_one()


def _edit_company(engine: Engine, company: int) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                f"INSERT INTO {TABLE} (company_id, normalized_label, axis, "
                "parent_member, members) VALUES (:c, 'Edited', 'Product', '', "
                "ARRAY['A', 'B'])"
            ),
            {"c": company},
        )


def test_a_company_load_replaces_that_company_alone(
    test_engine: Engine, test_db_url: str
):
    """Alphabet (2) and NVIDIA (8) have breakdown overrides in the repo."""
    _companies(test_engine, 2, 8)
    _seed(test_db_url, dry_run=False)
    alphabet, nvidia = _rows(test_engine, 2), _rows(test_engine, 8)
    assert alphabet and nvidia

    _edit_company(test_engine, 8)
    _seed(test_db_url, dry_run=False, companies=[2])
    assert _rows(test_engine, 2) == alphabet
    assert _rows(test_engine, 8) == nvidia + 1, "another company's rows stay"

    with pytest.raises(SeedError, match=r"\(company 8\) changed since the last load"):
        _seed(test_db_url, dry_run=False, companies=[8])
    assert _rows(test_engine, 8) == nvidia + 1
    _seed(test_db_url, dry_run=False, companies=[8], force=True)
    assert _rows(test_engine, 8) == nvidia


def test_one_hash_for_the_whole_table_moves_to_one_per_company(
    test_engine: Engine, test_db_url: str
):
    """A database loaded before loads were per company keeps its check: the
    whole table's hash is compared once, then replaced by each company's."""
    _companies(test_engine, 2, 8)
    _seed(test_db_url, dry_run=False)
    with test_engine.begin() as conn:
        conn.execute(text("DROP TABLE config.override_loads"))
        conn.execute(
            text(
                "CREATE TABLE config.override_loads (table_name VARCHAR PRIMARY "
                "KEY, content_hash VARCHAR NOT NULL, row_count INTEGER NOT NULL, "
                "loaded_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)"
            )
        )
        conn.execute(
            text(
                "INSERT INTO config.override_loads VALUES "
                "('dimension_breakdown_overrides', 'stale', 0, now())"
            )
        )
    with pytest.raises(SeedError, match="dimension_breakdown_overrides changed"):
        _seed(test_db_url, dry_run=False, companies=[2])

    _seed(test_db_url, dry_run=False, companies=[2], force=True)
    with test_engine.connect() as conn:
        companies = conn.execute(
            text(
                "SELECT array_agg(company_id ORDER BY company_id) FROM "
                "config.override_loads WHERE table_name = "
                "'dimension_breakdown_overrides'"
            )
        ).scalar_one()
    assert -1 not in companies and {2, 8} <= set(companies)


def _last_value(engine: Engine, table: str) -> int:
    with engine.connect() as conn:
        return conn.execute(
            text(
                "SELECT pg_sequence_last_value("
                f"pg_get_serial_sequence('{table}', 'id')::regclass)"
            )
        ).scalar_one()


def _set_sequence(engine: Engine, table: str, value: int) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(f"SELECT setval(pg_get_serial_sequence('{table}', 'id'), {value})")
        )


def test_a_load_never_moves_an_id_sequence_back(test_engine: Engine, test_db_url: str):
    """A load of another company running at once has taken ids this one
    cannot see. A table whose CSV gives no ids takes them from the sequence
    and leaves it alone; one whose CSV gives ids only raises it."""
    _set_sequence(test_engine, TABLE, 9_000_000)
    _seed(test_db_url, dry_run=False)
    assert _last_value(test_engine, TABLE) == 9_000_000

    mappings = "config.kpi_mappings"
    _set_sequence(test_engine, mappings, 9_000_000)
    asyncio.run(
        seed(["kpi_mappings"], dry_run=False, database_url=test_db_url, companies=[0])
    )
    assert _last_value(test_engine, mappings) == 9_000_000
    _set_sequence(test_engine, mappings, 1)
    asyncio.run(
        seed(["kpi_mappings"], dry_run=False, database_url=test_db_url, companies=[0])
    )
    assert _last_value(test_engine, mappings) > 1, "raised past the CSV's ids"


def test_a_global_catalog_load_checks_every_companys_rows(
    test_engine: Engine, test_db_url: str
):
    """A load of the global catalog reads no company's files, so a KPI it
    drops that a company's loaded mapping names fails it."""
    _companies(test_engine, 2)
    with test_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO config.kpi_mappings (id, company_id, kpi, row_pattern) "
                "VALUES (299999, 2, 'no_such_kpi', 'revenue')"
            )
        )
    with pytest.raises(SeedError, match="company 2 names 'no_such_kpi'"):
        asyncio.run(
            seed(
                ["kpi_definitions"],
                dry_run=False,
                database_url=test_db_url,
                companies=[0],
            )
        )


def test_the_admin_api_does_not_wait_for_a_refresh(
    test_engine: Engine, test_db_url: str
):
    """A refresh holds the company's lock for minutes; a new fact override
    takes its id under the lock loads hold, not that one."""
    from sqlalchemy import MetaData
    from sqlalchemy.ext.asyncio import create_async_engine

    from filings.core.locks import COMPANY_LOCK
    from filings.db import _to_async_url
    from filings.db.financial_facts_overrides import (
        FinancialFactsOverridesOperationsAsync,
    )
    from filings.models.financial_facts_override import FinancialFactsOverrideCreate
    from filings.pg_schemas import Reflected, reflect

    _companies(test_engine, 2)

    async def create() -> int:
        engine = create_async_engine(_to_async_url(test_db_url))
        try:
            async with engine.connect() as conn:
                tables = await conn.run_sync(
                    lambda c: reflect(c, MetaData(), only=["financial_facts_overrides"])
                )
            ops = FinancialFactsOverridesOperationsAsync(engine, Reflected(tables))
            made = await asyncio.wait_for(
                ops.create(
                    FinancialFactsOverrideCreate(
                        company_id=2,
                        concept="us-gaap:Revenues",
                        statement="Income Statement",
                        to_concept="us-gaap:Revenues",
                    )
                ),
                timeout=10,
            )
            return made.id
        finally:
            await engine.dispose()

    with test_engine.connect() as refresh:
        refresh.execute(text("SELECT pg_advisory_lock(:ns, 2)"), {"ns": COMPANY_LOCK})
        try:
            assert asyncio.run(create()) == 200_000
        finally:
            refresh.execute(
                text("SELECT pg_advisory_unlock(:ns, 2)"), {"ns": COMPANY_LOCK}
            )


def test_two_loads_at_once_move_the_old_table_to_one_row_per_company(
    test_engine: Engine, test_db_url: str
):
    """The first loads after the change both find ``override_loads`` on its
    old shape; one reshapes it and the other finds it done."""
    _companies(test_engine, 2, 8)
    with test_engine.begin() as conn:
        conn.execute(
            text(
                "CREATE TABLE config.override_loads (table_name VARCHAR PRIMARY "
                "KEY, content_hash VARCHAR NOT NULL, row_count INTEGER NOT NULL, "
                "loaded_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)"
            )
        )

    async def both() -> None:
        await asyncio.gather(
            *(
                seed(
                    ["breakdowns"],
                    dry_run=False,
                    database_url=test_db_url,
                    companies=[c],
                )
                for c in (2, 8)
            )
        )

    asyncio.run(both())
    with test_engine.connect() as conn:
        companies = conn.execute(
            text(
                "SELECT array_agg(company_id ORDER BY company_id) FROM "
                "config.override_loads"
            )
        ).scalar_one()
    assert companies == [2, 8]
