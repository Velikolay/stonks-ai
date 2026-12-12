"""A load refuses to erase an override table edited since the last load.

``make overrides-load`` replaces each table with its CSV. The admin API can
edit the same tables, so each load records a hash of what it wrote in
``config.override_loads``; a table that no longer hashes to it was edited,
and the load refuses unless forced.
"""

import asyncio

import pytest
from sqlalchemy import text
from sqlalchemy.engine import Engine

from filings.scripts.seed_overrides import SeedError, seed

TABLE = "config.dimension_breakdown_overrides"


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
                "SELECT row_count FROM config.override_loads "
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
    """Revision 0003 was edited in place: a database at head may lack it."""
    with test_engine.begin() as conn:
        conn.execute(text("DROP TABLE config.override_loads"))
    _seed(test_db_url, dry_run=False)
    with test_engine.connect() as conn:
        assert (
            conn.execute(
                text("SELECT count(*) FROM config.override_loads")
            ).scalar_one()
            == 1
        )
