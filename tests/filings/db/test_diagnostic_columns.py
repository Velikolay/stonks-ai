"""Every diagnostics section can be filtered to the companies asked for.

``make diagnose COMPANY_IDS=...`` filters a section on its ``company_id``
column; a section without one is printed for every company, which buries
the company's rows among other filers'. Each section is prepared against
the migrated test database, so a renamed table fails here too.
"""

import asyncio

import asyncpg

from filings.refresh.io import db
from filings.refresh.parity.snapshot import diagnostic_queries


async def _columns(url: str) -> dict:
    conn = await asyncpg.connect(db.to_dsn(url))
    try:
        found = {}
        for file, title, sql in diagnostic_queries():
            statement = await conn.prepare(f"SELECT * FROM ({sql}) q LIMIT 0")
            found[(file, title)] = [a.name for a in statement.get_attributes()]
        return found
    finally:
        await conn.close()


def test_every_section_prepares_and_has_a_company_id(test_engine, test_db_url):
    columns = asyncio.run(_columns(test_db_url))
    assert columns
    unscoped = [key for key, names in columns.items() if "company_id" not in names]
    assert unscoped == []
