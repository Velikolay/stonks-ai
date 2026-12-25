"""The refresh's table registry matches the tables the migrations create.

A table's shape is written three times: the migration's DDL, the polars
schema in ``filings/core/schemas.py`` and, for some, a Pydantic model.
The refresh loads and writes through the polars schema, so a column the
migration renames or retypes must fail here rather than at the next
``COPY``.
"""

import polars as pl
from sqlalchemy import text
from sqlalchemy.engine import Engine

from filings.core.schemas import TABLES

#: Postgres types each polars type reads and writes.
COMPATIBLE = {
    pl.Decimal: {"numeric"},
    # USER-DEFINED: an enum, such as financial_facts.period.
    pl.String: {"text", "character varying", "character", "USER-DEFINED"},
    pl.Int32: {"integer", "smallint"},
    pl.Int64: {"bigint"},
    pl.Boolean: {"boolean"},
    pl.Date: {"date"},
    pl.Datetime: {"timestamp without time zone", "timestamp with time zone"},
    pl.Float64: {"double precision"},
    pl.List: {"ARRAY"},
}


def test_every_registered_column_exists_with_a_compatible_type(test_engine: Engine):
    problems = []
    with test_engine.connect() as conn:
        for table in TABLES.values():
            columns = dict(
                conn.execute(
                    text(
                        "SELECT column_name, data_type FROM information_schema.columns"
                        " WHERE table_schema = :schema AND table_name = :name"
                    ),
                    {"schema": table.schema_name, "name": table.name},
                ).all()
            )
            if not columns:
                problems.append(f"{table.qualified}: no such table")
                continue
            for name, dtype in table.schema.items():
                if name not in columns:
                    problems.append(f"{table.qualified}.{name}: no such column")
                elif columns[name] not in COMPATIBLE[dtype.base_type()]:
                    problems.append(
                        f"{table.qualified}.{name}: registry {dtype},"
                        f" database {columns[name]}"
                    )
    assert not problems, "\n".join(problems)
