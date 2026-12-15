"""The figures read from prose that the KPI stages use.

Two tables feed them. ``kpi_prose_facts`` holds what the model read, and
the loader hands the refresh only the facts a reader or a rule accepted
(``ACCEPTED`` in :mod:`filings.core.schemas`). ``kpi_manual_facts`` holds figures
entered by hand or read by a one-off pattern, loaded from
``migrations/data/kpi-manual-facts.csv``; each is used as entered.
"""

from __future__ import annotations

import polars as pl

from filings.core.inputs import CompanyData
from filings.kpis.stages.members import (
    on_own_segments,
    on_statement_names,
    statement_names,
)


def accepted_facts(data: CompanyData) -> pl.DataFrame:
    """The company's accepted prose facts and its manual facts, as one frame.

    A manual fact's id is negated, so it never meets a prose fact's id in
    the ids the stages derive from them. A member is read under the
    statements' name (:mod:`.members`).
    """
    prose = data.table("kpi_prose_facts")
    manual = data.table("kpi_manual_facts").with_columns(-pl.col("id"))
    facts = pl.concat([prose, manual.select(prose.columns)]).filter(
        pl.col("company_id") == data.company_id
    )
    return on_own_segments(on_statement_names(facts, statement_names(data)), data)
