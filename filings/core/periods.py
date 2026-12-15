"""A company's fiscal calendar from the ``filings`` rows its refresh loads."""

from __future__ import annotations

from typing import Optional

import polars as pl

from filings.fiscal_periods import PERIODIC_FORMS, FilingPeriod, FiscalCalendar


def calendar_of(filings: pl.DataFrame) -> Optional[FiscalCalendar]:
    """The company's fiscal calendar from its ``filings`` rows.

    Periodic reports only, and no prior filing (a negative id). Shells are
    left out when ``filings`` loads (``scope`` of its table).
    """
    rows = filings.filter(
        pl.col("form_type").is_in(PERIODIC_FORMS) & (pl.col("id") > 0)
    ).select("id", "form_type", "fiscal_period_end", "fiscal_year", "fiscal_quarter")
    return FiscalCalendar.of(FilingPeriod(*r) for r in rows.iter_rows())
