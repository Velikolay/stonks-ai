"""Diagnostic 17 applies the KPI mapping patterns as the refresh does.

The refresh matches ``kpi-mappings.csv`` patterns with Python's ``re``
(``row_pattern`` the whole label, ``path_pattern`` and ``column_pattern``
anywhere, ignoring case: ``stages/kpis/normalized.py``). ``17_kpis.sql``
repeats the match in Postgres, where ``\\b`` is a backspace and ``\\y`` the
word boundary, so it translates every pattern first. Each pattern of the CSV
is run on both engines over the same labels and headers, and must agree.
"""

import asyncio
import csv
import re

import asyncpg

from filings.refresh.io import db
from filings.refresh.parity.snapshot import DIAGNOSTICS_DIR
from filings.scripts.seed_overrides import KPI_MAPPINGS_CSV

#: The translation 17 applies, as written there.
TRANSLATE = "regexp_replace({}, '\\\\b', '\\\\y', 'g')"

ROW_LABELS = [
    "Total revenues",
    "Revenues",
    "Paid memberships at end of period",
    "Paid net additions",
    "Diluted EPS",
    "Diluted earnings per share",
    "Net income (loss)",
    "Operating income",
    "Operating margin",
    "Revenue growth (%)",
    "Domestic streaming",
    "Total (Including DVD)",
    "Q4 2015",
    "Free cash flow",
    "Cards (millions)",
    "Total Volume",
]
HEADERS = [
    "Three Months Ended September 30, 2026 | Diluted earnings per share",
    "Q3'26 | Diluted EPS",
    "Q3 | Operating income",
    "HQ3 | Operating income",
    "FY2026 | Operating income | GAAP",
    "FYI | Operating income",
    "Fiscal 2025 | Operating margin",
    "Year Ended December 31, 2025 | Net income attributable to Visa Inc. |",
    "Twelve Months Ended | Total operating expenses",
    "Quarter | Effective income tax rate",
    "Visa Inc. | Total volume ($ billions)",
    "Credit | Payments volume",
    "Debit | Cards",
    "2024 | MIS |",
    "2024 | Moody's Analytics",
    "As adjusted | Diluted Earnings per Share",
    "",
]


def _patterns() -> list[tuple[str, str]]:
    with open(KPI_MAPPINGS_CSV, encoding="utf-8", newline="") as f:
        rows = list(csv.DictReader(f))
    return sorted(
        {
            (column, row[column])
            for row in rows
            for column in ("row_pattern", "path_pattern", "column_pattern")
            if row.get(column)
        }
    )


def _python(column: str, pattern: str, text: str) -> bool:
    compiled = re.compile(pattern, re.IGNORECASE)
    if column == "row_pattern":
        return compiled.fullmatch(text.strip()) is not None
    return compiled.search(text) is not None


async def _postgres(url: str, cases: list[tuple[str, str, str]]) -> list[bool]:
    sql = (
        "SELECT CASE WHEN c = 'row_pattern' "
        f"THEN btrim(t) ~* ('^(' || {TRANSLATE.format('p')} || ')$') "
        f"ELSE t ~* {TRANSLATE.format('p')} END "
        "FROM unnest($1::text[], $2::text[], $3::text[]) WITH ORDINALITY "
        "AS x(c, p, t, n) ORDER BY n"
    )
    conn = await asyncpg.connect(db.to_dsn(url))
    try:
        rows = await conn.fetch(
            sql, [c[0] for c in cases], [c[1] for c in cases], [c[2] for c in cases]
        )
        return [r[0] for r in rows]
    finally:
        await conn.close()


def test_17_translates_every_pattern_it_applies():
    text = (DIAGNOSTICS_DIR / "17_kpis.sql").read_text()
    for column in ("row_pattern", "path_pattern", "column_pattern"):
        applied = text.count(f"m.{column}")
        translated = text.count(TRANSLATE.format(f"m.{column}"))
        guarded = text.count(f"m.{column} IS NULL")
        assert applied == translated + guarded, column


def test_every_mapping_pattern_matches_alike_in_python_and_postgres(
    test_engine, test_db_url
):
    cases = [
        (column, pattern, text)
        for column, pattern in _patterns()
        for text in (ROW_LABELS if column == "row_pattern" else HEADERS)
    ]
    assert cases
    postgres = asyncio.run(_postgres(test_db_url, cases))
    differ = [case for case, pg in zip(cases, postgres) if _python(*case) != pg]
    assert differ == []
