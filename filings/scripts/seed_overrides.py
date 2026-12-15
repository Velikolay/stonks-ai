"""Sync the normalization override CSVs in ``migrations/data`` into the database.

The CSVs are the source of truth: each table is replaced with the contents of
its CSV, so removing a row from a CSV removes it from the database. This makes
the edit-override / refresh loop repeatable without a full ``make db-reset``.

Usage:
    python -m filings.scripts.seed_overrides
        [--tables concept,dimension,facts,breakdowns,rewrites,
                  kpi_definitions,kpi_mappings,kpi_manual_facts,stock_split_overrides]
        [--dry-run | --validate-only] [--force]

Every CSV is read whole before anything is written, and checked across its
rows and against the others (:func:`validate`): a duplicate key, a parent
concept no row declares, a KPI the catalog lacks or a company id that
``company-ids.csv`` does not pin is refused, with the file and row named.
``--validate-only`` stops there and needs no database (CI runs it).
``--dry-run`` performs the load in a transaction, reports what it would add
and remove per table, and rolls it back, so a constraint the database
enforces fails there too.

Each load records a hash of every table it wrote in ``config.override_loads``.
A table whose rows no longer hash to it was edited since, through the admin
API or by hand, and a load would erase that edit: the load lists the rows it
would remove and refuses unless ``--force`` is given, and a dry run reports
the drift and exits non-zero. Export the edits to the CSV first
(``GET /admin/*/export``).

The figures the model reads from prose are not here: they live in
``raw.kpi_prose_facts`` and their decisions in ``review`` (see
:mod:`filings.kpis.facts_store`). ``kpi-manual-facts.csv`` holds the figures
entered by hand or read by a one-off pattern, which no run regenerates.
"""

import argparse
import asyncio
import csv
import hashlib
import io
import logging
import os
import re
import sys
from collections import Counter
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import AbstractSet, Callable, Dict, List, Optional, Sequence, Set

from dotenv import load_dotenv
from sqlalchemy import MetaData, Table, select
from sqlalchemy import text as sa_text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from filings.db import _to_async_url
from filings.pg_schemas import qualified, reflect
from filings.refresh.published import LINES, line_key
from filings.splits.resolve import DELETE, PIN

logger = logging.getLogger(__name__)

DATA_DIR = Path(__file__).resolve().parents[2] / "migrations" / "data"

CONCEPT_CSV = DATA_DIR / "concept-normalization-overrides.csv"
DIMENSION_CSV = DATA_DIR / "dimension-normalization-overrides.csv"
FACTS_CSV = DATA_DIR / "financial-facts-overrides.csv"
BREAKDOWNS_CSV = DATA_DIR / "dimension-breakdown-overrides.csv"
REWRITES_CSV = DATA_DIR / "financial-rewrites.csv"
KPI_DEFINITIONS_CSV = DATA_DIR / "kpi-definitions.csv"
KPI_MAPPINGS_CSV = DATA_DIR / "kpi-mappings.csv"
KPI_MANUAL_FACTS_CSV = DATA_DIR / "kpi-manual-facts.csv"
STOCK_SPLIT_OVERRIDES_CSV = DATA_DIR / "stock-split-overrides.csv"
COMPANY_IDS_CSV = DATA_DIR / "company-ids.csv"
IR_SOURCES_CSV = DATA_DIR / "ir-sources.csv"

CONCEPT_TABLE = "concept_normalization_overrides"
DIMENSION_TABLE = "dimension_normalization_overrides"
FACTS_TABLE = "financial_facts_overrides"
BREAKDOWNS_TABLE = "dimension_breakdown_overrides"
REWRITES_TABLE = "financial_rewrites"
KPI_DEFINITIONS_TABLE = "kpi_definitions"
KPI_MAPPINGS_TABLE = "kpi_mappings"
KPI_MANUAL_FACTS_TABLE = "kpi_manual_facts"
STOCK_SPLIT_OVERRIDES_TABLE = "stock_split_overrides"
#: One row per table a load wrote: the hash of its rows just after.
LOADS_TABLE = "override_loads"

TABLE_CHOICES = {
    "concept": (CONCEPT_TABLE, CONCEPT_CSV),
    "dimension": (DIMENSION_TABLE, DIMENSION_CSV),
    "facts": (FACTS_TABLE, FACTS_CSV),
    "breakdowns": (BREAKDOWNS_TABLE, BREAKDOWNS_CSV),
    "rewrites": (REWRITES_TABLE, REWRITES_CSV),
    "kpi_definitions": (KPI_DEFINITIONS_TABLE, KPI_DEFINITIONS_CSV),
    "kpi_mappings": (KPI_MAPPINGS_TABLE, KPI_MAPPINGS_CSV),
    "kpi_manual_facts": (KPI_MANUAL_FACTS_TABLE, KPI_MANUAL_FACTS_CSV),
    "stock_split_overrides": (STOCK_SPLIT_OVERRIDES_TABLE, STOCK_SPLIT_OVERRIDES_CSV),
}

_KPI_AGGREGATIONS = ("flow", "stock", "rate", "average")
_KPI_CATEGORIES = ("operating", "engagement", "retention", "non_gaap", "anchor")

# CSV encoding (must match api/admin.py): empty -> None, __EMPTY__ -> ''
_CSV_EMPTY = "__EMPTY__"


class SeedError(Exception):
    """Raised when a CSV cannot be parsed or the database is unreachable."""


def _optional(value: Optional[str]) -> Optional[str]:
    """Return a stripped value, or None when the CSV cell is blank."""
    if value is None:
        return None
    stripped = value.strip()
    return stripped or None


def _optional_empty_sentinel(value: Optional[str]) -> Optional[str]:
    """Blank -> None, ``__EMPTY__`` -> ''.

    In a match column None matches anything; in a ``to_*`` column '' is the
    undimensioned line, so a clone can copy a member onto it.
    """
    parsed = _optional(value)
    if parsed == _CSV_EMPTY:
        return ""
    return parsed


def _parse_bool(value: Optional[str], row_num: int, column: str) -> bool:
    """Parse a CSV boolean cell."""
    parsed = (value or "").strip().lower()
    if parsed in ("true", "1", "yes", "t"):
        return True
    if parsed in ("false", "0", "no", "f", ""):
        return False
    raise SeedError(f"Row {row_num}: invalid boolean in {column!r}: {value!r}")


def _parse_decimal(
    value: Optional[str], row_num: int, column: str
) -> Optional[Decimal]:
    """Parse a numeric CSV cell."""
    parsed = _optional(value)
    if parsed is None:
        return None
    try:
        return Decimal(parsed)
    except InvalidOperation as e:
        raise SeedError(
            f"Row {row_num}: invalid number in {column!r}: {value!r}"
        ) from e


def _parse_date(value: Optional[str], row_num: int, column: str) -> Optional[date]:
    """Parse an ISO date CSV cell."""
    parsed = _optional(value)
    if parsed is None:
        return None
    try:
        return datetime.strptime(parsed, "%Y-%m-%d").date()
    except ValueError as e:
        raise SeedError(
            f"Row {row_num}: invalid date in {column!r} (expected YYYY-MM-DD): {value!r}"
        ) from e


def _parse_int(value: Optional[str], row_num: int, column: str) -> int:
    """Parse an integer CSV cell."""
    parsed = _optional(value)
    try:
        return int(parsed)  # type: ignore[arg-type]
    except (TypeError, ValueError) as e:
        raise SeedError(
            f"Row {row_num}: invalid integer in {column!r}: {value!r}"
        ) from e


def _read_csv(path: Path, comments: bool = False) -> List[tuple[int, Dict[str, str]]]:
    """Read a CSV into (row_number, row) pairs, skipping fully blank lines.

    A row with more fields than the header is refused: an unquoted comma in
    a description, or in a pattern's ``{0,80}``, shifts every later column,
    and the row would load with its values in the wrong ones. With
    ``comments``, a row whose first field starts with ``#`` is left out
    before that check (``ir-sources.csv`` comments out sources not in use).
    """
    if not path.is_file():
        raise SeedError(f"CSV not found: {path}")

    with open(path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = [
            (row_num, row)
            for row_num, row in enumerate(reader, start=2)
            if any(
                (value or "").strip()
                for value in row.values()
                if isinstance(value, str)
            )
        ]
    if comments:
        first = reader.fieldnames[0] if reader.fieldnames else None
        rows = [
            (row_num, row)
            for row_num, row in rows
            if not (row.get(first) or "").strip().startswith("#")
        ]
    for row_num, row in rows:
        if None in row:
            # An unquoted comma ("operations.{0,80}\bmargin") shifts every
            # later column; the row would load with half a pattern.
            raise SeedError(
                f"{path.name} row {row_num}: more fields than the header has; "
                "quote any field that contains a comma"
            )
    return rows


def _append(parsed: List[dict], row_num: int, record: dict) -> None:
    """Keep a parsed row with its line in the CSV (``_row``), for messages;
    the row written to the database leaves it out (:func:`_db_rows`)."""
    parsed.append({**record, "_row": row_num})


def _db_rows(rows: List[dict]) -> List[dict]:
    return [{k: v for k, v in row.items() if k != "_row"} for row in rows]


def _require(row: Dict[str, str], fields: Sequence[str], row_num: int) -> None:
    """Raise when a required column is blank."""
    missing = [field for field in fields if not (row.get(field) or "").strip()]
    if missing:
        raise SeedError(
            f"Row {row_num}: missing required column value(s): {', '.join(missing)}"
        )


def parse_concept_rows(path: Path = CONCEPT_CSV) -> List[dict]:
    """Parse the concept normalization overrides CSV."""
    parsed: List[dict] = []
    for row_num, row in _read_csv(path):
        _require(
            row,
            ["company_id", "concept", "statement", "normalized_label"],
            row_num,
        )
        _append(
            parsed,
            row_num,
            {
                "company_id": _parse_int(row["company_id"], row_num, "company_id"),
                "concept": row["concept"].strip(),
                "statement": row["statement"].strip(),
                "normalized_label": row["normalized_label"].strip(),
                "is_abstract": _parse_bool(
                    row.get("is_abstract"), row_num, "is_abstract"
                ),
                "is_global": _parse_bool(row.get("is_global"), row_num, "is_global"),
                "description": _optional(row.get("description")),
                "unit": _optional(row.get("unit")),
                "weight": _parse_decimal(row.get("weight"), row_num, "weight"),
                "parent_concept": _optional(row.get("parent_concept")),
                "abstract_concept": _optional(row.get("abstract_concept")),
            },
        )
    return parsed


def parse_dimension_rows(path: Path = DIMENSION_CSV) -> List[dict]:
    """Parse the dimension normalization overrides CSV."""
    parsed: List[dict] = []
    for row_num, row in _read_csv(path):
        _require(row, ["company_id", "axis", "normalized_axis_label"], row_num)
        tags = _optional(row.get("tags"))
        _append(
            parsed,
            row_num,
            {
                "company_id": _parse_int(row["company_id"], row_num, "company_id"),
                "axis": row["axis"].strip(),
                "member": _optional(row.get("member")),
                "member_label": _optional(row.get("member_label")),
                "is_global": _parse_bool(row.get("is_global"), row_num, "is_global"),
                "normalized_axis_label": row["normalized_axis_label"].strip(),
                "normalized_member_label": _optional(
                    row.get("normalized_member_label")
                ),
                "tags": tags.split(";") if tags else None,
            },
        )
    return parsed


def parse_facts_rows(path: Path = FACTS_CSV) -> List[dict]:
    """Parse the financial facts overrides CSV."""
    parsed: List[dict] = []
    for row_num, row in _read_csv(path):
        _require(row, ["company_id", "concept", "statement", "to_concept"], row_num)
        to_axis = _optional_empty_sentinel(row.get("to_axis"))
        to_member = _optional_empty_sentinel(row.get("to_member"))
        to_member_label = _optional_empty_sentinel(row.get("to_member_label"))
        targets = [to_axis, to_member, to_member_label]
        if any(target is not None for target in targets) and not all(
            target is not None for target in targets
        ):
            raise SeedError(
                f"Row {row_num}: to_axis, to_member and to_member_label must be "
                "either all set or all blank"
            )

        action = (_optional(row.get("action")) or "rewrite").lower()
        if action not in ("rewrite", "clone"):
            raise SeedError(
                f"Row {row_num}: action must be rewrite or clone, got {action!r}"
            )
        if action == "clone" and not all(target is not None for target in targets):
            raise SeedError(
                f"Row {row_num}: clone requires to_axis, to_member and "
                "to_member_label"
            )

        record = {
            "company_id": _parse_int(row["company_id"], row_num, "company_id"),
            "concept": row["concept"].strip(),
            "statement": row["statement"].strip(),
            "axis": _optional_empty_sentinel(row.get("axis")),
            "member": _optional_empty_sentinel(row.get("member")),
            "label": _optional(row.get("label")),
            "form_type": _optional(row.get("form_type")),
            "from_period": _parse_date(row.get("from_period"), row_num, "from_period"),
            "to_period": _parse_date(row.get("to_period"), row_num, "to_period"),
            "from_filing_period": _parse_date(
                row.get("from_filing_period"), row_num, "from_filing_period"
            ),
            "to_filing_period": _parse_date(
                row.get("to_filing_period"), row_num, "to_filing_period"
            ),
            "is_global": _parse_bool(row.get("is_global"), row_num, "is_global"),
            "to_concept": row["to_concept"].strip(),
            "to_axis": to_axis,
            "to_member": to_member,
            "to_member_label": to_member_label,
            "to_weight": _parse_decimal(row.get("to_weight"), row_num, "to_weight"),
            "action": action,
        }
        # The CSV carries stable ids so admin exports round-trip; keep them.
        override_id = _optional(row.get("id"))
        if override_id is not None:
            record["id"] = _parse_int(override_id, row_num, "id")
        _append(parsed, row_num, record)
    return parsed


def parse_rewrite_rows(path: Path = REWRITES_CSV) -> List[dict]:
    """Parse financial rewrites.

    ``granularity`` is ``quarterly`` or ``yearly``. ``delete`` removes one
    member for one period. ``set`` replaces its value. ``add`` inserts a
    member copied from a sibling on that axis, or from the undimensioned
    line when the axis has no row yet. Blank ``axis`` and ``member`` are
    the undimensioned line. ``value`` is required for ``set`` and ``add``
    and must be blank for ``delete``.
    """
    parsed: List[dict] = []
    for row_num, row in _read_csv(path):
        _require(
            row,
            [
                "company_id",
                "statement",
                "normalized_label",
                "period_end",
                "granularity",
                "action",
            ],
            row_num,
        )
        action = row["action"].strip().lower()
        granularity = row["granularity"].strip().lower()
        if action not in ("delete", "set", "add"):
            raise SeedError(
                f"Row {row_num}: action must be delete, set, or add, not {action!r}"
            )
        if granularity not in ("quarterly", "yearly"):
            raise SeedError(
                f"Row {row_num}: granularity must be quarterly or yearly, "
                f"not {granularity!r}"
            )
        amount = _parse_decimal(row.get("value"), row_num, "value")
        if action == "delete" and amount is not None:
            raise SeedError(f"Row {row_num}: delete must not set a value")
        if action != "delete" and amount is None:
            raise SeedError(f"Row {row_num}: {action} requires a value")
        _append(
            parsed,
            row_num,
            {
                "company_id": _parse_int(row["company_id"], row_num, "company_id"),
                "statement": row["statement"].strip(),
                "normalized_label": row["normalized_label"].strip(),
                "axis": _optional(row.get("axis")) or "",
                "member": _optional(row.get("member")) or "",
                "period_end": _parse_date(row["period_end"], row_num, "period_end"),
                "granularity": granularity,
                "action": action,
                "value": amount,
            },
        )
    return parsed


def parse_breakdown_rows(path: Path = BREAKDOWNS_CSV) -> List[dict]:
    """Parse the dimension breakdown overrides CSV.

    A blank ``parent_member`` is the undimensioned line; a blank
    ``normalized_label`` applies the row to every metric. Blank ``members``
    leaves the parent without breakdowns.
    """
    parsed: List[dict] = []
    for row_num, row in _read_csv(path):
        _require(row, ["company_id", "axis"], row_num)
        members = [m.strip() for m in (row.get("members") or "").split(";")]
        members = [m for m in members if m]
        if len(members) == 1:
            raise SeedError(f"Row {row_num}: members needs two entries or none")
        _append(
            parsed,
            row_num,
            {
                "company_id": _parse_int(row["company_id"], row_num, "company_id"),
                "normalized_label": _optional(row.get("normalized_label")),
                "axis": row["axis"].strip(),
                "parent_member": _optional(row.get("parent_member")) or "",
                "members": members,
            },
        )
    return parsed


def parse_kpi_definition_rows(path: Path = KPI_DEFINITIONS_CSV) -> List[dict]:
    """Parse the KPI catalog: one row per KPI, company 0 for a global one."""
    parsed: List[dict] = []
    for row_num, row in _read_csv(path):
        _require(
            row,
            ["company_id", "kpi", "label", "category", "unit", "aggregation"],
            row_num,
        )
        aggregation = row["aggregation"].strip().lower()
        category = row["category"].strip().lower()
        if aggregation not in _KPI_AGGREGATIONS:
            raise SeedError(
                f"Row {row_num}: aggregation must be one of {_KPI_AGGREGATIONS}"
            )
        if category not in _KPI_CATEGORIES:
            raise SeedError(f"Row {row_num}: category must be one of {_KPI_CATEGORIES}")
        statement = _optional(row.get("statement"))
        statement_label = _optional(row.get("statement_label"))
        if (statement is None) != (statement_label is None):
            raise SeedError(f"Row {row_num}: statement and statement_label go together")
        check_prints = _parse_bool(row.get("check_prints"), row_num, "check_prints")
        if check_prints and statement is None:
            raise SeedError(
                f"Row {row_num}: check_prints needs the statement line to check "
                "against (statement, statement_label)"
            )
        _append(
            parsed,
            row_num,
            {
                "company_id": _parse_int(row["company_id"], row_num, "company_id"),
                "kpi": row["kpi"].strip(),
                "label": row["label"].strip(),
                "category": category,
                "unit": row["unit"].strip(),
                "aggregation": aggregation,
                "check_prints": check_prints,
                "quote_pattern": _pattern(row, "quote_pattern", row_num),
                "description": _optional(row.get("description")),
                "from_year": _optional_int(row.get("from_year"), row_num, "from_year"),
                "to_year": _optional_int(row.get("to_year"), row_num, "to_year"),
                "statement": statement,
                "statement_label": statement_label,
                "display_order": _optional_int(
                    row.get("display_order"), row_num, "display_order"
                ),
            },
        )
    return parsed


def _optional_int(value: Optional[str], row_num: int, column: str) -> Optional[int]:
    """An optional whole number: blank is None."""
    return None if _optional(value) is None else _parse_int(value, row_num, column)


def _pattern(row: Dict[str, str], column: str, row_num: int) -> Optional[str]:
    """An optional regular expression, checked to compile."""
    pattern = _optional(row.get(column))
    if pattern is not None:
        try:
            re.compile(pattern)
        except re.error as e:
            raise SeedError(f"Row {row_num}: bad {column} {pattern!r}: {e}") from e
    return pattern


def parse_kpi_mapping_rows(path: Path = KPI_MAPPINGS_CSV) -> List[dict]:
    """Parse the row-label-to-KPI mappings; every pattern must compile."""
    parsed: List[dict] = []
    for row_num, row in _read_csv(path):
        _require(row, ["id", "company_id", "kpi", "row_pattern"], row_num)
        row_pattern = _pattern(row, "row_pattern", row_num)
        path_pattern = _pattern(row, "path_pattern", row_num)
        column_pattern = _pattern(row, "column_pattern", row_num)
        weight = _parse_decimal(row.get("weight"), row_num, "weight")
        column_kind = _optional(row.get("column_kind")) or "period"
        if column_kind not in ("period", "yoy"):
            raise SeedError(f"Row {row_num}: column_kind must be period or yoy")
        _append(
            parsed,
            row_num,
            {
                "id": _parse_int(row["id"], row_num, "id"),
                "company_id": _parse_int(row["company_id"], row_num, "company_id"),
                "kpi": row["kpi"].strip(),
                "row_pattern": row_pattern,
                "path_pattern": path_pattern,
                "document_type": _optional(row.get("document_type")),
                "axis": _optional(row.get("axis")) or "",
                "member": _optional(row.get("member")) or "",
                "scale": _parse_decimal(row.get("scale"), row_num, "scale"),
                "weight": weight if weight is not None else Decimal(1),
                "from_period": _parse_date(
                    row.get("from_period"), row_num, "from_period"
                ),
                "to_period": _parse_date(row.get("to_period"), row_num, "to_period"),
                "column_kind": column_kind,
                "column_pattern": column_pattern,
                "description": _optional(row.get("description")),
            },
        )
    return parsed


def parse_stock_split_rows(path: Path = STOCK_SPLIT_OVERRIDES_CSV) -> List[dict]:
    """Parse the stock split overrides. A ``pin`` (the default) adds a split
    or fixes its date and names the document that announced it; a ``delete``
    vetoes the split the sources show on that date and ratio, and its quote
    says why."""
    parsed: List[dict] = []
    for row_num, row in _read_csv(path):
        _require(
            row,
            ["id", "company_id", "effective_date", "new_shares", "old_shares"],
            row_num,
        )
        action = (_optional(row.get("action")) or PIN).lower()
        if action not in (PIN, DELETE):
            raise SeedError(f"Row {row_num}: action must be {PIN} or {DELETE}")
        _require(row, ["source_url", "quote"] if action == PIN else ["quote"], row_num)
        new, old = (
            _parse_int(row[c], row_num, c) for c in ("new_shares", "old_shares")
        )
        if new <= 0 or old <= 0 or new == old:
            raise SeedError(f"Row {row_num}: a split changes the share count")
        _append(
            parsed,
            row_num,
            {
                "id": _parse_int(row["id"], row_num, "id"),
                "company_id": _parse_int(row["company_id"], row_num, "company_id"),
                "effective_date": _parse_date(
                    row["effective_date"], row_num, "effective_date"
                ),
                "new_shares": new,
                "old_shares": old,
                "action": action,
                "source_url": _optional(row.get("source_url")) or "",
                "quote": row["quote"].strip(),
            },
        )
    return parsed


def parse_kpi_manual_fact_rows(path: Path = KPI_MANUAL_FACTS_CSV) -> List[dict]:
    """Parse the KPI figures entered by hand; each needs its source and quote."""
    parsed: List[dict] = []
    for row_num, row in _read_csv(path):
        _require(
            row,
            [
                "id",
                "company_id",
                "kpi",
                "kind",
                "fiscal_year",
                "issued_date",
                "source_url",
                "quote",
                "method",
            ],
            row_num,
        )
        kind = row["kind"].strip().lower()
        method = row["method"].strip().lower()
        if kind not in ("actual", "guidance"):
            raise SeedError(f"Row {row_num}: kind must be actual or guidance")
        if method not in ("manual", "pattern"):
            raise SeedError(f"Row {row_num}: method must be manual or pattern")
        quarter = _optional(row.get("fiscal_quarter"))
        months = _optional(row.get("period_months"))
        record = {
            "id": _parse_int(row["id"], row_num, "id"),
            "company_id": _parse_int(row["company_id"], row_num, "company_id"),
            "kpi": row["kpi"].strip(),
            "axis": _optional(row.get("axis")) or "",
            "member": _optional(row.get("member")) or "",
            "kind": kind,
            "fiscal_year": _parse_int(row["fiscal_year"], row_num, "fiscal_year"),
            "fiscal_quarter": (
                _parse_int(quarter, row_num, "fiscal_quarter") if quarter else None
            ),
            # The span the figure covers when it is not the quarter or the
            # year: 6 with fiscal_quarter 2 or 4 is the first or second half.
            "period_months": (
                _parse_int(months, row_num, "period_months") if months else None
            ),
            "value": _parse_decimal(row.get("value"), row_num, "value"),
            "low": _parse_decimal(row.get("low"), row_num, "low"),
            "high": _parse_decimal(row.get("high"), row_num, "high"),
            "issued_date": _parse_date(row["issued_date"], row_num, "issued_date"),
            "source_url": row["source_url"].strip(),
            "quote": row["quote"].strip(),
            "method": method,
        }
        if kind == "actual" and record["value"] is None:
            raise SeedError(f"Row {row_num}: an actual needs a value")
        if kind == "guidance" and all(
            record[c] is None for c in ("value", "low", "high")
        ):
            raise SeedError(f"Row {row_num}: guidance needs a value, low or high")
        _append(parsed, row_num, record)
    return parsed


# --- Checks across rows and files -----------------------------------------------

#: Each table's key: two rows on one key are one override written twice, and
#: which one the database keeps (or whether the load fails) is luck.
_KEYS: Dict[str, Callable[[dict], tuple]] = {
    "concept": lambda r: (r["company_id"], r["concept"], r["statement"]),
    "dimension": lambda r: (
        r["company_id"],
        r["axis"],
        r["member"],
        r["member_label"],
    ),
    "facts": lambda r: (r.get("id"),),
    "breakdowns": lambda r: (
        r["company_id"],
        r["normalized_label"],
        r["axis"],
        r["parent_member"],
        tuple(sorted(r["members"])),
    ),
    "rewrites": lambda r: (
        r["company_id"],
        r["statement"],
        r["normalized_label"],
        r["axis"],
        r["member"],
        r["period_end"],
        r["granularity"],
    ),
    "kpi_definitions": lambda r: (r["company_id"], r["kpi"]),
    "kpi_mappings": lambda r: (r["id"],),
    "kpi_manual_facts": lambda r: (r["id"],),
    "stock_split_overrides": lambda r: (r["id"],),
}
#: Tables whose ``is_global`` flag must say ``company_id = 0``: the stages
#: read one or the other, so the two must agree.
_GLOBAL_FLAGGED = ("concept", "dimension", "facts")
#: The KPI a mapping names to drop the cells it matches.
_IGNORE_KPI = "ignore"


def read_company_ids(path: Path = COMPANY_IDS_CSV) -> Set[int]:
    """The company ids ``company-ids.csv`` pins, and 0, the global owner."""
    return {0} | {
        _parse_int(row["company_id"], row_num, "company_id")
        for row_num, row in _read_csv(path)
    }


def ir_source_errors(
    path: Path = IR_SOURCES_CSV, companies: AbstractSet[int] = frozenset()
) -> List[str]:
    """What is wrong with ``ir-sources.csv``: an unknown kind is skipped by
    :func:`filings.documents.ir.discover`, so a typo there reads nothing."""
    from filings.documents.ir import KINDS

    errors: List[str] = []
    for row_num, row in _read_csv(path, comments=True):
        company = (row.get("company_id") or "").strip()
        where = f"{path.name} row {row_num}"
        if not company.isdigit():
            errors.append(f"{where}: company_id {company!r} is not a number")
            continue
        if companies and int(company) not in companies:
            errors.append(f"{where}: company_id {company} is not in company-ids.csv")
        kind = (row.get("kind") or "").strip()
        if kind not in KINDS:
            errors.append(f"{where}: kind {kind!r} is not one of {sorted(KINDS)}")
        if not (row.get("url") or "").strip():
            errors.append(f"{where}: url is blank")
    return errors


def validate(parsed: Dict[str, List[dict]], companies: Set[int]) -> List[str]:
    """Every problem across rows: one message per problem, empty when none.

    ``parsed`` is keyed by the ``--tables`` names. A check that needs
    another file (a mapping's KPI needs the catalog) runs when both are
    given.
    """
    errors: List[str] = []
    for name, rows in parsed.items():
        label = TABLE_CHOICES[name][1].name
        seen: Dict[tuple, int] = {}
        for index, row in enumerate(rows):
            where = f"{label} row {row.get('_row', index + 2)}"
            if row["company_id"] not in companies:
                errors.append(
                    f"{where}: company_id {row['company_id']} is not in "
                    "company-ids.csv; pin the company there first"
                )
            if name in _GLOBAL_FLAGGED and row["is_global"] != (row["company_id"] == 0):
                errors.append(
                    f"{where}: is_global must be True exactly when company_id is 0"
                )
            if name == "facts" and row.get("id") is None:
                errors.append(f"{where}: id is blank; give it the next integer")
                continue
            key = _KEYS[name](row)
            if key in seen:
                errors.append(f"{where}: repeats the key of row {seen[key]}: {key}")
            else:
                seen[key] = row.get("_row", index + 2)
        if name == "concept":
            errors.extend(_concept_link_errors(rows, label))
    if "kpi_definitions" in parsed:
        catalog = {(r["company_id"], r["kpi"]) for r in parsed["kpi_definitions"]}
        for row in parsed["kpi_definitions"]:
            # A KPI is bound to a line the statements publish, by the
            # statement and label that line is shown under.
            statement, shown = row.get("statement"), row.get("statement_label")
            if statement is not None and line_key(statement, shown) is None:
                lines = "; ".join(f"{v.statement} / {v.label}" for v in LINES.values())
                errors.append(
                    f"{KPI_DEFINITIONS_CSV.name} row {row.get('_row')}: the "
                    f"statements publish no line {shown!r} on {statement!r}. "
                    f"They publish: {lines} (filings/refresh/published.py)"
                )
        for name in ("kpi_mappings", "kpi_manual_facts"):
            label = TABLE_CHOICES[name][1].name
            for row in parsed.get(name, ()):
                kpi = row["kpi"]
                if kpi == _IGNORE_KPI and name == "kpi_mappings":
                    continue
                if (0, kpi) not in catalog and (row["company_id"], kpi) not in catalog:
                    errors.append(
                        f"{label} row {row.get('_row')}: KPI {kpi!r} is not in "
                        f"kpi-definitions.csv for company {row['company_id']} or 0"
                    )
    return errors


def _concept_link_errors(rows: List[dict], label: str) -> List[str]:
    """A parent or section a row names must be a row of its company and
    statement, and a row under a parent needs its weight there."""
    declared = {(r["company_id"], r["statement"], r["concept"]) for r in rows}
    errors = []
    for row in rows:
        where = f"{label} row {row.get('_row')}"
        for column in ("parent_concept", "abstract_concept"):
            target = row[column]
            if target and (row["company_id"], row["statement"], target) not in declared:
                errors.append(
                    f"{where}: {column} {target} is no row of company "
                    f"{row['company_id']} on the {row['statement']}"
                )
        if row["parent_concept"] and row["weight"] is None:
            errors.append(f"{where}: a row under parent_concept needs a weight")
    return errors


def parse_all(tables: Sequence[str]) -> Dict[str, List[dict]]:
    """Every selected CSV parsed, each row carrying its line as ``_row``."""
    return {name: _PARSERS[name][1]() for name in tables}


def check(tables: Sequence[str]) -> Dict[str, List[dict]]:
    """Parse and validate the selected CSVs; raise :class:`SeedError` with
    every problem at once. The catalog is read for the KPI checks even when
    it is not being loaded."""
    parsed = parse_all(tables)
    companies = read_company_ids()
    with_catalog = dict(parsed)
    if "kpi_definitions" not in with_catalog and {
        "kpi_mappings",
        "kpi_manual_facts",
    } & set(tables):
        with_catalog["kpi_definitions"] = parse_kpi_definition_rows()
    errors = validate(with_catalog, companies)
    errors += ir_source_errors(companies=companies)
    if errors:
        raise SeedError(
            f"{len(errors)} problem(s) in the override CSVs:\n  " + "\n  ".join(errors)
        )
    return parsed


async def _known_company_ids(conn: AsyncConnection, companies: Table) -> Set[int]:
    """Return the set of company ids that exist in the database."""
    result = await conn.execute(select(companies.c.id))
    return {row[0] for row in result}


def _filter_known_companies(
    rows: List[dict], known: Set[int], label: str
) -> List[dict]:
    """Drop rows for companies that have not been ingested yet.

    Overrides are often authored before a company is loaded; skipping keeps the
    sync usable instead of failing the whole transaction on a foreign key.
    """
    kept = [row for row in rows if row["company_id"] in known]
    skipped = {row["company_id"] for row in rows if row["company_id"] not in known}
    if skipped:
        logger.warning(
            "%s: skipped %s row(s) for unknown company_id(s) %s; ingest those "
            "companies first",
            label,
            len(rows) - len(kept),
            sorted(skipped),
        )
    return kept


async def _sync_concept(conn: AsyncConnection, table: Table, rows: List[dict]) -> None:
    """Replace concept overrides, deferring self-referencing columns.

    ``parent_concept`` and ``abstract_concept`` are foreign keys back into this
    same table, so rows are inserted without them and wired up afterwards. That
    avoids having to order the inserts parent-first.
    """
    await conn.execute(table.delete())
    if not rows:
        return
    rows = _db_rows(rows)

    await conn.execute(
        table.insert(),
        [{**row, "parent_concept": None, "abstract_concept": None} for row in rows],
    )

    links = [
        {
            "key_company_id": row["company_id"],
            "key_concept": row["concept"],
            "key_statement": row["statement"],
            "parent_concept": row["parent_concept"],
            "abstract_concept": row["abstract_concept"],
        }
        for row in rows
        if row["parent_concept"] or row["abstract_concept"]
    ]
    if links:
        await conn.execute(
            sa_text(
                f"UPDATE {qualified(CONCEPT_TABLE)} SET parent_concept = :parent_concept, "
                "abstract_concept = :abstract_concept "
                "WHERE company_id = :key_company_id AND concept = :key_concept "
                "AND statement = :key_statement"
            ),
            links,
        )


async def _sync_simple(conn: AsyncConnection, table: Table, rows: List[dict]) -> None:
    """Replace a table that has no self-referencing foreign keys."""
    await conn.execute(table.delete())
    if rows:
        await conn.execute(table.insert(), _db_rows(rows))


async def _reset_sequence(conn: AsyncConnection, table_name: str) -> None:
    """Move the id sequence past any explicitly inserted ids."""
    await conn.execute(
        sa_text(
            f"SELECT setval(pg_get_serial_sequence('{qualified(table_name)}', 'id'), "
            "COALESCE(MAX(id), 1), MAX(id) IS NOT NULL) "
            f"FROM {qualified(table_name)}"
        )
    )


class _Rollback(Exception):
    """Internal signal used to roll back the transaction after a dry run."""


_PARSERS = {
    "concept": (CONCEPT_TABLE, parse_concept_rows),
    "dimension": (DIMENSION_TABLE, parse_dimension_rows),
    "facts": (FACTS_TABLE, parse_facts_rows),
    "breakdowns": (BREAKDOWNS_TABLE, parse_breakdown_rows),
    "rewrites": (REWRITES_TABLE, parse_rewrite_rows),
    "kpi_definitions": (KPI_DEFINITIONS_TABLE, parse_kpi_definition_rows),
    "kpi_mappings": (KPI_MAPPINGS_TABLE, parse_kpi_mapping_rows),
    "kpi_manual_facts": (KPI_MANUAL_FACTS_TABLE, parse_kpi_manual_fact_rows),
    "stock_split_overrides": (STOCK_SPLIT_OVERRIDES_TABLE, parse_stock_split_rows),
}
#: The CSVs the admin API exports in the repo's own format.
_EXPORTED = {
    "concept": CONCEPT_CSV,
    "dimension": DIMENSION_CSV,
    "facts": FACTS_CSV,
}
#: Facts columns where ``''`` (match or write the empty string) is written
#: ``__EMPTY__``, and blank means NULL.
_SENTINEL_COLUMNS = {"axis", "member", "to_axis", "to_member", "to_member_label"}


def csv_header(name: str) -> List[str]:
    """The column order of the repo CSV for ``name``."""
    with open(_EXPORTED[name], "r", encoding="utf-8", newline="") as f:
        return next(csv.reader(f))


def _cell(name: str, column: str, value: object) -> str:
    if name == "facts" and column in _SENTINEL_COLUMNS and value == "":
        return _CSV_EMPTY
    if name == "facts" and column == "action" and value == "rewrite":
        return ""
    if value is None:
        return ""
    if isinstance(value, bool):
        return str(value)
    if isinstance(value, Decimal):
        return format(value.normalize(), "f")
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if isinstance(value, (list, tuple)):
        return ";".join(value)
    return str(value)


def format_csv(name: str, rows: Sequence[dict]) -> str:
    """Write override rows (column -> value) as the repo CSV writes them.

    The inverse of the ``parse_*_rows`` function for ``name``: the text the
    admin API exports parses back to the same rows, so an export can replace
    the file in ``migrations/data`` and ``make overrides-load`` is a no-op.
    """
    header = csv_header(name)
    # The database returns rows in no order: sort by the table's key, so two
    # exports of one table are the same text.
    if name == "facts":
        rows = sorted(rows, key=lambda r: r.get("id") or 0)
    else:
        key = {
            "concept": ("statement", "concept"),
            "dimension": ("axis", "member", "member_label"),
        }[name]
        rows = sorted(
            rows,
            key=lambda r: (
                r.get("company_id") or 0,
                *(str(r.get(c) or "") for c in key),
            ),
        )
    out = io.StringIO()
    writer = csv.writer(out, lineterminator="\n")
    writer.writerow(header)
    for row in rows:
        writer.writerow([_cell(name, c, row.get(c)) for c in header])
    return out.getvalue()


#: Rows a dry run prints per table and direction.
_SHOWN = 5
#: Columns a load sets itself, which a dry run does not compare.
_STAMPS = {"id", "created_at", "updated_at"}


def _hashable(value: object) -> object:
    return tuple(value) if isinstance(value, list) else value


async def _contents(
    conn: AsyncConnection, table: Table, columns: Sequence[str]
) -> Counter:
    """The table's rows on ``columns``, counted: what a load changes."""
    result = await conn.execute(select(*(table.c[c] for c in columns)))
    return Counter(tuple(_hashable(v) for v in row) for row in result)


def _report(
    table_name: str,
    columns: Sequence[str],
    before: Counter,
    after: Counter,
    tag: str = "[dry-run]",
) -> None:
    added, removed = after - before, before - after
    logger.info(
        "%s %s: %s row(s) added, %s removed, %s unchanged",
        tag,
        table_name,
        sum(added.values()),
        sum(removed.values()),
        sum((before & after).values()),
    )
    for sign, rows in (("+", added), ("-", removed)):
        for row in list(rows.elements())[:_SHOWN]:
            shown = {c: v for c, v in zip(columns, row) if v not in (None, "", ())}
            logger.info("%s   %s %s", tag, sign, shown)
        if sum(rows.values()) > _SHOWN:
            logger.info("%s   %s ... %s more", tag, sign, sum(rows.values()) - _SHOWN)


def _canonical(value: object) -> object:
    """A value as the hash reads it: 1.0 and 1.0000 are one weight."""
    if isinstance(value, Decimal):
        return format(value.normalize(), "f")
    return value


def content_hash(contents: Counter) -> str:
    """A hash of a table's rows that ignores their order and decimal scale."""
    digest = hashlib.sha256()
    lines = (
        f"{tuple(_canonical(v) for v in row)!r}*{n}" for row, n in contents.items()
    )
    for line in sorted(lines):
        digest.update(line.encode())
        digest.update(b"\n")
    return digest.hexdigest()


def _hash_columns(table: Table) -> List[str]:
    """Every column but the ones a load stamps itself."""
    return [c.name for c in table.columns if c.name not in _STAMPS]


#: Revision 0003's ``override_loads``, for a database migrated before it.
_CREATE_LOADS = f"""
CREATE TABLE IF NOT EXISTS {qualified(LOADS_TABLE)} (
    table_name VARCHAR NOT NULL PRIMARY KEY,
    content_hash VARCHAR NOT NULL,
    row_count INTEGER NOT NULL,
    loaded_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
)
"""


async def _recorded_hashes(conn: AsyncConnection, loads: Table) -> Dict[str, str]:
    result = await conn.execute(select(loads.c.table_name, loads.c.content_hash))
    return {name: digest for name, digest in result.all()}


async def _record_load(
    conn: AsyncConnection, loads: Table, table_name: str, contents: Counter
) -> None:
    await conn.execute(loads.delete().where(loads.c.table_name == table_name))
    await conn.execute(
        loads.insert().values(
            table_name=table_name,
            content_hash=content_hash(contents),
            row_count=sum(contents.values()),
        )
    )


async def seed(
    tables: Sequence[str],
    dry_run: bool,
    database_url: Optional[str] = None,
    force: bool = False,
) -> None:
    """Sync the selected override CSVs into the database.

    The CSVs are parsed and validated whole first; nothing is written when
    any is wrong. A dry run performs the load and rolls it back. A table
    edited since the last load is refused unless ``force``.
    """
    database_url = database_url or os.getenv("DATABASE_URL")
    if not database_url:
        raise SeedError("DATABASE_URL is not set (see env.example)")

    parsed = {name: (_PARSERS[name][0], rows) for name, rows in check(tables).items()}

    edited: List[str] = []
    engine = create_async_engine(_to_async_url(database_url))
    try:
        async with engine.begin() as conn:
            metadata = MetaData()
            names = ["companies", LOADS_TABLE] + [
                table_name for table_name, _ in parsed.values()
            ]
            reflected = await conn.run_sync(
                lambda sync_conn: reflect(sync_conn, metadata, only=names)
            )
            known = await _known_company_ids(conn, reflected["companies"])
            if LOADS_TABLE not in reflected:
                # A database migrated before revision 0003 gained the table.
                await conn.execute(sa_text(_CREATE_LOADS))
                reflected.update(
                    await conn.run_sync(
                        lambda sync_conn: reflect(
                            sync_conn, metadata, only=[LOADS_TABLE]
                        )
                    )
                )
            loads = reflected[LOADS_TABLE]
            recorded = await _recorded_hashes(conn, loads)

            for name, (table_name, rows) in parsed.items():
                table = reflected[table_name]
                rows = _filter_known_companies(rows, known, table_name)
                # The columns the CSV gives: a serial id it leaves out, and
                # the timestamps, change on every load and are no change.
                given = set(rows[0]) if rows else set(table.c.keys()) - _STAMPS
                columns = [c.name for c in table.columns if c.name in given]
                before = await _contents(conn, table, columns)
                hashed = _hash_columns(table)
                stands = await _contents(conn, table, hashed)
                if table_name in recorded and recorded[table_name] != content_hash(
                    stands
                ):
                    edited.append(table_name)

                if name == "concept":
                    await _sync_concept(conn, table, rows)
                else:
                    await _sync_simple(conn, table, rows)
                    # setval is not rolled back with the transaction, so a
                    # dry run leaves the sequence alone.
                    if "id" in table.c and not dry_run:
                        await _reset_sequence(conn, table_name)

                after = await _contents(conn, table, columns)
                if table_name in edited:
                    logger.warning(
                        "%s was edited since the last load (admin API or by "
                        "hand); the load would remove the rows marked -",
                        table_name,
                    )
                    _report(table_name, columns, before, after, tag="[edited]")
                elif dry_run:
                    _report(table_name, columns, before, after)
                else:
                    logger.info(
                        "%s: replaced %s row(s) with %s row(s) from CSV",
                        table_name,
                        sum(before.values()),
                        len(rows),
                    )
                if not dry_run:
                    await _record_load(
                        conn, loads, table_name, await _contents(conn, table, hashed)
                    )

            if edited and not dry_run and not force:
                raise SeedError(
                    f"{', '.join(edited)} changed since the last load; export "
                    "the edits to the CSV (GET /admin/*/export) or load with "
                    "FORCE=1 to discard them. Nothing was written."
                )
            if dry_run:
                raise _Rollback()
    except _Rollback:
        logger.info("[dry-run] the load succeeded and was rolled back")
    finally:
        await engine.dispose()

    if edited and dry_run:
        raise SeedError(
            f"{', '.join(edited)} changed since the last load: overrides-load "
            "would erase those edits (FORCE=1 to discard them)"
        )

    if not dry_run:
        logger.info(
            "Overrides synced. Run 'make refresh' to recompute derived financials."
        )


def _parse_args(argv: Optional[Sequence[str]] = None) -> argparse.Namespace:
    """Parse command line arguments."""
    parser = argparse.ArgumentParser(
        description="Sync normalization override CSVs into the database."
    )
    parser.add_argument(
        "--tables",
        default=",".join(TABLE_CHOICES),
        help=(
            "Comma-separated subset of " f"{{{','.join(TABLE_CHOICES)}}} (default: all)"
        ),
    )
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument(
        "--dry-run",
        action="store_true",
        help="Load in a transaction, report what changes, and roll it back",
    )
    mode.add_argument(
        "--validate-only",
        action="store_true",
        help="Parse and check the CSVs; no database is needed",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Replace a table edited since the last load, discarding the edit",
    )
    return parser.parse_args(argv)


def main(argv: Optional[Sequence[str]] = None) -> int:
    """Entry point. Returns a process exit code."""
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    load_dotenv()
    args = _parse_args(argv)

    tables = [name.strip() for name in args.tables.split(",") if name.strip()]
    unknown = [name for name in tables if name not in TABLE_CHOICES]
    if unknown:
        logger.error(
            "Unknown table(s) %s; choose from %s",
            ", ".join(unknown),
            ", ".join(TABLE_CHOICES),
        )
        return 2

    try:
        if args.validate_only:
            parsed = check(tables)
            logger.info(
                "The override CSVs are valid: %s",
                ", ".join(f"{name} {len(rows)}" for name, rows in parsed.items()),
            )
        else:
            asyncio.run(seed(tables, args.dry_run, force=args.force))
    except SeedError as e:
        logger.error("%s", e)
        return 2

    return 0


if __name__ == "__main__":
    sys.exit(main())
