"""Sync the normalization override CSVs in ``migrations/data`` into the database.

The CSVs are the source of truth: each table is replaced with the contents of
its CSV, so removing a row from a CSV removes it from the database. This makes
the edit-override / refresh loop repeatable without a full ``make db-reset``.

Usage:
    python -m filings.scripts.seed_overrides
        [--tables concept,dimension,facts,breakdowns,rewrites,
                  kpi_definitions,kpi_mappings,kpi_manual_facts,stock_split_overrides,
                  ratio_input_sources,manual_estimates,entities,entity_aliases,
                  activities]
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
from typing import (
    AbstractSet,
    Callable,
    Dict,
    Iterable,
    List,
    Optional,
    Sequence,
    Set,
    cast,
)

from dotenv import load_dotenv
from sqlalchemy import Delete, MetaData, Table, select
from sqlalchemy import text as sa_text
from sqlalchemy.ext.asyncio import AsyncConnection, create_async_engine

from filings.core import override_files
from filings.core.locks import COMPANY_LOCK, OVERRIDE_LOCK, TABLE_LOCK
from filings.core.override_files import COMPANY_IDS_CSV, ID_BLOCK, OverrideFile
from filings.db import _to_async_url
from filings.market.estimates.placement import AHEAD_YEARS, WHOLE_YEAR
from filings.models.estimates import EPS_GROWTH_LONG_TERM, METRICS, REVENUE
from filings.pg_schemas import qualified, reflect
from filings.ratios import inputs as ratio_inputs
from filings.ratios.catalog import INPUTS
from filings.refresh.published import LINES, STATEMENT_NAMES, line_key
from filings.splits.resolve import DELETE, PIN

logger = logging.getLogger(__name__)

#: Each override CSV's file name. A file of that name sits in ``global/``
#: and in each company's folder (:mod:`filings.core.override_files`).
CONCEPT_CSV = "concept-normalization-overrides.csv"
DIMENSION_CSV = "dimension-normalization-overrides.csv"
FACTS_CSV = "financial-facts-overrides.csv"
BREAKDOWNS_CSV = "dimension-breakdown-overrides.csv"
REWRITES_CSV = "financial-rewrites.csv"
KPI_DEFINITIONS_CSV = "kpi-definitions.csv"
KPI_MAPPINGS_CSV = "kpi-mappings.csv"
KPI_MANUAL_FACTS_CSV = "kpi-manual-facts.csv"
STOCK_SPLIT_OVERRIDES_CSV = "stock-split-overrides.csv"
IR_SOURCES_CSV = "ir-sources.csv"
RATIO_INPUT_SOURCES_CSV = "ratio-input-sources.csv"
MANUAL_ESTIMATES_CSV = "manual-estimates.csv"
ENTITIES_CSV = "entities.csv"
ENTITY_ALIASES_CSV = "entity-aliases.csv"
ACTIVITIES_CSV = "activities.csv"

CONCEPT_TABLE = "concept_normalization_overrides"
DIMENSION_TABLE = "dimension_normalization_overrides"
FACTS_TABLE = "financial_facts_overrides"
BREAKDOWNS_TABLE = "dimension_breakdown_overrides"
REWRITES_TABLE = "financial_rewrites"
KPI_DEFINITIONS_TABLE = "kpi_definitions"
KPI_MAPPINGS_TABLE = "kpi_mappings"
KPI_MANUAL_FACTS_TABLE = "kpi_manual_facts"
STOCK_SPLIT_OVERRIDES_TABLE = "stock_split_overrides"
RATIO_INPUT_SOURCES_TABLE = "ratio_input_sources"
MANUAL_ESTIMATES_TABLE = "manual_estimates"
ENTITIES_TABLE = "entities"
ENTITY_ALIASES_TABLE = "entity_aliases"
ACTIVITIES_TABLE = "activities"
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
    "ratio_input_sources": (RATIO_INPUT_SOURCES_TABLE, RATIO_INPUT_SOURCES_CSV),
    "manual_estimates": (MANUAL_ESTIMATES_TABLE, MANUAL_ESTIMATES_CSV),
    "entities": (ENTITIES_TABLE, ENTITIES_CSV),
    "entity_aliases": (ENTITY_ALIASES_TABLE, ENTITY_ALIASES_CSV),
    "activities": (ACTIVITIES_TABLE, ACTIVITIES_CSV),
}

_KPI_AGGREGATIONS = ("flow", "stock", "rate", "average")
#: ``input`` is a figure a ratio input reads from the filings' tagged facts
#: (docs/ratios.md, decision 6): the KPI page does not draw it.
_KPI_CATEGORIES = (
    "operating",
    "engagement",
    "retention",
    "non_gaap",
    "anchor",
    "input",
)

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
    raise SeedError(f"{row_num}: invalid boolean in {column!r}: {value!r}")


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
        raise SeedError(f"{row_num}: invalid number in {column!r}: {value!r}") from e


def _parse_date(value: Optional[str], row_num: int, column: str) -> Optional[date]:
    """Parse an ISO date CSV cell."""
    parsed = _optional(value)
    if parsed is None:
        return None
    try:
        return datetime.strptime(parsed, "%Y-%m-%d").date()
    except ValueError as e:
        raise SeedError(
            f"{row_num}: invalid date in {column!r} (expected YYYY-MM-DD): {value!r}"
        ) from e


def _parse_int(value: Optional[str], row_num: int, column: str) -> int:
    """Parse an integer CSV cell."""
    parsed = _optional(value)
    try:
        return int(parsed)  # type: ignore[arg-type]
    except (TypeError, ValueError) as e:
        raise SeedError(f"{row_num}: invalid integer in {column!r}: {value!r}") from e


class Line(int):
    """A row's line in its CSV, which messages name with its file
    (``companies/wmt/kpi-mappings.csv row 12``); ``owner`` is the company
    whose folder the file is in, None for a file read on its own."""

    file: str
    owner: Optional[int]

    def __new__(cls, number: int, file: str, owner: Optional[int] = None) -> "Line":
        line = super().__new__(cls, number)
        line.file = file
        line.owner = owner
        return line

    def __str__(self) -> str:
        return f"{self.file} row {int(self)}"

    def __format__(self, spec: str) -> str:
        return format(str(self), spec)

    __repr__ = __str__


def _read_csv(
    path: Path,
    comments: bool = False,
    name: Optional[str] = None,
    owner: Optional[int] = None,
) -> List[tuple[Line, Dict[str, str]]]:
    """Read a CSV into (line, row) pairs, skipping fully blank lines.

    A row with more fields than the header is refused: an unquoted comma in
    a description, or in a pattern's ``{0,80}``, shifts every later column,
    and the row would load with its values in the wrong ones. With
    ``comments``, a row whose first field starts with ``#`` is left out
    before that check (``ir-sources.csv`` comments out sources not in use).
    ``name`` is the file as messages call it, ``owner`` the company whose
    folder holds it.
    """
    if not path.is_file():
        raise SeedError(f"CSV not found: {path}")
    name = name or path.name

    with open(path, "r", encoding="utf-8") as f:
        reader = csv.DictReader(f)
        rows = [
            (Line(row_num, name, owner), row)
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
                f"{row_num}: more fields than the header has; "
                "quote any field that contains a comma"
            )
    return rows


def _header(path: Path) -> List[str]:
    with open(path, "r", encoding="utf-8", newline="") as f:
        return next(csv.reader(f), [])


def _owned_files(
    file_name: str, companies: Optional[Iterable[int]] = None
) -> List[OverrideFile]:
    """The files of ``file_name`` a load reads: every owner's, or only
    ``companies``' (0 is ``global/``). A whole load refuses folders under
    ``companies/`` that name no pinned company. A file whose header is not
    the others' is refused, of the files read and the global one: a load
    of one company never fails on another company's file."""
    if companies is None:
        stray = override_files.stray_folders()
        if stray:
            raise SeedError(
                "folder(s) under migrations/data/companies name no company in "
                f"{COMPANY_IDS_CSV.name} (its first ticker, in lower case): "
                + ", ".join(p.name for p in stray)
            )
    found = override_files.files(file_name, companies)
    compared = (
        found
        if companies is None
        else override_files.files(file_name, sorted({0, *companies}))
    )
    headers = {f.name: _header(f.path) for f in compared}
    if len({tuple(h) for h in headers.values()}) > 1:
        usual = Counter(tuple(h) for h in headers.values()).most_common(1)[0][0]
        odd = [name for name, h in headers.items() if tuple(h) != usual]
        raise SeedError(
            f"{', '.join(odd)}: header differs from the other {file_name} files "
            f"({','.join(usual)}); copy it from one of them"
        )
    return found


def _source_rows(
    path: Optional[Path],
    file_name: str,
    companies: Optional[Iterable[int]] = None,
    comments: bool = False,
) -> List[tuple[Line, Dict[str, str]]]:
    """The rows of one file (``path``), or of every owner's ``file_name``
    (only ``companies``' when given), global first."""
    if path is not None:
        return _read_csv(path, comments)
    rows: List[tuple[Line, Dict[str, str]]] = []
    for owned in _owned_files(file_name, companies):
        rows.extend(_read_csv(owned.path, comments, owned.name, owned.company_id))
    return rows


def _append(parsed: List[dict], row_num: int, record: dict) -> None:
    """Keep a parsed row with its line in the CSV (``_row``), for messages;
    the row written to the database leaves it out (:func:`_db_rows`). A row
    in a company's folder is that company's."""
    owner = getattr(row_num, "owner", None)
    if owner is not None and record.get("company_id") != owner:
        raise SeedError(
            f"{row_num}: company_id {record.get('company_id')} in the folder of "
            f"company {owner}; a file holds its own company's rows only"
        )
    parsed.append({**record, "_row": row_num})


def _where(row: dict, label: str) -> str:
    """A row as messages name it: its file and line."""
    line = row.get("_row")
    return str(line) if isinstance(line, Line) else f"{label} row {line}"


def _db_rows(rows: List[dict]) -> List[dict]:
    return [{k: v for k, v in row.items() if k != "_row"} for row in rows]


def _require(row: Dict[str, str], fields: Sequence[str], row_num: int) -> None:
    """Raise when a required column is blank."""
    missing = [field for field in fields if not (row.get(field) or "").strip()]
    if missing:
        raise SeedError(
            f"{row_num}: missing required column value(s): {', '.join(missing)}"
        )


def parse_concept_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the concept normalization overrides CSV."""
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, CONCEPT_CSV, companies):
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


def parse_dimension_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the dimension normalization overrides CSV."""
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, DIMENSION_CSV, companies):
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


def parse_facts_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the financial facts overrides CSV."""
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, FACTS_CSV, companies):
        _require(row, ["company_id", "concept", "statement", "to_concept"], row_num)
        to_axis = _optional_empty_sentinel(row.get("to_axis"))
        to_member = _optional_empty_sentinel(row.get("to_member"))
        to_member_label = _optional_empty_sentinel(row.get("to_member_label"))
        targets = [to_axis, to_member, to_member_label]
        if any(target is not None for target in targets) and not all(
            target is not None for target in targets
        ):
            raise SeedError(
                f"{row_num}: to_axis, to_member and to_member_label must be "
                "either all set or all blank"
            )

        action = (_optional(row.get("action")) or "rewrite").lower()
        if action not in ("rewrite", "clone"):
            raise SeedError(
                f"{row_num}: action must be rewrite or clone, got {action!r}"
            )
        if action == "clone" and not all(target is not None for target in targets):
            raise SeedError(
                f"{row_num}: clone requires to_axis, to_member and " "to_member_label"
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


def parse_rewrite_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse financial rewrites.

    ``granularity`` is ``quarterly`` or ``yearly``. ``delete`` removes one
    member for one period. ``set`` replaces its value. ``add`` inserts a
    member copied from a sibling on that axis, or from the undimensioned
    line when the axis has no row yet. Blank ``axis`` and ``member`` are
    the undimensioned line. ``value`` is required for ``set`` and ``add``
    and must be blank for ``delete``.
    """
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, REWRITES_CSV, companies):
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
                f"{row_num}: action must be delete, set, or add, not {action!r}"
            )
        if granularity not in ("quarterly", "yearly"):
            raise SeedError(
                f"{row_num}: granularity must be quarterly or yearly, "
                f"not {granularity!r}"
            )
        amount = _parse_decimal(row.get("value"), row_num, "value")
        if action == "delete" and amount is not None:
            raise SeedError(f"{row_num}: delete must not set a value")
        if action != "delete" and amount is None:
            raise SeedError(f"{row_num}: {action} requires a value")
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


def parse_breakdown_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the dimension breakdown overrides CSV.

    A blank ``parent_member`` is the undimensioned line; a blank
    ``normalized_label`` applies the row to every metric. Blank ``members``
    leaves the parent without breakdowns.
    """
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, BREAKDOWNS_CSV, companies):
        _require(row, ["company_id", "axis"], row_num)
        members = [m.strip() for m in (row.get("members") or "").split(";")]
        members = [m for m in members if m]
        if len(members) == 1:
            raise SeedError(f"{row_num}: members needs two entries or none")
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


def parse_kpi_definition_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the KPI catalog: one row per KPI, company 0 for a global one."""
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, KPI_DEFINITIONS_CSV, companies):
        _require(
            row,
            ["company_id", "kpi", "label", "category", "unit", "aggregation"],
            row_num,
        )
        aggregation = row["aggregation"].strip().lower()
        category = row["category"].strip().lower()
        if aggregation not in _KPI_AGGREGATIONS:
            raise SeedError(
                f"{row_num}: aggregation must be one of {_KPI_AGGREGATIONS}"
            )
        if category not in _KPI_CATEGORIES:
            raise SeedError(f"{row_num}: category must be one of {_KPI_CATEGORIES}")
        statement = _optional(row.get("statement"))
        statement_label = _optional(row.get("statement_label"))
        if (statement is None) != (statement_label is None):
            raise SeedError(f"{row_num}: statement and statement_label go together")
        check_prints = _parse_bool(row.get("check_prints"), row_num, "check_prints")
        if check_prints and statement is None:
            raise SeedError(
                f"{row_num}: check_prints needs the statement line to check "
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
            raise SeedError(f"{row_num}: bad {column} {pattern!r}: {e}") from e
    return pattern


def parse_kpi_mapping_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the row-label-to-KPI mappings; every pattern must compile."""
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, KPI_MAPPINGS_CSV, companies):
        _require(row, ["id", "company_id", "kpi", "row_pattern"], row_num)
        row_pattern = _pattern(row, "row_pattern", row_num)
        path_pattern = _pattern(row, "path_pattern", row_num)
        column_pattern = _pattern(row, "column_pattern", row_num)
        weight = _parse_decimal(row.get("weight"), row_num, "weight")
        column_kind = _optional(row.get("column_kind")) or "period"
        if column_kind not in ("period", "yoy", "other"):
            raise SeedError(f"{row_num}: column_kind must be period, yoy or other")
        if column_kind == "other" and not column_pattern:
            # An ``other`` column is a basis or an adjustment the header
            # names ("Adjusted*", "excluding these effects"): the mapping
            # says which.
            raise SeedError(f"{row_num}: column_kind other needs a column_pattern")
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


def parse_stock_split_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the stock split overrides. A ``pin`` (the default) adds a split
    or fixes its date and names the document that announced it; a ``delete``
    vetoes the split the sources show on that date and ratio, and its quote
    says why."""
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, STOCK_SPLIT_OVERRIDES_CSV, companies):
        _require(
            row,
            ["id", "company_id", "effective_date", "new_shares", "old_shares"],
            row_num,
        )
        action = (_optional(row.get("action")) or PIN).lower()
        if action not in (PIN, DELETE):
            raise SeedError(f"{row_num}: action must be {PIN} or {DELETE}")
        _require(row, ["source_url", "quote"] if action == PIN else ["quote"], row_num)
        new, old = (
            _parse_int(row[c], row_num, c) for c in ("new_shares", "old_shares")
        )
        if new <= 0 or old <= 0 or new == old:
            raise SeedError(f"{row_num}: a split changes the share count")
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


def parse_kpi_manual_fact_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the KPI figures entered by hand; each needs its source and quote."""
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, KPI_MANUAL_FACTS_CSV, companies):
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
            raise SeedError(f"{row_num}: kind must be actual or guidance")
        if method not in ("manual", "pattern"):
            raise SeedError(f"{row_num}: method must be manual or pattern")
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
            raise SeedError(f"{row_num}: an actual needs a value")
        if kind == "guidance" and all(
            record[c] is None for c in ("value", "low", "high")
        ):
            raise SeedError(f"{row_num}: guidance needs a value, low or high")
        _append(parsed, row_num, record)
    return parsed


def _optional_year(value: Optional[str], row_num: int, column: str) -> Optional[int]:
    return _parse_int(value, row_num, column) if _optional(value) else None


#: A key of ``entities.csv`` or ``activities.csv``: lower case, digits,
#: dashes and underscores (``huawei``, ``cloud_infrastructure``).
_GRAPH_KEY = re.compile(r"^[a-z0-9][a-z0-9_-]*$")
#: What an entity of ``entities.csv`` is (migration 0014's ENTITY_KINDS).
ENTITY_KINDS = ("company", "fund", "person", "government", "organization")
#: An alias's entity: a key of ``entities.csv``, an SEC registrant, or none.
_CIK_ENTITY = re.compile(r"^cik:[1-9][0-9]*$")
NO_ENTITY = "none"


def _global_only(row_num: object, company_id: int, file_name: str) -> None:
    if company_id != 0:
        raise SeedError(f"{row_num}: {file_name} holds global rows only (company_id 0)")


def parse_entity_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the counterparties no SEC filing number names (``entities.csv``,
    global): a key of its own, the name it goes by, its kind, and, where it
    has one, its LEI, which ``make entities-ingest`` reads GLEIF's names of
    (docs/entity-graph.md, section 9)."""
    from filings.entities.gleif import is_lei

    parsed: List[dict] = []
    for row_num, row in _source_rows(path, ENTITIES_CSV, companies):
        _require(row, ["company_id", "key", "name", "kind"], row_num)
        company_id = _parse_int(row["company_id"], row_num, "company_id")
        _global_only(row_num, company_id, ENTITIES_CSV)
        key = row["key"].strip()
        if not _GRAPH_KEY.match(key) or key == NO_ENTITY:
            raise SeedError(
                f"{row_num}: key {key!r} is lower case, digits, - and _ "
                f"(and not {NO_ENTITY!r})"
            )
        kind = row["kind"].strip().lower()
        if kind not in ENTITY_KINDS:
            raise SeedError(f"{row_num}: kind must be one of {', '.join(ENTITY_KINDS)}")
        lei = _optional(row.get("lei"))
        if lei is not None and not is_lei(lei.upper()):
            raise SeedError(f"{row_num}: {lei!r} is no LEI (20 characters)")
        country = _optional(row.get("country"))
        if country is not None and not re.match(r"^[A-Z]{2}$", country):
            raise SeedError(f"{row_num}: country is an ISO 3166 code: {country!r}")
        _append(
            parsed,
            row_num,
            {
                "company_id": company_id,
                "key": key,
                "name": row["name"].strip(),
                "kind": kind,
                "country": country,
                "lei": lei.upper() if lei else None,
                "note": _optional(row.get("note")),
            },
        )
    return parsed


def parse_entity_alias_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the names as printed and the entity each is
    (``entity-aliases.csv``): a key of ``entities.csv``, ``cik:<number>``,
    or ``none`` for a name that is no entity, and, for a CIK, the line of
    that company the name is (``member``: Costco's "Sam's Club"). Company
    0's rows hold for every document, a company's for its own, in
    ``from_year`` to ``to_year`` where given."""
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, ENTITY_ALIASES_CSV, companies):
        _require(row, ["company_id", "name", "entity"], row_num)
        entity = row["entity"].strip()
        if not (
            entity == NO_ENTITY or _CIK_ENTITY.match(entity) or _GRAPH_KEY.match(entity)
        ):
            raise SeedError(
                f"{row_num}: entity is a key of {ENTITIES_CSV}, cik:<number> or "
                f"{NO_ENTITY}, not {entity!r}"
            )
        member = (row.get("member") or "").strip()
        if member and not _CIK_ENTITY.match(entity):
            raise SeedError(
                f"{row_num}: member is a line of an onboarded company, so its "
                f"entity is cik:<number>, not {entity!r}"
            )
        from_year = _optional_year(row.get("from_year"), row_num, "from_year") or 0
        to_year = _optional_year(row.get("to_year"), row_num, "to_year")
        if to_year is not None and to_year < from_year:
            raise SeedError(f"{row_num}: to_year is before from_year")
        _append(
            parsed,
            row_num,
            {
                "company_id": _parse_int(row["company_id"], row_num, "company_id"),
                "name": row["name"].strip(),
                "entity": entity,
                "member": member,
                "from_year": from_year,
                "to_year": to_year,
                "note": _optional(row.get("note")),
            },
        )
    return parsed


def parse_activity_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the activities a company's or a line's business is tagged with
    (``activities.csv``, global): a key, a name, the parent activity it
    narrows, a description the model is shown, the words documents
    describe it with (a regular expression) and the closest NAICS 2022
    code."""
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, ACTIVITIES_CSV, companies):
        _require(row, ["company_id", "key", "name", "description", "pattern"], row_num)
        company_id = _parse_int(row["company_id"], row_num, "company_id")
        _global_only(row_num, company_id, ACTIVITIES_CSV)
        key = row["key"].strip()
        if not _GRAPH_KEY.match(key):
            raise SeedError(f"{row_num}: key {key!r} is lower case, digits, - and _")
        pattern = row["pattern"].strip()
        try:
            re.compile(pattern, re.I)
        except re.error as exc:
            raise SeedError(f"{row_num}: pattern does not compile: {exc}") from exc
        naics = _optional(row.get("naics"))
        if naics is not None and not re.match(r"^[0-9]{2,6}$", naics):
            raise SeedError(f"{row_num}: naics is 2 to 6 digits: {naics!r}")
        _append(
            parsed,
            row_num,
            {
                "company_id": company_id,
                "key": key,
                "name": row["name"].strip(),
                "parent": _optional(row.get("parent")),
                "description": row["description"].strip(),
                "pattern": pattern,
                "naics": naics,
            },
        )
    return parsed


def parse_ratio_input_source_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the lines, concepts and KPIs each ratio input is read from.

    ``source`` is ``statement`` (``concept`` on ``statement``), ``line`` (a
    key of the statements' standard lines), ``kpi`` (a KPI key), ``tagged``
    (a KPI of the notes' tagged facts, left out where ``statement`` prints
    its amount), ``input`` (another input's key), ``divide`` (another input,
    which the sum of its alternative's other rows is divided by) or
    ``none`` (the input does
    not apply to the company, in the row's years where it names any, which
    names nothing else). ``alternative`` and ``weight`` default to 1, a
    ``required`` row must have a figure for its alternative to apply,
    ``agrees_with`` names an input the alternative's figure must agree with,
    and ``approximate`` marks an alternative that stands in for a figure
    the company does not state (:mod:`filings.ratios.inputs`).
    """
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, RATIO_INPUT_SOURCES_CSV, companies):
        _require(row, ["company_id", "input", "source"], row_num)
        source = row["source"].strip().lower()
        if source not in ratio_inputs.SOURCES:
            raise SeedError(
                f"{row_num}: source must be one of "
                f"{', '.join(ratio_inputs.SOURCES)}, not {source!r}"
            )
        statement = _optional(row.get("statement"))
        concept = _optional(row.get("concept"))
        approximate = _parse_bool(row.get("approximate"), row_num, "approximate")
        if source == ratio_inputs.NONE:
            if statement or concept or _optional(row.get("weight")):
                raise SeedError(
                    f"{row_num}: a none row names no statement, concept or weight"
                )
            if approximate:
                raise SeedError(f"{row_num}: a none row is not approximate")
        else:
            _require(row, ["concept"], row_num)
        if source in (ratio_inputs.STATEMENT, ratio_inputs.TAGGED):
            if statement not in STATEMENT_NAMES:
                raise SeedError(
                    f"{row_num}: statement must be one of "
                    f"{', '.join(STATEMENT_NAMES)}, not {statement!r}"
                )
        elif statement is not None:
            raise SeedError(
                f"{row_num}: only a statement or tagged row names a statement"
            )
        alternative = (
            _parse_int(row["alternative"], row_num, "alternative")
            if _optional(row.get("alternative"))
            else 1
        )
        if alternative < 1:
            raise SeedError(f"{row_num}: alternative counts from 1")
        from_year = _optional_year(row.get("from_year"), row_num, "from_year")
        to_year = _optional_year(row.get("to_year"), row_num, "to_year")
        if from_year is not None and to_year is not None and from_year > to_year:
            raise SeedError(f"{row_num}: from_year is after to_year")
        weight = _parse_decimal(row.get("weight"), row_num, "weight")
        _append(
            parsed,
            row_num,
            {
                "company_id": _parse_int(row["company_id"], row_num, "company_id"),
                "input": row["input"].strip(),
                "alternative": alternative,
                "source": source,
                "statement": statement,
                "concept": concept,
                "weight": Decimal(1) if weight is None else weight,
                "required": _parse_bool(row.get("required"), row_num, "required"),
                "from_year": from_year,
                "to_year": to_year,
                "agrees_with": _optional(row.get("agrees_with")),
                "approximate": approximate,
                "note": _optional(row.get("note")),
            },
        )
    return parsed


#: A site a manual estimate names: a lower-case word (``wallstreetzen``).
_SITE = re.compile(r"^[a-z0-9][a-z0-9_.-]*$")
_CURRENCY = re.compile(r"^[A-Z]{3}$")


def parse_manual_estimate_rows(
    path: Optional[Path] = None, companies: Optional[Iterable[int]] = None
) -> List[dict]:
    """Parse the consensus an agent read from public pages
    (``manual-estimates.csv``, docs/estimates.md section 11).

    Each row is one figure as the page printed it on ``as_of``: an EPS or
    revenue mean for a fiscal quarter (1-4) or year (0) the company's
    calendar names, or a long-term EPS growth rate as a fraction (no
    period). It names a ticker ``company-ids.csv`` lists for its company,
    a day not in the future, a fiscal year at most six ahead, a range that
    holds the mean, and the page's URL and words.
    """
    from filings.company_ids import company_id_by_ticker

    listed = company_id_by_ticker()
    today = date.today()
    parsed: List[dict] = []
    for row_num, row in _source_rows(path, MANUAL_ESTIMATES_CSV, companies):
        _require(
            row,
            [
                "id",
                "company_id",
                "ticker",
                "as_of",
                "metric",
                "mean",
                "source",
                "source_url",
                "quote",
            ],
            row_num,
        )
        company_id = _parse_int(row["company_id"], row_num, "company_id")
        ticker = row["ticker"].strip().upper()
        if listed.get(ticker) != company_id:
            raise SeedError(
                f"{row_num}: ticker {ticker!r} is not one company-ids.csv lists "
                f"for company {company_id}"
            )
        as_of = cast(date, _parse_date(row["as_of"], row_num, "as_of"))
        if as_of > today:
            raise SeedError(f"{row_num}: as_of {as_of} is in the future")
        metric = row["metric"].strip().lower()
        if metric not in METRICS:
            raise SeedError(
                f"{row_num}: metric must be one of {', '.join(METRICS)}, "
                f"not {metric!r}"
            )
        mean = cast(Decimal, _parse_decimal(row["mean"], row_num, "mean"))
        low = _parse_decimal(row.get("low"), row_num, "low")
        high = _parse_decimal(row.get("high"), row_num, "high")
        currency = _optional(row.get("currency"))
        year_cell = _optional(row.get("fiscal_year"))
        quarter_cell = _optional(row.get("fiscal_quarter"))
        if metric == EPS_GROWTH_LONG_TERM:
            if year_cell or quarter_cell:
                raise SeedError(
                    f"{row_num}: a long-term growth rate names no fiscal period"
                )
            if abs(mean) >= 1:
                raise SeedError(
                    f"{row_num}: a growth rate is a fraction (8.56% is 0.0856), "
                    f"not {mean}"
                )
            fiscal_year = fiscal_quarter = None
        else:
            if year_cell is None or quarter_cell is None:
                raise SeedError(
                    f"{row_num}: an {metric} figure names its fiscal_year and "
                    f"fiscal_quarter ({WHOLE_YEAR} for the year)"
                )
            fiscal_year = _parse_int(year_cell, row_num, "fiscal_year")
            fiscal_quarter = _parse_int(quarter_cell, row_num, "fiscal_quarter")
            if not WHOLE_YEAR <= fiscal_quarter <= 4:
                raise SeedError(
                    f"{row_num}: fiscal_quarter is 1-4, or {WHOLE_YEAR} for the year"
                )
            if not as_of.year - 1 <= fiscal_year <= as_of.year + AHEAD_YEARS:
                raise SeedError(
                    f"{row_num}: fiscal_year {fiscal_year} is not ahead of "
                    f"{as_of}, at most {AHEAD_YEARS} years"
                )
            if currency is None or not _CURRENCY.match(currency):
                raise SeedError(
                    f"{row_num}: currency is the ISO code the page prints the "
                    f"figure in (USD), not {currency!r}"
                )
            if metric == REVENUE and mean <= 0:
                raise SeedError(f"{row_num}: revenue {mean} is not positive")
        if (low is not None and low > mean) or (high is not None and high < mean):
            raise SeedError(f"{row_num}: the range {low} to {high} misses {mean}")
        analysts_cell = _optional(row.get("analysts"))
        analysts = (
            _parse_int(analysts_cell, row_num, "analysts") if analysts_cell else None
        )
        if analysts is not None and analysts < 1:
            raise SeedError(f"{row_num}: analysts counts from 1")
        source = row["source"].strip().lower()
        if not _SITE.match(source):
            raise SeedError(
                f"{row_num}: source names the site in one lower-case word "
                f"(wallstreetzen), not {source!r}"
            )
        url = row["source_url"].strip()
        if not url.startswith(("https://", "http://")):
            raise SeedError(f"{row_num}: source_url {url!r} is no web address")
        _append(
            parsed,
            row_num,
            {
                "id": _parse_int(row["id"], row_num, "id"),
                "company_id": company_id,
                "ticker": ticker,
                "as_of": as_of,
                "metric": metric,
                "fiscal_year": fiscal_year,
                "fiscal_quarter": fiscal_quarter,
                "mean": mean,
                "low": low,
                "high": high,
                "analysts": analysts,
                "currency": currency,
                "source": source,
                "source_url": url,
                "quote": row["quote"].strip(),
                "note": _optional(row.get("note")),
            },
        )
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
    # One figure of one period as one site printed it on one day.
    "manual_estimates": lambda r: (
        r["company_id"],
        r["ticker"],
        r["as_of"],
        r["metric"],
        r["fiscal_year"],
        r["fiscal_quarter"],
        r["source"],
    ),
    "ratio_input_sources": lambda r: (
        r["company_id"],
        r["input"],
        r["alternative"],
        r["source"],
        r["statement"],
        r["concept"],
        r["from_year"],
    ),
    "entities": lambda r: (r["company_id"], r["key"]),
    # The table's key; the loader also refuses two rows that differ in case.
    "entity_aliases": lambda r: (r["company_id"], r["name"].casefold(), r["from_year"]),
    "activities": lambda r: (r["company_id"], r["key"]),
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
    path: Optional[Path] = None,
    companies: AbstractSet[int] = frozenset(),
    scope: Optional[Iterable[int]] = None,
) -> List[str]:
    """What is wrong with ``ir-sources.csv``: an unknown kind is skipped by
    :func:`filings.documents.ir.discover`, so a typo there reads nothing.
    ``path`` reads one file, else every company's (``scope``'s when given)."""
    from filings.documents.ir import KINDS

    errors: List[str] = []
    for row_num, row in _source_rows(path, IR_SOURCES_CSV, scope, comments=True):
        company = (row.get("company_id") or "").strip()
        where = str(row_num)
        if not company.isdigit():
            errors.append(f"{where}: company_id {company!r} is not a number")
            continue
        if companies and int(company) not in companies:
            errors.append(f"{where}: company_id {company} is not in company-ids.csv")
        owner = getattr(row_num, "owner", None)
        if owner is not None and int(company) != owner:
            errors.append(
                f"{where}: company_id {company} in the folder of company {owner}"
            )
        kind = (row.get("kind") or "").strip()
        if kind not in KINDS:
            errors.append(f"{where}: kind {kind!r} is not one of {sorted(KINDS)}")
        if not (row.get("url") or "").strip():
            errors.append(f"{where}: url is blank")
    return errors


def _listed_ticker_errors(
    where: str,
    row: Dict[str, str],
    companies: AbstractSet[int],
    owner: Optional[int],
) -> List[str]:
    """A price file's row names a pinned company, in its own folder, and
    one of the tickers ``company-ids.csv`` lists for it."""
    from filings.company_ids import company_id_by_ticker

    company = (row.get("company_id") or "").strip()
    if not company.isdigit():
        return [f"{where}: company_id {company!r} is not a number"]
    errors = []
    if companies and int(company) not in companies:
        errors.append(f"{where}: company_id {company} is not in company-ids.csv")
    if owner is not None and int(company) != owner:
        errors.append(f"{where}: company_id {company} in the folder of company {owner}")
    ticker = (row.get("ticker") or "").strip().upper()
    if company_id_by_ticker().get(ticker) != int(company):
        errors.append(
            f"{where}: ticker {ticker!r} is not one company-ids.csv lists for "
            f"company {company}"
        )
    return errors


def price_listing_errors(
    path: Optional[Path] = None,
    companies: AbstractSet[int] = frozenset(),
    scope: Optional[Iterable[int]] = None,
) -> List[str]:
    """What is wrong with ``price-listings.csv``, read by ``make
    prices-ingest``. ``path`` reads one file, else every company's
    (``scope``'s when given)."""
    from filings.market.prices.listings import (
        FALSE,
        LISTINGS_CSV,
        LISTINGS_HEADER,
        TRUE,
    )

    errors: List[str] = []
    paths = (
        [path]
        if path is not None
        else [f.path for f in _owned_files(LISTINGS_CSV, scope)]
    )
    for read in paths:
        if tuple(_header(read)) != LISTINGS_HEADER:
            errors.append(
                f"{read.parent.name}/{read.name}: header is not "
                f"{','.join(LISTINGS_HEADER)}"
            )
    seen: Set[tuple] = set()
    for row_num, row in _source_rows(path, LISTINGS_CSV, scope, comments=True):
        where = str(row_num)
        errors += _listed_ticker_errors(
            where, row, companies, getattr(row_num, "owner", None)
        )
        priced = (row.get("priced") or "").strip().lower()
        if priced not in (TRUE, FALSE):
            errors.append(f"{where}: priced {priced!r} is not true or false")
        units = (row.get("ordinary_per_unit") or "").strip()
        if units and not _positive(units):
            errors.append(
                f"{where}: ordinary_per_unit {units!r} is not a positive number "
                "(blank is 1)"
            )
        key = ((row.get("company_id") or "").strip(), (row.get("ticker") or "").upper())
        if key in seen:
            errors.append(f"{where}: ticker {key[1]} is listed twice")
        seen.add(key)
    return errors


def _positive(text: str) -> bool:
    try:
        return Decimal(text) > 0
    except InvalidOperation:
        return False


def price_split_errors(
    path: Optional[Path] = None,
    companies: AbstractSet[int] = frozenset(),
    scope: Optional[Iterable[int]] = None,
) -> List[str]:
    """What is wrong with ``price-splits.csv``: a split the price provider
    applies without listing it moves every price before it, so it must be
    dated, sized and sourced."""
    from filings.market.prices.listings import SPLITS_CSV

    errors: List[str] = []
    seen: Set[tuple] = set()
    for row_num, row in _source_rows(path, SPLITS_CSV, scope, comments=True):
        where = str(row_num)
        errors += _listed_ticker_errors(
            where, row, companies, getattr(row_num, "owner", None)
        )
        ex_date = (row.get("ex_date") or "").strip()
        try:
            date.fromisoformat(ex_date)
        except ValueError:
            errors.append(f"{where}: ex_date {ex_date!r} is not a date (YYYY-MM-DD)")
        new, old = ((row.get(k) or "").strip() for k in ("new_shares", "old_shares"))
        if not (_positive(new) and _positive(old)):
            errors.append(
                f"{where}: new_shares {new!r} and old_shares {old!r} must be "
                "positive numbers"
            )
        elif Decimal(new) == Decimal(old):
            errors.append(f"{where}: {new} for {old} changes no share count")
        for column in ("source_url", "quote"):
            if not (row.get(column) or "").strip():
                errors.append(f"{where}: {column} is blank; name the document")
        key = (
            (row.get("company_id") or "").strip(),
            (row.get("ticker") or "").strip().upper(),
            ex_date,
        )
        if key in seen:
            errors.append(f"{where}: a second split of {key[1]} on {ex_date}")
        seen.add(key)
    return errors


def estimates_universe_errors(
    path: Optional[Path] = None, scope: Optional[Iterable[int]] = None
) -> List[str]:
    """What is wrong with ``estimates-universe.csv``, the listings the
    estimates capture asks for (docs/estimates.md, section 18). It is one
    file for every company, like the global rows: a run on some companies
    checks only that it asks for their first tickers. A missing file is no
    universe yet."""
    from filings.company_ids import first_tickers
    from filings.market.estimates.universe import SEED_PATH, errors

    path = path or SEED_PATH
    if not path.exists():
        return []
    tickers = first_tickers()
    found = errors(path.read_text(encoding="utf-8"), tickers, path.name)
    if scope is None or 0 in set(scope):
        return found
    mine = {f"company {c}'s ticker" for c in set(scope)}
    return [e for e in found if any(m in e for m in mine)]


def _date_or_none(text: str) -> Optional[date]:
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def archive_symbol_errors(
    path: Optional[Path] = None,
    companies: AbstractSet[int] = frozenset(),
    scope: Optional[Iterable[int]] = None,
) -> List[str]:
    """What is wrong with ``archive-symbols.csv``, read by the archive
    backfill: a former symbol's pages stand for the listing inside its
    dates, and the listing's own pages there are not read, so each span is
    dated, names another symbol, says why, and overlaps no other span of
    its ticker."""
    from filings.market.estimates.symbols import ARCHIVE_SYMBOLS_CSV

    errors: List[str] = []
    spans: Dict[tuple, List[tuple]] = {}
    for row_num, row in _source_rows(path, ARCHIVE_SYMBOLS_CSV, scope, comments=True):
        where = str(row_num)
        errors += _listed_ticker_errors(
            where, row, companies, getattr(row_num, "owner", None)
        )
        ticker = (row.get("ticker") or "").strip().upper()
        symbol = (row.get("symbol") or "").strip().upper()
        if not re.fullmatch(r"[A-Z0-9][A-Z0-9.\-]*", symbol):
            errors.append(f"{where}: symbol {symbol!r} is not a ticker symbol")
        elif symbol == ticker:
            errors.append(f"{where}: symbol {symbol} is the ticker itself")
        start_text = (row.get("from_date") or "").strip()
        end_text = (row.get("to_date") or "").strip()
        start = _date_or_none(start_text) if start_text else None
        end = _date_or_none(end_text)
        if start_text and start is None:
            errors.append(
                f"{where}: from_date {start_text!r} is not a date (YYYY-MM-DD)"
            )
        if end is None:
            errors.append(
                f"{where}: to_date {end_text!r} is not a date (YYYY-MM-DD); a "
                "former symbol ended"
            )
        elif start is not None and start > end:
            errors.append(f"{where}: from_date {start} is after to_date {end}")
        if not (row.get("note") or "").strip():
            errors.append(f"{where}: note is blank; say when the ticker changed")
        if end is None or (start_text and start is None):
            continue
        key = ((row.get("company_id") or "").strip(), ticker)
        low = start or date.min
        for other_low, other_end, other_symbol in spans.get(key, []):
            if low <= other_end and other_low <= end:
                errors.append(
                    f"{where}: {symbol}'s dates overlap {other_symbol}'s for {ticker}"
                )
        spans.setdefault(key, []).append((low, end, symbol))
    return errors


#: Tables whose CSV carries ``id``: each company takes ids from its own block
#: (:func:`filings.core.override_files.id_block`).
_ID_TABLES = (
    "facts",
    "kpi_mappings",
    "kpi_manual_facts",
    "stock_split_overrides",
    "manual_estimates",
)


def validate(
    parsed: Dict[str, List[dict]],
    companies: Set[int],
    catalog: Optional[Set[tuple]] = None,
    check_kpis: bool = True,
    entity_keys: Optional[Set[str]] = None,
    check_entities: bool = True,
) -> List[str]:
    """Every problem across rows: one message per problem, empty when none.

    ``parsed`` is keyed by the ``--tables`` names. A check that needs
    another file (a mapping's KPI needs the catalog) runs when both are
    given. ``catalog`` adds ``(company_id, kpi)`` keys a mapping may name
    beyond the parsed definitions, read but not checked here (the global
    catalog in a load of one company); ``check_kpis`` false skips the KPI
    names, when that catalog could not be read. ``entity_keys`` and
    ``check_entities`` do the same for the keys of ``entities.csv`` an
    alias may name (the global file in a load of some companies).
    """
    errors: List[str] = []
    for name, rows in parsed.items():
        label = TABLE_CHOICES[name][1]
        seen: Dict[tuple, object] = {}
        for index, row in enumerate(rows):
            row.setdefault("_row", index + 2)
            where = _where(row, label)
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
            if name in _ID_TABLES and row["id"] // ID_BLOCK != row["company_id"]:
                start = row["company_id"] * ID_BLOCK
                errors.append(
                    f"{where}: id {row['id']} is outside company "
                    f"{row['company_id']}'s ids, {max(start, 1)} to "
                    f"{start + ID_BLOCK - 1}; take the next id of its file"
                )
            key = _KEYS[name](row)
            if key in seen:
                first = seen[key]
                same = isinstance(first, Line) and first.file == getattr(
                    row["_row"], "file", None
                )
                shown = (
                    f"row {int(cast(int, first))}"
                    if same
                    else _where({"_row": first}, label)
                )
                errors.append(f"{where}: repeats the key of {shown}: {key}")
            else:
                seen[key] = row["_row"]
        if name == "concept":
            errors.extend(_concept_link_errors(rows, label))
        if name == "ratio_input_sources":
            errors.extend(_ratio_input_errors(rows, label))
    errors.extend(_graph_errors(parsed, entity_keys, check_entities))
    if "kpi_definitions" in parsed or catalog is not None:
        catalog = set(catalog or ()) | {
            (r["company_id"], r["kpi"]) for r in parsed.get("kpi_definitions", ())
        }
        for row in parsed.get("kpi_definitions", ()):
            # A KPI is bound to a line the statements publish, by the
            # statement and label that line is shown under.
            statement, bound = row.get("statement"), row.get("statement_label")
            if statement is not None and line_key(statement, bound) is None:
                lines = "; ".join(f"{v.statement} / {v.label}" for v in LINES.values())
                errors.append(
                    f"{_where(row, KPI_DEFINITIONS_CSV)}: the "
                    f"statements publish no line {bound!r} on {statement!r}. "
                    f"They publish: {lines} (filings/refresh/published.py)"
                )
        for name in _KPI_NAMING if check_kpis else ():
            label = TABLE_CHOICES[name][1]
            for row in parsed.get(name, ()):
                if name == "ratio_input_sources":
                    if row["source"] not in (ratio_inputs.KPI, ratio_inputs.TAGGED):
                        continue
                    kpi = row["concept"]
                else:
                    kpi = row["kpi"]
                if kpi == _IGNORE_KPI and name == "kpi_mappings":
                    continue
                if (0, kpi) not in catalog and (row["company_id"], kpi) not in catalog:
                    errors.append(
                        f"{_where(row, label)}: KPI {kpi!r} is not in "
                        f"kpi-definitions.csv for company {row['company_id']} or 0"
                    )
    return errors


def _graph_errors(
    parsed: Dict[str, List[dict]],
    entity_keys: Optional[Set[str]] = None,
    check_entities: bool = True,
) -> List[str]:
    """An alias naming an entity ``entities.csv`` does not pin, and an
    activity whose parent ``activities.csv`` does not hold; each where the
    file it needs was read, or given as lookup data (``entity_keys``)."""
    errors: List[str] = []
    if check_entities and ("entities" in parsed or entity_keys is not None):
        keys = set(entity_keys or ()) | {r["key"] for r in parsed.get("entities", ())}
        for row in parsed.get("entity_aliases", ()):
            entity = row["entity"]
            if entity == NO_ENTITY or _CIK_ENTITY.match(entity) or entity in keys:
                continue
            errors.append(
                f"{_where(row, ENTITY_ALIASES_CSV)}: entity {entity!r} is not a "
                f"key of {ENTITIES_CSV}"
            )
    activities = {r["key"] for r in parsed.get("activities", ())}
    for row in parsed.get("activities", ()):
        if row["parent"] is not None and row["parent"] not in activities:
            errors.append(
                f"{_where(row, ACTIVITIES_CSV)}: parent {row['parent']!r} is not an "
                f"activity of {ACTIVITIES_CSV}"
            )
    return errors


#: Tables whose rows name a KPI of the catalog.
_KPI_NAMING = ("kpi_mappings", "kpi_manual_facts", "ratio_input_sources")


def _ratio_input_errors(rows: List[dict], label: str) -> List[str]:
    """An input the catalog has, a line the statements publish, an input
    read or agreed with by another that exists, one ``agrees_with`` per
    alternative, an unbounded ``none`` row alone for its company and input,
    and no company whose inputs read each other round a cycle."""
    errors = []
    for row in rows:
        where = _where(row, label)
        if row["input"] not in INPUTS:
            errors.append(
                f"{where}: input {row['input']!r} is not in the catalog "
                "(filings/ratios/catalog.py)"
            )
        agrees = row.get("agrees_with")
        if agrees is not None and agrees not in INPUTS:
            errors.append(
                f"{where}: agrees with input {agrees!r}, which no catalog has"
            )
        if agrees is not None and row["source"] == ratio_inputs.NONE:
            errors.append(f"{where}: a none row agrees with nothing")
        if row["source"] == ratio_inputs.LINE and row["concept"] not in LINES:
            errors.append(
                f"{where}: the statements publish no line {row['concept']!r}; "
                f"they publish {', '.join(LINES)}"
            )
        if row["source"] in ratio_inputs.READS_INPUT and row["concept"] not in INPUTS:
            errors.append(
                f"{where}: reads input {row['concept']!r}, which no catalog has"
            )
        if row["source"] == ratio_inputs.NONE and row["company_id"] == 0:
            errors.append(f"{where}: a none row is a company's, never global")
    by_owner: Dict[tuple, List[dict]] = {}
    for row in rows:
        by_owner.setdefault((row["company_id"], row["input"]), []).append(row)

    def unbounded_none(r: dict) -> bool:
        return (
            r["source"] == ratio_inputs.NONE
            and r["from_year"] is None
            and r["to_year"] is None
        )

    for (company, key), found in by_owner.items():
        if len(found) > 1 and any(unbounded_none(r) for r in found):
            errors.append(
                f"{_where(found[0], label)}: company {company} marks {key!r} none "
                "and reads it too; keep one, or bound the none row by years"
            )
        named: Dict[int, set] = {}
        for r in found:
            if r["source"] != ratio_inputs.NONE:
                named.setdefault(r["alternative"], set()).add(r.get("agrees_with"))
        for alternative, agrees in sorted(named.items()):
            if len(agrees) > 1:
                errors.append(
                    f"{_where(found[0], label)}: company {company}'s {key!r} "
                    f"alternative {alternative} names agrees_with on some rows "
                    "and not others, or two inputs; name one on every row"
                )
            members = [
                r
                for r in found
                if r["alternative"] == alternative and r["source"] != ratio_inputs.NONE
            ]
            divisors = [r for r in members if r["source"] == ratio_inputs.DIVIDE]
            if divisors and (len(divisors) > 1 or len(members) == len(divisors)):
                errors.append(
                    f"{_where(found[0], label)}: company {company}'s {key!r} "
                    f"alternative {alternative} needs one divide row and at "
                    "least one row it divides"
                )
    # Each company's inputs as its refresh reads them: its own rows of an
    # input in place of the global ones.
    owners = sorted({r["company_id"] for r in rows})
    for company in owners:
        effective: Dict[str, List[dict]] = {}
        for owner in (0, company):
            own: Dict[str, List[dict]] = {}
            for row in rows:
                if row["company_id"] == owner and not (
                    row["source"] == ratio_inputs.NONE and not unbounded_none(row)
                ):
                    own.setdefault(row["input"], []).append(row)
            effective.update(own)
        sources = {
            key: [
                ratio_inputs.Source(
                    id=0,
                    company_id=company,
                    input=key,
                    alternative=r["alternative"],
                    source=r["source"],
                    statement=r["statement"],
                    concept=r["concept"],
                    weight=r["weight"],
                    required=r["required"],
                    from_year=r["from_year"],
                    to_year=r["to_year"],
                    note=r["note"],
                    agrees_with=r.get("agrees_with"),
                    approximate=bool(r.get("approximate")),
                )
                for r in found
            ]
            for key, found in effective.items()
            if not any(unbounded_none(r) for r in found)
        }
        try:
            ratio_inputs.in_order(sources)
        except ValueError as e:
            errors.append(f"{label}: company {company}: {e}")
    return errors


def _concept_link_errors(rows: List[dict], label: str) -> List[str]:
    """A parent or section a row names must be a row of its company and
    statement, and a row under a parent needs its weight there."""
    declared = {(r["company_id"], r["statement"], r["concept"]) for r in rows}
    errors = []
    for row in rows:
        where = _where(row, label)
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


def parse_all(
    tables: Sequence[str], companies: Optional[Iterable[int]] = None
) -> Dict[str, List[dict]]:
    """Every selected CSV parsed, each row carrying its line as ``_row``:
    every owner's files, or only ``companies``' (0 is ``global/``)."""
    scope = None if companies is None else sorted(set(companies))
    return {name: _PARSERS[name][1](companies=scope) for name in tables}


def _catalog_keys(companies: Optional[List[int]]) -> Optional[Set[tuple]]:
    """``(company_id, kpi)`` of the catalog files of ``companies`` (every
    owner's when None), read as lookup data: ``None`` when a file of a load
    of some companies does not parse, so a half-finished edit of the global
    catalog blocks no company's load (a whole load still fails on it)."""
    try:
        rows = parse_kpi_definition_rows(companies=companies)
    except SeedError as e:
        if companies is None:
            raise
        logger.warning(
            "the catalog of companies %s does not parse, so KPI names are not "
            "checked against it: %s",
            companies,
            e,
        )
        return None
    return {(r["company_id"], r["kpi"]) for r in rows}


def _entity_keys(companies: Optional[Iterable[int]]) -> Optional[Set[str]]:
    """The keys of ``entities.csv`` (global rows only), read as lookup data
    for the aliases of a load that does not parse that file: ``None`` when
    it does not parse in a load of some companies, so a half-finished edit
    of the global file blocks no company's load (a whole load still fails
    on it)."""
    try:
        rows = parse_entity_rows(companies=[0])
    except SeedError as e:
        if companies is None:
            raise
        logger.warning(
            "%s does not parse, so the entities the aliases of companies %s "
            "name are not checked against it: %s",
            ENTITIES_CSV,
            companies,
            e,
        )
        return None
    return {r["key"] for r in rows}


def check(
    tables: Sequence[str], companies: Optional[Iterable[int]] = None
) -> Dict[str, List[dict]]:
    """Parse and validate the selected CSVs, every owner's or only
    ``companies``'; raise :class:`SeedError` with every problem at once.
    The catalog (``companies``' and the global one) is read for the KPI
    checks even when it is not being loaded, as lookup data, and another
    company's files are not read: a run on one company never fails on
    another's edit. ``companies`` must be pinned in company-ids.csv (0 is
    the global rows)."""
    pinned = read_company_ids()
    if companies is not None:
        unpinned = sorted(set(companies) - pinned - {0})
        if unpinned:
            raise SeedError(
                f"company id(s) {', '.join(map(str, unpinned))} are not in "
                f"{COMPANY_IDS_CSV.name}; nothing was loaded"
            )
    parsed = parse_all(tables, companies)
    # The catalog files not being loaded that a mapping may name: every
    # owner's or ``companies``' and the global one when the catalog is not
    # loaded, the global one when it is loaded for some companies only.
    lookup: Optional[Set[tuple]] = None
    check_kpis = True
    if set(_KPI_NAMING) & set(tables):
        if "kpi_definitions" not in parsed:
            others = None if companies is None else sorted({0, *companies})
        else:
            others = [] if companies is None or 0 in companies else [0]
        if others is None or others:
            lookup = _catalog_keys(others)
            check_kpis = lookup is not None
    # An alias may name an entity of the global entities.csv, which a load
    # of some companies does not parse (it holds global rows only).
    entity_keys: Optional[Set[str]] = None
    check_entities = True
    if "entity_aliases" in tables and not (
        "entities" in parsed and (companies is None or 0 in companies)
    ):
        entity_keys = _entity_keys(companies)
        check_entities = entity_keys is not None
    errors = validate(parsed, pinned, lookup, check_kpis, entity_keys, check_entities)
    errors += ir_source_errors(companies=pinned, scope=companies)
    errors += price_listing_errors(companies=pinned, scope=companies)
    errors += price_split_errors(companies=pinned, scope=companies)
    errors += archive_symbol_errors(companies=pinned, scope=companies)
    errors += estimates_universe_errors(scope=companies)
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


async def _sync_concept(
    conn: AsyncConnection, table: Table, rows: List[dict], scope: Optional[list]
) -> None:
    """Replace concept overrides, deferring self-referencing columns.

    ``parent_concept`` and ``abstract_concept`` are foreign keys back into this
    same table, so rows are inserted without them and wired up afterwards. That
    avoids having to order the inserts parent-first. A parent is always a row
    of the same company, so one company's rows are replaced alone.
    """
    await conn.execute(_delete(table, scope))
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


def _delete(table: Table, scope: Optional[list]) -> Delete:
    """Delete the whole table, or only ``scope``'s companies' rows."""
    if scope is None:
        return table.delete()
    return table.delete().where(table.c.company_id.in_(scope))


async def _sync_simple(
    conn: AsyncConnection, table: Table, rows: List[dict], scope: Optional[list]
) -> None:
    """Replace a table that has no self-referencing foreign keys, or only
    ``scope``'s companies' rows of it."""
    await conn.execute(_delete(table, scope))
    if rows:
        await conn.execute(table.insert(), _db_rows(rows))


async def _raise_sequence(conn: AsyncConnection, table_name: str) -> None:
    """Move the id sequence past the ids the CSV wrote, never back.

    A load of another company running at once has written ids this
    transaction cannot see, so the sequence is only raised, and read and
    moved under the table's lock, held until commit: every load takes the
    tables in one order, so two never wait on each other in a circle.
    """
    name = qualified(table_name)
    sequence = f"pg_get_serial_sequence('{name}', 'id')::regclass"
    await conn.execute(
        sa_text("SELECT pg_advisory_xact_lock(:ns, hashtext(:name))"),
        {"ns": TABLE_LOCK, "name": name},
    )
    await conn.execute(
        sa_text(
            f"SELECT setval({sequence}, m) FROM (SELECT MAX(id) AS m FROM {name}) t "
            f"WHERE m > COALESCE(pg_sequence_last_value({sequence}), 0)"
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
    "ratio_input_sources": (
        RATIO_INPUT_SOURCES_TABLE,
        parse_ratio_input_source_rows,
    ),
    "manual_estimates": (MANUAL_ESTIMATES_TABLE, parse_manual_estimate_rows),
    "entities": (ENTITIES_TABLE, parse_entity_rows),
    "entity_aliases": (ENTITY_ALIASES_TABLE, parse_entity_alias_rows),
    "activities": (ACTIVITIES_TABLE, parse_activity_rows),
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
    """The column order of the repo CSV for ``name``: every file of it has
    the same header (:func:`_owned_files`)."""
    found = override_files.files(_EXPORTED[name])
    if not found:
        raise SeedError(f"no {_EXPORTED[name]} under migrations/data")
    return _header(found[0].path)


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
    admin API exports parses back to the same rows, so one company's export
    can replace its file (``companies/<ticker>/``, or ``global/`` for
    company 0) and ``make overrides-load COMPANY_IDS=<id>`` is a no-op.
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
    conn: AsyncConnection,
    table: Table,
    columns: Sequence[str],
    scope: Optional[list] = None,
) -> Counter:
    """The table's rows on ``columns``, counted: what a load changes; only
    ``scope``'s companies' when given."""
    query = select(*(table.c[c] for c in columns))
    if scope is not None:
        query = query.where(table.c.company_id.in_(scope))
    result = await conn.execute(query)
    return Counter(tuple(_hashable(v) for v in row) for row in result)


async def _by_company(
    conn: AsyncConnection, table: Table, columns: Sequence[str]
) -> Dict[int, Counter]:
    """The table's rows on ``columns``, counted per company."""
    result = await conn.execute(
        select(table.c.company_id, *(table.c[c] for c in columns))
    )
    found: Dict[int, Counter] = {}
    for row in result:
        found.setdefault(row[0], Counter())[tuple(_hashable(v) for v in row[1:])] += 1
    return found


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
    table_name VARCHAR NOT NULL,
    company_id INTEGER NOT NULL,
    content_hash VARCHAR NOT NULL,
    row_count INTEGER NOT NULL,
    loaded_at TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (table_name, company_id)
)
"""
#: ``override_loads`` as it was before loads were per company: one hash per
#: table, kept under this company id until the next load replaces it.
_WHOLE_TABLE = -1
_PER_COMPANY_LOADS = f"""
ALTER TABLE {qualified(LOADS_TABLE)} ADD COLUMN company_id INTEGER NOT NULL
    DEFAULT {_WHOLE_TABLE};
ALTER TABLE {qualified(LOADS_TABLE)} ALTER COLUMN company_id DROP DEFAULT;
ALTER TABLE {qualified(LOADS_TABLE)} DROP CONSTRAINT override_loads_pkey;
ALTER TABLE {qualified(LOADS_TABLE)} ADD PRIMARY KEY (table_name, company_id);
"""


async def _ensure_loads(conn: AsyncConnection, metadata: MetaData) -> Table:
    """``override_loads``, created or moved to one row per company.

    Two loads that start at once may both find it missing or on the old
    shape: the first takes the lock until it commits, and the second
    looks again once it has the lock, and finds it done."""

    async def ready() -> bool:
        return bool(
            await conn.scalar(
                sa_text(
                    "SELECT count(*) FROM information_schema.columns "
                    "WHERE table_schema = 'config' AND table_name = :table "
                    "AND column_name = 'company_id'"
                ),
                {"table": LOADS_TABLE},
            )
        )

    if not await ready():
        await conn.execute(
            sa_text("SELECT pg_advisory_xact_lock(:ns, hashtext(:name))"),
            {"ns": TABLE_LOCK, "name": qualified(LOADS_TABLE)},
        )
        exists = await conn.scalar(
            sa_text("SELECT to_regclass(:name) IS NOT NULL"),
            {"name": qualified(LOADS_TABLE)},
        )
        if not exists:
            await conn.execute(sa_text(_CREATE_LOADS))
        elif not await ready():
            for statement in _PER_COMPANY_LOADS.strip().split(";"):
                if statement.strip():
                    await conn.execute(sa_text(statement))
    reflected = await conn.run_sync(
        lambda sync_conn: reflect(sync_conn, metadata, only=[LOADS_TABLE])
    )
    return cast(Table, reflected[LOADS_TABLE])


async def _recorded_hashes(conn: AsyncConnection, loads: Table) -> Dict[tuple, str]:
    result = await conn.execute(
        select(loads.c.table_name, loads.c.company_id, loads.c.content_hash)
    )
    return {(name, company): digest for name, company, digest in result.all()}


async def _record_load(
    conn: AsyncConnection,
    loads: Table,
    table_name: str,
    company_id: int,
    contents: Counter,
) -> None:
    await conn.execute(
        loads.delete().where(
            (loads.c.table_name == table_name) & (loads.c.company_id == company_id)
        )
    )
    await conn.execute(
        loads.insert().values(
            table_name=table_name,
            company_id=company_id,
            content_hash=content_hash(contents),
            row_count=sum(contents.values()),
        )
    )


async def _lock_companies(conn: AsyncConnection, companies: Iterable[int]) -> None:
    """Take each company's locks until the transaction ends, in id order so
    two loads never wait on each other in a circle: the refresh's, and the
    one the admin API picks an id under."""
    for company in sorted(set(companies)):
        for ns in (COMPANY_LOCK, OVERRIDE_LOCK):
            await conn.execute(
                sa_text("SELECT pg_advisory_xact_lock(:ns, :company)"),
                {"ns": ns, "company": company},
            )


def _edited(
    table_name: str,
    recorded: Dict[tuple, str],
    stands: Dict[int, Counter],
    scope: Optional[list],
) -> List[int]:
    """The companies whose rows of the table were edited since their last
    load, of ``scope`` (every company when None); ``_WHOLE_TABLE`` when the
    table still carries one hash for all and that no longer holds."""
    whole = recorded.get((table_name, _WHOLE_TABLE))
    if whole is not None:
        everything = sum(stands.values(), Counter())
        return [_WHOLE_TABLE] if whole != content_hash(everything) else []
    companies = (
        {c for (name, c) in recorded if name == table_name} | set(stands)
        if scope is None
        else set(scope)
    )
    return sorted(
        c
        for c in companies
        if (table_name, c) in recorded
        and recorded[(table_name, c)] != content_hash(stands.get(c, Counter()))
    )


async def _kpis_off_catalog(conn: AsyncConnection) -> List[str]:
    """Rows of ``kpi_mappings`` and ``kpi_manual_facts``, any company's,
    naming a KPI neither the global catalog nor the company's defines, as
    the database stands inside the load: a load of the global catalog
    reads no company's files, so it checks their loaded rows."""
    definitions = qualified("kpi_definitions")
    found: List[str] = []
    for table_name in ("kpi_mappings", "kpi_manual_facts"):
        result = await conn.execute(
            sa_text(
                f"SELECT r.company_id, r.kpi, count(*) FROM {qualified(table_name)} r "
                "WHERE r.kpi <> :ignore AND NOT EXISTS (SELECT 1 FROM "
                f"{definitions} d WHERE d.kpi = r.kpi "
                "AND d.company_id IN (0, r.company_id)) "
                "GROUP BY 1, 2 ORDER BY 1, 2"
            ),
            {"ignore": _IGNORE_KPI},
        )
        found.extend(
            f"{table_name}: company {company} names {kpi!r} in {n} row(s)"
            for company, kpi, n in result.all()
        )
    return found


def _named(table_name: str, company: int) -> str:
    return (
        table_name if company == _WHOLE_TABLE else f"{table_name} (company {company})"
    )


async def seed(
    tables: Sequence[str],
    dry_run: bool,
    database_url: Optional[str] = None,
    force: bool = False,
    companies: Optional[Iterable[int]] = None,
) -> None:
    """Sync the selected override CSVs into the database.

    The CSVs are parsed and validated whole first; nothing is written when
    any is wrong. ``companies`` replaces only those companies' rows (0 is
    the global rows) from their own files and leaves every other company's
    alone; without it every table is replaced whole. A dry run performs the
    load and rolls it back. A company whose rows were edited since its last
    load is refused unless ``force``. The load holds each company's lock
    (:data:`COMPANY_LOCK`) until it commits.
    """
    database_url = database_url or os.getenv("DATABASE_URL")
    if not database_url:
        raise SeedError("DATABASE_URL is not set (see env.example)")

    scope = None if companies is None else sorted(set(companies))
    parsed = {
        name: (_PARSERS[name][0], rows) for name, rows in check(tables, scope).items()
    }

    edited: List[str] = []
    engine = create_async_engine(_to_async_url(database_url))
    try:
        async with engine.begin() as conn:
            metadata = MetaData()
            names = ["companies"] + [table_name for table_name, _ in parsed.values()]
            reflected = await conn.run_sync(
                lambda sync_conn: reflect(sync_conn, metadata, only=names)
            )
            known = await _known_company_ids(conn, reflected["companies"])
            await _lock_companies(conn, known | {0} if scope is None else scope)
            loads = await _ensure_loads(conn, metadata)
            recorded = await _recorded_hashes(conn, loads)

            for name, (table_name, rows) in parsed.items():
                table = reflected[table_name]
                rows = _filter_known_companies(rows, known, table_name)
                # The columns the CSV gives: a serial id it leaves out, and
                # the timestamps, change on every load and are no change.
                given = (
                    set(rows[0]) - {"_row"} if rows else set(table.c.keys()) - _STAMPS
                )
                columns = [c.name for c in table.columns if c.name in given]
                before = await _contents(conn, table, columns, scope)
                hashed = _hash_columns(table)
                stands = await _by_company(conn, table, hashed)
                drifted = _edited(table_name, recorded, stands, scope)
                edited.extend(_named(table_name, c) for c in drifted)

                if name == "concept":
                    await _sync_concept(conn, table, rows, scope)
                else:
                    await _sync_simple(conn, table, rows, scope)
                    # Only ids the CSV gives pass the sequence by; the other
                    # tables took theirs from it. setval is not rolled back
                    # with the transaction, so a dry run leaves it alone.
                    if "id" in given and not dry_run:
                        await _raise_sequence(conn, table_name)

                after = await _contents(conn, table, columns, scope)
                if drifted:
                    logger.warning(
                        "%s was edited since the last load (admin API or by "
                        "hand); the load would remove the rows marked -",
                        ", ".join(_named(table_name, c) for c in drifted),
                    )
                    _report(table_name, columns, before, after, tag="[edited]")
                elif dry_run:
                    _report(table_name, columns, before, after)
                else:
                    logger.info(
                        "%s: replaced %s row(s) with %s row(s) from CSV%s",
                        table_name,
                        sum(before.values()),
                        len(rows),
                        "" if scope is None else f" for companies {scope}",
                    )
                if not dry_run:
                    now = await _by_company(conn, table, hashed)
                    whole = (table_name, _WHOLE_TABLE) in recorded
                    # A table that carried one hash for all moves to a hash
                    # per company, every company's, checked above as one.
                    # A whole load records every company, one with no rows
                    # too, so a row the admin API adds for it is an edit.
                    written = (
                        set(now)
                        | {c for (n, c) in recorded if n == table_name}
                        | (known | {0} if scope is None else set(scope))
                        if scope is None or whole
                        else set(scope)
                    )
                    for company in sorted(written - {_WHOLE_TABLE}):
                        await _record_load(
                            conn,
                            loads,
                            table_name,
                            company,
                            now.get(company, Counter()),
                        )
                    if whole:
                        await conn.execute(
                            loads.delete().where(
                                (loads.c.table_name == table_name)
                                & (loads.c.company_id == _WHOLE_TABLE)
                            )
                        )

            if scope is not None and 0 in scope and "kpi_definitions" in parsed:
                orphans = await _kpis_off_catalog(conn)
                if orphans:
                    raise SeedError(
                        "the global catalog no longer has KPIs that other "
                        "companies' rows name; rename or remove them in those "
                        "companies' files first. Nothing was written:\n  "
                        + "\n  ".join(orphans)
                    )
            if edited and not dry_run and not force:
                raise SeedError(
                    f"{', '.join(edited)} changed since the last load; export "
                    "the edits to the company's CSV (GET /admin/*/export?"
                    "company_id=) or load with FORCE=1 to discard them. "
                    "Nothing was written."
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
            "Overrides synced. Run 'make refresh%s' to recompute derived "
            "financials.",
            "" if scope is None else f" COMPANY_IDS={','.join(map(str, scope))}",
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
    parser.add_argument(
        "--companies",
        help=(
            "Comma-separated company ids: read, check and replace only their "
            "rows, from their own files (0 is the global rows); default: all"
        ),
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

    companies = (
        [int(c) for c in args.companies.split(",") if c.strip()]
        if args.companies
        else None
    )
    try:
        if args.validate_only:
            parsed = check(tables, companies)
            logger.info(
                "The override CSVs are valid: %s",
                ", ".join(f"{name} {len(rows)}" for name, rows in parsed.items()),
            )
        else:
            asyncio.run(
                seed(tables, args.dry_run, force=args.force, companies=companies)
            )
    except SeedError as e:
        logger.error("%s", e)
        return 2

    return 0


if __name__ == "__main__":
    sys.exit(main())
