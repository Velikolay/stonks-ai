"""``review.data_issues``: data issues reported against a company's
statements, segments and KPIs, in one format for every area.

An issue says what it is about (area, statement, metric, axis, member, the
period), what the reporter saw (value, the source's kind, URL, quote and
locator) and, once closed, what was at fault (``cause``) and what fixed it
(``resolution``, ``fix_ref``). What was seen is kept on the issue because
the derived tables are rebuilt: a join to them shows the value today, which
diagnostic ``00`` prints beside the one reported.
"""

from __future__ import annotations

from typing import Any, Optional

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine

TABLE = "review.data_issues"

ISSUE_AREAS = ("statement", "segment", "kpi", "other")
ISSUE_TYPES = ("bad_value", "gap", "missing", "redundant", "other")
ISSUE_STATUSES = ("open", "resolved", "dismissed")
#: Where the value shown came from, which says where to look first.
SOURCE_KINDS = ("xbrl", "table", "prose", "calculated")
#: The layer at fault, set when an issue is closed.
CAUSES = (
    "source",
    "parser",
    "mapping",
    "override",
    "model",
    "derivation",
    "display",
    "not_a_defect",
)

#: What a report states; the table fills in the id, status and times.
REPORT_COLUMNS = (
    "area",
    "issue_type",
    "statement",
    "metric",
    "axis",
    "member",
    "kind",
    "granularity",
    "fiscal_year",
    "fiscal_quarter",
    "period_end",
    "value",
    "expected_value",
    "source_kind",
    "source_url",
    "source_quote",
    "source_ref",
    "note",
    "detected_by",
)

_SELECT = (
    "SELECT id, company_id, area, issue_type, statement, metric, axis, member, kind, "
    "granularity, fiscal_year, fiscal_quarter, period_end, value, expected_value, "
    "source_kind, source_url, source_quote, source_ref, note, detected_by, status, "
    f"cause, resolution, fix_ref, created_at, resolved_at FROM {TABLE}"
)


class IssueOperationsAsync:
    """Report, list and close data issues."""

    def __init__(self, engine: AsyncEngine):
        self.engine = engine

    async def list(
        self,
        company_id: int,
        status: Optional[str] = None,
        area: Optional[str] = None,
    ) -> list[dict[str, Any]]:
        """The company's issues, newest first."""
        clauses = ["company_id = :company_id"]
        params: dict[str, Any] = {"company_id": company_id}
        for column, value in (("status", status), ("area", area)):
            if value:
                clauses.append(f"{column} = :{column}")
                params[column] = value
        sql = f"{_SELECT} WHERE {' AND '.join(clauses)} ORDER BY id DESC"
        async with self.engine.connect() as conn:
            result = await conn.execute(text(sql), params)
            return [dict(r._mapping) for r in result]

    async def report(self, company_id: int, report: dict[str, Any]) -> dict[str, Any]:
        """Store one report as an open issue; the stored row."""
        values = {c: report.get(c) for c in REPORT_COLUMNS}
        for column in (
            "statement",
            "metric",
            "axis",
            "member",
            "source_url",
            "source_quote",
            "source_ref",
            "detected_by",
        ):
            values[column] = values[column] or ""
        values["note"] = (values["note"] or "").strip()
        columns = ", ".join(("company_id", *REPORT_COLUMNS))
        placeholders = ", ".join(f":{c}" for c in ("company_id", *REPORT_COLUMNS))
        async with self.engine.begin() as conn:
            new_id = (
                await conn.execute(
                    text(
                        f"INSERT INTO {TABLE} ({columns}) VALUES ({placeholders}) "
                        "RETURNING id"
                    ),
                    {"company_id": company_id, **values},
                )
            ).scalar_one()
            row = (
                await conn.execute(text(f"{_SELECT} WHERE id = :id"), {"id": new_id})
            ).one()
            return dict(row._mapping)

    async def set_status(
        self,
        company_id: int,
        issue_id: int,
        status: str,
        resolution: str = "",
        cause: Optional[str] = None,
        fix_ref: str = "",
    ) -> Optional[dict[str, Any]]:
        """Open, resolve or dismiss one issue; None when the company has no
        such issue. A blank resolution, cause or fix keeps the one stored;
        reopening clears all three."""
        if status not in ISSUE_STATUSES:
            raise ValueError(f"status must be one of {ISSUE_STATUSES}")
        if cause is not None and cause not in CAUSES:
            raise ValueError(f"cause must be one of {CAUSES}")
        async with self.engine.begin() as conn:
            result = await conn.execute(
                text(
                    # Each parameter is cast once to one type: asyncpg will not
                    # prepare a parameter it infers two types for. Reopening
                    # clears what closed the issue: that fix did not hold.
                    f"UPDATE {TABLE} SET status = CAST(:status AS varchar), "
                    "resolution = CASE WHEN CAST(:status AS varchar) = 'open' THEN '' "
                    "ELSE COALESCE(NULLIF(CAST(:resolution AS varchar), ''), resolution) END, "
                    "fix_ref = CASE WHEN CAST(:status AS varchar) = 'open' THEN '' "
                    "ELSE COALESCE(NULLIF(CAST(:fix_ref AS varchar), ''), fix_ref) END, "
                    "cause = CASE WHEN CAST(:status AS varchar) = 'open' THEN NULL "
                    "ELSE COALESCE(CAST(:cause AS varchar), cause) END, "
                    "resolved_at = CASE WHEN CAST(:status AS varchar) = 'open' "
                    "THEN NULL ELSE now() END "
                    "WHERE id = :id AND company_id = :company_id RETURNING id"
                ),
                {
                    "status": status,
                    "resolution": resolution,
                    "fix_ref": fix_ref,
                    "cause": cause,
                    "id": issue_id,
                    "company_id": company_id,
                },
            )
            if result.scalar_one_or_none() is None:
                return None
            row = (
                await conn.execute(text(f"{_SELECT} WHERE id = :id"), {"id": issue_id})
            ).one()
            return dict(row._mapping)
