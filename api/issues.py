"""Data issues reported against a company's statements, segments and KPIs.

One format for every area: what the issue is about (a statement line, a
segment member, a KPI), the period, the value shown with the source it came
from, and what is wrong. A report stays ``open`` until the fix is
refreshed, then it is ``resolved`` with the layer that was at fault and
what fixed it, or ``dismissed`` when it is not a defect. Stored in
``review.data_issues``; ``make diagnose`` lists a company's open issues
first, each beside the value the tables hold today.
"""

from __future__ import annotations

from datetime import date, datetime
from typing import List, Literal, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel, Field

from filings.db import AsyncFilingsDatabase

router = APIRouter(prefix="/admin/issues", tags=["admin"])

filings_db: Optional[AsyncFilingsDatabase] = None


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    global filings_db
    filings_db = db


Area = Literal["statement", "segment", "kpi", "other"]
IssueType = Literal["bad_value", "gap", "missing", "redundant", "other"]
Status = Literal["open", "resolved", "dismissed"]
Granularity = Literal["quarterly", "yearly"]
SourceKind = Literal["xbrl", "table", "prose", "calculated"]
Cause = Literal[
    "source",
    "parser",
    "mapping",
    "override",
    "model",
    "derivation",
    "display",
    "not_a_defect",
]


class IssueReport(BaseModel):
    area: Area
    issue_type: IssueType
    #: The statement of a line or member; blank for a KPI.
    statement: str = ""
    #: A line's normalized label or a KPI's key; blank for a missing one.
    metric: str = ""
    axis: str = ""
    member: str = ""
    #: A KPI's result or its guidance; None for a statement line.
    kind: Optional[Literal["actual", "guidance"]] = None
    granularity: Optional[Granularity] = None
    fiscal_year: Optional[int] = None
    fiscal_quarter: Optional[int] = Field(None, ge=1, le=4)
    period_end: Optional[date] = None
    #: The value shown, and the right one when the reporter knows it.
    value: Optional[float] = None
    expected_value: Optional[float] = None
    #: Where the value shown came from, the text shown with it, and a
    #: locator in the source's own terms (an XBRL accession, concept and
    #: period; a prose fact's ``fact_key``).
    source_kind: Optional[SourceKind] = None
    source_url: str = ""
    source_quote: str = ""
    source_ref: str = ""
    note: str = ""
    #: "reader", "agent", or the diagnostic that found it ("diagnose:16").
    detected_by: str = ""


class Issue(IssueReport):
    id: int
    company_id: int
    status: Status
    cause: Optional[Cause]
    resolution: str
    fix_ref: str
    created_at: datetime
    resolved_at: Optional[datetime]


class StatusChange(BaseModel):
    status: Status
    #: The layer that was at fault.
    cause: Optional[Cause] = None
    #: What fixed it, or why it is not a defect.
    resolution: str = ""
    #: The override row or commit that fixed it.
    fix_ref: str = ""


def _db() -> AsyncFilingsDatabase:
    if filings_db is None:
        raise HTTPException(status_code=500, detail="Database not available")
    return filings_db


async def _company_id(ticker: str) -> int:
    company = await _db().companies.get_company_by_ticker(ticker.upper())
    if company is None:
        raise HTTPException(status_code=404, detail=f"Company {ticker} not found")
    return int(company.id)


def _issue(row: dict) -> Issue:
    return Issue(
        **{
            **row,
            "value": None if row["value"] is None else float(row["value"]),
            "expected_value": (
                None if row["expected_value"] is None else float(row["expected_value"])
            ),
        }
    )


@router.get("/", response_model=List[Issue])
async def list_issues(
    ticker: str = Query(..., description="Company ticker symbol"),
    status: Optional[Status] = Query(None),
    area: Optional[Area] = Query(None),
) -> List[Issue]:
    company_id = await _company_id(ticker)
    rows = await _db().issues.list(company_id, status, area)
    return [_issue(r) for r in rows]


@router.post("/", response_model=Issue)
async def report_issue(
    report: IssueReport, ticker: str = Query(..., description="Company ticker symbol")
) -> Issue:
    company_id = await _company_id(ticker)
    if report.issue_type == "missing" and not report.note.strip():
        raise HTTPException(status_code=422, detail="Say what is missing")
    if report.issue_type != "missing" and not report.metric and not report.note.strip():
        raise HTTPException(
            status_code=422, detail="Name the line or KPI, or describe the issue"
        )
    row = await _db().issues.report(company_id, report.model_dump())
    return _issue(row)


@router.post("/{issue_id}/status", response_model=Issue)
async def set_issue_status(
    issue_id: int,
    change: StatusChange,
    ticker: str = Query(..., description="Company ticker symbol"),
) -> Issue:
    company_id = await _company_id(ticker)
    row = await _db().issues.set_status(
        company_id,
        issue_id,
        change.status,
        change.resolution,
        change.cause,
        change.fix_ref,
    )
    if row is None:
        raise HTTPException(status_code=404, detail=f"Issue {issue_id} not found")
    return _issue(row)
