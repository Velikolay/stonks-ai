"""Review of what the entity graph's readers proposed: the relationship
mentions, and the entity linker's links for the names no rule resolves.
List them, accept, reject or reopen them, and rebuild the company's graph
from the mentions decided.

The mentions are ``raw.relationship_mentions``, never edited; a decision is
a row of ``review.relationship_decisions`` marked ``reader``, with the
reason for a rejection (:mod:`filings.graph.mentions_store`). A peer group
the rule read is accepted by the rule, and a reader's decision replaces
it. Applying refreshes the company's graph, so the edges follow the
decisions.

The links are ``raw.entity_link_proposals``, decided in
``review.entity_link_decisions`` (:mod:`filings.graph.links_store`). A
decided link changes no edge by itself: ``make graph-links-export`` writes
the accepted ones to ``entity-aliases.csv`` and ``entities.csv``, which
``make overrides-load`` loads and the refresh reads.
"""

from __future__ import annotations

import logging
import re
from typing import List, Literal, Optional

from fastapi import APIRouter, HTTPException, Query
from pydantic import BaseModel

from api.sources import source_link
from filings.db import AsyncFilingsDatabase
from filings.graph import link, links_store
from filings.graph.mentions import PREDICATES
from filings.graph.mentions_store import REASONS
from filings.refresh import refresh_companies

logger = logging.getLogger(__name__)

router = APIRouter(prefix="/admin/graph-review", tags=["admin"])

filings_db: Optional[AsyncFilingsDatabase] = None


def set_filings_db(db: AsyncFilingsDatabase) -> None:
    global filings_db
    filings_db = db


class ReviewMention(BaseModel):
    id: int
    #: What makes the mention the same mention across runs.
    mention_key: str
    #: competes_with, benchmarks_against or engaged_in.
    predicate: str
    #: The company's segment the mention is about; "" for the company.
    subject: str
    #: The name as printed, or an activity's key.
    object: str
    ticker: str
    #: The market the two compete in, where the reader gave one.
    detail: str
    source_url: str
    source_link: str
    document_type: str
    published_date: str
    fiscal_year: Optional[int]
    quote: str
    method: str
    status: str
    #: "reader" or the rule that decided; None while proposed.
    decided_by: Optional[str] = None
    reason: str = ""


class Decision(BaseModel):
    ids: List[int]
    #: "proposed" reopens a mention by removing its decision.
    status: Literal["accepted", "rejected", "proposed"]
    #: Why a mention is rejected: one of ``mentions_store.REASONS``, or blank.
    reason: str = ""


class DecisionResult(BaseModel):
    updated: int


class ApplyResult(BaseModel):
    rows: dict[str, int]


async def _company_id(ticker: str) -> int:
    if filings_db is None:
        raise HTTPException(status_code=500, detail="Database not available")
    company = await filings_db.companies.get_company_by_ticker(ticker.upper())
    if company is None:
        raise HTTPException(status_code=404, detail=f"Company {ticker} not found")
    return int(company.id)


@router.get("/", response_model=List[ReviewMention])
async def list_mentions(
    ticker: str = Query(..., description="Company ticker symbol"),
    status: Literal["proposed", "accepted", "rejected", "all"] = Query(
        "proposed", description="A decision status, or all of them"
    ),
    predicate: Optional[str] = Query(None, description="One predicate"),
) -> List[ReviewMention]:
    company_id = await _company_id(ticker)
    assert filings_db is not None
    if predicate and predicate not in PREDICATES:
        raise HTTPException(
            status_code=422, detail=f"predicate must be one of {', '.join(PREDICATES)}"
        )
    rows = await filings_db.relationship_review.mentions(
        company_id, None if status == "all" else status, predicate
    )
    return [
        ReviewMention(
            **{
                **r,
                "published_date": r["published_date"].isoformat(),
                "source_link": source_link(r["source_url"], r["quote"]),
            }
        )
        for r in rows
    ]


@router.post("/decide", response_model=DecisionResult)
async def decide(
    decision: Decision, ticker: str = Query(..., description="Company ticker symbol")
) -> DecisionResult:
    company_id = await _company_id(ticker)
    assert filings_db is not None
    if decision.reason and decision.reason not in REASONS:
        raise HTTPException(
            status_code=422, detail=f"reason must be one of {', '.join(REASONS)}"
        )
    updated = await filings_db.relationship_review.decide(
        company_id,
        decision.ids,
        decision.status,
        decided_by="reader",
        reason=decision.reason if decision.status == "rejected" else "",
    )
    return DecisionResult(updated=updated)


@router.post("/apply", response_model=ApplyResult)
async def apply(
    ticker: str = Query(..., description="Company ticker symbol"),
) -> ApplyResult:
    """Rebuild the company's graph from its decided mentions."""
    company_id = await _company_id(ticker)
    assert filings_db is not None
    report = await refresh_companies(
        [company_id], database_url=filings_db.database_url, stages=["graph"], jobs=1
    )
    if report.failures:
        # The graph tables keep the rows they had: the decisions are not shown.
        raise HTTPException(
            status_code=500,
            detail="; ".join(str(failure) for failure in report.failures),
        )
    return ApplyResult(rows={r.stage: r.rows for r in report.results})


class LinkCandidate(BaseModel):
    #: cik:<number>, lei:<LEI> or an entities.csv key.
    entity: str
    #: The onboarded company's line it is, if one.
    member: str = ""
    name: str
    #: sec, index, gleif or line.
    source: str
    #: SIC code, state and former names; country for GLEIF; the company for
    #: a line.
    detail: str = ""
    #: key, legal key, compact key, prefix, line or gleif.
    how: str = ""


class ReviewLink(BaseModel):
    id: int
    proposal_key: str
    #: The name as printed, and the relation it was named in.
    name: str
    predicate: str
    fiscal_year: Optional[int]
    source_url: str
    source_link: str
    quote: str
    #: The candidate the model chose, or "none".
    entity: str
    entity_name: str
    member: str
    #: False where the model read the name as no company at all.
    is_company: bool
    candidates: List[LinkCandidate]
    method: str
    status: str
    decided_by: Optional[str] = None
    reason: str = ""


@router.get("/links", response_model=List[ReviewLink])
async def list_links(
    ticker: str = Query(..., description="Company ticker symbol"),
    status: Literal["proposed", "accepted", "rejected", "all"] = Query(
        "proposed", description="A decision status, or all of them"
    ),
) -> List[ReviewLink]:
    """The entity linker's proposals for the company's unresolved names."""
    company_id = await _company_id(ticker)
    assert filings_db is not None
    rows = await filings_db.entity_link_review.proposals(
        company_id, None if status == "all" else status
    )
    return [
        ReviewLink(
            **{
                **{k: v for k, v in r.items() if k in ReviewLink.model_fields},
                "candidates": [LinkCandidate(**c) for c in r["candidates"]],
                "source_link": source_link(r["source_url"], r["quote"]),
            }
        )
        for r in rows
    ]


@router.post("/links/decide", response_model=DecisionResult)
async def decide_links(
    decision: Decision, ticker: str = Query(..., description="Company ticker symbol")
) -> DecisionResult:
    """Accept, reject or reopen link proposals. An accepted link reaches the
    graph once ``make graph-links-export`` has written it to the CSVs and
    they are loaded."""
    company_id = await _company_id(ticker)
    assert filings_db is not None
    if decision.reason and decision.reason not in links_store.REASONS:
        raise HTTPException(
            status_code=422,
            detail=f"reason must be one of {', '.join(links_store.REASONS)}",
        )
    updated = await filings_db.entity_link_review.decide(
        company_id,
        decision.ids,
        decision.status,
        decided_by="reader",
        reason=decision.reason if decision.status == "rejected" else "",
    )
    return DecisionResult(updated=updated)


class Choice(BaseModel):
    #: The proposal whose name the reader links.
    id: int
    #: One of its candidates, or ``cik:<number>``, ``lei:<LEI>`` or ``none``.
    entity: str
    #: The entity's name, where it is none of the candidates.
    entity_name: str = ""
    #: A line of an onboarded company, only as one of the candidates.
    member: str = ""


class ChoiceResult(BaseModel):
    id: int


_ENTITY = re.compile(r"cik:[1-9][0-9]*|lei:[0-9A-Z]{20}|none")


@router.post("/links/choose", response_model=ChoiceResult)
async def choose_link(
    choice: Choice, ticker: str = Query(..., description="Company ticker symbol")
) -> ChoiceResult:
    """Link a proposal's name to another entity than the model chose: one of
    its candidates, or a filer's number or an LEI the candidates lack. The
    choice is stored as the reader's own proposal and accepted, and the
    model's is rejected."""
    company_id = await _company_id(ticker)
    assert filings_db is not None
    rows = await filings_db.entity_link_review.proposals(company_id, None)
    row = next((r for r in rows if r["id"] == choice.id), None)
    if row is None:
        raise HTTPException(
            status_code=404, detail=f"no proposal {choice.id} for {ticker}"
        )
    shown = {(c["entity"], c.get("member", "")): c for c in row["candidates"]}
    candidate = shown.get((choice.entity, choice.member))
    if candidate is None and (choice.member or not _ENTITY.fullmatch(choice.entity)):
        raise HTTPException(
            status_code=422,
            detail="entity must be a candidate, cik:<number>, lei:<LEI> or none; "
            "a line only as a candidate",
        )
    name = candidate["name"] if candidate else choice.entity_name
    if candidate is None and choice.entity != "none" and not name:
        raise HTTPException(
            status_code=422,
            detail="entity_name is required for an entity no candidate is",
        )
    new_id = await filings_db.entity_link_review.choose(
        company_id, choice.id, link.proposal_key, choice.entity, name, choice.member
    )
    assert new_id is not None
    return ChoiceResult(id=new_id)
