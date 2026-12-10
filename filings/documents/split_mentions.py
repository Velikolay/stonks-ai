"""Each sentence of a company's prose documents that states a stock split.

``make documents-extract`` rebuilds a company's rows of
``docs.document_split_mentions`` from the blob store on every run: a byte
search for "split" skips almost every document, so reading them all again
costs seconds, and no version needs tracking. The refresh's
``document_splits`` stage reads the rows beside the releases' tables
(:mod:`filings.refresh.stages.splits`).
"""

from __future__ import annotations

import logging
import re
from typing import Any

import asyncpg

from filings.documents.store import BlobStore
from filings.documents.text import document_text
from filings.refresh.io import db
from filings.refresh.io.schemas import DOCUMENT_SPLIT_MENTIONS
from filings.refresh.rules.ids import positive_hash
from filings.splits.text import split_sentences

logger = logging.getLogger(__name__)

#: Documents whose prose states a split: what the company wrote, not its
#: slides or the tagged facts.
TEXT_TYPES = ("release", "letter", "commentary", "supplement", "remarks")
_PROSE = ("html", "text")
_SPLIT_BYTES = re.compile(rb"(?i)split")


def mention_rows(document: Any, data: bytes) -> list[dict[str, Any]]:
    """The rows of one document's sentences that state a split."""
    if not _SPLIT_BYTES.search(data):
        return []
    rows = []
    for i, (ratio, effective, month, sentence) in enumerate(
        split_sentences(document_text(data, document["content_type"]))
    ):
        rows.append(
            {
                "id": positive_hash(f"split-mention|{document['id']}|{i}"),
                "document_id": document["id"],
                "company_id": document["company_id"],
                "new_shares": ratio.numerator,
                "old_shares": ratio.denominator,
                "effective_date": effective,
                "month_start": month[0] if month else None,
                "month_end": month[1] if month else None,
                "quote": sentence,
            }
        )
    return rows


async def rebuild(conn: asyncpg.Connection, company_id: int, store: BlobStore) -> int:
    """Replace the company's mentions; returns how many were written."""
    documents = await conn.fetch(
        "SELECT id, company_id, sha256, content_type FROM docs.source_documents "
        "WHERE company_id = $1 AND document_type = ANY($2::text[]) "
        "AND content_type = ANY($3::text[]) AND NOT is_image_only ORDER BY id",
        company_id,
        list(TEXT_TYPES),
        list(_PROSE),
    )
    rows: list[dict[str, Any]] = []
    for doc in documents:
        data = store.get(doc["sha256"])
        if data is None:
            continue
        try:
            rows.extend(mention_rows(doc, data))
        except Exception:  # noqa: BLE001 - one bad document must not stop the run
            logger.exception("Reading splits from document %s failed", doc["id"])
    async with conn.transaction():
        return await db.replace_company_rows(
            conn,
            DOCUMENT_SPLIT_MENTIONS,
            company_id,
            db.frame_from_records(
                DOCUMENT_SPLIT_MENTIONS,
                [tuple(r[c] for c in DOCUMENT_SPLIT_MENTIONS.columns) for r in rows],
            ),
        )
