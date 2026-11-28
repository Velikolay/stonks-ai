"""Plain text of a stored document, and whether it has any.

The model reads prose (transcripts, letters, outlook paragraphs) as text, and
the source link of a quote is checked against the same text. A deck
furnished as slide images carries almost no text beside its ``<img>`` tags;
such a document is flagged so the table extractor skips it and the model
tier can route it to a vision prompt instead.
"""

from __future__ import annotations

import io
import logging
import re

# pypdf warns once per malformed object of a PDF it still reads correctly.
logging.getLogger("pypdf").setLevel(logging.ERROR)

#: An HTML document with at least this many images and less text than this
#: is a set of slide images (Mastercard's decks, Costco's 2024 exhibits).
IMAGE_ONLY_MIN_IMAGES = 8
IMAGE_ONLY_MAX_CHARS = 8000

_SPACE = re.compile(r"\s+")


def html_text(data: bytes) -> str:
    import lxml.html

    root = lxml.html.fromstring(data or b"<html/>")
    for bad in root.xpath("//script|//style"):
        bad.drop_tree()
    # Block elements end a line, so sentences of two cells do not run on.
    for block in root.xpath("//p|//div|//tr|//br|//li|//h1|//h2|//h3|//h4|//td"):
        block.tail = " " + (block.tail or "")
    return collapse(root.text_content())


def pdf_text(data: bytes) -> list[str]:
    """Text of each page of a PDF; an image-only page reads as empty."""
    from pypdf import PdfReader

    reader = PdfReader(io.BytesIO(data))
    return [collapse(page.extract_text() or "") for page in reader.pages]


def document_text(data: bytes, content_type: str) -> str:
    if content_type == "pdf":
        return "\n\n".join(pdf_text(data))
    if content_type in ("html", "text"):
        return html_text(data) if b"<" in data[:2000] else collapse(data.decode())
    return ""


def is_image_only(data: bytes, content_type: str) -> bool:
    """Slides as images: many ``<img>`` and little text, or a PDF with no text."""
    if content_type == "html":
        images = len(re.findall(rb"<img\b", data, re.I))
        return (
            images >= IMAGE_ONLY_MIN_IMAGES
            and len(html_text(data)) < IMAGE_ONLY_MAX_CHARS
        )
    if content_type == "pdf":
        try:
            pages = pdf_text(data)
        except Exception:  # noqa: BLE001 - an unreadable PDF has no usable text
            return True
        return bool(pages) and sum(len(p) for p in pages) < 200 * len(pages)
    return False


def collapse(text: str) -> str:
    return _SPACE.sub(" ", text.replace("\xa0", " ")).strip()
