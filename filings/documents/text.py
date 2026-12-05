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
from typing import Any, Optional

from lxml import html as lxml_html

# pypdf warns once per malformed object of a PDF it still reads correctly.
logging.getLogger("pypdf").setLevel(logging.ERROR)

#: An HTML document with at least this many images whose text prints fewer
#: than this many numbers is a set of slide images. Mastercard's 2006-2016
#: decks, Costco's EX-99.2 from 2024 and TSMC's presentations carry their
#: figures as a text layer beside the slide images (150 to 400 numbers), and
#: Microsoft's investor metrics page beside nine menu icons, so the text's
#: length (the rule's first form, under 8,000 characters) hid them all.
IMAGE_ONLY_MIN_IMAGES = 8
IMAGE_ONLY_MAX_NUMBERS = 30
_NUMBER = re.compile(r"(?<![\w.])[$(]?\d[\d,]*(?:\.\d+)?%?")

_SPACE = re.compile(r"\s+")
#: lxml refuses a decoded string that keeps its XML encoding declaration,
#: which an inline XBRL document opens with.
_XML_DECLARATION = re.compile(r"^\s*<\?xml[^>]*\?>")


def decode(data: bytes) -> str:
    """A document's text: UTF-8, else Windows-1252.

    EDGAR serves documents with no charset, and a page that declares none
    would be read by lxml as Latin-1, so UTF-8 "’" came out as "â\\x80\\x99".
    A leading byte-order mark is dropped. Older exhibits that are not UTF-8
    are Windows-1252, whose curly quotes Latin-1 does not know.
    """
    try:
        return data.decode("utf-8-sig")
    except UnicodeDecodeError:
        return data.decode("cp1252", errors="replace")


def parse_html(data: bytes) -> Optional[Any]:
    """A document's lxml tree, or None when it holds no markup."""
    text = _XML_DECLARATION.sub("", decode(data), count=1)
    try:
        return lxml_html.fromstring(text)
    except (ValueError, lxml_html.etree.ParserError):
        return None


#: Elements that end a line: a paragraph, a heading, a list item, a table
#: row. A cell ends a word only, so a table row stays one line.
_LINE_ENDS = "//p|//div|//tr|//br|//li|//h1|//h2|//h3|//h4|//h5|//h6|//table"
_CELL_ENDS = "//td|//th"
#: A line that ends mid-sentence: on a comma, a dash or a word that cannot
#: end one. The next line goes on with it.
_RUNS_ON = re.compile(
    r"(?:[,&–—-]|\b(?:and|or|of|the|to|a|an|in|for|with|from|by|on|at|as|than|"
    r"that|which|its|our|their|was|were|is|are|per))$",
    re.I,
)
_SENTENCE_STOP = re.compile(r"(?<!\d)[.!?:;][\"”’)\]]*\d{0,2}$")
_BULLET_MARKS = frozenset("•●○▪■◦·-–")


def html_text(data: bytes) -> str:
    """The text of an HTML document, one paragraph, heading or row a line.

    Each block element ends a line, so a heading is not read as the first
    words of the paragraph under it ("Free Cash Flow and Capital Free cash
    flow was $5 million"), and a title or a table does not run into the
    first sentence after it. A line broken inside a sentence (a ``<br>`` in
    a paragraph, a sentence split over two ``<div>``s) is joined again.
    """
    root = parse_html(data)
    if root is None:
        return ""
    for bad in root.xpath("//script|//style"):
        bad.drop_tree()
    for block in root.xpath(_LINE_ENDS):
        block.tail = "\n" + (block.tail or "")
    for cell in root.xpath(_CELL_ENDS):
        cell.tail = " " + (cell.tail or "")
    return "\n".join(joined_lines(root.text_content()))


def joined_lines(text: str) -> list[str]:
    """The text's lines, collapsed, with lines broken mid-sentence joined."""
    out: list[str] = []
    for raw in text.replace("\xa0", " ").split("\n"):
        line = _SPACE.sub(" ", raw).strip()
        if not line:
            continue
        if out and _continues(out[-1], line):
            out[-1] = f"{out[-1]} {line}"
        else:
            out.append(line)
    return out


def _continues(before: str, line: str) -> bool:
    """``line`` goes on with the sentence ``before`` left open.

    A bullet set in a cell of its own heads the line after it. A line that
    starts in lower case goes on with the one before, whatever that ends
    on: "... in accordance with U.S." / "generally accepted ...", "$61.7" /
    "million". A line that ends on a word that cannot end a sentence goes
    on too, unless a stop ends it.
    """
    if before in _BULLET_MARKS:
        return True
    if line[:1].islower():
        return True
    if _SENTENCE_STOP.search(before):
        return False
    # "Non-GAAP diluted EPS of $5.85 for the fourth quarter, up" / "27
    # percent from the prior year": a figure after a lower-case word.
    if before[-1:].islower() and line[:1] in "0123456789$€£(":
        return True
    return bool(_RUNS_ON.search(before))


#: A page whose layout pass finds this many times the words of the plain
#: pass lost its spaces in the plain one.
GLUED_WORDS = 1.05


def _page_text(page: Any) -> str:
    """A PDF page's text, its words apart.

    A PDF that sets each word at a position and prints no space between
    them comes out of the plain pass glued ("a 10percentage point jump in
    our operatingmargin", two words in three of Netflix's April 2024
    letter). The layout pass places text by position and keeps them apart,
    but splits words of its own ("execu tive"), so it is used only for a
    page where it finds clearly more words than the plain pass.
    """
    plain = collapse(page.extract_text() or "")
    if not plain:
        return plain
    try:
        layout = collapse(page.extract_text(extraction_mode="layout") or "")
    except Exception:  # noqa: BLE001
        # The layout pass is newer and fails on pages the plain one reads.
        return plain
    if len(layout.split()) > GLUED_WORDS * len(plain.split()):
        return layout
    return plain


def pdf_text(data: bytes) -> list[str]:
    """Text of each page of a PDF; an image-only page reads as empty."""
    from pypdf import PdfReader

    reader = PdfReader(io.BytesIO(data))
    return [_page_text(page) for page in reader.pages]


def document_text(data: bytes, content_type: str) -> str:
    if content_type == "pdf":
        return "\n\n".join(pdf_text(data))
    if content_type in ("html", "text"):
        return html_text(data) if b"<" in data[:2000] else collapse(decode(data))
    return ""


def is_image_only(data: bytes, content_type: str) -> bool:
    """Slides as images: many ``<img>`` and few figures in text, or a PDF with no text."""
    if content_type == "html":
        images = len(re.findall(rb"<img\b", data, re.I))
        return (
            images >= IMAGE_ONLY_MIN_IMAGES
            and len(_NUMBER.findall(html_text(data))) < IMAGE_ONLY_MAX_NUMBERS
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
