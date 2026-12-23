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

from filings.parsers.doc_tables.encoding import decode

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
    for table in root.xpath("//table"):
        if table is not root:
            # A document that is one table has no parent to put it back in.
            _period_columns_in_turn(table)
    for block in root.xpath(_LINE_ENDS):
        block.tail = "\n" + (block.tail or "")
    for cell in root.xpath(_CELL_ENDS):
        cell.tail = " " + (cell.tail or "")
    return "\n".join(joined_lines(root.text_content()))


#: A column header that names a period: "Second Quarter 2022",
#: "Year-to-Date 2022", "Full Year 2021", "Six Months Ended June 30".
_PERIOD_HEADER = re.compile(
    r"^(?:(?:first|second|third|fourth|1st|2nd|3rd|4th)\s+quarter|q[1-4]|"
    r"year[- ]to[- ]date|ytd|full[- ]year|fiscal\s+(?:year|20\d\d)|"
    r"(?:three|six|nine|twelve)\s+months|(?:first|second)\s+half|h[12])\b"
    r"[\w\s,'’-]{0,40}$",
    re.I,
)
_BLOCKS = "./descendant::*[self::div or self::p or self::li or self::br]"
#: Words a cell of bullets holds at least; a chart's figure cell ("$948M"),
#: one block each under quarter labels (AMD's 2015 CFO commentary), holds one.
_PROSE_WORDS = 4


def _cells(row: Any) -> list[Any]:
    return [c for c in row.xpath("./td|./th") if c.text_content().strip()]


def _period_columns_in_turn(table: Any) -> None:
    """Rewrite a table that sets periods side by side as one column after another.

    Moody's releases print "Second Quarter 2022 | Year-to-Date 2022" as a
    table whose next row holds each period's bullets in its cell. Read row
    by row, the year to date's bullets followed the quarter's under one line
    naming both periods, and "Revenue declined 8%" (the half year) read as
    the quarter's. A table whose first row with text names two or more
    periods, one a cell, and whose other rows hold as many cells, each with
    paragraphs or bullets, becomes each header followed by its column's
    cells. A table of figures, whose cells hold no paragraphs or no
    prose, is left as it is.
    """
    rows = [r for r in table.xpath("./tr|./tbody/tr|./thead/tr") if _cells(r)]
    if len(rows) < 2:
        return
    headers = _cells(rows[0])
    if len(headers) < 2 or not all(
        _PERIOD_HEADER.match(" ".join(h.text_content().split())) for h in headers
    ):
        return
    body = [_cells(r) for r in rows[1:]]
    if any(len(cells) != len(headers) for cells in body) or not all(
        cell.xpath(_BLOCKS) and len(cell.text_content().split()) >= _PROSE_WORDS
        for cells in body
        for cell in cells
    ):
        return
    columns = lxml_html.Element("div")
    for i, header in enumerate(headers):
        title = lxml_html.Element("p")
        # "Three Months Ended June 30," would run on into its first bullet.
        title.text = " ".join(header.text_content().split()).rstrip(",;: ")
        columns.append(title)
        for cells in body:
            block = lxml_html.Element("div")
            block.text = cells[i].text
            for child in list(cells[i]):
                block.append(child)
            columns.append(block)
    columns.tail = table.tail
    table.getparent().replace(table, columns)


def joined_lines(text: str) -> list[str]:
    """The text's lines, collapsed, with lines broken mid-sentence joined."""
    out: list[str] = []
    for raw in without_zero_width(text).replace("\xa0", " ").split("\n"):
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

#: The characters of the Adobe Glyph List names a font may give a figure,
#: a letter or a punctuation mark.
_GLYPH_CHARACTERS = {
    **{c: c for c in "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz"},
    "zero": "0",
    "one": "1",
    "two": "2",
    "three": "3",
    "four": "4",
    "five": "5",
    "six": "6",
    "seven": "7",
    "eight": "8",
    "nine": "9",
    "percent": "%",
    "dollar": "$",
    "period": ".",
    "comma": ",",
    "colon": ":",
    "semicolon": ";",
    "hyphen": "-",
    "endash": "\u2013",
    "emdash": "\u2014",
    "parenleft": "(",
    "parenright": ")",
    "bracketleft": "[",
    "bracketright": "]",
    "slash": "/",
    "plus": "+",
    "minus": "\u2212",
    "equal": "=",
    "ampersand": "&",
    "numbersign": "#",
    "asterisk": "*",
    "exclam": "!",
    "question": "?",
    "quoteright": "\u2019",
    "quoteleft": "\u2018",
    "quotedblleft": "\u201c",
    "quotedblright": "\u201d",
    "quotesingle": "'",
    "quotedbl": '"',
    "bullet": "\u2022",
    "space": " ",
}
_GLYPH_NAME = "(?:" + "|".join(sorted(_GLYPH_CHARACTERS, key=len, reverse=True)) + ")"
#: A variant a font appends to a glyph's name: tabular, lining or old-style
#: figures, small capitals, case forms, stylistic sets, numbered alternates.
_GLYPH_VARIANT = (
    r"\.(?:tf|tosf|lf|osf|tnum|pnum|lnum|onum|sc|smcp|c2sc|case|sups|subs|"
    r"sinf|dnom|numr|ss\d\d|cv\d\d|alt\d?|\d{3})"
)
#: A glyph pypdf found no character for, printed as its name after a slash:
#: a name with a variant ("2/zero.tf23", "/A.ss04djusted"), a ligature of
#: names ("Palan/t_ir", "so/f_tware") or a code point ("/uni2197").
_UNMAPPED_GLYPH = re.compile(
    rf"/(?:(?P<name>{_GLYPH_NAME})(?P<variant>(?:{_GLYPH_VARIANT})+)"
    rf"|(?P<ligature>[A-Za-z](?:_[A-Za-z])+)(?:{_GLYPH_VARIANT})*"
    r"|uni(?P<code>[0-9A-F]{4}))"
)


def _glyph(match: re.Match[str]) -> str:
    if match.group("code"):
        return chr(int(match.group("code"), 16))
    if match.group("ligature"):
        return "".join(_GLYPH_CHARACTERS[n] for n in match.group("ligature").split("_"))
    return _GLYPH_CHARACTERS[match.group("name")]


def with_glyph_characters(text: str) -> str:
    """``text`` with the glyphs pypdf printed by name read as characters.

    A font that maps a glyph to no character leaves pypdf its name, so a
    deck's figures came out as "$25/zero.tf" and "2/one.tf deals" ($250
    million and 21 deals). A slash before
    a plain word ("and/or", "N/A") is no glyph: only a name with a variant,
    a ligature of names or a code point is read.
    """
    return _UNMAPPED_GLYPH.sub(_glyph, text)


#: Characters of no width that join or mark a text and break no word: the
#: joiners, the word joiner and a byte-order mark.
_ZERO_WIDTH_JOINS = re.compile("[\u200c\u200d\u2060\ufeff]")
#: A zero-width space before a punctuation mark, with the spaces around it.
_ZERO_WIDTH_BEFORE_MARK = re.compile(r"[ \t]*\u200b[\u200b \t]*(?=[.,;:!?%)\]])")


def without_zero_width(text: str) -> str:
    """The text with its zero-width characters read as what they mark.

    A zero-width space is a word break: Alphabet's 2019 second-quarter call
    transcript prints " \u200b \u200b " between every two words, and a PDF
    that sets only "\u200b" between them ("cost\u200bper\u200bclick") must not
    come out glued. Before a punctuation mark it breaks nothing ("28%\u200b."
    reads "28%."). The joiners and a byte-order mark are dropped.
    """
    text = _ZERO_WIDTH_JOINS.sub("", text)
    text = _ZERO_WIDTH_BEFORE_MARK.sub("", text)
    return text.replace("\u200b", " ")


def _page_text(page: Any) -> str:
    """A PDF page's text, its words apart.

    A PDF that sets each word at a position and prints no space between
    them comes out of the plain pass glued ("a 10percentage point jump in
    our operatingmargin", two words in three of Netflix's April 2024
    letter). The layout pass places text by position and keeps them apart,
    but splits words of its own ("execu tive"), so it is used only for a
    page where it finds clearly more words than the plain pass.
    """
    plain = collapse(with_glyph_characters(page.extract_text() or ""))
    if not plain:
        return plain
    try:
        layout = collapse(
            with_glyph_characters(page.extract_text(extraction_mode="layout") or "")
        )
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


def opening_text(data: bytes, content_type: str, chars: int = 1500) -> str:
    """The start of a document: a PDF's first page, else its text's opening."""
    if content_type == "pdf":
        from pypdf import PdfReader

        try:
            pages = PdfReader(io.BytesIO(data)).pages
            return _page_text(pages[0])[:chars] if len(pages) else ""
        except Exception:  # noqa: BLE001 - an unreadable PDF states nothing
            return ""
    return document_text(data, content_type)[:chars]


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
    """The text on one line, every run of space one space, zero-width
    characters read as what they mark (:func:`without_zero_width`)."""
    return _SPACE.sub(" ", without_zero_width(text).replace("\xa0", " ")).strip()
