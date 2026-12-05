"""What a document is, from the little its filing or IR listing says about it.

An 8-K exhibit carries a type (EX-99.1) and a free-text description that
filers often leave as the type itself; an IR feed entry carries a category
and a title. Both are matched against the same words. EX-99.1 of an earnings
8-K is the release unless its description says otherwise (Netflix and Tesla
furnish a letter or deck there); a later exhibit is a supplement unless it
says otherwise (Apple's data summary, Amazon's non-GAAP information).
"""

from __future__ import annotations

import re
from typing import Optional

#: Document types, in the order a description is tested against them.
_TYPES: tuple[tuple[str, re.Pattern[str]], ...] = tuple(
    (name, re.compile(pattern, re.I))
    for name, pattern in (
        ("transcript", r"transcript"),
        ("remarks", r"prepared remarks|remarks|call script|script"),
        ("commentary", r"commentary|cfo comment"),
        ("letter", r"letter|shareholder update|investor letter"),
        ("deck", r"presentation|slides|slide|deck|webslides|business update"),
        (
            "supplement",
            r"supplement|operational performance|performance data|data summary|"
            r"financial tables|financial information|fact sheet|trend|metrics|"
            r"non-gaap|management report|financial statements|earnings tables|"
            r"financials|comparable sales|comp sales|unit counts?",
        ),
        ("release", r"press release|news release|earnings release|results|announce"),
    )
)
_SPOKEN = re.compile(r"transcript|remarks", re.I)

#: IR listings that are not untagged results documents: filings EDGAR already
#: holds, and media.
_SKIP = re.compile(
    r"\b(10-?k|10-?q|20-?f|6-?k|8-?k|annual report|proxy|webcast|audio|video|"
    r"replay|podcast|esg|sustainability|xbrl|terminology|glossary|infographic)\b",
    re.I,
)

#: Content types the extractor reads, by file extension.
CONTENT_TYPES = {
    ".htm": "html",
    ".html": "html",
    ".txt": "text",
    ".pdf": "pdf",
    ".xlsx": "xlsx",
}


def document_type(text: str, default: str) -> str:
    """The first document type whose words ``text`` contains, else ``default``."""
    for name, pattern in _TYPES:
        if pattern.search(text or ""):
            return name
    return default


def exhibit_type(exhibit: str, description: str, name: str) -> str:
    """Document type of an earnings 8-K or 6-K exhibit."""
    if (description or "").strip().upper() == (exhibit or "").strip().upper():
        description = ""
    first = exhibit.upper() in ("EX-99.1", "EX-99", "EX-99.01")
    default = "release" if first else "supplement"
    return document_type(f"{description} {_stem(name)}", default)


def ir_type(category: str, title: str) -> Optional[str]:
    """Document type of an IR feed entry, or None for one to skip."""
    text = f"{category} {title}"
    if _SKIP.search(text) and not _SPOKEN.search(text):
        return None
    return document_type(text, "other")


def content_type(name: str) -> Optional[str]:
    """``html``, ``text``, ``pdf`` or ``xlsx`` by file extension, else None."""
    lowered = name.lower().split("?")[0]
    for extension, kind in CONTENT_TYPES.items():
        if lowered.endswith(extension):
            return kind
    return None


def _stem(name: str) -> str:
    """A file name's words: ``q3fy27cfocommentary.htm`` keeps "commentary"."""
    return re.sub(r"[_\-.]+", " ", name or "")
