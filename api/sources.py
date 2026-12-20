"""Links from a served value to the text of the document that prints it."""

from __future__ import annotations

import re
from typing import Optional
from urllib.parse import quote

#: Words of a quote put in a text fragment; enough to be unique on a page.
_FRAGMENT_WORDS = 12


def source_link(url: str, source_quote: str, kind: Optional[str] = None) -> str:
    """``url`` with a text fragment for the start of the quoted text.

    A table quote is "row label | column header | printed value": the row
    label is the text to find. A value of ``kind`` xbrl (a statement line, a
    tagged fact) links to its filing, which prints no such text, and a
    calculated one names its components' URLs in its quote, so both are the
    plain URL. Browsers without text-fragment support, and PDFs, ignore the
    fragment. A URL with a fragment of its own (a filing's headcount section,
    ``...10k.htm#employees``) takes the text directive after it.
    """
    if not source_quote or kind in ("xbrl", "calculated") or ":~:" in url:
        return url
    text = source_quote.split(" | ")[0].strip()
    words = re.findall(r"\S+", text)[:_FRAGMENT_WORDS]
    if not words:
        return url
    # A text fragment must percent-encode "-", "," and "&" as well; ``quote``
    # leaves "-" alone.
    encoded = quote(" ".join(words), safe="").replace("-", "%2D")
    return f"{url}{':~:' if '#' in url else '#:~:'}text={encoded}"
