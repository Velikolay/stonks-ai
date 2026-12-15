"""Bytes to text for a stored document."""

from __future__ import annotations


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
