"""EDGAR's list of every name each CIK filed under.

``https://www.sec.gov/Archives/edgar/cik-lookup-data.txt`` lists every
name an SEC filer has filed under, a line per name and CIK
(``EMC CORP:0000790070:``): 1,073,987 lines and 40.7 MB on 2027-01-01,
companies, funds, trusts and people alike, with no dates. It holds the
filers the SEC's list of listed issuers leaves out (:mod:`.listed`): a
company since bought or delisted (EMC, Symantec, Splunk, Yahoo!), under
every name it used. The entity linker (:mod:`filings.graph.link`) reads
it for candidates only: a name is often several CIKs' (Costco Wholesale
under two, Time Warner under three), so a match there decides nothing.

Read through edgartools' throttled client, with ``EDGAR_IDENTITY``, and
kept on disk a week (:func:`fetch`), since it changes by a few names a
day and a run would otherwise download it again.
"""

from __future__ import annotations

import time
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Iterator, Optional

URL = "https://www.sec.gov/Archives/edgar/cik-lookup-data.txt"
#: How long a downloaded copy is read before it is downloaded again.
MAX_AGE_DAYS = 7
#: Where a copy is kept, beside the document store.
FILE_NAME = "cik-lookup-data.txt"


@dataclass(frozen=True)
class FiledName:
    name: str
    cik: int


def parse(lines: Iterable[str]) -> Iterator[FiledName]:
    """Each ``NAME:CIK:`` line as a name and its CIK. A name may hold a
    colon itself, so the CIK is the last field before the closing one; a
    line without a name or a CIK is left out."""
    for line in lines:
        line = line.rstrip("\r\n")
        if not line.endswith(":"):
            continue
        head, _, number = line[:-1].rpartition(":")
        name = " ".join(head.split())
        if not name or not number.isdigit():
            continue
        yield FiledName(name, int(number))


def cached_path(root: Optional[Path] = None) -> Path:
    from filings.documents.store import default_root

    return (root or default_root()) / "sec" / FILE_NAME


def fetch(path: Optional[Path] = None, max_age_days: int = MAX_AGE_DAYS) -> Path:
    """The list on disk, downloaded where the copy there is missing or
    older than ``max_age_days`` (blocking: run it in a thread)."""
    from edgar import httprequests

    target = path or cached_path()
    fresh = target.exists() and (
        time.time() - target.stat().st_mtime < max_age_days * 86400
    )
    if fresh:
        return target
    response = httprequests.get_with_retry(URL)
    httprequests.inspect_response(response)
    target.parent.mkdir(parents=True, exist_ok=True)
    partial = target.with_suffix(".partial")
    partial.write_bytes(response.content)
    partial.replace(target)
    return target


def read(path: Path) -> Iterator[FiledName]:
    with path.open(encoding="latin-1") as lines:
        yield from parse(lines)
