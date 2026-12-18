"""Where the override CSVs live: one file per table and owner.

``migrations/data`` holds the registry ``company-ids.csv`` and two kinds of
folders, each with any of the override files (``kpi-mappings.csv``,
``financial-facts-overrides.csv`` ...), every one with the full header:

- ``global/``: company 0's rows, which apply to every filer;
- ``companies/<ticker>/``: one company's rows, under the first ticker
  ``company-ids.csv`` lists for it (``companies/wmt/``).

A file holds its owner's rows only, so runs on two companies never edit
one file, and a load can replace one company's rows alone. A missing file
is no rows.

A table whose CSV carries ``id`` gives each company its own block of ids,
``company_id * ID_BLOCK`` up to the next block (:func:`id_block`): global
rows keep ``1 .. ID_BLOCK - 1``, Walmart's (15) start at 1,500,000. Two
runs adding rows for two companies can then never take one id.
"""

import csv
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterable, List, Optional

from filings.company_ids import CSV_PATH as COMPANY_IDS_CSV
from filings.company_ids import first_tickers

DATA_DIR = COMPANY_IDS_CSV.parent
GLOBAL_DIR = DATA_DIR / "global"
COMPANIES_DIR = DATA_DIR / "companies"

#: Ids per company in the tables whose CSV carries ``id``.
ID_BLOCK = 100_000


def id_block(company_id: int) -> range:
    """The ids a row of ``company_id`` may take."""
    return range(company_id * ID_BLOCK, (company_id + 1) * ID_BLOCK)


def next_id(company_id: int, taken: Iterable[int]) -> int:
    """The next free id of ``company_id``'s block after the ids it holds."""
    block = id_block(company_id)
    own = [i for i in taken if i in block]
    return max(own) + 1 if own else max(block.start, 1)


@dataclass(frozen=True)
class OverrideFile:
    """One owner's file of one override CSV."""

    company_id: int
    path: Path

    @property
    def name(self) -> str:
        """The path under ``migrations/data``, for messages."""
        return str(self.path.relative_to(DATA_DIR))


def folder(company_id: int) -> Path:
    """The folder that holds ``company_id``'s files (0: ``global/``)."""
    if company_id == 0:
        return GLOBAL_DIR
    tickers = first_tickers()
    if company_id not in tickers:
        raise KeyError(f"company {company_id} is not in {COMPANY_IDS_CSV.name}")
    return COMPANIES_DIR / tickers[company_id].lower()


def path(file_name: str, company_id: int) -> Path:
    """Where ``company_id``'s rows of ``file_name`` go."""
    return folder(company_id) / file_name


def owners() -> Dict[Path, int]:
    """Each folder that may hold override files, with its company."""
    found = {GLOBAL_DIR: 0}
    for company_id, ticker in first_tickers().items():
        found[COMPANIES_DIR / ticker.lower()] = company_id
    return found


def stray_folders() -> List[Path]:
    """Folders under ``companies/`` that name no company: their rows would
    load for nobody, so the loader refuses them."""
    if not COMPANIES_DIR.is_dir():
        return []
    known = set(owners())
    return sorted(p for p in COMPANIES_DIR.iterdir() if p.is_dir() and p not in known)


def files(
    file_name: str, companies: Optional[Iterable[int]] = None
) -> List[OverrideFile]:
    """Every existing file of ``file_name``, global first, then by company
    id; only ``companies``' when given (0 is the global file)."""
    wanted = None if companies is None else set(companies)
    found = [
        OverrideFile(company_id, folder_path / file_name)
        for folder_path, company_id in owners().items()
        if (wanted is None or company_id in wanted)
        and (folder_path / file_name).is_file()
    ]
    return sorted(found, key=lambda f: f.company_id)


def read_rows(
    file_name: str, companies: Optional[Iterable[int]] = None
) -> List[Dict[str, str]]:
    """Every row of ``file_name``, global first, as ``csv.DictReader`` gives
    them: for readers that need the rows as written, not a load's checks."""
    rows: List[Dict[str, str]] = []
    for owned in files(file_name, companies):
        with open(owned.path, encoding="utf-8", newline="") as handle:
            rows.extend(csv.DictReader(handle))
    return rows
