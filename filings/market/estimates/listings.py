"""US listings as the SEC publishes them, for the capture's universe
(docs/estimates.md, section 18).

- ``company_tickers_exchange.json``: every ticker the SEC knows with its
  CIK, name and exchange, rebuilt daily by the SEC.
- ``submissions/CIK##########.json``: a company's filings, SIC and names;
  the annual report it files says whether it is a domestic (10-K) or a
  foreign private issuer (20-F, or 40-F for a Canadian one).
- ``daily-index/<yyyy>/QTR<q>/form.<yyyymmdd>.idx``: every filing of a
  day by form type, from which the weekly update reads the delistings
  (Forms 25 and 25-NSE) and deregistrations (15-12B, 15-12G).

SEC's fair-access rule asks every client to identify itself
(``EDGAR_IDENTITY``) and to stay under ten requests a second.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date
from typing import Any, Callable, Iterable, Optional, Sequence

import requests

from ..http import Client, NotFound, Unauthorized
from .universe import FILERS, FORTY_F, TEN_K, TWENTY_F

TICKERS_URL = "https://www.sec.gov/files/company_tickers_exchange.json"
SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik:010d}.json"
SUBMISSIONS_PAGE_URL = "https://data.sec.gov/submissions/{name}"
FORM_INDEX_URL = (
    "https://www.sec.gov/Archives/edgar/daily-index/{day:%Y}/QTR{quarter}/"
    "form.{day:%Y%m%d}.idx"
)

#: The forms that take a class of securities off an exchange (25, and
#: 25-NSE filed by the exchange) or end its registration (15-12B,
#: 15-12G), with their amendments. Each is evidence, never proof: a
#: company files them for a class of notes too, and on moving from one
#: exchange to another (Sysco's 15-12G and Criteo's 25 of December 2026).
DELISTING_FORMS = ("25", "25-NSE", "15-12B", "15-12G")

#: SEC's limit is ten a second; stay under it.
INTERVAL = 0.12

#: A filing's form, with any amendment's ``/A``, and the filer it makes:
#: the annual reports, then the registrations of a company that has filed
#: none yet (a new listing).
ANNUAL_FORMS = {
    "10-K": TEN_K,
    "10-KT": TEN_K,
    "20-F": TWENTY_F,
    "40-F": FORTY_F,
}
REGISTRATION_FORMS = {
    "S-1": TEN_K,
    "S-4": TEN_K,
    "10-12B": TEN_K,
    "10-12G": TEN_K,
    "F-1": TWENTY_F,
    "F-4": TWENTY_F,
    "20FR12B": TWENTY_F,
    "40FR12B": FORTY_F,
}
#: Older pages read for a company whose recent filings hold no annual
#: report (a bank's recent filings are months of prospectus supplements).
OLDER_PAGES = 3


@dataclass(frozen=True)
class Listing:
    """One row of the SEC's tickers file."""

    cik: int
    name: str
    ticker: str
    exchange: Optional[str]


@dataclass(frozen=True)
class Submissions:
    """What the build reads of a company's submissions."""

    cik: int
    name: str
    sic: Optional[str]
    #: 10-K, 20-F or 40-F, from the latest annual report, else the
    #: registration; None where neither was found.
    filer: Optional[str]
    tickers: tuple[str, ...] = ()
    exchanges: tuple[str, ...] = ()


@dataclass(frozen=True)
class Filing:
    """One line of a daily form index."""

    form: str
    name: str
    cik: int
    filed: date
    #: The filing's accession number, from its file name.
    accession: str


_INDEX_LINE = re.compile(
    r"^(?P<form>\S+(?: \S+)?)\s{2,}(?P<name>.+?)\s{2,}(?P<cik>\d+)\s+"
    r"(?P<filed>\d{8})\s+(?P<file>\S+)\s*$"
)


def parse_form_index(text: str, forms: Sequence[str] = DELISTING_FORMS) -> list[Filing]:
    """The filings of a daily form index whose form, amendments aside, is
    one of ``forms``; a 25-NSE is listed under the exchange's CIK and the
    company's alike."""
    wanted = set(forms)
    found = []
    for raw in text.splitlines():
        match = _INDEX_LINE.match(raw)
        if not match or _base(match["form"]) not in wanted:
            continue
        filed = match["filed"]
        accession = match["file"].rsplit("/", 1)[-1].removesuffix(".txt")
        found.append(
            Filing(
                form=match["form"],
                name=match["name"].strip(),
                cik=int(match["cik"]),
                filed=date(int(filed[:4]), int(filed[4:6]), int(filed[6:])),
                accession=accession,
            )
        )
    return found


def sec_client(identity: str, interval: float = INTERVAL) -> Client:
    """A client that names ``identity`` on every request, as SEC asks."""

    def make_session() -> requests.Session:
        http = requests.Session()
        http.headers["User-Agent"] = identity
        http.headers["Accept-Encoding"] = "gzip, deflate"
        return http

    return Client(interval=interval, make_session=make_session)


def parse_tickers(body: Any) -> list[Listing]:
    """The tickers file's rows."""
    fields = list(body.get("fields") or [])
    at = {name: n for n, name in enumerate(fields)}
    found = []
    for row in body.get("data") or []:
        exchange = row[at["exchange"]] if "exchange" in at else None
        found.append(
            Listing(
                cik=int(row[at["cik"]]),
                name=str(row[at["name"]]),
                ticker=str(row[at["ticker"]]).upper(),
                exchange=str(exchange) if exchange else None,
            )
        )
    return found


def _base(form: str) -> str:
    return form[:-2] if form.endswith("/A") else form


def filer_of(forms: Iterable[str]) -> tuple[Optional[str], bool]:
    """The filer ``forms`` (newest first) make, and whether an annual
    report said so (else a registration did, or nothing)."""
    registered: Optional[str] = None
    for form in forms:
        base = _base(form.strip().upper())
        if base in ANNUAL_FORMS:
            return ANNUAL_FORMS[base], True
        if registered is None and base in REGISTRATION_FORMS:
            registered = REGISTRATION_FORMS[base]
    return registered, False


def _forms(block: Any) -> list[str]:
    return [str(f) for f in (block or {}).get("form") or []]


def parse_submissions(body: Any, older: Sequence[Any] = ()) -> Submissions:
    """A submissions response, with the older pages read for it."""
    recent = ((body or {}).get("filings") or {}).get("recent")
    forms = _forms(recent)
    for page in older:
        forms += _forms(page)
    filer, _ = filer_of(forms)
    sic = str(body.get("sic") or "").strip() or None
    return Submissions(
        cik=int(body["cik"]),
        name=str(body.get("name") or ""),
        sic=sic,
        filer=filer if filer in FILERS else None,
        tickers=tuple(str(t) for t in body.get("tickers") or ()),
        exchanges=tuple(str(e) for e in body.get("exchanges") or () if e),
    )


class SecListings:
    """Reads the SEC's tickers file and companies' submissions; each
    response is passed to ``keep`` (a cache) as received."""

    def __init__(
        self,
        client: Client,
        keep: Optional[Callable[[str, Any], None]] = None,
    ) -> None:
        self.client = client
        self.keep = keep

    def _json(self, url: str, name: str) -> Any:
        body = self.client.get_json([url])
        if self.keep is not None:
            self.keep(name, body)
        return body

    def tickers_body(self) -> Any:
        return self._json(TICKERS_URL, "company_tickers_exchange.json")

    def submissions_body(self, cik: int) -> Optional[Any]:
        """A company's submissions, None where the SEC has none."""
        try:
            return self._json(
                SUBMISSIONS_URL.format(cik=cik), f"submissions/CIK{cik:010d}.json"
            )
        except NotFound:
            return None

    def form_index(self, day: date) -> Optional[str]:
        """A day's form index, None for a day with none (a weekend, a
        holiday, a day not published yet, which the SEC answers 403 or
        404)."""
        quarter = (day.month - 1) // 3 + 1
        url = FORM_INDEX_URL.format(day=day, quarter=quarter)
        try:
            text = self.client.get_text([url])
        except (NotFound, Unauthorized):
            return None
        if self.keep is not None:
            self.keep(f"daily-index/form.{day:%Y%m%d}.idx", text)
        return text

    def submissions(
        self, cik: int, body: Optional[Any] = None
    ) -> Optional[Submissions]:
        """A company's submissions, the older pages read where its recent
        filings name no annual report."""
        body = body if body is not None else self.submissions_body(cik)
        if body is None:
            return None
        recent = ((body.get("filings") or {}).get("recent")) or {}
        _, annual = filer_of(_forms(recent))
        older: list[Any] = []
        if not annual:
            for entry in ((body.get("filings") or {}).get("files") or [])[:OLDER_PAGES]:
                name = str(entry.get("name") or "")
                if not name:
                    continue
                try:
                    page = self._json(
                        SUBMISSIONS_PAGE_URL.format(name=name), f"submissions/{name}"
                    )
                except NotFound:
                    continue
                older.append(page)
                if filer_of(_forms(page))[1]:
                    break
        return parse_submissions(body, older)
