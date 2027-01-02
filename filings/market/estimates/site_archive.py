"""Other sites' consensus pages as the Internet Archive kept them
(docs/estimates.md, section 10): the fiscal years' consensus for the days
no copy of Yahoo's page was kept, mid-2025 to late 2026 above all, when
the archive's visits to Yahoo's page got a consent page, an error or
nothing at all.

Three sites print a consensus the archive kept through that time, and each
is read as the Yahoo archive is (:mod:`.yahoo_archive`): the CDX API's list
of a site's page for the symbol, one copy a day, then at most one copy a
week, each stored as a payload under the site's own source, origin
``other_site``:

- **stockanalysis.com**'s forecast page (``/stocks/<symbol>/forecast``)
  embeds its annual table as data: each fiscal year's date, EPS and
  revenue, and ``lastDate``, the last year reported; the years after it
  are the consensus, one free year from about 2025, its later years marked
  ``[PRO]``. A reported year's date is its fiscal year's end, a forecast
  year's is not always: the pages to mid-2025 date the first three at the
  end of the calendar quarter holding the year's end (NVIDIA's fiscal 2025,
  to January 26, as "2025-03-31"; Costco's, to August 31, as
  "2025-09-30"), so a forecast year ends where the last reported one did,
  whole years later. From July 2026 the table prints two EPS, ``eps``, a
  consensus on GAAP, and ``adjustedEps``, the analysts' own basis, which
  is Yahoo's (AMD's fiscal 2026 on 2026-07-21: 5.40 and 7.43322, Yahoo's
  7.43322), so ``adjustedEps`` is read where the year has one. A page
  whose company reports in another currency says so ("Financial currency
  is TWD.").
- **MarketWatch**'s analyst estimates page and **Barron's** research and
  ratings page print FactSet's "Estimate Trends" for each fiscal year:
  ``Current``, ``1 Month Ago`` and ``3 Months Ago``. Only the last two are
  read, each on the day a month or three months before the copy: measured
  against Yahoo (2027-01-01, 797 copies of 2024-2026), a month's and three
  months' figures sat within 5% of Yahoo's of their day 73% to 96% of the
  time, a median 0.4% to 0.9% apart, while ``Current``, and the yearly
  averages beside it, sat within 5% only 46% to 58% of the time, a page
  repeating figures weeks old. Their years are the company's fiscal years
  (FactSet's "FY 2026" is NVIDIA's year to January 2026), dated on the
  listing's year-end month, which the provider's rows give; a page whose
  "will report FY X earnings on" day is not within 150 days after year X
  ends is not read, its years standing on another calendar.

stockanalysis.com's figures sat within 5% of Yahoo's of the same days 87%
to 93% of the time for EPS and within 3% 90% to 92% for revenue, a median
2% apart. Each site is its own panel, so a site's figure stands only where
no figure of the provider's is known (the ``estimates`` stages and the
API): a forward P/E steps by about 2% where it moves from one to the other.

The archive serves some copies from another capture than the one asked
for, months away at times (Alphabet's Barron's page of 2025-01-21 came
from 2025-12-31, and 29 of the 800 copies measured came from another
day): such a copy is not read (:meth:`SiteArchive.page`), since its
figures are not of the day it is listed under.

Only layouts from :data:`SINCE` are listed: they are the ones measured.
Every ``$`` on these pages is a dollar, so a listing whose provider
consensus is in another currency is not read (TSMC, ASML:
:func:`~.ingest.other_sites_refused`).
"""

from __future__ import annotations

import gzip
import json
import re
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any, Iterable, Mapping, Optional, Sequence
from urllib.parse import parse_qs, unquote, urlsplit

import requests

from filings.models.estimates import (
    EPS,
    OTHER_SITE,
    REVENUE,
    YEAR,
    ArchivedPage,
    Capture,
    Estimate,
    Metric,
    TrendPoint,
)

from ..http import Client, NotFound
from . import yahoo, yahoo_archive
from .provider import ProviderError

STOCKANALYSIS = "stockanalysis"
MARKETWATCH = "marketwatch"
BARRONS = "barrons"
#: The sites read, in the order a backfill reads them.
SITES = (STOCKANALYSIS, MARKETWATCH, BARRONS)

#: Each site's page for a symbol (lower case), as the CDX API lists it.
ADDRESSES = {
    STOCKANALYSIS: "stockanalysis.com/stocks/{symbol}/forecast",
    MARKETWATCH: "www.marketwatch.com/investing/stock/{symbol}/analystestimates",
    BARRONS: "www.barrons.com/market-data/stocks/{symbol}/research-ratings",
}
#: The path of each site's page, a symbol's place marked.
_PATHS = {
    STOCKANALYSIS: ("stocks", "{symbol}", "forecast"),
    MARKETWATCH: ("investing", "stock", "{symbol}", "analystestimates"),
    BARRONS: ("market-data", "stocks", "{symbol}", "research-ratings"),
}

#: The first day listed: the layouts these readers were measured on.
SINCE = date(2024, 1, 1)
#: Copies tried in one week until one reads.
PER_WEEK = 2
#: The most days a page's report date may follow the end of the fiscal year
#: it names.
REPORT_DAYS = 150

#: The currency the pages' ``$`` is in.
DOLLAR = "USD"

#: How a payload was read.
STOCKANALYSIS_TABLE = "stockanalysis_table"
FACTSET_TRENDS = "factset_trends"


# --- Listing --------------------------------------------------------------


def own_page(site: str, original: str, symbol: str) -> bool:
    """Whether an archived address is ``symbol``'s page on ``site``: the
    prefix also matches another symbol that starts the same way, a
    sub-page, and MarketWatch's copies of another exchange's listing
    (``?countrycode=uk``)."""
    parts = urlsplit(original if "://" in original else f"https://{original}")
    path = tuple(unquote(p).lower() for p in parts.path.split("/") if p)
    wanted = tuple(p.format(symbol=symbol.lower()) for p in _PATHS[site])
    if path != wanted:
        return False
    query = {k.lower(): v for k, v in parse_qs(parts.query).items()}
    country = (query.get("countrycode") or ["us"])[0].lower()
    return country == "us"


def cdx_params(site: str, symbol: str) -> dict[str, str]:
    return {
        **yahoo_archive.cdx_params(ADDRESSES[site].format(symbol=symbol.lower())),
        "from": SINCE.strftime("%Y%m%d"),
    }


def captures_of(site: str, rows: Iterable[Sequence[Any]], symbol: str) -> list[Capture]:
    """The CDX rows that are ``symbol``'s page on ``site`` as HTML, from
    :data:`SINCE`, one a day (in New York), oldest first."""
    found: dict[date, Capture] = {}
    for row in rows:
        if len(row) < 2 or not str(row[0]).isdigit() or len(str(row[0])) < 14:
            continue
        timestamp, original = str(row[0]), str(row[1])
        if len(row) >= 3 and str(row[2]) not in ("200", "-"):
            continue
        if len(row) >= 4 and "html" not in str(row[3]):
            continue
        if not own_page(site, original, symbol):
            continue
        capture = Capture(timestamp, original)
        day = yahoo_archive.day_of(capture)
        if day >= SINCE:
            found.setdefault(day, capture)
    return [found[d] for d in sorted(found)]


#: A saved listing: each site's CDX rows (timestamp and address first) by
#: symbol, in lower case.
Listings = Mapping[str, Mapping[str, Sequence[Sequence[Any]]]]


def load_listings(path: Path) -> dict[str, dict[str, list[list[Any]]]]:
    """A listing the CDX API gave before, saved as JSON, ``{site: {symbol:
    [[timestamp, original, ...], ...]}}``, so a backfill can read the copies
    it names while the archive refuses its index (``LISTINGS=``); a site or
    a shape it does not know is an error."""
    try:
        data = json.loads(path.read_text())
    except (OSError, ValueError) as exc:
        raise ValueError(f"cannot read the listing {path}: {exc}") from exc
    if not isinstance(data, dict):
        raise ValueError(f"{path}: a listing is an object of sites")
    listed: dict[str, dict[str, list[list[Any]]]] = {}
    for site, symbols in data.items():
        if site not in SITES:
            raise ValueError(f"{path}: {site!r} is not one of {', '.join(SITES)}")
        if not isinstance(symbols, dict) or not all(
            isinstance(rows, list)
            and all(isinstance(r, list) and len(r) >= 2 for r in rows)
            for rows in symbols.values()
        ):
            raise ValueError(f"{path}: {site}'s symbols list no CDX rows")
        listed[site] = {str(k).lower(): v for k, v in symbols.items()}
    return listed


# --- stockanalysis.com ------------------------------------------------------

_ANNUAL = re.compile(r"table:\{annual:\{(.{0,12000}?)\},quarterly:", re.S)
_NOTED_CURRENCY = re.compile(r"Financial currency is ([A-Z]{3})\b")
_TRADED_CURRENCY = re.compile(r'\bcurrency:"([A-Z]{3})"')
_ITEM = re.compile(r'"[^"]*"|[^,]+')


def _array(blob: str, key: str) -> Optional[list[str]]:
    """One of the table's arrays as its items' text: ``eps:[5.61,"[PRO]"]``
    is ``["5.61", '"[PRO]"']``."""
    m = re.search(
        r"(?<![A-Za-z])" + re.escape(key) + r':\[((?:"[^"]*"|[^\]"])*)\]', blob
    )
    if m is None:
        return None
    return [t.strip() for t in _ITEM.findall(m.group(1))]


def _number(item: Optional[str]) -> Optional[Decimal]:
    if item is None or item.startswith('"') or item in ("null", "undefined", ""):
        return None
    try:
        value = Decimal(item)
    except InvalidOperation:
        return None
    return value if value.is_finite() else None


def _unquoted(item: str) -> str:
    return item.strip().strip('"')


def _years_after(day: date, years: int) -> date:
    """``day`` whole years later, February 28 for a 29th."""
    try:
        return day.replace(year=day.year + years)
    except ValueError:
        return day.replace(year=day.year + years, day=28)


def stockanalysis_payload(capture: Capture, body: bytes) -> Optional[dict]:
    """What is kept of a stockanalysis.com copy: its annual table as the
    page's data printed it and the currency the page names, or None where
    it holds no such table."""
    raw = body.decode("utf-8", errors="replace")
    m = _ANNUAL.search(raw)
    if m is None:
        return None
    noted = _NOTED_CURRENCY.search(raw)
    traded = _TRADED_CURRENCY.search(raw)
    currency_text = noted.group(0) if noted else (traded.group(0) if traded else "")
    return {
        "layout": STOCKANALYSIS_TABLE,
        "capture": capture.url,
        "annual": m.group(1),
        "currency": currency_text,
    }


def read_stockanalysis(stored: dict) -> list[tuple[Estimate, str]]:
    """The fiscal years a stockanalysis.com table prints after its last
    reported one (``lastDate``), each EPS and revenue with the analysts the
    table counts for the year and the items it was read from, ending where
    the last reported year did, whole years later. A year whose figure is
    ``[PRO]`` or null has none."""
    blob = str(stored.get("annual") or "")
    dates, last = _array(blob, "dates"), re.search(r"\blastDate:(\d+)", blob)
    if not dates or last is None or int(last.group(1)) >= len(dates):
        return []
    try:
        reported = date.fromisoformat(_unquoted(dates[int(last.group(1))])[:10])
    except ValueError:
        return []
    years = _array(blob, "fiscalYear") or [_unquoted(d)[:4] for d in dates]
    noted = re.search(r"\b([A-Z]{3})\b", str(stored.get("currency") or ""))
    currency = noted.group(1) if noted else None
    arrays: dict[Metric, Optional[list[str]]] = {
        EPS: _array(blob, "eps"),
        REVENUE: _array(blob, "revenue"),
    }
    adjusted = _array(blob, "adjustedEps")
    counts = _array(blob, "analysts") or []
    found = []
    for i in range(int(last.group(1)) + 1, len(dates)):
        printed = _unquoted(dates[i])
        end = _years_after(reported, i - int(last.group(1)))
        year = _unquoted(years[i]) if i < len(years) else str(end.year)
        count = _number(counts[i]) if i < len(counts) else None
        analysts = int(count) if count is not None and count > 0 else None
        for metric, items in arrays.items():
            item = items[i] if items and i < len(items) else None
            name: str = metric
            if metric == EPS and adjusted and i < len(adjusted):
                if _number(adjusted[i]) is not None:
                    item, name = adjusted[i], "adjustedEps"
            mean = _number(item)
            if mean is None:
                continue
            quote = (
                f'fiscalYear "{year}", dates "{printed}": {name} {item} '
                f"(lastDate {last.group(1)}, {reported.isoformat()}; "
                f"{stored.get('currency') or 'no currency'})"
            )
            estimate = Estimate(
                metric, YEAR, end, mean, analysts=analysts, currency=currency
            )
            found.append((estimate, quote))
    return found


# --- FactSet's trends on MarketWatch and Barron's ----------------------------

_TREND = re.compile(
    r"\bFY (\d{4}) (?:EPS )?Estimate Trends Current (\S+) 1 Month Ago (\S+) "
    r"3 Months Ago (\S+)",
    re.I,
)
_REPORTS = re.compile(
    r"will report (?:FY )?(\d{4}) earnings on (\d{2})/(\d{2})/(\d{4})"
)
_DOLLARS = re.compile(r"^(-?)\$(-?)([\d,]*\.?\d+)$")


def dollars(text: str) -> Optional[Decimal]:
    """A figure printed in dollars ("$9.28", "-$0.12", "$-0.12"), else None."""
    m = _DOLLARS.match(text.strip())
    if m is None:
        return None
    try:
        value = Decimal(m.group(3).replace(",", ""))
    except InvalidOperation:
        return None
    return -value if (m.group(1) or m.group(2)) else value


def _month_end(year: int, month: int) -> date:
    return yahoo_archive._month_end(year, month)


def months_before(day: date, months: int) -> date:
    """The same day ``months`` months earlier, the month's last day where
    that month is shorter."""
    n = day.year * 12 + day.month - 1 - months
    year, month = n // 12, n % 12 + 1
    return min(
        date(year, month, 1) + timedelta(days=day.day - 1), _month_end(year, month)
    )


def factset_payload(capture: Capture, body: bytes) -> Optional[dict]:
    """What is kept of a MarketWatch or Barron's copy: its text, or None
    where it prints no fiscal year's trend."""
    tokens = yahoo_archive.text_of(body)
    if not _TREND.search(" ".join(tokens)):
        return None
    return {"layout": FACTSET_TRENDS, "capture": capture.url, "text": tokens}


def read_trends(
    stored: dict, as_of: date, year_end_month: Optional[int]
) -> list[tuple[TrendPoint, str]]:
    """The fiscal years' EPS a page's trends print for a month and three
    months before its day (``as_of``), each with the trend's text. Nothing
    where the listing's year-end month is not known, or the page's report
    date does not follow the year it names (:data:`REPORT_DAYS`)."""
    if year_end_month is None:
        return []
    text = " ".join(str(t) for t in stored.get("text") or ())
    reports = _REPORTS.search(text)
    if reports is not None:
        named = _month_end(int(reports.group(1)), year_end_month)
        on = date(int(reports.group(4)), int(reports.group(2)), int(reports.group(3)))
        if not named <= on <= named + timedelta(days=REPORT_DAYS):
            return []
    found = []
    for m in _TREND.finditer(text):
        end = _month_end(int(m.group(1)), year_end_month)
        for months, item in ((1, m.group(3)), (3, m.group(4))):
            mean = dollars(item)
            if mean is not None:
                point = TrendPoint(
                    EPS, YEAR, end, months_before(as_of, months), mean, DOLLAR
                )
                found.append((point, m.group(0)))
    return found


# --- A copy ------------------------------------------------------------------


def _body(body: bytes) -> bytes:
    """A copy's bytes, unpacked where the archive kept them gzipped."""
    if body[:2] == b"\x1f\x8b":
        try:
            return gzip.decompress(body)
        except OSError:
            return body
    return body


def payload_of(site: str, capture: Capture, body: bytes) -> Optional[dict]:
    """What is kept of a copy that reads, by its site."""
    if site == STOCKANALYSIS:
        return stockanalysis_payload(capture, body)
    return factset_payload(capture, body)


def _stored(data: bytes) -> Optional[dict]:
    stored = yahoo_archive._stored(data)
    return stored if stored and stored.get("layout") else None


def read_payload(data: bytes) -> list[tuple[Estimate, str]]:
    """A stored payload's own figures (stockanalysis.com's table)."""
    stored = _stored(data)
    if stored is None or stored["layout"] != STOCKANALYSIS_TABLE:
        return []
    return read_stockanalysis(stored)


def recall_payload(
    data: bytes, as_of: date, year_end_month: Optional[int]
) -> list[tuple[TrendPoint, str]]:
    """A stored payload's figures for earlier days (FactSet's trends)."""
    stored = _stored(data)
    if stored is None or stored["layout"] != FACTSET_TRENDS:
        return []
    return read_trends(stored, as_of, year_end_month)


def read_page(
    site: str, capture: Capture, body: bytes, year_end_month: Optional[int]
) -> Optional[ArchivedPage]:
    """What one copy says, or None where it gives no figure."""
    stored = payload_of(site, capture, _body(body))
    if stored is None:
        return None
    day = yahoo_archive.day_of(capture)
    data = yahoo.canonical(stored)
    found = read_payload(data)
    recalled = recall_payload(data, day, year_end_month)
    if not found and not recalled:
        return None
    return ArchivedPage(
        capture=capture,
        as_of=day,
        layout=stored["layout"],
        estimates=tuple(e for e, _ in found),
        quotes=tuple((e.group, q) for e, q in found),
        payload=data,
        recalled=tuple(recalled),
    )


class SiteArchive:
    """One other site's consensus page from the Internet Archive."""

    origin = OTHER_SITE
    recalled_origin = OTHER_SITE
    per_week = PER_WEEK

    def __init__(
        self,
        site: str,
        http: Optional[Client] = None,
        listed: Optional[Mapping[str, Sequence[Sequence[Any]]]] = None,
    ) -> None:
        if site not in SITES:
            raise ValueError(f"{site!r} is not one of {', '.join(SITES)}")
        self.name = site
        self.client = http or yahoo_archive.client()
        #: A saved listing's rows by symbol, read instead of the index.
        self.listed = listed

    def symbol_for(self, ticker: str) -> str:
        return ticker.lower()

    def day_of(self, capture: Capture) -> date:
        return yahoo_archive.day_of(capture)

    def unread(self, capture: Capture, body: bytes) -> bytes:
        return yahoo_archive.unread(capture, _body(body))

    def captures(self, symbol: str) -> list[Capture]:
        """Every day from :data:`SINCE` the archive copied the site's page
        for ``symbol``, oldest first: from the saved listing where there is
        one, a symbol it lacks having none."""
        if self.listed is not None:
            return captures_of(self.name, self.listed.get(symbol.lower(), []), symbol)
        address = ADDRESSES[self.name].format(symbol=symbol.lower())
        try:
            answer = self.client.get_json(
                [yahoo_archive.CDX], cdx_params(self.name, symbol)
            )
        except NotFound:
            return []
        except (requests.RequestException, ValueError) as exc:
            raise ProviderError(f"the archive did not list {address}: {exc}") from exc
        return captures_of(
            self.name, answer if isinstance(answer, list) else [], symbol
        )

    def page(
        self, capture: Capture, symbol: str, year_end_month: Optional[int] = None
    ) -> tuple[bytes, Optional[ArchivedPage]]:
        """A copy as received, and what it says: nothing where the archive
        served it from a capture of another day."""
        body, served = self.client.get_served([capture.url])
        other = Capture.from_link(served)
        if other is not None and self.day_of(other) != self.day_of(capture):
            return body, None
        return body, read_page(self.name, capture, body, year_end_month)

    def reread(
        self,
        data: bytes,
        symbol: str,
        as_of: date,
        year_end_month: Optional[int] = None,
    ) -> list[tuple[Estimate, str]]:
        return read_payload(data)

    def recall(
        self,
        data: bytes,
        symbol: str,
        as_of: date,
        year_end_month: Optional[int] = None,
    ) -> list[tuple[TrendPoint, str]]:
        return recall_payload(data, as_of, year_end_month)


def site_archives(
    http: Optional[Client] = None, listings: Optional[Listings] = None
) -> list[SiteArchive]:
    """Every site's archive, on one client, so the archive's pace holds
    across them; with ``listings``, each reads its part of that saved
    listing, not the index."""
    shared = http or yahoo_archive.client()
    return [
        SiteArchive(site, shared, None if listings is None else listings.get(site, {}))
        for site in SITES
    ]
