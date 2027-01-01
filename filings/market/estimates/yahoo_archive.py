"""Yahoo's analyst estimates page as the Internet Archive kept it
(docs/estimates.md, section 10).

The archive's CDX API lists the copies it made of a URL prefix
(:func:`captures`), at most one a day; each copy is read as it was received
(``/web/<timestamp>id_/<url>``). Yahoo printed the page in three layouts,
each read here (:func:`read_page`), all giving the same four periods the
live API serves (this and next quarter, this and next fiscal year), with
range, analyst count and year-ago figure, and where the page printed one
the "next 5 years" growth rate:

- ``table``: ``finance.yahoo.com/q/ae?s=<symbol>``, 2003 to 2016, and
  ``/quote/<symbol>/analysis`` from late 2022 into 2024, whose embedded
  data is encrypted: the page's text, its "Earnings Est(imate)", "Revenue
  Est(imate)" and "Growth Est(imates)" tables. A column names its period
  as a month and year ("Mar-05", "Dec 12", "(Dec 2022)"), a year alone
  ("(2023)", the year it ends), or nothing (2003 and 2004), where a quarter
  follows the "Earnings History" table's last and a year is the one that
  quarter falls in, and the next, by the listing's year-end month.
- ``app_main``: ``/quote/<symbol>/analysis``, 2018 to 2022, whose
  ``root.App.main`` holds the quoteSummary modules the live API answers
  (``QuoteSummaryStore``), with no currency on an estimate.
- ``sveltekit``: from 2024, the quoteSummary response itself, embedded as
  the page fetched it.

Both JSON layouts are read by the live adapter's own parser. A page's
EPS trend, each period's mean 7, 30, 60 and 90 days before the copy, is
read too (:func:`read_trend`, origin ``archive_trend``); its actuals are
kept in its payload only. An estimate takes
its own currency, else the page's ("Currency in USD", which Yahoo prints
from about 2010, or the price's in the JSON), else none: TSMC's pages
print its revenue in US dollars where the live API gives it in New Taiwan
dollars. The payload kept is what the parser read: the quoteSummary JSON,
or the page's text, since the 2023 and 2024 pages are close to a megabyte
gzipped.

The archive answers slowly and often refuses with a 503: a request is
spaced :data:`INTERVAL` seconds after the last and retried with a long
backoff (:func:`client`). Its terms allow personal research use.
"""

from __future__ import annotations

import calendar
import json
import logging
import re
from datetime import date, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any, Iterable, Optional, Sequence
from urllib.parse import parse_qs, unquote, urlsplit

import requests
from lxml import html as lxml_html

from filings.models.estimates import (
    ARCHIVE,
    ARCHIVE_TREND,
    EPS,
    EPS_GROWTH_LONG_TERM,
    LONG_TERM,
    QUARTER,
    REVENUE,
    YEAR,
    ArchivedPage,
    Capture,
    Estimate,
    Metric,
    Period,
    TrendPoint,
)

from ..http import Client, NotFound
from . import yahoo
from .provider import ProviderError

logger = logging.getLogger(__name__)

NAME = yahoo.NAME
CDX = "https://web.archive.org/cdx/search/cdx"
#: The page's two addresses: before 2017 and after.
PREFIXES = (
    "finance.yahoo.com/q/ae?s={symbol}",
    "finance.yahoo.com/quote/{symbol}/analysis",
)
#: Seconds between two requests to the archive, the documents' pace.
INTERVAL = 4.0
#: The CDX API takes 30 seconds or more for a site.
TIMEOUT = 180.0
#: Copies tried in one week until one reads.
PER_WEEK = 3

TABLE = "table"
APP_MAIN = "app_main"
SVELTEKIT = "sveltekit"
LAYOUTS = (TABLE, APP_MAIN, SVELTEKIT)


def client() -> Client:
    """A client paced for the archive: one request every :data:`INTERVAL`
    seconds, three more rounds after 30, 60 and 120 seconds."""
    return Client(interval=INTERVAL, rounds=4, backoff=30.0, timeout=TIMEOUT)


# --- Listing --------------------------------------------------------------


def _own_symbol(original: str, symbol: str) -> bool:
    """Whether an archived address is ``symbol``'s page: the prefix also
    matches AAPL.MX and TSMA.TO."""
    parts = urlsplit(original)
    wanted = symbol.upper()
    if parts.path.rstrip("/").endswith("/q/ae"):
        values = parse_qs(parts.query, keep_blank_values=True).get("s") or [""]
        value = unquote(values[0]).replace("+", " ").strip().split(" ")[0]
        return value.upper() == wanted
    path = [unquote(p) for p in parts.path.split("/") if p]
    return (
        len(path) >= 3
        and path[0] == "quote"
        and path[1].upper() == wanted
        and (path[2] == "analysis")
    )


def cdx_params(prefix: str) -> dict[str, str]:
    return {
        "url": prefix,
        "matchType": "prefix",
        "output": "json",
        "fl": "timestamp,original,statuscode,mimetype",
        "filter": "statuscode:200",
        "collapse": "timestamp:8",
    }


def captures_of(rows: Iterable[Sequence[Any]], symbol: str) -> list[Capture]:
    """The CDX rows that are ``symbol``'s page as HTML, one a day (in New
    York), oldest first. A header row is passed over."""
    found: dict[date, Capture] = {}
    for row in rows:
        if len(row) < 2 or not str(row[0]).isdigit() or len(str(row[0])) < 14:
            continue
        timestamp, original = str(row[0]), str(row[1])
        if len(row) >= 3 and str(row[2]) not in ("200", "-"):
            continue
        if len(row) >= 4 and "html" not in str(row[3]):
            continue
        if not _own_symbol(original, symbol):
            continue
        capture = Capture(timestamp, original)
        found.setdefault(day_of(capture), capture)
    return [found[d] for d in sorted(found)]


def day_of(capture: Capture) -> date:
    """The day a copy stands for, where the US markets are."""
    return capture.taken.astimezone(yahoo.NEW_YORK).date()


# --- Reading a page -------------------------------------------------------


def _month_end(year: int, month: int) -> date:
    return date(year, month, calendar.monthrange(year, month)[1])


def _plus_months(day: date, months: int) -> date:
    n = day.year * 12 + day.month - 1 + months
    return _month_end(n // 12, n % 12 + 1)


_MONTHS = {m.lower(): n for n, m in enumerate(calendar.month_abbr) if m}
_MONTH_YEAR = re.compile(r"\b([A-Za-z]{3})[a-z]*\.?[- ]?'?(\d{4}|\d{2})\b")
_YEAR = re.compile(r"\(?\b(\d{4})\)?")
_SLASHED = re.compile(r"\b(\d{1,2})/(\d{1,2})/(\d{4})\b")
_COLUMN = re.compile(r"^(Current|Next) (Qtr|Year)\.?$")
_CURRENCY = re.compile(r"Currency in ([A-Z]{3})\b")
_SCALES = {
    "K": Decimal(10) ** 3,
    "M": Decimal(10) ** 6,
    "B": Decimal(10) ** 9,
    "T": Decimal(10) ** 12,
}

#: A table's row labels and what each is of the estimate.
_ROWS = {
    "Avg. Estimate": "mean",
    "No. of Analysts": "analysts",
    "Low Estimate": "low",
    "High Estimate": "high",
    "Year Ago EPS": "year_ago",
    "Year Ago Sales": "year_ago",
    "Sales Growth (year/est)": None,
}
_SECTIONS: dict[str, Metric] = {
    "Earnings Est": EPS,
    "Earnings Estimate": EPS,
    "Revenue Est": REVENUE,
    "Revenue Estimate": REVENUE,
}
_LONG_TERM_ROW = "Next 5 Years (per annum)"
#: The EPS trend table's heading ("EPS Trends" on the pages to 2016) and
#: its rows, each the days before the copy it gives the mean of.
_TREND_SECTIONS = ("EPS Trend", "EPS Trends")
_TREND_ROWS = {
    "Current Estimate": 0,
    "7 Days Ago": 7,
    "30 Days Ago": 30,
    "60 Days Ago": 60,
    "90 Days Ago": 90,
}


def text_of(body: bytes) -> list[str]:
    """A page's text, one entry per text node outside scripts and styles."""
    doc: Any = lxml_html.fromstring(body)
    for node in doc.xpath("//script|//style|//noscript"):
        node.drop_tree()
    return [" ".join(t.split()) for t in doc.xpath("//body//text()") if t.strip()]


def figure(text: str) -> Optional[Decimal]:
    """A printed figure: "0.43", "-1.05", "(0.05)", "1.70B", "45.00",
    "12.5%" (as 0.125); "N/A", "NaN" and anything else is None. Tesla's
    2010 pages print "Year Ago Sales NaN" for the quarters before its
    first public one, which Decimal reads as a number."""
    t = text.strip().replace(",", "")
    if not t or t.upper() in ("N/A", "NA", "-", "--"):
        return None
    negative = t.startswith("(") and t.endswith(")")
    t = t.strip("()")
    scale = Decimal(1)
    if t.endswith("%"):
        scale, t = Decimal("0.01"), t[:-1]
    elif t[-1:].upper() in _SCALES:
        scale, t = _SCALES[t[-1].upper()], t[:-1]
    try:
        value = Decimal(t) * scale
    except InvalidOperation:
        return None
    if not value.is_finite():
        return None
    if scale > 1:
        value = value.quantize(Decimal(1))  # whole units of the currency
    return -value if negative else value


def _period_label(
    text: str, span: str, year_end_month: Optional[int]
) -> Optional[date]:
    m = _MONTH_YEAR.search(text)
    if m and m.group(1).lower() in _MONTHS:
        year = int(m.group(2))
        year += 2000 if year < 100 else 0
        return _month_end(year, _MONTHS[m.group(1).lower()])
    m = _YEAR.search(text)
    if m and span == "Year" and year_end_month:
        return _month_end(int(m.group(1)), year_end_month)
    return None


def _history_last(tokens: Sequence[str]) -> Optional[date]:
    """The last quarter the page's "Earnings History" table names."""
    try:
        start = tokens.index("Earnings History")
    except ValueError:
        return None
    last = None
    for token in tokens[start + 1 : start + 6]:
        m = _SLASHED.search(token)
        if m:
            last = _month_end(int(m.group(3)), int(m.group(1)))
            continue
        m = _MONTH_YEAR.search(token)
        if m and m.group(1).lower() in _MONTHS:
            year = int(m.group(2)) + (2000 if len(m.group(2)) == 2 else 0)
            last = _month_end(year, _MONTHS[m.group(1).lower()])
    return last


def _columns(
    header: Sequence[str], year_end_month: Optional[int], history_last: Optional[date]
) -> list[tuple[str, Period, Optional[date], bool]]:
    """The four columns' names, spans, period ends, and whether the end was
    inferred. A column that names no period ends three and six months after
    the history's last quarter (a quarter), or, given the listing's
    ``year_end_month``, at the year end that closes the current quarter and
    a year after it (a year), else is left without an end."""
    columns: list[list[str]] = []
    for token in header:
        if _COLUMN.match(token):
            columns.append([token])
        elif columns:
            columns[-1].append(token)
    out: list[tuple[str, Period, Optional[date], bool]] = []
    for parts in columns:
        name, label = parts[0], " ".join(parts[1:]).strip(" ()")
        span = _COLUMN.match(name)
        assert span is not None
        period: Period = QUARTER if span.group(2) == "Qtr" else YEAR
        end = _period_label(label, span.group(2), year_end_month) if label else None
        inferred = False
        current = span.group(1) == "Current"
        if end is None and not label and period == QUARTER and history_last:
            end = _plus_months(history_last, 3 * (1 if current else 2))
            inferred = True
        elif end is None and not label and history_last and year_end_month:
            # The current year is the one the current quarter falls in.
            quarter = _plus_months(history_last, 3)
            ahead = (year_end_month - quarter.month) % 12
            end = _plus_months(quarter, ahead + (0 if current else 12))
            inferred = True
        out.append((f"{name} {label}".strip(), period, end, inferred))
    return out


def _years_ok(columns: list[tuple[str, Period, Optional[date], bool]]) -> bool:
    """The current year must end on or after three months before the
    current quarter and within a year after it, and the next year a year
    after it: else the page names a year by its start, or a year by its
    year alone for a listing whose year end is not the one given."""
    quarters = [e for _, p, e, _ in columns if p == QUARTER and e]
    years = [e for _, p, e, _ in columns if p == YEAR and e]
    if not quarters or not years:
        return True
    first = min(quarters)
    if not (_plus_months(first, -3) <= years[0] <= _plus_months(first, 12)):
        return False
    return all(_plus_months(a, 12) == b for a, b in zip(years, years[1:]))


def _table(
    tokens: Sequence[str],
    start: int,
    metric: Metric,
    year_end_month: Optional[int],
    history_last: Optional[date],
    currency: Optional[str],
) -> list[tuple[Estimate, str, bool]]:
    """One "Earnings Est" or "Revenue Est" table from its heading at
    ``start``: its estimates, each with the text it was read from and
    whether its period end was inferred."""
    n = start + 1
    header: list[str] = []
    while n < len(tokens) and tokens[n] not in _ROWS:
        header.append(tokens[n])
        n += 1
        if len(header) > 16:
            return []
    columns = _columns(header, year_end_month, history_last)
    if len(columns) != 4:
        return []
    if not _years_ok(columns):
        columns = [(c, p, e if p == QUARTER else None, i) for c, p, e, i in columns]
    rows: dict[str, list[Optional[Decimal]]] = {}
    printed: dict[str, list[str]] = {}
    while n + 4 < len(tokens) and tokens[n] in _ROWS:
        label, values = tokens[n], list(tokens[n + 1 : n + 5])
        field = _ROWS[label]
        if field is not None:
            rows[field] = [figure(v) for v in values]
            printed[label] = values
        n += 5
    out = []
    for i, (name, period, end, inferred) in enumerate(columns):
        mean = (rows.get("mean") or [None] * 4)[i]
        analysts = (rows.get("analysts") or [None] * 4)[i]
        if end is None or mean is None or analysts == 0:
            continue
        estimate = Estimate(
            metric=metric,
            period=period,
            period_end=end,
            mean=mean,
            low=(rows.get("low") or [None] * 4)[i],
            high=(rows.get("high") or [None] * 4)[i],
            analysts=None if analysts is None else int(analysts),
            year_ago=(rows.get("year_ago") or [None] * 4)[i],
            currency=currency,
        )
        quote = f"{tokens[start]} | {name}: " + "; ".join(
            f"{label} {values[i]}" for label, values in printed.items()
        )
        out.append((estimate, quote, inferred))
    return out


def _history_first_actual(tokens: Sequence[str]) -> Optional[Decimal]:
    """The first actual the "Earnings History" table prints."""
    try:
        start = tokens.index("Earnings History")
        row = tokens.index("EPS Actual", start)
    except ValueError:
        return None
    return figure(tokens[row + 1]) if row + 1 < len(tokens) else None


def read_tables(
    tokens: Sequence[str], year_end_month: Optional[int] = None
) -> list[tuple[Estimate, str]]:
    """The estimates a page's text prints, each with its quote: the EPS and
    revenue tables, and the company's "next 5 years" growth rate."""
    currency = None
    for token in tokens:
        m = _CURRENCY.search(token)
        if m:
            currency = m.group(1)
            break
    history_last = _history_last(tokens)
    read: list[tuple[Estimate, str, bool]] = []
    for n, token in enumerate(tokens):
        metric = _SECTIONS.get(token)
        if metric is not None:
            read.extend(
                _table(tokens, n, metric, year_end_month, history_last, currency)
            )
    # A quarter the page names no period for follows the history's last
    # only where its year-ago figure is that history's first actual.
    first = next(
        (e for e, _, i in read if i and e.metric == EPS and e.period == QUARTER), None
    )
    trusted = first is not None and first.year_ago == _history_first_actual(tokens)
    found: list[tuple[Estimate, str]] = []
    seen: set[tuple] = set()
    for estimate, quote, inferred in read:
        if (inferred and not trusted) or estimate.group in seen:
            continue
        seen.add(estimate.group)
        found.append((estimate, quote))
    for n, token in enumerate(tokens):
        if token == _LONG_TERM_ROW and n + 1 < len(tokens):
            rate = figure(tokens[n + 1])
            group = (EPS_GROWTH_LONG_TERM, LONG_TERM, None)
            if rate is not None and tokens[n + 1].endswith("%") and group not in seen:
                seen.add(group)
                found.append(
                    (
                        Estimate(EPS_GROWTH_LONG_TERM, LONG_TERM, None, rate),
                        f"Growth Est | {token}: {tokens[n + 1]}",
                    )
                )
    return found


def read_trend(
    tokens: Sequence[str],
    as_of: date,
    estimates: Sequence[Estimate],
    year_end_month: Optional[int] = None,
) -> list[tuple[TrendPoint, str]]:
    """The page's "EPS Trend" table: each period's mean 7, 30, 60 and 90
    days before the copy's day, each with the text it was read from. A
    column is read only where it is a period of the page's EPS table
    (``estimates``, as :func:`read_tables` kept them) and its current
    estimate is that period's mean, so a column dated otherwise than the
    estimates, or a table that does not line up with them, adds nothing.
    Its currency is the estimate's."""
    start = next((n for n, t in enumerate(tokens) if t in _TREND_SECTIONS), None)
    if start is None:
        return []
    n = start + 1
    header: list[str] = []
    while n < len(tokens) and tokens[n] not in _TREND_ROWS:
        header.append(tokens[n])
        n += 1
        if len(header) > 16:
            return []
    columns = _columns(header, year_end_month, _history_last(tokens))
    if len(columns) != 4:
        return []
    if not _years_ok(columns):
        columns = [(c, p, e if p == QUARTER else None, i) for c, p, e, i in columns]
    rows: dict[str, list[str]] = {}
    while n + 4 < len(tokens) and tokens[n] in _TREND_ROWS:
        rows[tokens[n]] = list(tokens[n + 1 : n + 5])
        n += 5
    current = rows.get("Current Estimate")
    if current is None:
        return []
    kept = {e.group: e for e in estimates if e.metric == EPS}
    out: list[tuple[TrendPoint, str]] = []
    for i, (name, period, end, _) in enumerate(columns):
        estimate = kept.get((EPS, period, end))
        if estimate is None or figure(current[i]) != estimate.mean:
            continue
        for label, values in rows.items():
            days = _TREND_ROWS[label]
            mean = figure(values[i])
            if days == 0 or mean is None:
                continue
            point = TrendPoint(
                EPS, period, end, as_of - timedelta(days=days), mean, estimate.currency
            )
            out.append((point, f"{tokens[start]} | {name}: {label} {values[i]}"))
    return without_misprints(out, estimates)


#: How far from both its neighbours a recalled mean is a misprint, where the
#: two agree within it (:func:`without_misprints`).
MISPRINT = Decimal("1.5")


def _apart(a: Decimal, b: Decimal) -> Optional[bool]:
    """Whether two means are more than :data:`MISPRINT` times apart, or
    None where a zero or a sign leaves it unsaid."""
    if a == 0 or b == 0 or (a > 0) != (b > 0):
        return None
    return max(a / b, b / a) > MISPRINT


def without_misprints(
    points: Sequence[tuple[TrendPoint, str]], estimates: Sequence[Estimate]
) -> list[tuple[TrendPoint, str]]:
    """A page's EPS trend without the means its own neighbours contradict:
    a period's figure 7, 30 or 60 days back that is more than
    :data:`MISPRINT` times from the figures on either side of it in the
    page's trend (the current estimate after the 7 days), where those two
    agree within it. Moody's page of 2023-06-27 prints its 2023 EPS 60
    days back as 66.67, between 9.85 thirty days back and 9.29 ninety, and
    the pages of those days printed 9.3 to 9.9. The farthest figure has one
    neighbour only and stands, as a move does."""
    current = {e.group: e.mean for e in estimates if e.metric == EPS}
    paths: dict[tuple, list[TrendPoint]] = {}
    for point, _ in points:
        paths.setdefault(point.group, []).append(point)
    left: set[tuple] = set()
    for group, path in paths.items():
        path = sorted(path, key=lambda p: p.day, reverse=True)
        means = [current.get(group)] + [p.mean for p in path]
        for k, point in enumerate(path, start=1):
            if k + 1 >= len(means):
                continue
            before, after = means[k - 1], means[k + 1]
            if before is None or after is None:
                continue
            if (
                _apart(before, after) is False
                and _apart(point.mean, before)
                and _apart(point.mean, after)
            ):
                left.add((group, point.day))
    return [(p, q) for p, q in points if (p.group, p.day) not in left]


_APP_MAIN = re.compile(rb"root\.App\.main\s*=\s*(\{.*?\});\s*\n", re.S)


def _app_main(body: bytes) -> Optional[dict]:
    m = _APP_MAIN.search(body)
    if not m:
        return None
    try:
        data = json.loads(m.group(1))
    except ValueError:
        return None
    context = data.get("context") if isinstance(data, dict) else None
    if not isinstance(context, dict):
        return None  # 2023 and after: encrypted
    stores = (context.get("dispatcher") or {}).get("stores") or {}
    store = stores.get("QuoteSummaryStore") if isinstance(stores, dict) else None
    if not isinstance(store, dict) or "earningsTrend" not in store:
        return None
    return {"quoteSummary": {"result": [store], "error": None}}


def _sveltekit(body: bytes) -> Optional[dict]:
    if b"data-sveltekit-fetched" not in body:
        return None
    doc: Any = lxml_html.fromstring(body)
    for node in doc.xpath('//script[@type="application/json"][@data-url]'):
        if "/quoteSummary/" not in (node.get("data-url") or ""):
            continue
        try:
            fetched = json.loads(node.text or "")
            inner = fetched.get("body")
            answer = json.loads(inner) if isinstance(inner, str) else inner
        except (ValueError, AttributeError):
            continue
        result = ((answer or {}).get("quoteSummary") or {}).get("result") or []
        if result and "earningsTrend" in (result[0] or {}):
            return dict(answer)
    return None


def _from_json(
    answer: dict, symbol: str, as_of: date, url: str
) -> tuple[list[tuple[Estimate, str]], list[tuple[TrendPoint, str]]]:
    """A JSON layout's estimates and EPS trend, read as the live response
    is (a trend point dated on or after its period's reported day left
    out), each in the price's currency where the page gives it none."""
    try:
        consensus = yahoo.parse(answer, symbol, as_of, url)
    except ProviderError:
        return [], []
    result = answer["quoteSummary"]["result"][0] or {}
    price = (result.get("price") or {}).get("currency") or None
    out = []
    for e in consensus.estimates:
        if e.currency is None and e.metric != EPS_GROWTH_LONG_TERM and price:
            e = Estimate(
                e.metric,
                e.period,
                e.period_end,
                e.mean,
                e.low,
                e.high,
                e.analysts,
                e.year_ago,
                price,
            )
        out.append((e, ""))
    trend = [
        (
            (
                p
                if p.currency is not None or not price
                else TrendPoint(p.metric, p.period, p.period_end, p.day, p.mean, price)
            ),
            "",
        )
        for p in consensus.trend
    ]
    return out, without_misprints(trend, [e for e, _ in out])


def read_page(
    capture: Capture,
    body: bytes,
    symbol: str,
    year_end_month: Optional[int] = None,
) -> Optional[ArchivedPage]:
    """What one copy of the page says, or None where it holds no consensus
    in a layout this reads. ``year_end_month`` dates a year the page names
    by its year alone (the listing's provider rows give it)."""
    as_of = day_of(capture)
    for layout, find in ((APP_MAIN, _app_main), (SVELTEKIT, _sveltekit)):
        answer = find(body)
        if answer is not None:
            found, recalled = _from_json(answer, symbol, as_of, capture.url)
            payload: Any = {
                "layout": layout,
                "capture": capture.url,
                "quoteSummary": answer,
            }
            break
    else:
        try:
            tokens = text_of(body)
        except (ValueError, TypeError):
            return None
        found = read_tables(tokens, year_end_month)
        recalled = read_trend(tokens, as_of, [e for e, _ in found], year_end_month)
        layout = TABLE
        payload = {"layout": layout, "capture": capture.url, "text": tokens}
    if not found:
        return None
    return ArchivedPage(
        capture=capture,
        as_of=as_of,
        layout=layout,
        estimates=tuple(e for e, _ in found),
        quotes=tuple((e.group, q) for e, q in found if q),
        payload=yahoo.canonical(payload),
        recalled=tuple(recalled),
    )


def unread(capture: Capture, body: bytes) -> bytes:
    """What is kept of a copy that gave no consensus: its text, which says
    what it was (a consent page, an error, a layout not read), and its
    address; the archive keeps the copy itself."""
    try:
        tokens = text_of(body)
    except (ValueError, TypeError):
        tokens = []
    return yahoo.canonical(
        {"layout": None, "capture": capture.url, "bytes": len(body), "text": tokens}
    )


def _stored(data: bytes) -> Optional[dict]:
    stored = json.loads(data)
    return stored if isinstance(stored, dict) else None


def read_payload(
    data: bytes, symbol: str, as_of: date, year_end_month: Optional[int] = None
) -> list[tuple[Estimate, str]]:
    """What a stored payload of a copy says, read again: the page's text of
    a table layout, or the quoteSummary of a JSON one. Each estimate comes
    with its quote, empty for the JSON layouts."""
    stored = _stored(data)
    if stored is None:
        return []
    answer = stored.get("quoteSummary")
    if isinstance(answer, dict):
        return _from_json(answer, symbol, as_of, str(stored.get("capture") or ""))[0]
    tokens = stored.get("text")
    if not isinstance(tokens, list):
        return []
    return read_tables([str(t) for t in tokens], year_end_month)


def recall_payload(
    data: bytes, symbol: str, as_of: date, year_end_month: Optional[int] = None
) -> list[tuple[TrendPoint, str]]:
    """The EPS trend a stored payload of a copy printed, read again
    (:func:`read_trend`, or the JSON layouts' ``epsTrend``)."""
    stored = _stored(data)
    if stored is None:
        return []
    answer = stored.get("quoteSummary")
    if isinstance(answer, dict):
        return _from_json(answer, symbol, as_of, str(stored.get("capture") or ""))[1]
    tokens = stored.get("text")
    if not isinstance(tokens, list):
        return []
    text = [str(t) for t in tokens]
    estimates = [e for e, _ in read_tables(text, year_end_month)]
    return read_trend(text, as_of, estimates, year_end_month)


class YahooArchive:
    """Yahoo's estimates page from the Internet Archive."""

    name = NAME
    per_week = PER_WEEK
    origin = ARCHIVE
    recalled_origin = ARCHIVE_TREND

    def __init__(self, http: Optional[Client] = None) -> None:
        self.client = http or client()

    def day_of(self, capture: Capture) -> date:
        return day_of(capture)

    def unread(self, capture: Capture, body: bytes) -> bytes:
        return unread(capture, body)

    def captures(self, symbol: str) -> list[Capture]:
        """Every day the archive copied ``symbol``'s page, oldest first.

        CDX often answers 503 or nothing for a while. A page whose listing
        fails is passed over, with a warning, and the copies of the other
        are read: a week is marked read only once a copy of it is stored,
        so the next backfill lists the one that failed again. Where no
        listing answers, the backfill fails.
        """
        rows: list[Sequence[Any]] = []
        failed: list[str] = []
        for prefix in PREFIXES:
            address = prefix.format(symbol=symbol)
            try:
                answer = self.client.get_json([CDX], cdx_params(address))
            except NotFound:
                continue
            except (requests.RequestException, ValueError) as exc:
                logger.warning("the archive did not list %s: %s", address, exc)
                failed.append(f"{address}: {exc}")
                continue
            if isinstance(answer, list):
                rows.extend(answer)
        if len(failed) == len(PREFIXES):
            raise ProviderError("the archive listed no copies: " + "; ".join(failed))
        return captures_of(rows, symbol)

    def page(
        self, capture: Capture, symbol: str, year_end_month: Optional[int] = None
    ) -> tuple[bytes, Optional[ArchivedPage]]:
        """A copy as received, and what it says."""
        body = self.client.get_bytes([capture.url])
        return body, read_page(capture, body, symbol, year_end_month)

    def reread(
        self,
        data: bytes,
        symbol: str,
        as_of: date,
        year_end_month: Optional[int] = None,
    ) -> list[tuple[Estimate, str]]:
        """A stored payload read again (:func:`read_payload`)."""
        return read_payload(data, symbol, as_of, year_end_month)

    def recall(
        self,
        data: bytes,
        symbol: str,
        as_of: date,
        year_end_month: Optional[int] = None,
    ) -> list[tuple[TrendPoint, str]]:
        """The EPS trend of a stored payload (:func:`recall_payload`)."""
        return recall_payload(data, symbol, as_of, year_end_month)
