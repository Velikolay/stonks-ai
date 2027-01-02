"""Other sites' consensus pages from the Internet Archive (docs/estimates.md,
section 10): the readers of :mod:`filings.market.estimates.site_archive`
on pages built like the copies measured, and a backfill and re-read of
them through the ingest."""

from __future__ import annotations

import gzip
import json
from datetime import date
from decimal import Decimal
from typing import Dict, List

import pytest

from filings.market.estimates.ingest import (
    Backfill,
    backfill_archive,
    other_sites_refused,
    reread_archive,
)
from filings.market.estimates.site_archive import (
    BARRONS,
    MARKETWATCH,
    STOCKANALYSIS,
    SiteArchive,
    captures_of,
    dollars,
    load_listings,
    months_before,
    own_page,
    read_page,
    site_archives,
)
from filings.models.estimates import (
    ARCHIVE_PAYLOAD,
    ARCHIVE_UNREAD,
    EPS,
    OTHER_SITE,
    PROVIDER,
    REVENUE,
    YEAR,
    Capture,
    RowChanges,
    StoredRow,
)

from .test_estimates_backfill import BackfillStore
from .test_estimates_ingest import AAPL, Blobs

SA_URL = "https://stockanalysis.com/stocks/aapl/forecast/"
MW_URL = "https://www.marketwatch.com/investing/stock/aapl/analystestimates"
FIRST_LIVE = date(2026, 12, 26)


def _stockanalysis(currency: str = '<script>currency:"USD"</script>') -> bytes:
    """A forecast page's annual table as stockanalysis.com embeds it:
    fiscal 2024 and 2025 reported (``lastDate`` 1), 2026 its free year,
    2027 for subscribers."""
    return (
        "<html><body><h1>Apple Stock Forecast</h1>"
        f"{currency}"
        "<script>data={table:{annual:{"
        'dps:[.98,1.02,1.07,"[PRO]"],eps:[6.08,7.46,8.76,"[PRO]"],'
        'dates:["2024-09-28","2025-09-27","2026-09-30","2027-09-30"],'
        'revenue:[391035000000,416161000000,478291748570,"[PRO]"],'
        'analysts:[null,null,37,"[PRO]"],lastDate:1,'
        'epsGrowth:[-.8,22.7,17.4,"[PRO]"],'
        'fiscalYear:["2024","2025","2026","2027"],'
        'adjustedEps:[null,7.46,8.75,"[PRO]"]'
        "},quarterly:{dates:[]}}}</script></body></html>"
    ).encode()


def _trends(
    current: str = "$9.43", reports: str = "will report 2026 earnings on 10/29/2026"
) -> bytes:
    """A MarketWatch page's FactSet trends, a year's tables and a quarter's,
    for a listing whose years end in September."""

    def table(title: str, figures: tuple[str, str, str]) -> str:
        rows = "".join(
            f'<tr><td class="table__cell">{label}</td>'
            f'<td class="table__cell">{figure}</td></tr>'
            for label, figure in zip(
                ("Current", "1 Month Ago", "3 Months Ago"), figures
            )
        )
        return (
            f'<div><h2><span class="label">{title}</span></h2>'
            f"<table><tbody>{rows}</tbody></table></div>"
        )

    return (
        "<html><body>"
        f"<p>Apple Inc. {reports}</p>"
        + table("FY 2026 EPS Estimate Trends", (current, "$9.44", "$9.61"))
        + table("FY 2027 EPS Estimate Trends", ("$10.51", "$10.51", "-$0.69"))
        + table("Q1 2026 EPS Estimate Trends", ("$2.90", "$2.90", "$2.92"))
        + "</body></html>"
    ).encode()


# --- Listing ------------------------------------------------------------------


def test_a_sites_listing_keeps_the_symbols_own_page_one_copy_a_day_from_2024():
    rows = [
        ["timestamp", "original", "statuscode", "mimetype"],
        ["20231215120000", SA_URL, "200", "text/html"],
        ["20250110120000", SA_URL, "200", "text/html"],
        ["20250110180000", SA_URL + "?ref=x", "200", "text/html"],
        # Another symbol the prefix matches, a sub-page, a redirect, JSON.
        [
            "20250111120000",
            "https://stockanalysis.com/stocks/aapld/forecast/",
            "200",
            "text/html",
        ],
        ["20250112120000", SA_URL + "revenue/", "200", "text/html"],
        ["20250113120000", SA_URL, "301", "text/html"],
        ["20250114120000", SA_URL, "200", "application/json"],
        ["20250115120000", SA_URL, "200", "text/html"],
    ]
    found = captures_of(STOCKANALYSIS, rows, "AAPL")
    assert [c.timestamp for c in found] == ["20250110120000", "20250115120000"]
    # MarketWatch's copies of another exchange's listing are not its own.
    assert own_page(MARKETWATCH, MW_URL + "?mod=mw_quote_tab", "AAPL")
    assert not own_page(MARKETWATCH, MW_URL + "?countrycode=uk", "AAPL")
    assert own_page(
        BARRONS,
        "https://www.barrons.com/market-data/stocks/aapl/research-ratings",
        "AAPL",
    )


# --- stockanalysis.com ----------------------------------------------------------


def test_stockanalysis_gives_the_years_after_its_last_reported_one():
    capture = Capture("20260626071724", SA_URL)
    page = read_page(STOCKANALYSIS, capture, _stockanalysis(), 9)
    assert page is not None and page.as_of == date(2026, 6, 26)
    assert [
        (e.metric, e.period, e.period_end, e.mean, e.analysts, e.currency)
        for e in page.estimates
    ] == [
        # The analysts' basis, where the table prints it beside the GAAP.
        (EPS, YEAR, date(2026, 9, 27), Decimal("8.75"), 37, "USD"),
        (REVENUE, YEAR, date(2026, 9, 27), Decimal("478291748570"), 37, "USD"),
    ]
    assert page.recalled == ()
    quotes = dict(page.quotes)
    assert quotes[(EPS, YEAR, date(2026, 9, 27))] == (
        'fiscalYear "2026", dates "2026-09-30": adjustedEps 8.75 (lastDate 1, '
        '2025-09-27; currency:"USD")'
    )
    # A copy the archive kept gzipped reads the same.
    packed = read_page(STOCKANALYSIS, capture, gzip.compress(_stockanalysis()), 9)
    assert packed is not None and packed.estimates == page.estimates


def test_stockanalysis_dates_a_forecast_year_where_the_last_reported_one_ended():
    # The pages to mid-2025 date NVIDIA's years to January at the end of
    # the calendar quarter holding them.
    body = (
        '<html><script>currency:"USD";data={table:{annual:{'
        'dates:["2023-01-29","2024-01-28","2025-03-31","2026-03-31"],'
        "eps:[.174,1.193,2.76,3.68],revenue:[26974000000,60922000000,"
        "122880000000,163036000000],lastDate:1},quarterly:{}}}</script></html>"
    ).encode()
    page = read_page(STOCKANALYSIS, Capture("20240709152328", SA_URL), body, 1)
    assert page is not None
    assert sorted({e.period_end for e in page.estimates}) == [
        date(2025, 1, 28),
        date(2026, 1, 28),
    ]
    assert dict(page.quotes)[(EPS, YEAR, date(2025, 1, 28))].startswith(
        'fiscalYear "2025", dates "2025-03-31": eps 2.76 (lastDate 1, 2024-01-28'
    )


def test_stockanalysis_reads_the_analysts_basis_where_it_prints_two_eps():
    # From July 2026 the table prints a GAAP consensus beside the adjusted.
    body = (
        '<html><script>currency:"USD";data={table:{annual:{'
        'dates:["2025-12-27","2026-12-31","2027-12-31"],'
        'eps:[2.65,5.40145,"[PRO]"],adjustedEps:[4.17,7.43322,"[PRO]"],'
        'revenue:[34639000000,44000000000,"[PRO]"],lastDate:0},quarterly:{}}}'
        "</script></html>"
    ).encode()
    page = read_page(STOCKANALYSIS, Capture("20260721140520", SA_URL), body, 12)
    assert page is not None
    eps = {e.metric: e.mean for e in page.estimates}
    assert eps == {EPS: Decimal("7.43322"), REVENUE: Decimal("44000000000")}
    assert "adjustedEps 7.43322" in dict(page.quotes)[(EPS, YEAR, date(2026, 12, 27))]


def test_stockanalysis_names_the_currency_its_company_reports_in():
    noted = _stockanalysis("<p>Financial currency is TWD.</p>" '<i>currency:"USD"</i>')
    page = read_page(STOCKANALYSIS, Capture("20260626071724", SA_URL), noted, 12)
    assert page is not None and {e.currency for e in page.estimates} == {"TWD"}
    # A page with no table, a stub or a bot wall, gives nothing.
    blank = b"<html><body>Just a moment...</body></html>"
    assert read_page(STOCKANALYSIS, Capture("20260626071724", SA_URL), blank, 9) is None


# --- FactSet's trends -----------------------------------------------------------


def test_dollars_and_months_read_as_the_pages_print_them():
    assert dollars("$9.28") == Decimal("9.28")
    assert dollars("-$0.12") == dollars("$-0.12") == Decimal("-0.12")
    assert dollars("$1,234.5") == Decimal("1234.5")
    assert dollars("N/A") is None and dollars("9.28") is None
    assert months_before(date(2025, 11, 18), 1) == date(2025, 10, 18)
    assert months_before(date(2025, 11, 18), 3) == date(2025, 8, 18)
    # A day the month before lacks is that month's last.
    assert months_before(date(2025, 5, 31), 3) == date(2025, 2, 28)
    assert months_before(date(2025, 3, 31), 1) == date(2025, 2, 28)


def test_factset_trends_give_a_month_and_three_months_back_never_the_current():
    capture = Capture("20251118080329", MW_URL)
    page = read_page(MARKETWATCH, capture, _trends(), 9)
    assert page is not None and page.estimates == ()
    points = [
        (p.metric, p.period, p.period_end, p.day, p.mean, p.currency)
        for p, _ in page.recalled
    ]
    assert points == [
        (EPS, YEAR, date(2026, 9, 30), date(2025, 10, 18), Decimal("9.44"), "USD"),
        (EPS, YEAR, date(2026, 9, 30), date(2025, 8, 18), Decimal("9.61"), "USD"),
        (EPS, YEAR, date(2027, 9, 30), date(2025, 10, 18), Decimal("10.51"), "USD"),
        (EPS, YEAR, date(2027, 9, 30), date(2025, 8, 18), Decimal("-0.69"), "USD"),
    ]
    assert page.recalled[0][1] == (
        "FY 2026 EPS Estimate Trends Current $9.43 1 Month Ago $9.44 "
        "3 Months Ago $9.61"
    )
    # Barron's prints FactSet's trends the same way.
    barrons = read_page(BARRONS, capture, _trends(), 9)
    assert barrons is not None and len(barrons.recalled) == 4


def test_a_trend_page_on_another_calendar_or_with_no_year_end_is_not_read():
    capture = Capture("20251118080329", MW_URL)
    # "FY 2026" reported a year before fiscal 2026 ends: another calendar.
    early = _trends(reports="will report 2026 earnings on 10/30/2025")
    assert read_page(MARKETWATCH, capture, early, 9) is None
    # With no year-end month the years cannot be dated.
    assert read_page(MARKETWATCH, capture, _trends(), None) is None
    # A page with no year's trend keeps nothing.
    assert read_page(MARKETWATCH, capture, b"<html>Quote</html>", 9) is None


# --- Through the ingest ---------------------------------------------------------


class FakeClient:
    """The archive as the sites' reader asks it: a CDX listing and copies,
    each served from its own capture or from the one ``served`` names."""

    def __init__(
        self,
        pages: Dict[str, bytes],
        original: str,
        served: Dict[str, str] | None = None,
    ) -> None:
        self.pages = pages
        self.original = original
        self.served = served or {}
        self.fetched: List[str] = []

    def get_json(self, urls, params):
        return [["timestamp", "original", "statuscode", "mimetype"]] + [
            [t, self.original, "200", "text/html"] for t in sorted(self.pages)
        ]

    def get_served(self, urls):
        (url,) = urls
        timestamp = url.split("/web/")[1].split("id_")[0]
        self.fetched.append(timestamp)
        served = self.served.get(timestamp, timestamp)
        return self.pages[timestamp], url.replace(timestamp, served)


def test_a_copy_the_archive_serves_from_another_day_is_not_read():
    client = FakeClient(
        {"20250121192237": _trends(), "20250122192237": _trends()},
        MW_URL,
        # The archive answers the first with its copy of December 31.
        served={"20250121192237": "20251231163357", "20250122192237": "20250122201500"},
    )
    site = SiteArchive(MARKETWATCH, client)  # type: ignore[arg-type]
    (first, second) = site.captures("AAPL")
    assert site.page(first, "AAPL", 9)[1] is None
    # Another capture of the same day is the same day's page.
    page = site.page(second, "AAPL", 9)[1]
    assert page is not None and page.as_of == date(2025, 1, 22)


def _provider_year(end: date, currency: str = "USD") -> StoredRow:
    return StoredRow(
        900,
        PROVIDER,
        (EPS, YEAR, end),
        FIRST_LIVE,
        FIRST_LIVE,
        (Decimal("9.43"), None, None, 40, None, currency),
    )


def _kept(store: BackfillStore) -> List[RowChanges]:
    captured: List[RowChanges] = []
    original = store.store

    async def keep(ticker_id, **kwargs):
        captured.append(kwargs["snapshots"])
        return await original(ticker_id, **kwargs)

    store.store = keep  # type: ignore[method-assign]
    return captured


async def test_a_sites_trends_are_stored_under_its_source_and_read_again():
    store, blobs = BackfillStore(), Blobs()
    captured = _kept(store)
    live = [_provider_year(date(2027, 9, 30))]
    client = FakeClient(
        {
            "20251118080329": _trends(),
            # The same week: one copy that reads is enough.
            "20251119080329": _trends(),
            # A copy that prints no trend, the next week.
            "20251125080329": b"<html>Quote</html>",
            # After the first live day the provider's own rows stand.
            "20270105080329": _trends(),
        },
        MW_URL,
    )
    site = SiteArchive(MARKETWATCH, client)  # type: ignore[arg-type]
    outcome = Backfill(AAPL, source=MARKETWATCH)
    await backfill_archive(store, site, AAPL, "AAPL", blobs, outcome, live=live)
    assert client.fetched == ["20251118080329", "20251125080329"]
    assert [p.kind for p in store.payloads] == [ARCHIVE_PAYLOAD, ARCHIVE_UNREAD]
    inserted = [r for changes in captured for r in changes.inserted]
    assert {r.origin for r in inserted} == {OTHER_SITE}
    first = min(inserted, key=lambda r: (r.as_of, r.group))
    assert first.as_of == date(2025, 8, 18) and first.values[0] == Decimal("9.61")
    assert first.source_url == ("https://web.archive.org/web/20251118080329/" + MW_URL)
    assert first.quote is not None and first.quote.startswith("FY 2026 EPS")
    stored = {(r.group, r.as_of, r.values[0]) for r in store.rows["snapshots"]}
    assert len(stored) == 4

    # Stored before it was read: the re-read adds the same rows, from the
    # payload alone.
    store.rows["snapshots"] = []
    client.fetched.clear()
    again = Backfill(AAPL, source=MARKETWATCH)
    await reread_archive(store, site, AAPL, "AAPL", blobs, again, live=live)
    assert client.fetched == [] and again.snapshots == 4
    assert stored == {(r.group, r.as_of, r.values[0]) for r in store.rows["snapshots"]}


async def test_a_sites_own_figures_are_stored_as_another_sites_page():
    store, blobs = BackfillStore(), Blobs()
    captured = _kept(store)
    live = [_provider_year(date(2027, 9, 30))]
    client = FakeClient({"20260626071724": _stockanalysis()}, SA_URL)
    site = SiteArchive(STOCKANALYSIS, client)  # type: ignore[arg-type]
    outcome = Backfill(AAPL, source=STOCKANALYSIS)
    await backfill_archive(store, site, AAPL, "AAPL", blobs, outcome, live=live)
    (changes,) = captured
    assert [(r.origin, r.group, r.as_of, r.values[0]) for r in changes.inserted] == [
        (
            OTHER_SITE,
            (EPS, YEAR, date(2026, 9, 27)),
            date(2026, 6, 26),
            Decimal("8.75"),
        ),
        (
            OTHER_SITE,
            (REVENUE, YEAR, date(2026, 9, 27)),
            date(2026, 6, 26),
            Decimal("478291748570"),
        ),
    ]
    assert changes.inserted[0].source_url == (
        "https://web.archive.org/web/20260626071724/" + SA_URL
    )


class IndexRefused(FakeClient):
    """The archive as it answered on 2027-01-01: copies served, the index
    refused."""

    def get_json(self, urls, params):
        raise AssertionError("the index is not asked")


async def test_a_saved_listing_is_read_instead_of_the_index(tmp_path):
    path = tmp_path / "listings.json"
    path.write_text(
        json.dumps(
            {
                STOCKANALYSIS: {
                    "AAPL": [
                        ["20260626071724", SA_URL, "200"],
                        ["20260627071724", SA_URL + "quarterly/"],
                    ]
                },
                MARKETWATCH: {},
            }
        )
    )
    saved = load_listings(path)
    assert list(saved[STOCKANALYSIS]) == ["aapl"]
    client = IndexRefused({"20260626071724": _stockanalysis()}, SA_URL)
    site = SiteArchive(
        STOCKANALYSIS, client, saved[STOCKANALYSIS]  # type: ignore[arg-type]
    )
    assert [c.timestamp for c in site.captures("AAPL")] == ["20260626071724"]
    assert site.captures("MSFT") == []

    store, blobs = BackfillStore(), Blobs()
    outcome = Backfill(AAPL, source=STOCKANALYSIS)
    live = [_provider_year(date(2027, 9, 30))]
    await backfill_archive(store, site, AAPL, "AAPL", blobs, outcome, live=live)
    assert client.fetched == ["20260626071724"] and outcome.snapshots == 2

    by_site = {
        s.name: s.listed for s in site_archives(client, saved)  # type: ignore[arg-type]
    }
    assert by_site == {
        STOCKANALYSIS: saved[STOCKANALYSIS],
        MARKETWATCH: {},
        BARRONS: {},
    }
    assert all(
        s.listed is None for s in site_archives(client)  # type: ignore[arg-type]
    )


def test_a_saved_listing_names_known_sites_and_cdx_rows(tmp_path):
    path = tmp_path / "listings.json"
    for data, said in [
        ({"zacks": {}}, "'zacks' is not one of"),
        ({STOCKANALYSIS: {"aapl": ["20260626071724"]}}, "list no CDX rows"),
        ([], "an object of sites"),
    ]:
        path.write_text(json.dumps(data))
        with pytest.raises(ValueError, match=said):
            load_listings(path)
    with pytest.raises(ValueError, match="cannot read the listing"):
        load_listings(tmp_path / "missing.json")


def test_other_sites_are_read_only_for_a_listing_the_provider_serves_in_dollars():
    assert other_sites_refused([_provider_year(date(2027, 9, 30))]) is None
    assert other_sites_refused([]) == (
        "the provider has served no consensus for it yet"
    )
    euros = [_provider_year(date(2027, 12, 31), "EUR")]
    assert other_sites_refused(euros) == (
        "its consensus is in EUR, the other sites' pages in USD"
    )


def test_diagnostic_22_leaves_out_the_same_sites_the_readers_store():
    import re
    from pathlib import Path

    from filings.market.estimates.site_archive import SITES

    sql = (Path(__file__).parents[3] / "sql/diagnostics/22_estimates.sql").read_text()
    lists = re.findall(r"source NOT IN \(([^)]*)\)", sql)
    assert len(lists) >= 4
    for listed in lists:
        assert tuple(re.findall(r"'([^']+)'", listed)) == SITES
