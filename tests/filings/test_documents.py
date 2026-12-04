"""Which EDGAR filings and IR feed entries are stored, and as what."""

from datetime import date

from filings.documents import classify, ir
from filings.documents.edgar import (
    FilingRef,
    IndexDocument,
    candidate_filings,
    exhibits_of,
)
from filings.documents.text import _page_text, is_image_only
from filings.scripts.documents import published_date


def _filing(accession, day, items, form="8-K"):
    return FilingRef(1, accession, form, date.fromisoformat(day), items)


def test_candidates_are_earnings_8ks_their_reg_fd_twins_and_legacy_filings():
    filings = [
        _filing("a", "2025-10-21", "2.02,9.01"),
        _filing("b", "2025-10-22", "7.01,9.01"),  # deck the next day
        _filing("c", "2025-06-01", "7.01"),  # unrelated Reg FD
        _filing("d", "2003-04-20", "12,7"),  # Item 12 before August 2004
        _filing("e", "2008-04-20", ""),  # items unknown before 2011
        _filing("f", "2019-04-20", ""),
        _filing("g", "2025-01-10", "", form="6-K"),
    ]
    picked = {f.accession: why for f, why in candidate_filings(filings)}
    assert picked == {
        "a": "earnings",
        "b": "near_earnings",
        "d": "earnings",
        "e": "legacy",
        "g": "6-K",
    }


def test_exhibits_keep_readable_ex99_documents_and_classify_them():
    filing = _filing("a", "2025-10-21", "2.02")
    docs = [
        IndexDocument("1", "8-K", "8-K", "form8k.htm", 10),
        IndexDocument("2", "EX-99.1", "EX-99.1", "q3release.htm", 100),
        IndexDocument("3", "EX-99.2", "CFO COMMENTARY", "q3cfo.htm", 50),
        IndexDocument("4", "EX-99.3", "EX-99.3", "ex993.pdf", 50),
        IndexDocument("5", "GRAPHIC", "GRAPHIC", "logo.jpg", 5),
    ]
    refs = exhibits_of(filing, "earnings", docs)
    assert [(r.name, r.document_type, r.content_type) for r in refs] == [
        ("q3release.htm", "release", "html"),
        ("q3cfo.htm", "commentary", "html"),
        ("ex993.pdf", "supplement", "pdf"),
    ]
    assert refs[0].url == "https://www.sec.gov/Archives/edgar/data/1/a/q3release.htm"


def test_a_legacy_filing_needs_an_exhibit_that_reads_like_results():
    filing = _filing("e", "2008-04-20", "")
    other = [
        IndexDocument("2", "EX-99.1", "Press release on a board change", "x.htm", 1)
    ]
    assert (
        exhibits_of(
            filing, "legacy", [IndexDocument("2", "EX-99.1", "Bylaws", "x.htm", 1)]
        )
        == []
    )
    assert len(exhibits_of(filing, "legacy", other)) == 1


def test_letters_and_decks_in_exhibit_99_1_keep_their_type():
    assert classify.exhibit_type("EX-99.1", "Shareholder letter", "x.htm") == "letter"
    assert classify.exhibit_type("EX-99.1", "EX-99.1", "tsla-update.htm") == "release"
    assert (
        classify.exhibit_type("EX-99.2", "", "q4fy25cfocommentary.htm") == "commentary"
    )


META_FEED = {
    "GetFinancialReportListResult": [
        {
            "ReportSubType": "Third Quarter",
            "ReportYear": 2026,
            "ReportDate": "09/30/2026 00:00:00",
            "Documents": [
                {
                    "DocumentCategory": "Financial Report",
                    "DocumentFileType": None,
                    "DocumentPath": "https://cdn/10q.pdf",
                    "DocumentTitle": "Form 10-Q",
                },
                {
                    "DocumentCategory": "Webcast",
                    "DocumentFileType": None,
                    "DocumentPath": "https://events.q4inc.com/attendee/1",
                    "DocumentTitle": "Webcast",
                },
                {
                    "DocumentCategory": "Earnings Release",
                    "DocumentFileType": "PDF",
                    "DocumentPath": "https://cdn/release.pdf",
                    "DocumentTitle": "Earnings Release",
                },
                {
                    "DocumentCategory": "Transcript",
                    "DocumentFileType": "PDF",
                    "DocumentPath": "https://cdn/transcript.pdf",
                    "DocumentTitle": "Earnings Call Transcript",
                },
                {
                    "DocumentCategory": "Financial Report",
                    "DocumentFileType": "XLSX",
                    "DocumentPath": "https://cdn/pl.xlsx",
                    "DocumentTitle": "Downloadable P&L",
                },
            ],
        }
    ]
}


def test_q4_feed_entries_skip_filings_and_media_and_keep_fiscal_hints():
    docs = ir.feed_documents(9, META_FEED)
    assert [(d.url, d.document_type, d.content_type) for d in docs] == [
        ("https://cdn/release.pdf", "release", "pdf"),
        ("https://cdn/transcript.pdf", "transcript", "pdf"),
        ("https://cdn/pl.xlsx", "supplement", "xlsx"),
    ]
    assert {(d.fiscal_year, d.fiscal_quarter) for d in docs} == {(2026, 3)}
    assert docs[0].report_date == date(2026, 9, 30)


def test_an_ir_document_is_dated_by_the_earnings_release_after_its_period():
    earnings = [date(2026, 7, 20), date(2026, 10, 21)]
    assert published_date(date(2026, 9, 30), earnings) == date(2026, 10, 21)
    assert published_date(date(2020, 9, 30), earnings) == date(2020, 9, 30)


def test_a_reuploaded_report_is_dated_by_its_quarter_not_the_feed():
    # Netflix's Q3 2018 files carry the date the site re-uploaded them.
    earnings = [date(2018, 10, 16), date(2019, 1, 17)]
    assert published_date(date(2019, 1, 3), earnings, date(2018, 9, 30)) == date(
        2018, 10, 16
    )
    # No release after the quarter: the feed's date stands.
    assert published_date(date(2019, 1, 3), [], date(2018, 9, 30)) == date(2019, 1, 3)


def test_slides_as_images_are_flagged():
    slides = b"<html>" + b"<img src='s.jpg'>" * 12 + b"<p>Q3 results</p></html>"
    release = (
        b"<html><p>" + b"Revenue grew. " * 1000 + b"</p><img src='logo.jpg'></html>"
    )
    assert is_image_only(slides, "html")
    assert not is_image_only(release, "html")


def test_a_page_source_is_one_document_dated_by_its_text():
    source = ir.IrSource(7, "page", "https://about.netflix.com/en/news/x", "report")
    (doc,) = ir.discover([source], fetcher=None)  # type: ignore[arg-type]
    assert (doc.document_type, doc.content_type, doc.dated_by_text) == (
        "report",
        "html",
        True,
    )
    text = (
        "What We Watched the Second Half of 2024 Entertainment 26 February 2025 Global"
    )
    assert ir.page_date(text) == date(2025, 2, 26)
    assert ir.page_date("Published October 21, 2026 by IR") == date(2026, 10, 21)
    assert ir.page_date("no date here") is None


def test_mdna_section_is_the_heading_followed_by_the_longest_section():
    from filings.documents.mdna import section_html
    from filings.documents.text import html_text

    page = b"""<?xml version="1.0" encoding="utf-8"?><html><head>
    <meta charset="windows-1252"></head><body>
    <div><p>Item 2. Management\xe2\x80\x99s Discussion and Analysis 20</p>
    <p>Item 3. Quantitative and Qualitative Disclosures 30</p></div>
    <div><p>Item 1. Financial Statements</p><table><tr><td>Notes</td><td>1</td></tr></table></div>
    <div><div>ITEM 2.</div><div>MANAGEMENT\xe2\x80\x99S DISCUSSION AND ANALYSIS</div>
    <p>Revenues grew.</p><table><tr><td>TAC</td><td>$ 14,876</td></tr></table></div>
    <div>ITEM 3. QUANTITATIVE AND QUALITATIVE DISCLOSURES</div><p>Rates.</p>
    </body></html>"""
    text = " ".join(html_text(section_html(page, "10-Q")).split())
    assert text.startswith("ITEM 2. MANAGEMENT’S DISCUSSION")
    assert "TAC" in text and "Notes" not in text and "Rates" not in text


def test_company_facts_are_grouped_by_the_filing_that_reported_them():
    from filings.documents import xbrl_facts

    payload = {
        "facts": {
            "dei": {"EntityPublicFloat": {"units": {"USD": [{"end": "2025-06-30"}]}}},
            "us-gaap": {
                "RevenueRemainingPerformanceObligation": {
                    "label": "Revenue, Remaining Performance Obligation, Amount",
                    "units": {
                        "USD": [
                            {
                                "end": "2025-12-31",
                                "val": 242800000000,
                                "accn": "a",
                                "form": "10-K",
                                "filed": "2026-02-05",
                            },
                            {
                                "end": "2026-03-31",
                                "val": 467600000000,
                                "accn": "b",
                                "form": "10-Q",
                                "filed": "2026-04-30",
                            },
                            {
                                "end": "2026-03-31",
                                "val": 1,
                                "accn": "c",
                                "form": "8-K",
                                "filed": "2026-04-30",
                            },
                        ]
                    },
                },
                "CostOfRevenue": {
                    "label": "Cost of Revenue",
                    "units": {
                        "USD": [
                            {
                                "start": "2026-01-01",
                                "end": "2026-03-31",
                                "val": 5,
                                "accn": "b",
                                "form": "10-Q",
                                "filed": "2026-04-30",
                            },
                        ]
                    },
                },
            },
        }
    }
    filings = xbrl_facts.by_filing(1652044, payload)
    assert [(f.accession, len(f.facts)) for f in filings] == [("a", 1), ("b", 2)]
    assert filings[1].url.endswith("/1652044/b-index.html")
    cells = {c.row_label: c for c in xbrl_facts.cells(filings[1].to_bytes())}
    backlog = cells["us-gaap:RevenueRemainingPerformanceObligation"]
    assert (backlog.period_end, backlog.period_months, backlog.value) == (
        date(2026, 3, 31),
        0,
        467600000000,
    )
    assert backlog.column_header == "As of March 31, 2026"
    cost = cells["us-gaap:CostOfRevenue"]
    assert (cost.period_months, cost.unit, cost.column_header) == (
        3,
        "currency",
        "3 months ended March 31, 2026",
    )


def test_html_text_keeps_headings_and_paragraphs_apart():
    from filings.documents.text import html_text

    page = b"""<html><body>
    <p>Free Cash Flow and Capital</p><p>Free cash flow was $5 million in Q4.</p>
    <p>NVIDIA's results, computed in accordance with U.S.<br>generally accepted
    principles, included net income of $61.7<br>million.</p>
    <table><tr><td>&#8226;</td><td>AMD revenue $6.57 billion, flat</td></tr>
    <tr><td>Revenue</td><td>$1,428</td><td>$1,305</td></tr></table>
    <p>Non-GAAP diluted EPS of $5.85 for the fourth quarter, up</p><p>27 percent.</p>
    </body></html>"""
    assert html_text(page).split("\n") == [
        "Free Cash Flow and Capital",
        "Free cash flow was $5 million in Q4.",
        "NVIDIA's results, computed in accordance with U.S. generally accepted "
        "principles, included net income of $61.7 million.",
        "• AMD revenue $6.57 billion, flat",
        "Revenue $1,428 $1,305",
        "Non-GAAP diluted EPS of $5.85 for the fourth quarter, up 27 percent.",
    ]


def test_an_exhibit_is_stored_as_served_not_as_decoded_text(monkeypatch):
    # EDGAR names no charset, and edgartools' download_file returned an .htm
    # as text decoded as UTF-8: a Windows-1252 apostrophe became U+FFFD.
    import httpx
    from edgar import httprequests

    from filings.documents import edgar

    url = "https://www.sec.gov/Archives/edgar/data/1/a/ex991.htm"
    served = b"<p>Company\x92s results</p>"

    def get(url, **kwargs):
        request = httpx.Request("GET", url)
        return httpx.Response(
            200, headers={"content-type": "text/html"}, content=served, request=request
        )

    monkeypatch.setattr(httprequests, "get_with_retry", get)
    assert edgar.download(url) == served


def test_text_is_read_as_utf8_else_windows_1252():
    from filings.documents.text import document_text, html_text

    # No charset declared: lxml alone read UTF-8 as Latin-1 ("Companyâ\x80\x99s").
    assert html_text("<p>Company’s results</p>".encode()) == "Company’s results"
    # A byte-order mark before an XML declaration.
    page = "﻿<?xml version='1.0' encoding='utf-8'?><html><p>Q3 €5</p></html>"
    assert html_text(page.encode()) == "Q3 €5"
    # An old plain-text exhibit in Windows-1252.
    assert document_text(b"Company\x92s results", "text") == "Company’s results"
    # A document with no markup at all has no text, not a parser error.
    assert html_text(b" \n") == ""


def test_a_filing_two_ciks_list_is_read_once(monkeypatch):
    # Alphabet's FY2015 10-K names Google Inc. as a co-registrant, so the
    # same accession is listed under both CIKs.
    from filings.documents import edgar, mdna, xbrl_facts

    monkeypatch.setattr(
        edgar,
        "list_filings",
        lambda cik: [FilingRef(cik, "a", "8-K", date(2016, 2, 1), "2.02")],
    )
    monkeypatch.setattr(
        edgar,
        "index_documents",
        lambda filing: [IndexDocument("1", "EX-99.1", "", "ex991.htm", 1)],
    )
    known = {"z"}
    assert [r.filing.cik for r in edgar.discover([1, 2], known)] == [1]

    monkeypatch.setattr(
        mdna,
        "list_documents",
        lambda cik: [mdna.FilingDocument(cik, "a", "10-K", date(2016, 2, 1), "k.htm")],
    )
    assert [d.cik for d in mdna.discover([1, 2], known)] == [1]

    payload = {
        "facts": {
            "us-gaap": {
                "Revenues": {
                    "units": {
                        "USD": [
                            {
                                "end": "2015-12-31",
                                "val": 1,
                                "accn": "a",
                                "form": "10-K",
                                "filed": "2016-02-11",
                            }
                        ]
                    }
                }
            }
        }
    }
    monkeypatch.setattr(xbrl_facts, "company_facts", lambda cik: payload)
    assert [f.cik for f in xbrl_facts.discover([1, 2], known)] == [1]
    # The caller's set is left as it was.
    assert known == {"z"}


def test_kpis_refuse_an_unknown_granularity_before_formatting_sql():
    import asyncio

    import pytest

    from filings.db.kpis import KpisOperationsAsync

    ops = KpisOperationsAsync(engine=None, metadata=None)  # type: ignore[arg-type]
    with pytest.raises(ValueError):
        asyncio.run(ops.get_kpis(1, "quarterly_kpis; DROP TABLE x; --"))


class _Conn:
    """An asyncpg connection that answers every statement with ``status``."""

    def __init__(self, status="INSERT 0 1"):
        self.status = status
        self.closed = False

    async def execute(self, *args):
        return self.status

    async def close(self):
        self.closed = True


def test_one_company_failing_does_not_stop_the_run(monkeypatch):
    import argparse
    import asyncio

    from filings.scripts import documents

    conn = _Conn()

    async def connect(dsn):
        return conn

    done = []

    async def ingest_xbrl(conn, company_id, store):
        if company_id == 1:
            raise RuntimeError("company facts changed shape")
        done.append(company_id)
        return 0

    monkeypatch.setattr(documents.asyncpg, "connect", connect)
    monkeypatch.setattr(documents.db, "database_url_from_env", lambda: "postgresql://")
    monkeypatch.setattr(documents, "ingest_xbrl", ingest_xbrl)
    args = argparse.Namespace(command="ingest", companies="1,2", sources={"xbrl"})
    assert asyncio.run(documents._run(args)) == 1
    assert done == [2] and conn.closed


def test_an_unknown_source_is_refused():
    import pytest

    from filings.scripts import documents

    with pytest.raises(SystemExit) as raised:
        documents.main(["ingest", "--sources", "edgar,mdan"])
    assert raised.value.code == 2


def test_a_document_already_stored_is_not_counted(tmp_path):
    import asyncio

    from filings.documents.store import BlobStore
    from filings.scripts.documents import _insert_document

    async def insert(status):
        return await _insert_document(
            _Conn(status),
            BlobStore(tmp_path),
            b"<p>release</p>",
            company_id=1,
            source="edgar",
            url="https://x/ex991.htm",
            document_type="release",
            content_type="html",
            published_date=date(2026, 10, 21),
        )

    assert asyncio.run(insert("INSERT 0 1")) is True
    assert asyncio.run(insert("INSERT 0 0")) is False


class _Page:
    def __init__(self, plain, layout):
        self.plain, self.layout = plain, layout

    def extract_text(self, extraction_mode="plain"):
        return self.layout if extraction_mode == "layout" else self.plain


def test_a_pdf_page_that_lost_its_spaces_is_read_by_layout():
    glued = "The result was a 10percentage point jump in our operatingmargin to 27%."
    spaced = (
        "The result was a 10 percentage point jump in our operating   margin to 27%."
    )
    assert _page_text(_Page(glued, spaced)) == (
        "The result was a 10 percentage point jump in our operating margin to 27%."
    )
    # Layout splits words of its own: a page plain reads whole stays plain.
    plain = (
        "Revenue grew 12% and operating income rose, said the chief executive officer. "
        * 5
    )
    split = plain.replace("executive", "execu tive", 1)
    assert _page_text(_Page(plain, split)) == plain.strip()
