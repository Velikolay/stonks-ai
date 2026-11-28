"""Which EDGAR filings and IR feed entries are stored, and as what."""

from datetime import date

from filings.documents import classify, ir
from filings.documents.edgar import (
    FilingRef,
    IndexDocument,
    candidate_filings,
    exhibits_of,
)
from filings.documents.text import is_image_only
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
