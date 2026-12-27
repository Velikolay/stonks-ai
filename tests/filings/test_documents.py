"""Which EDGAR filings and IR feed entries are stored, and as what."""

import json
from datetime import date
from typing import Any, cast

from filings.core.releases import QuarterPrint
from filings.documents import classify, edgar, ir, mdna
from filings.documents.edgar import (
    FilingRef,
    IndexDocument,
    candidate_filings,
    exhibits_of,
)
from filings.documents.text import _page_text, is_image_only, parse_html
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


def test_an_old_8k_of_exhibits_or_other_events_is_read_by_its_text():
    filings = [
        _filing("a", "2009-10-09", "8.01,9.01"),
        _filing("b", "2004-10-07", "9.01"),
        _filing("c", "2003-05-28", "7"),
        _filing("d", "2009-11-16", "1.01,9.01"),  # an agreement
        _filing("e", "2015-10-09", "8.01,9.01"),  # items reliable since 2011
    ]
    picked = {f.accession: why for f, why in candidate_filings(filings)}
    assert picked == {"a": "exhibits", "b": "exhibits", "c": "exhibits"}
    docs = [IndexDocument("2", "EX-99", "", "firstqtrearn2005.txt", 1)]
    refs = exhibits_of(filings[0], "exhibits", docs)
    assert [r.check_text for r in refs] == [True]
    assert (
        edgar.reads_like_results(
            "COSTCO WHOLESALE CORPORATION REPORTS FOURTH QUARTER AND FISCAL "
            "YEAR 2009 OPERATING RESULTS"
        )
        == "release"
    )
    assert (
        edgar.reads_like_results(
            "COSTCO WHOLESALE CORPORATION RELEASES FOURTH QUARTER AND FISCAL YEAR "
            "2004 RESULTS OF OPERATIONS"
        )
        == "release"
    )
    assert edgar.reads_like_results("Costco announces quarterly dividend") is None


def test_a_release_that_opens_on_the_results_it_announced_reads_like_results():
    # Amazon's Q4 2002 release names no results in its headline.
    text = (
        "AMAZON.COM ANNOUNCES 28% SALES GROWTH FUELED BY LOWER PRICES; FREE "
        "SUPER SAVER SHIPPING ON ORDERS OVER $25 TO CONTINUE YEAR-ROUND\n"
        "SEATTLE -- January 23, 2003 -- Amazon.com, Inc. today announced "
        "financial results for its fourth quarter and fiscal year ended\n"
        "December 31, 2002."
    )
    assert edgar.reads_like_results(text) == "release"
    notice = (
        "Amazon.com to Webcast Conference Call. Amazon.com will announce "
        "financial results for its fourth quarter on January 23, 2003."
    )
    assert edgar.reads_like_results(notice) is None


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


def test_a_years_letter_filed_under_the_next_years_report_is_its_own_years():
    # Amazon's feed files the 2024 letter under the 2025 annual report.
    feed = {
        "GetFinancialReportListResult": [
            {
                "ReportYear": 2025,
                "ReportSubType": "Annual Report",
                "ReportDate": "12/31/2025 00:00:00",
                "Documents": [
                    {
                        "DocumentCategory": "shareholders",
                        "DocumentFileType": "PDF",
                        "DocumentPath": "https://cdn/2024-letter.pdf",
                        "DocumentTitle": "2024 Letter to Shareholders",
                    },
                    {
                        "DocumentCategory": "shareholders",
                        "DocumentFileType": "PDF",
                        "DocumentPath": "https://cdn/2025-letter.pdf",
                        "DocumentTitle": "2025 Letter to Shareholders",
                    },
                ],
            }
        ]
    }
    docs = ir.feed_documents(3, feed)
    assert [(d.fiscal_year, d.reports_on_year) for d in docs] == [
        (2024, True),
        (2025, False),
    ]
    assert ir.year_of_title("2023 Proxy Statement", "2023") is None
    assert ir.year_of_title("Letter", 2025) is None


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


def test_an_ir_report_is_dated_by_the_release_that_prints_its_quarter():
    """Tesla files its deliveries two days after a quarter's end and its
    letter weeks later; only the letter's tables print the quarter's
    revenue (:mod:`filings.core.releases`)."""
    end = date(2024, 9, 30)
    earnings = [date(2024, 10, 2), date(2024, 10, 23)]
    prints = {
        date(2024, 10, 2): [QuarterPrint(None, 3, "Q3 2024", False)],
        date(2024, 10, 23): [QuarterPrint(None, 3, "Q3 2024", True)],
    }
    assert published_date(None, earnings, end, (2024, 3), prints) == date(2024, 10, 23)
    # The quarter after it ended before the letter: no release of this one.
    assert published_date(
        None, earnings, end, (2024, 3), prints, next_end=date(2024, 10, 1)
    ) == date(2024, 9, 30)


def test_an_ir_report_dated_on_its_quarter_s_end_takes_its_own_report_s_day():
    """Moody's feed dates its 2001 reports on their quarters' ends, before
    any EDGAR release was stored: the quarter's 10-Q, which the release
    preceded, dates them, and a later feed date stands."""
    end = date(2001, 6, 30)
    filed = date(2001, 8, 14)
    assert published_date(end, [], end, (2001, 2), filed=filed) == filed
    assert published_date(None, [], end, (2001, 2), filed=filed) == filed
    assert published_date(end, [], end, (2001, 2)) == end
    assert published_date(date(2001, 7, 18), [], end, (2001, 2), filed=filed) == (
        date(2001, 7, 18)
    )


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


def test_a_headline_states_the_quarter_a_report_is_on():
    # Moody's feed files its third-quarter 2013 release under 2012 (issue 772).
    assert ir.stated_period(
        "MOODY'S CORPORATION REPORTS RESULTS FOR THIRD QUARTER 2013 Revenue "
        "up 10% compared with the third quarter of 2012"
    ) == (2013, 3)
    assert ir.stated_period(
        "Third Quarter 2012 Earnings Call October 26, 2012 Overview"
    ) == (2012, 3)
    # The call's date is not its period.
    assert ir.stated_period(
        "February 13, 2024 Fourth Quarter and Full Year 2023 Earnings Call"
    ) == (2023, 4)
    assert ir.stated_period(
        "Announces results for the first quarter of fiscal 2015"
    ) == (
        2015,
        1,
    )
    # A comparative or a trend table's first column names no report.
    assert (
        ir.stated_period(
            "Net sales increased 11% to $180.2 billion, compared with $158.9 billion "
            "in third quarter 2025"
        )
        is None
    )
    assert ir.stated_period("Q3 FY26 Q2 FY26 Q1 FY26 Data Center revenue") is None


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
            "dei": {
                "EntityPublicFloat": {"units": {"USD": [{"end": "2025-06-30"}]}},
                # The cover's share count is kept, dated the day it was taken.
                "EntityCommonStockSharesOutstanding": {
                    "units": {
                        "shares": [
                            {
                                "end": "2026-04-20",
                                "val": 12300000000,
                                "accn": "b",
                                "form": "10-Q",
                                "filed": "2026-04-30",
                            }
                        ]
                    }
                },
            },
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
    assert [(f.accession, len(f.facts)) for f in filings] == [("a", 1), ("b", 3)]
    assert filings[1].url.endswith("/1652044/b-index.html")
    cells = {c.row_label: c for c in xbrl_facts.cells(filings[1].to_bytes())}
    backlog = cells["us-gaap:RevenueRemainingPerformanceObligation"]
    assert (backlog.period_end, backlog.period_months, backlog.value) == (
        date(2026, 3, 31),
        0,
        467600000000,
    )
    assert backlog.column_header == "As of March 31, 2026"
    cover = cells["dei:EntityCommonStockSharesOutstanding"]
    assert (cover.period_end, cover.unit, cover.value) == (
        date(2026, 4, 20),
        "count",
        12300000000,
    )
    cost = cells["us-gaap:CostOfRevenue"]
    assert (cost.period_months, cost.unit, cost.column_header) == (
        3,
        "currency",
        "3 months ended March 31, 2026",
    )


def test_company_facts_in_any_iso_currency_are_amounts():
    """ASML tags its us-gaap statements in EUR and TSMC its IFRS ones in
    TWD: both are amounts in their currency, per share where the unit
    divides by shares; a unit that is no currency (Segment) is left out."""
    from filings.documents import xbrl_facts

    def fact(val):
        return {
            "start": "2025-01-01",
            "end": "2025-12-31",
            "val": val,
            "accn": "a",
            "form": "20-F",
            "filed": "2026-02-11",
        }

    payload = {
        "facts": {
            "us-gaap": {
                "PaymentsToAcquirePropertyPlantAndEquipment": {
                    "units": {"EUR": [fact(1_500_000_000)]}
                },
                "EarningsPerShareDiluted": {"units": {"EUR/shares": [fact(24.73)]}},
                "NumberOfReportableSegments": {"units": {"Segment": [fact(1)]}},
            }
        }
    }
    (filing,) = xbrl_facts.by_filing(937966, payload)
    cells = {c.row_label: c for c in xbrl_facts.cells(filing.to_bytes())}
    assert set(cells) == {
        "us-gaap:PaymentsToAcquirePropertyPlantAndEquipment",
        "us-gaap:EarningsPerShareDiluted",
    }
    capex = cells["us-gaap:PaymentsToAcquirePropertyPlantAndEquipment"]
    assert (capex.unit, capex.currency) == ("currency", "eur")
    eps = cells["us-gaap:EarningsPerShareDiluted"]
    assert (eps.unit, eps.currency) == ("per_share", "eur")
    assert xbrl_facts.unit_kind("TWD") == "currency"
    assert xbrl_facts.unit_kind("USD/shares") == "per_share"
    assert xbrl_facts.unit_currency("shares") is None


def test_a_tagged_span_of_whole_weeks_is_counted_in_weeks():
    """Costco's 24-week half year and 36 weeks, 168 and 252 days, are six
    and nine months, not the five and eight a month's average gives."""
    from filings.documents.xbrl_facts import _months

    assert _months("2020-08-31", "2021-02-14") == 6
    assert _months("2020-08-31", "2021-05-09") == 9
    assert _months("2020-08-31", "2020-11-22") == 3
    assert _months("2021-05-10", "2021-08-29") == 4
    assert _months("2020-08-31", "2021-08-29") == 12
    # Calendar months, and a span of weeks no calendar uses, as before.
    assert _months("2026-01-01", "2026-06-30") == 6
    assert _months("2026-01-01", "2026-03-11") == 2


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


def test_html_text_reads_period_columns_one_after_another():
    from filings.documents.text import html_text

    # Moody's Q2 2022 release: the quarter's and the year to date's bullets
    # side by side under one header row.
    page = b"""<html><body><p>Moody's Corporation (MCO)</p><table>
    <tr><td></td><td></td></tr>
    <tr><td colspan="3"><div>Second Quarter 2022</div></td>
    <td colspan="3">Year-to-Date 2022</td></tr>
    <tr><td colspan="3"><div>&#8226;Revenue declined 11%.</div>
    <div>&#8226;Foreign currency cost 3%.</div></td>
    <td colspan="3"><div>&#8226;Revenue declined 8% from last year.</div></td></tr>
    </table><p>Operating Expenses</p></body></html>"""
    assert html_text(page).split("\n") == [
        "Moody's Corporation (MCO)",
        "Second Quarter 2022",
        "•Revenue declined 11%.",
        "•Foreign currency cost 3%.",
        "Year-to-Date 2022",
        "•Revenue declined 8% from last year.",
        "Operating Expenses",
    ]
    # A table of figures under period headers stays a table.
    figures = b"""<table><tr><td>Second Quarter 2022</td><td>Year-to-Date 2022</td></tr>
    <tr><td>1,428</td><td>2,903</td></tr></table>"""
    assert html_text(figures).split("\n") == [
        "Second Quarter 2022 Year-to-Date 2022",
        "1,428 2,903",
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


def test_kpis_leave_out_the_figures_only_the_ratios_read():
    import asyncio

    from filings.db.kpis import KpisOperationsAsync

    statements: list[str] = []

    class Connection:
        async def execute(self, sql, params):
            statements.append(str(sql))
            return []

    class Connected:
        async def __aenter__(self):
            return Connection()

        async def __aexit__(self, *exc):
            return False

    class Engine:
        def connect(self):
            return Connected()

    ops = KpisOperationsAsync(engine=Engine(), metadata=None)  # type: ignore[arg-type]
    asyncio.run(ops.get_kpis(1, "quarterly"))
    # The notes' debt figures are KPIs of category input, which no KPI page
    # draws (docs/ratios.md).
    assert "k.category <> 'input'" in statements[0]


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


def test_a_glyph_pypdf_printed_by_name_is_read_as_its_character():
    text = (
        "Q3 2/zero.tf23: $25/zero.tf million, 2/one.tf deals, /A.ss04djusted "
        "margin of 29/percent.tf at Palan/t_ir; growth /uni2197 and/or N/A"
    )
    assert _page_text(_Page(text, text)) == (
        "Q3 2023: $250 million, 21 deals, Adjusted margin of 29% at Palantir; "
        "growth \u2197 and/or N/A"
    )


def test_a_pdf_page_reads_through_zero_width_spaces():
    # Alphabet's Q2 2019 call transcript sets " \u200b \u200b " between words.
    text = "Paid \u200b \u200b clicks \u200b \u200b grew \u200b \u200b 28%\u200b."
    assert _page_text(_Page(text, text)) == "Paid clicks grew 28%."
    # A zero-width space alone between words still breaks them; a joiner
    # and a byte-order mark break nothing.
    text = "\ufeffcost\u200bper\u200bclick grew 5\u200d%\u200b, a re\u2060cord"
    assert _page_text(_Page(text, text)) == "cost per click grew 5%, a record"


def test_html_text_reads_through_zero_width_spaces():
    from filings.documents.text import html_text

    html = "<p>Backlog\u200bgrew by 55% to $240\u200b billion\u200b.</p>"
    assert html_text(html.encode()) == "Backlog grew by 55% to $240 billion."


def test_a_6k_body_described_only_as_its_form_is_read_for_results():
    filing = _filing("t", "2019-01-18", "", form="6-K")
    body = [IndexDocument("1", "6-K", "FORM 6-K", "d629087d6k.htm", 19000)]
    (ref,) = exhibits_of(filing, "6-K", body)
    assert ref.check_text
    cover = (
        "FORM 6-K ... has duly caused this report to be signed ... duly authorized. "
    )
    assert (
        edgar.reads_like_results(cover + "2018 Fourth Quarter Earnings Conference")
        == "deck"
    )
    assert (
        edgar.reads_like_results(cover + "Management Report 4Q18 ...") == "supplement"
    )
    assert (
        edgar.reads_like_results(cover + "TSMC Reports December 2018 Revenue") is None
    )
    # A title broken over two lines (TSMC's third-quarter 2012 release).
    assert (
        edgar.reads_like_results(cover + "TSMC Reports Third\nQuarter EPS of NT$1.90")
        == "release"
    )
    statements = "ASML - Summary U.S. GAAP Consolidated Statements of Operations 1,2 "
    assert edgar.reads_like_results(statements + "Three months ended,") == "supplement"
    assert edgar.reads_like_results("ASML reports Q2 as guided") == "release"
    assert edgar.reads_like_results("AGENDA for the Annual General Meeting") is None
    # A fourth quarter's title names the year beside it (ASML's 6-Ks of
    # January 2004, 2008, 2011, 2013 and 2015), and a half year's too.
    for title in (
        "ASML announces 2012 Fourth Quarter and Full Year Results in line",
        "today announces 2007 fourth quarter and 2007 full year results",
        "today publishes its 2014 fourth-quarter and full-year results.",
        "ASML Announces 2003 Fourth Quarter and Annual Results",
        "ASML ANNOUNCES SECOND-HALF AND ANNUAL RESULTS FOR 2002",
        '"2003 Q4 and Annual Results" Slide 1',
    ):
        assert edgar.reads_like_results(title) == "release", title
    # A text exhibit prints the statement's heading and columns on two lines.
    assert (
        edgar.reads_like_results(
            "ASML - Summary Consolidated Statements of Operations(1)\n"
            "                 Three months ended December 31,"
        )
        == "supplement"
    )
    footnoted = "ASML — Summary U.S. GAAP Consolidated Statements of Operations1 "
    assert edgar.reads_like_results(footnoted + "Three months ended,") == "supplement"
    assert edgar.reads_like_results("ASML Discloses Results of its AGM") is None
    # The cover's own words do not count.
    assert edgar.reads_like_results("third quarter results " + cover + "AGM") is None
    # A described exhibit is classified from its description, as before.
    described = [IndexDocument("2", "EX-99.1", "4Q18 results", "ex.htm", 9)]
    assert not exhibits_of(filing, "6-K", described)[0].check_text
    # Exhibits described by their type alone are read too (ASML until 2016).
    bare = [
        IndexDocument("2", "EX-99.1", "EX-99.1", "d467050dex991.htm", 9),
        IndexDocument("3", "EX-99.2", "EXHIBIT 99.2", "d467050dex992.htm", 9),
    ]
    assert [r.check_text for r in exhibits_of(filing, "6-K", bare)] == [True, True]


def test_a_6k_that_signs_at_its_end_is_read_between_its_cover_and_signature():
    """TSMC's 6-Ks to 2010 put the release or the management report right
    after the cover's questions and sign at the end, so nothing follows the
    signature but the signer."""
    questions = (
        "FORM 6-K REPORT OF FOREIGN PRIVATE ISSUER (Indicate by check mark ...) "
        "Form 20-F x Form 40-F o ... pursuant to Rule 12g3-2(b) under the "
        "Securities Exchange Act of 1934.) Yes o No x (If Yes is marked, "
        "indicated below the file number assigned to the registrant in "
        "connection with Rule 12g3-2(b): 82: ___.)\n"
    )
    signature = (
        "\nSIGNATURES ... has duly caused this report to be signed on its behalf "
        "by the undersigned, thereunto duly authorized.\nTaiwan Semiconductor "
        "Manufacturing Company Ltd.\nDate: April 26, 2007 By /s/Lora Ho Lora Ho "
        "Vice President & Chief Financial Officer"
    )
    release = "TSMC Reports First Quarter EPS of NT$0.73\nHsinchu, Taiwan ..."
    report = "FOR IMMEDIATE RELEASE\n1Q07 Quarterly Management\nReport April 26"
    notice = "TSMC Board of Directors approves capital appropriations ..."
    read = edgar.reads_like_results
    assert read(questions + release + signature) == "release"
    assert read(questions + report + signature) == "supplement"
    assert read(questions + notice + signature) is None
    deck = (
        "TSMC 2010 Fourth Quarter Investor Conference Agenda ... 4Q10 Financial Results"
    )
    assert read(questions + deck + signature) == "deck"
    monthly = (
        "TSMC Monthly Sales Report - March 2005\nHsinchu ... TSMC will hold its "
        "first quarter 2005 results conference"
    )
    assert read(questions + monthly + signature) is None
    # A cover whose last question closes no parenthesis: the document's own
    # first one ("(TSE: 2330)") is not the question's.
    unclosed = (
        "FORM 6-K ... pursuant to Rule 12g3-2(b) under the Securities "
        "Exchange Act of 1934: Yes o No x\n"
    )
    monthly_tse = (
        "TSMC Monthly Sales Report - March 2005\nHsinchu (TSE: 2330) TSMC will "
        "hold its first quarter 2005 results conference"
    )
    assert read(unclosed + monthly_tse + signature) is None


def test_link_periods_read_every_label_shape():
    assert ir.link_period("Earnings_Release_(FY27_Q3).pdf") == (2027, 3)
    assert ir.link_period("AMD Q2 2026 Earnings Slides") == (2026, 2)
    assert ir.link_period("AMD2Q26EarningsCallTranscript.pdf") == (2026, 2)
    assert ir.link_period("english/2002/Q1/02Q1 Conf Call-Transcript.pdf") == (2002, 1)
    assert ir.link_period("english/2000/Q4/4Q00EarningsRelease.pdf")[1] == 4
    assert ir.link_period("3Q26 ManagementReport.pdf") == (2026, 3)
    assert ir.link_period("AMD_Q4_&_FY'20_Financial_Results_Slides.pdf") == (2020, 4)
    assert ir.link_period("FY'21 Q1 Earnings Slides") == (2021, 1)
    assert ir.link_period("Earnings Infographic") == (None, None)


def test_a_link_naming_a_fiscal_year_alone_is_its_fourth_quarter():
    # Palantir's results page lists the Q4 deck as "FY 2021 Business Update".
    assert ir.link_period("/files/Palantir FY 2021 Business Update.pdf") == (2021, 4)
    assert ir.link_period("AMD_Q4_&_FY'20_Financial_Results_Slides.pdf") == (2020, 4)
    assert ir.link_period("Earnings_Release_(FY27_Q3).pdf") == (2027, 3)
    assert ir.link_period("2021 Financial Results.pdf") == (None, None)


def test_a_links_page_dates_an_unlabelled_file_by_its_folder():
    page = """
    <a href="/_assets/w/db/938/10001/earnings_release/Earnings_Release_(FY27_Q3).pdf">Release</a>
    <a href="/_assets/w/db/938/10001/transcript_buy_side_follow_up_call/Transcript.pdf">
      Transcript - Buy Side Follow Up Call</a>
    <a href="/_assets/w/db/938/10001/earnings_terminology/Terms_(FY27_Q3).pdf">Terms</a>
    <a href="/_assets/w/db/938/10001/13_week_comparable_sales/Comp_Sales.pdf">Comp</a>
    <a href="/sec-filings/wmt-20261031.htm">10-Q</a>
    """
    source = ir.IrSource(15, "links", "https://stock.walmart.com/q/", "", r"/db/")
    docs = ir.page_links(source, page)
    assert [(d.document_type, d.fiscal_year, d.fiscal_quarter) for d in docs] == [
        ("release", 2027, 3),
        ("transcript", 2027, 3),
        ("supplement", 2027, 3),
    ]
    assert docs[0].url.startswith("https://stock.walmart.com/_assets/")


def test_a_linked_file_name_with_spaces_is_stored_encoded():
    page = """
    <a href="/files/Palantir FY 2022 Business Update.pdf">Presentation</a>
    <a href="/files/Palantir - Q1 2025 Investor Presentation.pdf">Presentation</a>
    <a href="/files/2022 Q1 Quarterly Report on Form 10-Q.pdf">Quarterly Report</a>
    """
    source = ir.IrSource(
        18,
        "links",
        "https://investors.palantir.com/reports-2025.html",
        "",
        r"business.{1,3}update|investor.{1,3}presentation",
    )
    docs = ir.page_links(source, page)
    assert [
        (d.url, d.document_type, d.fiscal_year, d.fiscal_quarter) for d in docs
    ] == [
        (
            "https://investors.palantir.com/files/Palantir%20FY%202022%20Business%20Update.pdf",
            "deck",
            2022,
            4,
        ),
        (
            "https://investors.palantir.com/files/Palantir%20-%20Q1%202025%20Investor%20Presentation.pdf",
            "deck",
            2025,
            1,
        ),
    ]


def test_a_template_source_lists_each_quarter_from_its_first_year():
    source = ir.IrSource(
        4,
        "template",
        "https://x/fy-{year}-q{quarter}/metrics",
        "supplement",
        from_year=2025,
    )
    docs = ir.template_documents(source, 2026)
    assert len(docs) == 8 and docs[0].url == "https://x/fy-2025-q1/metrics"
    assert all(d.may_be_missing and d.document_type == "supplement" for d in docs)


def test_an_archived_file_is_stored_once_under_its_own_url():
    listing = "\n".join(
        [
            "20190101000000 http://abc.xyz/investor/pdf/2018_Q4_Earnings_Transcript.pdf",
            "20200101000000 https://abc.xyz/investor/static/pdf/2018_Q4_Earnings_Transcript.pdf",
            "20200101000000 https://abc.xyz/assets/kurian-conference-transcript.pdf",
            "20200101000000 https://abc.xyz/investor/pdf/2018_Q4_Earnings_Release.pdf",
        ]
    )
    source = ir.IrSource(2, "wayback", "abc.xyz/*", "", r"earnings.?transcript")
    (doc,) = ir.archived_documents(source, listing)
    assert doc.url == (
        "https://abc.xyz/investor/static/pdf/2018_Q4_Earnings_Transcript.pdf"
    )
    assert doc.fetch_url == (
        "https://web.archive.org/web/20200101000000id_/"
        "https://abc.xyz/investor/static/pdf/2018_Q4_Earnings_Transcript.pdf"
    )
    assert (doc.document_type, doc.fiscal_year, doc.fiscal_quarter) == (
        "transcript",
        2018,
        4,
    )


def test_an_archived_file_captured_with_a_query_is_read_as_captured():
    # The archive holds Alphabet's 2018 Q3 transcript only under ?cache=;
    # the bare URL's capture is a 404.
    listing = "\n".join(
        [
            "20250305001703 https://abc.xyz/assets/investor/static/pdf/"
            "2018_Q3_Earnings_Transcript.pdf?cache=73b37ac",
            "20240101000000 https://abc.xyz/assets/1f/d2/b4b2/"
            "2024-q3-earnings-transcript.pdf",
            "20250101000000 https://abc.xyz/assets/1f/d2/b4b2/"
            "2024-q3-earnings-transcript.pdf?ref=nearmedia.co",
        ]
    )
    source = ir.IrSource(2, "wayback", "abc.xyz/assets/*", "", r"earnings.?transcript")
    q3_2024, q3_2018 = ir.archived_documents(source, listing)
    assert q3_2018.url == (
        "https://abc.xyz/assets/investor/static/pdf/2018_Q3_Earnings_Transcript.pdf"
    )
    assert q3_2018.fetch_url == (
        "https://web.archive.org/web/20250305001703id_/https://abc.xyz/assets/"
        "investor/static/pdf/2018_Q3_Earnings_Transcript.pdf?cache=73b37ac"
    )
    assert (q3_2018.fiscal_year, q3_2018.fiscal_quarter) == (2018, 3)
    assert (
        q3_2024.url
        == "https://abc.xyz/assets/1f/d2/b4b2/2024-q3-earnings-transcript.pdf"
    )
    assert q3_2024.fetch_url.endswith("?ref=nearmedia.co")
    assert (q3_2024.fiscal_year, q3_2024.fiscal_quarter) == (2024, 3)


def test_the_archive_listing_is_asked_again_with_room_to_answer(monkeypatch):
    # The CDX listing of abc.xyz takes over 30 seconds and often answers 503.
    monkeypatch.setattr(ir, "CDX_PAUSE", 0)
    asked = []

    class Fetcher:
        last_status = None

        def get(self, url, missing_ok=False, timeout=None):
            asked.append(timeout)
            if len(asked) < 3:
                self.last_status = 503
                return None
            self.last_status = 200
            return (
                b"20200101000000 https://abc.xyz/assets/investor/static/pdf/"
                b"2019_Q4_Earnings_Transcript.pdf\n"
            )

    source = ir.IrSource(2, "wayback", "abc.xyz/assets/*", "", r"earnings.?transcript")
    (doc,) = ir.discover([source], Fetcher())
    assert (doc.fiscal_year, doc.fiscal_quarter) == (2019, 4)
    assert asked == [ir.CDX_TIMEOUT] * 3


def test_a_refused_archive_listing_is_not_asked_again(monkeypatch):
    # A malformed prefix answers 400 every time: waiting minutes for it only
    # holds up every other company's ingest.
    monkeypatch.setattr(ir, "CDX_PAUSE", 0)
    asked = []

    class Fetcher:
        last_status = None

        def get(self, url, missing_ok=False, timeout=None):
            asked.append(url)
            self.last_status = 400
            return None

    source = ir.IrSource(2, "wayback", "abc.xyz/assets/*", "", r"earnings.?transcript")
    assert ir.discover([source], Fetcher()) == []
    assert len(asked) == 1


def test_a_20f_operating_review_is_its_mdna():
    html = b"""<html><body>
    <p>Item 5. Operating and Financial Review and Prospects</p><p>12</p>
    <p>Item 6. Directors, Senior Management and Employees</p><p>40</p>
    <p>ITEM 5. OPERATING AND FINANCIAL REVIEWS AND PROSPECTS</p>
    <p>Net revenue rose 20% to NT$1,000 billion.</p><p>Gross margin was 50%.</p>
    <p>ITEM 6. DIRECTORS, SENIOR MANAGEMENT AND EMPLOYEES</p>
    </body></html>"""
    section = mdna.section_html(html, "20-F")
    assert section is not None and b"Net revenue rose 20%" in section
    assert b"DIRECTORS" not in section


def test_an_item_number_in_a_cell_of_its_own_heads_the_section():
    # Palantir's Q3 2020 10-Q prints "ITEM 2." in a cell of its own and the
    # title in a paragraph of the next; only its table of contents named the
    # item on the title's line, so the section read was the contents' entry
    # (issue 633). Its Q1 2021 10-Q ends the item at "Qualitative and
    # Quantitative Disclosures".
    def row(item: str, title: str) -> str:
        return (
            f"<table><tr><td><b>{item}</b></td>"
            f"<td><p><b>{title}</b></p></td></tr></table>"
        )

    html = f"""<html><body>
    <p>Item 2</p><p>Management’s Discussion and Analysis of Financial
    Condition and Results of Operations</p><p>35</p>
    <p>Item 3</p><p>Quantitative and Qualitative Disclosures About Market Risk</p>
    {row("ITEM&nbsp;2.", "MANAGEMENT’S DISCUSSION AND ANALYSIS OF FINANCIAL "
         "CONDITION AND RESULTS OF OPERATIONS")}
    <p>Revenue from government customers increased by $65.8 million, or 68%.</p>
    {row("ITEM&nbsp;3.", "QUALITATIVE AND QUANTITATIVE DISCLOSURES ABOUT MARKET RISK")}
    <p>We are exposed to market risks.</p>
    </body></html>""".encode()
    section = cast(bytes, mdna.section_html(html, "10-Q"))
    text = " ".join(cast(Any, parse_html(section)).text_content().split())
    assert text.startswith("ITEM 2.") and "DISCUSSION AND ANALYSIS" in text
    assert "increased by $65.8 million" in text
    assert "ITEM 3" not in text and "market risks" not in text
    # Without the row's item number the contents' entry is all there is.
    bare = html.replace(b"<b>ITEM&nbsp;2.</b>", b"").replace(
        b"<b>ITEM&nbsp;3.</b>", b""
    )
    stub = cast(bytes, mdna.section_html(bare, "10-Q"))
    assert b"65.8" not in stub and mdna.is_stub(stub)
    # A cell that prints more than the item number is no item's heading.
    other = html.replace(b"<b>ITEM&nbsp;2.</b>", b"<b>Note 2.</b>")
    assert b"65.8" not in cast(bytes, mdna.section_html(other, "10-Q"))


def test_an_item_7_that_refers_to_exhibit_13_is_read_from_the_annual_report():
    item7 = b"""<html><body>
    <p>ITEM 7.</p><p>MANAGEMENT'S DISCUSSION AND ANALYSIS OF FINANCIAL CONDITION
    AND RESULTS OF OPERATIONS</p>
    <p>The information required by this item is incorporated by reference to
    all information under the caption "Management's Discussion and Analysis of
    Financial Condition and Results of Operations" included in our Annual Report
    to Shareholders. Such information is included in Exhibit 13 to this Annual
    Report on Form 10-K.</p>
    <p>ITEM 7A. QUANTITATIVE AND QUALITATIVE DISCLOSURES ABOUT MARKET RISK</p>
    </body></html>"""
    section = mdna.section_html(item7, "10-K")
    assert section is not None and mdna.by_reference(section)
    annual = b"""<html><body>
    <p>Five-Year Financial Summary</p><p>Net sales $473 billion</p>
    <p>Management's Discussion and Analysis of Financial Condition and Results
    of Operations</p>
    <p>Unit counts at period end were 10,942.</p><p>Net sales rose 1.6%.</p>
    <p>Consolidated Statements of Income</p><p>Net sales 473,076</p>
    </body></html>"""
    numbered = annual.replace(
        b"<p>Management's Discussion", b"<p>Item 2. Management's Discussion"
    )
    assert b"Unit counts" in cast(bytes, mdna.section_html(numbered, "EX-13"))
    found = mdna.section_html(annual, "EX-13")
    assert found is not None and b"Unit counts at period end" in found
    assert b"Five-Year" not in found and b"473,076" not in found
    assert not mdna.by_reference(found)
    for words in (
        b"Such information is included in an exhibit to this Annual Report",
        b"Incorporated herein by reference from Exhibit (13), from the 2009",
    ):
        older = item7.replace(b"Such information is included in Exhibit 13", words)
        older = older.replace(
            b"incorporated by reference", b"incorporated herein by reference"
        )
        assert mdna.by_reference(cast(bytes, mdna.section_html(older, "10-K")))


def test_a_page_of_figures_is_not_image_only_whatever_its_icons():
    icons = b'<img src="i.svg">' * 9
    table = b"<table>" + b"<tr><td>Azure</td><td>39%</td></tr>" * 40 + b"</table>"
    assert not is_image_only(
        b"<html><body>" + icons + table + b"</body></html>", "html"
    )
    # Slide images with their figures as a text layer are read, not skipped.
    layer = b"<p>" + b"Gross Dollar Volume $1,141 13% Growth 1Q 16 " * 15 + b"</p>"
    assert not is_image_only(
        b"<html><body>" + icons + layer + b"</body></html>", "html"
    )
    assert is_image_only(
        b"<html><body>" + icons + b"<p>Slide 1 of 2</p></body></html>", "html"
    )


def test_a_rejected_6k_is_remembered_per_rule_version(tmp_path, monkeypatch):
    from filings.documents.store import BlobStore
    from filings.scripts import documents

    store = BlobStore(tmp_path)
    assert documents._rejected(store, 19, "6k") == set()
    documents._remember_rejected(store, 19, "6k", "0001193125-19-018950")
    documents._remember_rejected(store, 19, "6k", "0001193125-19-019669")
    assert documents._rejected(store, 19, "6k") == {
        "0001193125-19-018950",
        "0001193125-19-019669",
    }
    assert documents._rejected(store, 20, "6k") == set()
    # A new results rule reads them all again.
    monkeypatch.setattr(edgar, "RESULTS_TEXT_VERSION", edgar.RESULTS_TEXT_VERSION + 1)
    assert documents._rejected(store, 19, "6k") == set()


def test_discover_reads_each_kind_of_source():
    class FakeFetcher:
        def __init__(self, pages):
            self.pages = pages

        def get(self, url, missing_ok=False):
            return self.pages.get(url)

    page = b'<a href="/db/1/10/presentation/Deck_(FY27_Q3).pdf">Deck</a>'
    fetcher = FakeFetcher(
        {
            "https://x.com/q": page,
            "https://y.com" + ir.FEED_PATH: json.dumps(META_FEED).encode(),
        }
    )
    sources = [
        ir.IrSource(15, "links", "https://x.com/q", "", "/db/"),
        ir.IrSource(9, "q4", "https://y.com"),
        ir.IrSource(7, "page", "https://z.com/report", "report"),
        ir.IrSource(
            4,
            "template",
            "https://m.com/fy-{year}-q{quarter}",
            "transcript",
            from_year=date.today().year + 1,
        ),
        ir.IrSource(1, "carrier-pigeon", "https://nowhere"),
        ir.IrSource(2, "links", "https://down.example"),  # unreachable: nothing
    ]
    found = ir.discover(sources, fetcher)
    kinds = {(d.company_id, d.document_type) for d in found}
    assert (
        (15, "deck") in kinds and (7, "report") in kinds and (4, "transcript") in kinds
    )
    assert any(d.company_id == 9 for d in found)
    assert not any(d.company_id in (1, 2) for d in found)


def test_an_edgar_link_names_the_filer_it_was_filed_under():
    # S&P Global's IR feed lists IHS Markit's releases, filed under IHS's CIK.
    url = "https://www.sec.gov/Archives/edgar/data/1598014/000159801420000197/ex991q320.htm"
    assert ir.edgar_filer(url) == 1598014
    assert ir.edgar_filer("https://investor.spglobal.com/q3-2020.pdf") is None


def test_html_text_period_columns_headed_with_a_comma_and_a_lone_table():
    from filings.documents.text import html_text

    html = (
        b"<html><body><table><tr><td>Three Months Ended June 30,</td>"
        b"<td>Six Months Ended June 30,</td></tr><tr>"
        b"<td><p>\xe2\x80\xa2Revenue declined 11% this quarter.</p></td>"
        b"<td><p>\xe2\x80\xa2Revenue declined 8% from last year.</p></td>"
        b"</tr></table></body></html>"
    )
    lines = html_text(html).split("\n")
    assert lines[:2] == [
        "Three Months Ended June 30",
        "\u2022Revenue declined 11% this quarter.",
    ]
    assert "Six Months Ended June 30" in lines
    # A document that is the table alone keeps its text.
    lone = (
        b"<table><tr><td>Q1 2022</td><td>Q2 2022</td></tr><tr>"
        b"<td><p>Revenue grew strongly this quarter</p></td>"
        b"<td><p>Revenue grew strongly again here</p></td></tr></table>"
    )
    assert "Revenue grew strongly again here" in html_text(lone)


def test_a_cache_busting_folder_is_not_part_of_an_ir_documents_url():
    old = (
        "https://stock.walmart.com/_assets/_ad811fbebaa93c5abb0a97787add62e4/"
        "walmart/db/938/9996/earnings_release/Earnings+Release+%28FY27+Q2%29.pdf"
    )
    new = old.replace("ad811fbebaa93c5abb0a97787add62e4", "0f0e7d1c182b0216433ae2d92f")
    assert ir.stored_url(old) == ir.stored_url(new)
    assert ir.stored_url(old).startswith("https://stock.walmart.com/_assets/walmart/")
    cdn = (
        "https://d1io3yog0oux5.cloudfront.net/_260b459d4dc4564c03c1cd7f8653b1d6/"
        "amd/db/841/8885/presentation/AMD_Q4_%26_FY%2720_Financial_Results_Slides.pdf"
    )
    moved = cdn.replace(
        "260b459d4dc4564c03c1cd7f8653b1d6", "242e3bd476385fb3abbaf740fcb19111"
    )
    assert ir.stored_url(cdn) == ir.stored_url(moved)
    assert ir.stored_url(cdn).startswith("https://d1io3yog0oux5.cloudfront.net/amd/db/")
    plain = "https://investors.example.com/files/q3-2026-letter.pdf"
    assert ir.stored_url(plain) == plain


def test_a_10q_older_than_the_first_xbrl_filing_is_placed_by_its_calendar():
    # Microsoft's fiscal year ends June 30 and is named by the year it ends
    # in; its first XBRL filing is the 10-Q of October 2009.
    from filings.fiscal_periods import FiscalCalendar
    from filings.scripts.documents import _before_xbrl

    calendar = FiscalCalendar(
        tuple(date(year, 6, 30) for year in range(2004, 2011)), offset=0
    )
    first = date(2009, 10, 23)

    def doc(form: str, filed: date, report: date | None) -> mdna.FilingDocument:
        return mdna.FilingDocument(1, "a", form, filed, "q.htm", report)

    assert _before_xbrl(
        doc("10-Q", date(2005, 10, 27), date(2005, 9, 30)), first, calendar
    ) == (2006, 1)
    assert _before_xbrl(
        doc("10-Q", date(2006, 4, 27), date(2006, 3, 31)), first, calendar
    ) == (2006, 3)
    assert _before_xbrl(
        doc("10-K", date(2006, 8, 25), date(2006, 6, 30)), first, calendar
    ) == (2006, 4)
    # A filing after the first XBRL one is another entity's or a shell's.
    assert (
        _before_xbrl(
            doc("10-Q", date(2010, 1, 28), date(2009, 12, 31)), first, calendar
        )
        is None
    )
    # No period to place it by, a 10-Q on a year end, an amendment.
    assert _before_xbrl(doc("10-Q", date(2005, 10, 27), None), first, calendar) is None
    assert (
        _before_xbrl(doc("10-Q", date(2006, 8, 25), date(2006, 6, 30)), first, calendar)
        is None
    )
    assert (
        _before_xbrl(
            doc("10-Q/A", date(2005, 11, 1), date(2005, 9, 30)), first, calendar
        )
        is None
    )
    assert (
        _before_xbrl(doc("10-Q", date(2005, 10, 27), date(2005, 9, 30)), None, calendar)
        is None
    )


def test_a_10k_listed_with_its_filing_date_is_placed_on_the_year_end_before():
    """EDGAR lists NVIDIA's fiscal 2008 10-K with the report date
    2008-03-21, its filing date: it reports on the year that ended on
    January 27, 2008 (issue 510)."""
    from filings.fiscal_periods import FiscalCalendar
    from filings.scripts.documents import _before_xbrl

    # NVIDIA's year ends on the last Sunday of January, named by the year
    # it ends in.
    ends = (date(2007, 1, 28), date(2008, 1, 27), date(2009, 1, 25))
    calendar = FiscalCalendar(ends, offset=0)
    first = date(2009, 5, 21)

    def doc(form, filed, report):
        return mdna.FilingDocument(1, "a", form, filed, "k.htm", report)

    assert _before_xbrl(
        doc("10-K", date(2008, 3, 21), date(2008, 3, 21)), first, calendar
    ) == (2008, 4)
    # A report date after its filing, or a filing far from any year end,
    # names no year.
    assert (
        _before_xbrl(doc("10-K", date(2008, 3, 1), date(2008, 3, 21)), first, calendar)
        is None
    )
    assert (
        _before_xbrl(doc("10-K", date(2008, 7, 1), date(2008, 7, 1)), first, calendar)
        is None
    )
    # A 10-Q is placed by its own period end only.
    assert (
        _before_xbrl(doc("10-Q", date(2008, 3, 21), date(2008, 3, 21)), first, calendar)
        is None
    )


def test_a_10q_before_a_moved_year_end_is_not_placed():
    # A December calendar shifted back from the first XBRL year end, for a
    # filer whose year ended in September until 2005: its June 2005 10-Q is
    # its third quarter, not the second the calendar gives it.
    from filings.fiscal_periods import FiscalCalendar
    from filings.scripts.documents import _before_xbrl

    calendar = FiscalCalendar(
        tuple(date(year, 12, 31) for year in range(2006, 2011)), offset=0
    )
    first = date(2009, 4, 30)
    june = mdna.FilingDocument(
        1, "a", "10-Q", date(2005, 8, 9), "q.htm", date(2005, 6, 30)
    )
    annual_ends = [date(2004, 9, 30), date(2005, 9, 30), date(2006, 12, 31)]
    assert _before_xbrl(june, first, calendar, annual_ends) is None
    # The 10-Qs after the change close on the December 10-K and are placed.
    march = mdna.FilingDocument(
        1, "b", "10-Q", date(2006, 5, 9), "q.htm", date(2006, 3, 31)
    )
    assert _before_xbrl(march, first, calendar, annual_ends) == (2006, 1)
    # With no later annual report listed, the calendar alone places it.
    assert _before_xbrl(march, first, calendar, []) == (2006, 1)


class _Filings:
    """A fake connection answering ``ingest_mdna``'s first-filing query from
    ``core.filings`` rows as ``(filing_date, is_shell)``."""

    executed: list[tuple[str, tuple]] = []

    def __init__(self, rows: list[tuple[date, bool]]):
        self.rows = rows

    async def execute(self, sql: str, *args):
        _Filings.executed.append((sql, args))

    async def fetchval(self, sql: str, *args):
        rows = [d for d, shell in self.rows if not shell or "NOT is_shell" not in sql]
        return min(rows) if rows else None


def _fake_mdna_run(monkeypatch, tmp_path, rows, listed, section):
    import asyncio

    from filings.documents.store import BlobStore
    from filings.fiscal_periods import FiscalCalendar
    from filings.scripts import documents

    downloads: list[str] = []
    stored: list[tuple[str, int, int]] = []

    async def none(*args, **kwargs):
        return {}

    async def nothing(*args, **kwargs):
        return set()

    async def ciks(*args):
        return [1]

    async def calendar(*args):
        return FiscalCalendar(
            tuple(date(year, 12, 31) for year in range(2019, 2026)), offset=0
        )

    async def insert(conn, store, data, **kwargs):
        stored.append(
            (kwargs["accession"], kwargs["fiscal_year"], kwargs["fiscal_quarter"])
        )
        return True

    monkeypatch.setattr(documents, "_periodic_filings", none)
    monkeypatch.setattr(documents, "_stored_accessions", nothing)
    monkeypatch.setattr(documents, "_stored_stubs", none)
    monkeypatch.setattr(documents, "_company_ciks", ciks)
    monkeypatch.setattr(documents, "_calendar", calendar)
    monkeypatch.setattr(documents, "_insert_document", insert)
    monkeypatch.setattr(mdna, "discover", lambda ciks, known: iter(listed))
    monkeypatch.setattr(edgar, "download", lambda url: downloads.append(url) or b"x")
    monkeypatch.setattr(mdna, "section_html", lambda data, form: section)
    store = BlobStore(tmp_path)

    def run():
        downloads.clear()
        stored.clear()
        asyncio.run(documents.ingest_mdna(_Filings(rows), 21, store))  # type: ignore[arg-type]
        return list(downloads), list(stored)

    return run


def test_a_shells_filings_are_not_stored_as_the_companys_mdna(monkeypatch, tmp_path):
    # SoFi's CIK carries the SPAC's 10-Qs and 10-K as shell filings before
    # its own first 10-Q of August 2021: the trust account, not SoFi.
    rows = [
        (date(2020, 11, 23), True),
        (date(2021, 3, 17), True),
        (date(2021, 5, 24), True),
        (date(2021, 8, 16), False),
    ]
    listed = [
        mdna.FilingDocument(
            1, "shell-q3", "10-Q", date(2020, 11, 23), "q.htm", date(2020, 9, 30)
        ),
        mdna.FilingDocument(
            1, "shell-k", "10-K", date(2021, 3, 17), "k.htm", date(2020, 12, 31)
        ),
    ]
    run = _fake_mdna_run(monkeypatch, tmp_path, rows, listed, b"<html></html>")
    assert run() == ([], [])


def test_a_filing_before_xbrl_with_no_mdna_is_not_downloaded_again(
    monkeypatch, tmp_path
):
    rows = [(date(2021, 8, 16), False)]
    listed = [
        mdna.FilingDocument(
            1, "old-q", "10-Q", date(2020, 11, 9), "q.htm", date(2020, 9, 30)
        )
    ]
    run = _fake_mdna_run(monkeypatch, tmp_path, rows, listed, None)
    downloads, stored = run()
    assert len(downloads) == 1 and stored == []
    assert run() == ([], [])
    # A new section rule reads it again.
    monkeypatch.setattr(mdna, "SECTION_VERSION", mdna.SECTION_VERSION + 1)
    assert len(run()[0]) == 1


def test_a_stored_stub_is_replaced_by_the_section_found_or_not_read_again(
    monkeypatch, tmp_path
):
    # Doc 4407, Palantir's Q3 2020 MD&A, held the contents' entry alone.
    from filings.scripts import documents

    rows = [(date(2020, 11, 13), False)]
    listed = [
        mdna.FilingDocument(
            1, "q3", "10-Q", date(2020, 11, 13), "q.htm", date(2020, 9, 30)
        )
    ]
    stub = b"<html><body><p>Item 2 Management's Discussion 35</p></body></html>"
    found = b"<html><body><p>" + b"Revenue grew 52%. " * 200 + b"</p></body></html>"

    async def filings(*args):
        return {"q3": {"fiscal_year": 2020, "fiscal_quarter": 3}}

    async def known(*args):
        return {"q3"}

    async def stubs(*args):
        return {"q3": 4407}

    for section, replaced in ((found, True), (stub, False)):
        run = _fake_mdna_run(
            monkeypatch, tmp_path / str(replaced), rows, listed, section
        )
        monkeypatch.setattr(documents, "_periodic_filings", filings)
        monkeypatch.setattr(documents, "_stored_accessions", known)
        monkeypatch.setattr(documents, "_stored_stubs", stubs)
        _Filings.executed.clear()
        downloads, stored = run()
        assert len(downloads) == 1
        assert stored == ([("q3", 2020, 3)] if replaced else [])
        deleted = [args for sql, args in _Filings.executed if "DELETE" in sql]
        assert deleted == ([(4407,)] if replaced else [])
    # The rule still read no discussion: not downloaded again until it changes.
    assert run() == ([], [])
    monkeypatch.setattr(mdna, "SECTION_VERSION", mdna.SECTION_VERSION + 1)
    assert len(run()[0]) == 1


def test_a_filing_before_xbrl_is_stored_in_its_quarter(monkeypatch, tmp_path):
    rows = [(date(2021, 8, 16), False)]
    listed = [
        mdna.FilingDocument(
            1, "old-q", "10-Q", date(2020, 11, 9), "q.htm", date(2020, 9, 30)
        )
    ]
    run = _fake_mdna_run(monkeypatch, tmp_path, rows, listed, b"<html></html>")
    assert run()[1] == [("old-q", 2020, 3)]


def test_stored_company_facts_are_replaced_only_when_they_grew(tmp_path):
    """A unit read for the first time (ASML's EUR) adds facts to a filing
    stored before: its bytes are replaced and it is extracted again. A
    filing whose facts changed otherwise keeps what was stored."""
    import asyncio
    import json as _json

    from filings.documents.store import BlobStore
    from filings.scripts.documents import _replace_if_grown

    store = BlobStore(tmp_path)

    def payload(*facts):
        return _json.dumps({"accession": "a", "facts": list(facts)}).encode()

    shares = {"concept": "us-gaap:X", "unit": "shares", "end": "2025-12-31", "val": 1}
    eur = {"concept": "us-gaap:Y", "unit": "EUR", "end": "2025-12-31", "val": 2}
    old = payload(shares)
    row = {"id": 7, "accession": "a", "sha256": store.put(old)}

    class Conn:
        def __init__(self):
            self.calls = []

        async def execute(self, sql, *args):
            self.calls.append(args)

    conn = Conn()
    assert asyncio.run(_replace_if_grown(conn, store, row, payload(shares, eur)))
    assert conn.calls[0][0] == 7
    assert store.get(conn.calls[0][1]) == payload(shares, eur)
    other = dict(shares, val=3)
    assert not asyncio.run(_replace_if_grown(Conn(), store, row, payload(other, eur)))
    assert not asyncio.run(_replace_if_grown(Conn(), store, row, old))
    # The same facts in other bytes (an instance read again under a new
    # version) replace them only when asked, and are not extracted again.
    same = _json.dumps({"accession": "a", "version": 2, "facts": [shares]}).encode()
    assert not asyncio.run(_replace_if_grown(Conn(), store, row, same))
    conn = Conn()
    assert asyncio.run(_replace_if_grown(conn, store, row, same, same_facts=True))
    assert store.get(conn.calls[0][1]) == same


def test_an_8k_where_a_quarters_earnings_8k_is_missing_is_read_by_its_text():
    """Broadcom's first quarter of fiscal 2011 came under Item 2.01, with the
    release as Exhibit 99.1, between earnings 8-Ks of December and May."""
    filings = [
        _filing("q4", "2010-12-01", "2.02,9.01"),
        _filing("q1", "2011-02-23", "2.01,9.01"),
        _filing("deal", "2011-04-01", "1.01,9.01"),  # mid-gap, no quarter's
        _filing("q2", "2011-05-25", "2.02,9.01"),
        _filing("q3", "2011-08-24", "2.02,9.01"),
        _filing("other", "2011-07-01", "8.01,9.01"),  # no gap around it
    ]
    picked = {f.accession: why for f, why in candidate_filings(filings)}
    assert picked == {"q4": "earnings", "q1": "gap", "q2": "earnings", "q3": "earnings"}
    # Before 2011 item lists miss earnings 8-Ks, and a gap says nothing:
    # NVIDIA's 8-K of November 2006 (Items 1.01 and 9.01) is not read.
    early = [
        _filing("q2", "2006-08-10", "2.02,9.01"),
        _filing("deal", "2006-11-09", "1.01,9.01"),
        _filing("q4", "2007-02-14", "2.02,9.01"),
    ]
    assert [why for _, why in candidate_filings(early)] == ["earnings", "earnings"]
    docs = [IndexDocument("2", "EX-99.1", "EX-99.1", "f58450exv99w1.htm", 1)]
    assert [r.check_text for r in exhibits_of(filings[1], "gap", docs)] == [True]
    assert (
        edgar.reads_like_results(
            "Avago Technologies Limited Announces First Quarter Fiscal Year 2011 "
            "Financial Results"
        )
        == "release"
    )
    assert edgar.reads_like_results("Avago Completes Acquisition of CyOptics") is None
