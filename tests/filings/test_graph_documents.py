"""The entity graph's documents: business sections, risk factors, proxy
discussions and the peer groups they list."""

from pathlib import Path

from filings.documents import business, proxy, risk_factors
from filings.documents.peer_groups import is_name, peer_lists, sentence_list
from filings.documents.text import html_text

_FILLER = " ".join(["We design and sell products to customers worldwide."] * 80)


def _text(section: bytes) -> str:
    return " ".join(html_text(section).split())


def test_the_business_section_runs_from_item_1_to_item_1a_past_the_contents():
    page = f"""<html><body>
    <p>Item 1. Business 3</p><p>Item 1A. Risk Factors 12</p>
    <p><b>Item 1. Business</b></p>
    <p>{_FILLER}</p>
    <p><b>Competition</b></p>
    <p>Our competitors include AMD, Intel and Huawei.</p>
    <p><b>Item 1A. Risk Factors</b></p>
    <p>Risks.</p>
    </body></html>""".encode()
    section = business.section_html(page, "10-K")
    assert section is not None
    text = _text(section)
    assert text.startswith("Item 1. Business We design")
    assert "Our competitors include AMD, Intel and Huawei." in text
    assert "Risks." not in text


def test_a_20f_s_item_4_is_its_business_section():
    page = f"""<html><body>
    <p>ITEM 4. INFORMATION ON THE COMPANY</p>
    <p>{_FILLER}</p>
    <p>ITEM 4A. UNRESOLVED STAFF COMMENTS</p><p>None.</p>
    </body></html>""".encode()
    section = business.section_html(page, "20-F")
    assert section is not None and "None." not in _text(section)


def test_a_cross_reference_is_no_business_section():
    # ASML's integrated annual reports print every item as a reference.
    page = b"""<html><body>
    <p>Item 4. Information on the Company</p>
    <p>See "Our business" on pages 10 to 40.</p>
    <p>Item 5. Operating and Financial Review and Prospects</p>
    </body></html>"""
    assert business.section_html(page, "20-F") is None


def test_the_risk_factors_run_from_item_1a_to_the_next_item_past_the_contents():
    for end in ("Item 1B. Unresolved Staff Comments", "Item 1C. Cybersecurity"):
        page = f"""<html><body>
        <p>Item 1A. Risk Factors 12</p><p>{end} 30</p>
        <p><b>Item 1. Business</b></p><p>{_FILLER}</p>
        <p><b>Item 1A. Risk Factors</b></p>
        <p>{_FILLER}</p>
        <p>We face competition from companies such as Alphabet and Amazon.</p>
        <p><b>{end}</b></p>
        <p>None.</p>
        </body></html>""".encode()
        section = risk_factors.section_html(page, "10-K")
        assert section is not None
        text = _text(section)
        assert text.startswith("Item 1A. Risk Factors We design")
        assert "such as Alphabet and Amazon." in text
        assert "None." not in text and "Item 1. Business" not in text


def test_a_20f_s_risk_factors_are_its_item_3_to_the_whole_line_of_item_4():
    # TSMC breaks a sentence's "Information on The Company – ..." over a
    # line inside the risk factors; only Item 4's own heading ends them.
    page = f"""<html><body>
    <p>ITEM 3.KEY INFORMATION</p>
    <p>Capitalization and Indebtedness Not applicable.</p>
    <p>Risk Factors</p>
    <p>{_FILLER} See "Item 4.</p>
    <p>Information on The Company – Environmental Laws".</p>
    <p>We compete with Intel and Samsung.</p>
    <p>ITEM 4.INFORMATION ON THE COMPANY</p>
    <p>Our business.</p>
    </body></html>""".encode()
    section = risk_factors.section_html(page, "20-F")
    assert section is not None
    text = _text(section)
    assert "We compete with Intel and Samsung." in text
    assert "Our business." not in text


def test_an_integrated_report_s_cross_reference_is_no_risk_factors_section():
    # ASML's 20-F index points to the report's own risk section.
    page = f"""<html><body>
    <p>Risk factors</p><p>{_FILLER}</p>
    <p>Key information</p><p>D. Risk Factors</p><p>Risk - Risk factors</p>
    <p>Information on the Company</p><p>Strategic report</p>
    </body></html>""".encode()
    assert risk_factors.section_html(page, "20-F") is None


def test_a_contents_box_inside_the_proxy_discussion_ends_nothing():
    # Visa's proxy opens its discussion on a contents box of its own, each
    # entry over its page number.
    page = f"""<html><body>
    <p>Compensation Discussion and Analysis</p><p>40</p>
    <p>Compensation Committee Report</p><p>70</p>
    <p>Compensation Discussion and Analysis</p>
    <p>This discussion describes our program.</p>
    <p>Compensation Committee Report</p><p>70</p>
    <p>Executive Compensation Tables</p><p>71</p>
    <p>Executive Summary</p>
    <p>{_FILLER}</p>
    <p>Peer Group</p><p>Mastercard</p><p>PayPal</p><p>Adobe</p><p>Intuit</p>
    <p>Compensation Committee Report</p>
    <p>The committee reviewed the discussion.</p>
    <p>Summary Compensation Table</p>
    </body></html>""".encode()
    section = proxy.section_html(page)
    assert section is not None
    text = _text(section)
    assert "Mastercard" in text and "The committee reviewed" not in text


def test_a_peer_group_is_the_names_under_its_heading_up_to_the_furniture():
    page = b"""<html><body>
    <p>2026 Proxy Statement</p><p>40</p>
    <p>Fiscal 2026 Peer Group</p>
    <table><tr><td>Alphabet Inc. (GOOG)</td><td>Meta Platforms, Inc. (META)</td></tr>
    <tr><td>Amazon.com, Inc. (AMZN)</td><td>The Kroger Co.</td></tr></table>
    <p>2026 Proxy Statement</p><p>41</p>
    <p>2026 Proxy Statement</p>
    <p>Our committee selected each member of the peer group on these factors.</p>
    </body></html>"""
    [found] = list(peer_lists(page))
    assert found.lead == "Fiscal 2026 Peer Group"
    assert [c[0] for c in found.cells] == [
        "Alphabet Inc. (GOOG)",
        "Meta Platforms, Inc. (META)",
        "Amazon.com, Inc. (AMZN)",
        "The Kroger Co.",
    ]


def test_a_sentence_may_introduce_the_list_after_the_heading():
    # Palantir's heading, then the paragraph, then the companies; S&P
    # Global's bullets and empty cells between them.
    page = b"""<html><body>
    <p>Use of Comparative Market Data and Compensation Peer Group</p>
    <p>In January 2023, our committee approved an executive compensation peer
    group developed with the assistance of its consultant.</p>
    <p>Palo Alto Networks, Inc.</p><p>\xe2\x80\x8b</p><p>\xe2\x80\xa2</p>
    <p>Okta, Inc.</p><p>Autodesk, Inc.</p><p>Snowflake Inc.</p>
    <p>Data from this compensation peer group was considered by our committee.</p>
    </body></html>"""
    [found] = list(peer_lists(page))
    assert [c[0] for c in found.cells] == [
        "Palo Alto Networks, Inc.",
        "Okta, Inc.",
        "Autodesk, Inc.",
        "Snowflake Inc.",
    ]


def test_a_long_paragraph_that_ends_in_a_colon_leads_with_its_last_sentence():
    # Moody's 2026 proxy: the paragraph runs past any lead's length, and
    # its last sentence introduces the list.
    reasons = "The Committee reviews the pay of executives in similar roles. " * 6
    page = f"""<html><body>
    <p>{reasons}For 2025, the peer companies were:</p>
    <p>CME Group Inc.</p><p>Gartner Inc.</p><p>Nasdaq, Inc.</p><p>Equifax Inc.</p>
    <p>This group, the Committee believes, appropriately reflects the companies.</p>
    </body></html>""".encode()
    [found] = list(peer_lists(page))
    assert found.lead == "For 2025, the peer companies were:"
    assert [c[0] for c in found.cells] == [
        "CME Group Inc.",
        "Gartner Inc.",
        "Nasdaq, Inc.",
        "Equifax Inc.",
    ]
    # A long paragraph that does not end in a colon leads nothing.
    assert not list(peer_lists(page.replace(b"were:</p>", b"were listed.</p>")))


def test_a_sentence_lists_its_peers_after_its_colon():
    # Costco's proxy: the legal form after a comma stays with its name.
    text = (
        "For fiscal 2026, the Committee primarily considered executive "
        "compensation data obtained from proxy statements for the following peer "
        "companies: Walmart Inc., The Home Depot, Inc., Lowe’s Companies, Inc., "
        "Target Corporation, Best Buy Co., Inc., and Wesfarmers Limited. The peer "
        "companies were chosen for their size."
    )
    assert sentence_list(text) == (
        "Walmart Inc.",
        "The Home Depot, Inc.",
        "Lowe’s Companies, Inc.",
        "Target Corporation",
        "Best Buy Co., Inc.",
        "Wesfarmers Limited",
    )


def test_a_cell_keeps_its_wrapped_lines():
    # Broadcom's cells break a long name over a <br>.
    page = b"""<html><body><p>Fiscal 2025 Compensation Peer Group</p>
    <table><tr><td>Accenture plc</td><td>Apple Inc.</td></tr>
    <tr><td>International Business<br>Machines Corporation</td><td>Intel Corporation</td></tr>
    </table></body></html>"""
    [found] = list(peer_lists(page))
    assert ("International Business", "Machines Corporation") in found.cells


def test_a_list_in_a_table_ends_with_its_table_and_keeps_its_places():
    # Broadcom's table of peers, then its percentile ranks; the repeated
    # "Semiconductors" of AMD's GICS column is no page furniture inside the
    # list's own table.
    rows = "".join(
        f"<tr><td>{n}</td><td>Semiconductors</td></tr>"
        for n in (
            "Intel Corporation",
            "Texas Instruments",
            "Micron Technology",
            "Qualcomm",
        )
    )
    page = f"""<html><body><p>Fiscal 2025 Compensation Peer Group</p>
    <table>{rows}</table>
    <p>Percentile</p><p>Revenue</p><p>Market Capitalization</p>
    </body></html>""".encode()
    [found] = list(peer_lists(page))
    assert [c[0] for c in found.cells][::2] == [
        "Intel Corporation",
        "Texas Instruments",
        "Micron Technology",
        "Qualcomm",
    ]
    assert len(found.cells) == 8 and "Percentile" not in [c[0] for c in found.cells]
    assert [found.place(k) for k in range(4)] == [(0, 0), (0, 1), (1, 0), (1, 1)]


def test_a_legal_form_after_a_comma_is_its_name_s_and_two_names_are_split():
    # Visa's "The PNC Financial Services Group," over "Inc."; S&P Global's
    # two names on one line.
    page = b"""<html><body><p>Peer Group</p>
    <table><tr><td>The PNC Financial Services Group,<br>Inc.</td>
    <td>FactSet Research Systems Inc. and MSCI Inc.</td></tr>
    <tr><td>eBay Inc.</td><td>salesforce.com, inc.</td></tr></table>
    </body></html>"""
    [found] = list(peer_lists(page))
    assert found.cells == (
        ("The PNC Financial Services Group, Inc.",),
        ("FactSet Research Systems Inc.", "MSCI Inc."),
        ("eBay Inc.",),
        ("salesforce.com, inc.",),
    )


def test_peers_alone_is_a_row_s_label_and_no_lead():
    # Visa's 2010-2015 tables label each row ("Equivalent-Sized" over
    # "Peers") before the names.
    page = b"""<html><body><p>Peer Group</p>
    <table><tr><td><p>Equivalent-Sized</p><p>Peers</p></td>
    <td>American Express</td><td>Mastercard</td></tr>
    <tr><td>Peers</td><td>PayPal</td><td>Adobe</td></tr>
    <tr><td>Large Peers</td><td>JPMorgan Chase &amp; Co.</td><td>Intel Corporation</td></tr>
    </table>
    </body></html>"""
    [found] = list(peer_lists(page))
    assert [c[0] for c in found.cells] == [
        "American Express",
        "Mastercard",
        "PayPal",
        "Adobe",
        "JPMorgan Chase & Co.",
        "Intel Corporation",
    ]


def test_a_name_is_short_and_no_sentence():
    assert is_name("The Kroger Co.") and is_name("3M Company") and is_name("AT&T Inc.")
    assert not is_name("Applying this methodology, our peer group consisted of:")
    assert not is_name("1.Consider initial list of companies")
    assert not is_name("These companies were chosen.")
    assert not is_name("41")
    assert is_name("Ltd.") and is_name("eBay") and is_name("salesforce.com")
    assert not is_name("The group changed in 2019.")


def test_the_graph_s_sections_are_not_extracted_and_17_agrees():
    from filings.scripts.documents import UNEXTRACTED

    sql = Path("sql/diagnostics/17_kpis.sql").read_text()
    listed = "document_type NOT IN (" + ", ".join(f"'{t}'" for t in UNEXTRACTED) + ")"
    assert set(UNEXTRACTED) == {
        business.DOCUMENT_TYPE,
        proxy.DOCUMENT_TYPE,
        risk_factors.DOCUMENT_TYPE,
    }
    assert listed in sql


def test_a_proxy_is_stored_in_the_year_of_the_last_annual_report_before_it(
    monkeypatch, tmp_path
):
    import asyncio
    from datetime import date

    from filings.documents import edgar, mdna
    from filings.documents.store import BlobStore
    from filings.scripts import documents

    stored: list[tuple[str, str, int]] = []
    downloads: list[str] = []

    class Conn:
        async def fetch(self, sql, *args):
            return [
                {"filing_date": date(2024, 2, 2), "fiscal_year": 2023},
                {"filing_date": date(2025, 1, 31), "fiscal_year": 2024},
            ]

    async def nothing(*args, **kwargs):
        return set()

    async def ciks(*args):
        return [1]

    async def insert(conn, store, data, **kwargs):
        stored.append((kwargs["url"], kwargs["document_type"], kwargs["fiscal_year"]))
        return True

    def listed(cik):
        return [
            # Before the first annual report: no year whose pay it reports.
            mdna.FilingDocument(1, "p0", "DEF 14A", date(2023, 4, 1), "p0.htm"),
            mdna.FilingDocument(1, "p1", "DEF 14A", date(2024, 4, 1), "p1.htm"),
            mdna.FilingDocument(1, "p2", "DEF 14A", date(2025, 4, 1), "p2.htm"),
        ]

    monkeypatch.setattr(documents, "_stored_accessions", nothing)
    monkeypatch.setattr(documents, "_company_ciks", ciks)
    monkeypatch.setattr(documents, "_insert_document", insert)
    monkeypatch.setattr(proxy, "list_proxies", listed)
    monkeypatch.setattr(
        edgar, "download", lambda url: downloads.append(url) or url.encode()
    )
    # The 2025 proxy prints no compensation discussion.
    monkeypatch.setattr(
        proxy,
        "section_html",
        lambda data: None if data.endswith(b"p2.htm") else b"<html>CD&A</html>",
    )
    store = BlobStore(tmp_path)
    got = asyncio.run(documents.ingest_proxies(Conn(), 7, store))  # type: ignore[arg-type]
    base = "https://www.sec.gov/Archives/edgar/data/1"
    assert got == 1
    assert stored == [(f"{base}/p1/p1.htm#compensation", "proxy", 2023)]
    assert downloads == [f"{base}/p1/p1.htm", f"{base}/p2/p2.htm"]
    # The proxy with none is remembered and not downloaded again; the one
    # stored is known by the database, which this fake leaves empty.
    downloads.clear()
    asyncio.run(documents.ingest_proxies(Conn(), 7, store))  # type: ignore[arg-type]
    assert downloads == [f"{base}/p1/p1.htm"]
