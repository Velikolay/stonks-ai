"""The headcount section of a 10-K's Item 1 and a 20-F's Item 6."""

from datetime import date

from filings.documents import business, edgar, employees, mdna, risk_factors
from filings.documents.text import html_text


def _text(page: bytes, form: str = "10-K") -> str:
    section = employees.section_html(page, form)
    assert section is not None
    return " ".join(html_text(section).split())


def test_a_bold_heading_runs_to_the_next_bold_heading():
    # Apple's FY2009 10-K: "Employees" and "Available Information" are bold
    # lines of their own; Item 1A follows in a table row.
    page = b"""<html><body>
    <table><tr><td><b>Item 1.</b></td><td><b>Business</b></td></tr></table>
    <p><font size="2"><b>Business Strategy</b></font></p>
    <p><font size="2">The Company is committed to bringing the best user experience.</font></p>
    <p style="margin-top:0px"><font size="2"><b>Employees </b></font></p>
    <p><font size="2">As of September 26, 2009, the Company had approximately 34,300
    full-time equivalent employees and an additional 2,500 full-time equivalent
    temporary employees and contractors. </font></p>
    <p style="margin-top:18px"><font size="2"><b>Available Information </b></font></p>
    <p><font size="2">The Company's Annual Report on Form 10-K is available.</font></p>
    <table><tr><td><b>Item 1A.</b></td><td><b>Risk Factors </b></td></tr></table>
    <p>Risks.</p>
    <table><tr><td><b>Item 2.</b></td><td><b>Properties</b></td></tr></table>
    </body></html>"""
    text = _text(page)
    assert text.startswith("Employees As of September 26, 2009")
    assert "34,300" in text
    assert "Available Information" not in text and "Business Strategy" not in text


def test_a_heading_that_opens_its_paragraph_runs_to_the_next_one():
    # Walmart's fiscal 2008 10-K: "<B><U>Employees.</U> </B>As of ...".
    page = b"""<html><body>
    <P><B>ITEM 1. BUSINESS</B></P>
    <P><FONT SIZE="2"><B><U>Distribution.</U> </B>Of these 143 distribution
    facilities, we owned 38.</FONT></P>
    <P><FONT SIZE="2"><B><U>Employees.</U> </B>As of January&nbsp;31, 2008, the
    Company and its subsidiaries employed approximately 2.1&nbsp;million employees
    worldwide.</FONT></P>
    <P><FONT SIZE="2">Like almost all retailers, the Company has a large number of
    part-time employees.</FONT></P>
    <P><FONT SIZE="2"><B><U>Seasonal Aspects of Operations.</U> </B>Our business
    is seasonal.</FONT></P>
    <P><B>ITEM 1A. RISK FACTORS</B></P><P>Risks.</P>
    </body></html>"""
    text = _text(page)
    assert text.startswith("Employees. As of January 31, 2008")
    assert "part-time employees" in text
    assert "Seasonal" not in text and "Distribution" not in text


def test_a_heading_set_otherwise_and_page_furniture_end_nothing():
    # Meta's FY2020 10-K: "Human Capital" in bold, its sub-sections in bold
    # italics; Alphabet's running title "Alphabet Inc." repeats on every page.
    bold = 'style="font-size:10pt;font-weight:700"'
    sub = 'style="font-size:10pt;font-style:italic;font-weight:700"'
    plain = 'style="font-size:10pt;font-weight:400"'
    title = f"<div><span {bold}>Alphabet Inc.</span></div>"
    page = f"""<html><body>{title}
    <div><span {bold}>Item 1. Business</span></div>
    <div><span {bold}>Government Regulation</span></div>
    <div><span {plain}>We are subject to many laws.</span></div>
    <div><span {bold}>Human Capital</span></div>
    <div><span {plain}>We had a global workforce of 58,604 employees as of
    December 31, 2020.</span></div>
    {title}
    <div><span {sub}>Diversity and Inclusion</span></div>
    <div><span {plain}>We are committed to diversity.</span></div>
    {title}
    <div><span {bold}>Available Information</span></div>
    <div><span {plain}>Our website.</span></div>
    <div><span {bold}>Item 1A. Risk Factors</span></div><div>Risks.</div>
    <div><span {bold}>Item 2. Properties</span></div>
    </body></html>""".encode()
    text = _text(page)
    assert "58,604 employees" in text and "committed to diversity" in text
    assert "Available Information" not in text and "Government" not in text


def test_a_table_row_ends_no_section():
    # TSMC's 20-F: the headcount is a table whose bold header row is set
    # like the "Employees" heading over it.
    page = b"""<html><body>
    <p style="font-weight:bold">Item 6. Directors, Senior Management and Employees</p>
    <p style="font-size:10pt;font-weight:bold">Employees </p>
    <p style="font-size:10pt">The following table sets out, as of the dates
    indicated, the number of our full-time employees.</p>
    <table style="font-size:10pt"><tr><td></td><td><span style="font-weight:bold">As
    of December 31,</span></td></tr>
    <tr><td>Function</td><td>2023</td><td>2024</td></tr>
    <tr><td>Managers</td><td>7,861</td><td>8,737</td></tr>
    <tr><td>Total</td><td>76,478</td><td>83,825</td></tr></table>
    <p style="font-size:10pt;font-weight:bold">Share Ownership</p>
    <p>Shares.</p>
    <p style="font-weight:bold">Item 7. Major Shareholders and Related Party Transactions</p>
    </body></html>"""
    text = _text(page, "20-F")
    assert "83,825" in text and "Share Ownership" not in text


def test_a_contents_entry_is_no_section_and_an_item_with_no_heading_keeps_its_count():
    # McGraw-Hill's 10-Ks to 2009 state the headcount among the segments'
    # bullets, under no heading; a contents list names "Employees" with the
    # next entry right after it.
    page = b"""<html><body>
    <p><b>Item 1. Business</b></p>
    <p>Employees</p><p>Available Information</p>
    <p>Our Information &amp; Media segment includes business media.</p>
    <p>Our 21,077 employees are located worldwide. They perform vital functions.</p>
    <p>Our segments are seasonal.</p>
    <p><b>Item 1a. Risk Factors</b></p><p>Risks.</p>
    </body></html>"""
    assert (
        _text(page)
        == "Our 21,077 employees are located worldwide. They perform vital functions."
    )


def test_a_report_with_no_item_or_heading_has_no_section():
    # A 10-K/A that amends Part III only.
    page = (
        b"<html><body><p>Item 10. Directors</p><p>We had 5 directors.</p></body></html>"
    )
    assert employees.section_html(page, "10-K/A") is None
    assert employees.is_heading("Employees (Associates).")
    assert employees.is_heading("Culture and Workforce")
    assert employees.is_heading("D. Employees")
    assert not employees.is_heading("Employee Stock Purchase Plan")
    assert not employees.is_heading("Research and Development")


def test_an_annual_report_stores_its_headcount_beside_its_mdna(monkeypatch, tmp_path):
    import asyncio

    from filings.documents.store import BlobStore
    from filings.fiscal_periods import FiscalCalendar
    from filings.scripts import documents

    stored: list[tuple[str, str, int, int]] = []
    downloads: list[str] = []

    async def own(*args):
        return {"k": {"fiscal_year": 2024, "fiscal_quarter": 4}}

    async def nothing(*args, **kwargs):
        return set()

    async def none(*args, **kwargs):
        return {}

    async def ciks(*args):
        return [1]

    async def calendar(*args):
        return FiscalCalendar(
            tuple(date(year, 12, 31) for year in range(2010, 2026)), offset=0
        )

    async def insert(conn, store, data, **kwargs):
        stored.append(
            (
                kwargs["url"],
                kwargs["document_type"],
                kwargs["fiscal_year"],
                kwargs["fiscal_quarter"],
            )
        )
        return True

    class Conn:
        async def fetchval(self, sql, *args):
            return date(2012, 2, 1)

    listed = [
        mdna.FilingDocument(
            1, "k", "10-K", date(2025, 2, 1), "k.htm", date(2024, 12, 31)
        ),
        # A 20-F before the first XBRL filing has its headcount read too.
        mdna.FilingDocument(
            1, "f", "20-F", date(2011, 4, 1), "f.htm", date(2010, 12, 31)
        ),
    ]
    monkeypatch.setattr(documents, "_periodic_filings", own)
    monkeypatch.setattr(documents, "_stored_accessions", nothing)
    monkeypatch.setattr(documents, "_stored_stubs", none)
    monkeypatch.setattr(documents, "_company_ciks", ciks)
    monkeypatch.setattr(documents, "_calendar", calendar)
    monkeypatch.setattr(documents, "_insert_document", insert)
    monkeypatch.setattr(mdna, "discover", lambda ciks, known: iter(listed))
    monkeypatch.setattr(edgar, "download", lambda url: downloads.append(url) or b"x")
    monkeypatch.setattr(mdna, "section_html", lambda data, form: b"<html>MD&A</html>")
    monkeypatch.setattr(
        employees, "section_html", lambda data, form: b"<html>Staff</html>"
    )
    # The business section and the risk factors, the entity graph's, come
    # from the same download.
    monkeypatch.setattr(
        business, "section_html", lambda data, form: b"<html>Business</html>"
    )
    monkeypatch.setattr(
        risk_factors, "section_html", lambda data, form: b"<html>Risks</html>"
    )
    store = BlobStore(tmp_path)
    got = asyncio.run(documents.ingest_mdna(Conn(), 21, store))  # type: ignore[arg-type]
    base = "https://www.sec.gov/Archives/edgar/data/1"
    assert stored == [
        (f"{base}/k/k.htm#employees", "employees", 2024, 4),
        (f"{base}/k/k.htm#business", "business", 2024, 4),
        (f"{base}/k/k.htm#risk-factors", "risk_factors", 2024, 4),
        (f"{base}/k/k.htm", "mdna", 2024, 4),
        (f"{base}/f/f.htm#employees", "employees", 2010, 4),
        (f"{base}/f/f.htm#business", "business", 2010, 4),
        (f"{base}/f/f.htm#risk-factors", "risk_factors", 2010, 4),
    ]
    assert got == {"mdna": 1, "employees": 2, "business": 2, "risk_factors": 2}
    # A report with no headcount, business or risk factors section is not
    # downloaded again.
    monkeypatch.setattr(employees, "section_html", lambda data, form: None)
    monkeypatch.setattr(business, "section_html", lambda data, form: None)
    monkeypatch.setattr(risk_factors, "section_html", lambda data, form: None)
    monkeypatch.setattr(documents, "_periodic_filings", none)
    downloads.clear()
    listed[:] = listed[1:]
    listed[0] = mdna.FilingDocument(
        1, "g", "20-F", date(2011, 4, 1), "g.htm", date(2010, 12, 31)
    )
    asyncio.run(documents.ingest_mdna(Conn(), 21, store))  # type: ignore[arg-type]
    downloads.clear()
    asyncio.run(documents.ingest_mdna(Conn(), 21, store))  # type: ignore[arg-type]
    assert downloads == []


def test_a_headcount_section_is_asked_about_the_headcount_only():
    from filings.kpis.llm import KpiSpec
    from filings.scripts.kpi_propose import PROSE_TYPES, own_specs

    specs = [
        KpiSpec("employees", "Employees", "count", "stock"),
        KpiSpec("revenue", "Revenue", "usd", "flow"),
    ]
    assert [s.kpi for s in own_specs(specs, "employees")] == ["employees"]
    assert own_specs(specs, "release") == specs
    assert "employees" in PROSE_TYPES and "mdna" in PROSE_TYPES
    assert own_specs(specs, "mdna") == specs


def test_text_before_a_later_range_is_cut_with_what_precedes_it():
    """``mdna.cut`` keeps each range from its first element to its end: the
    text set before a later range's branch is no part of it, as it is not
    for the first range."""
    from lxml import html as lxml_html

    root = lxml_html.document_fromstring(
        '<html><body><div>Intro<p id="a">A1</p><p id="b">B1</p></div>'
        '<div>Leaked heading text<p id="c">C1</p><p id="d">D1</p></div></body></html>'
    )
    at = root.get_element_by_id
    out = mdna.cut(root, [(at("a"), at("b")), (at("c"), at("d"))]).decode()
    assert "A1" in out and "C1" in out
    assert "Intro" not in out and "Leaked heading text" not in out


def test_a_sub_item_letter_heads_the_section_with_or_without_its_stop():
    """A 20-F's Item 6.D is printed "6.D. Employees", "D. Employees" and
    "6.D Employees", the stop after the letter left out before a space."""
    for heading in ("6.D Employees", "6.D. Employees", "D Employees", "D. Employees"):
        assert employees.is_heading(heading), heading
    assert not employees.is_heading("a workforce of 5,000")


def test_an_items_title_in_the_next_cell_and_a_headcount_in_a_cell_are_read():
    # McGraw-Hill's FY2004 10-K (issue 512): each row sets an empty block
    # in its first cell and the text in the last, so the row is no line and
    # neither "Business" nor the headcount sentence was one.
    def row(first: str, text: str) -> str:
        return (
            f'<tr><td><div style="margin-left:0px">{first}</div></td>'
            f"<td>&nbsp;</td><td>{text}</td></tr>"
        )

    page = (
        "<html><body><table>"
        + row("Item&nbsp;1.", "<b>Business</b>")
        + "</table><table>"
        + row("", "The Registrant serves the financial services markets.")
        + row("", "The Registrant&#146;s 17,253 employees are located worldwide.")
        + "</table><table>"
        + row("Item&nbsp;2.", "<b>Properties</b>")
        + row("", "The Registrant leases office facilities at 268 locations.")
        + "</table></body></html>"
    ).encode()
    text = _text(page)
    assert text.startswith("The Registrant") and "17,253 employees" in text
    assert "financial services" not in text and "268 locations" not in text
