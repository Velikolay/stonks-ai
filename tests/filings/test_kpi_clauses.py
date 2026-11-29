"""What a sentence's own words rule out about a proposed figure."""

from decimal import Decimal

from filings.kpis import llm
from filings.kpis.clauses import problem

REVENUE = llm.KpiSpec(
    "revenue", "Revenue", "usd", "flow", pattern=r"revenues?|net sales|\bsales\b"
)
PRODUCTS = llm.KpiSpec(
    "total_products", "Total Products", "count", "stock", pattern=r"\bproducts\b"
)
FCF = llm.KpiSpec(
    "free_cash_flow", "Free Cash Flow", "usd", "flow", pattern="free cash flow"
)
NG_EPS = llm.KpiSpec(
    "non_gaap_eps_diluted",
    "Non-GAAP Diluted EPS",
    "usd_per_share",
    "rate",
    pattern=r"non-gaap.{0,200}earnings per share|earnings per share.{0,200}non-gaap",
)
CUSTOMERS = llm.KpiSpec(
    "customer_count", "Customers", "count", "stock", pattern=r"customers?\b"
)


def _fact(quote, value, scale="billions", kind="actual", measure=""):
    return llm.Proposal(
        "x", kind, 2026, 3, None, Decimal(value), None, None, scale, quote, measure
    )


def _why(spec, quote, value, company="Acme Inc.", **kw):
    return problem(_fact(quote, value, **kw), spec, company)


def test_a_qualified_mention_is_a_part():
    for quote, value in [
        ("•AWS segment sales increased 39% year-over-year to $46.0 billion.", "46.0"),
        (
            "Data Center revenue for the third quarter was a record $107.6 billion.",
            "107.6",
        ),
        ("•U.S. revenue grew 119% year-over-year to $1.937 billion", "1.937"),
        ("For the quarter, total fee-based revenue reached $570.6 million.", "570.6"),
        ("Revenue in Agents and Infra was $76.8 billion and increased 25%.", "76.8"),
    ]:
        assert "a part of the KPI" in _why(REVENUE, quote, value), quote


def test_the_whole_is_not_a_part():
    for quote, value in [
        ("•Net sales increased 12% to $201.9 billion in the third quarter.", "201.9"),
        ("Third quarter revenue was $13.4 billion, gross margin was 54%.", "13.4"),
        ("Q3’26 revenue totaled $12.9B, up 12% year over year.", "12.9"),
        ("Acme's revenue was a record $5.0 billion.", "5.0"),
        # A heading repeats the KPI's name before the sentence.
        ("Revenue Revenue for the third quarter was a record $115.8 billion.", "115.8"),
        ("•Revenue – Revenue was $60.80 billion, an increase of 28%.", "60.80"),
        ("On a non-GAAP basis, revenue was $3.9 billion.", "3.9"),
    ]:
        assert _why(REVENUE, quote, value) is None, quote


def test_one_sentence_two_figures_are_judged_apart():
    quote = "Cloud revenue was $4.2 billion, bringing total revenue to $11.0 billion."
    assert "a part" in _why(REVENUE, quote, "4.2")
    assert _why(REVENUE, quote, "11.0") is None


def test_the_models_measure_catches_a_part_the_sentence_hides():
    quote = "Money and Relay drove growth, each surpassing 8 million products."
    assert "Money products" in _why(
        PRODUCTS, quote, "8", scale="millions", measure="Money products"
    )
    assert (
        _why(PRODUCTS, quote, "8", scale="millions", measure="total products") is None
    )


def test_a_forecast_is_not_a_result_but_a_heading_word_after_is_nothing():
    assert "forecast" in _why(
        REVENUE, "SoFi now expects $5.04 billion of adjusted net revenue.", "5.04"
    )
    headline = (
        "Acme Reports Record Net Revenue of $1.4 Billion and Raises Full-Year Guidance"
    )
    assert _why(REVENUE, headline, "1.4") is None
    assert (
        _why(REVENUE, "Revenue was $3.0 billion, ahead of our outlook.", "3.0") is None
    )


def test_trailing_and_run_rate_figures_belong_to_no_period():
    ttm = (
        "Free cash flow was an outflow of $42.4 billion for the trailing twelve months."
    )
    assert "trailing twelve months" in _why(FCF, ttm, "42.4")
    rate = "AWS reached a $184 billion annualized revenue run rate."
    assert "not a period" in _why(REVENUE, rate, "184")
    # Far from the number, or another clause, it says nothing.
    near = "Revenue was $2.0 billion, and our run rate business keeps growing nicely."
    assert _why(REVENUE, near, "2.0") is None
    # A balance is judged on the last twelve months only.
    users = (
        "Alexa for Shopping was used by 400 million customers in the last 12 months."
    )
    assert "last 12 months" in _why(CUSTOMERS, users, "400", scale="millions")


def test_the_stated_basis_must_be_the_kpis():
    quote = (
        "•Diluted earnings per share was $4.92 and increased 32% on a GAAP basis, and "
        "was $4.89 and increased 18% on a non-GAAP basis"
    )
    assert "GAAP figure for a non-GAAP KPI" in _why(
        NG_EPS, quote, "4.92", scale="units"
    )
    assert _why(NG_EPS, quote, "4.89", scale="units") is None
    adjusted = "Adjusted net revenue increased 44% year-over-year to $1.4 billion."
    assert "non-GAAP figure for a GAAP KPI" in _why(REVENUE, adjusted, "1.4")
    # A list naming the basis of other items says nothing about this one.
    listed = (
        "Guidance of $6.4 billion adjusted net revenue, $1.28 billion of net income."
    )
    net_income = llm.KpiSpec(
        "net_income", "Net Income", "usd", "flow", pattern=r"net income"
    )
    assert _why(net_income, listed, "1.28", kind="guidance") is None


NG_OI = llm.KpiSpec(
    "non_gaap_operating_income",
    "Non-GAAP Operating Income",
    "usd",
    "flow",
    pattern=r"non-gaap.{0,120}operating income|operating income.{0,200}non-gaap",
)
OI = llm.KpiSpec(
    "operating_income", "Operating Income", "usd", "flow", "operating income"
)
DILUTED_NG_EPS = llm.KpiSpec(
    "non_gaap_eps_diluted",
    "Non-GAAP Diluted EPS",
    "usd_per_share",
    "rate",
    pattern=r"adjusted (diluted )?eps|non-gaap.{0,200}per share",
)
USERS = llm.KpiSpec(
    "gemini_app_monthly_active_users",
    "Gemini App Monthly Active Users",
    "count",
    "average",
    pattern="gemini",
)


def test_the_basis_is_the_numbers_own_phrase():
    quote = (
        "•GAAP operating income of $16.0 billion for the third quarter; "
        "Non-GAAP operating income of $20.1 billion for the third quarter"
    )
    assert _why(NG_OI, quote, "20.1") is None
    assert "a GAAP figure" in _why(NG_OI, quote, "16.0")


def test_a_plain_measure_beside_its_adjusted_twin_is_gaap():
    quote = (
        "•Reaffirmed guidance for full-year 2026, including Diluted EPS range of "
        "$16.00 to $16.50 and Adjusted Diluted EPS range of $16.50 to $17.00."
    )
    kw = dict(scale="units", kind="guidance")
    assert "a GAAP figure" in _why(DILUTED_NG_EPS, quote, "16.00", **kw)
    assert _why(DILUTED_NG_EPS, quote, "16.50", **kw) is None


def test_a_label_after_the_number_names_it():
    quote = "Profitability $0.7B GAAP operating income $1.7B non-GAAP operating income"
    assert _why(NG_OI, quote, "1.7") is None
    assert "a GAAP figure" in _why(NG_OI, quote, "0.7")


def test_a_number_in_another_kpis_phrase_is_that_kpis():
    quote = (
        "We delivered non-GAAP operating income growth of 92% year-over-year, as "
        "consolidated revenue grew 86% to $29.6 billion."
    )
    fact = _fact(quote, "29.6")
    assert "the number is Revenue" in problem(fact, NG_OI, "Acme", [NG_OI, REVENUE])
    quote = (
        "Cash from operations less capex resulted in $13.7 billion of free cash flow"
    )
    fact = _fact(quote, "13.7")
    assert "Free Cash Flow" in problem(fact, REVENUE, "Acme", [REVENUE, FCF])


def test_a_twins_name_is_left_to_the_basis_check():
    quote = (
        "On a non-GAAP basis, gross margin was 56%, operating income was $3.9 billion."
    )
    assert problem(_fact(quote, "3.9"), NG_OI, "Acme", [NG_OI, OI]) is None


def _period_fact(quote, value, quarter=3, half=None):
    return llm.Proposal(
        "x",
        "actual",
        2026,
        quarter,
        half,
        Decimal(value),
        None,
        None,
        "billions",
        quote,
    )


def test_a_year_to_date_figure_is_no_quarter():
    nine = "Free cash flow for the nine months ended October 31, 2026 was $6.8 billion"
    assert "nine-month" in problem(_period_fact(nine, "6.8"), FCF, "Acme")
    assert "nine-month" in problem(_period_fact(nine, "6.8", None, 1), FCF, "Acme")
    ytd = "•Year-to-date, operating cash flow was $2.4 billion and free cash flow was $2.2 billion"
    assert "year-to-date" in problem(_period_fact(ytd, "2.2"), FCF, "Acme")
    later = "Year-to-date free cash flow was $5.1 billion; for the third quarter it was $2.2 billion"
    assert problem(_period_fact(later, "2.2"), FCF, "Acme") is None


def test_a_count_of_another_noun_is_not_the_kpi():
    quote = "Customers had issued 3.8 billion Mastercard and Maestro-branded cards."
    assert "counts" in _why(CUSTOMERS, quote, "3.8")
    assert (
        _why(
            USERS,
            "The Gemini app has over 650 million monthly active users.",
            "650",
            scale="millions",
        )
        is None
    )


def test_a_record_or_a_ticker_leaves_the_whole():
    quote = "Our fiscal 2026 had all-time record revenue of $479 billion."
    assert _why(REVENUE, quote, "479") is None
    assert (
        _why(
            REVENUE,
            "•MCO revenue of $2.0 billion increased 1%.",
            "2.0",
            company="Moody's MCO",
        )
        is None
    )
    assert "a part" in _why(
        REVENUE, "Data processing revenue rose 16% to $6.2 billion.", "6.2"
    )


def _in_text(spec, text, quote, value, kpi_kind="actual", others=()):
    from filings.kpis.clauses import setting

    fact = _fact(quote, value, kind=kpi_kind)
    return problem(fact, spec, "Acme Inc.", others, setting(text, quote))


def test_a_bullet_under_a_segment_heading_is_a_part():
    text = (
        "Financial Highlights for the Second Quarter 2023 (continued) Mobility "
        "•Gross Bookings of $16.7 billion: Mobility Gross Bookings grew 28% YoY. "
        "•Revenue of $4.9 billion, up 38% YoY and 13% QoQ."
    )
    quote = "•Revenue of $4.9 billion, up 38% YoY and 13% QoQ."
    assert 'heading "Mobility"' in _in_text(REVENUE, text, quote, "4.9")


def test_a_colon_that_names_the_part_makes_it_one():
    quote = "•Revenue of $4.9 billion: Mobility Revenue grew 38% YoY and 13% QoQ."
    assert "Mobility" in _why(REVENUE, quote, "4.9")


def test_a_bullets_basis_holds_for_its_later_sentences():
    text = (
        "• On a non-GAAP basis, operating income was $103 million compared to "
        "operating income of $26 million a year ago. Net income was $88 million "
        "compared to net loss of $8 million a year ago."
    )
    quote = "Net income was $88 million compared to net loss of $8 million a year ago."
    net_income = llm.KpiSpec(
        "net_income", "Net Income", "usd", "flow", pattern="net (income|loss)"
    )
    assert "non-GAAP figure" in _in_text(net_income, text, quote, "88")


def test_a_non_gaap_section_names_its_sentences():
    text = (
        "Cash rose. Third Quarter Fiscal Year 2010 Non-GAAP Results Gross margin "
        "was $280 million. Net income was $152 million, or $0.61 per diluted share."
    )
    ng_net = llm.KpiSpec(
        "non_gaap_net_income",
        "Non-GAAP Net Income",
        "usd",
        "flow",
        pattern=r"non-gaap.{0,160}net (income|loss)",
    )
    sentence = "Net income was $152 million, or $0.61 per diluted share."
    assert llm.names_kpi(ng_net, sentence, llm.section_basis(text, text.find(sentence)))
    assert not llm.names_kpi(ng_net, sentence, "")


def test_a_basis_printed_after_the_number_is_its_own():
    quote = "•Revenue was $20.5 billion GAAP, and $22.1 billion non-GAAP"
    assert _why(REVENUE, quote, "20.5") is None
    assert "non-GAAP figure" in _why(REVENUE, quote, "22.1")


def test_nine_months_after_the_number_is_no_quarter():
    quote = (
        "Global ratings revenue was $1,407.3 million for the first nine months of 2007"
    )
    assert "nine-month" in problem(_period_fact(quote, "1407.3"), REVENUE, "Acme")


def test_a_name_filed_without_its_apostrophe_still_counts():
    quote = "Moody's revenue for the third quarter of 2007 was $525.0 million."
    assert _why(REVENUE, quote, "525.0", company="MOODYS CORP /DE/") is None


def test_a_change_is_not_the_level():
    quote = "Our Google Search & other revenues increased $12,819 million from 2018 to 2019."
    assert "a change" in _why(REVENUE, quote, "12819", scale="millions")
    assert _why(REVENUE, "Revenue grew 13% to $12.1 billion.", "12.1") is None


def test_a_years_figure_is_not_a_quarters():
    quote = "During the year ended December 31, 2019, we spent $23.5 billion on capex."
    assert "full-year" in problem(_period_fact(quote, "23.5", 4), REVENUE, "Acme")
    assert problem(_period_fact(quote, "23.5", None), REVENUE, "Acme") is None


def test_a_bullet_under_a_year_heading_is_the_years():
    from filings.kpis.clauses import Setting, year_as_quarter

    quote = "• Net income of $491 million, EPS $0.66, operating income $368 million"
    fact = _fact(quote, "491", "millions")
    assert year_as_quarter(fact, REVENUE, Setting(heading="Annual Results"))
    assert (
        year_as_quarter(fact, REVENUE, Setting(heading="Fourth Quarter Results"))
        is None
    )
    assert (
        year_as_quarter(
            fact, REVENUE, Setting(heading="Fourth Quarter and Annual Results")
        )
        is None
    )
    assert year_as_quarter(fact, REVENUE) is None


def test_past_a_run_of_bullets_a_title_is_not_a_heading():
    from filings.kpis.clauses import setting

    title = (
        "Broadcom Inc. Announces Third Quarter Fiscal Year 2026 Financial Results and "
        "Quarterly Dividend •Revenue of $29.6 billion for the third quarter, up 86 "
        "percent from the prior year period •GAAP operating income of $16.0 billion "
        "for the third quarter"
    )
    assert (
        setting(
            title, "•GAAP operating income of $16.0 billion for the third quarter"
        ).heading
        == ""
    )
    section = (
        "Reconciliations are on our website. 2011 Annual Results • AMD revenue $6.57 "
        "billion, flat year-over-year • Net income of $491 million, EPS $0.66"
    )
    assert (
        setting(section, "• Net income of $491 million, EPS $0.66").heading
        == "Annual Results"
    )
