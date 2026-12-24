"""What a sentence's own words rule out about a proposed figure."""

from dataclasses import replace
from datetime import date
from decimal import Decimal

from filings.kpis import clauses, llm
from filings.kpis.clauses import line_title, problem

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


def test_a_forward_word_beside_a_result_drops_nothing():
    # Whether a number is a forecast is the model's call and the verifier's
    # (its ``timing``); a forward word in the sentence decides nothing.
    headline = (
        "Acme Reports Record Net Revenue of $1.4 Billion and Raises Full-Year Guidance"
    )
    assert _why(REVENUE, headline, "1.4") is None
    assert (
        _why(REVENUE, "Revenue was $3.0 billion, ahead of our outlook.", "3.0") is None
    )


def test_the_range_an_update_replaces_is_an_earlier_forecast():
    for quote, value in [
        (
            "Revenue is expected to be higher than the prior guidance range of "
            "$17.50 to $17.75 billion.",
            "17.50",
        ),
        ("Revenue of $9.2 billion, compared to prior guidance of ~$8.5 billion", "8.5"),
        (
            "Revenue of $9.2 billion, up from our previous outlook of $8.5 billion",
            "8.5",
        ),
    ]:
        assert "an earlier forecast" in _why(
            REVENUE, quote, value, kind="guidance"
        ), quote
    # The new figure beside it is the forecast.
    assert (
        _why(
            REVENUE,
            "Revenue of $9.2 billion, compared to prior guidance of ~$8.5 billion",
            "9.2",
            kind="guidance",
        )
        is None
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


CARDS = llm.KpiSpec(
    "cards",
    "Zentra and Orbix-branded Cards",
    "count",
    "stock",
    pattern=r"branded cards|network cards",
)
CUSTOMERS = llm.KpiSpec(
    "customer_count", "Customers", "count", "stock", pattern=r"customers?\b"
)


def test_a_measure_named_right_after_the_number_is_its_label():
    # The words before the number name another KPI, the words after it
    # name this one: "customers had issued 2.4 billion ... branded cards".
    quote = (
        "As of March 31, 2031, the company's customers had issued 2.4 billion "
        "Zentra and Orbix-branded cards."
    )
    fact = _fact(quote, "2.4")
    assert problem(fact, CARDS, "Zentra", [CARDS, CUSTOMERS]) is None
    # Nothing after the number names cards: the customers' figure stays theirs.
    quote = "The company's customers grew to 2.4 billion in the quarter."
    fact = _fact(quote, "2.4")
    assert "the number is Customers" in problem(
        fact, CARDS, "Zentra", [CARDS, CUSTOMERS]
    )
    # A change joined to its line by "in" is not labelled by the line.
    capex = llm.KpiSpec(
        "capital_expenditures",
        "Capital Expenditures",
        "usd",
        "flow",
        pattern=r"capital expenditures",
    )
    fcf = llm.KpiSpec(
        "free_cash_flow", "Free Cash Flow", "usd", "flow", pattern=r"free cash flow"
    )
    quote = (
        "The decrease in free cash flow was due to an increase of $1.2 billion in "
        "capital expenditures."
    )
    fact = _fact(quote, "1.2")
    assert problem(fact, capex, "Zentra", [capex, fcf]) is not None


PAID = llm.KpiSpec(
    "paid_memberships",
    "Paid Memberships",
    "count",
    "stock",
    pattern=r"paid (memberships|members)|million paid",
)
TOTAL = llm.KpiSpec(
    "total_memberships",
    "Total Streaming Memberships",
    "count",
    "stock",
    pattern=r"total (memberships|members)|global membership|million total",
)
TOTAL_ADDS = llm.KpiSpec(
    "total_net_additions",
    "Total Net Additions",
    "count",
    "flow",
    pattern=r"global net add|net add",
)


def test_the_word_printed_on_a_number_tells_two_kpis_apart():
    quote = (
        "Revenue increased 36% year over year and global membership surpassing "
        "130 million paid and 137 million total."
    )
    both = [PAID, TOTAL]
    assert problem(_fact(quote, "130", scale="millions"), PAID, "Acme", both) is None
    assert problem(_fact(quote, "137", scale="millions"), TOTAL, "Acme", both) is None


def test_members_count_memberships():
    quote = "Fellow Shareholders, We ended 2013 with over 44 million members."
    assert _why(TOTAL, quote, "44", scale="millions") is None


def test_a_hyphenated_verb_is_not_a_part():
    quote = (
        "This Q2, we over-forecasted global net additions which amounted to 5.2m "
        "vs. a forecast of 6.2m."
    )
    assert _why(TOTAL_ADDS, quote, "5.2", scale="millions") is None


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


def test_a_short_heading_on_its_own_line_after_a_table_is_a_heading():
    from filings.kpis.clauses import setting

    # The segment's table ends in "(15.8%)", its heading "Zentra Club U.S." on
    # its own line ends in an abbreviation's period, and its bullets follow.
    text = (
        "Operating income $0.5 $0.7 $(0.1) (15.8%)\n"
        "Zentra Club U.S.\n"
        "•Comp sales driven by transactions and unit volumes\n"
        "•eCommerce sales up 31% with strong growth in pickup & delivery\n"
    )
    quote = "•eCommerce sales up 31% with strong growth in pickup & delivery"
    assert setting(text, quote).heading == "Zentra Club U.S."
    # A filing's page link on its own line names no part.
    text = (
        "Operating income $0.5 $0.7 $(0.1) (15.8%)\n"
        "Table of Contents\n"
        "•Revenues were $12.3 billion, an increase of 23%\n"
    )
    quote = "•Revenues were $12.3 billion, an increase of 23%"
    assert _in_text(REVENUE, text, quote, "12.3") is None


def test_a_segments_abbreviation_before_the_line_makes_it_a_part():
    # "(RD&A)" right before the line is the segment's short name.
    quote = "Research, Data and Analytics (RD&A) revenue was $454 million, up 12%."
    assert "a part" in _why(REVENUE, quote, "454")
    # A footnote marker in parentheses names nothing.
    quote = "Total (1) revenue was $454 million, up 12%."
    assert _why(REVENUE, quote, "454") is None
    quote = "Net (GAAP) revenue was $454 million, up 12%."
    assert _why(REVENUE, quote, "454") is None
    quote = "Acme Inc. (ACM) revenue was $454 million, up 12%."
    assert _why(REVENUE, quote, "454") is None
    # A segment named with the company's name is still a segment.
    quote = "Acme Investors Service (AIS) revenue was $454 million, up 12%."
    assert "a part" in _why(REVENUE, quote, "454")


def test_a_rate_per_week_is_not_the_periods_count():
    production = llm.KpiSpec(
        "vehicle_production",
        "Vehicle Production",
        "count",
        "flow",
        pattern=r"production",
    )
    quote = "Production is now at almost 700 vehicles per week, up 15% from the start."
    assert "not a period" in _why(production, quote, "700")
    quote = "Production in the quarter was 7,100 vehicles."
    assert _why(production, quote, "7100") is None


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
    # However long the bullet: its fourth sentence, 600 characters in.
    filler = "The increase was primarily due to higher segment revenue. " * 8
    long = text.replace(" Net income", f" {filler}Net income")
    assert "non-GAAP figure" in _in_text(net_income, long, quote, "88")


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


def test_a_variant_named_apart_in_the_sentence_keeps_its_figure():
    usd = llm.KpiSpec(
        "revenue_usd",
        "Revenue (US$)",
        "usd",
        "flow",
        pattern=r"in us dollars|revenue.{0,60}\bus\$|\bus\$.{0,40}revenue",
    )
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern=r"revenues?")
    quote = "In US dollars, third quarter revenue was $12.40 billion."
    assert problem(_fact(quote, "12.40"), usd, "Acme", [usd, revenue]) is None
    # A mention of the variant that holds the other's name names that one:
    # total revenue's figure is not advertising revenue's.
    ads = llm.KpiSpec(
        "advertising_revenue",
        "Advertising Revenue",
        "usd",
        "flow",
        pattern=r"advertising revenue",
    )
    quote = "Advertising revenue rose, and total revenue was $12.40 billion."
    assert problem(_fact(quote, "12.40"), ads, "Acme", [ads, revenue])


def test_a_date_does_not_cut_off_the_basis_named_with_the_kpi():
    # The basis set off after the KPI's name holds across the period's date.
    quote = (
        "Payments volume growth, on a constant dollar basis, for the three months "
        "ended March 31, 2031, was 11% over the prior year."
    )
    volume = llm.KpiSpec(
        "organic_payments_volume_growth",
        "Payments Volume Growth (Constant Dollar)",
        "percent",
        "rate",
        pattern=r"payments volume",
    )
    fact = _fact(quote, "11", "units")
    assert problem(fact, volume, "Acme", [volume]) is None


def test_only_a_month_makes_a_number_a_date():
    from filings.kpis.clauses import _is_date

    quote = "for the quarter ended March 31, 2015, was 11%"
    assert _is_date(quote, quote.index("31"), quote.index("31") + 2)
    assert _is_date(quote, quote.index("2015"), quote.index("2015") + 4)
    # "market" and "decline" are no months.
    quote = "its market 25% share and a decline 12% in volume"
    assert not _is_date(quote, quote.index("25"), quote.index("25") + 2)
    assert not _is_date(quote, quote.index("12"), quote.index("12") + 2)


def test_a_basis_in_a_closed_parenthesis_is_its_own_figures():
    growth = llm.KpiSpec(
        "azure_revenue_growth",
        "Azure Revenue Growth",
        "percent",
        "rate",
        pattern=r"azure",
    )
    quote = (
        "Server revenue increased 30% (up 32% in constant currency) driven by "
        "Azure revenue growth of 62%."
    )
    assert _why(growth, quote, "62") is None
    organic = llm.KpiSpec(
        "organic_revenue_growth",
        "Organic Revenue Growth",
        "percent",
        "rate",
        pattern=r"revenue",
    )
    quote = "Revenue (in constant currency) increased 8% from the prior year."
    assert _why(organic, quote, "8") is None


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


def test_a_short_name_after_a_tables_last_figure_is_a_heading():
    from filings.kpis.clauses import setting

    # A PDF's text runs the segment's table, its name and its bullets into
    # one line: past the first bullet, the name is still the heading.
    text = (
        "Operating income $1.4 $1.2 $0.2 16.6% Operating income (cc)1 $1.3 $1.2 "
        "$0.1 5.7% Zentra Overseas • Growth in net sales (cc) across markets "
        "◦ Transaction counts up • eCommerce sales up 19%, led by pickup"
    )
    assert setting(text, "• eCommerce sales up 19%, led by pickup").heading == (
        "Zentra Overseas"
    )
    # After a year, a date or a single figure it is a title's tail.
    for title in (
        "Zentra Reports Results for the Quarter Ended December 31, 2025 Financial "
        "Highlights •Revenue of $29.6 billion, up 8 percent •GAAP operating "
        "income of $16.0 billion",
        "Zentra Reports Q3 2026 Results •Revenue of $29.6 billion, up 8 percent "
        "•GAAP operating income of $16.0 billion",
        "Zentra Reports Fourth Quarter Results and Authorizes New $5.0 Billion "
        "Share Repurchase Program •Revenue of $29.6 billion, up 8 percent "
        "•GAAP operating income of $16.0 billion",
    ):
        assert setting(title, "•GAAP operating income of $16.0 billion").heading == ""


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


NET_INCOME = llm.KpiSpec(
    "net_income", "Net Income", "usd", "flow", pattern=r"net (income|loss)"
)
MARGIN = llm.KpiSpec(
    "operating_margin",
    "Operating Margin",
    "percent",
    "rate",
    pattern=r"operating (profit )?margin",
)
HEADCOUNT = llm.KpiSpec(
    "employees", "Employees", "count", "stock", pattern=r"employees|headcount"
)
HOURS = llm.KpiSpec("hours_viewed", "Hours Viewed", "count", "flow", pattern="hours")


def test_a_currency_after_the_mention_is_no_part():
    quote = "• Q2 2011 net income of EUR 432 million, or 28.3 percent of net sales."
    assert _why(NET_INCOME, quote, "432", scale="millions") is None
    tsmc = "TSMC today announced consolidated revenue of NT$546.73 billion."
    assert _why(REVENUE, tsmc, "546.73") is None
    hours = (
        "Our 29 million members enjoyed over 3 billion hours of TV shows and movies."
    )
    assert _why(HOURS, hours, "3") is None


def test_a_legal_name_is_the_whole_company():
    quote = (
        "Moody’s Corporation revenue for the full-year 2008 totaled $1,755.4 million."
    )
    fact = _period_fact(quote, "1755.4", None)
    assert problem(replace(fact, scale="millions"), REVENUE, "MOODYS CORP /DE/") is None


def test_a_closed_parenthesis_qualifies_its_own_figure():
    quote = (
        "Our full-time employee headcount was 53,546 (including 12,433 headcount from "
        "Motorola Mobile) at September 30, 2012, and 46,421 at September 30, 2013."
    )
    assert _why(HEADCOUNT, quote, "46421", scale="units") is None


def test_a_result_compared_with_a_forecast_is_a_result():
    expected = (
        "In Q3, as expected, negative free cash flow of $20 million trailed net income."
    )
    assert _why(FCF, expected, "-20", scale="millions") is None
    met = (
        "While this was lower than our forecast of $475m, we manage by our full year "
        "operating margin target, which we met (13% in FY19 vs. 10% in FY18)."
    )
    fact = replace(_period_fact(met, "13", None), scale="units")
    assert problem(fact, MARGIN, "Acme") is None
    compared = (
        "We project an operating margin of 33.2% compared with 28.2% in the year "
        "ago quarter."
    )
    fact = replace(_period_fact(compared, "28.2", 1), scale="units")
    assert problem(fact, MARGIN, "Acme") is None


def test_a_list_with_respectively_is_read_by_position():
    quote = (
        "Operating income, net income and diluted earnings per share for the quarter "
        "were $8.17 billion, $6.63 billion and $0.77 per share, respectively."
    )
    fact = _fact(quote, "8.17")
    assert problem(fact, OI, "Acme", [OI, NET_INCOME]) is None


def test_a_quoted_label_after_the_number_names_it():
    quote = (
        "The corresponding non-GAAP measures for the quarter are $11.8 billion of "
        "“Adjusted Sales” and $2.3 billion of “Adjusted Net Income.”"
    )
    ng_net = llm.KpiSpec(
        "non_gaap_net_income",
        "Non-GAAP Net Income",
        "usd",
        "flow",
        pattern=r"non-gaap.{0,160}net (income|loss)|adjusted net (income|loss)",
    )
    fact = _fact(quote, "2.3")
    assert problem(fact, ng_net, "Acme", [ng_net, REVENUE]) is None


def test_the_mention_leading_to_the_number_sets_its_basis():
    quote = (
        "The Company’s second-quarter reported operating profit margin increased by "
        "40 basis points to 41.3%, and adjusted operating profit margin increased 70 "
        "basis points to 51.4%."
    )
    assert _why(MARGIN, quote, "41.3", scale="units") is None
    assert "non-GAAP figure" in _why(MARGIN, quote, "51.4", scale="units")


def test_a_heading_of_statement_lines_is_no_part():
    text = "Guidance follows. OPERATING EXPENSES AND MARGIN •Acme operating margin was 44.8%."
    quote = "•Acme operating margin was 44.8%."
    assert _in_text(MARGIN, text, quote, "44.8") is None


def test_weeks_that_are_not_a_half_make_a_year_to_date():
    quote = (
        "Net sales for the first 36 weeks increased 17.7 percent, to $130.61 billion."
    )
    assert "nine-month" in problem(
        _period_fact(quote, "130.61", None, 1), REVENUE, "Acme"
    )


def test_a_half_must_be_named_in_the_document():
    from filings.kpis.clauses import half_not_stated

    quote = "• Total revenue grew 44% year-over-year to $1.1 billion"
    fact = _period_fact(quote, "1.1", None, 1)
    assert half_not_stated(fact, f"Third quarter results. {quote}")
    assert half_not_stated(fact, f"Results for the first half of 2021. {quote}") is None
    assert half_not_stated(_period_fact(quote, "1.1"), quote) is None


def test_the_kpi_restated_another_way_is_not_the_kpi():
    quote = (
        "(1)Total constant currency revenues of $101.2 billion for the three "
        "months ended September 30, 2025 increased $13.0 billion compared to "
        "$88.3 billion in revenues, excluding hedging effect, for the three "
        "months ended September 30, 2024."
    )
    assert "restated" in _why(REVENUE, quote, "101.2")
    assert "restated" in _why(REVENUE, quote, "88.3")
    # The currency qualifies the growth, not the amount.
    assert not _why(
        REVENUE,
        "Revenue was $10.1 billion, up 12% year over year, or 14% in constant currency.",
        "10.1",
    )


TRIPS = llm.KpiSpec("trips", "Trips", "count", "flow", pattern=r"\btrips\b")
NG_GROSS_MARGIN = llm.KpiSpec(
    "non_gaap_gross_margin",
    "Non-GAAP Gross Margin",
    "percent",
    "rate",
    pattern=r"non-gaap.{0,40}gross margins?",
)


def test_a_platform_heading_is_the_whole_company():
    text = "Platform •Trips of 2.3 billion: Trips on our platform grew 22% YoY."
    quote = "•Trips of 2.3 billion: Trips on our platform grew 22% YoY."
    assert _in_text(TRIPS, text, quote, "2.3") is None


def _percent_in_text(spec, text, quote, value, others=()):
    from filings.kpis.clauses import setting

    fact = replace(_fact(quote, value), scale="units")
    return problem(fact, spec, "Acme Inc.", others, setting(text, quote))


def test_a_sentence_that_names_its_basis_is_not_its_sections():
    heading = "Fiscal Year 2018 GAAP Results Net revenue was $20.8 billion. "
    own = "Non-GAAP gross margin was $13,931 million, or 66.8 percent of net revenue."
    plain = "Gross margin was $13,931 million, or 66.8 percent of net revenue."
    assert _percent_in_text(NG_GROSS_MARGIN, heading + own, own, "66.8") is None
    assert "GAAP figure" in _percent_in_text(
        NG_GROSS_MARGIN, heading + plain, plain, "66.8"
    )


def test_what_a_percentage_is_of_is_its_base_not_its_measure():
    quote = "Gross margin from continuing operations was $3,725 million, or 68.4 percent of net revenue."
    assert _percent_in_text(NG_GROSS_MARGIN, quote, quote, "68.4", [REVENUE]) is None
    # A figure in dollars "of" another measure is still that measure's.
    dollars = _fact("resulted in $13.7 billion of free cash flow", "13.7")
    assert "Free Cash Flow" in problem(dollars, REVENUE, "Acme Inc.", [FCF])


def test_a_later_results_heading_ends_a_basis_section():
    text = (
        "Fourth Quarter Fiscal Year 2018 Non-GAAP Results\nOperations\n"
        "Operating income was $2,862 million, or 52.5 percent of net revenue.\n"
        "Fiscal Year 2018 Financial Results From Continuing Operations\n"
        "Operating income was $5,135 million compared with $2,383 million."
    )
    # A sub-heading inside the section keeps its basis.
    assert llm.section_basis(text, text.find("Operating income was $2,862")) == (
        "non-gaap"
    )
    assert llm.section_basis(text, text.find("Operating income was $5,135")) == ""


def test_a_plain_margin_under_a_non_gaap_heading_is_non_gaap():
    text = (
        "Fourth Quarter Non-GAAP Results\nOperations\n"
        "Operating income was $2,862 million, or 52.5 percent of net revenue."
    )
    quote = "Operating income was $2,862 million, or 52.5 percent of net revenue."
    margin = llm.KpiSpec(
        "operating_margin",
        "Operating Margin",
        "percent",
        "rate",
        pattern="operating (?:income|margin)",
    )
    fact = _fact(quote, "52.5", scale="units")
    from filings.kpis.clauses import setting

    assert "non-GAAP figure" in problem(
        fact, margin, "Acme Inc.", (), setting(text, quote)
    )
    # Revenue there is mostly the same on both bases.
    revenue_quote = "Net revenue was $5,444 million."
    text = f"Fourth Quarter Non-GAAP Results\nOperations\n{revenue_quote}"
    assert _in_text(REVENUE, text, revenue_quote, "5444") is None
    # Its growth is held to GAAP: Broadcom's non-GAAP net revenue adds back
    # acquired deferred revenue (issue 66).
    growth = llm.KpiSpec(
        "revenue_growth",
        "Revenue Growth",
        "percent",
        "rate",
        pattern="revenue",
    )
    growth_quote = (
        "Net revenue from continuing operations was $3,562 million, an increase "
        "of 117 percent from $1,645 million in the same quarter last year."
    )
    text = (
        "Second Quarter Fiscal Year 2016 Non-GAAP Results From Continuing "
        f"Operations\n{growth_quote}"
    )
    assert "non-GAAP figure" in _in_text(growth, text, growth_quote, "117")


def test_a_sentence_that_opens_on_its_basis_states_it():
    income = llm.KpiSpec(
        "operating_income",
        "Operating Income",
        "usd",
        "flow",
        pattern="operating (?:income|loss)",
    )
    quote = (
        "• On a GAAP basis, operating income was $82 million compared to an "
        "operating loss of $3 million a year ago."
    )
    text = f"Q4 Non-GAAP Results\n{quote}"
    assert _in_text(income, text, quote, "82") is None
    ng_income = replace(
        income, kpi="non_gaap_operating_income", label="Non-GAAP Operating Income"
    )
    assert "GAAP figure" in _why(ng_income, quote, "82", scale="millions")


def test_a_narrower_kpi_named_on_the_number_wins():
    mau = llm.KpiSpec(
        "monthly_active_users",
        "Monthly Active Users",
        "count",
        "average",
        pattern=r"monthly active|\bMAUs?\b",
    )
    mapc = llm.KpiSpec(
        "monthly_active_platform_consumers",
        "Monthly Active Platform Consumers",
        "count",
        "average",
        pattern=r"\bMAPCs?\b|monthly active platform consumers",
    )
    quote = (
        "•Monthly Active Platform Consumers (“MAPCs”) reached 137 million: MAPCs "
        "grew 12% YoY."
    )
    fact = _fact(quote, "137", scale="millions")
    assert "Monthly Active Platform Consumers" in problem(fact, mau, "Uber", [mapc])
    assert problem(replace(fact, kpi=mapc.kpi), mapc, "Uber", [mau]) is None
    # A KPI of another unit is never a narrower name: EPS beside net income.
    eps = llm.KpiSpec(
        "non_gaap_eps_diluted",
        "Non-GAAP Diluted EPS",
        "usd_per_share",
        "rate",
        pattern=r"non-gaap net income per share",
    )
    net = llm.KpiSpec(
        "non_gaap_net_income",
        "Non-GAAP Net Income",
        "usd",
        "flow",
        pattern=r"non-gaap net income",
    )
    quote = (
        "Non-GAAP net income per share was $1.10, and non-GAAP net income $400 million."
    )
    assert problem(_fact(quote, "400", scale="millions"), net, "Acme", [eps]) is None


def test_a_label_after_a_range_names_it():
    quote = (
        "We are affirming our full year 2019 guidance of $7.30 to $7.55 for "
        "diluted EPS and $7.85 to $8.10 for adjusted diluted EPS."
    )
    adjusted = replace(
        _fact(quote, "7.85", scale="units", kind="guidance"),
        value=None,
        low=Decimal("7.85"),
        high=Decimal("8.10"),
    )
    assert problem(adjusted, NG_EPS, "Acme Inc.") is None
    plain = replace(adjusted, low=Decimal("7.30"), high=Decimal("7.55"))
    assert "a GAAP figure" in problem(plain, NG_EPS, "Acme Inc.")


GROWTH = llm.KpiSpec(
    "revenue_growth",
    "Revenue Growth",
    "percent",
    "rate",
    pattern=r"(revenues?|net sales|\bsales\b)[^.;]{0,120}?\b(grow|grew|growth|increas)",
)
ORGANIC = llm.KpiSpec(
    "organic_revenue_growth",
    "Organic Revenue Growth",
    "percent",
    "rate",
    pattern=r"(organic|constant[- ]currency|f/?x[- ]neutral)[^.;]{0,80}?(revenues?|sales)"
    r"|(revenues?|sales)[^.;]{0,160}?(organic|constant[- ]currency|f/?x[- ]neutral)",
)


def test_reported_and_constant_currency_growth_are_told_apart():
    quote = (
        "For Q3, we expect revenue growth of 12% (or 11% F/X neutral) driven by "
        "growth in memberships."
    )
    for spec, value, ok in [
        (GROWTH, "12", True),
        (GROWTH, "11", False),
        (ORGANIC, "11", True),
        (ORGANIC, "12", False),
    ]:
        why = _why(spec, quote, value, scale="units", kind="guidance")
        assert (why is None) == ok, (spec.kpi, value, why)
    both = "Net revenue of $9.8 billion, an increase of 14%, as reported and on a currency-neutral basis"
    assert _why(GROWTH, both, "14", scale="units") is None
    assert _why(ORGANIC, both, "14", scale="units") is None
    opening = "In constant currency, revenue grew 8% year over year."
    assert _why(ORGANIC, opening, "8", scale="units") is None
    assert "constant-currency" in _why(GROWTH, opening, "8", scale="units")


def test_a_rate_after_a_new_clause_is_the_next_numbers():
    quote = (
        "Revenues of $161.9 billion and revenue growth of 18% year over year, "
        "constant currency revenue growth of 20% year over year"
    )
    assert _why(GROWTH, quote, "18", scale="units") is None
    assert _why(ORGANIC, quote, "20", scale="units") is None
    assert _why(GROWTH, quote, "20", scale="units") is not None


def test_a_growth_rate_is_not_an_amounts_figure():
    quote = "Net revenue increased 14% to $9.8 billion."
    assert _why(GROWTH, quote, "14", scale="units") is None


def test_a_sequential_change_is_no_growth():
    assert "previous quarter" in _why(
        GROWTH,
        "AMD expects revenue to increase 3% sequentially, +/- 3%.",
        "3",
        scale="units",
        kind="guidance",
    )
    quote = "Revenue grew 13% QoQ but declined 16% YoY."
    assert _why(GROWTH, quote, "-16", scale="units") is None
    for quote, value in [
        ("Revenue grew 2 percent quarter-on-quarter to $1.0 billion.", "2"),
        (
            "Revenue was $1.07 billion, up 4.9 percent from $1.02 billion in the prior quarter.",
            "4.9",
        ),
        (
            "AMD expects revenue to increase 15 percent, plus or minus 3 percent, sequentially.",
            "15",
        ),
    ]:
        assert "previous quarter" in _why(GROWTH, quote, value, scale="units"), quote
    guided = "Revenue is expected to be down 3 to 5 percent from the first quarter."
    fact = replace(
        _fact(guided, "3", scale="units", kind="guidance"),
        value=None,
        low=Decimal(-5),
        high=Decimal(-3),
    )
    assert "previous quarter" in problem(fact, GROWTH, "Acme")
    # The same rate printed for both: one of the two is the year's.
    both = "Revenue of $1.61 billion, 2 percent sequential decrease and 2 percent increase year-over-year."
    assert _why(GROWTH, both, "2", scale="units") is None


def test_a_change_from_the_same_quarter_a_year_back_is_the_years():
    # The fact is a third quarter's: the third quarter of the year before is
    # a year back, the second quarter of this year the quarter before.
    quote = (
        "Third quarter sales increased by 73 percent from the third quarter of "
        "2025 and increased by three percent from the second quarter of 2026."
    )
    assert _why(GROWTH, quote, "73", scale="units") is None
    assert "previous quarter" in _why(GROWTH, quote, "3", scale="units")
    # Named without a year, the quarter is the one before.
    quote = "Sales increased 5 percent from the second quarter."
    assert "previous quarter" in _why(GROWTH, quote, "5", scale="units")
    for quote, value in [
        (
            "Net revenue of $1,098 million in the third quarter of 2026 increased "
            "20 percent compared to net revenue of $918 million in the second "
            "quarter of 2026.",
            "20",
        ),
        (
            "Net sales of $503 million increased 24 percent in the third quarter "
            "of 2026 compared to the second quarter of 2026.",
            "24",
        ),
    ]:
        assert "previous quarter" in _why(GROWTH, quote, value, scale="units"), quote
    for quote, value in [
        (
            "Net revenue of $1,226 million in the third quarter of 2026 increased "
            "13% compared to net revenue of $1,082 million in the third quarter "
            "of 2025.",
            "13",
        ),
        ("Revenue rose 10 percent compared to the third quarter of last year.", "10"),
    ]:
        assert _why(GROWTH, quote, value, scale="units") is None, quote


def test_currency_wordings_are_organic_and_a_month_is_no_quarter():
    organic = replace(
        GROWTH, kpi="organic_revenue_growth", label="Organic Revenue Growth"
    )
    for quote, value in [
        ("Adjusted for currency, net revenue increased 10% compared to 2011.", "10"),
        (
            "Net revenue was $4.6 billion, an increase of 2%, or 8% after adjusting for currency.",
            "8",
        ),
        (
            "Revenue grew 12% year over year, or 13% on a foreign exchange (F/X) neutral basis.",
            "13",
        ),
        (
            "Excluding currency2, total revenue was $131.7 billion, an increase of 2.9%.",
            "2.9",
        ),
    ]:
        assert _why(organic, quote, value, scale="units") is None, quote
        assert "organic" in _why(GROWTH, quote, value, scale="units"), quote
    month = (
        "For the four-week reporting month of February, ended March 4, 2018, the "
        "Company reported net sales of $10.21 billion."
    )
    assert "not a period" in _why(REVENUE, month, "10.21")
    quarter = (
        "For the four-week reporting month, sales rose; for the twelve-week quarter, "
        "net sales were $32.3 billion."
    )
    assert _why(REVENUE, quarter, "32.3") is None


def test_long_term_words_after_the_number_are_not_its_period():
    quote = (
        "We expect to invest about $200 billion in capital expenditures in 2026, and "
        "anticipate strong long-term return on invested capital."
    )
    capex = llm.KpiSpec(
        "capital_expenditures",
        "Capital Expenditures",
        "usd",
        "flow",
        pattern="capital expenditures",
    )
    assert _why(capex, quote, "200", kind="guidance") is None


def test_constant_dollar_and_excluding_currency_are_organic():
    for quote, value in [
        ("Net revenue increased 13% on a constant-dollar basis.", "13"),
        (
            "Excluding the unfavorable impact of foreign currency translation, "
            "revenue declined 18 percent.",
            "-18",
        ),
        (
            "Total constant currency revenues, which exclude the effect of hedging, "
            "increased 15% year over year.",
            "15",
        ),
    ]:
        assert _why(ORGANIC, quote, value, scale="units") is None, quote
        assert "constant-currency" in _why(GROWTH, quote, value, scale="units")
    nominal = "an increase of 12% nominally or 14% on a constant dollar basis"
    assert _why(GROWTH, nominal, "12", scale="units") is None
    assert _why(ORGANIC, nominal, "14", scale="units") is None


def test_organic_growth_is_no_rival_of_revenue_growth():
    quote = "On a constant currency basis, net revenue increased 9.5%."
    assert (
        problem(_fact(quote, "9.5", scale="units"), ORGANIC, "Acme", [GROWTH]) is None
    )


def test_an_opening_clause_sets_the_growth_basis():
    quote = (
        "Excluding currency, we forecast streaming ARPU and total revenue would "
        "rise 7% and 32%, respectively in Q2."
    )
    assert _why(ORGANIC, quote, "32", scale="units", kind="guidance") is None


def test_a_sequential_rate_after_and_is_the_next_numbers():
    quote = (
        "At the mid-point of the revenue range, this represents year-over-year "
        "growth of approximately 66% and sequential growth of approximately 5%."
    )
    assert _why(GROWTH, quote, "66", scale="units", kind="guidance") is None


def test_a_rate_printed_twice_is_the_kpis_on_either_print():
    quote = (
        "Revenue grew 10% YoY to $14.8 billion, and 10% on a constant currency basis."
    )
    assert _why(ORGANIC, quote, "10", scale="units") is None
    assert _why(GROWTH, quote, "10", scale="units") is None
    opening = (
        "Excluding the $0.9 billion unfavorable impact from year-over-year changes in "
        "foreign exchange rates throughout the quarter, net sales increased 13%."
    )
    assert _why(ORGANIC, opening, "13", scale="units") is None


def test_a_basis_printed_after_a_number_is_its_own():
    quote = (
        "Our total Q4 operating expenses were $89 million on a GAAP basis and "
        "$80 million on a non-GAAP basis."
    )
    ng_opex = llm.KpiSpec(
        "non_gaap_operating_expenses",
        "Non-GAAP Operating Expenses",
        "usd",
        "flow",
        pattern=r"operating expenses.{0,100}non-gaap",
    )
    assert _why(ng_opex, quote, "80", scale="millions") is None


def test_nine_months_is_no_half():
    from filings.kpis.clauses import half_not_stated

    quote = (
        "Adjusted for the above items, the effective tax rate was 24.6% and 24.2% "
        "for the three and nine months ended October 31, 2026."
    )
    fact = replace(
        _fact(quote, "24.2", scale="units"), fiscal_quarter=None, fiscal_half=1
    )
    assert "nine-month" in half_not_stated(fact, "first half of the year. " + quote)


def test_a_closing_all_clause_sets_every_figures_basis():
    quote = (
        "Net sales for FY27 are expected to grow 4.9% to 5.2% and adjusted "
        "operating income to grow 8.0% to 8.6%, all in constant currency."
    )
    fact = replace(
        _fact(quote, "4.9", scale="units", kind="guidance"),
        value=None,
        low=Decimal("4.9"),
        high=Decimal("5.2"),
    )
    assert problem(fact, ORGANIC, "Acme Inc.") is None
    assert "constant-currency" in problem(fact, GROWTH, "Acme Inc.")


def test_a_heading_run_into_the_sentence_names_no_part():
    ocf = llm.KpiSpec(
        "operating_cash_flow",
        "Operating Cash Flow",
        "usd",
        "flow",
        pattern=r"net cash (?:generated|provided) (?:by|from) operating activities",
    )
    quote = (
        "Cash Flow and Capital StructureNet cash generated by operating "
        "activities in Q2 was +$103 million vs. -$64 million in the prior year."
    )
    assert _why(ocf, quote, "103", scale="millions") is None
    assert (
        _why(REVENUE, "Cash Total revenue grew 65% YoY in Q4 to $17.7B.", "17.7")
        is None
    )


def test_a_sentence_after_run_in_column_headers_is_the_whole():
    retention = llm.KpiSpec(
        "net_revenue_retention",
        "Net Revenue Retention",
        "percent",
        "rate",
        pattern=r"net (dollar |revenue )?retention",
    )
    quote = (
        "Additional Metrics and Notes ($ MILLIONS) Long-Term RPO Total RPO "
        "Net dollar retention was 108% in Q4 2023."
    )
    assert _why(retention, quote, "108") is None
    # A capitalized name before a mention in lower case is still a part.
    assert _why(retention, "Government net dollar retention of 146%", "146")


def test_ending_names_the_balance_not_a_part():
    subscribers = llm.KpiSpec(
        "subscribers", "Subscribers", "count", "stock", pattern=r"subscribers"
    )
    fact = llm.Proposal(
        "subscribers",
        "guidance",
        2026,
        3,
        None,
        None,
        Decimal("10.4"),
        Decimal("10.6"),
        "millions",
        "• Ending subscribers of 10.4 million to 10.6 million",
    )
    assert problem(fact, subscribers, "Acme Inc.") is None


def test_better_than_expected_is_an_outcome():
    quote = (
        "Q2 was better-than-expected on membership growth, resulting in 9% "
        "revenue growth (13% constant currency)."
    )
    growth = llm.KpiSpec(
        "revenue_growth", "Revenue Growth", "percent", "rate", pattern=r"revenue growth"
    )
    assert _why(growth, quote, "9", scale="units") is None


def test_quarters_of_several_years_are_quarters():
    rate = llm.KpiSpec(
        "effective_tax_rate",
        "Effective Tax Rate",
        "percent",
        "rate",
        pattern=r"effective tax rates?",
    )
    fact = llm.Proposal(
        "effective_tax_rate",
        "actual",
        2011,
        4,
        None,
        Decimal(7),
        None,
        None,
        "units",
        "Our effective tax rates for the fourth quarters of fiscal years 2011 and "
        "2010 were approximately 7% and 25%, respectively.",
    )
    assert problem(fact, rate, "Acme Inc.") is None


def test_a_label_after_the_number_with_on_names_it():
    capex = llm.KpiSpec(
        "capital_expenditures",
        "Capital Expenditures",
        "usd",
        "flow",
        pattern=r"capital expenditures",
    )
    ocf = llm.KpiSpec(
        "operating_cash_flow",
        "Operating Cash Flow",
        "usd",
        "flow",
        pattern=r"cash from operations",
    )
    quote = (
        "The Company generated $185 million in cash from operations in the "
        "first quarter and spent $67 million on capital expenditures."
    )
    assert (
        problem(_fact(quote, "67", "millions"), capex, "Acme Inc.", [capex, ocf])
        is None
    )


def test_a_range_carries_the_basis_printed_after_its_far_end():
    organic = llm.KpiSpec(
        "organic_revenue_growth",
        "Organic Revenue Growth",
        "percent",
        "rate",
        pattern=r"revenue growth",
    )
    fact = llm.Proposal(
        "organic_revenue_growth",
        "guidance",
        2016,
        None,
        None,
        None,
        Decimal(7),
        Decimal(8),
        "units",
        "Annual net revenue growth:\n• 7% to 8% range on a constant dollar basis",
    )
    assert problem(fact, organic, "Acme Inc.") is None
    glued = _fact(
        "Our Q3 revenue growth forecast of 5% translates into 12% year over year "
        "revenue growth on a constantcurrency basis.",
        "12",
        scale="units",
        kind="guidance",
    )
    assert problem(glued, organic, "Acme Inc.") is None


def test_a_part_named_after_the_mention_or_the_figure():
    company = "MOODYS CORP /DE/ MCO"
    named = "Global revenue for Moody’s Investors Service for the quarter was $253.9 million."
    assert "Investors" in _why(REVENUE, named, "253.9", company, scale="millions")
    group = (
        "Revenue in the first quarter increased 3.5% to $219.7 million for the "
        "Business-to-Business Group, which includes the following brands"
    )
    assert "Business-to-Business" in _why(REVENUE, group, "219.7", scale="millions")
    for quote, value in [
        # The company's own name, a time, or what a figure was spent on.
        ("Revenue for Moody’s Corporation was $1.4 billion.", "1.4"),
        ("Revenue was $9.6 billion for the Christmas quarter.", "9.6"),
        ("Revenue was $9.6 billion for the Three Months Ended June 30.", "9.6"),
    ]:
        assert _why(REVENUE, quote, value, company) is None, quote


def test_a_section_name_above_period_column_headings_is_the_heading():
    from filings.kpis.clauses import setting

    text = (
        "Foreign currency had an immaterial impact.\n"
        "Moody’s Analytics (MA)\nFirst Quarter 2024\n"
        "•Revenue grew 8% from the prior-year period.\n"
    )
    assert setting(text, "•Revenue grew 8%").heading == "Moody’s Analytics (MA)"
    byline = "John Furner\nPresident and CEO, Walmart\nThird Quarter Highlights\n•Revenue of $188.8 billion\n"
    assert setting(byline, "•Revenue of $188.8").heading != "President and CEO, Walmart"
    footer = "AMD Q1-12 CFO Commentary\nPage 1\nApril 19, 2012\nFirst Quarter 2012\n•AMD revenue $1.59 billion\n"
    assert setting(footer, "•AMD revenue").heading != "Page 1"


def test_a_bullet_under_a_year_to_date_column_is_no_quarter():
    from filings.kpis.clauses import setting

    text = (
        "Moody’s Investors Service (MIS)\n3\nSecond Quarter 2022\n"
        "•Revenue declined 28% against a record prior-year period.\n"
        "•Issuance was dampened.\n"
        "Year-to-Date 2022\n"
        "•Revenue declined 24% against a record prior-year period.\n"
    )
    quarter = setting(text, "•Revenue declined 28%")
    ytd = setting(text, "•Revenue declined 24%")
    assert (quarter.column, ytd.column) == ("Second Quarter 2022", "Year-to-Date 2022")
    assert ytd.heading == "Moody’s Investors Service (MIS)"
    from dataclasses import replace

    from filings.kpis.clauses import column_span

    fact = _fact("•Revenue declined 24% against a record prior-year period.", "24")
    assert "Year-to-Date 2022" in column_span(fact, GROWTH, ytd)
    assert column_span(fact, GROWTH, quarter) is None
    # Year to date at a first quarter is the quarter; a half is the half; a
    # balance is the same at either column's end.
    assert column_span(replace(fact, fiscal_quarter=1), GROWTH, ytd) is None
    half = replace(fact, fiscal_quarter=None, fiscal_half=1)
    assert column_span(half, GROWTH, ytd) is None
    assert column_span(fact, CUSTOMERS, ytd) is None


def test_a_later_columns_bullets_keep_the_section_over_the_columns():
    from filings.kpis.clauses import setting

    # Headers with no year, and a column longer than one window.
    long = "•Issuance in this market grew at a steady pace across regions. " * 30
    text = (
        "Moody’s Analytics (MA)\nSecond Quarter\n"
        "•Revenue grew 9% this quarter.\n" + long.replace(". ", ".\n") + "\n"
        "Year-to-Date\n" + long.replace(". ", ".\n") + "\n"
        "•Revenue grew 8% so far.\n"
    )
    ytd = setting(text, "•Revenue grew 8% so far.")
    assert (ytd.column, ytd.heading) == ("Year-to-Date", "Moody’s Analytics (MA)")
    quarter = setting(text, "•Revenue grew 9% this quarter.")
    assert (quarter.column, quarter.heading) == (
        "Second Quarter",
        "Moody’s Analytics (MA)",
    )
    # Netflix's outlook: hyphenated periods over each list, no section name.
    outlook = (
        "The Company’s performance expectations are as follows:\n"
        "First-Quarter 2010\n• Revenue of $490 million to $496 million\n"
        "Full-Year 2010\n• Revenue of $2.05 billion to $2.11 billion\n"
    )
    year = setting(outlook, "• Revenue of $2.05 billion")
    assert year.column == "Full-Year 2010" and year.heading != "First-Quarter 2010"
    # A bullet under no period heading has no column.
    assert (
        setting("Outlook\n•Revenue grew 8% so far.\n", "•Revenue grew 8%").column == ""
    )


ADJ_MARGIN = llm.KpiSpec(
    "non_gaap_operating_margin",
    "Non-GAAP Operating Margin",
    "percent",
    "rate",
    pattern=r"adjusted operating (profit )?margin",
)
BUYBACKS = llm.KpiSpec(
    "share_repurchases", "Share Repurchases", "usd", "flow", pattern=r"repurchas"
)


def test_a_rate_in_points_is_a_change():
    quote = "Adjusted operating margin is expected to expand 125 - 175 bps."
    fact = replace(
        _fact(quote, "125", kind="guidance"),
        value=None,
        low=Decimal(125),
        high=Decimal(175),
    )
    assert problem(fact, ADJ_MARGIN, "Acme Inc.") == "a change in points, not the rate"
    level = "Adjusted operating margin was 51.4%, up 70 basis points."
    assert _why(ADJ_MARGIN, level, "51.4", scale="units") is None


def test_a_long_term_target_is_no_guidance():
    quote = (
        "In terms of the long-term margin structure, we would like to keep "
        "adjusted operating margin between 30% and 35%."
    )
    assert _why(ADJ_MARGIN, quote, "30", scale="units", kind="guidance") == (
        "a long-term target, no period's guidance"
    )


def test_the_kpi_and_dividends_together_are_another_measure():
    joined = "•Share repurchases and dividends of $5.2B for the quarter."
    assert _why(BUYBACKS, joined, "5.2") == "the KPI and dividends together"
    apart = (
        "The company paid $186 million in cash dividends and repurchased 44.4 "
        "million shares for $814 million."
    )
    assert _why(BUYBACKS, apart, "814", scale="millions") is None


def test_a_slide_line_after_y_over_y_names_no_part():
    buybacks = llm.KpiSpec(
        "share_repurchases", "Share Repurchases", "usd", "flow", pattern="repurchas"
    )
    quote = (
        "Operating Cash Flow of $3.5B, Up 229% Y/Y Repurchased $1.8B in Common Stock"
    )
    assert _why(buybacks, quote, "1.8") is None
    glyph = (
        "Free cash flow of $736 million \uf0a7 Repurchased $756 million of common stock"
    )
    assert _why(buybacks, glyph, "756", scale="millions") is None


def test_a_labelled_paragraph_names_its_segment_for_the_paragraphs_under_it():
    from filings.kpis.clauses import setting

    text = (
        "Profit Margin: The Company’s operating profit margin increased to 53.6%.\n"
        "S&P Dow Jones Indices: S&P Dow Jones Indices LLC is a majority-owned subsidiary.\n"
        "Revenue increased 4% to $270 million in the first quarter of 2021.\n"
        "Operating profit increased 5% to $191 million.\n"
        "Note: Operating profit for the Company was $1,078 million.\n"
    )
    oi = llm.KpiSpec(
        "operating_income",
        "Operating Income",
        "usd",
        "flow",
        pattern="operating (income|profit)",
    )

    def why(spec, quote, value, scale="millions"):
        fact = replace(_fact(quote, value), scale=scale)
        return problem(fact, spec, "S&P Global Inc.", (), setting(text, quote))

    segment = "Operating profit increased 5% to $191 million."
    assert "S&P Dow Jones Indices" in why(oi, segment, "191")
    # A topic's label and a note's name no segment.
    margin = llm.KpiSpec(
        "operating_margin",
        "Operating Margin",
        "percent",
        "rate",
        pattern="operating profit margin",
    )
    whole = "Profit Margin: The Company’s operating profit margin increased to 53.6%."
    assert why(margin, whole, "53.6", "units") is None
    note = "Note: Operating profit for the Company was $1,078 million."
    assert why(oi, note, "1078") is None


def test_a_growth_rate_of_a_named_segment_is_a_part():
    growth = replace(
        GROWTH,
        pattern=r"(revenues?|\bsales\b)(?:[^.;]|\.(?=\s?\d)){0,120}?\b(grew|increas|up\b)",
    )
    for quote, value in [
        (
            "Global revenue for Moody’s Analytics (MA) for first-quarter 2015 was $263.3 million, up 11% from first-quarter 2014.",
            "11",
        ),
        (
            "Revenue for MA in the fourth quarter of 2021 was $668 million, up 20% from the prior-year period.",
            "20",
        ),
        ("S&P Dow Jones Indices 2015: Revenue increased 8% to $597 million.", "8"),
    ]:
        assert "a part" in _why(
            growth, quote, value, company="Moody’s Corporation", scale="units"
        ), quote
    whole = "Revenue for the fourth quarter of 2021 was $1.5 billion, up 19% from the prior-year period."
    assert _why(growth, whole, "19", scale="units") is None


def test_a_statement_row_is_no_sentence_and_a_tax_benefit_is_negative():
    from filings.kpis.clauses import bare_row, stated_as_benefit

    assert bare_row("Cash generated by operating activities 3,938")
    assert bare_row("Net cash provided by operating activities $ 15 $ 606 **")
    assert not bare_row("Revenue of $5.0 billion")
    assert not bare_row("• Operating margin 22%")
    rate = llm.KpiSpec(
        "effective_tax_rate",
        "Effective Tax Rate",
        "percent",
        "rate",
        pattern="tax rate",
    )
    fact = replace(
        _period_fact("GAAP effective tax rate was a benefit of 38.0%.", "38.0", 2),
        scale="units",
    )
    assert stated_as_benefit(fact, rate)
    assert not stated_as_benefit(
        replace(
            _period_fact("GAAP effective tax rate was 12.0%.", "12.0", 2), scale="units"
        ),
        rate,
    )


def test_a_pdf_page_carries_no_far_bullet_and_names_no_paragraph():
    from filings.kpis.clauses import _paragraph_label, setting

    filler = "The increase was primarily due to higher segment revenue. " * 30
    page = (
        "Results • On a non-GAAP basis, operating income was $103 million. "
        + filler
        + "Operating income was $82 million."
    )
    assert setting(page, "Operating income was $82 million.").carry == ""
    labelled = (
        "Ratings: Revenue increased 23% to $1,017 million. "
        + filler
        + "Revenue was $5 billion."
    )
    assert _paragraph_label(labelled, labelled.find("Revenue was")) == ""


def test_a_tax_benefit_range_is_negative():
    from filings.kpis.proposals import check

    rate = llm.KpiSpec(
        "effective_tax_rate",
        "Effective Tax Rate",
        "percent",
        "rate",
        pattern="tax rate",
    )
    quote = "We expect our effective tax rate to be a benefit of 5% to 7% for the fourth quarter."
    fact = llm.Proposal(
        "effective_tax_rate",
        "guidance",
        2026,
        4,
        None,
        None,
        Decimal(5),
        Decimal(7),
        "units",
        quote,
    )
    got = check(fact, rate, quote, date(2026, 7, 1), None)
    assert got.dropped is None and (got.low, got.high) == (Decimal(-7), Decimal(-5))


def test_a_nine_month_figure_in_digits_is_no_quarter():
    fcf = llm.KpiSpec(
        "free_cash_flow", "Free Cash Flow", "usd", "flow", pattern="free cash flow"
    )
    quote = "Free cash flow was $6.8 billion for the 9 months ended October 31."
    assert "nine-month" in _why(fcf, quote, "6.8")


# Pilot round (December 2026): parts a clause names away from the mention.

GROWTH = llm.KpiSpec(
    "revenue_growth",
    "Revenue Growth",
    "percent",
    "rate",
    pattern=r"(revenues?|net sales|\bsales\b).{0,40}(grew|growth|increase|up|decline)",
)
ORGANIC = llm.KpiSpec(
    "organic_revenue_growth",
    "Organic Revenue Growth",
    "percent",
    "rate",
    pattern=r"revenues?.{0,60}constant currency|constant currency.{0,60}revenues?",
)
MAU = llm.KpiSpec(
    "monthly_active_users",
    "Monthly Active Users",
    "count",
    "average",
    pattern=r"monthly active users",
)
COMPS = llm.KpiSpec(
    "comparable_sales_growth",
    "Comparable Sales Growth",
    "percent",
    "rate",
    pattern=r"comp(arable)? sales",
)


def _pct(spec, quote, value, company="Acme Inc."):
    return _why(spec, quote, value, company=company, scale="")


def test_comparable_sales_are_not_revenue_growth():
    why = _pct(
        GROWTH,
        "Last year, Acme's comp sales declined 0.4 percent for the period.",
        "-0.4",
    )
    assert why and "part" in why
    assert (
        _pct(COMPS, "Acme's comp sales rose 3.1 percent in the quarter.", "3.1") is None
    )
    assert _pct(GROWTH, "Net sales grew 4.2 percent to $12.1 billion.", "4.2") is None


def test_a_business_named_in_an_opening_phrase_is_a_part():
    why = _pct(
        ORGANIC,
        "First, in our hosting business, revenue grew 20 percent on a constant currency basis in H1.",
        "20",
    )
    assert why and "hosting" in why
    assert (
        _pct(
            ORGANIC,
            "Overall, revenue grew 9 percent on a constant currency basis.",
            "9",
        )
        is None
    )


def test_a_subsidiary_as_the_clause_subject_is_a_part():
    why = _pct(
        GROWTH,
        "Acmex continued to deliver good results with net sales up 7.2 percent.",
        "7.2",
    )
    assert why and "Acmex" in why
    assert (
        _pct(
            GROWTH,
            "Acme continued to deliver good results with net sales up 7.2 percent.",
            "7.2",
        )
        is None
    )
    dso = llm.KpiSpec(
        "days_sales_outstanding",
        "Days Sales Outstanding",
        "days",
        "stock",
        pattern=r"days sales outstanding|\bDSO\b",
    )
    assert (
        _why(
            dso,
            "Accounts receivable was $11.0 billion with days sales outstanding (DSO) of 42.",
            "42",
            scale="",
        )
        is None
    )


def test_users_of_a_named_product_are_not_the_company_users():
    why = _why(
        MAU,
        "We now have 900 million monthly active users of our AI features.",
        "900",
        scale="millions",
    )
    assert why and "part" in why
    assert (
        _why(
            MAU,
            "We now have 900 million monthly active users across our apps.",
            "900",
            scale="millions",
        )
        is None
    )


def test_the_digit_of_a_period_name_is_not_the_figure():
    margin = llm.KpiSpec(
        "gross_margin", "Gross Margin", "percent", "rate", pattern="gross margin"
    )
    p = _fact(
        "Q1 gross margin percentage will decrease roughly 1 point on mix.",
        "-1",
        scale="",
        kind="guidance",
    )
    assert problem(p, margin, "Acme Inc.") == "a change in points, not the rate"


# Pilot round 2: spans a sentence pairs, and spelled-out week spans.

TAX = llm.KpiSpec(
    "effective_tax_rate",
    "Effective Tax Rate",
    "percent",
    "rate",
    pattern=r"effective tax rate|tax rate",
)


def test_a_respectively_pair_gives_each_span_its_own_figure():
    quote = (
        "The reported effective tax rate was 25.5% and 25.1% for the three and six "
        "months ended July 31, 2020, respectively."
    )
    assert _pct(TAX, quote, "25.5") is None
    assert "six months" in _pct(TAX, quote, "25.1")
    year = (
        "Adjusted for the above items, the effective tax rate was 23.7% and 24.3% for "
        "the three months and fiscal year ended January 31, 2022, respectively."
    )
    assert _pct(TAX, year, "23.7") is None
    assert _pct(TAX, year, "24.3") == "the year's figure of the pair, not the quarter's"
    # Two dates, not two spans: each figure is its own quarter's.
    dates = (
        "The reported effective tax rate was 24.5% and 25.6% for the three months "
        "ended October 31, 2026 and October 31, 2025, respectively."
    )
    assert _pct(TAX, dates, "25.6") is None


def test_a_twenty_six_week_figure_is_no_quarter():
    why = _why(
        REVENUE,
        "Sales for the twenty-six week period were $120.587 billion, an increase "
        "of 10.5 percent over $109.150 billion in the similar period in the prior year.",
        "109.150",
    )
    assert why == "a six-month figure"


def test_ecommerce_sales_are_a_part_of_revenue():
    why = _why(
        REVENUE,
        "We expect to grow Global eCommerce sales to over $13 billion this fiscal year.",
        "13",
        kind="guidance",
    )
    assert why and "part" in why


def test_a_name_opening_the_clause_is_a_part():
    # "In <Name>," opening the clause names whose figure it is, as "in our
    # hosting business," does.
    for quote, value in [
        ("And in Arcade, revenue increased 9% and 8% in constant currency.", "9"),
        ("In Nimbus, revenue grew 31% driven by consumption.", "31"),
        ("For Linkworks, we expect revenue growth of approximately 10%.", "10"),
        ("Now, in the Acme Cloud, revenue grew 22%.", "22"),
        # A name joined by "and", with no comma before "we".
        (
            "In Tools and Business Services we expect revenue of $3.3 to $3.6 "
            "billion, or growth of 13% to 14%.",
            "13",
        ),
        # Lower-case words after the name before its comma.
        ("In A365 commercial cloud, we expect revenue growth of 13%.", "13"),
    ]:
        why = _pct(GROWTH, quote, value)
        assert why and "part" in why, quote
    # The name of the KPI's own subject, a period, or a basis is no part.
    nimbus = llm.KpiSpec(
        "nimbus_revenue_growth",
        "Nimbus Revenue Growth",
        "percent",
        "rate",
        pattern=r"\bnimbus\b",
    )
    assert (
        _pct(nimbus, "In Nimbus, revenue grew 31% driven by consumption.", "31") is None
    )
    for quote, value in [
        ("In Q4, revenue grew 12% year over year.", "12"),
        ("For the quarter, revenue increased 15%.", "15"),
        ("At Acme, revenue grew 18% this quarter.", "18"),
        ("In total, revenue increased 11%.", "11"),
        ("In Q4 we expect revenue growth of 12%.", "12"),
    ]:
        assert _pct(GROWTH, quote, value) is None, quote
    # A month is no name: its figure is the month's, not a part's.
    month = _pct(GROWTH, "In January, revenue increased 7% from the prior year.", "7")
    assert "part" not in month and "a month's figure" in month
    # A basis opening the clause is no name either.
    assert _pct(ORGANIC, "In constant currency, revenue grew 16%.", "16") is None


def test_an_unmarked_figure_beside_one_marked_non_gaap_is_gaap():
    # The non-GAAP word is printed on another number, so the plain figure
    # before it is the GAAP one.
    for quote, value in [
        (
            "•Diluted earnings per share was $11.80 and increased 22%, and increased "
            "20% non-GAAP",
            "11.80",
        ),
        (
            "• Diluted earnings per share was $1.46 and decreased 15% GAAP (up 7% "
            "non-GAAP)",
            "1.46",
        ),
    ]:
        assert "GAAP figure for a non-GAAP KPI" in (
            _why(NG_EPS, quote, value, scale="units") or ""
        ), quote
    # A figure the non-GAAP word is printed on stays non-GAAP.
    own = "• Earnings per share was $0.47 GAAP, and $0.62 non-GAAP"
    assert _why(NG_EPS, own, "0.62", scale="units") is None


def test_constant_currency_on_the_other_alternative_is_not_the_amounts():
    opex = llm.KpiSpec(
        "operating_expenses",
        "Operating Expenses",
        "usd",
        "flow",
        pattern=r"operating expenses?",
    )
    quote = (
        "We expect operating expense to grow between 19% and 20% in constant "
        "currency or to be between $13.3 and $13.4 billion."
    )
    fact = llm.Proposal(
        "x",
        "guidance",
        2026,
        3,
        None,
        None,
        Decimal("13.3"),
        Decimal("13.4"),
        "billions",
        quote,
        "",
    )
    assert problem(fact, opex, "Acme Inc.") is None
    # An amount restated in constant currency itself stays restated.
    restated = "Constant currency revenue of $101.2 billion grew 9%."
    assert "restated" in (_why(REVENUE, restated, "101.2") or "")


def test_a_product_name_with_a_number_still_names_a_part():
    # "Dynamics 365": a short number after a capitalized word is part of the
    # name, so the walk back reaches "Dynamics".
    why = _pct(
        ORGANIC,
        "Dynamics 365 revenue increased 18% and 16% in constant currency.",
        "16",
    )
    assert why and "Dynamics" in why
    # A year or an amount still ends the walk: these are the whole.
    assert (
        _pct(ORGANIC, "In Q3 2026 revenue grew 16% in constant currency.", "16") is None
    )
    assert _pct(GROWTH, "Up 4%, 2026 revenue grew 12% year over year.", "12") is None


def test_a_sub_line_named_after_the_kpis_name_is_a_part():
    oem = llm.KpiSpec(
        "widget_oem_revenue_growth",
        "Widget OEM Revenue Growth",
        "percent",
        "rate",
        pattern=r"widget oem",
    )
    for quote, value in [
        ("Widget OEM Pro revenue grew 14%, ahead of the commercial market.", "14"),
        ("Widget OEM non-Pro revenue declined 3%, below the consumer market.", "-3"),
    ]:
        why = _pct(oem, quote, value)
        assert why and "part" in why, quote
    # The line itself, and lower-case words that are its own, stay.
    assert _pct(oem, "Widget OEM revenue grew 9% this quarter.", "9") is None
    cloud = llm.KpiSpec(
        "nimbus_revenue_growth",
        "Nimbus Revenue Growth",
        "percent",
        "rate",
        pattern=r"\bnimbus\b",
    )
    assert (
        _pct(cloud, "Nimbus and other cloud services revenue grew 33%.", "33") is None
    )


DAILY_USERS = llm.KpiSpec(
    "daily_active_users",
    "Daily Active Users",
    "count",
    "average",
    pattern=r"daily active users",
)


def test_a_products_customers_or_users_are_a_part():
    for spec, quote, value in [
        (
            CUSTOMERS,
            "The number of customers who trust our security solutions grew to 785,000.",
            "785000",
        ),
        (CUSTOMERS, "All up, we now have 1.4 million security customers.", "1.4"),
        (
            CUSTOMERS,
            "Over 19,000 customers now use Forge and Lattice, as enterprises connect agents.",
            "19000",
        ),
        (
            CUSTOMERS,
            "Nearly 60,000 customers are accessing context across Acme IQ, up 25 percent.",
            "60000",
        ),
        (DAILY_USERS, "Finder reached over 140 million daily active users.", "140"),
    ]:
        scale = "millions" if value in ("1.4", "140") else "units"
        why = _why(spec, quote, value, scale=scale)
        assert why and "part" in why, quote
    # The company's own customers and users stay.
    for spec, quote, value in [
        (CUSTOMERS, "We ended the quarter with 1.4 million customers.", "1.4"),
        (CUSTOMERS, "Acme now serves over 19,000 customers worldwide.", "19000"),
        (DAILY_USERS, "Acme reached 140 million daily active users.", "140"),
        (DAILY_USERS, "Daily active users were 140 million on average.", "140"),
        (
            CUSTOMERS,
            "We have 325 million customers across Acme One, Acme Music and more.",
            "325",
        ),
    ]:
        scale = "millions" if value in ("1.4", "140", "325") else "units"
        assert _why(spec, quote, value, scale=scale) is None, quote


def test_a_figure_adjusted_for_an_item_is_not_gaap():
    eps = llm.KpiSpec(
        "eps_diluted",
        "Diluted EPS",
        "usd_per_share",
        "rate",
        pattern=r"earnings per share|\bEPS\b",
    )
    quote = (
        "Earnings per share was $4.27, an increase of 21%, when adjusted for the "
        "impact from our investment in Acme Labs."
    )
    assert "non-GAAP figure for a GAAP KPI" in (
        _why(eps, quote, "4.27", scale="units") or ""
    )
    plain = "Earnings per share was $4.27, an increase of 21%."
    assert _why(eps, plain, "4.27", scale="units") is None
    # An adjustment for a past period's item is the comparison's.
    comparison = (
        "Earnings per share was 2.22 and increased 14% and 18% in constant "
        "currency when adjusted for the tax benefit from the third quarter of "
        "fiscal year 21."
    )
    assert _why(eps, comparison, "2.22", scale="units") is None
    # The adjustment of another amount later in the sentence.
    other = (
        "Earnings per share was $4.27 and operating income was $30.5 billion "
        "when adjusted for the impact from our investment in Acme Labs."
    )
    assert _why(eps, other, "4.27", scale="units") is None


def test_constant_currency_after_another_figure_qualifies_that_figure():
    rpo = llm.KpiSpec(
        "commercial_remaining_performance_obligations",
        "Commercial Remaining Performance Obligations",
        "usd",
        "stock",
        pattern=r"remaining performance obligation",
    )
    quote = (
        "Commercial remaining performance obligation increased 34% and 37% in "
        "constant currency to $189 billion."
    )
    assert _why(rpo, quote, "189") is None
    quote = (
        "Gross margin dollars increased 10% and 15% in constant currency and "
        "operating margins decreased year-over-year to 40%."
    )
    assert _why(MARGIN, quote, "40") is None


def test_a_basis_opening_the_sentence_restates_its_amounts():
    quote = "On a constant currency basis, net sales increased 7.5 percent to $111.2 billion."
    assert "restated" in (_why(REVENUE, quote, "111.2") or "")
    quote = (
        "Net sales increased 7.5 percent to $111.2 billion, or 9% in constant currency."
    )
    assert _why(REVENUE, quote, "111.2") is None


def test_constant_currency_after_the_number_is_the_numbers():
    margin = (
        "Operating margins were 41% in constant currency, up 2 points year-over-year."
    )
    assert "restated" in (_why(MARGIN, margin, "41") or "")


def test_a_number_after_an_opening_word_is_a_count_not_a_name():
    from filings.kpis.clauses import _qualifier

    text = "About 365 customers"
    assert _qualifier(text, text.index("customers"), frozenset()) is None


def test_a_constant_currency_preface_sets_the_basis_of_unmarked_rates():
    from filings.kpis.clauses import Setting, setting

    text = (
        "Kestrel Labs Q2 Remarks. All growth rates reflect YoY growth and are on a "
        "constant-currency basis, unless otherwise noted. Revenue was $4.1 "
        "billion, down 12%. Orders grew 8% on a reported basis. Revenue grew 9%, "
        "or 11% in constant currency."
    )
    unmarked = "Revenue was $4.1 billion, down 12%."
    where = setting(text, unmarked)
    assert where.currency == "organic"
    fact = _fact(unmarked, "-12", scale="units")
    # The unmarked decline is the constant-currency one, not the reported one.
    assert "constant-currency" in problem(fact, GROWTH, "Kestrel", [ORGANIC], where)
    assert problem(fact, ORGANIC, "Kestrel", [GROWTH], where) is None
    # A sentence that notes a basis for one of its figures notes the other's.
    noted = "Revenue grew 9%, or 11% in constant currency."
    noted_where = setting(text, noted)
    assert (
        problem(
            _fact(noted, "9", scale="units"), GROWTH, "Kestrel", [ORGANIC], noted_where
        )
        is None
    )
    # Without the preface the unmarked rate is reported.
    assert problem(fact, GROWTH, "Kestrel", [ORGANIC], Setting()) is None


def test_a_basis_set_off_at_the_sentence_end_is_every_figures():
    quote = (
        "Looking ahead, the Company expects net sales to increase 2.5% to 3.5% and "
        "operating income to grow 4.0% to 5.0%, in constant currency (“cc”)1."
    )
    guide = replace(
        _fact(quote, "2.5", scale="units", kind="guidance"),
        value=None,
        low=Decimal("2.5"),
        high=Decimal("3.5"),
    )
    assert "constant-currency" in problem(guide, GROWTH, "Acme", [ORGANIC])
    assert problem(guide, ORGANIC, "Acme", [GROWTH]) is None
    # Without the comma the basis is the last figure's.
    plain = "Revenue grew 9% and orders grew 12% in constant currency."
    assert _why(GROWTH, plain, "9", scale="units") is None


def test_a_margin_of_another_base_is_not_the_revenue_margin():
    margin = llm.KpiSpec(
        "non_gaap_operating_margin",
        "Non-GAAP Operating Margin",
        "percent",
        "rate",
        pattern="margin",
    )
    of_bookings = (
        "Non-GAAP operating income grew 40% to $2.1 billion, resulting in a margin "
        "of 3.7% of Gross Bookings."
    )
    assert "Gross Bookings" in _why(margin, of_bookings, "3.7", scale="units")
    of_revenue = "Non-GAAP operating margin was 21.5% of revenue."
    assert _why(margin, of_revenue, "21.5", scale="units") is None
    own = llm.KpiSpec(
        "adjusted_ebitda_margin",
        "Adjusted EBITDA Margin (of Gross Bookings)",
        "percent",
        "rate",
        pattern="margin",
    )
    assert (
        _why(
            own,
            "Adjusted EBITDA margin was 4.6% of Gross Bookings.",
            "4.6",
            scale="units",
        )
        is None
    )


def test_a_margin_whose_description_names_the_base_keeps_it():
    take = llm.KpiSpec(
        "take_rate",
        "Take Rate (Revenue Margin)",
        "percent",
        "rate",
        "Revenue as a percentage of Gross Bookings",
        pattern="take rate",
    )
    quote = "Our revenue take rate was 18.5% of gross bookin gs, down 221 basis points."
    assert _why(take, quote, "18.5", scale="units") is None


def test_a_segments_figure_must_name_its_segment():
    from filings.kpis.clauses import Setting, segment_unnamed

    def fact(quote, member):
        return replace(
            _fact(quote, "4.1", "units"), axis="Business Segment", member=member
        )

    quote = "Walmart U.S. comparable sales grew 4.1%."
    assert segment_unnamed(fact(quote, "Walmart U.S.")) is None
    # The company's name alone is not its segment of the same name.
    plain = "Walmart comparable sales grew 4.1%."
    assert 'segment "Walmart U.S." is not named' in segment_unnamed(
        fact(plain, "Walmart U.S.")
    )
    # Its heading, its paragraph's label or its parent bullet name it.
    bare = "Comparable sales grew 4.1%."
    assert (
        segment_unnamed(fact(bare, "Walmart U.S."), Setting(heading="Walmart U.S."))
        is None
    )
    assert segment_unnamed(fact(bare, "Mobility"), Setting(label="Mobility")) is None
    assert (
        segment_unnamed(fact(bare, "Mobility"), Setting(carry="•Mobility results"))
        is None
    )
    assert (
        segment_unnamed(fact(bare, "Mobility"), Setting(heading="Delivery")) is not None
    )
    # Curly and straight apostrophes are one name; a longer heading holds it.
    assert (
        segment_unnamed(fact(bare, "Sam's Club"), Setting(heading="Sam’s Club U.S."))
        is None
    )
    # Whole words: "Mobility" is not in "Mobilityx".
    assert segment_unnamed(fact("Mobilityx grew 4.1%.", "Mobility")) is not None


def test_a_segments_initialism_a_pdf_splits_still_names_it():
    from filings.kpis.clauses import Setting, segment_unnamed

    def fact(quote, member):
        return replace(
            _fact(quote, "4.1", "units"), axis="Business Segment", member=member
        )

    # Amazon's 2023-2025 letters: the PDF's text breaks the kerned pair.
    quote = (
        "By segment, North America revenue increased 12% Y oY, and A WS "
        "revenue increased 4.1% Y oY."
    )
    assert segment_unnamed(fact(quote, "AWS")) is None
    assert segment_unnamed(fact("Grew 4.1%.", "AWS"), Setting(heading="A WS")) is None
    # Capitals only: "a ws" is two words, and a name of two capitals is
    # left as it is.
    assert segment_unnamed(fact("Sales of a ws grew 4.1%.", "AWS")) is not None
    assert segment_unnamed(fact("M A revenue grew 4.1%.", "MA")) is not None
    # Nor in a line of capitals: "TER M IS DEFINED" is "TERM IS".
    caps = "AS THAT TER M IS DEFINED, revenue grew 4.1%."
    assert segment_unnamed(fact(caps, "MIS")) is not None
    assert segment_unnamed(fact("Growth on M I S revenue was 4.1%.", "MIS")) is None
    # A word in capitals on one side only is prose: "Generative AI. A WS".
    after_ai = "We leverage Generative AI. A WS revenue grew 4.1%."
    assert segment_unnamed(fact(after_ai, "AWS")) is None
    # Nor is the figure a "WS" part of the segment's revenue.
    from filings.kpis.clauses import part_of_segment

    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern=r"revenue")
    letter = (
        "By segment, North America revenue increased 12% Y oY from $316B to "
        "$353B, International revenue grew 11% Y oY from $118B to $131B, and "
        "A WS revenue increased 13% Y oY from $80B to $91B."
    )
    split = replace(_fact(letter, "91"), kpi="revenue", axis="Product", member="AWS")
    lines = ("North America", "International", "AWS")
    assert part_of_segment(split, revenue, "Amazon", lines) is None
    # Named before the sentence.
    text = "A WS had a strong year. Operating income grew 4.1%."
    named = fact("Operating income grew 4.1%.", "AWS")
    assert segment_unnamed(named, Setting(), text, lines) is None


def test_a_segments_figure_is_judged_by_its_name_not_as_a_part():
    comp = llm.KpiSpec(
        "comparable_sales_growth",
        "Comparable Sales Growth",
        "percent",
        "rate",
        pattern=r"comp(?:arable)? sales",
    )
    quote = "Walmart U.S. comparable sales grew 4.1%."
    company = _fact(quote, "4.1", "units")
    segment = replace(company, kpi="comparable_sales_growth", member="Walmart U.S.")
    assert problem(segment, comp, "Walmart") is None
    assert problem(replace(segment, member="Sam's Club"), comp, "Walmart") is not None


def test_a_part_of_a_segment_is_not_the_segments_figure():
    from filings.kpis.clauses import part_of_segment

    comp = llm.KpiSpec(
        "comparable_sales_growth",
        "Comparable Sales Growth",
        "percent",
        "rate",
        pattern=r"comp(?:arable)? sales",
    )

    def fact(quote):
        return replace(
            _fact(quote, "5", "units"),
            kpi="comparable_sales_growth",
            axis="Business Segment",
            member="Walmart U.S.",
        )

    whole = fact("Walmart U.S. comparable sales grew 5%.")
    assert part_of_segment(whole, comp, "Walmart") is None
    part = fact("Walmart U.S. Grocery comparable sales grew 5%.")
    assert part_of_segment(part, comp, "Walmart") is not None
    assert problem(part, comp, "Walmart") is not None


def test_a_segments_initialism_may_be_spelled_without_stops():
    from filings.kpis.clauses import part_of_segment

    growth = llm.KpiSpec(
        "membership_fee_revenue_growth",
        "Membership Fee Revenue Growth",
        "percent",
        "rate",
        pattern=r"membership (fee )?(revenue|income)",
    )
    fact = replace(
        _fact(
            "Sam's Club US membership revenue grew 5.6%, as members gravitate.",
            "5.6",
            "units",
        ),
        kpi="membership_fee_revenue_growth",
        axis="Product",
        member="Sam's Club",
        member_names=("Sam's\xa0Club U.S.",),
    )
    lines = ("U.S.", "US")
    assert part_of_segment(fact, growth, "Walmart", lines) is None
    # Without the name that holds "U.S.", "US" is a region of the segment.
    bare = replace(fact, member_names=())
    assert part_of_segment(bare, growth, "Walmart", lines) is not None


def test_a_segment_a_speaker_named_just_before_sets_the_sentence():
    text = (
        "Our operational performance continues to exceed members' expectations. "
        "This is the third consecutive year Sam's Club has been recognized. "
        "Membership and other income remains a bright spot, growing 10.5 percent. "
        "Membership income by itself grew 10.9 percent, due primarily to the fee "
        "increase taken a year ago."
    )
    quote = (
        "Membership income by itself grew 10.9 percent, due primarily to the fee "
        "increase taken a year ago."
    )
    fact = replace(
        _fact(quote, "10.9", "units"),
        kpi="membership_fee_revenue_growth",
        axis="Product",
        member="Sam's Club",
    )
    lines = ("Walmart International", "Walmart U.S.", "Sam's Club")
    assert clauses.segment_unnamed(fact, clauses.Setting(), text, lines) is None
    # Without the text before, the sentence names no segment.
    assert clauses.segment_unnamed(fact, clauses.Setting()) is not None


def test_a_segment_named_before_another_line_does_not_set_the_sentence():
    quote = "Membership income grew 10.9 percent."
    fact = replace(
        _fact(quote, "10.9", "units"),
        kpi="membership_fee_revenue_growth",
        axis="Product",
        member="Sam's Club",
    )
    lines = ("Walmart International", "Walmart U.S.", "Sam's Club")
    for between in (
        "Walmart U.S. comparable sales rose 1.2%. ",
        "For the total company, ",
        "On a consolidated basis, ",
    ):
        text = f"Sam's Club comp sales grew 2%. {between}{quote}"
        assert clauses.segment_unnamed(fact, clauses.Setting(), text, lines)
    # A heading that mentions the segment and is not its own sets the
    # sentence instead: Walmex's formats under Walmart International.
    walmex = (
        "Sam's Club comp sales grew 2%. Bodega and Sam's Club • Membership "
        "income grew 10.9 percent."
    )
    bullet = replace(fact, quote="• Membership income grew 10.9 percent.")
    assert clauses.segment_unnamed(bullet, clauses.Setting(), walmex, lines)
    # A mention inside another line's name is none: "U.S." in "Sam's Club
    # U.S." does not name Walmart U.S.
    us = replace(fact, member="Walmart U.S.", member_names=("U.S.",))
    lines_us = ("Walmart U.S.", "Walmart International", "Sam's Club U.S.")
    text = (
        "Walmart U.S. comp sales grew 4%. Sam's Club U.S. comparable sales grew "
        f"6.2%. {quote}"
    )
    assert not clauses.named_before(text, quote, us, lines_us)
    # A heading between the name and the sentence opens another section.
    guidance = "Net sales are expected to grow 3.5% to 4.5%."
    sams = replace(fact, quote=guidance, member="Sam's Club U.S.")
    text = (
        "Sam's Club U.S.\n• Comp sales grew 6.2%.\n• Membership income grew "
        f"9.4%.\nGuidance\nThe following guidance reflects expectations. {guidance}"
    )
    assert not clauses.named_before(text, guidance, sams, lines_us)
    # Too far back, the name sets nothing.
    far = "Sam's Club comp sales grew 2%. " + "We opened stores. " * 80 + quote
    assert clauses.segment_unnamed(fact, clauses.Setting(), far, lines)


TRANSACTIONS = llm.KpiSpec(
    "processed_transactions_growth",
    "Processed Transactions Growth",
    "percent",
    "rate",
    pattern=r"processed transactions",
)


def test_a_clause_that_opens_on_a_month_is_no_quarter():
    for quote, value in [
        ("In April, processed transactions posted growth of 12%.", "12"),
        ("Through October 21, processed transactions posted growth of 8%.", "8"),
        (
            "And more recently, in April through the 14th, we're seeing similar "
            "trends, with processed transactions growth of 8%.",
            "8",
        ),
    ]:
        assert "a month's figure" in _pct(TRANSACTIONS, quote, value), quote
    # The bullet that opens a list item is not quoted as the month.
    bullet = _pct(TRANSACTIONS, "• In April, processed transactions grew 12%.", "12")
    assert bullet == 'a month\'s figure: "In April"'
    for quote, value in [
        # A quarter named after the month takes the figure back.
        (
            "In January, we closed the acquisition, and processed transactions "
            "for the quarter grew 9%.",
            "9",
        ),
        # A month that opens no clause is a date, not the figure's period.
        (
            "Processed transactions grew 10% in the quarter ended in March 2008.",
            "10",
        ),
        (
            "With the acquisition of Transplace in November, processed "
            "transactions grew 24%.",
            "24",
        ),
        # A month's last day closes a quarter as often as a month.
        ("Through June 30, processed transactions grew 7%.", "7"),
    ]:
        assert _pct(TRANSACTIONS, quote, value) is None, quote
    # A forecast's month dates its issue.
    forecast = "In October, we forecasted processed transactions growth of 9%."
    assert _why(TRANSACTIONS, forecast, "9", scale="", kind="guidance") is None


def test_growth_from_a_pro_forma_period_is_neither_basis():
    quote = (
        "Net operating revenue for the full year was $6.3 billion, an increase of "
        "21% over the prior year on a pro forma basis."
    )
    assert "pro forma" in _pct(GROWTH, quote, "21")
    assert "pro forma" in _pct(
        GROWTH,
        "• Strong operating revenues of $1.7 billion for the fourth quarter and $6.3 "
        "billion for the full-year, up 17% and 21% on a pro forma basis",
        "17",
    )
    # The quarter's amount is the quarter's as filed.
    quarter = (
        "Net operating revenues in the third quarter were strong at $1.6 billion, an "
        "increase of 18% over the third quarter of 2007 on a pro forma basis."
    )
    assert _why(REVENUE, quarter, "1.6") is None
    assert "pro forma" in _pct(GROWTH, quarter, "18")


GROSS_MARGIN = llm.KpiSpec(
    "gross_margin", "Gross Margin", "percent", "rate", pattern=r"gross margins?"
)


def test_a_gaap_and_non_gaap_pair_gives_each_figure_its_basis():
    quote = (
        "• GAAP and non-GAAP gross margins are expected to be 62.4% and 65.0%, "
        "respectively, plus or minus 50 basis points."
    )
    kw = {"scale": "", "kind": "guidance"}
    assert _why(GROSS_MARGIN, quote, "62.4", **kw) is None
    assert _why(GROSS_MARGIN, quote, "65.0", **kw) == "a non-GAAP figure for a GAAP KPI"
    assert _why(NG_GROSS_MARGIN, quote, "65.0", **kw) is None
    assert (
        _why(NG_GROSS_MARGIN, quote, "62.4", **kw) == "a GAAP figure for a non-GAAP KPI"
    )
    # A period's name between the pair and its figures is no figure.
    named = quote.replace("are expected", "for Q3 are expected")
    assert _why(GROSS_MARGIN, named, "65.0", **kw) == "a non-GAAP figure for a GAAP KPI"
    assert _why(NG_GROSS_MARGIN, named, "65.0", **kw) is None
    spaced = quote.replace("non-GAAP", "non -GAAP")
    assert (
        _why(GROSS_MARGIN, spaced, "65.0", **kw) == "a non-GAAP figure for a GAAP KPI"
    )


LINE_GROWTH = llm.KpiSpec(
    "revenue_growth",
    "Revenue Growth",
    "percent",
    "rate",
    pattern=r"(revenues?)(?:[^.;]){0,120}?\b(grow|grew|increas|rose|up\b|down\b)",
)
#: Moody's lines, as its statements name them (segments.line_names).
LINES = ("Financial institutions", "Structured finance", "Moody's Investors Service")


def test_a_line_the_statements_split_by_is_a_part_whatever_its_case():
    for quote, value in [
        ("Structured finance revenue was $161 million, up 66%.", "66"),
        ("Global structured finance revenue was $161 million, up 66%.", "66"),
        (
            "Financial institutions revenue was $142 million, up 14% from the "
            "prior-year period.",
            "14",
        ),
    ]:
        fact = _fact(quote, value, "units")
        why = problem(fact, LINE_GROWTH, "Moody's Corporation", lines=LINES)
        assert why is not None and "a part of the KPI" in why, quote


def test_the_whole_and_a_name_that_is_not_a_line_stay():
    for quote in [
        # The company's own figure, with no line before the mention.
        "Moody's revenue was $1.8 billion, up 8% from the prior-year period.",
        # "finance" alone is no line: "consumer finance" only ends like one.
        "Strong revenue was $1.8 billion, up 8%.",
    ]:
        fact = _fact(quote, "8", "units")
        assert (
            problem(fact, LINE_GROWTH, "Moody's Corporation", lines=LINES) is None
        ), quote
    # A line whose words are the KPI's own names the whole: SoFi's
    # financial services revenue per product.
    per_product = llm.KpiSpec(
        "financial_services_revenue_per_product",
        "Financial Services Annualized Revenue per Product",
        "usd",
        "average",
        pattern="revenue per product",
    )
    fact = _fact(
        "Financial Services revenue per product increased to $104.", "104", "units"
    )
    assert problem(fact, per_product, "SoFi", lines=("Financial Services",)) is None
    # A line that shares a word with the KPI's label is the KPI's own line.
    search = llm.KpiSpec(
        "search_revenue_ex_tac_growth",
        "Search and Advertising Revenue ex TAC Growth",
        "percent",
        "rate",
        pattern=r"excluding traffic acquisition costs?|\bex[- ]?TAC\b",
    )
    fact = _fact(
        "Search and news advertising ex-TAC revenue growth should be approximately "
        "10%, roughly 5 points higher than overall Search and news advertising.",
        "10",
        "units",
        kind="guidance",
    )
    assert (
        problem(fact, search, "Microsoft", lines=("Search and news advertising",))
        is None
    )


def test_a_line_sharing_only_a_connector_with_the_kpi_is_still_a_part():
    """ "and" is in both names, and says nothing of what either names."""
    margin = llm.KpiSpec(
        "non_gaap_automotive_gross_margin_ex_sbc",
        "Non-GAAP Automotive Gross Margin (ex SBC and ZEV credits)",
        "percent",
        "rate",
        pattern=r"gross margin",
    )
    fact = _fact(
        "Energy generation and storage gross margin was 30.5% in the quarter.",
        "30.5",
        "units",
    )
    why = problem(fact, margin, "Tesla", lines=("Energy generation and storage",))
    assert why is not None and "a part of the KPI" in why


def test_a_bullets_own_line_ending_in_names_is_no_heading():
    from filings.kpis.clauses import setting

    text = (
        "Operating income cc1\n$1.5 $1.2 $0.3 27.2%\nWalmart International\n"
        "•Growth in net sales cc1 of 10.7% led by Walmex, China and Flipkart\n"
        "•eCommerce sales up 19%, led by marketplace. Penetration up across markets\n"
        "•Advertising business3 grew 27%, led by Flipkart and Walmex\n"
    )
    assert setting(text, "Advertising business3 grew 27%").heading == (
        "Walmart International"
    )


def test_a_bullets_own_line_ending_in_names_is_no_heading_past_a_sub_bullet():
    from filings.kpis.clauses import setting

    # The sub-bullet between ends in a figure ("Q4"), and the bullet above
    # it in names: neither is the heading (Walmart's Q3 FY2024 release).
    text = (
        "Operating income cc1\n$1.0 $0.9 $0.1 10.7%\nWalmart International\n"
        "•Growth in net sales cc1 led by Walmex and China\n"
        "◦Timing of BBD affected Q3 growth and will benefit growth for Q4\n"
        "•eCommerce sales declined 3%, while advertising3 grew 4%; both "
        "affected by the timing of BBD\n"
    )
    quote = "•eCommerce sales declined 3%, while advertising3 grew 4%"
    assert setting(text, quote).heading == "Walmart International"


def test_a_bullet_that_is_a_name_heads_its_sub_bullets():
    from filings.kpis.clauses import setting

    text = (
        "Walmart U.S.\n•Comp sales grew 4.5%.\n•Sam\u2019s Club U.S.\n"
        "◦Comp sales grew 6%\n"
    )
    assert "Club U.S." in setting(text, "◦Comp sales grew 6%").heading
    text = "Highlights\n•Walmart International\n◦eCommerce sales grew 20%\n"
    assert "International" in setting(text, "◦eCommerce sales grew 20%").heading


def test_the_kpis_own_words_side_by_side_name_no_part():
    growth = llm.KpiSpec(
        "advertising_revenue_growth",
        "Advertising Revenue Growth",
        "percent",
        "rate",
        pattern=r"advertising|walmart connect|\bMAP\b",
    )
    fact = replace(
        _fact("•Walmart Connect advertising sales grew 26%", "26", "units"),
        kpi="advertising_revenue_growth",
    )
    assert problem(fact, growth, "Walmart") is None
    # A part before the joined mention is still one.
    fact = replace(
        _fact("•Flipkart Walmart Connect advertising sales grew 26%", "26", "units"),
        kpi="advertising_revenue_growth",
    )
    why = problem(fact, growth, "Walmart")
    assert why is not None and "a part of the KPI" in why


def test_a_plain_word_opening_a_bullet_names_no_part():
    growth = llm.KpiSpec(
        "advertising_revenue_growth",
        "Advertising Revenue Growth",
        "percent",
        "rate",
        pattern=r"advertising",
    )
    fact = replace(
        _fact("•Strong advertising growth continued, up 38% overall", "38", "units"),
        kpi="advertising_revenue_growth",
    )
    assert problem(fact, growth, "Walmart") is None


def test_a_segments_name_without_the_companys_words_names_it():
    from filings.kpis.names import without_company
    from filings.kpis.proposals import with_member_names

    assert without_company("Walmart International", "Walmart Inc. WMT") == (
        "International"
    )
    assert without_company("Walmart U.S.", "Walmart Inc. WMT") == "U.S."
    assert without_company("Sam's Club", "Walmart Inc. WMT") == ""
    assert without_company("Walmart", "Walmart Inc. WMT") == ""
    growth = llm.KpiSpec(
        "advertising_revenue_growth",
        "Advertising Revenue Growth",
        "percent",
        "rate",
        pattern=r"advertising",
    )
    fact = replace(
        _fact(
            "And in International, the advertising business grew nearly 40%.",
            "40",
            "units",
        ),
        kpi="advertising_revenue_growth",
        axis="Product",
        member="Walmart International",
    )
    assert "is not named" in problem(fact, growth, "Walmart")
    (named,) = with_member_names([fact], {}, "Walmart Inc. WMT")
    assert problem(named, growth, "Walmart") is None
    # A short name another segment's name holds names that segment: "U.S."
    # is in "Sam's Club U.S.", whose figure is not Walmart U.S.'s.
    members = ["Walmart U.S.", "Walmart International", "Sam's Club U.S."]
    sams = replace(
        fact,
        quote="Sam's Club U.S. advertising business grew 26%.",
        value=Decimal("26"),
        member="Walmart U.S.",
    )
    (wrong,) = with_member_names([sams], {}, "Walmart Inc. WMT", members)
    assert wrong.member_names == ()
    assert "is not named" in problem(wrong, growth, "Walmart")
    (kept,) = with_member_names([fact], {}, "Walmart Inc. WMT", members)
    assert kept.member_names == ("International",)


def test_a_segment_named_by_its_label_as_filed_is_named():
    from filings.kpis.proposals import with_member_names

    growth = llm.KpiSpec(
        "revenue_growth", "Revenue Growth", "percent", "rate", pattern=r"revenue"
    )
    fact = replace(
        _fact("Revenue for MIS was $871 million, up 19%.", "19", "units"),
        kpi="revenue_growth",
        axis="Business Segment",
        member="Moody's Investors Service",
    )
    assert "is not named" in problem(fact, growth, "Moody's Corporation")
    names = {("Business Segment", "Moody's Investors Service"): ("MIS",)}
    (named,) = with_member_names([fact], names, "Moody's Corporation MCO")
    # And its name without the company's words.
    assert named.member_names == ("MIS", "Investors Service")
    assert problem(named, growth, "Moody's Corporation") is None
    # A name of the company's own words names the company: "S&P" beside S&P
    # Global's Ratings.
    ratings = replace(fact, member="Ratings")
    (kept,) = with_member_names(
        [ratings],
        {("Business Segment", "Ratings"): ("S&P", "S&P Global Ratings")},
        "S&P Global Inc. SPGI",
    )
    assert kept.member_names == ("S&P Global Ratings",)
    # A member's other names are its own axis's: a region of the same name
    # is not named by them.
    (region,) = with_member_names([replace(fact, axis="Geographical")], names, "")
    assert region.member_names == ()


def test_a_kpi_named_after_a_segment_keeps_its_figures_on_the_company():
    from filings.kpis.proposals import on_own_segment

    share = llm.KpiSpec(
        "ma_recurring_revenue_share", "MA Recurring Revenue Share", "percent", "rate"
    )
    growth = llm.KpiSpec("revenue_growth", "Revenue Growth", "percent", "rate")
    fact = replace(
        _fact("Recurring revenue comprised 95% of total MA revenue.", "95", "units"),
        kpi="ma_recurring_revenue_share",
        axis="Business Segment",
        member="Moody's Analytics",
        member_names=("MA",),
    )
    by_kpi = {s.kpi: s for s in (share, growth)}
    (moved,) = on_own_segment([fact], by_kpi)
    assert (moved.axis, moved.member, moved.member_names) == ("", "", ())
    # Another segment's figure of it, and the segment's figure of a KPI
    # that names no segment, stay where the model put them.
    other = replace(fact, member="Moody's Investors Service", member_names=("MIS",))
    revenue = replace(fact, kpi="revenue_growth")
    assert on_own_segment([other, revenue], by_kpi) == [other, revenue]
    # A word of a name is not the name: "Revenue Share" does not name a
    # segment called "Revenue".
    assert on_own_segment(
        [replace(fact, member="Recurring Revenue Fund", member_names=())], by_kpi
    )[0].member


def test_a_heading_on_its_own_line_takes_nothing_from_the_line_before():
    """Walmart's Q4 releases: the quarter's last bullet ends on "the U.S."
    or "VIZIO", and its words are no part of "Full Year Highlights"."""
    for before in (
        "•Walmart agrees to buy VIZIO to further accelerate Walmart Connect in the U.S.",
        "•Completed acquisition of VIZIO",
    ):
        text = (
            f"{before}\nFull Year Highlights\n"
            "•Global advertising business grew 27% to reach $4.4 billion\n"
        )
        quote = "•Global advertising business grew 27% to reach $4.4 billion"
        assert clauses.setting(text, quote).heading == "Full Year Highlights"
    # A heading wrapped over two lines is one heading.
    text = "Net sales grew 4%.\nZentra\nOverseas\n• Net sales grew 5%\n"
    assert clauses.setting(text, "• Net sales grew 5%").heading == "Zentra Overseas"


def test_a_pdf_slide_title_keeps_its_page_number_out():
    """A deck PDF prints the page number beside the slide's title."""
    text = (
        "NP - Not provided 15\n\nZentra Club - quarterly financial highlights 16 "
        "Sales • Comp sales increased 0.3%. • eCommerce sales increased 28%."
    )
    pos = text.find("• eCommerce")
    assert line_title(text, pos) == "Zentra Club - quarterly financial highlights Sales"


def test_a_pdf_page_can_close_with_its_slide_title():
    """pypdf can put a slide's title after its bullets."""
    text = (
        "Sales • Positive comp sales in three of our largest markets. • eCommerce "
        "sales grew 37%. Inventory • Inventory outpaced sales. Zentra Overseas - "
        "quarterly financial highlights\n\nNext page"
    )
    pos = text.find("• eCommerce")
    assert line_title(text, pos) == "Sales"
    assert (
        clauses.closing_title(text, pos)
        == "Zentra Overseas - quarterly financial highlights"
    )
    # After a table's row, the line is a release's page: its closing words
    # are the next section's heading.
    release = (
        "Zentra U.S. Net sales $100.1 $95.2 5.1% • Comp sales grew 4.2% led by "
        "grocery. • eCommerce sales grew 22%. Zentra Overseas"
    )
    assert clauses.closing_title(release, release.find("• eCommerce")) == ""
    # Two figures is a table row, not a page number.
    row = text.replace("Zentra Overseas - quarterly", "Zentra Overseas 12 14 quarterly")
    assert clauses.closing_title(row, row.find("• eCommerce")) == ""


ARPP = llm.KpiSpec(
    "average_revenue_per_person",
    "Average Revenue per Person",
    "usd",
    "flow",
    pattern=r"\bARPP\b|average revenue per person",
)
SALES = llm.KpiSpec(
    "comparable_sales_growth",
    "Comparable Sales Growth",
    "percent",
    "rate",
    pattern=r"comparable sales",
)
AI_REVENUE = llm.KpiSpec(
    "ai_revenue",
    "AI Semiconductor Revenue",
    "usd",
    "flow",
    pattern=r"\bAI\b[^.;]{0,40}revenue|revenue (from|of) (our )?AI",
)
PRODUCTION = llm.KpiSpec(
    "vehicle_production",
    "Vehicle Production",
    "count",
    "flow",
    pattern=r"\bproduc(?:ed|tion)\b",
)


def test_a_label_or_heading_that_is_the_kpi_names_no_part():
    """Meta's 10-Qs label the paragraph "ARPP" over its worldwide ARPP."""
    quote = "During the third quarter of 2026, worldwide ARPP was $17.72."
    fact = _fact(quote, "17.72", scale="units")
    for where in (clauses.Setting(label="ARPP"), clauses.Setting(heading="ARPP")):
        assert problem(fact, ARPP, "Meta Platforms, Inc.", where=where) is None


def test_a_heading_naming_a_segment_beside_the_kpi_is_still_a_part():
    fact = _fact("Comparable sales grew 4.5% in the quarter.", "4.5", scale="units")
    where = clauses.Setting(heading="Walmart U.S. comparable sales")
    why = problem(fact, SALES, "Walmart Inc.", where=where)
    assert why and "a part of the KPI" in why


def test_a_mention_reaching_past_the_kpis_words_keeps_its_part():
    """Broadcom's AI revenue pattern matches "AI networking revenue" whole."""
    fact = _fact("Revenue grew 40% to $3.2 billion.", "3.2", scale="billion")
    where = clauses.Setting(heading="AI networking revenue")
    why = clauses.part_of_kpi(fact, AI_REVENUE, "Broadcom Inc.", where)
    assert why and "networking" in why


def test_a_letters_heading_names_no_part():
    quote = "In Q1, we produced a record 7,535 Model S vehicles for global delivery."
    fact = _fact(quote, "7535", scale="units")
    where = clauses.Setting(heading="Shareholder Letter")
    assert clauses.part_of_kpi(fact, PRODUCTION, "Tesla, Inc.", where) is None


def test_cars_are_the_vehicles_a_vehicle_kpi_counts():
    quote = (
        "First quarter production is expected to be about 7,400 vehicles, which is "
        "significantly higher than the prior quarter production of 6,587 cars."
    )
    fact = _fact(quote, "6587", scale="units")
    assert clauses.counts_something_else(fact, PRODUCTION) is None


def test_a_count_of_something_else_is_quoted_as_printed():
    quote = "We delivered 6,587 cars and trucks in the quarter."
    fact = _fact(quote, "6587", scale="units")
    spec = replace(PRODUCTION, label="Battery Packs", pattern=r"battery packs")
    assert (
        clauses.counts_something_else(fact, spec)
        == 'counts "cars and trucks in the quarter."'
    )


# Backlog 4.5 round 1 (December 2026): a year to date is its own span.

OCF = llm.KpiSpec(
    "operating_cash_flow",
    "Operating Cash Flow",
    "usd",
    "flow",
    pattern=r"cash (?:provided by|from) operat",
)


def test_a_year_to_date_names_its_months():
    nine = _period_fact(
        "Net cash provided by operating activities was $93 million in the first "
        "nine months of 2003.",
        "93",
    )
    assert clauses.longer_span(nine, OCF) == (9, "nine")
    # Already on the nine months, nothing is longer.
    assert clauses.longer_span(replace(nine, months=9), OCF) is None
    assert problem(replace(nine, months=9), OCF, "Acme") is None
    half = _period_fact(
        "In 2021, we have deployed 1.72 GWh of energy storage products through the "
        "second quarter.",
        "1.72",
        2,
    )
    storage = llm.KpiSpec(
        "energy_storage_deployed", "Storage", "gwh", "flow", pattern="deployed"
    )
    assert clauses.longer_span(half, storage) == (6, "six")
    assert (
        clauses.longer_span(replace(half, fiscal_quarter=None, fiscal_half=1), storage)
        is None
    )
    third = replace(
        half,
        fiscal_quarter=3,
        quote="In 2021, we have deployed 3.01 GWh of energy storage products through "
        "the third quarter.",
        value=Decimal("3.01"),
    )
    assert clauses.longer_span(third, storage) == (9, "nine")
    ytd = _period_fact(
        "•Year-to-date, operating cash flow was $2.4 billion and free cash flow was "
        "$2.2 billion",
        "2.2",
        2,
    )
    assert clauses.longer_span(ytd, FCF) == (6, "ytd")
    # A rate's nine months are no quarter either ("Adjusted operating margin
    # ... was 47% for the nine months ended September 30, 2017"), and a
    # balance is the same at either span's end.
    margin = llm.KpiSpec("x", "Margin", "percent", "rate", pattern="margin")
    quote = "Adjusted operating margin was 47% for the nine months ended September 30"
    assert "nine-month" in problem(_period_fact(quote, "47"), margin, "Acme")
    stock = llm.KpiSpec("y", "Members", "count", "stock", pattern="members")
    quote = "We had 9 million members at the end of the first nine months"
    assert clauses.longer_span(_period_fact(quote, "9"), stock) is None


def test_a_pair_of_spans_gives_each_figure_its_own():
    quote = (
        "Net cash provided by operating activities was $5.2 billion and $14.1 billion "
        "for the three and nine months ended September 30, 2026, respectively."
    )
    assert clauses.longer_span(_period_fact(quote, "5.2"), OCF) is None
    assert problem(_period_fact(quote, "5.2"), OCF, "Acme") is None
    assert clauses.longer_span(_period_fact(quote, "14.1"), OCF) == (9, "nine")
    # One span after a comparison is both figures'.
    both = (
        "Net cash provided by operating activities was $2.2 billion versus $1.8 "
        "billion for the nine months ended September 30."
    )
    assert clauses.longer_span(_period_fact(both, "2.2"), OCF) == (9, "nine")


def test_the_quarter_of_a_three_and_six_month_pair_is_no_year():
    tax = llm.KpiSpec(
        "effective_tax_rate",
        "Effective Tax Rate",
        "percent",
        "rate",
        pattern="tax rate",
    )
    quote = (
        "Our effective income tax rates were 34.2% and 33.4% for the three and six "
        "months ended July 31, 2015, respectively, compared to 34.1% for both of the "
        "same periods in the previous fiscal year."
    )
    fact = replace(_period_fact(quote, "34.2", 2), scale="units")
    assert problem(fact, tax, "Acme") is None
    assert "six months'" in problem(replace(fact, value=Decimal("33.4")), tax, "Acme")


def test_a_slide_title_can_close_the_page_after_a_figure():
    """pypdf can end a slide's text on its title and page number, after the
    page's last figure (issue 600)."""
    text = (
        "Opened 4 stores • Leveraged expenses Gross profit rate 26.9%, +17 bps "
        "• Continued inventory management Inventory +2.9% Zentra U.S. 12\nNext"
    )
    assert clauses.closing_title(text, text.find("Gross profit rate")) == "Zentra U.S."


def test_a_slide_title_run_on_after_the_page_before():
    """A PDF runs a slide's title on after the page before's footnote."""
    text = (
        "2 The event reflected two days in Q4 in FY25. 14 Zentra Overseas net "
        "sales • Sales growth led by Brazil • eCommerce sales grew 17%"
    )
    pos = text.find("• eCommerce")
    assert line_title(text, pos) == "Zentra Overseas net sales"


def test_a_paragraph_after_bullets_takes_no_heading_of_theirs():
    """An "About" paragraph that runs on after a page of bullets is under
    no heading of theirs (issue 527)."""
    from filings.kpis.clauses import setting

    text = (
        "U.S. • Comp sales grew 4%. • Opened a distribution center in Chile. "
        + "1 13-week period ended October 25, 2019, excludes fuel. " * 6
        + "NM = Not meaningful\n\n4 NYSE: ZEN November 14, 2019 About Zentra "
        "Zentra Inc. helps people save money. Each week, nearly 275 million "
        "customers visit our stores."
    )
    quote = "Each week, nearly 275 million customers visit our stores."
    assert setting(text, quote).heading == ""


def test_an_editorial_label_is_no_paragraph_label():
    from filings.kpis.clauses import _paragraph_label

    text = (
        "Editor’s note: This is the text of the remarks as prepared.\n"
        "Our models now process 7 billion tokens per minute."
    )
    assert _paragraph_label(text, text.find("Our models")) == ""
    assert _paragraph_label(text, text.find("This is")) == ""


def test_excluding_a_named_business_is_organic():
    """Growth without an acquisition is organic (owner decision)."""
    organic = llm.KpiSpec(
        "organic_revenue_growth",
        "Organic Revenue Growth",
        "percent",
        "rate",
        pattern=r"revenue",
    )
    quote = (
        "Consolidated revenue grew 34% year-over-year to $12.0 billion, "
        "including the contribution from ZenWare, and was up 11% "
        "year-over-year, excluding ZenWare."
    )
    assert _why(organic, quote, "11", scale="units") is None
    assert clauses.ORGANIC_BASIS.search("excluding the Memory Products Group segment")
    assert not clauses.ORGANIC_BASIS.search("excluding the impact of fuel")
    # An initialism names a cost or an item, not a business.
    assert clauses.ORGANIC_BASIS.search("up 11% year-over-year, excluding VMware")
    for item in ("excluding TAC", "excluding ZEV credits", "excluding SBC"):
        assert not clauses.ORGANIC_BASIS.search(f"revenue grew 20% {item}"), item


def test_a_weekly_frequency_counts_the_kpi_named_before_it():
    """ "serves customers ... 200 million times per week" counts customer
    visits, a floor (owner decision on issue 526)."""
    quote = (
        "Zentra Stores serves customers and members more than 200 million times "
        "per week at more than 8,400 retail units."
    )
    company = "Zentra Stores, Inc."
    assert _why(CUSTOMERS, quote, "200", company, scale="millions") is None
    other = "Zentra served customers 200 million meals per week."
    assert _why(CUSTOMERS, other, "200", company, scale="millions")


def test_new_units_count_openings_not_the_balance():
    warehouses = llm.KpiSpec(
        "warehouse_count", "Warehouse Count", "count", "stock", pattern="warehouses?"
    )
    plan = "We plan to open 30 to 36 new warehouses in 2027."
    assert "counts additions" in _why(
        warehouses, plan, "30", scale="units", kind="guidance"
    )
    level = "We operate 663 warehouses worldwide."
    assert _why(warehouses, level, "663", scale="units") is None


def test_a_cumulative_total_is_no_periods_flow():
    buybacks = llm.KpiSpec(
        "share_repurchases", "Share Repurchases", "usd", "flow", pattern="repurchas"
    )
    for quote, value in [
        (
            "To date, we have repurchased 2.1 million shares for a total cost of "
            "approximately $24.6 million.",
            "24.6",
        ),
        (
            "Through the third quarter, we have repurchased an aggregate of 24.5 "
            "million shares for $500 million.",
            "500",
        ),
    ]:
        assert "a cumulative total" in _why(
            buybacks, quote, value, scale="millions"
        ), quote
    capex = llm.KpiSpec(
        "capital_expenditures",
        "Capital Expenditures",
        "usd",
        "flow",
        pattern="capital expenditures",
    )
    both = (
        "During the quarter, the Company spent $1,533 million repurchasing an "
        "aggregate of 6.4 million shares and $106 million in capital expenditures."
    )
    assert _why(capex, both, "106", scale="millions") is None


def test_forecasts_recalled_based_on_or_said_in_words_are_dropped():
    tax = llm.KpiSpec(
        "effective_tax_rate",
        "Effective Tax Rate",
        "percent",
        "rate",
        pattern="tax rates?",
    )
    recalled = (
        "Our outlook for GAAP and non-GAAP tax rates for the second quarter and "
        "annual fiscal 2027 were both between 15 percent and 17 percent."
    )
    assert "an outlook recalled" in _why(
        tax, recalled, "15", scale="units", kind="guidance"
    )
    raised = "Our outlook for the tax rate was raised to 15 percent."
    assert _why(tax, raised, "15", scale="units", kind="guidance") is None
    base = (
        "The Company's fiscal year guidance is based on the following FY26 "
        "figures: Net sales: $642.6 billion and adjusted EPS: $2.22."
    )
    assert "the base of the forecast" in _why(
        NG_EPS, base, "2.22", scale="units", kind="guidance"
    )
    margin = llm.KpiSpec(
        "gross_margin", "Gross Margin", "percent", "rate", pattern="gross margins?"
    )
    words = "For fiscal year 2027, we expect gross margins to be in the mid-70% range."
    assert "a range in words" in _why(
        margin, words, "70", scale="units", kind="guidance"
    )


def test_growth_over_another_quarter_is_sequential():
    growth = llm.KpiSpec(
        "revenue_growth", "Revenue Growth", "percent", "rate", pattern="revenue"
    )
    quote = "Zentra expects revenue in the third quarter to be up 5 to 7 percent over the second quarter."
    assert _why(growth, quote, "5", scale="units", kind="guidance") == (
        "a change from the previous quarter"
    )


def test_a_tax_rate_stated_as_a_benefit_after_it_is_negative():
    tax = llm.KpiSpec(
        "effective_tax_rate",
        "Effective Tax Rate",
        "percent",
        "rate",
        pattern="tax rate",
    )
    fact = replace(
        _fact(
            "GAAP effective tax rate for the third quarter was a 4.8 percent benefit.",
            "4.8",
            "units",
        ),
        kpi="effective_tax_rate",
    )
    assert clauses.stated_as_benefit(fact, tax)


def test_a_rate_for_a_listed_cut_beside_the_answered_one_is_added():
    """ "92% in the U.S. and Canada and 89% worldwide" answered for the
    worldwide figure only gives the region's too (issue 599)."""
    from filings.kpis.proposals import with_listed_cuts

    renewal = llm.KpiSpec(
        "renewal_rate", "Renewal Rate", "percent", "rate", pattern="renewal rates?"
    )
    quote = (
        "At the end of the first quarter, our member renewal rates were 92% in "
        "the U.S. and Canada and 89% worldwide."
    )
    fact = replace(_fact(quote, "89", "units"), kpi="renewal_rate")
    segments = [("Geographical", "Canada"), ("Geographical", "U.S. and Canada")]
    out = with_listed_cuts([fact], {"renewal_rate": renewal}, segments, {}, "Zentra")
    assert [(p.member, p.value) for p in out] == [
        ("", Decimal("89")),
        ("U.S. and Canada", Decimal("92")),
    ]
    # Answered for both, nothing is added.
    both = [
        fact,
        replace(
            fact, value=Decimal("92"), axis="Geographical", member="U.S. and Canada"
        ),
    ]
    assert (
        len(with_listed_cuts(both, {"renewal_rate": renewal}, segments, {}, "Zentra"))
        == 2
    )
    # An amount is not read this way.
    sales = replace(_fact("Sales were $5 billion, 30% in Canada.", "5"), kpi="revenue")
    assert with_listed_cuts([sales], {"revenue": REVENUE}, segments, {}, "Zentra") == [
        sales
    ]


def test_mwh_is_a_thousandth_of_a_gwh():
    from filings.kpis.proposals import check

    storage = llm.KpiSpec(
        "energy_storage_deployed",
        "Energy Storage Deployed",
        "gwh",
        "flow",
        pattern=r"storage (?:products? )?deploy|deployed [\d.,]+ ?[GM]Wh",
    )
    quote = "In the first quarter, we deployed 846 MWh of energy storage products."
    for answered in ("0.846", "846"):
        fact = replace(
            _fact(quote, answered, "units"),
            kpi="energy_storage_deployed",
            fiscal_quarter=1,
        )
        candidate = check(fact, storage, quote, date(2027, 4, 25), None)
        assert candidate.dropped is None, candidate.dropped
        assert candidate.value == Decimal("0.846")


def test_the_rate_a_year_exited_on_is_no_year_result():
    growth = llm.KpiSpec(
        "revenue_growth", "Revenue Growth", "percent", "rate", pattern="revenue"
    )
    quote = (
        "◦Accelerated our growth, exiting the year with 12% revenue growth, up "
        "from 6% in 2022;"
    )
    fact = replace(_fact(quote, "12", scale="units"), fiscal_quarter=None)
    assert "exited on" in problem(fact, growth, "Acme Inc.")
    # The quarter's figure stays.
    assert problem(_fact(quote, "12", scale="units"), growth, "Acme Inc.") is None


# Backlog 4.7 review (December 2026): a span named before the figures, or by
# the heading over them.

DELIVERIES = llm.KpiSpec(
    "vehicle_deliveries",
    "Vehicle Deliveries",
    "count",
    "flow",
    pattern=r"\bdeliver(?:ed|ies|ing|y)?\b",
)


def test_a_pair_of_spans_before_the_figures_gives_each_its_own():
    quote = (
        "During the three and six months ended June 30, 2013, we delivered 5,168 "
        "and 10,069 Model S vehicles, respectively."
    )
    first = _period_fact(quote, "5168", 2)
    assert clauses.longer_span(first, DELIVERIES) is None
    assert clauses.longer_span(_period_fact(quote, "10069", 2), DELIVERIES) == (
        6,
        "six",
    )
    nine = quote.replace("six", "nine").replace("June 30", "September 30")
    assert clauses.longer_span(_period_fact(nine, "10069", 3), DELIVERIES) == (
        9,
        "nine",
    )


AZURE_GROWTH = llm.KpiSpec(
    "azure_revenue_growth", "Azure Revenue Growth", "percent", "rate", pattern="azure"
)

MDNA = """SEGMENT RESULTS OF OPERATIONS
Three Months Ended March 31, 2020 Compared with Three Months Ended March 31, 2019
Intelligent Cloud
Azure revenue grew 59%, due to higher consumption.
PART I
Item 2
Nine Months Ended March 31, 2020 Compared with Nine Months Ended March 31, 2019
Intelligent Cloud
Azure revenue grew 60%, due to higher consumption.
OPERATING EXPENSES
Azure revenue grew 61% in a table's note.
"""


def test_a_span_heading_names_the_months_of_the_sentences_under_it():
    quarter = "Azure revenue grew 59%, due to higher consumption."
    nine = "Azure revenue grew 60%, due to higher consumption."
    assert clauses.heading_months(MDNA, quarter) == 3
    # "PART I", a page's running title, ends no section.
    assert clauses.heading_months(MDNA, nine) == 9
    # A section heading in capitals does.
    assert (
        clauses.heading_months(MDNA, "Azure revenue grew 61% in a table's note.")
        is None
    )
    fact = replace(_period_fact(nine, "60", 3), scale="units")
    assert clauses.problem(fact, AZURE_GROWTH, "Acme", full_text=MDNA) == (
        "under a nine-month heading"
    )
    fact = replace(_period_fact(quarter, "59", 3), scale="units")
    assert clauses.problem(fact, AZURE_GROWTH, "Acme", full_text=MDNA) is None
    # A sentence's own period wins over the heading.
    own = "Azure revenue grew 60% in the third quarter."
    assert clauses.heading_months(MDNA.replace(nine, own), own) is None


MOODYS_MDNA = """Nine months ended September 30, 2023 compared with nine months ended September 30, 2022
GLOBAL REVENUE
MOODY'S ANALYTICS REVENUE
Three months ended September 30, 2023-----------------------------2022
The 13% increase in global MA revenue reflects growth in the U.S.
MOODY'S ANALYTICS REVENUE
Nine months ended September 30, 2023-----------------------------2022
______________________________________________________
MA: Global revenue ⇑ $205 million
The 10% increase in global MA revenue reflects growth in the U.S.
"""


def test_a_table_header_set_as_a_line_is_a_span_heading():
    # Moody's 10-Q MD&A sets each section's span and years, joined by a
    # rule, under its heading in capitals, which ends the comparison above.
    quarter = "The 13% increase in global MA revenue reflects growth in the U.S."
    nine = "The 10% increase in global MA revenue reflects growth in the U.S."
    assert clauses.heading_months(MOODYS_MDNA, quarter) == 3
    assert clauses.heading_months(MOODYS_MDNA, nine) == 9
    assert (
        clauses.heading_months(
            "Nine months ended September 30, 2023 and 2022 was comprised as follows:\n"
            + nine,
            nine,
        )
        is None
    )
