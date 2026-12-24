"""The second question asked about a kept proposal, and how its answer is read."""

from dataclasses import replace
from decimal import Decimal

from filings.kpis import clauses, llm, verify

REVENUE = llm.KpiSpec("revenue", "Revenue", "usd", "flow", "Total revenue")
NG_INCOME = llm.KpiSpec("non_gaap_net_income", "Non-GAAP Net Income", "usd", "flow")
MEMBERS = llm.KpiSpec("paid_memberships", "Paid Memberships", "count", "stock")
ADDITIONS = llm.KpiSpec("paid_net_additions", "Paid Net Additions", "count", "flow")
MARGIN = llm.KpiSpec("operating_margin", "Operating Margin", "percent", "rate")


def _fact(
    quote, value, scale="millions", kind="actual", quarter=3, low=None, high=None
):
    return llm.Proposal(
        "x",
        kind,
        2026,
        quarter,
        None,
        None if value is None else Decimal(value),
        None if low is None else Decimal(low),
        None if high is None else Decimal(high),
        scale,
        quote,
    )


def _answer(
    what="the figure",
    basis="unstated",
    period="a quarter",
    timing="result",
    subject="revenue of the Education segment",
):
    return {
        "subject": subject,
        "is": what,
        "basis": basis,
        "period": period,
        "timing": timing,
    }


def test_the_number_is_marked_with_its_currency_and_scale():
    quote = "Revenue for this segment decreased 0.5% to $330.2 million."
    assert verify.marked(quote, _fact(quote, "330.2"), False) == (
        "Revenue for this segment decreased 0.5% to [[$330.2 million]]."
    )


def test_a_range_marks_both_ends():
    quote = "We expect revenue of $73 billion to $76 billion."
    fact = _fact(quote, None, "billions", "guidance", low="73", high="76")
    assert verify.marked(quote, fact, False) == (
        "We expect revenue of [[$73 billion]] to [[$76 billion]]."
    )


def test_a_percentage_is_marked_and_not_the_amount_beside_it():
    quote = "Operating margin was 31.1% on revenue of $403.7 million."
    assert "[[31.1%]]" in verify.marked(quote, _fact(quote, "31.1", "units"), True)


def test_the_prompt_shows_the_text_before_and_the_claim():
    quote = "Revenue for this segment decreased 0.5% to $330.2 million."
    text = f"Results by segment follow. Education {quote} Margins held."
    asked = verify.prompt(
        "Acme Inc.", _fact(quote, "330.2"), REVENUE, text, "fiscal 2026 Q3"
    )
    assert 'Before: "...Results by segment follow. Education"' in asked
    assert (
        "[[$330.2 million]] is Acme Inc.'s Revenue (Total revenue), a result for fiscal 2026 Q3."
        in asked
    )
    # The instructions open every request unchanged, so the server reuses them.
    assert asked.startswith(verify.INSTRUCTIONS)


def test_the_level_a_growth_sentence_reaches_is_no_change():
    volume = llm.KpiSpec(
        "gross_dollar_volume",
        "Gross Dollar Volume",
        "usd",
        "flow",
        pattern=r"gross dollar volume",
    )
    quote = "A 13% increase in gross dollar volume, on a local currency basis, to $4.7 trillion."
    fact = _fact(quote, "4.7", "trillions")
    answer = _answer(
        "a change", subject="gross dollar volume growth on a local currency basis"
    )
    assert verify.objection(answer, fact, volume) is None
    # The rate itself is a change.
    fact = _fact(quote, "13", "units")
    assert verify.objection(answer, fact, volume)


def test_a_kpi_that_is_a_part_by_name_is_not_a_part_of_itself():
    # The KPI is itself a part of a larger total; a subject naming it as
    # such describes this KPI, not a part of it.
    fact = _fact("q", "1")
    euv = llm.KpiSpec(
        "euv_bookings", "EUV Net Bookings", "usd", "flow", pattern=r"\beuv\b"
    )
    subject = "EUV portion of quarterly net bookings"
    assert verify.objection(_answer("a part", subject=subject), fact, euv) is None
    platform = llm.KpiSpec(
        "loan_platform_volume",
        "Loan Platform Business Originations",
        "usd",
        "flow",
        pattern=r"loan platform",
    )
    subject = "Loan Platform Business originations included in total loan originations"
    assert verify.objection(_answer("a part", subject=subject), fact, platform) is None
    us = llm.KpiSpec(
        "us_commercial_revenue",
        "U.S. Commercial Revenue",
        "usd",
        "flow",
        pattern=r"u\.s\. commercial revenue",
    )
    subject = "U.S. commercial revenue"
    assert verify.objection(_answer("a part", subject=subject), fact, us) is None
    # A part the KPI's name does not hold is still a part.
    share = llm.KpiSpec(
        "advanced_share",
        "Advanced Technologies (7nm and below) Share of Wafer Revenue",
        "percent",
        "rate",
        pattern=r"advanced technolog",
    )
    subject = "advanced technologies' share of total wafer revenue"
    assert verify.objection(_answer("a part", subject=subject), fact, share) is None
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern=r"revenues?")
    comps = llm.KpiSpec(
        "comparable_sales_growth",
        "Comparable Sales Growth",
        "percent",
        "rate",
        "Comparable sales growth excluding fuel, for Zentra U.S. and Zentra Club",
        pattern=r"comp(?:arable)? sales",
    )
    subject = "Zentra U.S. comparable sales growth"
    assert verify.objection(_answer("a part", subject=subject), fact, comps)
    subject = "AI semiconductor revenue"
    assert verify.objection(_answer("a part", subject=subject), fact, revenue)


def test_a_part_counts_only_when_the_subject_names_one():
    fact = _fact("q", "1")
    assert verify.objection(_answer("a part"), fact, REVENUE).startswith("a part")
    assert verify.objection(
        _answer("a part", subject="a charge included in net loss"), fact, REVENUE
    )
    # "net income of the company" is the whole figure, whatever it is called.
    for subject in ("net income of the company", "free cash flow of NETFLIX INC"):
        assert (
            verify.objection(_answer("a part", subject=subject), fact, REVENUE) is None
        )
    assert verify.objection(_answer(subject="total revenue"), fact, REVENUE) is None


def test_the_subject_is_judged_before_the_class():
    fact = _fact("q", "1")
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
    segment = _answer(
        "the figure", subject="revenue of the Information & Media segment"
    )
    assert verify.objection(segment, fact, revenue).startswith("a part")
    other = _answer("the figure", subject="cash flow from operations of the company")
    assert verify.objection(other, fact, revenue).startswith("another measure")
    # The company's own name is not a part: "Platforms" in Meta's.
    meta = _answer("a part", subject="income from operations of Meta Platforms, Inc.")
    income = llm.KpiSpec(
        "operating_income",
        "Operating Income",
        "usd",
        "flow",
        pattern="income from operations",
    )
    assert verify.objection(meta, fact, income, "Meta Platforms, Inc.") is None
    assert (
        verify._without_company("net income of NETFLIX INC", "NETFLIX INC")
        == "net income of"
    )
    # Every word of the label names the KPI too.
    tokens = llm.KpiSpec(
        "api_tokens_per_minute",
        "API Tokens per Minute",
        "count",
        "rate",
        pattern="tokens per minute",
    )
    gemini = _answer(subject="API tokens processed by Gemini models per minute")
    assert verify.objection(gemini, fact, tokens) is None
    # A per-share figure's subject is the line it is per share of.
    eps = llm.KpiSpec(
        "non_gaap_eps_diluted",
        "Non-GAAP Diluted EPS",
        "usd_per_share",
        "rate",
        pattern="per share",
    )
    assert (
        verify.objection(_answer(subject="non-GAAP net income of Visa"), fact, eps)
        is None
    )


def test_another_measure_is_one_the_kpi_does_not_name():
    fact = _fact("q", "1")
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
    assert verify.objection(
        _answer("another measure", subject="number of employees"), fact, revenue
    )
    assert (
        verify.objection(
            _answer("another measure", subject="total revenue"), fact, revenue
        )
        is None
    )


def test_a_change_must_be_named_and_is_the_figure_of_a_kpi_that_is_one():
    fact = _fact("q", "1")
    change = _answer("a change", subject="increase in revenue")
    assert verify.objection(change, fact, REVENUE)
    assert verify.objection(change, fact, ADDITIONS) is None
    level = _answer("a change", subject="free cash flow of the company")
    assert verify.objection(level, fact, REVENUE) is None


def test_the_other_basis_counts_when_the_subject_says_it():
    fact = _fact("q", "1")
    assert verify.objection(
        _answer(basis="non-GAAP", subject="non-GAAP revenue"),
        fact,
        REVENUE,
        section="non-gaap",
    )
    assert (
        verify.objection(
            _answer(basis="non-GAAP", subject="total company revenue"), fact, REVENUE
        )
        is None
    )
    adjusted = _answer(basis="non-GAAP", subject="adjusted operating margin guidance")
    # Printed above "Adjusted Operating Margin guidance 44% to 46%": the
    # neighbour's basis, not this sentence's.
    plain = _fact("Operating margin guidance 37% to 39%", None, low="37", high="39")
    assert verify.objection(adjusted, plain, MARGIN) is None
    said = _fact("Adjusted operating margin was 50.7%", "50.7")
    assert verify.objection(adjusted, said, MARGIN)
    assert verify.objection(
        _answer(basis="GAAP", subject="GAAP net income"), fact, NG_INCOME
    )
    assert (
        verify.objection(
            _answer(basis="non-GAAP", subject="adjusted net income"), fact, NG_INCOME
        )
        is None
    )
    # A KPI with no basis of its own takes either.
    assert (
        verify.objection(
            _answer(basis="non-GAAP", subject="adjusted members"), fact, MEMBERS
        )
        is None
    )


def test_a_flow_must_cover_its_period_as_the_subject_says():
    quarter, year = _fact("q", "1"), _fact("q", "1", quarter=None)
    nine = _answer(period="nine months", subject="revenue for the nine months")
    assert verify.objection(nine, quarter, REVENUE)
    assert (
        verify.objection(
            _answer(period="nine months", subject="revenue"), quarter, REVENUE
        )
        is None
    )
    trailing = _answer(
        period="trailing or annualized", subject="trailing twelve months free cash flow"
    )
    assert verify.objection(trailing, year, REVENUE)
    full = _answer(period="a full year", subject="full-year revenue")
    assert verify.objection(full, quarter, REVENUE)
    assert verify.objection(
        _answer(period="a quarter", subject="quarterly revenue"), year, REVENUE
    )
    # A balance at year end is the fourth quarter's and the year's alike.
    assert verify.objection(full, quarter, MEMBERS) is None
    assert verify.objection(full, quarter, MARGIN) is None


def test_a_year_to_date_the_checks_placed_keeps_their_words_for_it():
    # "through the third quarter" names a quarter and is the nine months the
    # checks moved the figure onto.
    nine = replace(_fact("q", "3.01", quarter=3), months=9)
    said = _answer(
        period="a quarter", subject="energy storage deployed through the third quarter"
    )
    assert verify.objection(said, nine, REVENUE) is None
    assert verify.objection(
        _answer(period="a quarter", subject="third quarter revenue"), nine, REVENUE
    )


def test_a_forecast_or_hypothetical_must_be_named():
    result = _fact("q", "1")
    assert verify.objection(
        _answer(timing="forecast", subject="expected revenue"), result, REVENUE
    )
    assert (
        verify.objection(
            _answer(timing="forecast", subject="total revenue"), result, REVENUE
        )
        is None
    )
    assert verify.objection(
        _answer(timing="hypothetical", subject="what revenue would have been"),
        result,
        REVENUE,
    )


def test_a_failed_request_rejects_nothing():
    def ask(text, schema):
        raise RuntimeError("server down")

    stats: dict[str, int] = {}
    quote = "Revenue was $5 million."
    assert (
        verify.verify(ask, "Acme", _fact(quote, "5"), REVENUE, quote, "Q3", stats)
        is None
    )
    assert stats == {"verified": 1, "failed": 1}


def test_an_answer_that_is_no_object_rejects_nothing():
    # A server that ignores the schema can answer "null" or a list, and the
    # cache then keeps it: the run goes on and the fact is kept.
    quote = "Revenue was $5 million."
    for answer in (None, [], "the figure"):
        stats: dict[str, int] = {}
        why = verify.verify(
            lambda text, schema: answer,
            "Acme",
            _fact(quote, "5"),
            REVENUE,
            quote,
            "Q3",
            stats,
        )
        assert why is None
        assert stats == {"verified": 1, "failed": 1}


def test_a_rejected_key_stops_the_run():
    import pytest

    def rejected(text, schema):
        raise llm.ConfigError("401")

    quote = "Revenue was $5 million."
    with pytest.raises(llm.ConfigError):
        verify.verify(rejected, "Acme", _fact(quote, "5"), REVENUE, quote, "Q3")


def test_an_objection_names_the_verifier():
    quote = "Revenue for this segment was $5 million."
    why = verify.verify(
        lambda text, schema: _answer("a part"),
        "Acme",
        _fact(quote, "5"),
        REVENUE,
        quote,
        "Q3",
    )
    assert why == "verifier: a part: revenue of the Education segment"


def test_where_the_kpi_is_booked_does_not_make_it_a_part():
    tac = llm.KpiSpec(
        "traffic_acquisition_costs",
        "Traffic Acquisition Costs",
        "usd",
        "flow",
        pattern=r"\bTAC\b|traffic acquisition costs?",
    )
    fact = _fact(
        "Cost of revenues was $71.9 billion, consisting of TAC of $30.1 billion", "30.1"
    )
    booked = _answer("a part", subject="TAC included in cost of revenues")
    assert verify.objection(booked, fact, tac) is None
    # A part named before the KPI is still one.
    one_time = _answer("a part", subject="one-time TAC included in cost of revenues")
    assert verify.objection(one_time, fact, tac).startswith("a part")


def test_a_part_the_subject_names_counts_whatever_its_words():
    fact = _fact("q", "1")
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
    for subject in (
        "AI semiconductor revenue",
        "global revenue of Moody's Analytics",
        "currency impact on revenue",
    ):
        assert verify.objection(
            _answer("a part", subject=subject), fact, revenue, "Moody's Corp"
        ).startswith("a part"), subject
    # The whole, in any words: no part is named.
    for subject in (
        "total company revenue for the third quarter",
        "net revenue from continuing operations",
        "consolidated revenue of the company",
    ):
        assert (
            verify.objection(_answer("a part", subject=subject), fact, revenue) is None
        ), subject
    # A part is not the class "another measure", which needs no part.
    tokens = _answer(
        "another measure", subject="revenue processed by the Gemini models"
    )
    assert verify.objection(tokens, fact, revenue) is None


def test_a_region_is_a_part_unless_it_is_left_out():
    fact = _fact("q", "1")
    members = llm.KpiSpec(
        "total_memberships",
        "Total Streaming Memberships",
        "count",
        "stock",
        pattern="membership",
    )
    for subject in ("U.S. domestic streaming membership base", "membership in the US"):
        assert verify.objection(_answer(subject=subject), fact, members).startswith(
            "a part"
        ), subject
    for subject in (
        "worldwide membership, U.S. and international",
        "membership excluding international",
        "membership reported under U.S. GAAP",
        "membership that grew for us",
    ):
        assert (
            verify.objection(_answer(subject=subject), fact, members) is None
        ), subject


def test_what_was_added_is_no_count_at_the_end():
    fact = _fact("q", "1")
    customers = llm.KpiSpec(
        "customer_count", "Customers", "count", "stock", pattern="customers?"
    )
    for subject in ("net new customers added in Q3", "new customers in the quarter"):
        assert verify.objection(_answer(subject=subject), fact, customers).startswith(
            "a change"
        )
    assert (
        verify.objection(_answer(subject="customers at quarter end"), fact, customers)
        is None
    )


def test_a_non_gaap_kpi_needs_a_non_gaap_word_somewhere():
    eps = llm.KpiSpec(
        "non_gaap_eps_diluted",
        "Non-GAAP Diluted EPS",
        "usd_per_share",
        "rate",
        pattern="per share",
    )
    fact = _fact(
        "Net income was $12,610 million, or $28.44 per diluted share.", "28.44", "units"
    )
    plain = _answer(subject="net income per diluted share of the company")
    assert verify.objection(plain, fact, eps).startswith("no non-GAAP basis")
    # Said by the verifier, the section, or the sentence: kept.
    assert verify.objection({**plain, "basis": "non-GAAP"}, fact, eps) is None
    assert verify.objection(plain, fact, eps, section="non-gaap") is None
    adjusted = _fact("Adjusted EPS of $0.44", "0.44", "units")
    assert verify.objection(plain, adjusted, eps) is None


def test_a_twin_under_a_non_gaap_heading_needs_only_the_class():
    income = llm.KpiSpec(
        "operating_income",
        "Operating Income",
        "usd",
        "flow",
        pattern="operating income",
    )
    fact = _fact("Operating income was $2,862 million.", "2862")
    answer = _answer(basis="non-GAAP", subject="operating income of the company")
    assert verify.objection(answer, fact, income, section="non-gaap").startswith(
        "a non-GAAP figure"
    )
    assert verify.objection(answer, fact, income) is None
    # Revenue is mostly the same on both bases.
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
    answer = _answer(basis="non-GAAP", subject="net revenue of the company")
    assert verify.objection(answer, fact, revenue, section="non-gaap") is None


def test_a_fiscal_year_is_twelve_months():
    fact = _fact("q", "3.4", "billions", quarter=None)
    answer = _answer(
        period="trailing or annualized", subject="company revenue for the twelve months"
    )
    assert verify.objection(answer, fact, REVENUE) is None
    trailing = {**answer, "subject": "trailing twelve months revenue"}
    assert verify.objection(trailing, fact, REVENUE).startswith("trailing")
    assert verify.objection(answer, _fact("q", "3.4", "billions"), REVENUE).startswith(
        "trailing"
    )


def test_an_amount_as_a_share_of_revenue_names_a_margin():
    margin = llm.KpiSpec(
        "operating_margin",
        "Operating Margin",
        "percent",
        "rate",
        pattern="operating margin",
    )
    fact = _fact("q", "30.3", "units")
    answer = _answer(subject="operating income as a percentage of net revenue")
    assert verify.objection(answer, fact, margin) is None
    assert verify.objection(_answer(subject="operating income"), fact, margin)


def test_a_figure_in_billions_is_not_the_digit_of_a_quarter():
    quote = "In Q3, our 29 million streaming members enjoyed over 3 billion hours."
    assert "[[3 billion]]" in verify.marked(quote, _fact(quote, "3", "billions"), False)


def test_a_change_in_revenue_names_revenue_growth():
    from filings.kpis.verify import _names_kpi

    growth = llm.KpiSpec(
        "revenue_growth",
        "Revenue Growth",
        "percent",
        "rate",
        pattern=r"(revenues?|net sales)(?:[^.;]|\.(?=\d)){0,120}?\b(grow|growth|up\b)",
    )
    assert _names_kpi(growth, "change in total company revenue")
    # The measure alone is enough: grounding found the rate printed as a
    # percentage beside its change ("revenue for 2009 to decline by 7%").
    assert _names_kpi(growth, "revenue for 2009")
    assert not _names_kpi(growth, "change in operating income")


def test_a_growth_subject_with_a_ticker_or_year_over_year_is_the_whole():
    from filings.kpis.verify import objection

    growth = llm.KpiSpec(
        "revenue_growth",
        "Revenue Growth",
        "percent",
        "rate",
        "Change in revenue from the same period a year earlier, as reported",
        r"(revenues?|net sales)(?:[^.;]|\.(?=\d)){0,120}?\b(grow|growth|up\b|down\b)",
    )
    fact = llm.Proposal(
        "x",
        "actual",
        2012,
        3,
        None,
        Decimal(-25),
        None,
        None,
        "units",
        "AMD revenue $1.27 billion, down 10% quarter-over-quarter and 25% year-over-year",
        "",
    )
    answer = {
        "subject": "year-over-year change in AMD's revenue",
        "is": "a part",
        "basis": "unstated",
        "period": "a quarter",
        "timing": "result",
    }
    assert objection(answer, fact, growth, "ADVANCED MICRO DEVICES INC AMD") is None
    answer["subject"] = "year-over-year change in Data Center revenue"
    assert objection(answer, fact, growth, "ADVANCED MICRO DEVICES INC AMD")


def test_an_amount_called_gross_margin_names_gross_profit():
    from filings.kpis.verify import _names_kpi

    profit = llm.KpiSpec(
        "gross_profit",
        "Gross Profit",
        "usd",
        "flow",
        pattern=r"gross profit|gross margin(?:[^.;%$€£¥]|\.(?=\d)){0,40}?[$€£¥]",
    )
    assert _names_kpi(profit, "GAAP gross margin of the company")
    margin = llm.KpiSpec(
        "gross_margin", "Gross Margin", "percent", "rate", pattern=r"gross margin"
    )
    assert _names_kpi(margin, "gross margin of the company")


def test_ebitda_as_a_share_of_revenue_names_its_margin():
    from filings.kpis.verify import _names_kpi

    margin = llm.KpiSpec(
        "adjusted_ebitda_margin",
        "Adjusted EBITDA Margin",
        "percent",
        "rate",
        pattern=r"ebitda margin",
    )
    assert _names_kpi(margin, "Adjusted EBITDA as a percentage of revenue")
    assert not _names_kpi(margin, "Adjusted EBITDA")


def test_a_rate_kpis_own_name_is_no_change():
    # The pattern as the catalog has it: the label holds the word "rate".
    tac = llm.KpiSpec("tac_rate", "TAC Rate", "percent", "rate", pattern=r"\bTAC\b")
    fact = _fact("The TAC rate decreased from 21.4% to 20.7%.", "20.7", "units")
    answer = _answer("a change", subject="TAC rate of the company")
    assert verify.objection(answer, fact, tac) is None


def test_a_rate_stated_for_both_bases_is_no_gaap_figure():
    rate = llm.KpiSpec(
        "non_gaap_effective_tax_rate",
        "Non-GAAP Effective Tax Rate",
        "percent",
        "rate",
        pattern=r"non-gaap.{0,40}tax rates?",
    )
    fact = _fact(
        "Our GAAP and non-GAAP effective tax rates were 20 percent.", "20", "units"
    )
    answer = _answer(basis="GAAP", subject="GAAP effective tax rate of the company")
    assert verify.objection(answer, fact, rate) is None


def test_a_count_named_in_the_quotes_words_is_the_kpi():
    members = llm.KpiSpec(
        "total_memberships",
        "Total Streaming Memberships",
        "count",
        "stock",
        pattern=r"\d(\.\d+)? ?(million|m) (global |streaming |total )*members(hips)?\b",
    )
    fact = _fact("We ended 2013 with over 44 million members.", "44")
    assert (
        verify.objection(_answer(subject="members of the company"), fact, members)
        is None
    )
    other = _answer(subject="hours streamed by the company")
    assert verify.objection(other, fact, members)


def test_a_basis_clause_states_the_non_gaap_basis():
    twin = llm.KpiSpec(
        "non_gaap_operating_income",
        "Non-GAAP Operating Income",
        "usd",
        "flow",
        pattern="non-gaap operating income",
    )
    fact = _fact(
        "Operating income before special items was $1.2 billion.", "1.2", "billions"
    )
    answer = _answer(subject="operating income of the company before special items")
    assert verify.objection(answer, fact, twin) is None


def test_a_currency_names_no_region():
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
    fact = _fact("Fourth quarter revenue was US$26.0 billion.", "26.0", "billions")
    for subject in (
        "fourth quarter revenue in US dollars",
        "revenue in U.S. dollar terms",
    ):
        assert (
            verify.objection(_answer(subject=subject), fact, revenue) is None
        ), subject
    assert "a part" in verify.objection(_answer(subject="U.S. revenue"), fact, revenue)


def test_a_kpi_named_after_the_company_keeps_the_name():
    # The company's own name is taken out of the description so "income of
    # Acme Holdings" is not a part; a KPI whose label carries that name
    # ("Acme Cloud Gross Margin") needs it to be named.
    cloud_margin = llm.KpiSpec(
        "acme_cloud_gross_margin",
        "Acme Cloud Gross Margin",
        "percent",
        "rate",
        pattern=r"acme cloud gross margin",
    )
    fact = _fact(
        "Acme Cloud gross margin percentage should be roughly 70%.",
        "70",
        scale="",
        kind="guidance",
    )
    answer = _answer(subject="Acme Cloud gross margin percentage", timing="forecast")
    assert verify.objection(answer, fact, cloud_margin, company="ACME CORP") is None
    # Another of the company's lines is still another measure.
    other = _answer(subject="Acme Cloud revenue growth", timing="forecast")
    assert verify.objection(other, fact, cloud_margin, company="ACME CORP")


COMP = llm.KpiSpec(
    "comparable_sales_growth",
    "Comparable Sales Growth",
    "percent",
    "rate",
    pattern=r"comp(?:arable)? sales",
)


def test_a_segments_name_is_taken_out_of_the_subject():
    assert (
        verify._without_segment(
            "comparable sales of the Walmart U.S. segment", "Walmart U.S."
        )
        == "comparable sales"
    )
    assert (
        verify._without_segment("Mobility Gross Bookings", "Mobility")
        == "Gross Bookings"
    )
    assert verify._without_segment("Sam’s Club comparable sales", "Sam's Club") == (
        "comparable sales"
    )
    assert verify._without_segment("Walmart comparable sales", "Walmart U.S.") is None
    assert verify._without_segment("Mobilityx revenue", "Mobility") is None


def test_a_segments_figure_must_be_described_as_that_segments():
    quote = "Walmart U.S. comparable sales grew 4.1%."
    fact = _fact(quote, "4.1", "units")
    fact = llm.Proposal(
        "comparable_sales_growth",
        *[
            getattr(fact, f)
            for f in (
                "kind",
                "fiscal_year",
                "fiscal_quarter",
                "fiscal_half",
                "value",
                "low",
                "high",
                "scale",
                "quote",
            )
        ],
        axis="Business Segment",
        member="Walmart U.S.",
    )
    company = "Walmart WMT"

    def why(subject):
        return verify.objection(_answer(subject=subject), fact, COMP, company)

    # The company's name is part of the segment's: it is found first.
    assert why("comparable sales of the Walmart U.S. segment") is None
    assert why("Walmart U.S. comparable sales") is None
    assert why("Walmart comparable sales").startswith("not Walmart U.S.")
    assert why("Sam's Club comparable sales").startswith("not Walmart U.S.")
    # The rest is judged as the company's would be.
    assert why("Walmart U.S. operating income") is not None


def test_a_segment_s_other_name_in_the_subject_names_the_segment():
    from dataclasses import replace

    growth = llm.KpiSpec("revenue_growth", "Revenue Growth", "percent", "rate")
    quote = "Revenue for MIS in the fourth quarter of 2021 was $871 million, up 19%."
    fact = replace(
        _fact(quote, "19", "units"),
        axis="Business Segment",
        member="Moody's Investors Service",
    )
    answer = _answer(subject="revenue growth of MIS")
    assert verify.objection(answer, fact, growth)
    named = replace(fact, member_names=("MIS",))
    assert verify.objection(answer, named, growth) is None


def test_the_segment_a_line_sits_within_makes_it_no_part():
    growth = GROWTH
    quote = (
        "Within MIS, global corporate finance revenue of $244.9 million in the "
        "fourth quarter of 2012 increased 73% from the prior-year period."
    )
    fact = replace(
        _fact(quote, "73", "units"), axis="Product", member="Corporate Finance"
    )
    answer = _answer(
        subject="growth in global corporate finance revenue within MIS",
        what="a change",
    )
    # The segment the line sits in names no part of it (issue 780).
    assert verify.objection(answer, fact, growth) is None
    # A region of the line stays a part.
    answer = _answer(
        subject="growth in U.S. corporate finance revenue within MIS",
        what="a change",
    )
    assert verify.objection(answer, fact, growth)


def test_the_segments_longest_name_in_the_subject_names_it():
    from dataclasses import replace

    growth = llm.KpiSpec(
        "membership_fee_revenue_growth",
        "Membership Fee Revenue Growth",
        "percent",
        "rate",
        pattern=r"membership (fee )?(revenue|income)",
    )
    quote = "• Membership fee revenue grew 6.1%, reflecting steady growth"
    fact = replace(
        _fact(quote, "6.1", "units"),
        kpi="membership_fee_revenue_growth",
        axis="Product",
        member="Sam's Club",
        # As the statements label it, with a non-breaking space.
        member_names=("Sam's\xa0Club", "Sam's\xa0Club U.S."),
    )
    answer = _answer(subject="membership fee revenue growth of Sam's Club U.S.")
    assert verify.objection(answer, fact, growth) is None
    # Without that name, "U.S." is left over and read as a region.
    bare = replace(fact, member_names=())
    assert verify.objection(answer, bare, growth)


def test_a_segments_heading_names_the_segment_the_subject_leaves_out():
    from dataclasses import replace

    growth = llm.KpiSpec(
        "membership_fee_revenue_growth",
        "Membership Fee Revenue Growth",
        "percent",
        "rate",
        pattern=r"membership (fee )?(revenue|income)",
    )
    fact = replace(
        _fact("• Membership fee revenue grew 6% driven by member counts", "6", "units"),
        kpi="membership_fee_revenue_growth",
        axis="Product",
        member="Sam's Club",
    )
    answer = _answer(subject="membership fee revenue growth")
    assert verify.objection(answer, fact, growth).startswith("not Sam's Club")
    assert verify.objection(answer, fact, growth, heading="Sam’s Club U.S.") is None
    # Another segment's heading, or a subject that says it is the whole
    # company's, names it no more.
    assert verify.objection(answer, fact, growth, heading="Walmart International")
    whole = _answer(subject="global membership fee revenue growth")
    assert verify.objection(whole, fact, growth, heading="Sam’s Club U.S.")


def test_a_kpi_named_after_its_segment_keeps_the_segments_name_in_the_subject():
    from dataclasses import replace

    backlog = llm.KpiSpec(
        "cloud_backlog",
        "Google Cloud Backlog",
        "usd",
        "stock",
        pattern=r"cloud.{0,120}backlog|backlog.{0,60}cloud",
    )
    fact = replace(
        _fact("Google Cloud's backlog increased to $155 billion.", "155", "billions"),
        kpi="cloud_backlog",
        axis="Business Segment",
        member="Google Cloud",
    )
    answer = _answer(subject="Google Cloud backlog", period="a balance at the end")
    assert verify.objection(answer, fact, backlog) is None
    # Another segment's figure of it still names that segment.
    other = replace(fact, member="Google Services")
    assert verify.objection(answer, other, backlog)


CAPEX_PCT = llm.KpiSpec(
    "capex_percent_of_net_sales",
    "Capital Expenditures (% of Net Sales)",
    "percent",
    "rate",
    pattern=r"(capital expenditures?|\bcapex\b).{0,80}?\bof (net )?(sales|revenues?)\b",
)
GROWTH = llm.KpiSpec(
    "revenue_growth",
    "Revenue Growth",
    "percent",
    "rate",
    pattern=r"\b(growth|increase) (in|of) (total |net )?(revenues?|sales)",
)


def test_a_number_printed_twice_is_marked_nearest_the_kpi():
    quote = (
        "Consolidated metric FY27 Net sales (cc) Increase 3.5% to 4.5% "
        "Capital expenditures Approximately 3.5% of net sales"
    )
    fact = _fact(quote, "3.5", "units")
    assert verify.marked(quote, fact, True, CAPEX_PCT.spans(quote)).endswith(
        "Approximately [[3.5%]] of net sales"
    )
    # Without a mention, the first print is marked as before.
    assert verify.marked(quote, fact, True).startswith(
        "Consolidated metric FY27 Net sales (cc) Increase [[3.5%]]"
    )
    # The KPI's own figure before its words keeps its place, though the
    # value is printed again after them for another line.
    quote = (
        "The quarter delivered 12% growth in revenue and 12% growth in operating income"
    )
    fact = _fact(quote, "12", "units")
    assert verify.marked(quote, fact, True, GROWTH.spans(quote)) == (
        "The quarter delivered [[12%]] growth in revenue and 12% growth in "
        "operating income"
    )
    # The checks read the same print as the verifier.
    assert clauses._number_at(fact, GROWTH) == quote.index("12%")
    capex = "Net sales (cc) Increase 3.5% to 4.5% Capital expenditures Approximately 3.5% of net sales"
    fact = _fact(capex, "3.5", "units")
    assert clauses._number_at(fact, CAPEX_PCT) == capex.rindex("3.5%")


def test_a_new_product_is_no_addition():
    """ "videos in our new Shorts player" names a product, not what was
    added: the views are the period's level (issue 583)."""
    views = llm.KpiSpec("shorts_daily_views", "Shorts Daily Views", "count", "stock")
    fact = _fact("q", "3.5", "billions")
    product = _answer(subject="daily views of videos in the new Shorts player")
    assert verify.objection(product, fact, views) is None
    added = _answer(subject="new daily views added in the quarter")
    assert verify.objection(added, fact, views).startswith("a change")


def test_what_a_figure_includes_is_no_part():
    growth = llm.KpiSpec("revenue_growth", "Revenue Growth", "percent", "rate")
    fact = _fact("q", "40", "units", kind="guidance")
    whole = _answer(
        "a part",
        subject="increase in annual revenue guidance including ZenWare contribution",
    )
    assert verify.objection(whole, fact, growth) is None


def test_revenue_income_and_sales_name_one_line():
    """Costco describes the KPI as membership fee income and its MD&A says
    membership fee revenue (issue 573)."""
    growth = llm.KpiSpec(
        "membership_fee_growth",
        "Membership Fee Growth",
        "percent",
        "rate",
        description="Growth in membership fee income",
    )
    fact = _fact("q", "14", "units")
    revenue = _answer(
        "a part", subject="year-over-year change in membership fee revenue"
    )
    assert verify.objection(revenue, fact, growth) is None
    # The words still qualify another line: membership income is no revenue.
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
    assert verify._qualifier("membership fee income", revenue) == {"member", "fee"}


def test_a_global_total_is_no_part():
    """ "subscribers globally, including trials" is the whole (tsla C1)."""
    subs = llm.KpiSpec(
        "youtube_music_premium_subscribers",
        "YouTube Music and Premium Subscribers",
        "count",
        "stock",
    )
    fact = _fact("q", "150", "millions")
    whole = _answer(
        "a part",
        subject="YouTube Music and Premium subscribers globally, including trials",
    )
    assert verify.objection(whole, fact, subs) is None
