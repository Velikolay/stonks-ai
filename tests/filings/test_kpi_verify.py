"""The second question asked about a kept proposal, and how its answer is read."""

from decimal import Decimal

from filings.kpis import llm, verify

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
