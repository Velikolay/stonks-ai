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
