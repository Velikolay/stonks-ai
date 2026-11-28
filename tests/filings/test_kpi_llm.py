"""Model proposals: parsing, chunking and grounding against the document."""

from decimal import Decimal

from api.kpis import source_link
from filings.kpis import llm
from filings.kpis.grounding import grounded, number_in_quote, value_in_units

DOCUMENT = (
    "Thank you. For the fourth quarter, we expect total revenue to be in the range "
    "of $73–76 billion. Paid memberships reached 301.6 million at quarter end."
)


def test_a_quote_must_be_in_the_document_and_hold_its_numbers():
    quote = "we expect total revenue to be in the range of $73-76 billion"
    assert grounded(quote, DOCUMENT, (Decimal(73), Decimal(76)), "billions") is None
    assert "not printed" in grounded(quote, DOCUMENT, (Decimal(74),), "billions")
    assert "not found" in grounded(
        "we expect revenue of $80 billion", DOCUMENT, (), "units"
    )


def test_a_suffix_in_the_quote_fixes_the_scale_whatever_the_model_called_it():
    quote = "for the full year 2026 we expect revenue of $51.1B, or growth of 13%"
    for value, scale in (
        (51_100, "millions"),
        ("51.1", "billions"),
        (51_100_000_000, "billions"),
        ("51.1", "units"),
    ):
        assert value_in_units(Decimal(value), scale, quote) == Decimal("51.1e9")
    # A percentage in the quote is never an amount, and the other way round.
    assert value_in_units(Decimal(13), "billions", quote) is None
    assert value_in_units(Decimal(13), "units", quote, percent=True) == 13
    assert value_in_units(Decimal("51.1"), "units", quote, percent=True) is None


def test_a_bare_number_is_the_value_at_the_scale_the_model_stated():
    assert value_in_units(Decimal(2884), "millions", "Free cash flow was 2,884") == (
        Decimal(2_884_000_000)
    )
    assert value_in_units(Decimal(95), "billions", "watched 96 billion hours") is None


def test_a_row_of_numbers_is_not_a_quote():
    row = "Normalized 0.82 0.87 0.73 0.67 3.59 NA NA NA NA NA 3.80"
    assert "not a sentence" in grounded(row, row, (Decimal("0.87"),), "units")


def test_numbers_match_at_their_printed_scale():
    assert number_in_quote(Decimal("301.6"), "millions", "reached 301.6 million")
    assert number_in_quote(Decimal(301_600), "thousands", "reached 301.6 million")
    assert not number_in_quote(Decimal("301.7"), "millions", "reached 310 million")


def test_answers_outside_the_schema_are_dropped():
    answer = {
        "facts": [
            {
                "kpi": "revenue",
                "kind": "guidance",
                "fiscal_year": 2026,
                "fiscal_quarter": 4,
                "value": None,
                "low": 73,
                "high": 76,
                "scale": "billions",
                "quote": "q",
            },
            {
                "kpi": "unknown",
                "kind": "actual",
                "fiscal_year": 2026,
                "fiscal_quarter": 3,
                "value": 1,
                "low": None,
                "high": None,
                "scale": "units",
                "quote": "q",
            },
            {
                "kpi": "revenue",
                "kind": "actual",
                "fiscal_year": 2026,
                "fiscal_quarter": 7,
                "value": 1,
                "low": None,
                "high": None,
                "scale": "units",
                "quote": "q",
            },
        ]
    }
    proposals = llm.parse_answer(answer, {"revenue"})
    assert [(p.kpi, p.low, p.high) for p in proposals] == [
        ("revenue", Decimal(73), Decimal(76))
    ]


def test_long_text_is_chunked_with_overlap_at_sentence_ends():
    text = "This is a sentence. " * 2000
    parts = llm.chunks(text)
    assert len(parts) > 3
    assert all(len(p) <= llm.CHUNK_CHARS for p in parts)
    assert all(p.rstrip().endswith(".") for p in parts[:-1])


def test_propose_asks_once_per_chunk_and_the_cache_answers_repeats(tmp_path):
    calls = []

    def fake(prompt, schema):
        calls.append(prompt)
        return {"facts": []}

    ask = llm.CachedAsk(fake, "test-model", root=tmp_path)
    spec = [llm.KpiSpec("revenue", "Revenue", "usd", "flow")]
    list(llm.propose(ask, "Meta", spec, "Q3 2026", "2026-10-21", DOCUMENT))
    list(llm.propose(ask, "Meta", spec, "Q3 2026", "2026-10-21", DOCUMENT))
    assert len(calls) == 1
    assert "Meta" in calls[0] and "revenue: Revenue" in calls[0]


def test_source_links_scroll_to_the_quoted_row():
    link = source_link("https://sec.gov/x.htm", "Free cash flow (1) | Q3'25 | 2,661")
    assert link == "https://sec.gov/x.htm#:~:text=Free%20cash%20flow%20%281%29"
    assert (
        source_link("https://sec.gov/x.htm", "= FY 2025 = 70 (u) - 9M")
        == "https://sec.gov/x.htm"
    )
    index = "https://www.sec.gov/Archives/edgar/data/1/a-index.html"
    quote = "us-gaap:RevenueRemainingPerformanceObligation | As of March 31, 2026 | 1"
    assert source_link(index, quote) == index


def test_a_fact_needs_a_number_and_an_equal_range_is_a_point():
    def fact(**kw):
        base = {
            "kpi": "revenue",
            "kind": "guidance",
            "fiscal_year": 2026,
            "fiscal_quarter": 4,
            "value": None,
            "low": None,
            "high": None,
            "scale": "units",
            "quote": "q",
        }
        return {**base, **kw}

    answer = {
        "facts": [fact(), fact(low=26, high=26), fact(value=74.5, low=73, high=76)]
    }
    proposals = llm.parse_answer(answer, {"revenue"})
    assert [(p.value, p.low, p.high) for p in proposals] == [
        (Decimal(26), None, None),
        (None, Decimal(73), Decimal(76)),
    ]


def test_a_passage_the_model_fails_on_is_skipped_not_fatal(tmp_path):
    def flaky(prompt, schema):
        raise llm.ModelError("answer cut off")

    ask = llm.CachedAsk(flaky, "test-model", root=tmp_path)
    spec = [llm.KpiSpec("revenue", "Revenue", "usd", "flow")]
    assert list(llm.propose(ask, "Meta", spec, "Q3 2026", "2026-10-21", DOCUMENT)) == []
    assert not list(tmp_path.rglob("*.json"))


def test_a_half_year_figure_keeps_its_half_and_cannot_also_be_a_quarter():
    base = {
        "kpi": "revenue",
        "kind": "actual",
        "fiscal_year": 2026,
        "value": 97,
        "low": None,
        "high": None,
        "scale": "billions",
        "quote": "q",
    }
    answer = {
        "facts": [
            {**base, "fiscal_quarter": None, "fiscal_half": 1},
            {**base, "fiscal_quarter": 2, "fiscal_half": 1},
            {**base, "fiscal_quarter": None, "fiscal_half": 3},
        ]
    }
    proposals = llm.parse_answer(answer, {"revenue"})
    assert [(p.fiscal_quarter, p.fiscal_half) for p in proposals] == [(None, 1)]
