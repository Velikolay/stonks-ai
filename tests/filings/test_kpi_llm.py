"""Model proposals: parsing, chunking and grounding against the document."""

from decimal import Decimal

from api.kpis import source_link
from filings.kpis import llm
from filings.kpis.grounding import grounded, number_in_quote

DOCUMENT = (
    "Thank you. For the fourth quarter, we expect total revenue to be in the range "
    "of $73–76 billion. Paid memberships reached 301.6 million at quarter end."
)


def test_a_quote_must_be_in_the_document_and_hold_its_numbers():
    quote = "we expect total revenue to be in the range of $73-76 billion"
    assert grounded(quote, DOCUMENT, (Decimal(73e9), Decimal(76e9)), "billions") is None
    assert "not printed" in grounded(quote, DOCUMENT, (Decimal(74e9),), "billions")
    assert "not found" in grounded(
        "we expect revenue of $80 billion", DOCUMENT, (), "units"
    )


def test_numbers_match_at_their_printed_scale():
    assert number_in_quote(Decimal(301_600_000), "millions", "reached 301.6 million")
    assert not number_in_quote(
        Decimal(301_600_000), "thousands", "reached 301.6 million"
    )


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
