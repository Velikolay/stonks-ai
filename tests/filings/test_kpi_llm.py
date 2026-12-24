"""Model proposals: parsing, chunking and grounding against the document."""

import hashlib
import json
import re
import time
from dataclasses import replace
from datetime import date
from decimal import Decimal

import httpx
import pytest

from api.sources import source_link
from filings.core import override_files
from filings.fiscal_periods import FilingPeriod, FiscalCalendar
from filings.kpis import llm
from filings.kpis import proposals as proposals_module
from filings.kpis.grounding import grounded, is_prose, number_in_quote, value_in_units
from filings.kpis.proposals import (
    HALVES,
    QUARTERS,
    TABLE_PRINTS,
    Candidate,
    candidates,
    check,
    half_of_quarterly,
    implausible,
    period_problem,
    printed_by_table,
    reported_period,
)
from filings.scripts.kpi_eval import (
    GOLDEN,
)
from filings.scripts.kpi_eval import PERIODS as GOLDEN_PERIODS
from filings.scripts.kpi_eval import (
    _excluded,
    _read,
    compare,
    corroborated,
    group_of,
    missed_kind,
    score,
    wrong_kind,
)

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


REVENUE = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
MEMBERS = llm.KpiSpec(
    "paid_memberships", "Paid Memberships", "count", "stock", pattern="memberships"
)
BATCH = [
    llm.Snippet("We expect total revenue of $73-76 billion.", "", ("revenue",)),
    llm.Snippet("Paid memberships reached 301.6 million.", "", ("paid_memberships",)),
]


def _fact(**kw):
    base = {
        "n": 1,
        "measure": "total revenue",
        "kpi": "revenue",
        "kind": "guidance",
        "year": 2026,
        "period": "Q4",
        "amount": [73, 76],
        "scale": "billions",
    }
    return {**base, **kw}


def test_only_sentences_that_name_a_kpi_and_print_a_number_are_candidates():
    text = (
        "Thank you all for joining. For the fourth quarter, we expect total revenue "
        "to be in the range of $73-76 billion. Revenue growth was broad. Paid "
        "memberships reached 301.6 million at quarter end, vs. 282.7 million a year "
        "ago. Revenue $ 64,601 $ 51,242 Net income $ 9,860 $ 2,709 Margin 20 % 40 %."
    )
    found = llm.snippets(text, [REVENUE, MEMBERS])
    assert [(s.kpis, s.text[:24]) for s in found] == [
        (("revenue",), "For the fourth quarter, "),
        # "vs." does not end the sentence.
        (("paid_memberships",), "Paid memberships reached"),
    ]
    assert found[0].context == "Thank you all for joining."
    assert found[1].text.endswith("a year ago.")


def test_a_long_sentence_is_cut_to_windows_around_the_kpi():
    filler = "and many other words about the slate of films and series we have " * 20
    text = f"Our plan, {filler} gives paid memberships of 301.6 million, {filler}end."
    (found,) = llm.snippets(text, [MEMBERS])
    assert "301.6 million" in found.text
    assert len(found.text) <= 2 * llm.SNIPPET_CHARS


def test_a_long_sentences_window_reaches_past_a_date_to_the_figure():
    ng_income = llm.KpiSpec(
        "non_gaap_net_income",
        "Non-GAAP Net Income",
        "usd",
        "flow",
        pattern=r"non-gaap.{0,160}net (income|loss|earnings)",
    )
    items = "a non-recurring charge against cost of revenue, " * 9
    text = (
        "Non-GAAP net income for the twelve months ended January 25, 2009, "
        f"which excludes {items}was $303.3 million, or $0.53 per diluted share."
    )
    (found,) = llm.snippets(text, [ng_income])
    assert "$303.3 million" in found.text


def test_an_answer_quotes_its_sentence_and_what_cannot_be_used_is_counted():
    answer = {
        "facts": [
            _fact(),
            _fact(n=2, kpi="paid_memberships", kind="actual", amount=[301.6]),
            _fact(n=3),  # no such sentence
            _fact(kpi="unknown"),
            _fact(period="Q7"),
            _fact(amount=[]),
            _fact(amount=[26, 26]),  # an equal range is a point
        ]
    }
    unusable = []
    proposals = llm.parse_answer(
        answer, BATCH, {"revenue", "paid_memberships"}, unusable
    )
    assert [(p.kpi, p.value, p.low, p.high) for p in proposals] == [
        ("revenue", None, Decimal(73), Decimal(76)),
        ("paid_memberships", Decimal("301.6"), None, None),
        ("revenue", Decimal(26), None, None),
    ]
    assert proposals[0].quote == BATCH[0].text
    assert proposals[1].quote == BATCH[1].text
    assert len(unusable) == 4


def test_a_period_is_one_field_so_a_quarter_and_a_half_cannot_collide():
    answer = {"facts": [_fact(period=p) for p in ("H1", "Q2", "FY")]}
    proposals = llm.parse_answer(answer, BATCH, {"revenue"})
    assert [(p.fiscal_quarter, p.fiscal_half) for p in proposals] == [
        (None, 1),
        (2, None),
        (None, None),
    ]


def test_the_schema_puts_the_evidence_before_the_kpi():
    item = llm.schema(2, ["revenue"])["properties"]["facts"]["items"]
    assert list(item["properties"])[:3] == ["n", "measure", "kpi"]
    assert item["properties"]["n"]["maximum"] == 2
    assert "quote" not in item["properties"]


def test_propose_sends_candidate_sentences_and_the_cache_answers_repeats(tmp_path):
    calls = []

    def fake(prompt, schema):
        calls.append(prompt)
        return {"facts": []}

    ask = llm.CachedAsk(fake, "test-model", root=tmp_path)
    stats = {}
    args = ("Meta", [REVENUE, MEMBERS], "Q3 2026", "2026-10-21", DOCUMENT)
    list(llm.propose(ask, *args, stats))
    list(llm.propose(ask, *args, stats))
    assert len(calls) == 1 and (ask.misses, ask.hits) == (1, 1)
    assert stats["sentences"] == 4 and stats["requests"] == 2
    # The instructions open the prompt unchanged, so a server reuses them.
    assert calls[0].startswith(llm.instructions("Meta", [REVENUE, MEMBERS]))
    assert "[1] candidates: revenue" in calls[0]
    assert "[2] candidates: paid_memberships" in calls[0]
    assert "Thank you." not in calls[0].split("Sentences:")[1].split("[1]")[0]


def test_a_long_batch_with_no_fact_is_asked_again_in_halves():
    text = "\n".join(
        f"Revenue for the {word} quarter was ${n}.0 billion."
        for n, word in enumerate(("first", "second", "third", "fourth"), start=1)
    )
    calls = []

    def stops_reading(prompt, schema):
        calls.append(prompt)
        shown = prompt.split("Sentences:")[-1]
        if "[3] candidates" in shown:
            return {"facts": []}
        number = 1 if 'sentence: "Revenue for the first' in shown else 3
        return {"facts": [_fact(n=1, amount=[number], scale="billions")]}

    stats = {}
    args = ("Meta", [REVENUE], "Q4 2026", "2027-01-21", text)
    found = list(llm.propose(stops_reading, *args, stats))
    assert [p.value for p in found] == [1, 3]
    assert len(calls) == 3 and stats["requests"] == 3
    # A short batch with no fact is taken at its word.
    short = "\n".join(text.split("\n")[:3])
    calls.clear()
    assert list(llm.propose(lambda p, s: {"facts": []}, *args[:4], short)) == []


def test_an_answer_cut_off_twice_is_asked_again_in_halves():
    # Issue 87: a long candidate list writes more facts than one answer may.
    text = "\n".join(
        f"Revenue for the {word} quarter was ${n}.0 billion."
        for n, word in enumerate(("first", "second"), start=1)
    )
    calls = []

    def runs_long(prompt, schema):
        calls.append(prompt)
        shown = prompt.split("Sentences:")[-1]
        if "[2] candidates" in shown:
            raise llm.ModelError("answer cut off at 4000 tokens")
        number = 1 if 'sentence: "Revenue for the first' in shown else 2
        return {"facts": [_fact(n=1, amount=[number], scale="billions")]}

    stats = {}
    args = ("Meta", [REVENUE], "Q4 2026", "2027-01-21", text)
    found = list(llm.propose(runs_long, *args, stats))
    assert [p.value for p in found] == [1, 2]
    assert len(calls) == 4 and stats["failed"] == 0


def test_the_verifier_has_its_own_model_and_settings_keyed_apart(tmp_path, monkeypatch):
    import hashlib

    monkeypatch.setenv("KPI_LLM_EXTRA_BODY", '{"reasoning": {"effort": "none"}}')
    monkeypatch.delenv("KPI_LLM_VERIFY_MODEL", raising=False)
    monkeypatch.delenv("KPI_LLM_VERIFY_EXTRA_BODY", raising=False)
    ask = llm.CachedAsk(lambda p, s: {}, "flash", root=tmp_path)
    # The extractor's answers keep the keys they were cached under.
    old_key = hashlib.sha256(
        f'{llm.PROMPT_VERSION}|flash|{{"reasoning": {{"effort": "none"}}}}|'
        f"{json.dumps({}, sort_keys=True)}|text".encode()
    ).hexdigest()
    assert ask.path("text", {}).name == f"{old_key}.json"
    # Unset, the verifier asks the extractor's model.
    assert llm.verifier_ask(ask) is ask
    # A verifier that reasons is an experiment, allowed only by name.
    monkeypatch.setenv("KPI_LLM_REASONING", "1")
    monkeypatch.setenv("KPI_LLM_VERIFY_EXTRA_BODY", '{"reasoning": {"effort": "low"}}')
    monkeypatch.setenv("KPI_LLM_BASE_URL", "http://127.0.0.1:9/v1")
    verifier = llm.verifier_ask(ask)
    assert verifier is not ask and verifier.model == "flash"
    assert verifier.path("text", {}) != ask.path("text", {})
    # Its settings key its answers whatever KPI_LLM_EXTRA_BODY says later.
    before = verifier.path("text", {})
    monkeypatch.setenv("KPI_LLM_EXTRA_BODY", "{}")
    assert verifier.path("text", {}) == before


def test_a_document_with_no_candidate_sentence_costs_nothing():
    def never(prompt, schema):
        raise AssertionError("asked")

    churn = llm.KpiSpec("churn_rate", "Churn Rate", "percent", "rate", pattern="churn")
    assert list(llm.propose(never, "Meta", [churn], "Q3", "2026-10-21", DOCUMENT)) == []


def test_source_links_scroll_to_the_quoted_row():
    link = source_link("https://sec.gov/x.htm", "Free cash flow (1) | Q3'25 | 2,661")
    assert link == "https://sec.gov/x.htm#:~:text=Free%20cash%20flow%20%281%29"
    # A section stored under its filing's URL with a fragment of its own.
    assert source_link("https://sec.gov/k.htm#employees", "We had 5 employees.") == (
        "https://sec.gov/k.htm#employees:~:text=We%20had%205%20employees."
    )
    # A calculated value names its components' URLs; a tagged fact links to
    # its filing's index, which prints no such text.
    assert (
        source_link("https://sec.gov/x.htm", "= FY 2025 = 70 (u) - 9M", "calculated")
        == "https://sec.gov/x.htm"
    )
    index = "https://www.sec.gov/Archives/edgar/data/1/a-index.html"
    quote = "us-gaap:RevenueRemainingPerformanceObligation | As of March 31, 2026 | 1"
    assert source_link(index, quote, "xbrl") == index


def test_a_request_the_model_fails_on_is_skipped_not_fatal(tmp_path):
    def flaky(prompt, schema):
        raise llm.ModelError("answer cut off")

    ask = llm.CachedAsk(flaky, "test-model", root=tmp_path)
    stats = {}
    args = ("Meta", [REVENUE], "Q3 2026", "2026-10-21", DOCUMENT)
    assert list(llm.propose(ask, *args, stats)) == []
    assert stats["failed"] == 1
    assert not list(tmp_path.rglob("*.json"))


def test_number_words_ground_like_digits():
    quote = "the Gemini app has reached one billion users, the fastest-growing product"
    assert value_in_units(Decimal(10**9), "units", quote) == Decimal(10**9)
    assert value_in_units(Decimal(2), "billions", quote) is None
    # Phrases of number words, as calls say them (issue 582).
    for quote, value in [
        ("serving over a quarter of a million paid trips each week", 250_000),
        ("one hundred and fifty thousand paid trips each week", 150_000),
        ("have over fifteen billion views each day globally", 15 * 10**9),
        ("one and a half billion users", 15 * 10**8),
        ("twenty-five million members", 25 * 10**6),
        # Hundreds of every word before: 2,100 thousand, not 120.
        ("twenty one hundred thousand riders", 2_100_000),
    ]:
        assert value_in_units(Decimal(value), "units", quote) == Decimal(value), quote


CALENDAR = FiscalCalendar.of(
    [
        FilingPeriod(1, "10-K", date(2025, 12, 31), 2025, 4),
        FilingPeriod(2, "10-Q", date(2026, 3, 31), 2026, 1),
        FilingPeriod(3, "10-Q", date(2026, 6, 30), 2026, 2),
        FilingPeriod(4, "10-Q", date(2026, 9, 30), 2026, 3),
        FilingPeriod(5, "10-K", date(2026, 12, 31), 2026, 4),
    ]
)
SUBSCRIPTIONS = llm.KpiSpec(
    "paid_subscriptions",
    "Paid Subscriptions",
    "count",
    "stock",
    pattern="paid subscriptions",
)


def _proposal(quote, value, kind="actual", year=2026, quarter=3):
    return llm.Proposal(
        "paid_subscriptions",
        kind,
        year,
        quarter,
        None,
        value,
        None,
        None,
        "units",
        quote,
    )


def test_a_quote_must_name_the_kpi():
    text = (
        "We have over 300 million paid subscriptions led by Google One. We surpassed "
        "150 million YouTube Music and Premium subscribers globally, including trials."
    )
    published = date(2026, 10, 28)
    kept = check(
        _proposal(
            "We have over 300 million paid subscriptions led by Google One.", 300
        ),
        SUBSCRIPTIONS,
        text,
        published,
        CALENDAR,
    )
    assert (kept.dropped, kept.value) == (None, Decimal(300_000_000))
    other = check(
        _proposal(
            "We surpassed 150 million YouTube Music and Premium subscribers globally",
            150,
        ),
        SUBSCRIPTIONS,
        text,
        published,
        CALENDAR,
    )
    assert "does not name the KPI" in other.dropped


def test_a_result_needs_an_ended_period_and_guidance_an_open_one():
    published = date(2026, 10, 28)
    assert reported_period(CALENDAR, published) == (2026, 3, date(2026, 9, 30))
    early = _proposal("q", 1, quarter=4)
    assert "after publication" in period_problem(CALENDAR, early, published)
    stale = _proposal("q", 1, kind="guidance", quarter=3)
    assert "before publication" in period_problem(CALENDAR, stale, published)
    assert period_problem(CALENDAR, _proposal("q", 1), published) is None
    ahead = _proposal("q", 1, kind="guidance", quarter=4)
    assert period_problem(CALENDAR, ahead, published) is None
    # A year the calendar does not reach is not judged.
    assert period_problem(CALENDAR, _proposal("q", 1, year=2031), published) is None


def _kept(kpi, value, quarter=3, kind="actual"):
    proposal = llm.Proposal(kpi, kind, 2026, quarter, None, value, None, None, "u", "q")
    return Candidate(proposal, Decimal(value), None, None, None)


def _golden(kpi, value, period="Q3", optional=""):
    return {
        "kpi": kpi,
        "kind": "actual",
        "fiscal_year": "2026",
        "period": period,
        "value": str(value),
        "low": "",
        "high": "",
        "optional": optional,
    }


def test_eval_scores_right_wrong_and_missed_and_ignores_optional_facts():
    facts = [
        _golden("revenue", 12_900),
        _golden("free_cash_flow", 2_900),
        _golden("operating_margin", 28.2, optional="1"),
    ]
    kept = [
        _kept("revenue", 12_900),
        _kept("revenue", 12_901),  # the same fact again, within tolerance
        _kept("operating_margin", 28.2),  # optional: not right, not wrong
        _kept("revenue", 2_700),  # the ad revenue, say
        _kept("free_cash_flow", 2_900, quarter=2),  # right number, wrong quarter
    ]
    right, wrong, missed = score(kept, facts)
    assert right == 1
    assert [c.proposal.fiscal_quarter for c in wrong] == [3, 2]
    assert [f["kpi"] for f in missed] == ["free_cash_flow"]


def test_a_result_a_table_prints_within_rounding_is_corroborated():
    known = {
        ("revenue", 2026, 3): Decimal(3_213_000_000),
        ("revenue", 2026, None): Decimal(12e9),
    }
    assert corroborated(_kept("revenue", 3_200_000_000), known)
    assert not corroborated(_kept("revenue", 3_100_000_000), known)
    assert not corroborated(_kept("revenue", 3_200_000_000, quarter=2), known)
    assert corroborated(_kept("revenue", 12e9, quarter=None), known)
    # A forecast has no table to agree with.
    assert not corroborated(_kept("revenue", 3_213_000_000, kind="guidance"), known)


def test_facts_are_scored_in_groups():
    categories = {
        "revenue": "anchor",
        "free_cash_flow": "non_gaap",
        "trips": "operating",
    }
    assert group_of("revenue", "actual", categories) == "GAAP results"
    assert group_of("operating_margin", "actual", categories) == "GAAP results"
    assert group_of("free_cash_flow", "actual", categories) == "non-GAAP results"
    assert group_of("trips", "actual", categories) == "operating results"
    assert group_of("revenue", "guidance", categories) == "guidance"


def test_the_golden_set_is_well_formed():
    documents = _read(GOLDEN / "documents.csv")
    urls = {d["source_url"] for d in documents}
    for fact in _read(GOLDEN / "facts.csv"):
        assert fact["source_url"] in urls
        assert fact["period"] in GOLDEN_PERIODS
        assert fact["kind"] in ("actual", "guidance")
        assert fact["value"] or (fact["low"] and fact["high"])
    # A change is tuned on dev and judged on test, so both must exist.
    assert {d["split"] for d in documents} == {"dev", "test"}


def test_a_kpi_a_table_prints_is_asked_about_only_where_prose_looks_ahead():
    text = (
        "Revenue was $64.60 billion, an increase of 26% year-over-year. "
        "We expect fourth quarter 2026 total revenue to be in the range of $73-76 "
        "billion."
    )
    assert len(llm.snippets(text, [REVENUE])) == 2
    (ahead,) = llm.snippets(text, [REVENUE], frozenset({"revenue"}))
    assert ahead.text.startswith("We expect")


def test_a_bullet_looks_ahead_when_its_lead_in_does():
    text = (
        "Revenue was $64.60 billion, up 26%. Outlook For Q4 2021, we expect: "
        "• $418 million in revenue. • Adjusted operating income of $120 million. "
        "Revenue grew in every region, reaching $9.1 billion in the U.S."
    )
    shown = llm.snippets(text, [REVENUE], frozenset({"revenue"}))
    assert [s.text for s in shown] == ["• $418 million in revenue."]


def test_a_line_under_an_outlook_heading_looks_ahead():
    text = (
        "Revenue was $64.60 billion, up 26%.\n"
        "Financial Outlook:\n"
        "Annual revenue growth in the low teens, about $70 billion.\n"
        "Management Raises Full-Year 2022 Guidance\n"
        "Revenue grew 51% year-over-year to $9.1 billion."
    )
    shown = llm.snippets(text, [REVENUE], frozenset({"revenue"}))
    assert [s.text for s in shown] == [
        "Annual revenue growth in the low teens, about $70 billion."
    ]


def test_a_period_written_quarter_first_is_not_a_figure():
    assert is_prose("2Q18 revenue of $1.2 billion up 17% from 2Q17")


def test_a_result_far_from_its_series_is_another_measure():
    hours = llm.KpiSpec(
        "hours_viewed", "Hours Viewed", "hours", "flow", pattern="hours"
    )
    series = {
        "hours_viewed": [(2024 * 4 + 3, Decimal(94e9)), (2025 * 4 + 1, Decimal(95e9))]
    }

    def half(value):
        return llm.Proposal(
            "hours_viewed",
            "actual",
            2025,
            None,
            2,
            Decimal(value),
            None,
            None,
            "u",
            "q",
        )

    assert implausible(half(96e9), Decimal(96e9), hours, series) is None
    # One title's hours, where the service's halves run at 95 billion.
    assert "not near" in implausible(half(100e6), Decimal(100e6), hours, series)
    # Nothing within two years, or nothing at all: not judged.
    assert implausible(half(100e6), Decimal(100e6), hours, {}) is None
    far = {"hours_viewed": [(2019 * 4 + 1, Decimal(50e9))]}
    assert implausible(half(100e6), Decimal(100e6), hours, far) is None
    # A percentage can be anything.
    rate = llm.KpiSpec("churn_rate", "Churn", "percent", "rate")
    assert (
        implausible(half(40), Decimal(40), rate, {"hours_viewed": [(8101, 2)]}) is None
    )


def test_a_statement_flattened_into_text_is_not_prose():
    table = (
        "YTD 2026 As Reported Revenue $ 37,683,871 Operating Expenses 25,075,664 "
        "Operating Profit $ 12,608,207 Operating Margin 33.5 %"
    )
    assert not is_prose(table)
    # A footnote stuck to its end does not make it a sentence.
    assert not is_prose(table + " * Based on F/X rates at the beginning of the year.")
    assert is_prose("representing 96B hours watched on Netflix.")


def test_a_period_is_not_a_figure_and_a_bullet_may_be_short():
    assert is_prose(
        "• Q2 2011 net sales of EUR 1,529 million versus Q1 2011 net sales of EUR "
        "1,452 million (Q2 2010 net sales of EUR 1,069 million)."
    )
    assert is_prose("• $418 million in revenue.")
    # A run of years is still a table's header row.
    assert not is_prose(
        "Months Ended June 30, (In millions) 2022 2023 % Change Revenue $ 8,073 "
        "$ 9,230 14 % of total"
    )
    assert is_prose("Free cash flow (FCF) in Q3’26 totaled $2.9B vs. $2.7B in Q3’25.")
    assert is_prose(
        "we employed 54,604 full-time employees (34,311 in our Google business and "
        "20,293 in our Motorola business) as of June 30, 2012, compared to 33,077"
    )
    # "F/X." ends a sentence; "J." in a name does not.
    text = "Margins moved with F/X. Revenue of $5 billion was noted by J. Smith today."
    assert [text[a:b] for a, b in llm.sentences(text)] == [
        "Margins moved with F/X.",
        "Revenue of $5 billion was noted by J. Smith today.",
    ]


def test_a_slide_glyph_opens_a_bullet_and_a_date_is_no_figure():
    deck = (
        "Q4 2021 \uf0b7 Record revenue $4.8 billion, up 49% y/y \uf0b7 Gross margin 50%"
    )
    starts = [deck[a:b] for a, b in llm.sentences(deck)]
    assert "\uf0b7 Record revenue $4.8 billion, up 49% y/y" in starts
    dated = (
        "NVIDIA today reported revenue of $1.0 billion for the first quarter of "
        "fiscal 2011 ended May 2, 2010, up 2 percent from the prior quarter."
    )
    assert is_prose(dated)


def test_a_sentence_that_opens_on_its_basis_names_the_twin_throughout():
    margin = llm.KpiSpec(
        "operating_margin",
        "Operating Margin",
        "percent",
        "rate",
        "",
        "operating margin",
    )
    adjusted = llm.KpiSpec(
        "non_gaap_operating_margin",
        "Non-GAAP Operating Margin",
        "percent",
        "rate",
        "",
        "non-gaap operating margin",
    )
    _, twin = llm.with_twins([margin, adjusted])
    quote = (
        "Excluding the special item, operating income of $2.7 billion was essentially "
        "unchanged versus the first half of 2014 or increased 7% adjusted for currency, "
        "resulting in an operating margin of 57.7%."
    )
    assert llm.names_kpi(twin, quote)


def test_a_clause_end_breaks_a_run_of_numbers():
    headline = (
        "GAAP Net Revenue of $363 Million, Up 57%; Adjusted Net Revenue of $356 "
        "Million, Up 50% Year-over-Year"
    )
    assert is_prose(headline)
    # Figures listed one after another are still a table's.
    assert not is_prose(
        "Cost of revenues (including stock-based compensation expense of $9,363, "
        "$13,592, $18,511, $26,129)"
    )
    assert not is_prose(
        "Revenue Organic, Constant Currency 2025 2024 % Change 2025 2024"
    )


def test_a_gaap_line_with_a_basis_word_beside_it_names_its_non_gaap_twin():
    oi = llm.KpiSpec(
        "operating_income", "Operating Income", "usd", "flow", "", "operating income"
    )
    adjusted = llm.KpiSpec(
        "non_gaap_operating_income",
        "Non-GAAP Operating Income",
        "usd",
        "flow",
        "",
        "non-gaap operating income",
    )
    _, twin = llm.with_twins([oi, adjusted])
    assert twin.twin == "operating income"
    excluding = "Operating income, excluding restructuring charges, was $1.2 billion."
    assert not llm.names_kpi(adjusted, excluding)
    assert llm.names_kpi(twin, excluding)
    assert llm.names_kpi(
        twin, "Before special items, operating income was $1.2 billion."
    )
    assert not llm.names_kpi(twin, "Operating income was $1.2 billion.")
    # An adjective beside another line says nothing about this one.
    assert not llm.names_kpi(
        twin, "Adjusted EBITDA was $2.0 billion, with operating income of $1.2 billion."
    )
    assert not llm.names_kpi(oi, "Adjusted EBITDA was $2.0 billion.")


def test_a_short_bullet_of_a_label_and_figures_is_prose():
    assert is_prose("• AMD revenue $6.57 billion, flat year-over-year")
    assert is_prose("• Annual operating margin: About 60%;")
    assert is_prose(
        "Non-GAAP EPS was $0.12, calculated using 748 million fully diluted shares."
    )
    # Not a row of a table that starts with a bullet.
    assert not is_prose("• Revenue $ 446,357 Growth 31%")
    assert not is_prose("Normalized 0.82 0.87 0.73 0.67 3.59")


def test_a_bullet_ends_where_a_table_runs_into_it():
    text = (
        "For Q3 2023, we anticipate: •Adjusted EBITDA of $975 million to $1.025 "
        "billion 1 Financial and Operational Highlights for Second Quarter 2023 Three "
        "Months Ended June 30, (In millions, except percentages) 2022 2023 % Change "
        "Revenue $ 8,073 $ 9,230 14 % Income (loss) from operations $ (713) $ 326"
    )
    ebitda = llm.KpiSpec(
        "adjusted_ebitda", "Adjusted EBITDA", "usd", "flow", pattern="adjusted ebitda"
    )
    (found,) = llm.snippets(text, [ebitda])
    assert found.text == "•Adjusted EBITDA of $975 million to $1.025 billion"
    assert llm.bullet_head(
        "• Adjusted EPS, diluted of $0.02 Q1 2022 Financial Summary"
    ) == ("• Adjusted EPS, diluted of $0.02")


def test_a_long_sentence_shows_the_kpis_number_far_after_its_name():
    items = ", ".join(
        f"a non-recurring {kind} charge against cost of revenue"
        for kind in "royalty warranty insurance termination restructuring tax legal "
        "inventory severance".split()
    )
    text = (
        f"Non-GAAP net income for the twelve months, which excludes {items}, "
        "was $303.3 million, or $0.53 per diluted share."
    )
    net = llm.KpiSpec(
        "non_gaap_net_income",
        "Non-GAAP Net Income",
        "usd",
        "flow",
        pattern="non-gaap.{0,160}net income",
    )
    assert len(text) > llm.SNIPPET_CHARS
    (found,) = llm.snippets(text, [net])
    assert "$303.3 million" in found.text


def test_a_year_is_not_an_amount():
    quote = (
        "we continue to expect 2026 operating income to be above 2025 operating income"
    )
    assert value_in_units(Decimal(2025), "billions", quote) is None
    assert value_in_units(Decimal(2025), "millions", "revenue of $2025 million") == (
        Decimal(2_025_000_000)
    )
    assert (
        value_in_units(Decimal(2668), "units", "employed 2,668 people in 2004") == 2668
    )


def test_list_items_are_sentences_of_their_own():
    text = (
        "Microsoft announced the following results: •Revenue was $92.3 billion and "
        "increased 19% •Operating income was $45.9 billion and increased 21% "
        "For Q4 2026, we expect: •Revenue of between $2.649 - $2.653 billion."
    )
    found = llm.snippets(text, [REVENUE])
    assert [s.text for s in found] == [
        "•Revenue was $92.3 billion and increased 19%",
        # Four words and a small one are a sentence; its lead-in is context.
        "•Revenue of between $2.649 - $2.653 billion.",
    ]
    assert found[1].context.endswith("we expect:")


def test_examples_are_data_and_switch_off(tmp_path, monkeypatch):
    spec = [REVENUE]
    with_examples = llm.instructions("Acme", spec)
    assert "Examples. They are from other companies" in with_examples
    assert "prior forecast" in with_examples
    # Every example's answer is the JSON the schema asks for.
    import csv
    import json

    with open(llm.EXAMPLES_CSV, newline="") as handle:
        rows = list(csv.DictReader(handle))
    assert len({r["name"] for r in rows}) == len(rows) and all(
        r["addresses"] for r in rows
    )
    for row in rows:
        for fact in json.loads(row["answer"])["facts"]:
            assert list(fact) == [
                "n",
                "measure",
                "kpi",
                "kind",
                "year",
                "period",
                "amount",
                "scale",
            ]
            assert fact["period"] in llm.PERIODS
    # ``use`` 0 leaves a row out; ``none`` leaves the format example alone.
    one = tmp_path / "examples.csv"
    lines = llm.EXAMPLES_CSV.read_text().splitlines()
    one.write_text(
        "\n".join([lines[0], lines[1].replace(",1,", ",0,", 1), lines[2]]) + "\n"
    )
    monkeypatch.setenv("KPI_LLM_EXAMPLES", str(one))
    assert llm.instructions("Acme", spec).count("Example, a report on") == 1
    monkeypatch.setenv("KPI_LLM_EXAMPLES", "none")
    plain = llm.instructions("Acme", spec)
    assert "store_count" in plain and "Example, a report on" not in plain


def test_errors_are_named_by_the_layer_that_made_them():
    facts = [_golden("revenue", 12_900), _golden("free_cash_flow", 2_900)]
    assert wrong_kind(_kept("revenue", 13), facts) == "second value"
    assert wrong_kind(_kept("revenue", -12_900), facts) == "sign"
    assert wrong_kind(_kept("revenue", 12_900, quarter=2), facts) == "period"
    assert wrong_kind(_kept("revenue", 12_900, kind="guidance"), facts) == "kind"
    assert wrong_kind(_kept("operating_income", 2_900, quarter=1), facts) == "other kpi"
    assert wrong_kind(_kept("operating_income", 77, quarter=1), facts) == "not a fact"

    shown = [llm.Snippet("Free cash flow was 2,900 in Q3.", "", ("free_cash_flow",))]
    fcf = facts[1]
    assert missed_kind(fcf, [], shown, False) == "skipped"
    assert missed_kind(fcf, [], [], False) == "not shown"
    dropped = Candidate(_kept("free_cash_flow", 2_900).proposal, None, None, None, "x")
    assert missed_kind(fcf, [dropped], shown, False) == "dropped: x"


def test_a_later_run_is_compared_fact_by_fact():
    def outcome(key, status):
        return {"url": "https://sec.gov/a/doc.htm", "key": key, "status": status}

    base = {
        "outcomes": [
            outcome("a", "right"),
            outcome("b", "missed: skipped"),
            outcome("c", "wrong: sign"),
        ]
    }
    later = {
        "outcomes": [
            outcome("a", "missed: skipped"),
            outcome("b", "right"),
            outcome("d", "wrong: period"),
        ]
    }
    lines = compare(base, later)
    assert [line.split()[0] for line in lines] == ["BROKEN", "FIXED", "FIXED", "BROKEN"]


def test_last_quarters_figures_are_shown_for_scale_and_never_this_quarters(monkeypatch):
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
    members = llm.KpiSpec(
        "paid_memberships", "Paid Memberships", "count", "stock", pattern="members"
    )
    line = llm.prior_figures(
        [revenue, members],
        {"revenue": Decimal(3_213_000_000), "paid_memberships": Decimal(93e6)},
        "fiscal 2026 Q2",
    )
    assert "revenue $3.21 billion" in line and "paid_memberships 93.00 million" in line
    assert "never this document's" in line
    assert llm.prior_figures([revenue], {}, "fiscal 2026 Q2") == ""

    asked: list[str] = []

    def ask(text, schema):
        asked.append(text)
        return {"facts": []}

    calendar = FiscalCalendar.of([FilingPeriod(1, "10-K", date(2025, 12, 31), 2025, 4)])
    q2, q3 = 2026 * 4 + 1, 2026 * 4 + 2
    series = {"revenue": [(q2, Decimal(3_213_000_000)), (q3, Decimal(3_500_000_000))]}
    text = "Revenue was $3.5 billion in the third quarter."
    # Off by default: it did not help on the golden set.
    candidates(
        ask, "Acme", [revenue], date(2026, 10, 30), text, calendar, series=series
    )
    assert "For scale only" not in asked[0]
    monkeypatch.setenv("KPI_LLM_PRIOR", "1")
    candidates(
        ask, "Acme", [revenue], date(2026, 10, 30), text, calendar, series=series
    )
    assert "$3.21 billion" in asked[1] and "$3.50 billion" not in asked[1]


def test_a_line_is_a_sentence_and_a_heading_is_its_section():
    text = (
        "Fourth Quarter Fiscal Year 2018 Non-GAAP Results From Continuing Operations\n"
        "Net revenue was $5,448 million. Net income was $2,546 million.\n"
        "Fourth Quarter Fiscal Year 2018 Non-GAAP Results Change\n"
        "Three Months Ended\n"
        "Net income 2,546 2,231\n"
        "Operating income was $2,862 million."
    )
    spans = [text[a:b] for a, b in llm.sentences(text)]
    assert "Net income was $2,546 million." in spans
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
    income = llm.KpiSpec(
        "operating_income",
        "Operating Income",
        "usd",
        "flow",
        pattern="operating income",
    )
    net = llm.KpiSpec("net_income", "Net Income", "usd", "flow", pattern="net income")
    found = {s.text: s.section for s in llm.snippets(text, [revenue, income, net])}
    section = (
        "Fourth Quarter Fiscal Year 2018 Non-GAAP Results From Continuing Operations"
    )
    assert found["Net revenue was $5,448 million."] == section
    # A column header heads no section, and a table row is no sentence.
    assert found["Operating income was $2,862 million."] == section
    assert "Net income 2,546 2,231" not in found


def test_a_row_ends_on_bare_figures_and_a_bullet_leads_on_to_its_own():
    assert llm.is_table_row("Deferral of unearned revenue 13,073")
    assert llm.is_table_row(
        "Net Income Attributable to Common Stockholders $ 1,128,012 49 %"
    )
    assert not llm.is_table_row("Adjusted earnings per share, diluted of $0.04")
    assert not llm.is_table_row("•Adjusted EBITDA of $800 million to $850 million 1")
    assert not llm.is_table_row("Revenue was $1.27 billion, down 10% from 2011")
    assert llm.is_table_row(
        "Net income (loss) attributable to common stockholders – diluted 58,059 (276,873) n/m"
    )
    # A sentence that ends on a year is prose, and a bullet is too.
    assert not llm.is_table_row(
        "This compares with a net income of $1,784 million, or $4.02 per "
        "diluted share, in fiscal year 2017."
    )
    assert not llm.is_table_row("• Revenue 1,234")
    # A guidance table is read by the model alone.
    assert not llm.is_table_row("Free Cash Flow guidance $1.4 to $1.6 billion")
    assert not llm.is_table_row("Adjusted EBITDA up 70% to a record $470 million")
    assert llm.is_heading("OPERATING EXPENSES AND MARGIN")
    assert llm.is_heading("International Streaming")
    assert not llm.is_heading("Three Months Ended Nine Months Ended")
    assert not llm.is_heading("Revenue $1,428 $1,305 Up 9%")


def test_a_result_a_table_prints_is_dropped_before_the_verifier_is_asked():
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
    calendar = FiscalCalendar.of([FilingPeriod(1, "10-K", date(2025, 12, 31), 2025, 4)])
    text = "Revenue was $3.5 billion in the third quarter, up from $3.0 billion a year ago."
    verified: list[str] = []

    def ask(text, schema):
        if "subject" in schema.get("properties", {}):
            verified.append(text)
            return {
                "subject": "total company revenue",
                "is": "the figure",
                "basis": "unstated",
                "period": "a quarter",
                "timing": "result",
            }
        facts = [
            _fact(kind="actual", year=2026, period="Q3", amount=[3.5]),
            _fact(kind="actual", year=2025, period="Q3", amount=[3.0]),
        ]
        return {"facts": facts}

    found = candidates(
        ask,
        "Acme",
        [revenue],
        date(2026, 10, 30),
        text,
        calendar,
        verify=True,
        printed=frozenset({("revenue", 2025, 3)}),
    )
    by_year = {c.proposal.fiscal_year: c.dropped for c in found}
    assert by_year == {2026: None, 2025: TABLE_PRINTS}
    assert len(verified) == 1


def test_a_half_year_is_never_taken_for_the_year_a_table_prints():
    half = llm.Proposal(
        "hours_viewed", "actual", 2026, None, 1, Decimal(95e9), None, None, "units", ""
    )
    assert not printed_by_table(half, {("hours_viewed", 2026, None)})
    year = replace(half, fiscal_half=None)
    assert printed_by_table(year, {("hours_viewed", 2026, None)})
    assert not printed_by_table(
        replace(year, kind="guidance"), {("hours_viewed", 2026, None)}
    )


def test_a_stocks_fourth_quarter_and_year_are_one_balance_a_table_prints():
    year = llm.Proposal(
        "paid_memberships", "actual", 2025, None, None, Decimal(3e8), None, None, "", ""
    )
    q4 = {("paid_memberships", 2025, 4)}
    assert printed_by_table(year, q4, stock=True)
    assert not printed_by_table(year, q4)
    assert printed_by_table(
        replace(year, fiscal_quarter=4), {("paid_memberships", 2025, None)}, stock=True
    )
    assert not printed_by_table(replace(year, fiscal_quarter=3), q4, stock=True)
    # The eval leaves out the golden fact the same way.
    fact = {"kpi": "paid_memberships", "kind": "actual", "fiscal_year": "2025"}
    assert _excluded({**fact, "period": "FY", "stock": "1"}, frozenset(), q4, ())
    assert not _excluded({**fact, "period": "FY", "stock": ""}, frozenset(), q4, ())


def test_the_server_is_primed_once_per_opening_and_again_when_it_lost_it(tmp_path):
    primed: list[str] = []
    reused = {"n": 1}

    def ask(text, schema):
        return {"facts": []}, reused["n"]

    server = llm.ServerAsk(ask, primed.append)
    cached = llm.CachedAsk(server, "m", root=tmp_path)
    cached.warm("OPENING")
    cached("OPENING first", {})
    cached("OPENING second", {})
    assert primed == ["OPENING"]
    # An answer from the cache never primes the server.
    cached("OPENING first", {})
    assert primed == ["OPENING"]
    # A prompt with the opening that resumed from nothing: the state was lost.
    reused["n"] = 0
    cached("OPENING third", {})
    reused["n"] = 1
    cached("OPENING fourth", {})
    assert primed == ["OPENING", "OPENING"]
    # A prompt without the opening (the verifier's) never primes it.
    cached("Another prompt", {})
    assert primed == ["OPENING", "OPENING"] and server.warmups == 2


def test_guidance_a_forecast_column_prints_is_dropped_before_the_verifier():
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
    calendar = FiscalCalendar.of([FilingPeriod(1, "10-K", date(2025, 12, 31), 2025, 4)])
    text = "For Q4, we forecast revenue of $3.9 billion and for the year $14.0 billion."
    verified: list[str] = []

    def ask(text, schema):
        if "subject" in schema.get("properties", {}):
            verified.append(text)
            return {
                "subject": "total company revenue",
                "is": "the figure",
                "basis": "unstated",
                "period": "a full year",
                "timing": "forecast",
            }
        facts = [
            _fact(kind="guidance", year=2026, period="Q4", amount=[3.9]),
            _fact(kind="guidance", year=2026, period="FY", amount=[14.0]),
        ]
        return {"facts": facts}

    found = candidates(
        ask,
        "Acme",
        [revenue],
        date(2026, 10, 30),
        text,
        calendar,
        verify=True,
        forecast=frozenset({("revenue", 2026, 4)}),
    )
    by_period = {c.proposal.fiscal_quarter: c.dropped for c in found}
    assert by_period == {4: TABLE_PRINTS, None: None}
    assert len(verified) == 1


PIN_DOCUMENT = (
    "Fourth Quarter 2026 Non-GAAP Results\n"
    "Revenue was $3.5 billion, up 12% from $3.1 billion a year ago, and paid "
    "memberships reached 301.6 million. Net income was $152 million.\n"
    "Outlook\n"
    "For Q1 2027, we expect: •Revenue of $3.6 billion to $3.7 billion "
    "•Adjusted EBITDA of $900 million\n"
    "Our plan, "
    + "and many other words about revenue and the slate of films we have, " * 12
    + "gives paid memberships of 310 million at the end of March 31, 2027, "
    + "and a long tail of words about the catalog and our members, " * 8
    + "revenue of $14.1 billion for the year."
)
PIN_EXAMPLE = (
    "name,use,addresses,reports_on,candidates,sentence,answer,why,section\n"
    'pin,1,A pinned row,fiscal 2024 Q2,revenue,Revenue was $5 million.,"'
    '{""facts"":[]}",Because,Results\n'
)


def _pinned_prompts(tmp_path, monkeypatch):
    """Every prompt and schema propose sends for a small fixed input."""
    path = tmp_path / "pin.csv"
    path.write_text(PIN_EXAMPLE)
    monkeypatch.setenv("KPI_LLM_EXAMPLES", str(path))
    monkeypatch.setenv("KPI_LLM_BATCH", "2")
    ebitda = llm.KpiSpec(
        "adjusted_ebitda",
        "Adjusted EBITDA",
        "usd",
        "flow",
        "Earnings before interest",
        pattern="adjusted ebitda",
    )
    sent: list[str] = []

    def ask(text, schema):
        sent.append(text + "\n" + json.dumps(schema, sort_keys=True))
        return {"facts": []}

    list(
        llm.propose(
            ask,
            "Acme",
            [REVENUE, MEMBERS, ebitda],
            "fiscal 2026 Q4",
            "2027-01-20",
            PIN_DOCUMENT,
            forward_only=frozenset({"adjusted_ebitda"}),
            prior="For scale only: a pinned line.\n",
        )
    )
    return sent


def test_what_is_sent_to_the_model_is_pinned(tmp_path, monkeypatch):
    """A refactor must leave the prompts byte for byte as they were: the
    eval's answers are cached by prompt."""
    sent = _pinned_prompts(tmp_path, monkeypatch)
    digest = hashlib.sha256("\n----\n".join(sent).encode()).hexdigest()
    assert (len(sent), digest) == (
        3,
        "fd540a07adc2a564abeacac422f4568dd808654d0aa869069440fb76d6a1ef35",
    )


def test_an_amount_that_is_not_a_finite_number_is_no_number():
    # Python's json reads NaN and Infinity; a Decimal NaN cannot be compared.
    answer = json.loads(
        '{"facts": [{"n": 1, "kpi": "revenue", "kind": "actual", '
        '"year": 2026, "period": "Q4", "amount": [NaN], '
        '"scale": "billions"}, {"n": 1, "kpi": "revenue", '
        '"kind": "actual", "year": 2026, "period": "Q4", '
        '"amount": [Infinity, 3], "scale": "billions"}]}'
    )
    unusable: list[str] = []
    assert llm.parse_answer(answer, BATCH, {"revenue"}, unusable) == []
    assert unusable == ["no number", "no number"]


def test_an_answer_that_is_not_an_object_is_unusable():
    unusable: list[str] = []
    assert llm.parse_answer([1, 2], BATCH, {"revenue"}, unusable) == []  # type: ignore[arg-type]
    assert len(unusable) == 1


def test_an_unreadable_cached_answer_is_asked_again(tmp_path):
    calls = []

    def fake(prompt, schema):
        calls.append(prompt)
        return {"facts": []}

    ask = llm.CachedAsk(fake, "m", root=tmp_path)
    ask("prompt", {})
    (path,) = tmp_path.rglob("*.json")
    for broken in ('{"facts": [', "[1, 2]"):
        # A write cut short, or an answer an older version cached unchecked.
        path.write_text(broken)
        assert ask("prompt", {}) == {"facts": []}
    assert len(calls) == 3 and json.loads(path.read_text()) == {"facts": []}
    assert not list(tmp_path.rglob("*.tmp"))


def test_the_cache_key_is_pinned(tmp_path, monkeypatch):
    """Changing the key empties every cache: keep it as it is."""
    monkeypatch.delenv("KPI_LLM_EXTRA_BODY", raising=False)
    key = hashlib.sha256(
        f'{llm.PROMPT_VERSION}|m||{{"type": "object"}}|prompt'.encode()
    ).hexdigest()
    path = llm.CachedAsk(None, "m", root=tmp_path).path("prompt", {"type": "object"})  # type: ignore[arg-type]
    assert path == tmp_path / key[:2] / f"{key}.json"


def test_an_examples_file_that_does_not_exist_is_an_error(tmp_path, monkeypatch):
    monkeypatch.setenv("KPI_LLM_EXAMPLES", str(tmp_path / "missing.csv"))
    with pytest.raises(FileNotFoundError, match="KPI_LLM_EXAMPLES"):
        llm.instructions("Acme", [REVENUE])


def test_a_setting_that_is_not_a_number_names_its_variable(monkeypatch):
    monkeypatch.setenv("KPI_LLM_BATCH", "twelve")
    with pytest.raises(ValueError, match="KPI_LLM_BATCH"):
        llm.batch_size()
    monkeypatch.delenv("KPI_LLM_BATCH")
    monkeypatch.setenv("KPI_LLM_EXTRA_BODY", "{enable_thinking: false}")
    with pytest.raises(ValueError, match="KPI_LLM_EXTRA_BODY"):
        llm.openai_ask("http://localhost:1/v1", "m")
    monkeypatch.setenv("KPI_LLM_EXTRA_BODY", "[1]")
    with pytest.raises(ValueError, match="KPI_LLM_EXTRA_BODY"):
        llm.openai_ask("http://localhost:1/v1", "m")
    monkeypatch.delenv("KPI_LLM_EXTRA_BODY")
    with pytest.raises(ValueError, match="KPI_LLM_BASE_URL"):
        llm.openai_ask("localhost:8080/v1", "m")


def test_a_row_of_many_cells_is_read_in_linear_time():
    # Cells set apart by two spaces could be split three ways each.
    row = "Revenue" + " 1  " * 12 + " x"
    started = time.monotonic()
    assert not llm.is_table_row(row)
    assert time.monotonic() - started < 1


def _completion(content, **extra):
    return {
        "id": "x",
        "object": "chat.completion",
        "created": 0,
        "model": "m",
        "choices": [
            {
                "index": 0,
                "finish_reason": "stop",
                "message": {"role": "assistant", "content": content},
            }
        ],
        **extra,
    }


def _server(monkeypatch, *responses):
    """openai_ask over a fake transport answering ``responses`` in turn, the
    last one for good."""
    monkeypatch.setattr(time, "sleep", lambda seconds: None)
    sent: list[dict] = []
    queue = list(responses)

    def handle(request):
        sent.append(json.loads(request.content))
        status, body = queue.pop(0) if len(queue) > 1 else queue[0]
        return httpx.Response(status, json=body)

    client = httpx.Client(transport=httpx.MockTransport(handle))
    return llm.openai_ask("http://model.test/v1", "m", http_client=client), sent


def test_the_client_retries_a_transient_error_and_reads_the_answer(monkeypatch):
    ask, sent = _server(
        monkeypatch,
        (503, {"error": {"message": "overloaded"}}),
        (429, {"error": {"message": "slow down"}}),
        (200, _completion('{"facts": []}', timings={"cache_n": None})),
    )
    assert ask("prompt", {"type": "object"}) == {"facts": []}
    assert len(sent) == 3 and sent[0] == sent[2]
    assert sent[0]["messages"] == [{"role": "user", "content": "prompt"}]


def test_an_empty_or_shapeless_answer_is_a_model_error(monkeypatch):
    for content in (None, "", "[1, 2]", '{"facts": ['):
        ask, _ = _server(monkeypatch, (200, _completion(content)))
        with pytest.raises(llm.ModelError):
            ask("prompt", {})
    ask, _ = _server(monkeypatch, (200, {**_completion("{}"), "choices": []}))
    with pytest.raises(llm.ModelError):
        ask("prompt", {})


def test_a_rejected_key_stops_the_run_instead_of_failing_every_request(
    monkeypatch, tmp_path
):
    ask, sent = _server(monkeypatch, (401, {"error": {"message": "no key"}}))
    with pytest.raises(llm.ConfigError):
        list(
            llm.propose(
                llm.CachedAsk(ask, "m", root=tmp_path),
                "Meta",
                [REVENUE],
                "Q3 2026",
                "2026-10-21",
                DOCUMENT,
            )
        )
    # The opening it was primed with, and the first request; neither retried.
    assert [s["max_tokens"] for s in sent] == [1, llm.DEFAULT_MAX_TOKENS]


def test_a_proposal_of_two_golden_facts_finds_the_required_one():
    # A stock's year-end balance listed for the year, loosely, and for Q4:
    # the one proposal finds the required fact whatever order they come in.
    facts = [
        {**_golden("paid_memberships", 301_600_000, "FY", optional="1"), "stock": "1"},
        {**_golden("paid_memberships", 301_600_000, "Q4"), "stock": "1"},
    ]
    right, wrong, missed = score([_kept("paid_memberships", 301_600_000, 4)], facts)
    assert (right, wrong, missed) == (1, [], [])
    # Two proposals of two required facts find both.
    both = [{**f, "optional": ""} for f in facts]
    proposed = [_kept("paid_memberships", 301_600_000, q) for q in (4, None)]
    assert score(proposed, both) == (2, [], [])


def test_an_unknown_company_is_skipped(monkeypatch, capsys):
    import filings.scripts.kpi_propose as kpi_propose

    revenue = {
        "kpi": "revenue",
        "label": "Revenue",
        "unit": "usd",
        "aggregation": "flow",
        "description": "",
        "quote_pattern": "revenue",
    }
    document = {
        "url": "https://example.com/release.htm",
        "sha256": "abc",
        "content_type": "text",
        "published_date": date(2026, 10, 30),
    }

    class Connection:
        async def fetchval(self, sql, *args):
            return None  # no such company

        async def fetch(self, sql, *args):
            if "kpi_definitions" in sql:
                return [revenue]
            return [document] if "source_documents" in sql else []

        async def close(self):
            pass

    async def connect(dsn):
        return Connection()

    class Store:
        def get(self, sha256):
            return b"Revenue was $5 billion."

    monkeypatch.setenv("DATABASE_URL", "postgresql://nowhere/none")
    monkeypatch.setattr(kpi_propose.asyncpg, "connect", connect)
    monkeypatch.setattr(kpi_propose, "BlobStore", Store)
    monkeypatch.setattr(kpi_propose.llm, "openai_ask", lambda *a: lambda t, s: {})
    assert kpi_propose.main(["--companies", "99", "--dry-run"]) == 0
    assert capsys.readouterr().out.startswith("0 new rows")


def test_a_hosted_server_is_primed_once_and_its_tokens_counted(monkeypatch, tmp_path):
    # No llama-server timings: the provider caches prefixes by itself, so the
    # opening is not sent alone again after the first answer.
    usage = {
        "prompt_tokens": 4000,
        "completion_tokens": 120,
        "prompt_tokens_details": {"cached_tokens": 3400},
        "completion_tokens_details": {"reasoning_tokens": 0},
        "cost": 0.00042,
    }
    ask, sent = _server(
        monkeypatch, (200, {**_completion('{"facts": []}'), "usage": usage})
    )
    cached = llm.CachedAsk(ask, "m", root=tmp_path)
    for n in range(3):
        cached.warm("OPENING")
        cached(f"OPENING {n}", {"type": "object"})
    assert [s["max_tokens"] for s in sent].count(1) == 1
    assert sent[-1]["response_format"]["json_schema"]["strict"] is True
    # The priming request has usage too: four requests in all.
    assert ask.usage["requests"] == 4 and ask.usage["cached"] == 4 * 3400
    assert llm.usage_line(cached).startswith("4 requests, 16k prompt tokens (85%")
    assert llm.usage_line(cached).endswith("$0.00")


def test_a_model_without_a_name_is_refused(monkeypatch):
    monkeypatch.delenv("KPI_LLM_MODEL", raising=False)
    with pytest.raises(ValueError, match="KPI_LLM_MODEL"):
        llm.openai_ask("http://localhost:1/v1")


def test_a_guidance_list_line_is_shown_though_it_has_no_verb():
    text = (
        "Revenue was $64.60 billion, up 26%.\n"
        "Q3 2011 Guidance\n"
        "Global Q3 2011:\n"
        "Revenue $780m to $805m\n"
        "Operating Income $95m to $120m\n"
    )
    shown = llm.snippets(text, [REVENUE], frozenset({"revenue"}))
    assert [s.text for s in shown] == ["Revenue $780m to $805m"]
    # A lead-in ending in a colon opens the list as a heading does.
    text = (
        "Visa affirms its financial outlook for the following metrics for 2012:\n"
        "• Revenue growth: Low double digits\n"
        "• Annual revenue: About $10 billion;\n"
    )
    assert [s.text for s in llm.snippets(text, [REVENUE])] == [
        "• Annual revenue: About $10 billion;"
    ]


def test_what_is_no_guidance_list_line_stays_out():
    for text in (
        # A reconciliation prints the outlook again.
        "Reconciliation of GAAP to Non-GAAP Outlook\nRevenue $2,700\n",
        # A footnote mark is no figure.
        "Current guidance\nRevenue (2)\n",
        # A highlight that forecasts something is no heading over a table.
        "• Acme expects Q3 revenue between EUR 2.7 billion and EUR 2.8 billion\n"
        "Revenue 2,285 1,980\n",
        # A paragraph ends the list.
        "Outlook\n"
        + "We had a good quarter and our customers were happy with it. " * 3
        + "\nRevenue 2,285\n",
    ):
        shown = [s.text for s in llm.snippets(text, [REVENUE])]
        assert not [
            s for s in shown if "2,285" in s or "(2)" in s or "$2,700" in s
        ], text


def test_a_guidance_list_line_is_grounded_where_it_is_listed():
    from filings.kpis.grounding import grounded

    text = "Q3 2011 Guidance\nGlobal Q3 2011:\nOperating Margin 37% – 39%\n"
    quote = "Operating Margin 37% - 39%"
    assert llm.is_listed(text, quote)
    assert grounded(quote, text, [Decimal(37)], "units", True, listed=True) is None
    # The same line in a table of results is not a sentence.
    assert not llm.is_listed("Results\nOperating Margin 37% – 39%\n", quote)
    assert grounded(quote, text, [Decimal(37)], "units", True) == (
        "quote is not a sentence"
    )


def test_a_decade_is_no_figure_and_cents_are_dollars():
    from filings.kpis.grounding import value_in_units

    quote = "Annual operating margin: Mid-60s on a GAAP basis"
    assert value_in_units(Decimal(60), "units", quote, True) is None
    quote = (
        "Lastly, management expects adjusted EPS of approximately 60 cents per share."
    )
    assert value_in_units(Decimal("0.6"), "units", quote) == Decimal("0.60")
    assert value_in_units(Decimal(60), "units", quote) is None
    # A dollar sign makes "cents" a stray word.
    quote = "SoFi expects adjusted EPS of approximately $0.37 cents per share."
    assert value_in_units(Decimal("0.37"), "units", quote) == Decimal("0.37")


def test_a_trillion_is_a_scale():
    from filings.kpis.grounding import value_in_units

    quote = "Payments volume was 11% over the prior year at $1.3 trillion."
    assert value_in_units(Decimal("1.3"), "billions", quote) == Decimal("1300000000000")


def test_older_releases_numbers():
    from filings.kpis.grounding import value_in_units

    quote = "Net income was $198.7 million, or $.42 per diluted share."
    assert value_in_units(Decimal("0.42"), "units", quote) == Decimal("0.42")
    assert value_in_units(Decimal("42"), "units", quote) is None
    quote = "Net sales for the quarter increased eight percent, to $24.34 billion."
    assert value_in_units(Decimal(8), "units", quote, True) == Decimal(8)


def test_a_sentence_naming_a_section_sets_no_basis():
    text = (
        '(1) For more information see the sections entitled "Reconciliation of '
        'GAAP to Non-GAAP Results" in this press release.\n'
        "CFO Outlook Commentary\n"
        "We expect our fourth quarter tax rate to be between 15-17%.\n"
    )
    assert llm.section_basis(text, text.find("We expect")) == ""
    text = "Non-GAAP Results\nNet income was $152 million.\n"
    assert llm.section_basis(text, text.find("Net income")) == "non-gaap"


def test_a_heading_that_names_its_period_in_short_ends_a_section():
    text = (
        "Non-GAAP Financial Results\nOperating income $103M\n"
        "Q4 2017 Results\nDiluted earnings per share was $0.06.\n"
    )
    assert llm.section_basis(text, text.find("Diluted")) == ""


def test_a_heading_in_capitals_may_carry_its_figure():
    assert llm.is_heading("FULL YEAR OPERATING EXPENSES UP 13%")
    assert not llm.is_heading("Full year operating expenses were up 13%")
    assert not llm.is_heading("REVENUE 1,234 1,100 UP 12%")
    text = (
        "FOURTH QUARTER REVENUE UP 19%\nRevenue was $1.5 billion.\n"
        "FULL YEAR OPERATING EXPENSES UP 13%\nOperating income of $2.8 billion was up 19%.\n"
    )
    at = text.find("Operating income")
    assert llm.heading_before(text, at) == "FULL YEAR OPERATING EXPENSES UP 13%"


def test_a_running_header_does_not_end_a_section():
    header = "Acme Announces First Quarter Fiscal Year 2013 Financial Results"
    text = (
        f"Page 1\n{header}\nRevenue was $500 million.\n"
        f"Non-GAAP Results\nGross margin was 52 percent.\n"
        f"{header}\nNet income was $152 million.\n"
    )
    assert llm.section_basis(text, text.find("Net income")) == "non-gaap"
    # Printed once, the same heading opens a section of results.
    once = text[text.find("Non-GAAP") :]
    assert llm.section_basis(once, once.find("Net income")) == ""


def test_a_label_and_its_figures_on_two_lines_are_one_guidance_line():
    fcf = llm.KpiSpec(
        "free_cash_flow", "Free Cash Flow", "usd", "flow", pattern=r"free cash flow"
    )
    text = (
        "Moody's Corporation (MCO) Current Guidance\n"
        "Operating Margin 37% to 39%\nNC\n"
        "Free Cash Flow (1)\n$1.9 to $2.1 billion\nNC\n"
    )
    shown = [s.text for s in llm.snippets(text, [fcf])]
    assert shown == ["Free Cash Flow (1)\n$1.9 to $2.1 billion"]
    assert llm.is_listed(text, "Free Cash Flow (1) $1.9 to $2.1 billion")
    # Outside a guidance list the pair is no candidate.
    plain = "Cash flows\nFree Cash Flow (1)\n$1.9 to $2.1 billion\n"
    assert not llm.snippets(plain, [fcf])


def test_a_flow_that_crosses_zero_is_near_its_series():
    fcf = llm.KpiSpec("free_cash_flow", "Free Cash Flow", "usd", "flow")
    series = {
        "free_cash_flow": [
            (2026 * 4 + 1, Decimal(824e6)),
            (2025 * 4 + 3, Decimal(1.28e9)),
        ]
    }

    def quarter(value):
        return llm.Proposal(
            "free_cash_flow",
            "actual",
            2026,
            3,
            None,
            Decimal(value),
            None,
            None,
            "u",
            "q",
        )

    assert implausible(quarter(-156e6), Decimal(-156e6), fcf, series) is None
    # The same size on the series' own side is still a part.
    assert "not near" in implausible(quarter(56e6), Decimal(56e6), fcf, series)


def test_the_issuer_is_named_beside_its_ticker():
    from filings.kpis.proposals import printed_names

    opening = "MOUNTAIN VIEW, Calif. – Google Inc. (NASDAQ: GOOG) today announced"
    assert "Google Inc." in printed_names(opening, ["GOOG"])
    # Under a ticker it no longer has: the first listed name is the issuer.
    assert printed_names("Facebook, Inc. (Nasdaq: FB) today reported", ["META"]) == [
        "Facebook, Inc."
    ]
    assert printed_names("Acme today announced results", ["ACME"]) == []
    # A heading above the opening line is not part of the name.
    assert printed_names(
        "SUMMARY FINANCIALS\nMoody’s Corporation (NYSE:MCO) today announced", ["MCO"]
    ) == ["Moody’s Corporation", "Moody’s Corporation"]


def test_a_label_and_its_bullet_under_a_broken_lead_in_are_a_list_line():
    text = (
        "Financial Outlook for Fiscal Full-Year 2016:\n"
        "Visa Inc. updates its financial outlook for the following metrics for "
        "fiscal full-year 2016 to include Visa Europe. In addition, Visa Inc. "
        "provides the impact from Visa\n"
        "Europe on net revenue growth and earnings per share for the fiscal "
        "fourth quarter 2016:\n"
        "Financial Metric\nU.S. GAAP\nAdjusted*\n"
        "Annual net revenue growth:\n"
        "• 7% to 8% range on a constant dollar basis (excluding Europe)\n"
        "• 7% to 8% range on a constant dollar basis (excluding Europe)\n"
        "Annual adjusted free cash flow:\n• About $7 billion\n• About $7 billion\n"
    )
    fcf = llm.KpiSpec(
        "free_cash_flow", "Free Cash Flow", "usd", "flow", pattern="free cash flow"
    )
    growth = llm.KpiSpec(
        "revenue_growth", "Revenue Growth", "percent", "rate", pattern="revenue growth"
    )
    shown = [s.text for s in llm.snippets(text, [fcf, growth])]
    assert "Annual adjusted free cash flow:\n• About $7 billion" in shown
    assert any(s.startswith("Annual net revenue growth:\n• 7% to 8%") for s in shown)


def test_a_paragraph_that_ends_its_sentence_closes_the_list():
    text = (
        "Our results exceeded expectations in every region this quarter, and we "
        "thank our teams and partners for an outstanding performance overall.\n"
        "Net revenue:\n• $3.6 billion\n"
    )
    at = text.index("Net revenue:")
    assert not llm.outlook_line(text, at, "Net revenue:\n• $3.6 billion")


def test_a_rounding_of_a_finer_print_of_the_slot_is_dropped():
    from filings.kpis.proposals import without_coarser_prints

    finer = _kept("non_gaap_operating_margin", "51.4")
    coarse = _kept("non_gaap_operating_margin", "51")
    other = _kept("paid_net_additions", "-1000000")
    near = _kept("paid_net_additions", "-1300000")
    out = without_coarser_prints([finer, coarse, other, near])
    assert [c.dropped is None for c in out] == [True, False, True, True]


def test_a_basis_word_in_another_figures_clause_names_no_twin():
    oi = llm.KpiSpec(
        "operating_income", "Operating Income", "usd", "flow", "", "operating income"
    )
    adjusted = llm.KpiSpec(
        "non_gaap_operating_income",
        "Non-GAAP Operating Income",
        "usd",
        "flow",
        "",
        "non-gaap operating income",
    )
    _, twin = llm.with_twins([oi, adjusted])
    other = (
        "Net revenues excluding pass-through costs were $2.1 billion, and operating "
        "income was $450 million."
    )
    assert not llm.names_kpi(twin, other)
    assert llm.names_kpi(
        twin, "Operating income, excluding restructuring charges, was $1.2 billion."
    )
    # A list's "and" is no clause of its own.
    listed = (
        "Operating income, excluding stock-based compensation, amortization of "
        "intangible assets, and other acquisition-related costs, was $90 million."
    )
    assert llm.names_kpi(twin, listed)


def test_documents_of_two_companies_asked_at_once_keep_their_openings(tmp_path):
    primed = []

    class Server:
        def __call__(self, text, schema):
            return {}

        def warm(self, opening):
            primed.append(opening)

    cached = llm.CachedAsk(Server(), "m", root=tmp_path)
    cached.warm("ACME OPENING")
    cached.warm("GLOBEX OPENING")
    cached("ACME OPENING rest", {})
    cached("GLOBEX OPENING rest", {})
    assert primed == ["ACME OPENING", "GLOBEX OPENING"]


def test_a_flow_that_crosses_zero_is_judged_against_its_own_sign():
    income = llm.KpiSpec("net_income", "Net Income", "usd", "flow")
    series = {
        "net_income": [(2025 * 4 + 0, Decimal(-50e6)), (2025 * 4 + 1, Decimal(120e6))]
    }

    def quarter(value):
        return llm.Proposal(
            "net_income", "actual", 2025, 3, None, Decimal(value), None, None, "u", "q"
        )

    assert implausible(quarter(130e6), Decimal(130e6), income, series) is None
    # A thousandfold misread is caught, a loss beside it or not.
    assert "not near" in implausible(quarter(1.2e12), Decimal(1.2e12), income, series)
    # Small near the crossing is no misread.
    assert implausible(quarter(13e6), Decimal(13e6), income, series) is None
    # Of its own sign there is nothing: not judged.
    assert (
        implausible(
            quarter(-20e6),
            Decimal(-20e6),
            income,
            {"net_income": [(8101, Decimal(1e8))]},
        )
        is None
    )


def test_reported_revenue_growth_must_agree_with_the_statements():
    from filings.kpis.proposals import off_statements

    # Revenue of 100 a quarter last year; this year's Q1 is 108.6.
    revenue = [(2025 * 4 + q, Decimal(100)) for q in range(4)]
    revenue += [(2026 * 4, Decimal("108.6"))] + [
        (2026 * 4 + q, Decimal(105)) for q in (1, 2, 3)
    ]
    series = {"revenue": revenue}

    def growth(value, quarter=1):
        return llm.Proposal(
            "revenue_growth",
            "actual",
            2026,
            quarter,
            None,
            Decimal(value),
            None,
            None,
            "u",
            "q",
        )

    assert off_statements(growth("8.6"), Decimal("8.6"), series) is None
    assert off_statements(growth("8"), Decimal("8"), series) is None  # rounding
    # A segment's growth, stated with no segment named.
    assert "8.6%" in off_statements(growth("5.9"), Decimal("5.9"), series)
    # The year: 423.6 on 400 is 5.9%.
    assert off_statements(growth("5.9", None), Decimal("5.9"), series) is None
    # A quarter the series lacks is not judged.
    assert (
        off_statements(growth("3", 2), Decimal("3"), {"revenue": revenue[:4]}) is None
    )


def test_growth_on_a_restated_year_ago_quarter_is_the_companys():
    from filings.kpis.proposals import PRINTS, off_statements

    # Q2 2017 as first filed (1,222) and as restated (1,148); Q2 2018 1,756.
    series = {
        "revenue": [(2017 * 4 + 1, Decimal(1222)), (2018 * 4 + 1, Decimal(1756))],
        f"revenue{PRINTS}": [
            (2017 * 4 + 1, Decimal(1222)),
            (2017 * 4 + 1, Decimal(1148)),
            (2018 * 4 + 1, Decimal(1756)),
        ],
    }
    growth = llm.Proposal(
        "revenue_growth", "actual", 2018, 2, None, Decimal(53), None, None, "u", "q"
    )
    assert off_statements(growth, Decimal(53), series) is None
    assert off_statements(growth, Decimal(64), series) is not None


def test_a_figure_the_sentence_dates_belongs_to_that_quarter():
    from filings.kpis.proposals import dated_elsewhere

    # A September year end: the quarter ended September 30, 2015 is FY2015 Q4.
    calendar = FiscalCalendar.of(
        [
            FilingPeriod(1, "10-K", date(2015, 9, 30), 2015, 4),
            FilingPeriod(2, "10-K", date(2016, 9, 30), 2016, 4),
        ]
    )
    spec = llm.KpiSpec(
        "organic_payments_volume_growth",
        "Payments Volume Growth",
        "percent",
        "rate",
        pattern="payments volume",
    )
    quote = (
        "Payments volume growth, on a constant dollar basis, for the three months "
        "ended September 30, 2015, on which fiscal first quarter service revenue is "
        "recognized, was 12% over the prior year at $1.3 trillion."
    )

    def growth(year, quarter):
        return llm.Proposal(
            spec.kpi, "actual", year, quarter, None, Decimal(12), None, None, "u", quote
        )

    assert "fiscal 2015 Q4" in dated_elsewhere(calendar, growth(2016, 1), spec)
    assert dated_elsewhere(calendar, growth(2015, 4), spec) is None
    # A date after the figure dates a comparison, not the figure.
    later = "Revenue was $5.1 billion, up 12% from $4.6 billion for the three months ended December 31, 2014."
    p = llm.Proposal(
        "revenue_growth", "actual", 2016, 1, None, Decimal(12), None, None, "u", later
    )
    growth_spec = llm.KpiSpec(
        "revenue_growth", "Revenue Growth", "percent", "rate", pattern="revenue"
    )
    assert dated_elsewhere(calendar, p, growth_spec) is None


def test_a_digit_naming_a_period_is_never_the_figure():
    from filings.kpis.grounding import locate

    def at(value, quote, percent=True, scale=""):
        found = locate(Decimal(value), scale, quote, percent)
        return found[0] if found else None

    quote = "Q1 gross margin percentage will decrease roughly 1 point on mix."
    assert at("1", quote) == quote.index("1 point")
    quote = "3Q24 revenue rose 24% on the year."
    assert at("24", quote) == quote.index("24%")
    quote = "2H25 outlook: an operating margin of 25%."
    assert at("25", quote) == quote.index("25%")
    # Currency and scale prefixes still read as figures.
    assert at("29.43", "EPS (NT$) 29.43 for the quarter", percent=False) == 10


def test_outlook_said_with_should_or_carried_by_and_is_forward():
    # A KPI whose result a table prints is asked about only in sentences
    # that look ahead: "should be" does, and so does a sentence that opens
    # on "And" after one that does.
    opex = llm.KpiSpec(
        "operating_expenses",
        "Operating Expenses",
        "usd",
        "flow",
        pattern=r"operating expenses?",
    )
    margin = llm.KpiSpec(
        "cloud_gross_margin",
        "Cloud Gross Margin",
        "percent",
        "rate",
        pattern=r"cloud gross margin",
    )
    text = (
        "Now to our outlook. We expect cost of revenue of $29.6 to $29.8 billion. "
        "And operating expense of $16.8 to $16.9 billion driven by investment. "
        "Cloud gross margin percentage should be roughly 64%. "
        "Operating expense was $15.1 billion this quarter. "
        "Cloud gross margin percentage was 68% this quarter."
    )
    found = llm.snippets(
        text,
        [opex, margin],
        forward_only=frozenset({"operating_expenses", "cloud_gross_margin"}),
    )
    bodies = [s.text for s in found]
    assert any(b.startswith("And operating expense of $16.8") for b in bodies)
    assert any("should be roughly 64%" in b for b in bodies)
    # The results a table prints stay out.
    assert not any("this quarter" in b for b in bodies)


def test_a_calendar_year_is_no_fiscal_year_where_they_differ():
    from filings.kpis.proposals import calendar_year

    june = FiscalCalendar.of(
        [
            FilingPeriod(1, "10-K", date(2025, 6, 30), 2025, 4),
            FilingPeriod(2, "10-K", date(2026, 6, 30), 2026, 4),
        ]
    )
    december = FiscalCalendar.of(
        [
            FilingPeriod(1, "10-K", date(2024, 12, 31), 2024, 4),
            FilingPeriod(2, "10-K", date(2025, 12, 31), 2025, 4),
        ]
    )
    quote = (
        "For calendar year 2026, we expect to invest roughly $190 billion in "
        "capital expenditures."
    )
    capex = llm.Proposal(
        "capital_expenditures",
        "guidance",
        2026,
        None,
        None,
        Decimal(190),
        None,
        None,
        "billions",
        quote,
    )
    assert "calendar year" in calendar_year(june, capex)
    # Where the fiscal year is the calendar year, it is the fiscal year.
    assert calendar_year(december, capex) is None
    # A sentence that names no calendar year says nothing.
    fiscal = llm.Proposal(
        "capital_expenditures",
        "guidance",
        2026,
        None,
        None,
        Decimal(190),
        None,
        None,
        "billions",
        "For fiscal 2026 we expect capex of $190 billion.",
    )
    assert calendar_year(june, fiscal) is None


def test_an_anchor_far_off_the_statements_is_another_line():
    from filings.kpis.proposals import STATEMENT_QUARTERS, STATEMENT_YEARS, off_anchor

    series = {
        f"revenue{STATEMENT_QUARTERS}": [(2026 * 4, Decimal(113))],
        f"revenue{STATEMENT_YEARS}": [(2026 * 4 + 3, Decimal(452))],
        # The KPI tables' own cells are not the statements.
        "revenue": [(2026 * 4 + 1, Decimal(1))],
    }

    def revenue(value, quarter=1, kpi="revenue"):
        return llm.Proposal(
            kpi, "actual", 2026, quarter, None, Decimal(value), None, None, "u", "q"
        )

    assert off_anchor(revenue("113"), Decimal("113"), series) is None
    # A first print a later filing restated a little stays.
    assert off_anchor(revenue("100"), Decimal("100"), series) is None
    # One segment's net sales.
    assert "113" in off_anchor(revenue("66.3"), Decimal("66.3"), series)
    assert off_anchor(revenue("452", None), Decimal("452"), series) is None
    assert off_anchor(revenue("113", None), Decimal("113"), series) is not None
    # A misread scale is not another line; implausible() judges it.
    assert off_anchor(revenue("113000"), Decimal("113000"), series) is None
    # A period the statements lack, and a KPI that is no anchor, are not judged.
    assert off_anchor(revenue("66.3", 2), Decimal("66.3"), series) is None
    assert off_anchor(revenue("1", kpi="free_cash_flow"), Decimal("1"), series) is None


def test_a_constant_currency_preface_names_the_organic_rate():
    organic = llm.KpiSpec(
        "organic_revenue_growth",
        "Organic Revenue Growth",
        "percent",
        "rate",
        pattern=r"(constant[- ]currency)[^.;]{0,80}?(revenues?|sales)",
    )
    text = (
        "Our CFO will now discuss results. All comparisons are year over year and "
        "on a constant currency basis, unless otherwise noted. Revenue was $2.6 "
        "billion, down 15%."
    )
    at = text.find("Revenue was")
    assert llm.preface_basis(text, at) == "organic"
    assert llm.preface_basis(text, text.find("Our CFO")) == ""
    assert llm.names_kpi(organic, "Revenue was $2.6 billion, down 15%.", "", "organic")
    assert not llm.names_kpi(organic, "Revenue was $2.6 billion, down 15%.")
    # "All comparisons are on a year-over-year basis unless otherwise noted"
    # names no currency basis.
    plain = "All comparisons are on a year-over-year basis unless otherwise noted. Revenue fell 15%."
    assert llm.preface_basis(plain, plain.find("Revenue")) == ""


def test_a_kpi_bounded_by_years_is_asked_and_kept_only_inside_them():
    from filings.kpis.proposals import check, in_years

    paid = llm.KpiSpec(
        "paid_memberships",
        "Paid Memberships",
        "count",
        "stock",
        pattern="paid (?:memberships|subscribers)",
        from_year=2011,
    )
    subs = llm.KpiSpec(
        "subscribers",
        "Subscribers",
        "count",
        "stock",
        pattern="subscribers",
        to_year=2011,
    )
    assert [s.kpi for s in in_years([paid, subs], 2005)] == ["subscribers"]
    assert [s.kpi for s in in_years([paid, subs], 2012)] == [
        "paid_memberships",
        "subscribers",
    ]
    assert [s.kpi for s in in_years([paid, subs], 2013)] == ["paid_memberships"]
    quote = "Of the 12,268,000 total subscribers, 11,892,000 were paid subscribers."
    proposal = llm.Proposal(
        "paid_memberships",
        "actual",
        2009,
        4,
        None,
        Decimal("11892000"),
        None,
        None,
        "units",
        quote,
    )
    why = check(
        proposal, paid, f"Results. {quote} More.", date(2010, 1, 27), None
    ).dropped
    assert "outside the KPI's years" in why


def test_a_lagged_figure_is_dated_by_its_clause_or_its_lists_lead_in():
    from filings.kpis.proposals import check

    calendar = FiscalCalendar.of(
        [
            FilingPeriod(1, "10-K", date(2015, 9, 30), 2015, 4),
            FilingPeriod(2, "10-K", date(2016, 9, 30), 2016, 4),
        ]
    )
    tpv = llm.KpiSpec(
        "total_payment_volume",
        "Payments Volume",
        "usd",
        "flow",
        pattern="payments volume",
    )
    # A growth rate between the dated clause and the amount names no other period.
    quote = (
        "Payments volume growth for the three months ended June 30, 2016, on which "
        "fiscal fourth quarter service revenue is recognized, was 9% over the prior "
        "year at $1.4 trillion."
    )
    p = llm.Proposal(
        tpv.kpi, "actual", 2016, 4, None, Decimal("1.4"), None, None, "trillions", quote
    )
    text = f"Results. {quote} More."
    assert "fiscal 2016 Q3" in check(p, tpv, text, date(2016, 10, 27), calendar).dropped
    # A list's lead-in dates the bullets under it.
    bullet = "• Payments volume grew 9% over the prior year to $1.4 trillion;"
    text = (
        "Fiscal Fourth Quarter 2016 Financial Highlights: Operational highlights for "
        "the fiscal fourth quarter, as measured by business activity through June 30, "
        f"2016, include: {bullet} • Cards rose 5%."
    )
    p = replace(p, quote=bullet)
    assert "fiscal 2016 Q3" in check(p, tpv, text, date(2016, 10, 27), calendar).dropped
    assert (
        check(
            replace(p, fiscal_quarter=3), tpv, text, date(2016, 10, 27), calendar
        ).dropped
        is None
    )


def test_a_bullet_that_dates_itself_ignores_its_lists_lead_in():
    from filings.kpis.proposals import check

    calendar = FiscalCalendar.of(
        [
            FilingPeriod(1, "10-K", date(2015, 9, 30), 2015, 4),
            FilingPeriod(2, "10-K", date(2016, 9, 30), 2016, 4),
        ]
    )
    spec = llm.KpiSpec(
        "processed_transactions",
        "Processed Transactions",
        "count",
        "flow",
        pattern="processed transactions",
    )
    bullet = (
        "• Total processed transactions for the three months ending September 30, "
        "2016, totaled 18.0 billion, a 9% increase over the prior year."
    )
    text = (
        "Highlights for the fiscal fourth quarter, as measured by business activity "
        f"through June 30, 2016, include: • Payments volume grew 9%; {bullet} End."
    )
    p = llm.Proposal(
        spec.kpi,
        "actual",
        2016,
        4,
        None,
        Decimal("18.0"),
        None,
        None,
        "billions",
        bullet,
    )
    assert check(p, spec, text, date(2016, 10, 27), calendar).dropped is None


# Segments: the model may report a KPI figure for one of the company's
# segments, stored on its axis and member.

SEGMENTS = [("Business Segment", "Walmart U.S."), ("Business Segment", "Sam's Club")]


def test_without_segments_the_prompt_and_schema_are_unchanged():
    plain = llm.instructions("Acme", [REVENUE, MEMBERS])
    assert llm.instructions("Acme", [REVENUE, MEMBERS], ()) == plain
    assert "segments and regions" not in plain
    assert llm.schema(2, ["revenue"], ()) == llm.schema(2, ["revenue"])
    item = llm.schema(2, ["revenue"])["properties"]["facts"]["items"]
    assert "segment" not in item["properties"]
    # The segment rules are the only addition, after the last rule.
    with_segments = llm.instructions("Acme", [REVENUE, MEMBERS], SEGMENTS)
    assert "Acme's segments and regions: Walmart U.S., Sam's Club." in with_segments
    rules = llm._segment_rules("Acme", SEGMENTS)
    assert rules and with_segments.replace(rules, "") == plain


def test_with_segments_the_schema_offers_them_and_the_company():
    item = llm.schema(2, ["revenue"], SEGMENTS)["properties"]["facts"]["items"]
    assert item["properties"]["segment"] == {
        "type": "string",
        "enum": ["", "Walmart U.S.", "Sam's Club"],
    }
    # A member on two axes is offered once.
    twice = [*SEGMENTS, ("Geographical", "Walmart U.S.")]
    item = llm.schema(2, ["revenue"], twice)["properties"]["facts"]["items"]
    assert item["properties"]["segment"]["enum"] == ["", "Walmart U.S.", "Sam's Club"]


def test_a_segment_answer_lands_on_its_cut_and_anything_unlisted_is_the_company():
    answer = {
        "facts": [
            _fact(segment="Walmart U.S."),
            _fact(segment=""),
            _fact(segment="Flipkart"),  # not listed
            _fact(),  # no segment field
            _fact(segment=" Sam's Club "),
        ]
    }
    proposals = llm.parse_answer(answer, BATCH, {"revenue"}, None, SEGMENTS)
    assert [(p.axis, p.member) for p in proposals] == [
        ("Business Segment", "Walmart U.S."),
        ("", ""),
        ("", ""),
        ("", ""),
        ("Business Segment", "Sam's Club"),
    ]
    # Without segments a member answer is the company's.
    (p,) = llm.parse_answer(
        {"facts": [_fact(segment="Walmart U.S.")]}, BATCH, {"revenue"}
    )
    assert (p.axis, p.member) == ("", "")
    # A member on two axes takes the first listed.
    twice = [("Geographical", "Walmart U.S."), *SEGMENTS]
    assert llm._cut("Walmart U.S.", {m: a for a, m in reversed(twice)}) == {
        "axis": "Geographical",
        "member": "Walmart U.S.",
    }
    assert llm._cut(None, {}) == {}


def test_propose_shows_the_segments_in_the_prompt_and_schema(tmp_path):
    asked = []

    def fake(prompt, schema):
        asked.append((prompt, schema))
        return {"facts": [_fact(n=1, kpi="revenue", segment="Walmart U.S.")]}

    found = list(
        llm.propose(
            fake,
            "Acme",
            [REVENUE],
            "Q3 2026",
            "2026-10-21",
            DOCUMENT,
            segments=SEGMENTS,
        )
    )
    prompt, schema = asked[0]
    assert prompt.startswith(llm.instructions("Acme", [REVENUE], SEGMENTS))
    assert "segment" in schema["properties"]["facts"]["items"]["properties"]
    assert [(p.axis, p.member) for p in found] == [("Business Segment", "Walmart U.S.")]


def test_a_segments_figure_skips_the_checks_against_the_companys_series():
    from filings.kpis.proposals import STATEMENT_QUARTERS

    text = (
        "Revenue was $20.0 billion in the quarter. "
        "Mobility revenue was $4.9 billion in the quarter. More."
    )
    # The statements hold the company's revenue: 20 billion for 2026 Q3.
    series = {f"revenue{STATEMENT_QUARTERS}": [(2026 * 4 + 2, Decimal(20e9))]}

    def proposal(quote, value, member=""):
        return llm.Proposal(
            "revenue",
            "actual",
            2026,
            3,
            None,
            Decimal(value),
            None,
            None,
            "billions",
            quote,
            axis="Business Segment" if member else "",
            member=member,
        )

    quote = "Mobility revenue was $4.9 billion in the quarter."
    published = date(2026, 10, 28)
    company = check(
        proposal(quote.replace("Mobility r", "R"), "4.9"),
        REVENUE,
        text.replace("Mobility r", "R"),
        published,
        CALENDAR,
        series,
        "Acme",
    )
    assert "another line's amount" in company.dropped
    segment = check(
        proposal(quote, "4.9", "Mobility"),
        REVENUE,
        text,
        published,
        CALENDAR,
        series,
        "Acme",
    )
    assert (segment.dropped, segment.value) == (None, Decimal("4.9e9"))
    # A segment the sentence does not name is not that segment's figure.
    other = check(
        proposal(quote, "4.9", "Delivery"),
        REVENUE,
        text,
        published,
        CALENDAR,
        series,
        "Acme",
    )
    assert 'segment "Delivery" is not named' in other.dropped


def test_a_segments_figure_is_not_dropped_for_a_table_printing_the_companys():
    calendar = FiscalCalendar.of([FilingPeriod(1, "10-K", date(2025, 12, 31), 2025, 4)])
    text = "Mobility revenue was $3.5 billion in the third quarter."

    def ask(prompt, schema):
        return {
            "facts": [
                _fact(
                    n=1,
                    kpi="revenue",
                    kind="actual",
                    year=2026,
                    period="Q3",
                    amount=[3.5],
                    segment=member,
                )
                for member in ("Mobility", "")
            ]
        }

    found = candidates(
        ask,
        "Acme",
        [REVENUE],
        date(2026, 10, 28),
        text,
        calendar,
        printed={("revenue", 2026, 3)},
        verify=False,
        segments=[("Business Segment", "Mobility")],
    )
    by_member = {c.proposal.member: c.dropped for c in found}
    assert by_member["Mobility"] is None
    assert by_member[""] is not None


def test_a_company_figure_the_part_check_finds_a_segments_is_that_segments():
    calendar = FiscalCalendar.of([FilingPeriod(1, "10-K", date(2025, 12, 31), 2025, 4)])
    text = (
        "Computing and Graphics segment revenue was $3.5 billion in the third "
        "quarter. Client and Gaming segment revenue was $2.0 billion. Mobile "
        "segment revenue was $1.0 billion."
    )

    def ask(prompt, schema):
        return {
            "facts": [
                _fact(
                    n=n,
                    kpi="revenue",
                    kind="actual",
                    year=2026,
                    period="Q3",
                    amount=[amount],
                    segment="",
                )
                for n, amount in ((1, 3.5), (2, 2.0), (3, 1.0))
            ]
        }

    found = candidates(
        ask,
        "Acme",
        [REVENUE],
        date(2026, 10, 28),
        text,
        calendar,
        verify=False,
        segments=[
            ("Product", "Computing and Graphics"),
            ("Product", "Client"),
            ("Product", "Client and Gaming"),
        ],
    )
    by_value = {c.proposal.value: c for c in found}
    # Filed on the company, named the segment: the segment's.
    assert by_value[Decimal("3.5")].dropped is None
    assert by_value[Decimal("3.5")].proposal.member == "Computing and Graphics"
    # "Client" is in the longer name only: Client and Gaming's.
    assert by_value[Decimal("2.0")].proposal.member == "Client and Gaming"
    # A part that names no listed segment stays dropped on the company.
    assert by_value[Decimal("1.0")].dropped is not None
    assert by_value[Decimal("1.0")].proposal.member == ""


def test_a_line_named_inside_a_named_segment_is_the_lines():
    # "Within MIS, global corporate finance revenue": MIS and Corporate
    # Finance are both named, and the name right before "revenue" is the
    # figure's (issue 780). Two lines named before "revenue" stay dropped.
    calendar = FiscalCalendar.of([FilingPeriod(1, "10-K", date(2025, 12, 31), 2025, 4)])
    text = (
        "Within MIS, global corporate finance revenue of $244.9 million in the "
        "third quarter increased 73% from the prior-year period."
    )

    def ask(prompt, schema):
        return {
            "facts": [
                _fact(
                    n=n,
                    kpi="revenue",
                    kind="actual",
                    year=2026,
                    period="Q3",
                    amount=[amount],
                    segment="",
                )
                for n, amount in ((1, 244.9),)
            ]
        }

    found = candidates(
        ask,
        "Acme",
        [REVENUE],
        date(2026, 10, 28),
        text,
        calendar,
        verify=False,
        segments=[
            ("Business Segment", "MIS"),
            ("Product", "Corporate Finance"),
            ("Product", "Structured Finance"),
        ],
    )
    by_value = {c.proposal.value: c for c in found}
    assert by_value[Decimal("244.9")].dropped is None
    assert by_value[Decimal("244.9")].proposal.member == "Corporate Finance"
    # Two lines each named right before the mention stay ambiguous.
    both = [
        (("Product", "Corporate Finance"), "corporate finance"),
        (("Business Segment", "MIS"), "MIS"),
    ]
    assert (
        proposals_module._named_before_mention(
            both,
            'a part of the KPI: "MIS" ... "revenue"',
            "MIS revenue and corporate finance revenue rose 20%.",
        )
        == both
    )


def test_a_company_figure_on_a_segment_the_model_filed_is_no_second_fact():
    # An annual MD&A moves both onto the year: the company copy repeats the
    # segment's own fact and stays dropped.
    calendar = FiscalCalendar.of([FilingPeriod(1, "10-K", date(2025, 12, 31), 2025, 4)])
    text = "Computing and Graphics segment revenue was $3.5 billion in 2026, up 20%."

    def ask(prompt, schema):
        return {
            "facts": [
                _fact(
                    n=1,
                    kpi="revenue",
                    kind="actual",
                    year=2026,
                    period="Q4",
                    amount=[3.5],
                    segment=segment,
                )
                for segment in ("Computing and Graphics", "")
            ]
        }

    found = candidates(
        ask,
        "Acme",
        [REVENUE],
        date(2027, 2, 10),
        text,
        calendar,
        verify=False,
        segments=[("Product", "Computing and Graphics")],
        annual=True,
    )
    kept = [c for c in found if c.dropped is None]
    assert [(c.proposal.member, c.proposal.fiscal_quarter) for c in kept] == [
        ("Computing and Graphics", None)
    ]


def test_a_year_to_date_moved_onto_a_year_a_table_prints_is_the_tables():
    spec = llm.KpiSpec(
        "operating_cash_flow",
        "Operating Cash Flow",
        "usd",
        "flow",
        pattern=r"cash provided by operat",
    )
    calendar = FiscalCalendar.of(
        [
            FilingPeriod(1, "10-K", date(2002, 12, 31), 2002, 4),
            FilingPeriod(2, "10-K", date(2003, 12, 31), 2003, 4),
        ]
    )
    text = (
        "Highlights include net cash provided by operating activities of $300 "
        "million. Net cash provided by operating activities year-to-date was "
        "$300 million."
    )
    fact = _fact(
        n=1,
        kpi="operating_cash_flow",
        kind="actual",
        year=2003,
        period="Q4",
        amount=[300],
        scale="millions",
    )

    def run(printed):
        (found,) = candidates(
            lambda prompt, schema: {"facts": [fact]},
            "Acme",
            [spec],
            date(2004, 2, 10),
            text,
            calendar,
            verify=False,
            printed=printed,
        )
        return found

    assert run(frozenset()).dropped is None
    assert run(frozenset({("operating_cash_flow", 2003, None)})).dropped == (
        "a table prints this result"
    )


def test_a_segments_fact_is_scored_on_its_member():
    from filings.scripts.kpi_eval import _key, _same_slot, matches, scorable

    def kept(member):
        p = replace(_kept("comparable_sales_growth", 4).proposal, member=member)
        return Candidate(p, Decimal(4), None, None, None)

    fact = {**_golden("comparable_sales_growth", 4), "member": "Walmart U.S."}
    company_fact = _golden("comparable_sales_growth", 4)
    assert _same_slot(kept("Walmart U.S."), fact) and matches(
        kept("Walmart U.S."), fact
    )
    assert not _same_slot(kept(""), fact)
    assert not _same_slot(kept("Sam's Club"), fact)
    # A golden row without the column is the company's.
    assert _same_slot(kept(""), company_fact)
    assert not _same_slot(kept("Walmart U.S."), company_fact)
    # Filed under the company, or under another segment: the cut is wrong.
    assert wrong_kind(kept(""), [fact]) == "cut"
    assert wrong_kind(kept("Walmart U.S."), [company_fact]) == "cut"
    assert wrong_kind(kept("Sam's Club"), [fact]) == "cut"
    # The company's keys are unchanged; a segment's names its member.
    assert _key("revenue", "actual", 2026, "Q3", "1") == "revenue actual FY2026 Q3 1"
    assert _key("revenue", "actual", 2026, "Q3", "1", "Mobility") == (
        "revenue [Mobility] actual FY2026 Q3 1"
    )
    # A segment's fact is never a table's.
    assert not _excluded(fact, frozenset({"comparable_sales_growth"}), (), ())

    # A document labelled for the company alone does not judge segments.
    both = [kept("Walmart U.S."), kept("")]
    assert scorable(both, [company_fact]) == ([both[1]], 1)
    assert scorable(both, [company_fact, fact]) == (both, 0)
    assert scorable(both, []) == ([both[1]], 1)


def test_a_segment_sentence_stays_a_candidate_for_a_kpi_a_table_prints():
    # The table prints the company's comparable sales; the release's prose
    # adds the segments'.
    spec = llm.KpiSpec(
        "comparable_sales_growth",
        "Comparable sales growth",
        "percent",
        "rate",
        pattern=r"comp(?:arable)? sales",
    )
    text = (
        "Walmart U.S. comparable sales grew 4.1% in the quarter.\n"
        "Consolidated comparable sales grew 4.4% in the quarter.\n"
    )
    segments = (("Business Segment", "Walmart U.S."),)
    covered = frozenset({"comparable_sales_growth"})
    shown = [s.text for s in llm.snippets(text, [spec], covered, segments)]
    assert shown == ["Walmart U.S. comparable sales grew 4.1% in the quarter."]
    assert llm.snippets(text, [spec], covered) == []


def test_a_segments_name_over_a_run_of_bullets_is_the_sentences_section():
    # PDF text: no line for the heading. The model is shown the segment's
    # name over the bullets; a heading that names no segment is not shown.
    spec = llm.KpiSpec(
        "ecommerce_sales_growth",
        "eCommerce Sales Growth",
        "percent",
        "rate",
        pattern=r"e-?commerce",
    )
    segments = (("Product", "Zentra Overseas"),)
    text = (
        "Operating income (cc)1 $1.3 $1.2 $0.1 5.7% Zentra Overseas • Growth in "
        "net sales across markets • eCommerce sales up 19%, led by pickup"
    )
    shown = {
        s.text: s.section for s in llm.snippets(text, [spec], frozenset(), segments)
    }
    assert shown["• eCommerce sales up 19%, led by pickup"] == "Zentra Overseas"
    other = text.replace("Zentra Overseas", "Highlights")
    shown = {
        s.text: s.section for s in llm.snippets(other, [spec], frozenset(), segments)
    }
    assert shown["• eCommerce sales up 19%, led by pickup"] == ""
    # A heading that only mentions a segment is not that segment's.
    other = text.replace("Zentra Overseas", "Bodega and Zentra Overseas")
    shown = {
        s.text: s.section for s in llm.snippets(other, [spec], frozenset(), segments)
    }
    assert shown["• eCommerce sales up 19%, led by pickup"] == ""
    # Without segments nothing is looked up.
    assert (
        llm.segment_heading(text, "• eCommerce sales up 19%, led by pickup", ()) == ""
    )


def test_names_segment_matches_whole_words_and_either_apostrophe():
    segments = (("Business Segment", "Sam's Club"), ("Business Segment", "MA"))
    assert llm.names_segment("Sam’s Club comp sales grew 6.2%", segments)
    assert not llm.names_segment("Mastercard margins", segments)


def test_a_sentence_that_refers_back_names_the_kpi_of_the_one_before():
    organic = llm.KpiSpec(
        "organic_revenue_growth",
        "Organic Revenue Growth",
        "percent",
        "rate",
        pattern=r"(revenues?)(?:[^.;]|\.(?=\s?\d)){0,160}?(f/?x[- ]neutral)",
    )
    revenue = llm.KpiSpec("revenue", "Revenue", "usd", "flow", pattern="revenue")
    text = (
        "We will keep growing free cash flow.\nFor 2026, we forecast revenue of "
        "$50.7B-$51.7B. This represents 12%-14% "
        "year over year growth (or 11%-13% F/X neutral growth). Margins rose. "
        "We expect revenue of $12B. It grew 5% on a F/X neutral basis."
    )
    at = text.find("This represents")
    assert llm.referred_to(text, at).startswith("For 2026, we forecast revenue")
    # Only "This/That/Which represents, equates, implies, ..." refers back.
    assert llm.referred_to(text, text.find("It grew")) == ""
    found = llm.snippets(text, [organic, revenue])
    (back,) = [s for s in found if s.text.startswith("This represents")]
    # The figure is the sentence's own; revenue stays with the sentence
    # that names it alone.
    assert back.kpis == ("organic_revenue_growth",)
    growth = llm.KpiSpec(
        "revenue_growth",
        "Revenue Growth",
        "percent",
        "rate",
        pattern=r"revenues?(?:[^.;]|\.(?=\s?\d)){0,120}?\b(grow|growth)|\bgrowing\b(?:[^.;]){0,80}?revenue",
    )
    # The sentence before ends at a line break too, so "growing" two
    # sentences back does not name revenue growth by itself.
    assert llm.names_kpi(
        growth, text[at:].split(")")[0], before=llm.referred_to(text, at)
    )
    assert not any(s.text.startswith("It grew") for s in found)
    sentence = "This represents 15%-16% growth, or 16%-17% on a F/X neutral basis."
    assert not llm.names_kpi(organic, sentence)
    assert llm.names_kpi(organic, sentence, before="We forecast revenue of $45B.")
    # A sentence before that names the KPI itself lends nothing.
    assert not llm.names_kpi(
        organic, "This represents 3% growth.", before="Revenue rose 5% F/X neutral."
    )


def test_settings_that_turn_reasoning_on_are_refused_unless_an_experiment(
    monkeypatch,
):
    monkeypatch.delenv("KPI_LLM_REASONING", raising=False)
    off = '{"reasoning": {"effort": "none"}, "provider": {"only": ["x"]}}'
    monkeypatch.setenv("KPI_LLM_EXTRA_BODY", off)
    assert llm._extra_body()["reasoning"] == {"effort": "none"}
    for on in (
        '{"reasoning": {"effort": "low"}}',
        '{"reasoning": {"enabled": true}}',
        '{"reasoning": {"max_tokens": 2000}}',
        '{"chat_template_kwargs": {"enable_thinking": true}}',
    ):
        monkeypatch.setenv("KPI_LLM_VERIFY_EXTRA_BODY", on)
        with pytest.raises(ValueError, match="turns reasoning on"):
            llm._extra_body("KPI_LLM_VERIFY_EXTRA_BODY")
    monkeypatch.setenv("KPI_LLM_REASONING", "1")
    assert llm._extra_body("KPI_LLM_VERIFY_EXTRA_BODY")


def test_an_answer_that_reasoned_stops_the_run_unless_an_experiment(monkeypatch):
    monkeypatch.delenv("KPI_LLM_REASONING", raising=False)
    usage = {
        "prompt_tokens": 10,
        "completion_tokens": 50,
        "total_tokens": 60,
        "completion_tokens_details": {"reasoning_tokens": 40},
    }
    ask, _ = _server(monkeypatch, (200, _completion('{"facts": []}', usage=usage)))
    with pytest.raises(llm.ConfigError, match="reasoned"):
        ask("prompt", {})
    monkeypatch.setenv("KPI_LLM_REASONING", "1")
    assert ask("prompt", {}) == {"facts": []}
    usage["completion_tokens_details"]["reasoning_tokens"] = 0
    monkeypatch.delenv("KPI_LLM_REASONING")
    ask, _ = _server(monkeypatch, (200, _completion('{"facts": []}', usage=usage)))
    assert ask("prompt", {}) == {"facts": []}


def test_a_half_year_rate_of_a_quarterly_kpi_is_dropped():
    tax = llm.KpiSpec("effective_tax_rate", "Tax Rate", "percent", "rate")
    fcf = llm.KpiSpec("free_cash_flow", "Free Cash Flow", "usd", "flow")

    def half(year, kind="actual"):
        return llm.Proposal(
            "effective_tax_rate", kind, year, 2, 1, Decimal("25.1"), None, None, "", "q"
        )

    # 2021 holds a printed quarter; 2023 only a calculated one.
    series = {
        f"effective_tax_rate{QUARTERS}": [
            (2021 * 4 + 0, Decimal(1)),
            (2023 * 4 + 3, Decimal(0)),
        ]
    }
    assert half_of_quarterly(half(2021), tax, series) is not None
    assert half_of_quarterly(half(2022, "guidance"), tax, series) is not None
    assert half_of_quarterly(half(2023), tax, series) is not None
    # Two years from any printed quarter, only a series printed by the half
    # keeps its halves; a KPI with no series yet is quarterly.
    assert half_of_quarterly(half(2025), tax, series) is not None
    assert half_of_quarterly(half(2025), tax, {}) is not None
    series[f"effective_tax_rate{HALVES}"] = [(2026, Decimal(1))]
    assert half_of_quarterly(half(2025), tax, series) is None
    quarter = replace(half(2021), fiscal_half=None)
    assert half_of_quarterly(quarter, tax, series) is None
    # A segment's six months are judged like the company's.
    segment = replace(half(2021), axis="Business Segment", member="Walmart U.S.")
    assert half_of_quarterly(segment, tax, series) is not None
    assert half_of_quarterly(replace(segment, fiscal_year=2025), tax, series) is None
    # A flow's six months give its second quarter, a balance's its close.
    flow = replace(half(2021), kpi="free_cash_flow")
    series[f"free_cash_flow{QUARTERS}"] = series[f"effective_tax_rate{QUARTERS}"]
    assert half_of_quarterly(flow, fcf, series) is None
    backlog = llm.KpiSpec("backlog", "Backlog", "usd", "stock")
    assert half_of_quarterly(replace(half(2021), kpi="backlog"), backlog, {}) is None


def test_operating_expenses_are_not_non_operating_expense():
    rows = {
        r["kpi"]: r["quote_pattern"]
        for r in override_files.read_rows("kpi-definitions.csv", companies=[0])
    }
    for kpi in ("operating_expenses", "non_gaap_operating_expenses"):
        pattern = re.compile(rows[kpi], re.I)
        for quote in (
            "We expect non-operating expense to be in the $200 million range, "
            "on a non-GAAP basis.",
            "Nonoperating expenses were $12 million, on a non-GAAP basis.",
            "Non\u2011operating expense was $3 million on a non-GAAP basis.",
        ):
            assert not pattern.search(quote), (kpi, quote)
        assert pattern.search(
            "Non-GAAP operating expenses are expected to be $2.8 billion."
        ), kpi


def test_a_kpi_named_after_a_segment_is_checked_on_the_segment_then_moved():
    share = llm.KpiSpec(
        "ma_recurring_revenue_share",
        "MA Recurring Revenue Share",
        "percent",
        "rate",
        pattern="recurring revenue",
    )
    calendar = FiscalCalendar.of([FilingPeriod(1, "10-K", date(2021, 12, 31), 2021, 4)])
    text = (
        "Moody’s Analytics (MA)\n"
        "Second Quarter 2022\n"
        "•Recurring revenue comprised 95% of total MA revenue.\n"
    )

    def ask(prompt, schema):
        return {
            "facts": [
                _fact(
                    n=1,
                    measure="recurring revenue share",
                    kpi="ma_recurring_revenue_share",
                    kind="actual",
                    year=2022,
                    period="Q2",
                    amount=[95],
                    scale="units",
                    segment=member,
                )
            ]
        }

    # Filed on the segment, or on the company: under its own segment's
    # heading the figure is the company's either way.
    for member in ("Moody's Analytics", ""):
        _named_after_a_segment(ask, share, text, calendar)


def _named_after_a_segment(ask, share, text, calendar):
    (found,) = candidates(
        ask,
        "Moody's Corporation",
        [share],
        date(2022, 7, 26),
        text,
        calendar,
        verify=False,
        segments=[("Business Segment", "Moody's Analytics")],
        segment_names={("Business Segment", "Moody's Analytics"): ("MA",)},
    )
    # Checked as the company's, the heading made it a part of the KPI.
    assert found.dropped is None
    assert (found.proposal.axis, found.proposal.member) == ("", "")


def test_a_heading_may_end_on_an_initialism():
    """Walmart's releases head Sam's Club's bullets "Sam’s Club U.S.": the
    stop of "U.S." ends no sentence, and the bullets are that segment's."""
    assert llm.is_heading("Sam’s Club U.S.")
    assert llm.is_heading("Walmart U.S.")
    assert not llm.is_heading("Net sales grew in the U.S.")
    text = (
        "Walmart International\n•eCommerce sales grew 20%\n"
        "Operating income $0.6 $0.6 $0.0 5.5%\n"
        "Sam’s Club U.S.\n•Membership income grew 9.6% with steady growth\n"
    )
    at = text.index("•Membership")
    assert llm.heading_before(text, at) == "Sam’s Club U.S."


def test_a_market_slide_under_a_segment_is_not_the_segments_heading():
    segments = (("Product", "Zentra Overseas"),)
    text = (
        "Zentra Overseas - key market highlights Canada • Comp sales grew 4.1% "
        "• eCommerce sales grew 37%\n\nZentra Overseas - quarterly financial "
        "highlights Sales • eCommerce sales grew 19%"
    )
    assert llm.segment_heading(text, "• eCommerce sales grew 37%", segments) == ""
    assert llm.segment_heading(text, "• eCommerce sales grew 19%", segments) == (
        "Zentra Overseas - quarterly financial highlights Sales"
    )


def test_a_table_caption_is_no_slide_title():
    from filings.kpis import clauses

    text = "US$ in millions, except percentages • Litigation provision: we recorded"
    assert clauses.line_title(text, text.find("• Litigation")) == ""


def test_a_segment_named_for_markets_keeps_its_heading():
    segments = (("Business Segment", "Market Intelligence"),)
    text = "Market Intelligence: Business highlights • Revenue grew 7%"
    assert llm.segment_heading(text, "• Revenue grew 7%", segments) == (
        "Market Intelligence: Business highlights"
    )


def test_a_zero_percent_is_a_figure_and_a_bare_zero_is_not():
    quote = (
        "Our effective tax rate ... was 11% and 0% (reflective of discrete items) "
        "for the quarters ended December 31, 2018 and 2019, respectively."
    )
    assert value_in_units(Decimal(0), "units", quote, percent=True) == Decimal(0)
    assert value_in_units(Decimal(0), "units", "We had 0 stores in 2019.") is None


# Backlog 4.5 round 1 (December 2026): a flow's year to date is kept on it.


def _year_to_date_run(text, published, year_end, *facts, kpi=None):
    spec = kpi or llm.KpiSpec(
        "operating_cash_flow",
        "Operating Cash Flow",
        "usd",
        "flow",
        pattern=r"cash provided by operat",
    )
    calendar = FiscalCalendar.of([FilingPeriod(1, "10-K", year_end, year_end.year, 4)])

    def ask(prompt, schema):
        return {"facts": list(facts)}

    return candidates(ask, "Acme", [spec], published, text, calendar, verify=False)


def test_a_flows_nine_months_are_kept_as_its_year_to_date():
    from filings.scripts.kpi_eval import period_of

    text = (
        "Net cash provided by operating activities was $93 million in the first "
        "nine months of 2003, compared to $61 million in the first nine months of 2002."
    )
    found = _year_to_date_run(
        text,
        date(2003, 11, 10),
        date(2002, 12, 31),
        _fact(
            kpi="operating_cash_flow",
            kind="actual",
            year=2003,
            period="Q3",
            amount=[93],
            scale="millions",
        ),
        _fact(
            kpi="operating_cash_flow",
            kind="actual",
            year=2002,
            period="Q3",
            amount=[61],
            scale="millions",
        ),
    )
    assert [(c.dropped, period_of(c), c.value) for c in found] == [
        (None, "9M", Decimal(93_000_000)),
        (None, "9M", Decimal(61_000_000)),
    ]


def test_a_year_to_date_that_closes_another_quarter_stays_dropped():
    # A first quarter's six months ended December 31 are no first half: the
    # fiscal year ends in September.
    text = (
        "Net cash provided by operating activities was $1.2 billion for the six "
        "months ended December 31, 2025."
    )
    (found,) = _year_to_date_run(
        text,
        date(2026, 1, 30),
        date(2025, 9, 30),
        _fact(
            kpi="operating_cash_flow",
            kind="actual",
            year=2026,
            period="Q1",
            amount=[1.2],
        ),
    )
    assert "six-month" in found.dropped


def test_storage_deployed_through_the_second_quarter_is_the_first_half():
    from filings.scripts.kpi_eval import period_of

    storage = llm.KpiSpec(
        "energy_storage_deployed",
        "Energy Storage Deployed",
        "gwh",
        "flow",
        pattern=r"deploy\w* [\d.,]+ ?[GM]Wh",
    )
    text = (
        "In 2021, we have deployed 1.72 GWh of energy storage products and 177 "
        "megawatts of solar energy systems through the second quarter."
    )
    (found,) = _year_to_date_run(
        text,
        date(2021, 7, 27),
        date(2020, 12, 31),
        # The model reads the G as billions.
        _fact(
            kpi="energy_storage_deployed",
            kind="actual",
            year=2021,
            period="Q2",
            amount=[1.72],
            scale="billions",
        ),
        kpi=storage,
    )
    assert (found.dropped, period_of(found), found.value) == (
        None,
        "H1",
        Decimal("1.72"),
    )


def test_an_annual_reports_fourth_quarter_is_its_year():
    from filings.kpis.proposals import annual_report, on_year

    growth = llm.Proposal(
        "linkedin_sessions_growth",
        "actual",
        2019,
        4,
        None,
        Decimal(27),
        None,
        None,
        "units",
        "LinkedIn revenue increased 28%, with record levels of engagement "
        "highlighted by LinkedIn sessions growth of 27%.",
    )
    assert on_year(growth).fiscal_quarter is None
    quarter = replace(growth, quote="Revenue for the fourth quarter grew 27%.")
    assert on_year(quarter).fiscal_quarter == 4
    assert annual_report("10-K", "mdna") and annual_report("20-F", "mdna")
    assert not annual_report("10-Q", "mdna") and not annual_report("10-K", "release")


def test_a_respectively_pair_of_days_dates_each_figure():
    from filings.kpis.proposals import dated_by_pair

    # Costco's 52- or 53-week year ends: May 11, 2008 is fiscal 2008 Q3.
    calendar = FiscalCalendar.of(
        [
            FilingPeriod(1, "10-K", date(2007, 9, 2), 2007, 4),
            FilingPeriod(2, "10-Q", date(2008, 5, 11), 2008, 3),
            FilingPeriod(3, "10-K", date(2008, 8, 31), 2008, 4),
        ]
    )
    spec = llm.KpiSpec(
        "cash_and_marketable_securities",
        "Cash and Marketable Securities",
        "usd",
        "stock",
        pattern="short-term investments",
    )
    quote = (
        "Our primary sources of liquidity are existing cash and cash equivalents and "
        "short-term investments balances, which were $3.65 billion and $3.36 billion "
        "at May 11, 2008 and September 2, 2007, respectively."
    )

    def balance(value):
        return llm.Proposal(
            spec.kpi,
            "actual",
            2008,
            3,
            None,
            Decimal(value),
            None,
            None,
            "billions",
            quote,
        )

    assert dated_by_pair(calendar, balance("3.65"), spec) is None
    assert "fiscal 2007 Q4" in dated_by_pair(calendar, balance("3.36"), spec)


def test_a_bare_dollar_amount_takes_its_sections_scale():
    from filings.kpis.proposals import _in_document_scale

    spec = llm.KpiSpec(
        "cash_and_marketable_securities",
        "Cash and Marketable Securities",
        "usd",
        "stock",
        pattern="short-term investments",
    )
    quote = (
        "Future expenditures will be financed with cash and cash equivalents and "
        "short-term investments (totaling $2,287,646 as of February 15, 2004)."
    )
    text = "Item 2\n(dollars in thousands, except per share data)\nResults.\n" + quote

    def balance(value, scale):
        return llm.Proposal(
            spec.kpi, "actual", 2004, 2, None, Decimal(value), None, None, scale, quote
        )

    assert _in_document_scale(balance("2287646", "units"), spec, text).scale == (
        "thousands"
    )
    # A scale the model named, or a section with no scale line, stays.
    assert _in_document_scale(balance("2287646", "thousands"), spec, text) is None
    assert _in_document_scale(balance("2287646", "units"), spec, quote) is None
    # An amount printed with its own scale is read at it.
    scaled = quote.replace("$2,287,646", "$2.3 billion")
    assert (
        _in_document_scale(
            replace(balance("2.3", "units"), quote=scaled),
            spec,
            text.replace(quote, scaled),
        )
        is None
    )
