"""Business-description similarity, TNIC's method (filings.graph.similarity)."""

from __future__ import annotations

import math
from collections import Counter

import pytest

from filings.graph import similarity
from filings.scripts import tnic_trial


def test_words_leave_out_function_words_places_and_short_words() -> None:
    found = similarity.words(
        "We operate warehouses in the United States and Canada, and we sell "
        "memberships. Our warehouses sell groceries; an ox is no word."
    )
    assert found == Counter(
        {
            "operate": 1,
            "warehouses": 2,
            "sell": 2,
            "memberships": 1,
            "groceries": 1,
            "word": 1,
        }
    )


def _universe() -> dict[str, Counter[str]]:
    return {
        "visa": Counter({"interchange": 3, "acquirers": 2, "debit": 2, "network": 1}),
        "mastercard": Counter(
            {"interchange": 2, "acquirers": 1, "debit": 1, "network": 1}
        ),
        "costco": Counter({"warehouses": 4, "memberships": 2, "network": 1}),
        "walmart": Counter(
            {"warehouses": 1, "memberships": 1, "stores": 3, "network": 1}
        ),
        "nvidia": Counter({"gpus": 5, "network": 1}),
    }


def test_a_pair_scores_the_cosine_of_its_binary_vectors() -> None:
    scores = similarity.score(_universe(), common_share=0.8)
    # "network" is used by all five, more than 80%: common, counted by no one.
    assert "network" not in scores.vocabulary
    assert scores.score("visa", "mastercard") == pytest.approx(1.0)
    # Costco: warehouses, memberships; Walmart: those and stores.
    assert scores.score("costco", "walmart") == pytest.approx(2 / math.sqrt(2 * 3))
    assert scores.score("visa", "nvidia") == 0
    ((nearest, value),) = scores.nearest("costco", 1)
    assert nearest == "walmart" and value == pytest.approx(2 / math.sqrt(6))


def test_a_word_no_other_firm_uses_still_lengthens_its_vector() -> None:
    descriptions = {
        "a": Counter({"shared": 1, "own": 1}),
        "b": Counter({"shared": 1}),
        "c": Counter({"other": 1}),
    }
    scores = similarity.score(descriptions, common_share=1.0)
    assert scores.score("a", "b") == pytest.approx(1 / math.sqrt(2))


def test_weighted_vectors_count_rarer_words_more() -> None:
    scores = similarity.score(_universe(), weighted=True, common_share=0.8)
    binary = similarity.score(_universe(), common_share=0.8)
    assert 0 < scores.score("costco", "walmart") < 1
    assert scores.score("costco", "walmart") != pytest.approx(
        binary.score("costco", "walmart")
    )


def test_the_threshold_relates_the_share_of_pairs_asked() -> None:
    scores = similarity.score(_universe(), common_share=0.8)
    # Ten pairs: visa-mastercard 1.0, costco-walmart 0.82, the rest 0.
    assert scores.threshold(0.1) > 0.8
    assert scores.threshold(0.2) < 0.9
    assert sum(s > scores.threshold(0.1) for s in scores.pair_scores()) == 1


def test_segments_may_take_their_word_counts_from_another_universe() -> None:
    universe = _universe()
    units = {
        "cloud a": Counter({"network": 1, "gpus": 1}),
        "cloud b": Counter({"network": 1, "gpus": 1}),
    }
    scores = similarity.score(units, frequency_from=universe, common_share=0.8)
    # "network" is common among the filers, so only "gpus" counts.
    assert scores.vocabulary == frozenset(universe_words(universe)) - {"network"}
    assert scores.score("cloud a", "cloud b") == pytest.approx(1.0)


def universe_words(universe: dict[str, Counter[str]]) -> set[str]:
    return {w for counts in universe.values() for w in counts}


def test_the_shared_words_rarest_first() -> None:
    universe = _universe()
    scores = similarity.score(universe, common_share=0.8)
    assert scores.shared_words("costco", "walmart", universe) == [
        "memberships",
        "warehouses",
    ]


def test_auc_counts_ties_half() -> None:
    assert similarity.auc([0.9, 0.1, 0.5], [True, False, False]) == 1.0
    assert similarity.auc([0.5, 0.5], [True, False]) == 0.5
    assert math.isnan(similarity.auc([0.5], [True]))


def _row(**kw: str) -> dict[str, str]:
    row = {
        "cik": "1",
        "name": "A",
        "sic": "7372",
        "adsh": "0001-26-000001",
        "form": "10-K",
        "period": "20251231",
        "filed": "20260220",
        "instance": "a-20251231_htm.xml",
    }
    row.update(kw)
    return row


def test_the_fiscal_year_is_compustat_s_june_to_may() -> None:
    assert tnic_trial.in_year("20250630", 2025)
    assert tnic_trial.in_year("20260131", 2025)  # Walmart's year to January 2026
    assert not tnic_trial.in_year("20250131", 2025)  # its year to January 2025
    assert not tnic_trial.in_year("20260630", 2025)


def test_a_filer_s_latest_10_k_of_the_year_is_read_from_its_primary_document() -> None:
    found, left = tnic_trial.filers(
        [
            _row(),
            _row(adsh="0001-26-000009", form="10-K/A", filed="20260401"),
            _row(
                cik="2",
                adsh="0002-25-000001",
                period="20250630",
                instance="b-20250630_htm.xml",
            ),
            _row(
                cik="2",
                adsh="0002-26-000001",
                period="20260531",
                instance="b-20260531_htm.xml",
            ),
            _row(cik="3", sic="6770"),
            _row(cik="4", instance="d-20251231.xml"),
            _row(cik="5", period="20250131"),
        ],
        2025,
    )
    assert [(f.cik, f.adsh) for f in found] == [
        ("1", "0001-26-000001"),
        ("2", "0002-26-000001"),
    ]
    assert found[0].url == (
        "https://www.sec.gov/Archives/edgar/data/1/000126000001/a-20251231.htm"
    )
    assert left == Counter({"blank check": 1, "no inline document": 1})
