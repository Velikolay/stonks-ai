"""Scoring the graph's readers against the golden documents, and the golden
files themselves."""

import csv
from pathlib import Path

from filings.graph import evaluation
from filings.graph.evaluation import Document, Mention
from filings.graph.mentions import BENCHMARKS_AGAINST, COMPETES_WITH, ENGAGED_IN

URL = "https://example.com/amd-10k.htm#business"
DOC = Document("business", "dev", 10, URL, (COMPETES_WITH, ENGAGED_IN))
ROOT = Path(__file__).resolve().parents[3]


def _golden(predicate, subject, obj, optional=False):
    return Mention(URL, predicate, subject, obj, optional=optional)


GOLDEN = [
    _golden(COMPETES_WITH, "Data Center", "Nvidia Corporation"),
    _golden(COMPETES_WITH, "Data Center", "Intel Corporation"),
    _golden(COMPETES_WITH, "Embedded", "Lattice Semiconductor Corporation"),
    _golden(COMPETES_WITH, "", "Altera", optional=True),
    _golden(ENGAGED_IN, "Data Center", "ai_accelerators"),
    _golden(ENGAGED_IN, "", "ai_accelerators", optional=True),
    Mention("https://example.com/other", COMPETES_WITH, "", "Intel"),
]


def test_a_name_is_compared_as_printed_in_any_form_and_each_error_is_named():
    found = [
        Mention(
            URL, COMPETES_WITH, "data center", "NVIDIA"
        ),  # right, any case and form
        Mention(URL, COMPETES_WITH, "Embedded", "Intel"),  # another segment's
        Mention(URL, COMPETES_WITH, "", "Altera"),  # optional: neither way
        Mention(URL, COMPETES_WITH, "", "Huawei"),  # no golden row
        Mention(URL, ENGAGED_IN, "", "ai_accelerators"),  # optional mirror
        Mention(URL, BENCHMARKS_AGAINST, "", "Oracle"),  # not scored here
    ]
    shown = "We compete against Intel Corporation and Nvidia Corporation."
    score = evaluation.score(DOC, GOLDEN, found, shown)
    assert [m.object for m in score.right] == ["NVIDIA"]
    assert [(m.object, r) for m, r in score.wrong] == [
        ("Intel", evaluation.WRONG_SEGMENT),
        ("Huawei", evaluation.NOT_GOLDEN),
    ]
    assert [(m.object, r) for m, r in score.missed] == [
        ("Intel Corporation", evaluation.WRONG_SEGMENT),
        ("Lattice Semiconductor Corporation", evaluation.NOT_SHOWN),
        # Tagged on the company alone: the optional mirror counts neither
        # way, and the segment's tag is missed on the company.
        ("ai_accelerators", evaluation.WRONG_SEGMENT),
    ]
    assert score.precision == 1 / 3
    assert score.recall == 1 / 4


def test_a_document_not_stored_misses_every_row_it_is_due():
    score = evaluation.score(DOC, GOLDEN, None)
    assert {r for _, r in score.missed} == {evaluation.NOT_STORED}
    assert len(score.missed) == 4
    assert score.precision is None


def test_two_runs_are_compared_by_key():
    base = {
        "right": [["u", "p", "", "a"], ["u", "p", "", "b"]],
        "wrong": [["u", "p", "", "x"]],
    }
    now = {
        "right": [["u", "p", "", "a"], ["u", "p", "", "c"]],
        "wrong": [["u", "p", "", "y"]],
    }
    assert evaluation.compared(base, now) == {
        "fixed": [("u", "p", "", "c")],
        "broken": [("u", "p", "", "b")],
        "wrong_new": [("u", "p", "", "y")],
        "wrong_gone": [("u", "p", "", "x")],
    }


def test_the_golden_files_hold_together():
    documents = evaluation.load_documents()
    mentions = evaluation.load_mentions()
    urls = {d.source_url for d in documents}
    assert len(urls) == len(documents), "a document is listed twice"
    with (ROOT / "migrations/data/global/activities.csv").open(newline="") as f:
        activities = {r["key"] for r in csv.DictReader(f)}
    predicates = {BENCHMARKS_AGAINST, COMPETES_WITH, ENGAGED_IN}
    keys = set()
    for d in documents:
        assert d.split in ("dev", "test")
        assert d.predicates and set(d.predicates) <= predicates
        assert d.source_url.endswith(("#business", "#compensation", "#risk-factors"))
    by_url = {d.source_url: d for d in documents}
    for m in mentions:
        assert m.source_url in urls, m.source_url
        assert m.predicate in by_url[m.source_url].predicates
        if m.predicate == ENGAGED_IN:
            assert m.object in activities, m.object
        assert m.key not in keys, f"two rows on one key: {m.key}"
        keys.add(m.key)
    # Test documents come from other companies than the dev documents of
    # the same set.
    for name in {d.set for d in documents}:
        dev = {d.company_id for d in documents if d.set == name and d.split == "dev"}
        test = {d.company_id for d in documents if d.set == name and d.split == "test"}
        assert dev and test and not dev & test


def test_the_golden_links_hold_together():
    """One row a company and name, split by company, each entity a filer's
    number, an LEI, an entities.csv key or none, and a line only of a
    filer."""
    import re

    links = evaluation.load_links()
    assert links
    keys = [(g.company_id, g.name) for g in links]
    assert len(keys) == len(set(keys)), "a name is labelled twice"
    split = {}
    for g in links:
        assert g.split in ("dev", "test")
        assert (
            split.setdefault(g.company_id, g.split) == g.split
        ), "a company in two splits"
        for entity, member in g.idents:
            assert re.fullmatch(
                r"cik:[1-9][0-9]*|lei:[0-9A-Z]{20}|none|[a-z0-9]+(-[a-z0-9]+)*", entity
            ), entity
            assert not member or entity.startswith("cik:")


def test_a_link_is_scored_by_the_layer_that_missed_it():
    from filings.graph.evaluation import GoldenLink, LinkScore

    def g(name, entity, member=""):
        return GoldenLink("dev", 17, name, entity, member)

    none = ("none", "")
    score = LinkScore()
    score.add(g("Costco", "cik:909832"), ("cik:909832", ""), [("cik:909832", "")], True)
    score.add(
        g("Target", "cik:27419"),
        ("cik:8888888", ""),
        [("cik:27419", ""), ("cik:8888888", "")],
        False,
    )
    score.add(g("OpenAI", "openai"), none, [], False)
    score.add(g("Kroger", "cik:56873"), none, [("cik:56873", "")], False)
    score.add(g("Foods", "none"), ("cik:1", ""), [("cik:1", "")], True)
    score.add(
        g("Sam's Club", "cik:104169", "Sam's Club"),
        ("cik:104169", "Sam's Club"),
        [("cik:104169", "Sam's Club")],
        False,
    )
    assert [x.name for x in score.right] == ["Costco", "Sam's Club"]
    assert score.counts() == {
        "another entity": 1,
        "no candidate": 1,
        "missed": 1,
        "not golden": 1,
    }
    assert score.rule_right == 1 and [x.name for x in score.rule_wrong] == ["Foods"]
    assert score.accuracy == 2 / 6
    # Either of two entities labelled is right.
    score.add(g("OpenAI", "lei:A;lei:B"), ("lei:B", ""), [("lei:B", "")], False)
    assert score.right[-1].name == "OpenAI"
