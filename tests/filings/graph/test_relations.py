"""Mentions of competitors, peers and activities, from the documents to the
graph's nodes and edges."""

import re
from datetime import date

import polars as pl

from filings.documents.peer_groups import PeerList
from filings.graph import peers, propose
from filings.graph.edges import edge_evidence, edges
from filings.graph.mentions import (
    BENCHMARKS_AGAINST,
    COMPETES_WITH,
    ENGAGED_IN,
    graph_mentions,
)
from filings.graph.names import names
from filings.graph.nodes import company_node_id, kpi_series, nodes
from filings.graph.resolve import index, name_key, resolve, split_ticker

from .helpers import (
    COMPANY,
    breakdowns,
    company_tables,
    renames,
    segment_member,
    segment_members,
    table,
)

AMD, INTEL = "cik:2488", "cik:50863"


def _identifiers(*rows: tuple[str, str, str, object]) -> pl.DataFrame:
    """``(entity, scheme, value, company_id)`` rows, current."""
    return table(
        "entity_identifiers",
        (
            dict(entity=e, scheme=s, value=v, company_id=c, source="sec_tickers")
            for e, s, v, c in rows
        ),
    )


def _index(aliases=()):
    return index(
        _identifiers(
            (AMD, "name", "ADVANCED MICRO DEVICES INC", 10),
            (AMD, "ticker", "AMD", 10),
            (INTEL, "name", "INTEL CORP", None),
            (INTEL, "ticker", "INTC", None),
            ("cik:51143", "name", "INTERNATIONAL BUSINESS MACHINES CORP", None),
            ("cik:51143", "ticker", "IBM", None),
            ("cik:97476", "name", "TEXAS INSTRUMENTS INC", None),
            ("cik:1744489", "name", "Walt Disney Co", None),
        ),
        table(
            "entities", [dict(key="huawei", name="Huawei Technologies", kind="company")]
        ),
        table("entity_aliases", aliases),
    )


def test_a_name_is_found_by_its_ticker_its_key_or_an_alias():
    idx = _index(
        [
            dict(
                company_id=0,
                name="Disney",
                entity="cik:1744489",
                from_year=0,
                to_year=None,
            )
        ]
    )
    assert resolve(idx, COMPANY, "Intel Corporation") == (INTEL, "name")
    assert resolve(idx, COMPANY, "Advanced Micro Devices, Inc. (AMD)") == (
        AMD,
        "ticker",
    )
    assert resolve(idx, COMPANY, "AMD") == (AMD, "ticker")
    assert resolve(idx, COMPANY, "Huawei") == ("huawei", "name")
    assert resolve(idx, COMPANY, "Disney") == ("cik:1744489", "alias")
    assert resolve(idx, COMPANY, "Start-ups") == ("", "")
    assert name_key("The Walt Disney Company") == "walt disney"
    assert split_ticker("Alphabet (GOOG, GOOGL)") == ("Alphabet", "GOOG")


def _name(entity, value, start=None, end=None, source="registrant"):
    """A name row of ``core.entity_identifiers``, held from ``start`` to ``end``."""
    return dict(
        entity=entity,
        scheme="name",
        value=value,
        source=source,
        valid_from=date.fromisoformat(start) if start else None,
        valid_to=date.fromisoformat(end) if end else None,
    )


def _dated_index(*rows):
    return index(
        table("entity_identifiers", rows), table("entities"), table("entity_aliases")
    )


def test_a_name_is_matched_as_edgar_conforms_it_and_on_its_legal_form_first():
    qualcomm, costco, target, group, merck = (
        "cik:804328",
        "cik:909832",
        "cik:27419",
        "cik:1",
        "cik:310158",
    )
    idx = _dated_index(
        _name(qualcomm, "QUALCOMM INC/DE"),
        _name(costco, "COSTCO WHOLESALE CORP /NEW"),
        _name(target, "TARGET CORP", source="sec_tickers"),
        _name(group, "Target Group Inc.", source="sec_tickers"),
        _name(merck, "MERCK & CO INC", source="sec_tickers"),
        dict(entity="cik:51143", scheme="ticker", value="IBM", source="sec_tickers"),
    )
    # EDGAR's state of incorporation is no part of the name.
    assert resolve(idx, COMPANY, "Qualcomm Incorporated") == (qualcomm, "name")
    assert resolve(idx, COMPANY, "Costco Wholesale Corporation") == (costco, "name")
    # "& Co." goes with its "and".
    assert resolve(idx, COMPANY, "Merck & Co., Inc.") == (merck, "name")
    # A legal name is matched on its legal form first; a bare "Target" is
    # both companies' short name, and neither's.
    assert resolve(idx, COMPANY, "Target Corporation") == (target, "name")
    assert resolve(idx, COMPANY, "Target") == ("", "")
    # Capitals and a legal form alone are a ticker.
    assert resolve(idx, COMPANY, "IBM Corporation") == ("cik:51143", "ticker")
    assert resolve(
        idx, COMPANY, "Qualcomm Incorporated (previously Qualcomm Inc.)"
    ) == (
        qualcomm,
        "name",
    )


def test_a_former_name_holds_in_its_own_years_and_a_name_not_before_the_first():
    moodys, dnb, walmart, broadcom = (
        "cik:1059556",
        "cik:1115222",
        "cik:104169",
        "cik:1730168",
    )
    idx = _dated_index(
        _name(moodys, "DUN & BRADSTREET CORP", "1998-06-30", "2000-09-30"),
        _name(moodys, "MOODYS CORP /DE/", "2000-09-30"),
        _name(dnb, "DUN & BRADSTREET CORP/NW", "2000-07-01"),
        _name(walmart, "WAL MART STORES INC", "1994-01-01", "2018-02-01"),
        _name(walmart, "Walmart Inc.", "2018-02-01"),
        _name(broadcom, "Broadcom Inc.", "2018-04-05"),
        # An issuer's name as listed today is undated, and held from the
        # registrant's first name on.
        _name(broadcom, "Broadcom Inc.", source="sec_tickers"),
    )
    assert resolve(idx, COMPANY, "Dun & Bradstreet Corp.", year=1999) == (
        moodys,
        "name",
    )
    assert resolve(idx, COMPANY, "Dun & Bradstreet Corp.", year=2014) == (dnb, "name")
    # The year after a former name ends, a proxy may still print it.
    assert resolve(idx, COMPANY, "Wal-Mart Stores, Inc.", year=2019) == (
        walmart,
        "name",
    )
    assert resolve(idx, COMPANY, "Wal-Mart Stores, Inc.", year=2020) == ("", "")
    assert resolve(idx, COMPANY, "Broadcom", year=2011) == ("", "")
    assert resolve(idx, COMPANY, "Broadcom", year=2020) == (broadcom, "name")


def test_a_wrapped_cell_is_one_name_where_only_the_joined_lines_match():
    idx = _index()
    found = PeerList(
        "Fiscal 2025 Compensation Peer Group",
        (
            ("International Business", "Machines Corporation"),
            ("Texas Instruments", "Incorporated"),
            ("Intel Corporation",),
            ("Advanced Micro Devices, Inc.",),
        ),
    )
    assert peers.names(found, idx, COMPANY) == [
        "International Business Machines Corporation",
        "Texas Instruments Incorporated",
        "Intel Corporation",
        "Advanced Micro Devices, Inc.",
    ]
    # Two lines that each name a company are two names.
    both = PeerList("Peer Group", (("Intel Corporation", "AMD"),))
    assert peers.names(both, idx, COMPANY) == ["Intel Corporation", "AMD"]


def test_a_list_most_of_whose_names_match_none_is_no_peer_group():
    idx = _index()
    criteria = PeerList(
        "Peer Group Selection Criteria",
        (
            ("Size & Scale",),
            ("Industry & Business Model",),
            ("Talent Competitors",),
            ("Intel",),
        ),
    )
    group = PeerList(
        "2025 Peer Group",
        (("Intel",), ("AMD",), ("IBM",), ("Wesfarmers Limited",), ("Intel",)),
    )
    found = peers.peer_mentions([criteria, group], idx, COMPANY)
    assert [(m.name, m.ticker) for m in found] == [
        ("Intel", ""),
        ("AMD", ""),
        ("IBM", ""),
        ("Wesfarmers Limited", ""),
    ]
    assert found[0].quote == "2025 Peer Group … Intel"


def test_a_table_s_names_go_on_from_the_cell_above_and_its_labels_are_no_names():
    idx = _index()
    # Walmart's fiscal 2015 table: a title over its three columns, a
    # heading per column, a name wrapped into the cell below, and a last
    # cell of two blocks.
    found = PeerList(
        "Peer Group",
        (
            ("Retail Industry Survey",),
            ("Technology",),
            ("Retail",),
            ("Services",),
            ("International Business",),
            ("Huawei",),
            ("Wesfarmers Limited",),
            ("Machines Corporation",),
            ("Texas Instruments",),
            ("Incorporated",),
        ),
        (
            (0, 0),
            (1, 0),
            (1, 1),
            (1, 2),
            (2, 0),
            (2, 1),
            (2, 2),
            (3, 0),
            (3, 1),
            (3, 1),
        ),
    )
    assert peers.names(found, idx, COMPANY) == [
        "International Business Machines Corporation",
        "Huawei",
        "Wesfarmers Limited",
        "Texas Instruments Incorporated",
    ]
    # AMD's 2011-2013 table prints each company's GICS sub-industry beside it.
    gics = PeerList(
        "Peer Group",
        (
            ("Intel Corporation",),
            ("Semiconductors",),
            ("Texas Instruments",),
            ("Semiconductors",),
            ("IBM",),
            ("Computer Hardware",),
        ),
        ((0, 0), (0, 1), (1, 0), (1, 1), (2, 0), (2, 1)),
    )
    assert peers.names(gics, idx, COMPANY) == [
        "Intel Corporation",
        "Texas Instruments",
        "IBM",
    ]


def test_a_peer_group_has_four_names_or_more_and_two_in_five_match():
    idx = _index()
    short = PeerList("Peer Group", (("Intel",), ("AMD",), ("IBM",)))
    assert peers.peer_mentions([short], idx, COMPANY) == []
    # Two of five match: a peer group of companies since bought or renamed.
    since = PeerList(
        "Peer Group",
        (("Intel",), ("AMD",), ("Altera",), ("Xilinx",), ("Linear Technology",)),
    )
    assert len(peers.peer_mentions([since], idx, COMPANY)) == 5
    one = PeerList(
        "Peer Group",
        (("Intel",), ("Revenue",), ("Market cap",), ("Headcount",), ("Percentile",)),
    )
    assert peers.peer_mentions([one], idx, COMPANY) == []


def _sentences(*texts: str) -> list[propose.Sentence]:
    return [propose.Sentence(i + 1, t) for i, t in enumerate(texts)]


def test_a_competitor_is_printed_in_its_sentence_and_is_not_the_company():
    batch = _sentences(
        "Our competitors include AMD, Intel and Huawei in data center products.",
    )
    segments = ["Compute & Networking", "Graphics"]

    def check(answer):
        return propose.checked_competitor(
            answer, batch, segments, ["NVIDIA CORP", "NVIDIA"]
        )

    ok = check(
        dict(
            sentence=1,
            name="Intel",
            segment="compute & networking",
            market="data center",
        )
    )
    assert (
        ok is not None
        and ok.segment == "Compute & Networking"
        and ok.detail == "data center"
    )
    assert check(dict(sentence=1, name="Qualcomm", segment="", market="")) is None
    assert check(dict(sentence=2, name="Intel", segment="", market="")) is None
    assert (
        check(dict(sentence=1, name="Intel", segment="Automotive", market="")) is None
    )
    assert (
        check(dict(sentence=1, name="data center products", segment="", market=""))
        is None
    )


def test_an_activity_is_one_its_sentence_lists():
    batch = [
        (
            propose.Sentence(1, "AWS offers cloud computing services."),
            ("cloud_infrastructure",),
        )
    ]
    ok = propose.checked_activity(
        dict(sentence=1, segment="AWS", activity="cloud_infrastructure"), batch, ["AWS"]
    )
    assert ok is not None and ok.name == "cloud_infrastructure" and ok.segment == "AWS"
    assert (
        propose.checked_activity(
            dict(sentence=1, segment="", activity="digital_advertising"), batch, ["AWS"]
        )
        is None
    )


def test_an_activity_is_kept_where_the_verifier_calls_it_the_company_s_business():
    delivery = propose.Activity(
        "delivery",
        "Delivery",
        "Delivering meals, groceries and goods from local merchants",
        re.compile(r"deliver", re.I),
    )
    items = [
        (
            propose.Sentence(
                1, "Apollo coordinates the delivery of new features to customers."
            ),
            ("delivery",),
        ),
        (
            propose.Sentence(2, "Our Delivery offering brings meals from restaurants."),
            ("delivery",),
        ),
    ]
    questions = []

    def ask(prompt, schema):
        assert schema is propose.ACTIVITY_SCHEMA
        return dict(
            activities=[
                dict(sentence=1, segment="", activity="delivery"),
                dict(sentence=2, segment="", activity="delivery"),
                dict(sentence=2, segment="", activity="delivery"),
            ]
        )

    def verify(prompt, schema):
        assert schema is propose.ACTIVITY_VERIFY_SCHEMA
        questions.append(prompt)
        return dict(own_business="Apollo" not in prompt)

    found = propose.propose_activities(
        ask, "Uber", "10-K", 2025, [], [delivery], items, verify
    )
    # The first sentence uses the word in another sense; the activity is
    # kept at the next one, and asked about once there.
    assert [(p.name, p.sentence.number) for p in found] == [("delivery", 2)]
    assert len(questions) == 2
    assert "Delivering meals" in questions[0]
    unverified = propose.propose_activities(
        ask, "Uber", "10-K", 2025, [], [delivery], items
    )
    assert [p.sentence.number for p in unverified] == [1]


def test_an_initial_after_another_ends_no_sentence():
    text = (
        "Our Freight offering competes with brokers such as C.H. Robinson, "
        "XPO and DHL. We also compete with J.P. Morgan in payments. "
        "We sell in the U.S. Other markets follow."
    )
    found = [text[a:b] for a, b in propose.sentences(text)]
    assert found == [
        "Our Freight offering competes with brokers such as C.H. Robinson, "
        "XPO and DHL.",
        "We also compete with J.P. Morgan in payments.",
        "We sell in the U.S. Other markets follow.",
    ]


def test_the_candidates_are_the_sentences_that_can_name_a_competitor():
    text = (
        "Item 1. Business\n"
        "We design accelerated computing platforms.\n"
        "Competition\n"
        "The market for our products is intensely competitive. "
        "Our competitors include suppliers such as AMD, Huawei and Intel.\n"
        "We expect this to continue.\n"
        "Human Capital\n"
        "We employ 36,000 people in Santa Clara and elsewhere.\n"
    )
    # A sentence that names nothing (no capital after its first word) and
    # a heading are left out; the heading's section ends at the next one.
    found = [(s.text, s.heading) for s in propose.competitor_sentences(text)]
    assert found == [
        (
            "Our competitors include suppliers such as AMD, Huawei and Intel.",
            "Competition",
        ),
    ]


def test_an_example_after_a_sentence_naming_competitors_is_read_with_it():
    text = (
        "Our competitors may use their market position to dissuade customers. "
        "For example, Intel Corporation (Intel) uses its market position to price "
        "aggressively. These activities reduced our sales. Similarly, Nvidia "
        "Corporation (Nvidia) leverages its software ecosystem.\n"
        "For example, Micron sells memory under export rules.\n"
        "Competition laws apply to us in the European Union. For example, "
        "the European Commission fined Google.\n"
    )
    found = propose.competitor_sentences(text)
    # The examples in the paragraph that names competitors are read, each
    # after that sentence; one in another paragraph, or after a sentence
    # that says competition laws, is not.
    assert [(s.text[:24], s.context[:15]) for s in found] == [
        ("For example, Intel Corpo", "Our competitors"),
        ("Similarly, Nvidia Corpor", "Our competitors"),
        ("Competition laws apply t", ""),
    ]
    prompt = propose.competitor_prompt("AMD", "10-K", 2025, [], found[:1])
    assert "[1] (after “Our competitors may use" in prompt
    question = propose.verify_question(
        "AMD", "", "Intel Corporation", found[0].text, found[0].context
    )
    assert question.startswith("Passage from AMD's annual report:\n“Our competitors")
    assert propose.verify_question("AMD", "", "Intel", "We compete with Intel.") == (
        propose.verify_question("AMD", "", "Intel", "We compete with Intel.", "")
    )


def test_a_name_before_parentheses_is_the_company_and_a_brand_may_start_lower():
    batch = _sentences(
        "Companies that compete with us include Alphabet (Waymo), Amazon (Zoox), "
        "and Tesla, and in delivery DoorDash, iFood and ifood clones."
    )

    def name(printed):
        found = propose.checked_competitor(
            dict(sentence=1, name=printed, segment="", market=""), batch, [], ["Uber"]
        )
        return None if found is None else found.name

    assert name("Alphabet (Waymo)") == "Alphabet"
    assert name("Amazon (Zoox)") == "Amazon"
    assert name("Tesla") == "Tesla"
    assert name("iFood") == "iFood"
    assert name("ifood") is None


def test_a_risk_factors_competitor_is_on_its_segment_only_where_named():
    batch = [
        propose.Sentence(
            1,
            "We face competitive products and services, such as TikTok, that "
            "reduced engagement with our products.",
        ),
        propose.Sentence(
            2, "We compete with ridesharing companies such as Lyft and Bolt."
        ),
        propose.Sentence(
            3,
            "Our Reality Labs products compete with Apple's headsets.",
        ),
    ]
    words = {
        "Family of Apps": propose.SegmentWords(("Family of Apps", "FoA")),
        "Mobility": propose.SegmentWords(
            ("Mobility",), (re.compile(r"ride-?shar|ride-?hail", re.I),)
        ),
    }

    def ask(prompt, schema):
        return dict(
            competitors=[
                dict(sentence=1, name="TikTok", segment="Family of Apps", market=""),
                dict(sentence=2, name="Lyft", segment="Mobility", market=""),
                dict(sentence=3, name="Apple", segment="Reality Labs", market=""),
            ]
        )

    segments = ["Family of Apps", "Mobility", "Reality Labs"]
    found = propose.propose_competitors(
        ask, "Co", "10-K", 2025, segments, ["Co"], batch, segment_words=words
    )
    # TikTok's sentence names no segment: the company's. Lyft's names
    # Mobility's activity, Apple's its segment by name, which is its words
    # where none are given.
    assert [(p.name, p.segment) for p in found] == [
        ("TikTok", ""),
        ("Lyft", "Mobility"),
        ("Apple", "Reality Labs"),
    ]
    business = propose.propose_competitors(
        ask, "Co", "10-K", 2025, segments, ["Co"], batch
    )
    assert [p.segment for p in business] == segments


def test_the_model_s_competitors_are_checked_verified_and_kept_once():
    batch = _sentences(
        "Our competitors include AMD, Intel and Huawei.",
        "Intel also competes with us in networking.",
    )
    questions = []

    def ask(prompt, schema):
        assert "AMD, Intel and Huawei" in prompt and schema is propose.COMPETITOR_SCHEMA
        return dict(
            competitors=[
                dict(sentence=1, name="AMD", segment="", market=""),
                dict(sentence=1, name="Intel", segment="", market=""),
                dict(sentence=2, name="Intel", segment="", market="networking"),
                dict(sentence=1, name="Huawei", segment="", market=""),
                dict(sentence=1, name="Apple", segment="", market=""),
            ]
        )

    def verify(prompt, schema):
        questions.append(prompt)
        return dict(
            competitor="Huawei" not in prompt.split("Does this sentence name")[1]
        )

    found = propose.propose_competitors(
        ask, "NVIDIA CORP", "10-K", 2026, [], ["NVIDIA CORP"], batch, verify
    )
    assert [(p.name, p.sentence.number) for p in found] == [("AMD", 1), ("Intel", 1)]
    assert len(questions) == 3


def test_the_risk_factors_are_read_for_competitors_under_their_own_name():
    """A business section's prompt is as it was; the risk factors' names
    its section, and they are read for no activity."""
    batch = _sentences("We compete with Google and Apple.")
    business = propose.competitor_prompt("Meta", "10-K", 2025, [], batch)
    assert business.startswith(
        "You read numbered sentences from the business section of Meta's annual"
    )
    prompts = []

    def ask(prompt, schema):
        prompts.append(prompt)
        return dict(competitors=[dict(sentence=1, name="Google", segment="")])

    found = propose.propose_competitors(
        ask,
        "Meta",
        "10-K",
        2025,
        [],
        ["Meta"],
        batch,
        section=propose.SECTIONS["risk_factors"],
    )
    assert [p.name for p in found] == ["Google"]
    assert prompts[0].startswith(
        "You read numbered sentences from the risk factors of Meta's annual report"
    )
    assert propose.ACTIVITY_SECTIONS == ("business",)


def test_a_risk_factors_section_is_asked_about_competitors_only(monkeypatch):
    import asyncio

    from filings.scripts import graph_propose

    async def no_segments(conn, company_id, year):
        return []

    text = (
        "Competition\nWe face competition from companies such as Alphabet.\n"
        "We sell advertising and cloud computing services worldwide to customers."
    )
    activities = propose.activities_of(
        [dict(key="cloud", name="Cloud", description="", pattern=r"cloud computing")]
    )
    prompts = {}
    monkeypatch.setattr(graph_propose, "year_segments", no_segments)
    for kind in ("business", "risk_factors"):
        doc = dict(fiscal_year=2025, form_type="10-K", document_type=kind)
        read = asyncio.run(
            graph_propose.read_section(
                None, 9, doc, text, None, None, activities, "Meta", ["Meta"]
            )
        )
        prompts[kind] = read.prompts
    assert len(prompts["business"]) == 2
    assert len(prompts["risk_factors"]) == 1
    assert "from the risk factors of Meta" in prompts["risk_factors"][0]


def _mention(
    predicate, obj, subject="", year=2025, url="https://example.com/10k#business"
):
    return dict(
        mention_key=f"{predicate}-{subject}-{obj}-{year}",
        company_id=COMPANY,
        predicate=predicate,
        subject=subject,
        object=obj,
        ticker="",
        detail="",
        source_url=url,
        document_type="business",
        published_date=date(year + 1, 2, 1),
        fiscal_year=year,
        quote=f"We compete with {obj}.",
        method="llm:test:1",
    )


def _resolved(mentions):
    return graph_mentions(
        COMPANY,
        table("relationship_mentions", mentions),
        _identifiers(
            (AMD, "name", "ADVANCED MICRO DEVICES INC", 10),
            (AMD, "ticker", "AMD", 10),
            (INTEL, "name", "INTEL CORP", None),
        ),
        table(
            "entities", [dict(key="huawei", name="Huawei Technologies", kind="company")]
        ),
        table("entity_aliases"),
        table(
            "activities",
            [
                dict(
                    company_id=0,
                    key="ai_accelerators",
                    name="AI accelerators",
                    description="",
                    pattern="GPU",
                )
            ],
        ),
    )


def _graph(mentions):
    resolved = _resolved(mentions)
    t = company_tables()
    sm = segment_members(
        segment_member(
            "Business Segment", "Graphics", years=(2020, 2026), operating_income=True
        )
    )
    rb, mr = breakdowns(), renames()
    n = nodes(
        COMPANY,
        t["companies"],
        t["filings"],
        t["filing_entities"],
        table("registrants"),
        sm,
        rb,
        mr,
        kpi_series(
            table("quarterly_kpis"), table("half_yearly_kpis"), table("yearly_kpis")
        ),
        resolved,
    )
    nm = names(
        COMPANY,
        n,
        t["companies"],
        t["filings"],
        t["filing_entities"],
        table("registrant_names"),
        mr,
        resolved,
    )
    return resolved, n, nm, edges(COMPANY, n, nm, sm, rb, resolved)


def test_accepted_mentions_resolve_to_entities_and_activities():
    resolved = _resolved(
        [
            _mention(COMPETES_WITH, "Intel"),
            _mention(COMPETES_WITH, "AMD"),
            _mention(COMPETES_WITH, "Start-ups"),
            _mention(ENGAGED_IN, "ai_accelerators", subject="Graphics"),
            _mention(ENGAGED_IN, "no_such_activity"),
            _mention(BENCHMARKS_AGAINST, "Huawei"),
        ]
    )
    rows = {r["object"]: r for r in resolved.iter_rows(named=True)}
    assert (
        rows["Intel"]["entity"] == INTEL and rows["Intel"]["entity_company_id"] is None
    )
    assert rows["AMD"]["entity"] == AMD and rows["AMD"]["entity_company_id"] == 10
    assert rows["Start-ups"]["entity"] == ""
    assert rows["ai_accelerators"]["entity"] == "ai_accelerators"
    assert rows["no_such_activity"]["entity"] == ""
    assert rows["Huawei"]["entity"] == "huawei"


def test_each_resolved_mention_is_an_edge_with_its_evidence():
    mentions = [
        _mention(COMPETES_WITH, "Intel", year=2024),
        _mention(
            COMPETES_WITH, "Intel Corporation", year=2025, url="https://example.com/b"
        ),
        _mention(COMPETES_WITH, "AMD", subject="Graphics"),
        _mention(COMPETES_WITH, "Start-ups"),
        _mention(COMPETES_WITH, "Intel", subject="No Such Segment"),
        _mention(ENGAGED_IN, "ai_accelerators", subject="Graphics"),
        _mention(BENCHMARKS_AGAINST, "Huawei"),
    ]
    resolved, n, nm, e = _graph(mentions)
    name = dict(zip(n["id"].to_list(), n["name"].to_list()))
    # An onboarded company is no node of another's graph: the edge points at
    # its own company node, by id.
    name[company_node_id(10)] = "company 10"
    kind = dict(zip(n["id"].to_list(), n["kind"].to_list()))
    found = {
        (
            name[r["subject_id"]],
            r["predicate"],
            name[r["object_id"]],
            r["first_year"],
            r["last_year"],
        )
        for r in e.iter_rows(named=True)
        if r["predicate"] in (COMPETES_WITH, ENGAGED_IN, BENCHMARKS_AGAINST)
    }
    assert found == {
        ("Example Corp", COMPETES_WITH, "INTEL CORP", 2024, 2025),
        ("Graphics", COMPETES_WITH, "company 10", 2025, 2025),
        ("Graphics", ENGAGED_IN, "AI accelerators", 2025, 2025),
        ("Example Corp", BENCHMARKS_AGAINST, "Huawei Technologies", 2025, 2025),
    }
    assert {kind[i] for i in n["id"].to_list() if name[i] == "INTEL CORP"} == {"entity"}
    assert company_node_id(10) not in kind
    evidence = edge_evidence(COMPANY, resolved, n, nm)
    intel = next(
        r["id"]
        for r in e.iter_rows(named=True)
        if r["predicate"] == COMPETES_WITH and name[r["object_id"]] == "INTEL CORP"
    )
    assert sorted(
        evidence.filter(pl.col("edge_id") == intel)["fiscal_year"].to_list()
    ) == [
        2024,
        2025,
    ]
    # Start-ups and the segment no node names have no evidence row.
    assert evidence.height == 5


def test_a_spaced_name_a_parent_with_its_unit_and_a_prefix():
    from filings.graph.resolve import outer_name, prefixed

    idx = index(
        _identifiers(
            ("cik:1373715", "name", "ServiceNow, Inc.", None),
            ("cik:1652044", "name", "Alphabet Inc.", None),
            ("cik:909832", "name", "COSTCO WHOLESALE CORP /NEW", None),
            ("cik:1744676", "name", "Tencent Music Entertainment Group", None),
        ),
        table("entities"),
        table("entity_aliases"),
    )
    assert resolve(idx, COMPANY, "Service Now") == ("cik:1373715", "name")
    assert resolve(idx, COMPANY, "Alphabet (Waymo)") == ("cik:1652044", "name")
    assert outer_name("Alphabet (Waymo)") == ("Alphabet", "Waymo")
    assert outer_name("Alphabet") == ("Alphabet", "")
    # A name that opens another's is no match: the linker asks about it.
    assert resolve(idx, COMPANY, "Costco") == ("", "")
    assert resolve(idx, COMPANY, "Tencent") == ("", "")
    assert prefixed(idx, "Costco") == {"cik:909832"}
    assert prefixed(idx, "Cost") == set()


def test_an_alias_to_a_line_makes_an_edge_to_that_company_s_segment():
    from filings.graph.edges import relations
    from filings.graph.nodes import member_node_id
    from filings.graph.resolve import line_of

    walmart = "cik:104169"
    aliases = table(
        "entity_aliases",
        [
            dict(
                company_id=COMPANY,
                name="Sam's Club",
                entity=walmart,
                member="Sam's Club",
                from_year=0,
                to_year=None,
            )
        ],
    )
    idx = index(
        _identifiers((walmart, "name", "Walmart Inc.", 15)), table("entities"), aliases
    )
    assert resolve(idx, COMPANY, "Sam's Club") == (walmart, "alias")
    assert line_of(idx, COMPANY, "Sam's Club") == "Sam's Club"
    assert line_of(idx, COMPANY, "Walmart") == ""
    resolved = graph_mentions(
        COMPANY,
        table("relationship_mentions", [_mention(COMPETES_WITH, "Sam's Club")]),
        _identifiers((walmart, "name", "Walmart Inc.", 15)),
        table("entities"),
        aliases,
        table("activities"),
    )
    [row] = resolved.iter_rows(named=True)
    assert (row["entity"], row["entity_company_id"], row["entity_member"]) == (
        walmart,
        15,
        "Sam's Club",
    )
    assert row["entity_name"] == "Sam's Club (Walmart Inc.)"
    _, n, nm, _ = _graph([])
    [edge], _ = relations(COMPANY, resolved, n, nm)
    assert edge["object_id"] == member_node_id(15, "Sam's Club")
