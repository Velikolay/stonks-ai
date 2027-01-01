"""The entity linker: the candidates a name may mean, the question, the
answer as a proposal, the rule that accepts one, and the rows a link
becomes."""

from typing import Optional

from filings.entities import gleif, sec_names
from filings.entities.gleif import LeiRecord
from filings.entities.sec_names import FiledName
from filings.entities.submissions import Registrant, RegistrantName
from filings.graph import link
from filings.graph.link import Candidate, Line, NameList, Unmatched
from filings.graph.resolve import NONE, index

from .helpers import table

COSTCO, OLD_COSTCO, TARGET, TARGET_HOSPITALITY = (
    "cik:909832",
    "cik:1393231",
    "cik:27419",
    "cik:1712189",
)
WALMART = "cik:104169"


def _idx():
    return index(
        table(
            "entity_identifiers",
            [
                dict(
                    entity=COSTCO,
                    scheme="name",
                    value="COSTCO WHOLESALE CORP /NEW",
                    company_id=17,
                    source="registrant",
                ),
                dict(
                    entity=TARGET,
                    scheme="name",
                    value="TARGET CORP",
                    company_id=None,
                    source="sec_tickers",
                ),
                dict(
                    entity=WALMART,
                    scheme="name",
                    value="Walmart Inc.",
                    company_id=15,
                    source="registrant",
                ),
            ],
        ),
        table("entities"),
        table("entity_aliases"),
    )


def _names():
    return NameList.of(
        [
            FiledName("COSTCO WHOLESALE CORP /NEW", 909832),
            FiledName("COSTCO WHOLESALE CORP", 1393231),
            FiledName("TARGET CORP", 27419),
            FiledName("TARGET INC /DE", 8888888),
            FiledName("TARGET HOSPITALITY CORP.", 1712189),
            FiledName("TARGET JOHN", 7777777),
            FiledName("YAHOO INC", 1011006),
        ]
    )


def _registrant(cik: int, name: str, sic: Optional[str]) -> Registrant:
    return Registrant(
        registry="sec",
        number=str(cik),
        name=name,
        sic=sic,
        sic_description="RETAIL" if sic else None,
        names=(RegistrantName(name, True),),
    )


PROFILES = {
    909832: _registrant(909832, "COSTCO WHOLESALE CORP /NEW", "5331"),
    1393231: _registrant(1393231, "COSTCO WHOLESALE CORP", None),
    27419: _registrant(27419, "TARGET CORP", "5331"),
    8888888: _registrant(8888888, "TARGET INC /DE", "5311"),
    1712189: _registrant(1712189, "Target Hospitality Corp.", "7011"),
    7777777: _registrant(7777777, "TARGET JOHN", None),
    1011006: _registrant(1011006, "YAHOO INC", "7370"),
}


def _lines():
    return {"sams club": [Line(WALMART, "Walmart Inc.", "segment", "Sam's Club")]}


def _unmatched(name, company_id=15, predicate="competes_with"):
    return Unmatched(
        company_id=company_id,
        company="Walmart Inc.",
        predicate=predicate,
        name=name,
        fiscal_year=2025,
        quote=f"We compete with {name} and others.",
        source_url="https://example.com/10k#business",
    )


def test_sec_names_reads_each_name_and_its_cik():
    lines = [
        "COSTCO WHOLESALE CORP /NEW:0000909832:\n",
        "A:B CORP:0000000042:\n",
        "NO CIK:\n",
        "BROKEN LINE\n",
    ]
    assert list(sec_names.parse(lines)) == [
        FiledName("COSTCO WHOLESALE CORP /NEW", 909832),
        FiledName("A:B CORP", 42),
    ]


def test_the_name_list_gives_exact_keys_and_apart_the_names_it_opens():
    names = _names()
    # A legal form is left out whatever it is: TARGET INC is "target" too.
    assert names.matches("Target Corporation") == [
        (27419, "legal key"),
        (8888888, "legal key"),
    ]
    assert names.opened("Target") == [(7777777, "prefix"), (1712189, "prefix")]
    assert names.matches("Costco") == []
    assert names.opened("Costco") == [(909832, "prefix"), (1393231, "prefix")]
    assert names.matches("Ya Hoo") == [(1011006, "compact key")]


def test_candidates_are_the_index_then_filers_with_a_sic_code_then_lines():
    lines = _lines()
    found = link.candidates("Costco", _idx(), _names(), PROFILES.get, lines)
    # No key is "costco": the names it opens are its candidates. Costco
    # Wholesale's current number comes by the index; its old number has no
    # SIC code and is no candidate.
    assert [(c.entity, c.source, c.how) for c in found] == [(COSTCO, "sec", "prefix")]
    # A name whose key is filers' own is theirs; the names it opens are
    # candidates only where none is, so Target Hospitality is not one.
    found = link.candidates("Target", _idx(), _names(), PROFILES.get, lines)
    assert [c.entity for c in found] == [TARGET, "cik:8888888"]
    # A person (no SIC code) is left out where the names it opens are read.
    found = link.candidates("Target Hospitality", _idx(), _names(), PROFILES.get, lines)
    assert [c.entity for c in found] == [TARGET_HOSPITALITY]
    found = link.candidates("Sam's Club", _idx(), _names(), PROFILES.get, lines)
    assert [(c.entity, c.member, c.source) for c in found] == [
        (WALMART, "Sam's Club", "line")
    ]
    # The mentioning company's own line or number is never a candidate.
    assert (
        link.candidates(
            "Sam's Club", _idx(), _names(), PROFILES.get, lines, own=[WALMART]
        )
        == []
    )


def test_gleif_is_asked_only_where_no_filer_s_key_is_the_name_s():
    asked = []

    def search(name):
        asked.append(name)
        return [
            LeiRecord("TESTLEI0000000000042", "OpenAI Group PBC", (), "US", "ACTIVE")
        ]

    found = link.candidates("OpenAI", _idx(), _names(), PROFILES.get, search=search)
    assert [(c.entity, c.source) for c in found] == [
        ("lei:TESTLEI0000000000042", "gleif")
    ]
    link.candidates("Target Corporation", _idx(), _names(), PROFILES.get, search=search)
    assert asked == ["OpenAI"]


def test_a_name_in_parentheses_after_another_looks_up_the_outer_name():
    found = link.candidates("Costco (Kirkland)", _idx(), _names(), PROFILES.get)
    assert [c.entity for c in found] == [COSTCO]


def test_the_question_numbers_each_candidate_with_what_tells_it_apart():
    shown = link.candidates("Target", _idx(), _names(), PROFILES.get)
    text = link.question(_unmatched("Target"), shown)
    assert 'prints as "Target"' in text and "names as a competitor" in text
    assert "1. TARGET CORP (CIK 27419; SIC 5331 RETAIL)" in text
    assert "2. TARGET INC /DE (CIK 8888888; SIC 5311 RETAIL)" in text


def test_an_answer_outside_the_list_or_no_company_is_none():
    shown = link.candidates("Target", _idx(), _names(), PROFILES.get)
    u = _unmatched("Target")
    assert (
        link.proposal(u, shown, {"choice": 1, "is_company": True}, "m").entity == TARGET
    )
    assert (
        link.proposal(u, shown, {"choice": 3, "is_company": True}, "m").entity == NONE
    )
    assert (
        link.proposal(u, shown, {"choice": 0, "is_company": True}, "m").entity == NONE
    )
    off = link.proposal(u, shown, {"choice": 1, "is_company": False}, "m")
    assert off.entity == NONE and not off.is_company


def test_the_rule_accepts_one_filer_the_model_chose_and_nothing_else():
    one = link.candidates("Costco", _idx(), _names(), PROFILES.get)
    u = _unmatched("Costco")
    assert link.rule_accepts(
        link.proposal(u, one, {"choice": 1, "is_company": True}, "m")
    )
    assert not link.rule_accepts(
        link.proposal(u, one, {"choice": 0, "is_company": True}, "m")
    )
    two = link.candidates("Target", _idx(), _names(), PROFILES.get)
    assert not link.rule_accepts(
        link.proposal(u, two, {"choice": 1, "is_company": True}, "m")
    )
    lines = _lines()
    line = link.candidates("Sam's Club", _idx(), _names(), PROFILES.get, lines)
    costco = _unmatched("Sam's Club", company_id=17)
    assert not link.rule_accepts(
        link.proposal(costco, line, {"choice": 1, "is_company": True}, "m")
    )
    lei = [Candidate("lei:TESTLEI0000000000042", "OpenAI Group PBC", link.GLEIF)]
    assert not link.rule_accepts(
        link.proposal(_unmatched("OpenAI"), lei, {"choice": 1, "is_company": True}, "m")
    )


def test_an_accepted_link_is_a_global_alias_unless_it_is_ambiguous_or_a_line():
    one = link.candidates("Costco", _idx(), _names(), PROFILES.get)
    row = link.alias_row(
        link.proposal(
            _unmatched("Costco"), one, {"choice": 1, "is_company": True}, "m"
        ),
        "rule:one-candidate",
    )
    assert (row["company_id"], row["entity"], row["member"]) == (0, COSTCO, "")
    assert row["note"].startswith("linker: COSTCO WHOLESALE CORP /NEW (CIK 909832")
    two = link.candidates("Target", _idx(), _names(), PROFILES.get)
    row = link.alias_row(
        link.proposal(
            _unmatched("Target"), two, {"choice": 1, "is_company": True}, "m"
        ),
        "reader",
    )
    assert (row["company_id"], row["entity"]) == (15, TARGET)
    lines = _lines()
    line = link.candidates("Sam's Club", _idx(), _names(), PROFILES.get, lines)
    row = link.alias_row(
        link.proposal(
            _unmatched("Sam's Club", company_id=17),
            line,
            {"choice": 1, "is_company": True},
            "m",
        ),
        "reader",
    )
    assert (row["company_id"], row["entity"], row["member"]) == (
        17,
        WALMART,
        "Sam's Club",
    )
    none = link.alias_row(
        link.proposal(
            _unmatched("Foods"), two, {"choice": 0, "is_company": False}, "m"
        ),
        "reader",
    )
    assert (none["company_id"], none["entity"]) == (15, NONE)


def test_a_gleif_link_is_an_entity_pinned_with_its_lei():
    lei = [Candidate("lei:TESTLEI0000000000042", "OpenAI Group PBC", link.GLEIF)]
    p = link.proposal(_unmatched("OpenAI"), lei, {"choice": 1, "is_company": True}, "m")
    assert link.entity_of(p) == "openai"
    row = link.entity_row(
        p, LeiRecord("TESTLEI0000000000042", "OpenAI Group PBC", (), "US", "ACTIVE")
    )
    assert (row["key"], row["name"], row["lei"], row["country"]) == (
        "openai",
        "OpenAI",
        "TESTLEI0000000000042",
        "US",
    )
    assert link.entity_key("Delivery Hero SE") == "delivery-hero"


def test_a_proposal_is_stored_and_read_back_whole():
    lines = _lines()
    shown = [
        *link.candidates("Sam's Club", _idx(), _names(), PROFILES.get, lines),
        *link.candidates("Costco", _idx(), _names(), PROFILES.get),
    ]
    p = link.proposal(
        _unmatched("Sam's Club", company_id=17),
        shown,
        {"choice": 1, "is_company": True},
        "m",
    )
    row = link.proposal_row(p)
    again = link.proposal_of(row)
    assert again == p and again.key == p.key
    assert again.picked == shown[0]
    # The key is the company, the name (case and spacing aside), the entity
    # and its line.
    assert p.key == link.proposal_key(17, "SAM'S  club", WALMART, "Sam's Club")
    assert p.key != link.proposal_key(17, "Sam's Club", WALMART)


def test_gleif_search_records_are_read_as_a_record_is():
    payload = {
        "data": [
            {
                "id": "TESTLEI0000000000042",
                "attributes": {
                    "entity": {
                        "legalName": {"name": "ANTHROPIC, PBC"},
                        "otherNames": [],
                        "transliteratedOtherNames": [],
                        "legalAddress": {"country": "US"},
                        "status": "ACTIVE",
                    }
                },
            }
        ]
    }
    [record] = gleif.records(payload)
    assert (record.lei, record.legal_name, record.country) == (
        "TESTLEI0000000000042",
        "ANTHROPIC, PBC",
        "US",
    )
    assert gleif.records({}) == []


def test_a_filer_is_a_candidate_with_a_business_s_sic_code_or_operating_with_none():
    from dataclasses import replace

    altaba = replace(_registrant(1011006, "ALTABA INC.", None), entity_type="operating")
    assert link.is_named(altaba)
    assert not link.is_named(_registrant(7777777, "TARGET JOHN", None))
    assert not link.is_named(_registrant(894327, "DISCOVER BANK", "6189"))
    assert not link.is_named(_registrant(1048151, "EMC GROUP INC /FL", "6770"))
    assert link.is_named(_registrant(27419, "TARGET CORP", "5331"))


def test_a_short_name_finds_the_listed_company_whose_name_ends_in_it():
    idx = index(
        table(
            "entity_identifiers",
            [
                dict(
                    entity="cik:1744489",
                    scheme="name",
                    value="Walt Disney Co",
                    company_id=None,
                    source="sec_tickers",
                ),
                dict(
                    entity="cik:1",
                    scheme="name",
                    value="The Big Old Walt Disney Fans Club Co",
                    company_id=None,
                    source="sec_tickers",
                ),
            ],
        ),
        table("entities"),
        table("entity_aliases"),
    )
    names = NameList.of([FiledName("DISNEY ENTERPRISES INC", 29082)])
    profiles = {
        29082: _registrant(29082, "DISNEY ENTERPRISES INC", "7812"),
        1744489: _registrant(1744489, "Walt Disney Co", "7990"),
        1: _registrant(1, "The Big Old Walt Disney Fans Club Co", "7990"),
    }
    found = link.candidates("Disney", idx, names, profiles.get)
    # Disney Enterprises' key is "disney" ("enterprises" is a generic last
    # word); the listed Walt Disney Co ends in it; the fans' club is too
    # many words away.
    assert [(c.entity, c.how) for c in found] == [
        ("cik:29082", "key"),
        ("cik:1744489", "suffix"),
    ]


def test_gleif_leaves_out_funds_and_companies_the_filers_already_hold():
    def search(name):
        return [
            LeiRecord(
                "TESTLEI0000000000001",
                "TARGET CORPORATION",
                (),
                "US",
                "ACTIVE",
                "GENERAL",
            ),
            LeiRecord(
                "TESTLEI0000000000002", "2x Target ETF", (), "US", "ACTIVE", "FUND"
            ),
            LeiRecord(
                "TESTLEI0000000000003",
                "Target Australia Pty Ltd",
                (),
                "AU",
                "ACTIVE",
                "GENERAL",
            ),
        ]

    found = link.candidates("Target", _idx(), _names(), PROFILES.get, search=search)
    # An exact filer: no search, unless the name is a competitor's.
    assert [c.source for c in found] == ["sec", "sec"]
    found = link.candidates(
        "Target", _idx(), _names(), PROFILES.get, search=search, gleif_always=True
    )
    assert [c.entity for c in found] == [
        TARGET,
        "cik:8888888",
        "lei:TESTLEI0000000000003",
    ]


def test_a_company_named_after_a_person_is_found_as_edgar_files_it_surname_first():
    names = NameList.of(
        [
            FiledName("SCHWAB CHARLES CORP", 316709),
            FiledName("PRICE T ROWE GROUP INC", 1113169),
        ]
    )
    assert names.matches("The Charles Schwab Corporation") == [(316709, "inverted")]
    assert names.matches("T. Rowe Price Group, Inc.") == [(1113169, "inverted")]
    # After the name's own matches, which may be no company a document
    # names (a fund of the same words).
    names = NameList.of(
        [FiledName("SCHWAB CHARLES CORP", 316709), FiledName("CHARLES SCHWAB INC", 42)]
    )
    assert names.matches("Charles Schwab") == [(42, "legal key"), (316709, "inverted")]


def test_gleif_leaves_out_records_that_share_no_word_with_the_name_but_a_legal_form():
    def search(name):
        return [
            LeiRecord(
                "TESTLEI0000000000004",
                "Versa Networks India Private Limited",
                (),
                "IN",
                "ACTIVE",
                "GENERAL",
            ),
            LeiRecord(
                "TESTLEI0000000000005",
                "Gazelle.ia Inc. / Gazelle.ai Inc.",
                (),
                "CA",
                "ACTIVE",
                "GENERAL",
            ),
            LeiRecord(
                "TESTLEI0000000000006",
                "\u805e\u767c\u79d1\u6280\u80a1\u4efd\u6709\u9650\u516c\u53f8",
                (),
                "TW",
                "ACTIVE",
                "GENERAL",
            ),
        ]

    found = link.candidates(
        "Versa Networks, Inc.", _idx(), _names(), PROFILES.get, search=search
    )
    # A name in another script is kept: the search reached it by a
    # transliteration it does not return.
    assert [c.entity for c in found] == [
        "lei:TESTLEI0000000000004",
        "lei:TESTLEI0000000000006",
    ]


def test_a_gleif_record_of_a_company_the_sec_numbers_is_that_filer():
    names = NameList.of([FiledName("WARNER BROS. DISCOVERY, INC.", 1437107)])
    profiles = {1437107: _registrant(1437107, "Warner Bros. Discovery, Inc.", "4841")}

    def search(name):
        return [
            LeiRecord(
                "5493006ZCRFWKF6B1K26",
                "WARNER BROS. DISCOVERY, INC.",
                ("DISCOVERY, INC.",),
                "US",
                "ACTIVE",
                "GENERAL",
            ),
        ]

    found = link.candidates(
        "Bros. Discovery", _idx(), names, profiles.get, search=search
    )
    assert [(c.entity, c.source, c.how) for c in found] == [
        ("cik:1437107", "sec", "gleif name")
    ]


def test_a_filer_found_by_a_name_it_did_not_hold_that_year_is_marked_and_never_rule_accepted():
    from datetime import date

    southern = Registrant(
        registry="sec",
        number="822662",
        name="FIDELITY SOUTHERN CORP",
        sic="6022",
        sic_description="BANKS",
        names=(
            RegistrantName("FIDELITY SOUTHERN CORP", True),
            RegistrantName(
                "FIDELITY NATIONAL CORP /GA/",
                False,
                date(1996, 9, 12),
                date(2003, 4, 22),
            ),
        ),
    )
    names = NameList.of([FiledName("FIDELITY NATIONAL CORP /GA/", 822662)])
    profiles = {822662: southern}
    assert link.held(southern, "Fidelity National", 2002) is True
    assert link.held(southern, "Fidelity National", 2009) is False
    assert link.held(southern, "Fidelity Southern", 2009) is True
    assert link.held(southern, "Fidelity National", None) is None

    u = _unmatched("Fidelity National", company_id=11, predicate="benchmarks_against")
    u = Unmatched(**{**u.__dict__, "fiscal_year": 2009})
    found = link.candidates(u.name, _idx(), names, profiles.get, year=2009)
    assert [c.how for c in found] == ["legal key" + link.NOT_HELD]
    p = link.proposal(u, found, {"choice": 1, "is_company": True}, "llm:test:1")
    assert p is not None and p.entity == "cik:822662" and not link.rule_accepts(p)
    # Held that year, the same candidate is the rule's.
    found = link.candidates(u.name, _idx(), names, profiles.get, year=2002)
    p = link.proposal(u, found, {"choice": 1, "is_company": True}, "llm:test:1")
    assert p is not None and link.rule_accepts(p)


def test_a_possessive_is_looked_up_without_its_s_where_the_name_matches_nothing():
    names = NameList.of([FiledName("TIFFANY & CO", 98246)])
    profiles = {98246: _registrant(98246, "TIFFANY & CO", "5944")}
    found = link.candidates("Tiffany\u2019s", _idx(), names, profiles.get)
    assert [c.entity for c in found] == ["cik:98246"]
