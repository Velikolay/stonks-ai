"""The identifier rows each source gives: listings, registrants, LEIs."""

from datetime import date

from filings.entities import gleif, identifiers, listed
from filings.entities.submissions import Registrant, RegistrantName

TODAY = date(2027, 1, 1)


def test_listings_keep_each_issuer_and_ticker_once():
    payload = {
        "fields": ["cik", "name", "ticker", "exchange"],
        "data": [
            [1652044, "Alphabet Inc.", "GOOGL", "Nasdaq"],
            [1652044, "Alphabet Inc.", "goog", "Nasdaq"],
            [1652044, "Alphabet Inc.", "GOOGL", "Nasdaq"],
            [None, "No CIK", "XX", "NYSE"],
            [789019, "", "MSFT", "Nasdaq"],
            [320193, "Apple Inc.", "", "Nasdaq"],
        ],
    }
    rows = listed.listings(payload)
    assert [(r.cik, r.ticker) for r in rows] == [(1652044, "GOOGL"), (1652044, "GOOG")]
    assert listed.by_cik(rows) == {1652044: rows}


def test_a_listing_gives_its_name_once_and_each_ticker():
    rows = identifiers.of_listings(
        [
            listed.Listing(1652044, "Alphabet Inc.", "GOOGL", "Nasdaq"),
            listed.Listing(1652044, "Alphabet Inc.", "GOOG", "Nasdaq"),
            listed.Listing(1045810, "NVIDIA CORP", "NVDA", "Nasdaq"),
        ],
        {1652044: 2},
        TODAY,
    )
    assert sorted(
        (r["entity"], r["scheme"], r["value"], r["company_id"]) for r in rows
    ) == [
        ("cik:1045810", "name", "NVIDIA CORP", None),
        ("cik:1045810", "ticker", "NVDA", None),
        ("cik:1652044", "name", "Alphabet Inc.", 2),
        ("cik:1652044", "ticker", "GOOG", 2),
        ("cik:1652044", "ticker", "GOOGL", 2),
    ]
    assert {r["source"] for r in rows} == {identifiers.SEC_TICKERS}
    assert {r["read_on"] for r in rows} == {TODAY}


def test_a_registrant_gives_its_number_names_with_days_ein_and_tickers():
    registrant = Registrant(
        registry="SEC",
        number="0001326801",
        name="Meta Platforms, Inc.",
        names=(
            RegistrantName("Meta Platforms, Inc.", True, date(2021, 10, 27)),
            RegistrantName("Facebook Inc", False, date(2012, 2, 1), date(2021, 10, 27)),
            RegistrantName("FACEBOOK INC", False, None, None),
        ),
        ein="201665019",
        tickers=("META",),
    )
    rows = identifiers.of_registrant(registrant, 9, TODAY)
    found = [(r["scheme"], r["value"], r["valid_from"], r["valid_to"]) for r in rows]
    assert found == [
        ("cik", "1326801", None, None),
        ("name", "Meta Platforms, Inc.", date(2021, 10, 27), None),
        ("name", "Facebook Inc", date(2012, 2, 1), date(2021, 10, 27)),
        ("ein", "201665019", None, None),
        ("ticker", "META", None, None),
    ]
    assert {r["entity"] for r in rows} == {"cik:1326801"}
    assert {r["company_id"] for r in rows} == {9}


def test_a_former_name_with_no_end_day_ends_the_day_it_was_read():
    registrant = Registrant(
        registry="SEC",
        number="99",
        name="New Name",
        names=(RegistrantName("New Name", True), RegistrantName("Old Name", False)),
    )
    rows = identifiers.of_registrant(registrant, None, TODAY)
    assert [(r["value"], r["valid_to"]) for r in rows if r["scheme"] == "name"] == [
        ("New Name", None),
        ("Old Name", TODAY),
    ]


def _lei_payload(legal: str, others: list[str], transliterated: list[str]) -> dict:
    return {
        "data": {
            "id": "TESTLEI0000000000042",
            "attributes": {
                "entity": {
                    "legalName": {"name": legal},
                    "otherNames": [{"name": n} for n in others],
                    "transliteratedOtherNames": [{"name": n} for n in transliterated],
                    "legalAddress": {"country": "US"},
                    "status": "ACTIVE",
                }
            },
        }
    }


def test_an_lei_gives_its_legal_name_and_others_that_only_find_it():
    record = gleif.record(
        _lei_payload(
            "OpenAI Global, LLC",
            ["OpenAI Global LLC", "OPENAI GLOBAL, LLC", "OpenAI"],
            ["OpenAI"],
        )
    )
    assert record.other_names == ("OpenAI Global LLC", "OpenAI")
    assert record.country == "US"
    rows = identifiers.of_lei("openai", record, TODAY)
    assert [(r["scheme"], r["value"], r["valid_to"]) for r in rows] == [
        ("lei", "TESTLEI0000000000042", None),
        ("name", "OpenAI Global, LLC", None),
        ("name", "OpenAI Global LLC", TODAY),
        ("name", "OpenAI", TODAY),
    ]
    assert {r["source"] for r in rows} == {identifiers.GLEIF}
    assert {r["company_id"] for r in rows} == {None}


def test_an_lei_is_twenty_characters():
    assert gleif.is_lei("TESTLEI0000000000042")
    assert not gleif.is_lei("TESTLEI000000000004")
    assert not gleif.is_lei("")
