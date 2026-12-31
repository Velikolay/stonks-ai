from datetime import date
from types import SimpleNamespace

import pytest

from filings.entities.submissions import SEC, RegistrantName, fetch, registrant


def test_a_registrants_profile_is_kept_as_filed():
    data = SimpleNamespace(
        name="Meta Platforms, Inc.",
        entity_type="operating",
        sic="7370",
        sic_description="Services-Computer Programming, Data Processing, Etc.",
        state_of_incorporation="DE",
        fiscal_year_end="1231",
        category="Large accelerated filer",
        former_names=[
            {
                "name": "Facebook Inc",
                "from": "2005-05-06T00:00:00.000Z",
                "to": "2021-10-27T00:00:00.000Z",
            },
            {"name": "FACEBOOK INC", "from": "2004-01-01", "to": "2005-05-06"},
            {"name": "Meta Platforms, Inc.", "from": "2021-10-28", "to": None},
            {"name": " ", "from": None, "to": None},
        ],
    )
    profile = registrant(1326801, data)
    assert (profile.registry, profile.number, profile.name, profile.sic) == (
        SEC,
        "1326801",
        "Meta Platforms, Inc.",
        "7370",
    )
    assert profile.state_of_incorporation == "DE"
    # Each name once, case aside, the current one first and never again.
    assert profile.names == (
        RegistrantName("Meta Platforms, Inc.", True),
        RegistrantName("Facebook Inc", False, date(2005, 5, 6), date(2021, 10, 27)),
    )


def test_a_blank_field_is_none_and_a_missing_name_is_the_number():
    profile = registrant(1288776, SimpleNamespace(name=None, sic="", former_names=None))
    assert profile.name == "1288776"
    assert profile.sic is None and profile.entity_type is None
    assert profile.names == (RegistrantName("1288776", True),)


def test_a_number_edgar_has_no_file_for_is_no_profile(monkeypatch):
    # On a 404 edgartools gives a placeholder ("Entity 1288776", no SIC
    # code, no former names), which stored would replace the profile.
    import edgar

    placeholder = SimpleNamespace(
        name="Entity 1288776", sic=None, former_names=[], _not_found=True
    )
    monkeypatch.setattr(
        edgar,
        "Company",
        lambda cik: SimpleNamespace(data=placeholder, not_found=True),
    )
    with pytest.raises(LookupError):
        fetch(1288776)
