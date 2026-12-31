from filings.graph.naming import (
    is_path,
    name_index,
    other_names,
    resolve,
    short_names,
    steps,
    without_mark,
)


def test_a_nested_split_names_its_path():
    member = "Relationship Revenue - MIS - Corporate finance (CFG)"
    assert is_path(member)
    assert steps(member) == ["Relationship Revenue", "MIS", "Corporate finance (CFG)"]
    assert not is_path("Devices and Consumer (FY2013-FY2015)")
    assert not is_path("Mac-desktops")


def test_a_short_name_in_parentheses_names_the_line():
    assert short_names("United States and Canada (UCAN)") == (
        "United States and Canada",
        "UCAN",
    )
    assert short_names('Asia Pacific ("APAC")') == ("Asia Pacific", "APAC")
    assert short_names('Latin America ("LatAm")') == ("Latin America", "LatAm")
    assert short_names("Research, data and analytics (RD&A)") == (
        "Research, data and analytics",
        "RD&A",
    )


def test_a_parenthetical_that_is_no_short_name_is_part_of_the_name():
    # Microsoft's own member for its fiscal 2013-2015 segment.
    assert short_names("Devices and Consumer (FY2013-FY2015)") == ()
    assert short_names("Online stores (1)") == ()
    assert short_names("Google other (2015-2019)") == ()
    # One capital is a word, not an initialism.
    assert short_names("Other (excluding hedging)") == ()
    assert short_names("Products (Other)") == ()


def test_a_footnote_mark_is_no_part_of_a_label():
    assert without_mark("Online stores (1)") == "Online stores"
    assert other_names("Online stores (1)") == ("Online stores",)
    assert other_names("Taiwan") == ()


def test_an_own_name_means_its_node_and_a_shared_other_name_neither():
    index = name_index(
        [("EMEA", 1), ("Europe, Middle East and Africa (EMEA)", 2)],
        [("EMEA", 2), ("Europe, Middle East and Africa", 2), ("MA", 3), ("MA", 4)],
    )
    assert index["emea"] == 1
    assert index["europe, middle east and africa"] == 2
    assert "ma" not in index


def test_a_name_resolves_by_the_halves_of_its_short_name():
    index = name_index(
        [("Corporate Finance", 7), ("Moody's Investors Service", 8)], [("MIS", 8)]
    )
    assert resolve(index, "Corporate finance (CFG)") == 7
    assert resolve(index, "mis") == 8
    assert resolve(index, "Structured finance (SFG)") is None
