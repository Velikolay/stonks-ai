from datetime import date

import polars as pl

from filings.graph.names import (
    FILED_LABEL,
    FORMER_NAME,
    PINNED,
    REGISTRANT,
    SHORT_NAME,
    names,
)
from filings.graph.nodes import kpi_series, nodes

from .helpers import (
    COMPANY,
    breakdown,
    breakdowns,
    company_tables,
    renames,
    segment_member,
    segment_members,
    table,
)

FILINGS = [
    dict(
        id=1,
        company_id=COMPANY,
        filing_entity_id=10,
        filing_date=date(2009, 2, 1),
        fiscal_year=2008,
    ),
    dict(
        id=2,
        company_id=COMPANY,
        filing_entity_id=10,
        filing_date=date(2015, 10, 29),
        fiscal_year=2015,
    ),
    dict(
        id=3,
        company_id=COMPANY,
        filing_entity_id=11,
        filing_date=date(2016, 2, 11),
        fiscal_year=2015,
    ),
]
ENTITIES = [
    dict(id=10, registry="SEC", number="1288776", company_id=COMPANY),
    dict(id=11, registry="SEC", number="1652044", company_id=COMPANY),
]
REGISTRANT_NAMES = [
    dict(registry="SEC", number="1288776", name="GOOGLE INC.", is_current=True),
    dict(registry="SEC", number="1652044", name="Alphabet Inc.", is_current=True),
    dict(
        registry="SEC",
        number="1652044",
        name="Google Holdings Inc.",
        is_current=False,
        from_date=date(2015, 7, 23),
        to_date=date(2015, 9, 1),
    ),
]


def _names(members=(), splits=(), filed=()):
    t = company_tables(FILINGS, ENTITIES, name="Alphabet")
    sm, rb, mr = segment_members(*members), breakdowns(*splits), renames(*filed)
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
    )
    return n, names(
        COMPANY,
        n,
        t["companies"],
        t["filings"],
        t["filing_entities"],
        table("registrant_names", REGISTRANT_NAMES),
        mr,
    )


def test_a_company_goes_by_each_name_its_registry_numbers_filed_under():
    n, frame = _names()
    company = frame.filter(
        pl.col("node_id") == n.filter(pl.col("kind") == "company")["id"][0]
    )
    assert company.sort("name").select(
        "name", "source", "valid_from", "valid_to"
    ).rows() == [
        ("Alphabet", PINNED, None, None),
        ("Alphabet Inc.", REGISTRANT, date(2016, 2, 11), None),
        # A number no later filing used holds to its last filing.
        ("GOOGLE INC.", REGISTRANT, date(2009, 2, 1), date(2015, 10, 29)),
        ("Google Holdings Inc.", FORMER_NAME, date(2015, 7, 23), date(2015, 9, 1)),
    ]


def test_a_current_name_holds_from_the_end_of_the_numbers_former_names():
    # S&P Global's number filed as McGraw Hill Financial to 2016-05-03 and
    # as S&P Global Inc. after; Broadcom's 1649338 took "Broadcom Pte. Ltd."
    # after the company's last filing under it.
    filings = [
        dict(
            id=1,
            company_id=COMPANY,
            filing_entity_id=10,
            filing_date=date(2016, 3, 10),
            fiscal_year=2016,
        ),
        dict(
            id=2,
            company_id=COMPANY,
            filing_entity_id=10,
            filing_date=date(2018, 3, 15),
            fiscal_year=2018,
        ),
        dict(
            id=3,
            company_id=COMPANY,
            filing_entity_id=11,
            filing_date=date(2018, 6, 14),
            fiscal_year=2018,
        ),
    ]
    entities = [
        dict(id=10, registry="SEC", number="1649338", company_id=COMPANY),
        dict(id=11, registry="SEC", number="1730168", company_id=COMPANY),
    ]
    registrant_names = [
        dict(
            registry="SEC", number="1649338", name="Broadcom Pte. Ltd.", is_current=True
        ),
        dict(
            registry="SEC",
            number="1649338",
            name="Broadcom Ltd",
            is_current=False,
            from_date=date(2016, 1, 22),
            to_date=date(2018, 4, 4),
        ),
        dict(registry="SEC", number="1730168", name="Broadcom Inc.", is_current=True),
        dict(
            registry="SEC",
            number="1730168",
            name="Broadcom Holdings Inc.",
            is_current=False,
            from_date=date(2017, 1, 1),
            to_date=date(2019, 1, 1),
        ),
    ]
    t = company_tables(filings, entities, name="Broadcom")
    n = nodes(
        COMPANY,
        t["companies"],
        t["filings"],
        t["filing_entities"],
        table("registrants"),
        segment_members(),
        breakdowns(),
        renames(),
        kpi_series(
            table("quarterly_kpis"), table("half_yearly_kpis"), table("yearly_kpis")
        ),
    )
    frame = names(
        COMPANY,
        n,
        t["companies"],
        t["filings"],
        t["filing_entities"],
        table("registrant_names", registrant_names),
        renames(),
    )
    assert frame.filter(pl.col("source") != PINNED).sort("name").select(
        "name", "source", "valid_from", "valid_to"
    ).rows() == [
        # Its first filing under the number came before its former name ended.
        ("Broadcom Holdings Inc.", FORMER_NAME, date(2017, 1, 1), date(2019, 1, 1)),
        ("Broadcom Inc.", REGISTRANT, date(2019, 1, 1), None),
        ("Broadcom Ltd", FORMER_NAME, date(2016, 1, 22), date(2018, 4, 4)),
    ]


def test_a_member_goes_by_its_labels_as_filed_and_its_short_name():
    n, frame = _names(
        members=[
            segment_member(
                "Business Segment", "Moody's Investors Service", operating_income=True
            ),
            segment_member("Geographical", "United States and Canada (UCAN)"),
        ],
        splits=[
            breakdown("Geographical", "", ["United States and Canada (UCAN)", "Other"])
        ],
        filed=[
            ("Business Segment", "MIS", "Moody's Investors Service"),
            (
                "Business Segment",
                "Moody's investors service",
                "Moody's Investors Service",
            ),
            (
                "Geographical",
                "United States and Canada (1)",
                "United States and Canada (UCAN)",
            ),
        ],
    )
    members = frame.join(
        n.select(pl.col("id").alias("node_id"), pl.col("name").alias("node")),
        on="node_id",
    )
    members = members.filter(pl.col("node") != "Alphabet")
    assert sorted(members.select("node", "name", "source").rows()) == [
        ("Moody's Investors Service", "MIS", FILED_LABEL),
        ("Moody's Investors Service", "Moody's Investors Service", "statements"),
        ("United States and Canada (UCAN)", "UCAN", SHORT_NAME),
        # A label as filed, without its footnote mark, before a short name.
        ("United States and Canada (UCAN)", "United States and Canada", FILED_LABEL),
        (
            "United States and Canada (UCAN)",
            "United States and Canada (UCAN)",
            "statements",
        ),
    ]


def test_two_spellings_of_a_label_keep_one_whichever_comes_first():
    # Amazon's filings label one member "Retail products" and "Retail
    # Products": the name kept must not rest on the order the rows came in.
    spellings = [
        ("Product", "Retail products", "Online stores"),
        ("Product", "Retail Products", "Online stores"),
    ]
    kept = []
    for filed in (spellings, spellings[::-1]):
        n, frame = _names(
            members=[segment_member("Product", "Online stores")],
            splits=[breakdown("Product", "", ["Online stores", "Other"])],
            filed=filed,
        )
        kept.append(frame.filter(pl.col("source") == FILED_LABEL)["name"].to_list())
    assert kept == [["Retail products"], ["Retail products"]]
