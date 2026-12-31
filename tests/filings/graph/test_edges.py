import polars as pl

from filings.graph.edges import (
    HAS_PRODUCT,
    HAS_RECONCILING_ITEM,
    HAS_SEGMENT,
    MEASURES,
    OPERATES_IN,
    PART_OF,
    edges,
)
from filings.graph.names import names
from filings.graph.nodes import kpi_series, nodes

from .helpers import (
    COMPANY,
    breakdown,
    breakdowns,
    company_tables,
    kpi_row,
    renames,
    segment_member,
    segment_members,
    table,
)


def _graph(members=(), splits=(), filed=(), kpis=()):
    t = company_tables()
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
            table("quarterly_kpis", kpis),
            table("half_yearly_kpis"),
            table("yearly_kpis"),
        ),
    )
    nm = names(
        COMPANY,
        n,
        t["companies"],
        t["filings"],
        t["filing_entities"],
        table("registrant_names"),
        mr,
    )
    return n, edges(COMPANY, n, nm, sm, rb)


def _named(n: pl.DataFrame, e: pl.DataFrame) -> set[tuple]:
    name = dict(zip(n["id"].to_list(), n["name"].to_list()))
    return {
        (
            name[r["subject_id"]],
            r["predicate"],
            name[r["object_id"]],
            r["first_year"],
            r["last_year"],
        )
        for r in e.iter_rows(named=True)
    }


def test_the_company_has_each_member_node_by_its_kind():
    n, e = _graph(
        members=[
            segment_member("Product", "AWS", operating_income=True, years=(2014, 2024)),
            segment_member("Product", "Online stores", years=(2017, 2024)),
            segment_member("Geographical", "Japan", years=(2012, 2024)),
        ],
        splits=[
            breakdown("Product", "", ["Online stores", "Other"]),
            breakdown("Geographical", "", ["Japan", "Other"]),
        ],
    )
    assert _named(n, e) == {
        ("Example Corp", HAS_SEGMENT, "AWS", 2014, 2024),
        ("Example Corp", HAS_PRODUCT, "Online stores", 2017, 2024),
        ("Example Corp", OPERATES_IN, "Japan", 2012, 2024),
    }
    aws = e.filter(pl.col("predicate") == HAS_SEGMENT).row(0, named=True)
    assert aws["basis"] == "revenue on Product reporting segment AWS, FY2014-FY2024"


def test_a_member_is_part_of_what_its_breakdowns_add_up_to():
    n, e = _graph(
        members=[
            segment_member("Product", m)
            for m in ("Mac", "Mac desktops", "Mac portables")
        ],
        splits=[
            breakdown(
                "Product", "Mac", ["Mac desktops", "Mac portables"], (2008, 2010)
            ),
            breakdown(
                "Product",
                "Mac",
                ["Mac desktops", "Mac portables", "Other"],
                (2011, 2012),
            ),
            breakdown("Product", "", ["Mac", "Other"]),
        ],
    )
    parts = {x for x in _named(n, e) if x[1] == PART_OF}
    assert parts == {
        ("Mac desktops", PART_OF, "Mac", 2008, 2012),
        ("Mac portables", PART_OF, "Mac", 2008, 2012),
    }


def test_a_nested_path_cuts_a_segment_by_its_lines_and_regions():
    n, e = _graph(
        members=[
            segment_member(
                "Business Segment", "Moody's Analytics", operating_income=True
            ),
            segment_member(
                "Business Segment", "Moody's Investors Service", operating_income=True
            ),
            segment_member("Geographical", "Non-U.S."),
            segment_member("Product", "Recurring Revenue"),
            segment_member(
                "Geographical",
                "Non-U.S. - MA - Data and Information",
                years=(2022, 2024),
            ),
            segment_member(
                "Geographical",
                "U.S. Plans - MA - Data and Information",
                years=(2021, 2023),
            ),
            segment_member("Product", "Relationship Revenue - MA", years=(2016, 2024)),
            segment_member("Product", "Relationship Revenue - MIS", years=(2016, 2024)),
            # A line on the segment axis that is no reporting segment.
            segment_member(
                "Business Segment", "Corporate Finance (CFG)", revenue_rows=14
            ),
            segment_member(
                "Product",
                "Transaction Revenue - MIS - Corporate Finance (CFG)",
                years=(2019, 2024),
            ),
            # No revenue: the path shows nothing.
            segment_member("Geographical", "Non-U.S. - MIS", revenue_rows=0),
        ],
        splits=[
            breakdown("Geographical", "", ["Non-U.S.", "United States"]),
            breakdown("Product", "", ["Recurring Revenue", "Transaction Revenue"]),
        ],
        filed=[
            ("Business Segment", "MA", "Moody's Analytics"),
            ("Business Segment", "MIS", "Moody's Investors Service"),
            ("Product", "Relationship Revenue", "Recurring Revenue"),
        ],
        kpis=[kpi_row("revenue", 2022, "Product", "Data and Information")],
    )
    cuts = {
        x
        for x in _named(n, e)
        if x[1] in (PART_OF, OPERATES_IN) and x[0] != "Example Corp"
    }
    assert cuts == {
        ("Data and Information", PART_OF, "Moody's Analytics", 2021, 2024),
        ("Corporate Finance (CFG)", PART_OF, "Moody's Investors Service", 2019, 2024),
        ("Moody's Analytics", OPERATES_IN, "Non-U.S.", 2022, 2024),
    }
    part = e.filter(
        (pl.col("predicate") == PART_OF) & pl.col("basis").str.contains("Data and")
    ).row(0, named=True)
    assert part["basis"] == (
        "revenue on Geographical Non-U.S. - MA - Data and Information, FY2021-FY2024"
    )


def test_a_metric_measures_the_node_its_cut_names_else_the_company():
    n, e = _graph(
        members=[segment_member("Geographical", "United States and Canada (UCAN)")],
        splits=[
            breakdown("Geographical", "", ["United States and Canada (UCAN)", "Other"])
        ],
        kpis=[
            kpi_row(
                "paid_memberships",
                2020,
                "Geographical",
                "UCAN",
                label="Paid memberships",
            ),
            kpi_row(
                "eps_diluted", 2020, "Class of Stock", "Class A", label="Diluted EPS"
            ),
            kpi_row("revenue", 2020, label="Revenue"),
        ],
    )
    measures = {(s, o) for s, p, o, *_ in _named(n, e) if p == MEASURES}
    assert measures == {
        ("Paid memberships: UCAN", "United States and Canada (UCAN)"),
        ("Diluted EPS: Class A", "Example Corp"),
        ("Revenue", "Example Corp"),
    }


def test_edges_are_in_id_order_and_one_per_pair():
    n, e = _graph(
        members=[segment_member("Product", m) for m in ("Mac", "Mac desktops")],
        splits=[
            breakdown("Product", "Mac", ["Mac desktops", "Other"]),
            breakdown("Product", "", ["Mac", "Other"]),
        ],
    )
    assert e["id"].to_list() == sorted(e["id"].to_list())
    assert e["id"].n_unique() == e.height


def test_a_part_names_the_earliest_breakdown_whichever_comes_first():
    # Tesla's automotive revenues add up from two sets, with and without
    # regulatory credits: the basis must not rest on the order of the rows.
    members = [
        segment_member("Product", m)
        for m in (
            "Automotive revenues",
            "Automotive leasing",
            "Automotive regulatory credits",
            "Automotive sales",
        )
    ]
    splits = [
        breakdown(
            "Product",
            "Automotive revenues",
            ["Automotive leasing", "Automotive regulatory credits", "Automotive sales"],
            (2016, 2025),
        ),
        breakdown(
            "Product",
            "Automotive revenues",
            ["Automotive leasing", "Automotive sales"],
            (2016, 2025),
        ),
        breakdown("Product", "", ["Automotive revenues", "Other"]),
    ]
    bases = []
    for order in (splits, splits[::-1]):
        n, e = _graph(members=members, splits=order)
        sales = n.filter(pl.col("name") == "Automotive sales")["id"][0]
        part = e.filter(
            (pl.col("predicate") == PART_OF) & (pl.col("subject_id") == sales)
        )
        bases.append(part["basis"].to_list())
    assert (
        bases[0]
        == bases[1]
        == [
            "Automotive leasing, Automotive regulatory credits, Automotive sales add up "
            "to Automotive revenues on Product, FY2016-FY2025"
        ]
    )


def test_a_reconciling_item_is_the_companys_part_of_no_line_and_measured():
    n, e = _graph(
        members=[
            segment_member("Business Segment", "MIS", operating_income=True),
            segment_member("Business Segment", "MA", operating_income=True),
            segment_member(
                "Business Segment",
                "Eliminations",
                18,
                (2008, 2025),
                operating_income=True,
            ),
            segment_member("Geographical", "U.S.", years=(2012, 2024)),
        ],
        splits=[
            breakdown("Business Segment", "", ["MIS", "MA", "Eliminations"]),
            # Moody's eliminations add up with MIS's lines to MIS, and are
            # part of it no more than of MA.
            breakdown("Business Segment", "MIS", ["MA", "Eliminations"]),
        ],
        kpis=[
            kpi_row("adjusted_ebitda", 2020, "Product", "Corporate G&A and R&D"),
            kpi_row("comparable_sales_growth", 2020, "Product", "Total U.S."),
            kpi_row("revenue", 2020, "Product", "Total revenues"),
        ],
    )
    named = _named(n, e)
    assert ("Example Corp", HAS_RECONCILING_ITEM, "Eliminations", 2008, 2025) in named
    assert (
        "Example Corp",
        HAS_RECONCILING_ITEM,
        "Corporate G&A and R&D",
        2020,
        2020,
    ) in named
    assert {x for x in named if x[1] == PART_OF} == {("MA", PART_OF, "MIS", 2020, 2024)}
    measures = {(s, o) for s, p, o, *_ in named if p == MEASURES}
    assert measures == {
        (
            "Adjusted Ebitda: Corporate G&A and R&D",
            "Corporate G&A and R&D",
        ),
        ("Comparable Sales Growth: Total U.S.", "U.S."),
        ("Revenue: Total revenues", "Example Corp"),
    }
    eliminations = e.filter(
        (pl.col("predicate") == HAS_RECONCILING_ITEM)
        & (pl.col("source") == "statements")
    ).row(0, named=True)
    assert eliminations["basis"] == (
        "reported on Business Segment reconciling item Eliminations, FY2008-FY2025"
    )
