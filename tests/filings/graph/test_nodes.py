from datetime import date

import polars as pl

from filings.graph.nodes import COMPANY as COMPANY_KIND
from filings.graph.nodes import (
    METRIC,
    PRODUCT,
    RECONCILING,
    REGION,
    SEGMENT,
    company_node_id,
    kpi_series,
    member_node_id,
    nodes,
)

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


def _nodes(members=(), splits=(), filed=(), kpis=(), registrants=(), **company):
    t = company_tables(**company)
    return nodes(
        COMPANY,
        t["companies"],
        t["filings"],
        t["filing_entities"],
        table("registrants", registrants),
        segment_members(*members),
        breakdowns(*splits),
        renames(*filed),
        kpi_series(
            table("quarterly_kpis", kpis),
            table("half_yearly_kpis"),
            table("yearly_kpis"),
        ),
    )


def _members(frame: pl.DataFrame) -> dict[str, tuple]:
    rows = frame.filter(pl.col("kind").is_in([SEGMENT, PRODUCT, REGION]))
    return {
        r["name"]: (r["kind"], r["axis"], r["is_reporting_segment"], r["source"])
        for r in rows.iter_rows(named=True)
    }


def test_the_company_takes_the_sic_code_of_its_latest_filings_registrant():
    frame = _nodes(
        filings=[
            dict(
                id=1,
                company_id=COMPANY,
                filing_entity_id=10,
                filing_date=date(2014, 2, 1),
                fiscal_year=2013,
            ),
            dict(
                id=2,
                company_id=COMPANY,
                filing_entity_id=11,
                filing_date=date(2016, 2, 1),
                fiscal_year=2015,
            ),
        ],
        entities=[
            dict(id=10, registry="SEC", number="1288776", company_id=COMPANY),
            dict(id=11, registry="SEC", number="1652044", company_id=COMPANY),
        ],
        registrants=[
            dict(
                registry="SEC",
                number="1288776",
                name="GOOGLE INC.",
                sic="7370",
                sic_description="old",
            ),
            dict(
                registry="SEC",
                number="1652044",
                name="Alphabet Inc.",
                sic="7370",
                sic_description="Services-Computer Programming",
            ),
        ],
    )
    company = frame.filter(pl.col("kind") == COMPANY_KIND).row(0, named=True)
    assert company["id"] == company_node_id(COMPANY)
    assert company["name"] == "Example Corp"
    assert company["sic_description"] == "Services-Computer Programming"
    assert (company["first_year"], company["last_year"]) == (2013, 2015)


def test_a_company_with_no_profile_has_no_sic_code():
    company = _nodes().filter(pl.col("kind") == COMPANY_KIND).row(0, named=True)
    assert company["sic"] is None
    assert company["first_year"] is None


def test_a_member_is_a_node_where_a_breakdown_names_it_or_it_is_a_reporting_segment():
    frame = _nodes(
        members=[
            segment_member("Product", "iPhone"),
            segment_member("Product", "Products"),
            # In no breakdown: Apple's one-off adjustment on its product axis.
            segment_member("Product", "Change in estimate", revenue_rows=1),
            # In no breakdown, but a line of two years and more.
            segment_member(
                "Product", "Fresh Foods", revenue_rows=10, years=(2017, 2026)
            ),
            segment_member("Geographical", "Americas", operating_income=True),
            # Reporting, but no revenue: no line.
            segment_member(
                "Business Segment", "Shell", revenue_rows=0, operating_income=True
            ),
            # Bookkeeping: a reconciling item, no line.
            segment_member(
                "Business Segment", "Corporate and Other", operating_income=True
            ),
        ],
        splits=[breakdown("Product", "Products", ["iPhone", "Mac"])],
    )
    assert _members(frame) == {
        "iPhone": (PRODUCT, "Product", False, "statements"),
        "Products": (PRODUCT, "Product", False, "statements"),
        "Fresh Foods": (PRODUCT, "Product", False, "statements"),
        "Americas": (SEGMENT, "Geographical", True, "statements"),
    }


def _reconciling(frame: pl.DataFrame) -> dict[str, tuple]:
    rows = frame.filter(pl.col("kind") == RECONCILING)
    return {
        r["name"]: (
            r["axis"],
            r["first_year"],
            r["last_year"],
            r["is_reporting_segment"],
            r["source"],
        )
        for r in rows.iter_rows(named=True)
    }


def test_a_bookkeeping_member_that_reconciles_the_lines_is_a_reconciling_node():
    frame = _nodes(
        members=[
            segment_member("Business Segment", "Cloud", operating_income=True),
            # Operating income alone (Microsoft's Corporate and Other), dated
            # by the years it is reported.
            segment_member(
                "Business Segment",
                "Corporate and Other",
                revenue_rows=0,
                years=(None, None),
                operating_income=True,
                line_years=(2008, 2026),
            ),
            # Revenue on two cuts (Alphabet's hedging), one node.
            segment_member("Product", "Hedging gains (losses)", 7, (2019, 2025)),
            segment_member("Geographical", "Hedging gains (losses)", 7, (2019, 2025)),
            # A segment note's measure on it is no reporting segment
            # (Walmart's Corporate and support).
            segment_member(
                "Product",
                "Corporate and support",
                4,
                (2023, 2026),
                operating_income=True,
                segment_measure=True,
            ),
            # Another line alone (goodwill) reconciles neither.
            segment_member(
                "Business Segment",
                "Corporate",
                revenue_rows=0,
                years=(None, None),
                line_years=(2020, 2024),
            ),
            # A whole of lines is no node.
            segment_member(
                "Business Segment", "Reportable Segment", 3, operating_income=True
            ),
            segment_member("Product", "Total revenues from sales and services", 8),
        ],
    )
    assert _reconciling(frame) == {
        "Corporate and Other": (
            "Business Segment",
            2008,
            2026,
            False,
            "statements",
        ),
        "Hedging gains (losses)": ("Geographical", 2019, 2025, False, "statements"),
        "Corporate and support": ("Product", 2023, 2026, False, "statements"),
    }
    assert set(_members(frame)) == {"Cloud"}


def test_a_kpi_cut_by_a_total_is_its_line_and_by_a_reconciling_item_a_node():
    frame = _nodes(
        members=[segment_member("Geographical", "U.S.", years=(2012, 2026))],
        kpis=[
            # Walmart's comparable sales of Walmart U.S. and Sam's Club.
            kpi_row("comparable_sales_growth", 2020, "Product", "Total U.S."),
            # Uber's Adjusted EBITDA beside its segments'.
            kpi_row("adjusted_ebitda", 2020, "Product", "Corporate G&A and R&D"),
            kpi_row("adjusted_ebitda", 2021, "Product", "Corporate G&A and R&D"),
            # A whole that names no line is the company.
            kpi_row("revenue", 2020, "Product", "Total revenues"),
        ],
    )
    assert set(_members(frame)) == {"U.S."}
    assert _reconciling(frame) == {
        "Corporate G&A and R&D": ("Product", 2020, 2021, False, "kpis"),
    }


def test_a_reporting_segment_on_revenues_axis_is_a_segment():
    # Amazon's segments sit on its product axis.
    frame = _nodes(
        members=[
            segment_member("Product", "AWS", operating_income=True),
            segment_member("Product", "Online stores"),
        ],
        splits=[
            breakdown("Product", "", ["AWS", "North America"]),
            breakdown("Product", "", ["Online stores", "Other"]),
        ],
    )
    assert _members(frame)["AWS"][:3] == (SEGMENT, "Product", True)
    assert _members(frame)["Online stores"][:3] == (PRODUCT, "Product", False)


def test_a_segment_axis_member_is_a_segment_where_its_parts_add_up_to_revenue():
    # SoFi's segments report no operating income; Moody's Corporate Finance
    # (CFG), on its segment axis, is a line of Moody's Investors Service.
    frame = _nodes(
        members=[
            segment_member("Business Segment", "Lending"),
            segment_member("Business Segment", "Technology Platform"),
            segment_member(
                "Business Segment", "Corporate Finance (CFG)", revenue_rows=14
            ),
        ],
        splits=[breakdown("Business Segment", "", ["Lending", "Technology Platform"])],
    )
    assert _members(frame) == {
        "Lending": (SEGMENT, "Business Segment", False, "statements"),
        "Technology Platform": (SEGMENT, "Business Segment", False, "statements"),
        "Corporate Finance (CFG)": (PRODUCT, "Business Segment", False, "statements"),
    }


def test_a_name_on_two_axes_is_one_node_named_by_its_reporting_row():
    frame = _nodes(
        members=[
            segment_member("Geographical", "Japan", years=(2010, 2024)),
            segment_member(
                "Business Segment", "Japan", years=(2012, 2024), operating_income=True
            ),
        ],
        splits=[breakdown("Geographical", "", ["Japan", "Europe"])],
    )
    nodes_ = frame.filter(pl.col("name") == "Japan")
    assert nodes_.height == 1
    row = nodes_.row(0, named=True)
    assert (row["kind"], row["axis"], row["is_reporting_segment"]) == (
        SEGMENT,
        "Business Segment",
        True,
    )
    assert (row["first_year"], row["last_year"]) == (2010, 2024)
    assert row["id"] == member_node_id(COMPANY, "japan")


def test_a_nested_path_is_no_node():
    frame = _nodes(
        members=[
            segment_member("Geographical", "Americas - MA"),
            segment_member("Geographical", "Americas"),
        ],
        splits=[
            breakdown("Geographical", "Americas", ["Americas - MA", "Americas - MIS"])
        ],
    )
    assert set(_members(frame)) == {"Americas"}


def test_a_kpi_member_alone_is_a_node_and_another_name_of_a_node_is_that_node():
    frame = _nodes(
        members=[
            segment_member("Geographical", "United States and Canada (UCAN)"),
            segment_member(
                "Business Segment", "Moody's Investors Service", operating_income=True
            ),
        ],
        splits=[
            breakdown("Geographical", "", ["United States and Canada (UCAN)", "EMEA"])
        ],
        filed=[("Business Segment", "MIS", "Moody's Investors Service")],
        kpis=[
            kpi_row("paid_memberships", 2020, "Geographical", "UCAN"),
            kpi_row("revenue", 2020, "Business Segment", "MIS"),
            kpi_row("payments_volume", 2020, "Product", "Credit"),
            kpi_row("payments_volume", 2021, "Product", "Credit"),
            kpi_row("payments_volume", 2020, "Product", "Corporate"),
            kpi_row("payments_volume", 2020, "Class of Stock", "Class A"),
        ],
    )
    assert _members(frame) == {
        "United States and Canada (UCAN)": (
            REGION,
            "Geographical",
            False,
            "statements",
        ),
        "Moody's Investors Service": (SEGMENT, "Business Segment", True, "statements"),
        "Credit": (PRODUCT, "Product", False, "kpis"),
    }
    credit = frame.filter(pl.col("name") == "Credit").row(0, named=True)
    assert (credit["first_year"], credit["last_year"]) == (2020, 2021)


def test_kpi_members_that_name_one_line_are_one_node():
    frame = _nodes(
        kpis=[
            kpi_row("revenue", 2020, "Geographical", "Latin America (LATAM)"),
            kpi_row("revenue", 2021, "Geographical", "Latin America (LATAM)"),
            kpi_row("subscribers", 2020, "Geographical", "LATAM"),
        ]
    )
    assert set(_members(frame)) == {"Latin America (LATAM)"}


def test_each_kpi_series_is_a_metric_but_a_ratio_input():
    frame = _nodes(
        kpis=[
            kpi_row("paid_memberships", 2019, label="Paid memberships", unit="count"),
            kpi_row(
                "paid_memberships", 2020, label="Paid net memberships", unit="count"
            ),
            kpi_row(
                "paid_memberships",
                2020,
                "Geographical",
                "UCAN",
                label="Paid memberships",
                unit="count",
            ),
            kpi_row("current_debt", 2020, category="input"),
        ]
    )
    metrics = frame.filter(pl.col("kind") == METRIC).sort("name")
    assert metrics.select(
        "name", "metric", "unit", "first_year", "last_year"
    ).rows() == [
        ("Paid memberships: UCAN", "paid_memberships", "count", 2020, 2020),
        ("Paid net memberships", "paid_memberships", "count", 2019, 2020),
    ]


def test_nodes_are_in_id_order_and_ids_hold_across_runs():
    kpis = [kpi_row("revenue", 2020), kpi_row("revenue", 2020, "Product", "Credit")]
    first, second = _nodes(kpis=kpis), _nodes(kpis=list(reversed(kpis)))
    assert first["id"].to_list() == sorted(first["id"].to_list())
    assert first.equals(second)
