"""Tests for financial rewrite CSV parsing."""

from decimal import Decimal

import pytest

from filings.scripts.seed_overrides import (
    SeedError,
    parse_facts_rows,
    parse_rewrite_rows,
    parse_stock_split_rows,
)


def test_parse_rewrite_delete_set_and_add(tmp_path):
    """Delete omits a value; set and add require one."""
    path = tmp_path / "financial-rewrites.csv"
    path.write_text(
        "company_id,statement,normalized_label,axis,member,period_end,"
        "granularity,action,value\n"
        "8,Income Statement,Revenue,Geographical,Other,2023-07-30,"
        "quarterly,delete,\n"
        "8,Income Statement,Revenue,Geographical,Singapore,2023-07-30,"
        "yearly,set,1042000000\n"
        "8,Income Statement,Revenue,, ,2023-07-30,quarterly,add,1\n",
        encoding="utf-8",
    )

    rows = parse_rewrite_rows(path)

    assert rows[0]["action"] == "delete"
    assert rows[0]["granularity"] == "quarterly"
    assert rows[0]["value"] is None
    assert rows[0]["member"] == "Other"
    assert rows[1]["granularity"] == "yearly"
    assert rows[1]["value"] == Decimal("1042000000")
    assert rows[2]["axis"] == ""
    assert rows[2]["member"] == ""


def test_parse_rewrite_rejects_delete_with_value(tmp_path):
    """A delete that also sets a number is not an edit."""
    path = tmp_path / "financial-rewrites.csv"
    path.write_text(
        "company_id,statement,normalized_label,axis,member,period_end,"
        "granularity,action,value\n"
        "8,Income Statement,Revenue,Geographical,Other,2023-07-30,"
        "quarterly,delete,1\n",
        encoding="utf-8",
    )

    with pytest.raises(SeedError, match="must not set a value"):
        parse_rewrite_rows(path)


def test_parse_rewrite_rejects_unknown_granularity(tmp_path):
    """Granularity selects the quarterly or yearly layer."""
    path = tmp_path / "financial-rewrites.csv"
    path.write_text(
        "company_id,statement,normalized_label,axis,member,period_end,"
        "granularity,action,value\n"
        "8,Income Statement,Revenue,Geographical,Other,2023-07-30,annual,delete,\n",
        encoding="utf-8",
    )

    with pytest.raises(SeedError, match="granularity"):
        parse_rewrite_rows(path)


def test_parse_facts_clone_keeps_rewrite_as_default(tmp_path):
    """A blank action rewrites the fact. clone copies it onto a dimension."""
    path = tmp_path / "financial-facts-overrides.csv"
    path.write_text(
        "id,company_id,concept,statement,axis,member,label,form_type,"
        "from_period,to_period,to_concept,to_axis,to_member,to_member_label,"
        "to_weight,is_global,action\n"
        "1,5,us-gaap:Revenues,Income Statement,__EMPTY__,__EMPTY__,,,,"
        ",us-gaap:Revenues,,,,,False,\n"
        "2,2,us-gaap:RevenueNotFromContractWithCustomer,Income Statement,"
        "__EMPTY__,__EMPTY__,,,,,us-gaap:Revenues,"
        "us-gaap:StatementBusinessSegmentsAxis,"
        "goog:OtherRevenueHedgingGainLossMember,Hedging gains (losses),,"
        "False,clone\n",
        encoding="utf-8",
    )

    rows = parse_facts_rows(path)

    assert rows[0]["action"] == "rewrite"
    assert rows[0]["axis"] == ""
    assert rows[1]["action"] == "clone"
    assert rows[1]["to_member_label"] == "Hedging gains (losses)"
    assert rows[1]["to_concept"] == "us-gaap:Revenues"


def test_parse_facts_clone_onto_the_undimensioned_line(tmp_path):
    """``__EMPTY__`` targets are the line itself: Visa prints EPS by class only."""
    path = tmp_path / "financial-facts-overrides.csv"
    path.write_text(
        "id,company_id,concept,statement,axis,member,to_concept,to_axis,"
        "to_member,to_member_label,action\n"
        "1,11,us-gaap:EarningsPerShareDiluted,Income Statement,"
        "us-gaap:StatementClassOfStockAxis,us-gaap:CommonClassAMember,"
        "us-gaap:EarningsPerShareDiluted,__EMPTY__,__EMPTY__,__EMPTY__,clone\n",
        encoding="utf-8",
    )

    (row,) = parse_facts_rows(path)

    assert (row["to_axis"], row["to_member"], row["to_member_label"]) == ("", "", "")
    assert row["action"] == "clone"


def test_parse_facts_clone_requires_a_dimension(tmp_path):
    """A clone with no target axis would not show up on either cut."""
    path = tmp_path / "financial-facts-overrides.csv"
    path.write_text(
        "id,company_id,concept,statement,to_concept,action\n"
        "1,2,us-gaap:RevenueNotFromContractWithCustomer,Income Statement,"
        "us-gaap:Revenues,clone\n",
        encoding="utf-8",
    )

    with pytest.raises(SeedError, match="clone requires"):
        parse_facts_rows(path)


def test_parse_stock_splits_names_new_and_old_shares(tmp_path):
    path = tmp_path / "stock-split-overrides.csv"
    path.write_text(
        "id,company_id,effective_date,new_shares,old_shares,source_url,quote\n"
        "1,7,2015-07-14,7,1,https://ir.example.com/a.htm,a seven-for-one stock split\n"
    )
    (row,) = parse_stock_split_rows(path)
    assert (row["new_shares"], row["old_shares"]) == (7, 1)
    assert row["effective_date"].isoformat() == "2015-07-14"
    assert row["action"] == "pin"


def test_parse_stock_splits_reads_a_delete_with_its_reason(tmp_path):
    path = tmp_path / "stock-split-overrides.csv"
    path.write_text(
        "id,company_id,effective_date,new_shares,old_shares,action,source_url,quote\n"
        "1,5,2016-05-01,3,7,delete,,a release row read on two bases\n"
    )
    (row,) = parse_stock_split_rows(path)
    assert (row["action"], row["source_url"]) == ("delete", "")


def test_parse_stock_splits_requires_a_pins_source(tmp_path):
    path = tmp_path / "stock-split-overrides.csv"
    path.write_text(
        "id,company_id,effective_date,new_shares,old_shares,action,source_url,quote\n"
        "1,7,2015-07-14,7,1,pin,,a seven-for-one stock split\n"
    )
    with pytest.raises(SeedError, match="source_url"):
        parse_stock_split_rows(path)


def test_parse_stock_splits_rejects_a_ratio_that_changes_nothing(tmp_path):
    path = tmp_path / "stock-split-overrides.csv"
    path.write_text(
        "id,company_id,effective_date,new_shares,old_shares,source_url,quote\n"
        "1,7,2015-07-14,1,1,https://ir.example.com/a.htm,q\n"
    )
    with pytest.raises(SeedError):
        parse_stock_split_rows(path)


MANUAL_HEADER = (
    "id,company_id,ticker,as_of,metric,fiscal_year,fiscal_quarter,mean,low,high,"
    "analysts,currency,source,source_url,quote,note\n"
)
WSZ = "https://www.wallstreetzen.com/stocks/us/nasdaq/aapl/stock-forecast"


def _manual(tmp_path, body: str):
    path = tmp_path / "manual-estimates.csv"
    path.write_text(MANUAL_HEADER + body, encoding="utf-8")
    return seed_overrides.parse_manual_estimate_rows(path)


def test_parse_manual_estimates_reads_a_far_year_and_a_long_term_rate(tmp_path):
    year, rate = _manual(
        tmp_path,
        f"100001,1,aapl,2026-12-27,eps,2029,0,11.88,10.90,12.95,,USD,wallstreetzen,"
        f'{WSZ},"In 2029, Apple\'s EPS is forecast to hit $11.88",second: none\n'
        "100002,1,AAPL,2026-12-27,eps_growth_long_term,,,0.0856,,,,,finviz,"
        "https://finviz.com/quote.ashx?t=AAPL,EPS next 5Y 8.56%,\n",
    )
    assert (year["ticker"], year["fiscal_year"], year["fiscal_quarter"]) == (
        "AAPL",
        2029,
        0,
    )
    assert (year["mean"], year["low"], year["high"]) == (
        Decimal("11.88"),
        Decimal("10.90"),
        Decimal("12.95"),
    )
    assert year["as_of"].isoformat() == "2026-12-27" and year["note"] == "second: none"
    assert (rate["fiscal_year"], rate["fiscal_quarter"], rate["currency"]) == (
        None,
        None,
        None,
    )
    assert rate["mean"] == Decimal("0.0856")


@pytest.mark.parametrize(
    "row, message",
    [
        ("1,1,MSFT,2026-12-27,eps,2029,0,11.88,,,,USD,wsz,{url},q,", "ticker 'MSFT'"),
        ("1,1,AAPL,2099-01-01,eps,2099,0,11.88,,,,USD,wsz,{url},q,", "in the future"),
        ("1,1,AAPL,2026-12-27,ebitda,2029,0,1,,,,USD,wsz,{url},q,", "metric"),
        ("1,1,AAPL,2026-12-27,eps,2029,,11.88,,,,USD,wsz,{url},q,", "fiscal_quarter"),
        ("1,1,AAPL,2026-12-27,eps,2029,5,11.88,,,,USD,wsz,{url},q,", "1-4"),
        ("1,1,AAPL,2026-12-27,eps,2034,0,11.88,,,,USD,wsz,{url},q,", "at most 6"),
        ("1,1,AAPL,2026-12-27,eps,2029,0,11.88,,,,$,wsz,{url},q,", "currency"),
        ("1,1,AAPL,2026-12-27,eps,2029,0,11.88,12,13,,USD,wsz,{url},q,", "range"),
        ("1,1,AAPL,2026-12-27,eps,2029,0,11.88,,,0,USD,wsz,{url},q,", "analysts"),
        ("1,1,AAPL,2026-12-27,revenue,2029,0,-5,,,,USD,wsz,{url},q,", "positive"),
        (
            "1,1,AAPL,2026-12-27,eps_growth_long_term,,,8.56,,,,,finviz,{url},q,",
            "fraction",
        ),
        (
            "1,1,AAPL,2026-12-27,eps_growth_long_term,2029,0,0.08,,,,,finviz,{url},q,",
            "no fiscal period",
        ),
        ("1,1,AAPL,2026-12-27,eps,2029,0,11.88,,,,USD,Wall Street,{url},q,", "site"),
        ("1,1,AAPL,2026-12-27,eps,2029,0,11.88,,,,USD,wsz,www.x.com,q,", "web"),
        ("1,1,AAPL,2026-12-27,eps,2029,0,11.88,,,,USD,wsz,{url},,", "quote"),
    ],
)
def test_parse_manual_estimates_refuses_a_row_it_cannot_place_or_trace(
    tmp_path, row, message
):
    with pytest.raises(SeedError, match=message):
        _manual(tmp_path, row.format(url=WSZ) + "\n")


def test_a_manual_estimate_read_twice_and_an_id_outside_its_block_are_reported(
    tmp_path,
):
    rows = _manual(
        tmp_path,
        f"100001,1,AAPL,2026-12-27,eps,2029,0,11.88,,,,USD,wallstreetzen,{WSZ},q,\n"
        f"100002,1,AAPL,2026-12-27,eps,2029,0,11.90,,,,USD,wallstreetzen,{WSZ},q,\n"
        f"200003,1,AAPL,2026-12-27,eps,2029,0,11.88,,,,USD,finviz,{WSZ},q,\n",
    )
    errors = seed_overrides.validate({"manual_estimates": rows}, {0, 1})
    assert any("row 3: repeats the key of row 2" in e for e in errors)
    assert any("row 4: id 200003 is outside company 1's ids" in e for e in errors)


# --- Checks across rows -------------------------------------------------------

from filings.scripts import seed_overrides  # noqa: E402

CONCEPT_HEADER = (
    "company_id,concept,statement,normalized_label,is_abstract,is_global,"
    "abstract_concept,parent_concept,description,unit,weight\n"
)


def _concepts(tmp_path, body: str):
    path = tmp_path / "concept-normalization-overrides.csv"
    path.write_text(CONCEPT_HEADER + body, encoding="utf-8")
    return seed_overrides.parse_concept_rows(path)


def test_an_unquoted_comma_is_refused_in_every_csv(tmp_path):
    """It shifts every later column: the row loads with values in others."""
    with pytest.raises(SeedError, match="row 2: more fields than the header"):
        _concepts(
            tmp_path,
            "1,us-gaap:Revenues,Income Statement,Revenue,False,False,,,"
            "Revenue, as filed,usd,\n",
        )


def test_a_repeated_key_a_dangling_parent_and_a_global_flag_are_reported(tmp_path):
    rows = _concepts(
        tmp_path,
        "1,us-gaap:Revenues,Income Statement,Revenue,False,False,,,,usd,\n"
        "1,us-gaap:Revenues,Income Statement,Sales,False,False,,,,usd,\n"
        "1,us-gaap:CostOfRevenue,Income Statement,Cost,False,False,,"
        "us-gaap:GrossProfit,,usd,\n"
        "0,us-gaap:NetIncomeLoss,Income Statement,Net Income,False,False,,,,usd,\n",
    )
    errors = seed_overrides.validate({"concept": rows}, {0, 1})
    assert any("row 3: repeats the key of row 2" in e for e in errors)
    assert any(
        "row 4: parent_concept us-gaap:GrossProfit is no row" in e for e in errors
    )
    assert any("row 4: a row under parent_concept needs a weight" in e for e in errors)
    assert any("row 5: is_global must be True" in e for e in errors)


def test_a_company_not_pinned_in_company_ids_is_reported(tmp_path):
    rows = _concepts(
        tmp_path, "99,us-gaap:Revenues,Income Statement,Revenue,False,False,,,,usd,\n"
    )
    errors = seed_overrides.validate({"concept": rows}, {0, 1})
    assert errors == [
        "concept-normalization-overrides.csv row 2: company_id 99 is not in "
        "company-ids.csv; pin the company there first"
    ]


def test_a_mapping_to_a_kpi_the_catalog_lacks_is_reported():
    catalog = [{"company_id": 0, "kpi": "revenue", "_row": 2}]
    mappings = [
        {"id": 700001, "company_id": 7, "kpi": "revenue", "_row": 2},
        {"id": 700002, "company_id": 7, "kpi": "ignore", "_row": 3},
        {"id": 700003, "company_id": 7, "kpi": "subscribers", "_row": 4},
    ]
    errors = seed_overrides.validate(
        {"kpi_definitions": catalog, "kpi_mappings": mappings}, {0, 7}
    )
    assert errors == [
        "kpi-mappings.csv row 4: KPI 'subscribers' is not in kpi-definitions.csv "
        "for company 7 or 0"
    ]


def test_a_kpi_bound_to_a_line_the_statements_do_not_publish_is_reported():
    catalog = [
        {
            "company_id": 0,
            "kpi": "revenue",
            "statement": "Income Statement",
            "statement_label": "Revenue",
            "_row": 2,
        },
        {"company_id": 0, "kpi": "arr", "_row": 3},
        {
            "company_id": 0,
            "kpi": "ebit",
            "statement": "Income Statement",
            "statement_label": "Income Before Tax",
            "_row": 4,
        },
    ]
    errors = seed_overrides.validate({"kpi_definitions": catalog}, {0})
    assert len(errors) == 1
    assert errors[0].startswith(
        "kpi-definitions.csv row 4: the statements publish no line "
        "'Income Before Tax' on 'Income Statement'"
    )
    assert "Cash Flow Statement / Operating Cash Flow" in errors[0]


def test_an_ir_source_of_an_unknown_kind_is_reported(tmp_path):
    path = tmp_path / "ir-sources.csv"
    path.write_text(
        "company_id,kind,url,document_type,pattern,from_year,note\n"
        "1,q4,https://investor.example.com,,,,\n"
        "1,feed,https://investor.example.com,,,,\n"
        "#2,wayback,example.com/*,,,,commented out, with a comma\n",
        encoding="utf-8",
    )
    # The commented row's unquoted comma is no shifted column: it is skipped.
    errors = seed_overrides.ir_source_errors(path, {0, 1})
    assert len(errors) == 1 and "row 3: kind 'feed'" in errors[0]


def test_a_price_listing_names_a_ticker_of_its_company_and_says_priced(tmp_path):
    path = tmp_path / "price-listings.csv"
    path.write_text(
        "company_id,ticker,priced,ordinary_per_unit,note\n"
        "2,GOOG,true,,the class C shares\n"
        "2,AAPL,true,1,\n"
        "2,GOOGL,maybe,0,\n"
        "2,goog,false,five,\n"
        "#2,NOPE,true,,commented out, with a comma\n",
        encoding="utf-8",
    )
    errors = seed_overrides.price_listing_errors(path, {0, 1, 2})
    assert [e.removeprefix("price-listings.csv ") for e in errors] == [
        "row 3: ticker 'AAPL' is not one company-ids.csv lists for company 2",
        "row 4: priced 'maybe' is not true or false",
        "row 4: ordinary_per_unit '0' is not a positive number (blank is 1)",
        "row 5: ordinary_per_unit 'five' is not a positive number (blank is 1)",
        "row 5: ticker GOOG is listed twice",
    ]


def test_a_price_listing_file_has_the_listing_header(tmp_path):
    path = tmp_path / "price-listings.csv"
    path.write_text("company_id,ticker,priced,note\n2,GOOG,true,\n", encoding="utf-8")
    errors = seed_overrides.price_listing_errors(path, {0, 2})
    assert errors == [
        f"{tmp_path.name}/price-listings.csv: header is not "
        "company_id,ticker,priced,ordinary_per_unit,note"
    ]


def test_a_price_split_is_dated_sized_and_sourced(tmp_path):
    path = tmp_path / "price-splits.csv"
    path.write_text(
        "company_id,ticker,ex_date,new_shares,old_shares,source_url,quote,note\n"
        "20,ASML,2012-11-29,77,100,https://www.sec.gov/x.htm,a quote,\n"
        "20,ASML,29/11/2012,0,100,,a quote,\n"
        "20,ASML,2013-01-02,5,5,https://www.sec.gov/x.htm,,\n"
        "20,ASML,2012-11-29,77,100,https://www.sec.gov/x.htm,a quote,\n",
        encoding="utf-8",
    )
    errors = seed_overrides.price_split_errors(path, {0, 20})
    assert [e.removeprefix("price-splits.csv ") for e in errors] == [
        "row 3: ex_date '29/11/2012' is not a date (YYYY-MM-DD)",
        "row 3: new_shares '0' and old_shares '100' must be positive numbers",
        "row 3: source_url is blank; name the document",
        "row 4: 5 for 5 changes no share count",
        "row 4: quote is blank; name the document",
        "row 5: a second split of ASML on 2012-11-29",
    ]


def test_a_former_symbol_is_dated_another_symbol_explained_and_alone(tmp_path):
    path = tmp_path / "archive-symbols.csv"
    path.write_text(
        "company_id,ticker,symbol,from_date,to_date,note\n"
        "13,SPGI,MHP,,2013-05-01,McGraw-Hill\n"
        "13,SPGI,MHFI,2013-05-01,2016-04-27,overlaps MHP by a day\n"
        "13,SPGI,SPGI,,2010-01-01,its own symbol\n"
        "13,SPGI,M H,2017-01-01,,\n"
        "13,SPGI,MHQ,2018-01-01,2017-01-01,ends before it starts\n"
        "#13,SPGI,NOPE,,,commented out, with a comma\n",
        encoding="utf-8",
    )
    errors = seed_overrides.archive_symbol_errors(path, {0, 13})
    assert [e.removeprefix("archive-symbols.csv ") for e in errors] == [
        "row 3: MHFI's dates overlap MHP's for SPGI",
        "row 4: symbol SPGI is the ticker itself",
        "row 4: SPGI's dates overlap MHP's for SPGI",
        "row 5: symbol 'M H' is not a ticker symbol",
        "row 5: to_date '' is not a date (YYYY-MM-DD); a former symbol ended",
        "row 5: note is blank; say when the ticker changed",
        "row 6: from_date 2018-01-01 is after to_date 2017-01-01",
    ]


def test_the_capture_universe_asks_for_every_company_and_a_run_checks_its_own(
    tmp_path,
):
    path = tmp_path / "estimates-universe.csv"
    path.write_text(
        "symbol,cik,name,exchange,filer,tier,added_on,removed_on,note\n"
        "AAPL,320193,Apple,Nasdaq,10-K,large,2027-01-01,,\n"
        "KO,21344,Coca-Cola,NYSE,10-K,giant,2027-01-01,,\n",
        encoding="utf-8",
    )
    everyone = seed_overrides.estimates_universe_errors(path)
    assert any("tier 'giant'" in e for e in everyone)
    assert any("company 2's ticker GOOGL" in e for e in everyone)
    # A run on Apple and Alphabet reads only whether they are asked for.
    scoped = seed_overrides.estimates_universe_errors(path, scope=[1, 2])
    assert [e for e in scoped if "company 2's" in e] == scoped and scoped
    assert seed_overrides.estimates_universe_errors(path, scope=[1]) == []
    assert seed_overrides.estimates_universe_errors(tmp_path / "none.csv") == []


def test_the_repository_csvs_are_valid():
    """What CI runs: ``seed_overrides --validate-only``."""
    seed_overrides.check(list(seed_overrides.TABLE_CHOICES))


@pytest.mark.parametrize(
    "name, parse",
    [
        ("concept", seed_overrides.parse_concept_rows),
        ("dimension", seed_overrides.parse_dimension_rows),
        ("facts", seed_overrides.parse_facts_rows),
    ],
)
def test_an_export_parses_back_to_the_rows_of_the_repository_csv(tmp_path, name, parse):
    """What the admin API exports can replace the CSV and load the same rows."""
    rows = seed_overrides._db_rows(parse())
    exported = tmp_path / f"{name}.csv"
    exported.write_text(seed_overrides.format_csv(name, rows))

    again = seed_overrides._db_rows(parse(exported))

    def key(row):
        return sorted((k, repr(v)) for k, v in row.items())

    assert sorted(again, key=key) == sorted(rows, key=key)


def test_an_export_writes_tags_with_semicolons_and_empty_strings_as_the_sentinel():
    dimension = seed_overrides.format_csv(
        "dimension",
        [
            {
                "company_id": 1,
                "axis": "Product",
                "is_global": False,
                "normalized_axis_label": "Product",
                "tags": ["a, with comma", "b"],
            }
        ],
    )
    assert '"a, with comma;b"' in dimension
    facts = seed_overrides.format_csv(
        "facts",
        [
            {
                "id": 1,
                "company_id": 1,
                "concept": "c",
                "statement": "Income Statement",
                "axis": "",
                "member": None,
                "to_concept": "c",
                "to_weight": Decimal("-1.0000"),
                "is_global": False,
                "action": "rewrite",
            }
        ],
    )
    line = facts.splitlines()[1].split(",")
    header = seed_overrides.csv_header("facts")
    assert line[header.index("axis")] == "__EMPTY__"
    assert line[header.index("member")] == ""
    assert line[header.index("to_weight")] == "-1"
    assert line[header.index("action")] == ""


def test_the_load_hash_reads_one_weight_at_any_scale():
    """The admin API may store 1 where a load stored 1.0: no edit."""
    from collections import Counter

    assert seed_overrides.content_hash(
        Counter({(1, Decimal("1.0")): 1})
    ) == seed_overrides.content_hash(Counter({(1, Decimal("1.0000")): 1}))


MAPPINGS_HEADER = (
    "id,company_id,kpi,row_pattern,path_pattern,document_type,axis,member,scale,"
    "weight,from_period,to_period,column_kind,description,column_pattern\n"
)
DEFINITIONS_HEADER = (
    "company_id,kpi,label,category,unit,aggregation,check_prints,quote_pattern,"
    "description,from_year,to_year,statement,statement_label,display_order\n"
)


@pytest.fixture
def data_dir(tmp_path, monkeypatch):
    """A ``migrations/data`` with a global folder and two companies'."""
    from filings.core import override_files

    monkeypatch.setattr(override_files, "DATA_DIR", tmp_path)
    monkeypatch.setattr(override_files, "GLOBAL_DIR", tmp_path / "global")
    monkeypatch.setattr(override_files, "COMPANIES_DIR", tmp_path / "companies")
    monkeypatch.setattr(override_files, "first_tickers", lambda: {1: "AAA", 2: "BBB"})
    monkeypatch.setattr(seed_overrides, "read_company_ids", lambda: {0, 1, 2})
    monkeypatch.setattr(seed_overrides, "ir_source_errors", lambda **_: [])
    for folder in ("global", "companies/aaa", "companies/bbb"):
        (tmp_path / folder).mkdir(parents=True)
    (tmp_path / "global" / "kpi-definitions.csv").write_text(
        DEFINITIONS_HEADER + "0,revenue,Revenue,anchor,usd,flow,,,,,,,,\n"
    )
    return tmp_path


def _mappings(data_dir, folder, *rows):
    (data_dir / folder / "kpi-mappings.csv").write_text(
        MAPPINGS_HEADER + "".join(f"{r},,,,,,,,,,,\n" for r in rows)
    )


def test_each_company_folder_is_read_global_first(data_dir):
    _mappings(data_dir, "companies/bbb", "200001,2,revenue,net sales")
    _mappings(data_dir, "companies/aaa", "100001,1,revenue,revenue")
    _mappings(data_dir, "global", "1,0,revenue,total revenues")
    rows = seed_overrides.check(["kpi_mappings"])["kpi_mappings"]
    assert [r["id"] for r in rows] == [1, 100001, 200001]
    assert str(rows[1]["_row"]) == "companies/aaa/kpi-mappings.csv row 2"


def test_a_row_in_another_companys_folder_is_refused(data_dir):
    _mappings(data_dir, "companies/aaa", "200001,2,revenue,revenue")
    with pytest.raises(SeedError, match="in the folder of company 1"):
        seed_overrides.check(["kpi_mappings"])


def test_an_id_outside_the_companys_block_is_reported(data_dir):
    _mappings(data_dir, "companies/aaa", "7,1,revenue,revenue")
    with pytest.raises(SeedError, match="outside company 1's ids, 100000 to 199999"):
        seed_overrides.check(["kpi_mappings"])


def test_a_scoped_check_reads_only_its_companies_files(data_dir):
    """A run on one company never fails on another's half-made edit."""
    _mappings(data_dir, "companies/aaa", "100001,1,revenue,revenue")
    _mappings(data_dir, "companies/bbb", "200001,2,no_such_kpi,revenue")
    rows = seed_overrides.check(["kpi_mappings"], companies=[1])["kpi_mappings"]
    assert [r["company_id"] for r in rows] == [1]
    with pytest.raises(SeedError, match="no_such_kpi"):
        seed_overrides.check(["kpi_mappings"])


def test_a_file_whose_header_differs_is_refused(data_dir):
    _mappings(data_dir, "companies/aaa", "100001,1,revenue,revenue")
    (data_dir / "companies/bbb/kpi-mappings.csv").write_text(
        "company_id,id,kpi,row_pattern\n2,200001,revenue,revenue\n"
    )
    with pytest.raises(SeedError, match="companies/bbb/kpi-mappings.csv: header"):
        seed_overrides.check(["kpi_mappings"])


def test_a_folder_that_names_no_company_is_refused(data_dir):
    (data_dir / "companies" / "zzz").mkdir()
    with pytest.raises(SeedError, match="name no company.*zzz"):
        seed_overrides.check(["kpi_mappings"])


def test_ids_come_from_the_companys_own_block():
    from filings.core.override_files import id_block, next_id

    assert id_block(15) == range(1_500_000, 1_600_000)
    assert next_id(15, [1_500_041, 7, 2_100_003]) == 1_500_042
    assert next_id(21, [1_500_041]) == 2_100_000
    assert next_id(0, []) == 1


def test_a_scoped_check_ignores_another_companys_header_and_stray_folders(data_dir):
    """Only the files a load reads, and the global one, are compared, and
    a folder no company names yet (an onboarding under way) blocks only a
    whole load."""
    _mappings(data_dir, "companies/aaa", "100001,1,revenue,revenue")
    (data_dir / "companies/bbb/kpi-mappings.csv").write_text(
        "company_id,id,kpi,row_pattern\n2,200001,revenue,revenue\n"
    )
    (data_dir / "companies" / "zzz").mkdir()
    rows = seed_overrides.check(["kpi_mappings"], companies=[1])["kpi_mappings"]
    assert [r["company_id"] for r in rows] == [1]


def test_a_scoped_header_is_compared_with_the_global_file(data_dir):
    _mappings(data_dir, "global", "1,0,revenue,total revenues")
    (data_dir / "companies/aaa/kpi-mappings.csv").write_text(
        "company_id,id,kpi,row_pattern\n1,100001,revenue,revenue\n"
    )
    with pytest.raises(SeedError, match="companies/aaa/kpi-mappings.csv: header"):
        seed_overrides.check(["kpi_mappings"], companies=[1])


def test_a_broken_global_catalog_blocks_no_companys_load(data_dir):
    """A load of one company reads the global catalog to look its KPIs up,
    and does not check it: a half-made global edit is the global load's."""
    _mappings(data_dir, "companies/aaa", "100001,1,revenue,revenue")
    (data_dir / "global" / "kpi-definitions.csv").write_text(
        DEFINITIONS_HEADER
        + "0,revenue,Revenue,anchor,usd,flow,,,,,,,,\n"
        + "0,revenue,Revenue again,anchor,usd,flow,,,,,,,,\n"
    )
    seed_overrides.check(["kpi_mappings"], companies=[1])
    seed_overrides.check(["kpi_mappings", "kpi_definitions"], companies=[1])
    with pytest.raises(SeedError, match="repeats the key"):
        seed_overrides.check(["kpi_definitions"], companies=[0])


def test_a_company_id_not_pinned_is_refused(data_dir):
    with pytest.raises(SeedError, match="company id.s. 51 are not in"):
        seed_overrides.check(["kpi_mappings"], companies=[51])


RATIO_HEADER = (
    "company_id,input,alternative,source,statement,concept,weight,required,"
    "from_year,to_year,agrees_with,note\n"
)


def _ratio_sources(tmp_path, body: str):
    path = tmp_path / "ratio-input-sources.csv"
    path.write_text(RATIO_HEADER + body, encoding="utf-8")
    return seed_overrides.parse_ratio_input_source_rows(path)


def test_parse_ratio_input_sources_fills_the_defaults(tmp_path):
    rows = _ratio_sources(
        tmp_path,
        "0,revenue,1,line,,revenue,,,,,,\n"
        "0,gross_profit,2,input,,cost_of_revenue,-1,True,,,,\n"
        "7,inventory,,none,,,,,,,,Holds no inventory\n"
        "11,interest_expense,,statement,Income Statement,us-gaap:InterestExpense,-1,,,2011,,\n",
    )
    assert [(r["alternative"], r["weight"], r["required"]) for r in rows] == [
        (1, Decimal(1), False),
        (2, Decimal(-1), True),
        (1, Decimal(1), False),
        (1, Decimal(-1), False),
    ]
    assert rows[2]["concept"] is None and rows[2]["note"] == "Holds no inventory"
    assert (rows[3]["statement"], rows[3]["to_year"]) == ("Income Statement", 2011)


@pytest.mark.parametrize(
    "body, message",
    [
        ("0,revenue,1,table,,revenue,,,,,,\n", "source must be one of"),
        ("7,inventory,,none,,us-gaap:InventoryNet,,,,,,\n", "a none row names no"),
        ("0,revenue,1,line,,,,,,,,\n", "concept"),
        (
            "0,cash,1,statement,Balance sheet,us-gaap:Cash,,,,,,\n",
            "statement must be one of",
        ),
        (
            "0,revenue,1,line,Income Statement,revenue,,,,,,\n",
            "only a statement or tagged row names a statement",
        ),
        (
            "0,long_term_debt,1,tagged,,tagged_long_term_debt_current,,,,,,\n",
            "statement must be one of",
        ),
        ("0,revenue,0,line,,revenue,,,,,,\n", "alternative counts from 1"),
        ("0,revenue,1,line,,revenue,,,2020,2019,,\n", "from_year is after to_year"),
        ("0,revenue,1,line,,revenue,,maybe,,,,\n", "required"),
    ],
)
def test_parse_ratio_input_sources_refuses_a_malformed_row(tmp_path, body, message):
    with pytest.raises(SeedError, match=message):
        _ratio_sources(tmp_path, body)


def test_an_alternative_marked_approximate_and_a_none_row_that_cannot_be(tmp_path):
    path = tmp_path / "ratio-input-sources.csv"
    header = (
        "company_id,input,alternative,source,statement,concept,weight,required,"
        "from_year,to_year,agrees_with,approximate,note\n"
    )
    path.write_text(
        header
        + "15,intangibles,4,kpi,,tagged_indefinite_lived_intangibles,,True,,,,True,"
        "Indefinite-lived alone\n" + "15,intangibles,1,statement,Balance Sheet,"
        "us-gaap:IntangibleAssetsNetExcludingGoodwill,,,,,,,\n",
        encoding="utf-8",
    )
    rows = seed_overrides.parse_ratio_input_source_rows(path)
    assert [(r["alternative"], r["approximate"]) for r in rows] == [
        (4, True),
        (1, False),
    ]
    path.write_text(header + "7,inventory,,none,,,,,,,,True,Holds no inventory\n")
    with pytest.raises(SeedError, match="a none row is not approximate"):
        seed_overrides.parse_ratio_input_source_rows(path)


def test_ratio_input_rows_are_checked_against_the_catalogs_and_each_other(tmp_path):
    rows = _ratio_sources(
        tmp_path,
        "0,revenue,1,line,,revenue,,,,,,\n"
        "0,ebitda,1,line,,operating_income,,,,,,\n"
        "0,net_income,1,line,,net_profit,,,,,,\n"
        "0,gross_profit,1,input,,gross_margin,,,,,,\n"
        "0,inventory,,none,,,,,,,,\n"
        "7,research_development,,none,,,,,,,,\n"
        "7,research_development,1,statement,Income Statement,us-gaap:ResearchAndDevelopmentExpense,,,,,,\n"
        "0,employees,1,kpi,,headcount,,,,,,\n"
        "7,equity,1,input,,equity_incl_nci,,,,,,\n"
        "7,equity_incl_nci,1,input,,equity,,,,,,\n",
    )
    catalog = [{"company_id": 0, "kpi": "employees", "_row": 2}]
    errors = seed_overrides.validate(
        {"ratio_input_sources": rows, "kpi_definitions": catalog}, {0, 7}
    )
    messages = [e.removeprefix("ratio-input-sources.csv ") for e in errors]
    assert (
        "row 3: input 'ebitda' is not in the catalog (filings/ratios/catalog.py)"
        in messages
    )
    assert any(
        m.startswith("row 4: the statements publish no line 'net_profit'")
        for m in messages
    )
    assert "row 5: reads input 'gross_margin', which no catalog has" in messages
    assert "row 6: a none row is a company's, never global" in messages
    assert any(
        m.startswith(
            "row 7: company 7 marks 'research_development' none and reads it too"
        )
        for m in messages
    )
    assert any(
        "company 7: ratio inputs read each other round a cycle" in m for m in errors
    )
    assert any(
        m.startswith("row 9: KPI 'headcount' is not in kpi-definitions.csv")
        for m in messages
    )
    assert len(errors) == 7


def test_a_tagged_row_names_its_statement_and_an_alternative_what_it_agrees_with(
    tmp_path,
):
    rows = _ratio_sources(
        tmp_path,
        "0,long_term_debt,1,tagged,Balance Sheet,tagged_long_term_debt_current,,,,,"
        "debt_principal_net,\n",
    )
    assert (rows[0]["source"], rows[0]["statement"], rows[0]["agrees_with"]) == (
        "tagged",
        "Balance Sheet",
        "debt_principal_net",
    )


def test_ratio_input_rows_that_agree_and_none_rows_are_checked(tmp_path):
    rows = _ratio_sources(
        tmp_path,
        # An input agreed with that no catalog has.
        "0,long_term_debt,1,statement,Balance Sheet,us-gaap:LongTermDebt,,,,,"
        "debt_maturities,\n"
        # One alternative, two rows: one agrees, the other names nothing.
        "0,short_term_debt,1,statement,Balance Sheet,us-gaap:CommercialPaper,,,,,"
        "debt_principal_net,\n"
        "0,short_term_debt,1,statement,Balance Sheet,us-gaap:ShortTermBorrowings,,,,,,\n"
        # A none row agrees with nothing.
        "7,finance_lease_liabilities,,none,,,,,,,debt_principal_net,\n"
        # A none row bounded by years sits beside the global rows and the
        # company's own reads: it drops the input in those years only.
        "0,debt_fair_value,1,kpi,,tagged_debt_fair_value,,,,,,\n"
        "7,debt_fair_value,,none,,,,,2011,2012,,Its notes tag interest in the table\n"
        "7,debt_fair_value,1,kpi,,tagged_debt_fair_value,,,,,,\n",
    )
    catalog = [{"company_id": 0, "kpi": "tagged_debt_fair_value", "_row": 2}]
    errors = seed_overrides.validate(
        {"ratio_input_sources": rows, "kpi_definitions": catalog}, {0, 7}
    )
    messages = [e.removeprefix("ratio-input-sources.csv ") for e in errors]
    assert (
        "row 2: agrees with input 'debt_maturities', which no catalog has" in messages
    )
    assert any(
        m.startswith(
            "row 3: company 0's 'short_term_debt' alternative 1 names agrees_with "
            "on some rows and not others"
        )
        for m in messages
    )
    assert "row 5: a none row agrees with nothing" in messages
    assert len(errors) == 3


def test_a_ratio_input_row_repeated_on_its_key_is_reported(tmp_path):
    rows = _ratio_sources(
        tmp_path,
        "0,cash,1,statement,Balance Sheet,us-gaap:CashAndCashEquivalentsAtCarryingValue,,,,,,\n"
        "0,cash,1,statement,Balance Sheet,us-gaap:CashAndCashEquivalentsAtCarryingValue,,,,,,\n"
        "0,cash,1,statement,Balance Sheet,us-gaap:CashAndCashEquivalentsAtCarryingValue,,,2020,,,\n",
    )
    errors = seed_overrides.validate({"ratio_input_sources": rows}, {0})
    assert len(errors) == 1 and "row 3: repeats the key of row 2" in errors[0]


def test_the_graph_s_entities_aliases_and_activities_are_checked(tmp_path):
    from filings.scripts.seed_overrides import (
        parse_activity_rows,
        parse_entity_alias_rows,
        parse_entity_rows,
        validate,
    )

    entities = tmp_path / "entities.csv"
    entities.write_text(
        "company_id,key,name,kind,country,lei,note\n"
        "0,huawei,Huawei Technologies Co. Ltd.,company,CN,,private\n",
        encoding="utf-8",
    )
    aliases = tmp_path / "entity-aliases.csv"
    aliases.write_text(
        "company_id,name,entity,from_year,to_year,note\n"
        "0,Disney,cik:1744489,,,\n"
        "8,Huawei,huawei,2019,,\n"
        "0,Start-ups,none,,,no company\n"
        "0,Foxconn,foxconn,,,\n",
        encoding="utf-8",
    )
    activities = tmp_path / "activities.csv"
    activities.write_text(
        "company_id,key,name,parent,description,pattern,naics\n"
        "0,semiconductors,Semiconductors,,Chips,chips?,334413\n"
        "0,foundry,Foundry,semiconductors,Making chips,foundry,\n"
        "0,equipment,Equipment,tools,Machines,lithograph,333242\n",
        encoding="utf-8",
    )
    parsed = {
        "entities": parse_entity_rows(entities),
        "entity_aliases": parse_entity_alias_rows(aliases),
        "activities": parse_activity_rows(activities),
    }
    assert parsed["entity_aliases"][0]["from_year"] == 0
    assert parsed["entity_aliases"][1]["from_year"] == 2019
    errors = validate(parsed, {0, 8})
    assert any("'foxconn' is not a key of entities.csv" in e for e in errors)
    assert any("parent 'tools' is not an activity" in e for e in errors)
    assert len(errors) == 2


def test_a_company_s_aliases_are_checked_against_the_global_entities(data_dir):
    """entities.csv holds global rows only, so a load of some companies
    reads it as lookup data for their aliases' entities."""
    (data_dir / "global" / "entities.csv").write_text(
        "company_id,key,name,kind,country,lei,note\n"
        "0,huawei,Huawei Technologies Co. Ltd.,company,CN,,private\n"
    )
    header = "company_id,name,entity,member,from_year,to_year,note\n"
    (data_dir / "global" / "entity-aliases.csv").write_text(header)
    aliases = data_dir / "companies" / "aaa" / "entity-aliases.csv"
    aliases.write_text(header + "1,Huawei,huawei,,,,\n")
    tables = ["entities", "entity_aliases"]
    rows = seed_overrides.check(tables, companies=[1])["entity_aliases"]
    assert [r["entity"] for r in rows] == ["huawei"]
    assert seed_overrides.check(["entity_aliases"])["entity_aliases"][0]["entity"] == (
        "huawei"
    )
    aliases.write_text(header + "1,Foxconn,foxconn,,,,\n")
    for scope in ([1], None):
        with pytest.raises(SeedError, match="'foxconn' is not a key of entities.csv"):
            seed_overrides.check(tables, companies=scope)
        with pytest.raises(SeedError, match="'foxconn' is not a key of entities.csv"):
            seed_overrides.check(["entity_aliases"], companies=scope)


def test_an_entity_and_an_activity_are_global_and_well_formed(tmp_path):
    from filings.scripts.seed_overrides import parse_activity_rows, parse_entity_rows

    path = tmp_path / "entities.csv"
    path.write_text(
        "company_id,key,name,kind,country,lei,note\n8,huawei,Huawei,company,,,\n",
        encoding="utf-8",
    )
    with pytest.raises(SeedError, match="global rows only"):
        parse_entity_rows(path)
    path.write_text(
        "company_id,key,name,kind,country,lei,note\n0,Huawei,Huawei,company,,,\n",
        encoding="utf-8",
    )
    with pytest.raises(SeedError, match="lower case"):
        parse_entity_rows(path)
    path.write_text(
        "company_id,key,name,kind,country,lei,note\n0,huawei,Huawei,company,,12345,\n",
        encoding="utf-8",
    )
    with pytest.raises(SeedError, match="no LEI"):
        parse_entity_rows(path)
    path = tmp_path / "activities.csv"
    path.write_text(
        "company_id,key,name,parent,description,pattern,naics\n0,chips,Chips,,Chips,(chips,\n",
        encoding="utf-8",
    )
    with pytest.raises(SeedError, match="does not compile"):
        parse_activity_rows(path)


def test_an_alias_to_a_line_names_a_filer_s_number(tmp_path):
    from filings.scripts.seed_overrides import parse_entity_alias_rows

    path = tmp_path / "entity-aliases.csv"
    path.write_text(
        "company_id,name,entity,member,from_year,to_year,note\n"
        "17,Sam's Club,cik:104169,Sam's Club,,,Walmart's segment\n"
        "0,Disney,cik:1744489,,,,\n",
        encoding="utf-8",
    )
    rows = parse_entity_alias_rows(path)
    assert [(r["entity"], r["member"]) for r in rows] == [
        ("cik:104169", "Sam's Club"),
        ("cik:1744489", ""),
    ]
    path.write_text(
        "company_id,name,entity,member,from_year,to_year,note\n"
        "17,Sam's Club,huawei,Sam's Club,,,\n",
        encoding="utf-8",
    )
    with pytest.raises(SeedError, match="member is a line of an onboarded company"):
        parse_entity_alias_rows(path)
