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
