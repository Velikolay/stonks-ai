from datetime import date
from decimal import Decimal

from filings.documents import xbrl_instance

RPO = "us-gaap:RevenueRemainingPerformanceObligation"
TIMING = "us-gaap:RevenueRemainingPerformanceObligationExpectedTimingOfSatisfactionStartDateAxis"

# Amazon's 10-Q for the third quarter of 2026, cut down: the total tagged
# only on the timing axis, a customer's share on two axes, a segment's
# revenue, a nil, two cover facts (the share count by class, kept, and the
# public float, not) and a repeat.
INSTANCE = b"""<?xml version="1.0" encoding="utf-8"?>
<xbrli:xbrl xmlns:xbrli="http://www.xbrl.org/2003/instance"
  xmlns:xbrldi="http://xbrl.org/2006/xbrldi"
  xmlns:iso4217="http://www.xbrl.org/2003/iso4217"
  xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
  xmlns:gaap="http://fasb.org/us-gaap/2026"
  xmlns:srt="http://fasb.org/srt/2026"
  xmlns:dei="http://xbrl.sec.gov/dei/2026"
  xmlns:amzn="http://www.amazon.com/20260930">
  <xbrli:context id="total">
    <xbrli:entity><xbrli:identifier scheme="http://www.sec.gov/CIK">0001018724</xbrli:identifier>
      <xbrli:segment>
        <xbrldi:typedMember dimension="gaap:RevenueRemainingPerformanceObligationExpectedTimingOfSatisfactionStartDateAxis"><gaap:x>2026-10-01</gaap:x></xbrldi:typedMember>
      </xbrli:segment></xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <xbrli:context id="later">
    <xbrli:entity><xbrli:identifier scheme="http://www.sec.gov/CIK">0001018724</xbrli:identifier>
      <xbrli:segment>
        <xbrldi:typedMember dimension="gaap:RevenueRemainingPerformanceObligationExpectedTimingOfSatisfactionStartDateAxis"><gaap:x>2027-10-01</gaap:x></xbrldi:typedMember>
      </xbrli:segment></xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <xbrli:context id="openai">
    <xbrli:entity><xbrli:identifier scheme="http://www.sec.gov/CIK">0001018724</xbrli:identifier>
      <xbrli:segment>
        <xbrldi:explicitMember dimension="srt:MajorCustomersAxis">amzn:OpenAIGroupPBCMember</xbrldi:explicitMember>
        <xbrldi:typedMember dimension="gaap:RevenueRemainingPerformanceObligationExpectedTimingOfSatisfactionStartDateAxis"><gaap:x>2026-10-01</gaap:x></xbrldi:typedMember>
      </xbrli:segment></xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <xbrli:context id="aws">
    <xbrli:entity><xbrli:identifier scheme="http://www.sec.gov/CIK">0001018724</xbrli:identifier>
      <xbrli:segment>
        <xbrldi:explicitMember dimension="gaap:StatementBusinessSegmentsAxis">amzn:AmazonWebServicesSegmentMember</xbrldi:explicitMember>
      </xbrli:segment></xbrli:entity>
    <xbrli:period><xbrli:startDate>2026-07-01</xbrli:startDate><xbrli:endDate>2026-09-30</xbrli:endDate></xbrli:period>
  </xbrli:context>
  <xbrli:context id="classA">
    <xbrli:entity><xbrli:identifier scheme="http://www.sec.gov/CIK">0001018724</xbrli:identifier>
      <xbrli:segment>
        <xbrldi:explicitMember dimension="gaap:StatementClassOfStockAxis">gaap:CommonClassAMember</xbrldi:explicitMember>
      </xbrli:segment></xbrli:entity>
    <xbrli:period><xbrli:instant>2026-10-21</xbrli:instant></xbrli:period>
  </xbrli:context>
  <xbrli:context id="plain">
    <xbrli:entity><xbrli:identifier scheme="http://www.sec.gov/CIK">0001018724</xbrli:identifier></xbrli:entity>
    <xbrli:period><xbrli:instant>2026-09-30</xbrli:instant></xbrli:period>
  </xbrli:context>
  <xbrli:unit id="usd"><xbrli:measure>iso4217:USD</xbrli:measure></xbrli:unit>
  <xbrli:unit id="eur"><xbrli:measure>iso4217:EUR</xbrli:measure></xbrli:unit>
  <xbrli:unit id="shares"><xbrli:measure>xbrli:shares</xbrli:measure></xbrli:unit>
  <gaap:RevenueRemainingPerformanceObligation contextRef="total" unitRef="usd" decimals="-9">578000000000</gaap:RevenueRemainingPerformanceObligation>
  <gaap:RevenueRemainingPerformanceObligation contextRef="total" unitRef="usd" decimals="-9">578000000000</gaap:RevenueRemainingPerformanceObligation>
  <gaap:RevenueRemainingPerformanceObligation contextRef="later" unitRef="usd" decimals="-9">480000000000</gaap:RevenueRemainingPerformanceObligation>
  <gaap:RevenueRemainingPerformanceObligation contextRef="openai" unitRef="usd" decimals="-8">38000000000.0</gaap:RevenueRemainingPerformanceObligation>
  <gaap:Revenues contextRef="aws" unitRef="usd" decimals="-6">45984000000</gaap:Revenues>
  <gaap:Revenues contextRef="aws" unitRef="eur" decimals="-6">40000000000</gaap:Revenues>
  <gaap:Revenues contextRef="plain" unitRef="usd" decimals="-6">180000000000</gaap:Revenues>
  <gaap:OtherAssets contextRef="aws" unitRef="usd" xsi:nil="true"/>
  <dei:EntityPublicFloat contextRef="aws" unitRef="usd">1</dei:EntityPublicFloat>
  <dei:EntityCommonStockSharesOutstanding contextRef="classA" unitRef="shares">5888000000</dei:EntityCommonStockSharesOutstanding>
</xbrli:xbrl>
"""


def _by_label():
    found = xbrl_instance.facts(INSTANCE)
    payload = xbrl_instance.FilingDimensions(
        url="https://www.sec.gov/x_htm.xml",
        accession="0001018724-26-000040",
        form="10-Q",
        filed=date(2026, 10, 30),
        facts=found,
    ).to_bytes()
    return {c.row_label: c for c in xbrl_instance.cells(payload)}


def test_a_timing_axis_from_the_next_day_is_the_whole_amount():
    cells = _by_label()
    total = cells[RPO]
    assert total.value == Decimal(578000000000)
    assert total.period_end == date(2026, 9, 30) and total.period_months == 0


def test_a_later_start_date_stays_a_cut():
    cells = _by_label()
    assert cells[f"{RPO} [{TIMING}=2027-10-01]"].value == Decimal(480000000000)


def test_other_dimensions_stay_in_the_label_in_order():
    cells = _by_label()
    openai = cells[f"{RPO} [srt:MajorCustomersAxis=amzn:OpenAIGroupPBCMember]"]
    assert openai.value == Decimal(38000000000)
    aws = cells[
        "us-gaap:Revenues [us-gaap:StatementBusinessSegmentsAxis=amzn:AmazonWebServicesSegmentMember]"
    ]
    assert aws.period_months == 3 and aws.unit == "currency"


def test_undimensioned_nil_cover_and_other_units_are_left_to_the_company_facts():
    cells = _by_label()
    assert "us-gaap:Revenues" not in cells
    assert not [label for label in cells if "OtherAssets" in label or "Float" in label]
    assert len([c for c in cells.values() if "Revenues" in c.row_label]) == 1


def test_the_covers_share_count_by_class_is_kept():
    """Alphabet's cover tags its shares outstanding per class, on the day
    the count was taken, which a market value multiplies by the price."""
    count = _by_label()[
        "dei:EntityCommonStockSharesOutstanding "
        "[us-gaap:StatementClassOfStockAxis=us-gaap:CommonClassAMember]"
    ]
    assert (count.value, count.unit, count.period_months) == (5888000000, "count", 0)
    assert count.period_end == date(2026, 10, 21)


def test_a_stored_instance_records_the_version_it_was_read_by():
    data = xbrl_instance.FilingDimensions(
        url="u", accession="a", form="10-Q", filed=date(2026, 10, 30)
    ).to_bytes()
    assert xbrl_instance.stored_version(data) == xbrl_instance.VERSION
    assert xbrl_instance.stored_version(b'{"source": "instance", "facts": []}') == 1


def test_a_repeated_fact_is_kept_once():
    found = xbrl_instance.dimensioned(xbrl_instance.facts(INSTANCE))
    assert sum(f["concept"] == RPO and "dims" not in f for f in found) == 1


def test_the_instance_is_edgars_extract_else_the_one_own_xml():
    assert (
        xbrl_instance.instance_name(
            [
                "amzn-20260930.htm",
                "amzn-20260930_htm.xml",
                "amzn-20260930_cal.xml",
                "R1.htm",
            ]
        )
        == "amzn-20260930_htm.xml"
    )
    assert (
        xbrl_instance.instance_name(
            ["rtx-20101231.xml", "rtx-20101231_lab.xml", "R2.xml", "FilingSummary.xml"]
        )
        == "rtx-20101231.xml"
    )
    # Amazon's 10-Q for the second quarter of 2009.
    assert (
        xbrl_instance.instance_name(
            [
                "amzn-20090630.xml",
                "amzn-20090630.xsd",
                "amzn-20090630_cal.xml",
                "defnref.xml",
                "FilingSummary.xml",
                "R1.xml",
            ]
        )
        == "amzn-20090630.xml"
    )
    assert xbrl_instance.instance_name(["a.xml", "b.xml"]) is None


def test_a_next_day_timing_axis_beside_a_tagged_total_is_a_part():
    # Uber's 10-Qs tag the total and, from the next day, the part due within
    # twelve months.
    uber = INSTANCE.replace(
        b'<gaap:Revenues contextRef="plain"',
        b'<gaap:RevenueRemainingPerformanceObligation contextRef="plain" unitRef="usd" '
        b'decimals="-6">900000000000</gaap:RevenueRemainingPerformanceObligation>\n'
        b'  <gaap:Revenues contextRef="plain"',
    )
    found = xbrl_instance.dimensioned(xbrl_instance.facts(uber))
    parts = [
        f
        for f in found
        if f["concept"] == RPO and f.get("dims") == {TIMING: "2026-10-01"}
    ]
    assert [f["val"] for f in parts] == [578000000000]
    assert not [f for f in found if f["concept"] == RPO and "dims" not in f]


def test_a_share_on_the_next_day_timing_axis_stays_a_cut():
    # Apple's 10-Qs tag the share of the obligations due within a window on
    # the next day's start date; a share is never the whole.
    share = INSTANCE.replace(
        b'<gaap:Revenues contextRef="plain"',
        b'<xbrli:unit id="pure"><xbrli:measure>xbrli:pure</xbrli:measure></xbrli:unit>\n'
        b'  <gaap:RevenueRemainingPerformanceObligationPercentage contextRef="total" '
        b'unitRef="pure" decimals="2">0.67</gaap:RevenueRemainingPerformanceObligationPercentage>\n'
        b'  <gaap:Revenues contextRef="plain"',
    )
    found = xbrl_instance.dimensioned(xbrl_instance.facts(share))
    pct = [f for f in found if f["concept"].endswith("ObligationPercentage")]
    assert [f.get("dims") for f in pct] == [{TIMING: "2026-10-01"}]
