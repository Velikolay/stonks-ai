"""The split stages: the statements read the filings alone, the KPI charts
every source."""

from datetime import date
from decimal import Decimal as D

from filings.core import schemas
from filings.refresh.stages import splits
from filings.splits import stages as split_stages

from .builders import company

EPS = "us-gaap:EarningsPerShareDiluted"
SHARES = "us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding"

#: Apple's fiscal 2014: the 7-for-1 split fell between its second and third
#: quarter 10-Qs.
FILINGS = [
    {"id": 1, "form_type": "10-Q", "filing_date": "2013-07-24", "public_url": "f1"},
    {"id": 2, "form_type": "10-Q", "filing_date": "2014-04-24", "public_url": "f2"},
    {"id": 3, "form_type": "10-Q", "filing_date": "2014-07-23", "public_url": "f3"},
]


def _fact(id, filing_id, concept, value, comparative=None, period_end="2014-06-28"):
    return {
        "id": id,
        "filing_id": filing_id,
        "concept": concept,
        "value": D(value),
        "comparative_value": D(comparative) if comparative is not None else None,
        "period_end": period_end,
        "comparative_period_end": "2013-06-29" if comparative is not None else None,
        "period": "Q",
    }


FACTS = [
    _fact(1, 1, EPS, "7.47", period_end="2013-06-29"),
    _fact(2, 1, SHARES, "943000000", period_end="2013-06-29"),
    _fact(3, 3, EPS, "1.28", comparative="1.07"),
    _fact(4, 3, SHARES, "6012000000", comparative="6601000000"),
]

#: A sentence of a 2016 release about a split no filing shows.
MENTION = {
    "id": 1,
    "document_id": 10,
    "new_shares": 3,
    "old_shares": 1,
    "effective_date": "2016-05-02",
    "quote": "a three-for-one stock split effective May 2, 2016",
}
DOCUMENTS = [
    {
        "id": 10,
        "url": "d10",
        "published_date": "2016-07-26",
        "document_type": "release",
    }
]


def test_filing_splits_read_the_filings_and_the_overrides_alone():
    data = company(
        filings=FILINGS,
        financial_facts=FACTS,
        source_documents=DOCUMENTS,
        document_split_mentions=[MENTION],
        stock_split_overrides=[
            {
                "id": 1,
                "effective_date": "2014-06-09",
                "new_shares": 7,
                "old_shares": 1,
                "action": "pin",
                "source_url": "8-k",
                "quote": "six additional shares for every share held",
            }
        ],
    )
    out = splits.run_filing_splits(data)
    assert out.select(
        "effective_date", "new_shares", "after_date", "by_date", "sources"
    ).rows() == [
        (
            date(2014, 6, 9),
            7,
            date(2013, 7, 24),
            date(2014, 7, 23),
            "filings+override:pin",
        )
    ]
    assert out["is_applied"].to_list() == [True]
    assert out["evidence_url"].to_list() == ["f3"]

    data.put(schemas.FILING_SPLITS, out)
    data.put(schemas.DOCUMENT_SPLITS, split_stages.run_document_splits(data))
    every = split_stages.run_stock_splits(data)
    # The documents' split after the first filing is listed, never applied.
    assert every.select("effective_date", "is_applied", "conflict").rows() == [
        (date(2014, 6, 9), True, ""),
        (date(2016, 5, 2), False, "documents show it, the filings do not"),
    ]


def test_the_filings_own_documents_are_no_release():
    """EDGAR's company facts of a 10-Q and its MD&A carry the filing's own
    EPS: read as releases they would confirm the filings with themselves."""
    cell = {
        "document_id": 20,
        "row_label": "us-gaap:EarningsPerShareDiluted",
        "row_path": "",
        "column_header": "",
        "column_kind": "period",
        "unit": "per_share",
        "period_end": "2013-06-29",
        "period_months": 3,
        "scale": D(1),
    }
    data = company(
        source_documents=[
            {
                "id": 20,
                "url": "x",
                "published_date": "2013-07-24",
                "document_type": "xbrl",
            },
            {
                "id": 21,
                "url": "y",
                "published_date": "2014-07-23",
                "document_type": "xbrl",
            },
        ],
        document_cells=[
            {**cell, "id": 1, "value": D("7.47")},
            {**cell, "id": 2, "document_id": 21, "value": D("1.07")},
        ],
    )
    assert split_stages.run_document_splits(data).is_empty()
