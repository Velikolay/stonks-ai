"""Tests for finding stock splits in each source and merging them."""

from datetime import date
from decimal import Decimal
from fractions import Fraction

from filings.splits.evidence import from_documents, from_filings
from filings.splits.releases import release_concept
from filings.splits.reprints import (
    Print,
    Proposal,
    Reprint,
    detect,
    is_eps_concept,
    is_split_concept,
    quote,
    split_ratio,
    without_summed_per_share,
)
from filings.splits.resolve import (
    ANNOUNCED,
    DELETES_NOTHING,
    DOCUMENTS_ONLY,
    FILINGS_UNCONFIRMED,
    PIN_OUTSIDE,
    PIN_UNSUPPORTED,
    Override,
    resolve,
)
from filings.splits.text import Mention, split_sentences

EPS = "us-gaap:EarningsPerShareDiluted"
SHARES = "us-gaap:WeightedAverageNumberOfDilutedSharesOutstanding"
CLASS_AXIS = "us-gaap:StatementClassOfStockAxis"

_FILED = {
    1: date(2013, 10, 30),  # 10-K, old count
    2: date(2014, 4, 24),  # 10-Q, old count
    3: date(2014, 7, 23),  # 10-Q, after the split
    4: date(2014, 10, 27),  # 10-K, after the split
}


def _print(filing_id, value, concept=EPS, period_end=date(2013, 9, 28), **kw):
    fields = dict(
        company_id=1,
        filing_id=filing_id,
        filed=_FILED.get(filing_id, date(2015, 1, 1)),
        concept=concept,
        axis="",
        member="",
        period="YTD",
        period_end=period_end,
        value=Decimal(str(value)),
    )
    fields.update(kw)
    return Print(**fields)


def test_split_ratio_reads_a_reprint_on_the_new_count():
    """Apple's fiscal 2013 diluted EPS and shares, before and after 7-for-1."""
    assert split_ratio(_print(1, "39.75"), _print(4, "5.68")) == 7
    assert (
        split_ratio(
            _print(1, 931662000, concept=SHARES), _print(4, 6521634000, concept=SHARES)
        )
        == 7
    )


def test_split_ratio_reads_unchanged_reverse_and_fractional_ratios():
    assert split_ratio(_print(1, "5.68"), _print(4, "5.68")) == 1
    assert split_ratio(_print(1, "0.50"), _print(4, "5.00")) == Fraction(1, 10)
    assert split_ratio(_print(1, "3.00"), _print(4, "2.00")) == Fraction(3, 2)


def test_split_ratio_skips_an_amount_too_small_to_tell_ratios_apart():
    """Tesla's first-quarter 2020 EPS: 0.09, then 0.02 after a 5-for-1 split,
    is as near 4-for-1 and 9-for-2."""
    assert split_ratio(_print(1, "0.09"), _print(4, "0.02")) is None


def test_split_ratio_skips_a_restatement_off_any_ratio():
    assert split_ratio(_print(1, "5.68"), _print(4, "4.10")) is None
    assert split_ratio(_print(1, "5.68"), _print(4, "-5.68")) is None


def test_a_per_share_total_summed_from_its_classes_is_no_print():
    """edgartools gives Alphabet's 2017 EPS by class a total of 72.00."""
    classes = [
        _print(1, "18.00", axis=CLASS_AXIS, member=f"goog:Class{c}Member")
        for c in "ABC"
    ] + [_print(1, "18.00", axis=CLASS_AXIS, member="goog:ClassABMember")]
    total = _print(1, "72.00")
    assert total not in without_summed_per_share([*classes, total])
    own = _print(1, "18.00")
    assert own in without_summed_per_share([*classes, own])


def _apple_2014():
    q2 = date(2014, 3, 29)
    return [
        # The prior year, as the 10-K filed it and as next year's reprinted it.
        _print(1, "39.75"),
        _print(4, "5.68"),
        _print(1, 931662000, concept=SHARES),
        _print(4, 6521634000, concept=SHARES),
        # The second quarter, filed before the split and reprinted after it.
        _print(2, "11.62", period="Q", period_end=q2),
        _print(5, "1.66", period="Q", period_end=q2, filed=date(2015, 4, 28)),
        # The 10-Q filed before the split reprints the year-ago quarter as
        # filed, so it is on the old count too.
        _print(2, "10.09", period="Q", period_end=date(2013, 3, 30)),
        _print(
            9,
            "10.09",
            period="Q",
            period_end=date(2013, 3, 30),
            filed=date(2013, 4, 24),
        ),
        # The first 10-Q after the split prints its quarter, which a later
        # 10-Q reprints unchanged: it is on the new count.
        _print(3, "1.28", period="Q", period_end=date(2014, 6, 28)),
        _print(
            6, "1.28", period="Q", period_end=date(2014, 6, 28), filed=date(2015, 7, 22)
        ),
    ]


def test_detect_narrows_the_split_to_the_filings_around_it():
    (proposal,) = detect(_apple_2014())
    assert proposal.ratio == 7
    # The reprints alone place it between filings 2 and 4; filing 3, which a
    # new-count filing reprints unchanged, is the first on the new count.
    assert (proposal.old_filing_id, proposal.new_filing_id) == (2, 3)
    assert proposal.is_confirmed
    assert (proposal.old_filed, proposal.new_filed) == (
        date(2014, 4, 24),
        date(2014, 7, 23),
    )
    # No reprint at the ratio comes from filing 3, so the latest period's.
    assert quote(proposal) == (
        "EarningsPerShareDiluted for the quarter ended 2014-03-29: "
        "11.62 as filed on 2014-04-24, 1.66 as reprinted on 2015-04-28"
    )


def test_a_share_count_that_only_jumps_is_no_split():
    """Palantir's count nearly doubled with its 2021 listing; no filing
    reprinted an earlier period at that ratio."""
    prints = [
        _print(1, 979330067, concept=SHARES, period_end=date(2020, 12, 31)),
        _print(4, 1923617000, concept=SHARES, period_end=date(2021, 12, 31)),
        _print(4, 979330000, concept=SHARES, period_end=date(2020, 12, 31)),
    ]
    assert detect(prints) == []


def test_one_figure_in_one_period_is_unconfirmed():
    (proposal,) = detect([_print(1, "39.75"), _print(4, "5.68")])
    assert not proposal.is_confirmed


def test_a_count_two_filings_print_alike_contradicts_a_split_between_them():
    """Microsoft's April 2004 release restated fiscal 2003 for SFAS 123:
    EPS fell by about a quarter in two periods, its basic shares did not."""
    q3, ytd = date(2013, 6, 29), date(2013, 9, 28)
    prints = [
        _print(1, "0.40", period_end=q3),
        _print(4, "0.30", period_end=q3),
        _print(1, "0.74", period_end=ytd),
        _print(4, "0.55", period_end=ytd),
        _print(1, "10720", concept=SHARES, period_end=ytd),
        _print(4, "10720", concept=SHARES, period_end=ytd),
    ]
    (proposal,) = detect(prints)
    assert proposal.ratio == Fraction(4, 3)
    assert not proposal.is_confirmed
    (moved,) = detect(prints[:4])
    assert moved.is_confirmed


# --- Releases and text --------------------------------------------------------


def test_release_concept_reads_the_basis_from_the_column_too():
    """Apple's 2005 releases print EPS as reported and non-GAAP under one row."""
    assert release_concept(
        "Earnings per common share",
        "Diluted",
        "Three Months Ended | As Reported",
        "per_share",
    ) == ("release:EarningsPerShareDiluted", "")
    assert release_concept(
        "Earnings per common share",
        "Diluted",
        "Three Months Ended | (a) Non- GAAP",
        "per_share",
    ) == ("nongaap:EarningsPerShareDiluted", "")
    assert release_concept(
        "Earnings per common share before accounting change", "Basic", "", "per_share"
    ) == ("release:EarningsPerShareBasic", "before accounting")
    assert release_concept("Shares used in computing", "Diluted", "", "count") == (
        "release:WeightedAverageNumberOfDilutedSharesOutstanding",
        "",
    )
    assert release_concept("Net revenue", "Diluted", "", "currency") is None


def _first(text):
    (found,) = split_sentences(text)
    return found[:3]


def test_split_sentences_read_ratio_and_effective_date():
    assert _first(
        "Each Apple shareholder of record at the close of business on June 2, 2014 "
        "will receive six additional shares for every share held on the record date, "
        "and trading will begin on a split-adjusted basis on June 9, 2014."
    ) == (Fraction(7), date(2014, 6, 9), None)
    assert _first(
        "On July 15, 2022, the company executed a 20-for-one stock split with a "
        "record date of July 1, 2022."
    ) == (Fraction(20), date(2022, 7, 15), None)
    assert _first(
        "(C) Reflects a three-for-two stock split on September 10, 2007."
    ) == (
        Fraction(3, 2),
        date(2007, 9, 10),
        None,
    )


def test_split_sentences_skip_a_period_end_and_keep_the_month():
    """Microsoft's October 2003 release: the date is the quarter's end."""
    assert _first(
        "The three months ended September 30, 2002 results have been restated to "
        "reflect a two-for-one stock split in February 2003 and for SFAS 123."
    ) == (Fraction(2), None, (date(2003, 2, 1), date(2003, 2, 28)))


def test_split_sentences_need_the_word_split():
    assert (
        split_sentences("Xbox has outsold PlayStation 2 for two months in a row.") == []
    )


def _mention(effective=None, month=None, published=date(2005, 7, 29), ratio=2):
    return Mention(
        company_id=1,
        published=published,
        url="u",
        ratio=Fraction(ratio),
        effective=effective,
        month=month,
        quote="q",
    )


def _bracket(old, new, ratio=2):
    return Proposal(
        company_id=1,
        ratio=Fraction(ratio),
        old_filing_id=1,
        old_filed=old,
        new_filing_id=2,
        new_filed=new,
        evidence=[
            Reprint(
                _print(1, "2.00", filed=old),
                _print(2, "1.00", filed=new),
                Fraction(ratio),
            ),
            Reprint(
                _print(1, "4.00", filed=old, period_end=date(2004, 12, 31)),
                _print(2, "2.00", filed=new, period_end=date(2004, 12, 31)),
                Fraction(ratio),
            ),
        ],
    )


def _url(_id):
    return "u"


def _filings(old, new, ratio=2, confirmed=True):
    bracket = _bracket(old, new, ratio)
    if not confirmed:
        bracket.evidence = bracket.evidence[:1]
    return from_filings([bracket], _url)


def _documents(releases=(), mentions=()):
    return from_documents(list(releases), list(mentions), _url)


def test_resolve_takes_the_tighter_window_and_the_stated_date():
    """Walmart's split fell between its Q4 release and its 10-K; Moody's
    releases bracket theirs, and a sentence dates it."""
    (split,) = resolve(
        _filings(date(2023, 11, 30), date(2024, 3, 15)),
        _documents([_bracket(date(2024, 2, 20), date(2024, 5, 16))]),
        [],
    )
    assert (split.after, split.by) == (date(2024, 2, 20), date(2024, 3, 15))
    assert split.effective_date == date(2024, 2, 21)
    assert split.sources == "filings+releases"
    assert split.is_applied and split.conflict == ""

    (split,) = resolve(
        [],
        _documents(
            [_bracket(date(2005, 4, 27), date(2005, 7, 29))],
            [_mention(date(2005, 5, 18))],
        ),
        [],
        {1: date(2009, 7, 1)},
    )
    assert split.effective_date == date(2005, 5, 18)
    assert split.sources == "releases+text"
    assert split.is_applied


def test_resolve_keeps_an_announcement_date_out_of_the_split():
    """'On January 30, 2024, we announced ... a 3-for-1 forward split'."""
    announced = _mention(date(2024, 1, 30), published=date(2024, 2, 20), ratio=3)
    (split,) = resolve(
        _filings(date(2024, 2, 20), date(2024, 3, 15), ratio=3),
        _documents(mentions=[announced]),
        [],
    )
    assert split.sources == "filings+text"
    assert split.effective_date == date(2024, 2, 21)
    assert split.quote == "q"


def test_documents_alone_after_the_first_filing_are_a_conflict():
    """Tesla's 2016 releases printed one row on two bases: the filings would
    show a real split, so the documents alone are listed, not applied."""
    late = _documents([_bracket(date(2016, 8, 5), date(2016, 10, 26))])
    (split,) = resolve([], late, [], {1: date(2010, 8, 1)})
    assert not split.is_applied
    assert split.conflict == DOCUMENTS_ONLY
    early = _documents([_bracket(date(2005, 1, 12), date(2005, 4, 13))])
    (split,) = resolve([], early, [], {1: date(2009, 7, 1)})
    assert split.is_applied and split.conflict == ""


def test_a_dated_sentence_alone_is_a_split_but_history_is_not():
    """Microsoft's February 2003 split predates its first release stored; its
    1994 split, listed in a 2003 exhibit, is history."""
    recent = _mention(
        month=(date(2003, 2, 1), date(2003, 2, 28)), published=date(2003, 10, 23)
    )
    old = _mention(
        month=(date(1994, 5, 1), date(1994, 5, 31)), published=date(2003, 10, 23)
    )
    (split,) = resolve(
        [], _documents(mentions=[recent, old]), [], {1: date(2009, 1, 1)}
    )
    assert split.effective_date == date(2003, 2, 1)
    assert split.is_applied and split.allows(date(2003, 2, 14))


def test_a_split_announced_for_later_waits_for_the_reprints():
    sentence = _mention(date(2026, 3, 2), published=date(2026, 1, 28))
    (split,) = resolve([], _documents(mentions=[sentence]), [], {1: date(2009, 1, 1)})
    assert not split.is_applied
    assert split.conflict == ANNOUNCED


def test_documents_confirm_what_the_filings_show_once():
    """The statements do not apply one figure in one period; the documents'
    confirmation is listed so a pin can make them."""
    filings = _filings(date(2024, 2, 20), date(2024, 5, 1), confirmed=False)
    (alone,) = resolve(filings, [], [])
    assert not alone.is_applied and alone.conflict == FILINGS_UNCONFIRMED
    sentence = _mention(date(2024, 3, 1), published=date(2024, 3, 1))
    (both,) = resolve(filings, _documents(mentions=[sentence]), [])
    assert both.is_applied
    assert both.conflict == FILINGS_UNCONFIRMED


def _override(day, ratio=2, action="pin", id=1):
    return Override(
        id=id,
        company_id=1,
        effective_date=day,
        new_shares=Fraction(ratio).numerator,
        old_shares=Fraction(ratio).denominator,
        action=action,
        source_url="https://example.com/8-k.htm" if action == "pin" else "",
        quote="announced",
    )


def test_a_pin_dates_the_split_and_quotes_its_announcement():
    (split,) = resolve(
        _filings(date(2014, 4, 24), date(2014, 7, 23), ratio=7),
        [],
        [_override(date(2014, 6, 9), ratio=7)],
    )
    assert split.effective_date == date(2014, 6, 9)
    assert split.is_applied and split.conflict == ""
    assert split.sources == "filings+override:pin"
    assert (split.source_url, split.quote) == (
        "https://example.com/8-k.htm",
        "announced",
    )


def test_a_pin_outside_the_window_or_unsupported_is_listed():
    (outside,) = resolve(
        _filings(date(2014, 4, 24), date(2014, 7, 23), ratio=7),
        [],
        [_override(date(2014, 8, 1), ratio=7)],
    )
    assert outside.is_applied and outside.conflict == PIN_OUTSIDE
    (unsupported,) = resolve(
        [], [], [_override(date(2015, 3, 1))], {1: date(2010, 1, 1)}
    )
    assert unsupported.is_applied and unsupported.conflict == PIN_UNSUPPORTED
    (before_xbrl,) = resolve(
        [], [], [_override(date(2005, 3, 1))], {1: date(2010, 1, 1)}
    )
    assert before_xbrl.is_applied and before_xbrl.conflict == ""


def test_a_delete_vetoes_a_split_and_an_orphan_delete_is_listed():
    filings = _filings(date(2014, 4, 24), date(2014, 7, 23))
    (vetoed,) = resolve(filings, [], [_override(date(2014, 6, 1), action="delete")])
    assert not vetoed.is_applied and vetoed.conflict == ""
    orphan = [_override(date(2016, 6, 1), action="delete")]
    (_, listed) = resolve(filings, [], orphan)
    assert listed.conflict == DELETES_NOTHING and not listed.is_applied


# --- Reverse splits -----------------------------------------------------------


def test_split_ratio_reads_reverse_splits_up_to_one_for_250():
    assert split_ratio(_print(1, "-0.37"), _print(4, "-3.70")) == Fraction(1, 10)
    assert split_ratio(
        _print(1, 88123456, concept=SHARES), _print(4, 440617, concept=SHARES)
    ) == Fraction(1, 200)
    # A count in thousands beside one in shares reads 1,000: no split.
    assert (
        split_ratio(_print(1, 1000, concept=SHARES), _print(4, 1000000, concept=SHARES))
        is None
    )


def test_split_ratio_will_not_tell_ratios_apart_that_rounding_cannot():
    """88 million rounded to millions, after 1-for-200, fits 1-for-199 too;
    so does a per-share amount of five cents after 1-for-10."""
    assert (
        split_ratio(
            _print(1, 88000000, concept=SHARES), _print(4, 440000, concept=SHARES)
        )
        is None
    )
    assert split_ratio(_print(1, "-0.05"), _print(4, "-0.50")) is None


def test_split_sentences_read_reverse_splits():
    assert _first(
        "Effective June 5, 2024, we completed a one-for-ten reverse stock split."
    ) == (Fraction(1, 10), date(2024, 6, 5), None)
    assert _first(
        "Stockholders approved a reverse stock split at a ratio of one-for-twenty "
        "five (25), effective August 1, 2023."
    ) == (Fraction(1, 25), date(2023, 8, 1), None)
    assert _first(
        "A reverse stock split at a ratio of one-for-two hundred fifty became "
        "effective on January 9, 2024."
    ) == (Fraction(1, 250), date(2024, 1, 9), None)
    assert _first(
        "All share amounts reflect the 1:20 reverse split effected on May 2, 2022."
    ) == (Fraction(1, 20), date(2022, 5, 2), None)
    assert _first(
        "The Board approved a 1-for-25 reverse stock split, effective at 12:01 a.m. "
        "on March 3, 2023."
    ) == (Fraction(1, 25), date(2023, 3, 3), None)


def test_split_sentences_skip_a_proxys_range_and_a_time():
    assert (
        split_sentences(
            "Authorizing a reverse stock split at a ratio between 1-for-5 and "
            "1-for-50, to be determined by the Board."
        )
        == []
    )
    assert split_sentences("The split took effect at 12:01 a.m. Eastern Time.") == []


# --- Concepts and scales --------------------------------------------------------


def test_split_concepts_cover_ifrs_and_filer_extensions():
    for concept in (
        "us-gaap:EarningsPerShareDiluted",
        "ifrs-full:DilutedEarningsLossPerShare",
        "ifrs-full:AdjustedWeightedAverageShares",
        "tsla:WeightedAverageNumberOfSharesOutstandingBasicAndDilutedOne",
    ):
        assert is_split_concept(concept), concept
    assert is_eps_concept("ifrs-full:BasicEarningsLossPerShare")
    assert not is_eps_concept("ifrs-full:WeightedAverageShares")
    for concept in (
        "us-gaap:WeightedAverageNumberDilutedSharesOutstandingAdjustment",
        "us-gaap:IncomeLossFromDiscontinuedOperationsNetOfTaxPerDilutedShare",
        "us-gaap:EarningsPerShareBasicAbstract",
        "us-gaap:WeightedAverageInterestRate",
    ):
        assert not is_split_concept(concept), concept


def test_a_reverse_split_is_one_for_a_whole_number():
    """4-for-5 is a release row read on two bases, not a split."""
    assert split_ratio(_print(1, "1.25"), _print(4, "1.56")) is None


def test_share_counts_read_at_another_scale_are_the_same_split():
    """Alphabet's 2021 releases print shares in thousands under a table in
    millions: their reprints after the 20-for-1 split read 1-for-50."""
    shares = dict(concept=SHARES)
    proposals = detect(
        [
            _print(1, "39.75"),
            _print(4, "1.99"),
            _print(1, "668958000000", **shares),
            _print(4, "13379000000", **shares),
            _print(1, "41.00", period_end=date(2014, 3, 29)),
            _print(4, "2.05", period_end=date(2014, 3, 29)),
        ]
    )
    assert [p.ratio for p in proposals] == [Fraction(20)]


def test_split_sentences_keep_an_effective_as_of_date():
    ((_, effective, _, _),) = split_sentences(
        "The two-for-one stock split will be effective as of May 17, 2005."
    )
    assert effective == date(2005, 5, 17)


def test_a_sentence_dating_a_later_split_is_not_the_earlier_ones():
    """A second 2-for-1 announced for December, in a release published
    within months of the first split's window, is its own split."""
    first = _bracket(date(2005, 1, 12), date(2005, 4, 13))
    later = _mention(date(2005, 12, 1), published=date(2005, 7, 20))
    evidence = _documents([first], [later])
    assert [(e.source, e.stated) for e in evidence] == [
        ("releases", None),
        ("text", date(2005, 12, 1)),
    ]
    splits = resolve(_filings(date(2005, 1, 12), date(2005, 4, 13)), evidence[1:], [])
    assert len(splits) == 2
