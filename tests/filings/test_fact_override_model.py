import pytest

from filings.models.financial_facts_override import FinancialFactsOverrideCreate

CLASS_A_EPS = dict(
    company_id=11,
    concept="us-gaap:EarningsPerShareDiluted",
    statement="Income Statement",
    axis="us-gaap:StatementClassOfStockAxis",
    member="us-gaap:CommonClassAMember",
    to_concept="us-gaap:EarningsPerShareDiluted",
    action="clone",
)


def test_a_clone_may_target_the_undimensioned_line() -> None:
    """'' is the line itself, as ``__EMPTY__`` reads in the CSV."""
    override = FinancialFactsOverrideCreate(
        **CLASS_A_EPS, to_axis="", to_member="", to_member_label=""
    )
    assert override.to_axis == ""


def test_a_clone_still_needs_a_target() -> None:
    with pytest.raises(ValueError, match="clone requires"):
        FinancialFactsOverrideCreate(**CLASS_A_EPS)
