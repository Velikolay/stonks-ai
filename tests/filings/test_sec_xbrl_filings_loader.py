"""Tests for the XBRLFilingsLoader."""

from datetime import date
from unittest.mock import AsyncMock, Mock, patch

import pytest

from filings.db import AsyncFilingsDatabase
from filings.models.filing import Filing
from filings.models.financial_fact import FinancialFactCreate
from filings.parsers.sec_xbrl import ParsedFiling
from filings.sec_xbrl_filings_loader import SECXBRLFilingsLoader


def _stores(mock_database: Mock, filing_id: int = 1) -> None:
    """Make ``store_filing`` store every fact it is given under ``filing_id``."""
    mock_database.store_filing = AsyncMock(
        side_effect=lambda filing, facts, replace_id=None: (filing_id, len(facts))
    )


class TestXBRLFilingsLoaderSync:
    """Sync tests for XBRLFilingsLoader (no asyncio)."""

    def test_loader_initialization(self):
        """Test loader initialization."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        loader = SECXBRLFilingsLoader(mock_database)

        assert loader.parser is not None
        assert loader.database == mock_database

    def test_loader_initialization_with_custom_parser(self):
        """Test loader initialization with custom parser."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_parser = Mock()
        loader = SECXBRLFilingsLoader(mock_database, parser=mock_parser)

        assert loader.parser == mock_parser
        assert loader.database == mock_database

    def test_calculate_fiscal_quarter(self):
        """Test fiscal quarter calculation from period end date."""
        mock_database = Mock()
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        # Test Q1 (Jan, Feb, Mar)
        assert loader._calculate_fiscal_quarter("2024-01-31") == 4
        assert loader._calculate_fiscal_quarter("2024-02-29") == 4
        assert loader._calculate_fiscal_quarter("2024-03-31") == 1

        # Test Q2 (Apr, May, Jun)
        assert loader._calculate_fiscal_quarter("2024-04-30") == 1
        assert loader._calculate_fiscal_quarter("2024-05-31") == 1
        assert loader._calculate_fiscal_quarter("2024-06-30") == 2

        # Test Q3 (Jul, Aug, Sep)
        assert loader._calculate_fiscal_quarter("2024-07-31") == 2
        assert loader._calculate_fiscal_quarter("2024-08-31") == 2
        assert loader._calculate_fiscal_quarter("2024-09-30") == 3

        # Test Q4 (Oct, Nov, Dec)
        assert loader._calculate_fiscal_quarter("2024-10-31") == 3
        assert loader._calculate_fiscal_quarter("2024-11-30") == 3
        assert loader._calculate_fiscal_quarter("2024-12-31") == 4

        # Test edge cases
        assert loader._calculate_fiscal_quarter(None) is None
        assert loader._calculate_fiscal_quarter("") is None
        assert loader._calculate_fiscal_quarter("invalid-date") is None

    def test_calculate_fiscal_quarter_invalid_month(self):
        """Test fiscal quarter calculation with invalid month."""
        mock_database = Mock()
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        # This should return None for invalid month (though this case is unlikely)
        with patch.object(loader, "_parse_date") as mock_parse:
            mock_parse.return_value = Mock()
            mock_parse.return_value.month = 13  # Invalid month
            result = loader._calculate_fiscal_quarter("2024-01-31")
            assert result is None


@pytest.mark.asyncio
class TestXBRLFilingsLoader:
    """Async tests for XBRLFilingsLoader."""

    @patch("filings.sec_xbrl_filings_loader.Company")
    async def test_get_or_create_company_existing(self, mock_company_class):
        """Test getting existing company."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        mock_edgar_company = Mock()
        mock_edgar_company.tickers = ["AAPL"]
        mock_edgar_company.get_exchanges.return_value = ["NASDAQ"]
        mock_edgar_company.name = "Apple Inc."
        mock_edgar_company.data.sic_description = "Technology"
        mock_company_class.return_value = mock_edgar_company

        existing_company = Mock()
        existing_company.id = 1
        existing_company.name = "Apple Inc."
        mock_database.companies.get_company_by_id = AsyncMock(
            return_value=existing_company
        )
        mock_database.companies.update_company = AsyncMock(
            return_value=existing_company
        )
        mock_database.companies.upsert_ticker = AsyncMock(return_value=True)

        result = await loader._get_or_create_company(mock_edgar_company)

        assert result == existing_company
        mock_database.companies.get_company_by_id.assert_called_once_with(1)
        mock_database.companies.insert_company.assert_not_called()
        mock_database.companies.upsert_ticker.assert_called_once_with(
            company_id=1,
            ticker="AAPL",
            exchange="NASDAQ",
            status="active",
        )

    @patch("filings.sec_xbrl_filings_loader.Company")
    async def test_get_or_create_company_new(self, mock_company_class):
        """Test creating new company."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        mock_edgar_company = Mock()
        mock_edgar_company.tickers = ["ACME"]
        mock_edgar_company.get_exchanges.return_value = ["NASDAQ"]
        mock_edgar_company.name = "Acme Inc."
        # Used to populate CompanyCreate.industry (must be a string for pydantic)
        mock_edgar_company.data.sic_description = "Technology"
        mock_company_class.return_value = mock_edgar_company

        # Mock no existing company - use AsyncMock for async methods
        new_company = Mock()
        new_company.id = 1
        new_company.name = "AAPL"
        mock_database.companies.get_company_by_ticker = AsyncMock(return_value=None)
        mock_database.companies.insert_company = AsyncMock(return_value=1)
        mock_database.companies.get_company_by_id = AsyncMock(return_value=new_company)
        mock_database.companies.upsert_ticker = AsyncMock(return_value=True)

        result = await loader._get_or_create_company(mock_edgar_company)

        assert result == new_company
        mock_database.companies.get_company_by_ticker.assert_called_once_with(
            "ACME", "NASDAQ"
        )
        mock_database.companies.insert_company.assert_called_once()
        mock_database.companies.get_company_by_id.assert_called_once_with(1)
        mock_database.companies.upsert_ticker.assert_called_once_with(
            company_id=1,
            ticker="ACME",
            exchange="NASDAQ",
            status="active",
        )

    @patch("filings.sec_xbrl_filings_loader.Company")
    async def test_get_or_create_company_locked_id(self, mock_company_class):
        """A locked ticker is inserted at its pinned id."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        mock_edgar_company = Mock()
        mock_edgar_company.tickers = ["NVDA"]
        mock_edgar_company.get_exchanges.return_value = ["NASDAQ"]
        mock_edgar_company.name = "NVIDIA CORP"
        mock_edgar_company.data.sic_description = "Semiconductors"
        mock_company_class.return_value = mock_edgar_company

        new_company = Mock()
        new_company.id = 8
        new_company.name = "NVIDIA CORP"
        mock_database.companies.get_company_by_id = AsyncMock(
            side_effect=[None, new_company]
        )
        mock_database.companies.insert_company = AsyncMock(return_value=8)
        mock_database.companies.upsert_ticker = AsyncMock(return_value=True)

        result = await loader._get_or_create_company(mock_edgar_company)

        assert result == new_company
        mock_database.companies.insert_company.assert_called_once()
        assert (
            mock_database.companies.insert_company.call_args.kwargs["company_id"] == 8
        )
        mock_database.companies.get_company_by_ticker.assert_not_called()

    async def test_load_single_filing_new(self):
        """Test loading a new filing."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        # Mock filing doesn't exist - use AsyncMock for async methods
        mock_database.filings.get_filing_by_number = AsyncMock(return_value=None)

        # Mock filing object
        mock_filing = Mock()
        mock_filing.accession_number = "0001193125-24-000001"
        mock_filing.form = "10-Q"
        mock_filing.filing_date = "2024-01-15"
        mock_filing.period_of_report = "2024-03-31"  # Q1 end date
        mock_filing.url = "https://example.com/filing"

        # Mock parser returning facts
        mock_fact1 = Mock(spec=FinancialFactCreate)
        mock_fact1.period_end = date(2024, 3, 31)
        mock_fact2 = Mock(spec=FinancialFactCreate)
        mock_fact2.period_end = date(2024, 3, 31)
        mock_facts = [mock_fact1, mock_fact2]
        loader.parser.parse_filing = Mock(return_value=ParsedFiling(facts=mock_facts))

        # Mock database insertions - use AsyncMock for async methods
        mock_db_filing = Mock(spec=Filing)
        mock_db_filing.id = 1
        _stores(mock_database, filing_id=1)

        result = await loader._load_single_filing(mock_filing, 1, 1, override=False)

        assert result[0] == 2
        mock_database.store_filing.assert_called_once()

        # Verify that the filing was stored with the correct fiscal quarter
        call_args = mock_database.store_filing.call_args[0][0]
        assert call_args.fiscal_quarter == 1  # March 31st should be Q1
        assert call_args.fiscal_period_end == date(2024, 3, 31)

    async def test_load_single_filing_uses_cover_fiscal_year(self):
        """A January year-end's April quarter keeps the year the cover declares."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        mock_database.filings.get_filing_by_number = AsyncMock(return_value=None)
        _stores(mock_database, filing_id=1)

        mock_filing = Mock()
        mock_filing.accession_number = "0000104169-24-000123"
        mock_filing.form = "10-Q"
        mock_filing.filing_date = "2024-06-07"
        mock_filing.period_of_report = "2024-04-30"
        mock_filing.url = "https://example.com/filing"
        fact = Mock(spec=FinancialFactCreate)
        fact.period_end = date(2024, 4, 30)
        fact.axis = None
        loader.parser.parse_filing = Mock(
            return_value=ParsedFiling(facts=[fact], fiscal_focus=(2025, 1))
        )

        await loader._load_single_filing(mock_filing, 15, 1, override=False)

        call_args = mock_database.store_filing.call_args[0][0]
        assert call_args.fiscal_year == 2025
        assert call_args.fiscal_quarter == 1

    async def test_load_single_filing_uses_nearby_statement_period(self):
        """A cover date one day off the XBRL period still names the filing.

        A prior-period dimension fact is stored and a prior-period face fact
        is not. The filing row stays on the period the statements close.
        """
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        mock_database.filings.get_filing_by_number = AsyncMock(return_value=None)
        _stores(mock_database, filing_id=1)

        mock_filing = Mock()
        mock_filing.accession_number = "0001193125-13-201635"
        mock_filing.form = "10-Q"
        mock_filing.filing_date = "2013-05-06"
        mock_filing.period_of_report = "2013-03-31"
        mock_filing.url = "https://example.com/filing"

        current = Mock(spec=FinancialFactCreate)
        current.period_end = date(2013, 3, 30)
        current.axis = None
        comparative = Mock(spec=FinancialFactCreate)
        comparative.period_end = date(2012, 3, 31)
        comparative.axis = "srt:ProductOrServiceAxis"
        face_comparative = Mock(spec=FinancialFactCreate)
        face_comparative.period_end = date(2012, 3, 31)
        face_comparative.axis = None
        loader.parser.parse_filing = Mock(
            return_value=ParsedFiling(facts=[current, comparative, face_comparative])
        )

        result, was_updated = await loader._load_single_filing(
            mock_filing, 10, 1, override=False
        )

        assert result == 2
        assert was_updated is False
        call_args = mock_database.store_filing.call_args[0][0]
        assert call_args.fiscal_period_end == date(2013, 3, 30)
        assert call_args.fiscal_quarter == 1
        assert call_args.fiscal_year == 2013
        inserted = mock_database.store_filing.call_args[0][1]
        assert inserted == [current, comparative]

    async def test_load_single_filing_new_call_args(self):
        """Verify the stored filing from test_load_single_filing_new."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        mock_database.filings.get_filing_by_number = AsyncMock(return_value=None)
        _stores(mock_database, filing_id=1)

        mock_filing = Mock()
        mock_filing.accession_number = "0001193125-24-000001"
        mock_filing.form = "10-Q"
        mock_filing.filing_date = "2024-01-15"
        mock_filing.period_of_report = "2024-03-31"
        mock_filing.url = "https://example.com/filing"

        mock_fact1 = Mock(spec=FinancialFactCreate)
        mock_fact1.period_end = date(2024, 3, 31)
        loader.parser.parse_filing = Mock(return_value=ParsedFiling(facts=[mock_fact1]))

        await loader._load_single_filing(mock_filing, 1, 1, override=False)

        call_args = mock_database.store_filing.call_args[0][0]
        assert call_args.fiscal_quarter == 1  # March 31st should be Q1
        assert call_args.fiscal_period_end == date(2024, 3, 31)

    async def test_load_single_filing_different_quarters(self):
        """Test loading filings with different fiscal quarters."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        # Test Q2 filing - use AsyncMock for async methods
        mock_database.filings.get_filing_by_number = AsyncMock(return_value=None)
        mock_filing_q2 = Mock()
        mock_filing_q2.accession_number = "0001193125-24-000002"
        mock_filing_q2.form = "10-Q"
        mock_filing_q2.filing_date = "2024-05-15"
        mock_filing_q2.period_of_report = "2024-06-30"  # Q2 end date
        mock_filing_q2.url = "https://example.com/filing"

        mock_fact = Mock(spec=FinancialFactCreate)
        mock_fact.period_end = date(2024, 6, 30)
        mock_facts = [mock_fact]
        loader.parser.parse_filing = Mock(return_value=ParsedFiling(facts=mock_facts))
        mock_db_filing = Mock(spec=Filing)
        mock_db_filing.id = 1
        _stores(mock_database, filing_id=1)

        result = await loader._load_single_filing(mock_filing_q2, 1, 1, override=False)
        assert result[0] == 1

        # Verify Q2 was calculated correctly
        call_args = mock_database.store_filing.call_args[0][0]
        assert call_args.fiscal_quarter == 2  # June 30th should be Q2

        # Test Q4 filing
        mock_database.filings.get_filing_by_number = AsyncMock(return_value=None)
        mock_filing_q4 = Mock()
        mock_filing_q4.accession_number = "0001193125-24-000003"
        mock_filing_q4.form = "10-K"
        mock_filing_q4.filing_date = "2024-12-15"
        mock_filing_q4.period_of_report = "2024-12-31"  # Q4 end date
        mock_filing_q4.url = "https://example.com/filing"

        mock_fact_q4 = Mock(spec=FinancialFactCreate)
        mock_fact_q4.period_end = date(2024, 12, 31)
        mock_facts_q4 = [mock_fact_q4]
        loader.parser.parse_filing = Mock(
            return_value=ParsedFiling(facts=mock_facts_q4)
        )
        _stores(mock_database, filing_id=1)

        result = await loader._load_single_filing(mock_filing_q4, 1, 1, override=False)
        assert result[0] == 1

        # Verify Q4 was calculated correctly
        call_args = mock_database.store_filing.call_args[0][0]
        assert call_args.fiscal_quarter == 4  # December 31st should be Q4

    async def test_load_single_filing_exists(self):
        """Test loading an existing filing."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        # Mock filing already exists - use AsyncMock for async method
        existing_filing = Mock(spec=Filing)
        mock_database.filings.get_filing_by_number = AsyncMock(
            return_value=existing_filing
        )

        mock_filing = Mock()
        mock_filing.accession_number = "0001193125-24-000001"

        result = await loader._load_single_filing(mock_filing, 1, 1, override=False)

        assert result[0] == 0
        mock_database.filings.get_filing_by_number.assert_called_once_with(
            "SEC", "0001193125-24-000001"
        )

    async def test_load_single_filing_with_override(self):
        """Test loading a filing with override enabled."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)  # No constructor override

        # Mock existing filing - use AsyncMock for async methods
        existing_filing = Mock()
        existing_filing.id = 1
        mock_database.filings.get_filing_by_number = AsyncMock(
            return_value=existing_filing
        )

        # Mock filing object
        mock_filing = Mock()
        mock_filing.accession_number = "0001193125-24-000001"
        mock_filing.form = "10-Q"
        mock_filing.filing_date = "2024-01-15"
        mock_filing.period_of_report = "2024-03-31"
        mock_filing.url = "https://example.com/filing"

        # Mock parser returning facts
        mock_fact1 = Mock(spec=FinancialFactCreate)
        mock_fact1.period_end = date(2024, 3, 31)
        mock_fact2 = Mock(spec=FinancialFactCreate)
        mock_fact2.period_end = date(2024, 3, 31)
        mock_facts = [mock_fact1, mock_fact2]
        loader.parser.parse_filing = Mock(return_value=ParsedFiling(facts=mock_facts))

        # Mock database operations - use AsyncMock for async methods
        mock_db_filing = Mock(spec=Filing)
        mock_db_filing.id = 2  # New filing ID after override
        _stores(mock_database, filing_id=2)
        result, was_updated = await loader._load_single_filing(
            mock_filing, 1, 1, override=True
        )

        assert result == 2
        assert was_updated is True
        # The stored copy is replaced in the same transaction as the insert.
        mock_database.store_filing.assert_called_once()
        assert mock_database.store_filing.call_args.kwargs["replace_id"] == 1

    @staticmethod
    def _filing_loader(existing=None, parsed=None, stored_facts=0, statements=()):
        """A loader over a mock database holding ``existing``, if given."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        mock_database.filings.get_filing_by_number = AsyncMock(return_value=existing)
        mock_database.financial_facts.count_facts_by_filing_id = AsyncMock(
            return_value=stored_facts
        )
        mock_database.financial_facts.stored_statements = AsyncMock(
            return_value=set(statements)
        )
        _stores(mock_database)
        loader = SECXBRLFilingsLoader(mock_database)
        loader.parser.parse_filing = Mock(return_value=parsed)
        mock_filing = Mock()
        mock_filing.accession_number = "0001193125-24-000009"
        mock_filing.form = "10-Q"
        mock_filing.filing_date = "2024-05-01"
        mock_filing.period_of_report = "2024-03-31"
        mock_filing.url = "https://example.com/filing"
        return loader, mock_database, mock_filing

    @staticmethod
    def _fact(period_end=date(2024, 3, 31)):
        fact = Mock(spec=FinancialFactCreate)
        fact.period_end = period_end
        fact.axis = None
        return fact

    async def test_unreadable_filing_is_not_stored(self):
        """A filing whose XBRL raised is stored nowhere and reported failed.

        Stored with no facts, every later ingest would skip it as loaded.
        """
        loader, database, filing = self._filing_loader(
            parsed=ParsedFiling(unreadable="XBRL could not be read: Timeout()")
        )

        assert await loader._load_single_filing(filing, 1, 1, override=False) == (
            0,
            False,
        )

        database.store_filing.assert_not_called()
        assert [(p.accession, p.kind) for p in loader.problems] == [
            ("0001193125-24-000009", "failed")
        ]

    async def test_unreadable_reingest_keeps_stored_copy(self):
        """``--override`` that cannot read the filing leaves its facts alone."""
        existing = Mock(id=7)
        loader, database, filing = self._filing_loader(
            existing=existing,
            parsed=ParsedFiling(unreadable="XBRL could not be read: Timeout()"),
        )

        await loader._load_single_filing(filing, 1, 1, override=True)

        database.store_filing.assert_not_called()
        assert loader.problems[0].kind == "failed"
        assert "stored copy was kept" in loader.problems[0].reason

    async def test_reingest_with_statement_errors_keeps_stored_copy(self):
        """A re-read that lost a statement does not replace the full copy."""
        loader, database, filing = self._filing_loader(
            existing=Mock(id=7),
            parsed=ParsedFiling(
                facts=[self._fact()],
                statement_errors=["Cash Flow Statement: KeyError()"],
            ),
            statements=["Income Statement", "Cash Flow Statement"],
        )

        await loader._load_single_filing(filing, 1, 1, override=True)

        database.store_filing.assert_not_called()
        assert loader.problems[0].kind == "failed"

    async def test_reingest_replaces_a_copy_that_lacks_the_failed_statement(self):
        """A stored copy missing the same statement gains what parses now.

        Keeping it would hold back a parser fix of the other statements.
        """
        loader, database, filing = self._filing_loader(
            existing=Mock(id=7),
            parsed=ParsedFiling(
                facts=[self._fact()],
                statement_errors=["Cash Flow Statement: KeyError()"],
            ),
            statements=["Income Statement"],
        )

        await loader._load_single_filing(filing, 1, 1, override=True)

        database.store_filing.assert_called_once()
        assert database.store_filing.call_args.kwargs["replace_id"] == 7
        assert [p.kind for p in loader.problems] == ["partial"]

    async def test_reingest_reading_no_facts_keeps_stored_copy(self):
        """A re-read with no facts does not empty a filing that has some."""
        loader, database, filing = self._filing_loader(
            existing=Mock(id=7), parsed=ParsedFiling(facts=[]), stored_facts=120
        )

        await loader._load_single_filing(filing, 1, 1, override=True)

        database.store_filing.assert_not_called()
        assert "120 are stored" in loader.problems[0].reason

    async def test_new_filing_with_statement_errors_is_stored_partial(self):
        """A new filing keeps the statements that parsed and is reported."""
        loader, database, filing = self._filing_loader(
            parsed=ParsedFiling(
                facts=[self._fact()], statement_errors=["cash_flow: KeyError()"]
            ),
        )

        assert await loader._load_single_filing(filing, 1, 1, override=False) == (
            1,
            False,
        )

        database.store_filing.assert_called_once()
        assert [p.kind for p in loader.problems] == ["partial"]

    async def test_filing_with_no_statements_is_stored_empty(self):
        """A clean read with no statements (a Part III 10-K/A) is stored.

        It is not downloaded again, and it is no problem.
        """
        loader, database, filing = self._filing_loader(parsed=ParsedFiling(facts=[]))

        assert await loader._load_single_filing(filing, 1, 1, override=False) == (
            0,
            False,
        )

        database.store_filing.assert_called_once()
        assert database.store_filing.call_args[0][1] == []
        assert loader.problems == []

    async def test_store_error_is_reported(self):
        """A failed transaction is a failed filing, not a silent skip."""
        loader, database, filing = self._filing_loader(
            parsed=ParsedFiling(facts=[self._fact()])
        )
        database.store_filing = AsyncMock(side_effect=RuntimeError("deadlock"))

        assert await loader._load_single_filing(filing, 1, 1, override=False) == (
            0,
            False,
        )

        assert [p.kind for p in loader.problems] == ["failed"]

    async def test_load_company_filings_method_override(self):
        """Test loading company filings with method-level override."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)  # No constructor override

        # Mock edgar company and filings
        mock_edgar_company = Mock()
        mock_edgar_company.tickers = ["AAPL"]
        mock_edgar_company.get_exchanges.return_value = ["NASDAQ"]
        mock_edgar_company.name = "Apple Inc."
        mock_edgar_company.data.sic_description = "Technology"
        mock_edgar_company.cik = "0000320193"
        mock_filing = Mock()
        mock_filing.accession_number = "0001193125-24-000001"
        mock_edgar_company.get_filings.return_value = [mock_filing]
        with patch("filings.sec_xbrl_filings_loader.Company") as mock_company_class:
            mock_company_class.return_value = mock_edgar_company

            mock_company = Mock()
            mock_company.id = 1
            mock_company.name = "Apple Inc."
            mock_database.companies.get_company_by_id = AsyncMock(
                return_value=mock_company
            )
            mock_database.companies.update_company = AsyncMock(
                return_value=mock_company
            )
            mock_database.companies.upsert_ticker = AsyncMock(return_value=True)
            mock_database.companies.get_or_create_filing_entities_id = AsyncMock(
                return_value=123
            )
            mock_database.companies.get_filing_entities_by_company_id = AsyncMock(
                return_value=[Mock(id=123, number="0000320193")]
            )
            # Mock loading single filing with override - use AsyncMock for async method
            loader._load_single_filing = AsyncMock(return_value=(5, True))

            result = await loader.load_company_filings(
                "AAPL", "10-Q", limit=1, override=True
            )

            assert result["ticker"] == "AAPL"
            assert result["form"] == "10-Q"
            assert result["filings_loaded"] == 1
            assert result["filings_updated"] == 1
            assert result["total_facts"] == 5
            assert result["company_id"] == 1
            assert result["override_mode"] is True

    @patch("filings.sec_xbrl_filings_loader.Company")
    async def test_load_company_filings_no_filings(self, mock_company_class):
        """Test loading when no filings are found."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        # Mock no filings
        mock_edgar_company = Mock()
        mock_edgar_company.tickers = ["AAPL"]
        mock_edgar_company.get_exchanges.return_value = ["NASDAQ"]
        mock_edgar_company.name = "Apple Inc."
        mock_edgar_company.data.sic_description = "Technology"
        mock_edgar_company.cik = "0000320193"
        mock_edgar_company.get_filings.return_value = []
        mock_company_class.return_value = mock_edgar_company

        mock_company = Mock()
        mock_company.id = 1
        mock_company.name = "Apple Inc."
        mock_database.companies.get_company_by_id = AsyncMock(return_value=mock_company)
        mock_database.companies.update_company = AsyncMock(return_value=mock_company)
        mock_database.companies.upsert_ticker = AsyncMock(return_value=True)
        mock_database.companies.get_or_create_filing_entities_id = AsyncMock(
            return_value=123
        )
        mock_database.companies.get_filing_entities_by_company_id = AsyncMock(
            return_value=[Mock(id=123, number="0000320193")]
        )
        result = await loader.load_company_filings("AAPL", "10-Q", limit=5)

        assert "message" in result
        assert "No 10-Q filings found" in result["message"]

    @patch("filings.sec_xbrl_filings_loader.Company")
    async def test_load_company_filings_company_error(self, mock_company_class):
        """Test loading when company creation fails."""
        mock_database = Mock(spec=AsyncFilingsDatabase)
        mock_database.companies = Mock()
        mock_database.filings = Mock()
        mock_database.financial_facts = Mock()
        loader = SECXBRLFilingsLoader(mock_database)

        # Mock edgar Company so we exercise the DB create-failure path
        # (not the live edgar "Company not found" exception).
        mock_edgar_company = Mock()
        mock_edgar_company.tickers = ["INVALID"]
        mock_edgar_company.get_exchanges.return_value = ["NASDAQ"]
        mock_edgar_company.name = "Invalid Co."
        mock_edgar_company.data.sic_description = "Unknown"
        mock_edgar_company.cik = "0000000000"
        mock_company_class.return_value = mock_edgar_company

        # Mock company creation failure - use AsyncMock for async methods
        mock_database.companies.get_company_by_ticker = AsyncMock(return_value=None)
        mock_database.companies.insert_company = AsyncMock(return_value=None)

        result = await loader.load_company_filings("INVALID", "10-Q", limit=5)

        assert "error" in result
        assert "Failed to get or create company" in result["error"]
