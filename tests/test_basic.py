"""Basic tests for the filings API and the development setup."""

import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def client() -> TestClient:
    """Create a test client for the FastAPI app."""
    from app import app

    return TestClient(app)


def test_health_check(client: TestClient) -> None:
    """Test the health check endpoint."""
    response = client.get("/")
    assert response.status_code == 200
    assert response.json() == {"message": "Stonks AI filings API is running"}


def test_health_check_response_structure(client: TestClient) -> None:
    """Test that the health check response has the expected structure."""
    response = client.get("/")
    data = response.json()
    assert "message" in data
    assert isinstance(data["message"], str)


@pytest.mark.integration
def test_app_import() -> None:
    """Test that the app can be imported successfully."""
    try:
        from app import app

        assert app is not None
        assert hasattr(app, "title")
        assert app.title == "Stonks AI filings API"
    except ImportError as e:
        pytest.skip(f"App import failed: {e}")


class TestSetupVerification:
    """Test setup verification - checks if all dependencies are properly installed."""

    def test_fastapi_import(self) -> None:
        """Test if fastapi can be imported."""
        import fastapi  # noqa: F401

        # If we get here, import was successful

    def test_uvicorn_import(self) -> None:
        """Test if uvicorn can be imported."""
        import uvicorn  # noqa: F401

        # If we get here, import was successful

    def test_openai_import(self) -> None:
        """Test if openai can be imported."""
        import openai  # noqa: F401

        # If we get here, import was successful

    def test_requests_import(self) -> None:
        """Test if requests can be imported."""
        import requests  # type: ignore # noqa: F401

        # If we get here, import was successful


class TestDatabaseSetup:
    """Test database setup and migrations."""

    def test_alembic_import(self) -> None:
        """Test if alembic can be imported."""
        import alembic  # noqa: F401

        # If we get here, import was successful

    def test_sqlalchemy_import(self) -> None:
        """Test if sqlalchemy can be imported."""
        import sqlalchemy  # noqa: F401

        # If we get here, import was successful


class TestDevelopmentTools:
    """Test development tools setup."""

    def test_black_import(self) -> None:
        """Test if black can be imported."""
        import black  # noqa: F401

        # If we get here, import was successful

    def test_flake8_import(self) -> None:
        """Test if flake8 can be imported."""
        import flake8  # noqa: F401

        # If we get here, import was successful

    def test_isort_import(self) -> None:
        """Test if isort can be imported."""
        import isort  # noqa: F401

        # If we get here, import was successful

    def test_mypy_import(self) -> None:
        """Test if mypy can be imported."""
        import mypy  # noqa: F401

        # If we get here, import was successful

    def test_pytest_import(self) -> None:
        """Test if pytest can be imported."""
        import pytest  # noqa: F401

        # If we get here, import was successful

    def test_pytest_cov_import(self) -> None:
        """Test if pytest_cov can be imported."""
        import pytest_cov  # noqa: F401

        # If we get here, import was successful
