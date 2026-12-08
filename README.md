# RAG API with GPT-4o mini and PostgreSQL

A Python application that implements a Retrieval-Augmented Generation (RAG) system using LlamaIndex, PostgreSQL with pgvector, and OpenAI's GPT-4o mini LLM. The application provides a FastAPI-based REST API for querying the RAG system and is containerized with Docker Compose.

## Features

- **RAG System**: Built with LlamaIndex for document processing and retrieval
- **Vector Store**: Uses PostgreSQL with pgvector for efficient similarity search
- **LLM**: Powered by OpenAI's GPT-4o mini for high-quality responses
- **API**: FastAPI-based REST API for easy integration
- **Document Management**: Upload and manage documents through the API
- **Persistence**: Documents and embeddings are stored in PostgreSQL
- **Database Migrations**: Alembic-based migration system for schema management
- **Docker**: Complete containerized setup with Docker Compose

For ingesting and normalizing SEC 10-K/10-Q filings, see [AGENTS.md](AGENTS.md).

## Prerequisites

- Docker and Docker Compose
- OpenAI API key (for GPT-4o mini and embeddings)

## Quick Start with Docker

1. **Clone the repository:**
```bash
git clone <repository-url>
cd stonks-ai-py
```

2. **Set up environment variables:**
```bash
cp env.example .env
```

Edit `.env` and add your OpenAI API key:
```
OPENAI_API_KEY=your_openai_api_key_here
```

3. **Start the services:**
```bash
docker-compose up -d
```

4. **Run database migrations:**
```bash
docker-compose --profile migrate up db_migrate
```

The API will be available at `http://localhost:8000`

## Manual Installation (without Docker)

1. **Install dependencies:**
```bash
pip install -r requirements.txt
```

2. **Set up PostgreSQL with pgvector:**
   - Install PostgreSQL
   - Install pgvector extension
   - Create database

3. **Set environment variables:**
```bash
cp env.example .env
# Edit .env with your OpenAI API key and database URL
```

4. **Initialize database:**
```bash
python db.py init
```

5. **Run the application:**
```bash
python app.py
```

## Database Management

The project uses Alembic for database migrations. Here are the available commands:

### Using Make (recommended):
```bash
# Initialize database with migrations
make db-init

# Reset database (drop and recreate)
make db-reset

# Show migration status
make db-status

# Show migration history
make db-history
```

### Using Python directly:
```bash
# Initialize database
python db.py init

# Reset database
python db.py reset

# Show status
python db.py status

# Show history
python db.py history
```

### Docker commands:
```bash
# Start services
make docker-up

# Run migrations
make docker-migrate

# Stop services
make docker-down

# View logs
make docker-logs
```

## Development

This project uses several tools to maintain code quality:

### Code Formatting and Linting

The project uses:
- **Black**: Code formatter (88 character line length)
- **isort**: Import sorting
- **flake8**: Linting with custom configuration

### Development Commands

Using Make (recommended):
```bash
# Install dependencies
make install

# Format code
make format

# Run linting
make lint

# Run tests
make test

# Run all checks
make all

# Clean up cache files
make clean
```

Or using the Python script:
```bash
# Run formatting and linting
python format_code.py
```

### Manual Commands

```bash
# Format code
black .
isort .

# Run linting
flake8 .

# Run tests
python test_setup.py
```

### Configuration Files

- `.flake8`: Flake8 configuration
- `pyproject.toml`: Black, isort, and mypy configuration
- `Makefile`: Common development commands

## API Documentation

Once the server is running, you can access the interactive API documentation at:
- Swagger UI: `http://localhost:8000/docs`
- ReDoc: `http://localhost:8000/redoc`

## API Endpoints

### Health Check
- **GET** `/` - Check if the API is running

### Query RAG System
- **POST** `/query` - Query the RAG system
  ```json
  {
    "query": "Your question here",
    "top_k": 3
  }
  ```

### Document Management
- **POST** `/upload` - Upload a document (multipart form data)
- **GET** `/documents/count` - Get the number of documents in the system
- **DELETE** `/documents/clear` - Clear all documents from the system

## Financial Data

The system includes comprehensive financial data management with support for SEC filings, financial facts, and materialized views for efficient querying.

### Database Views

#### Quarterly Financials
A table of quarterly financial metrics from 10-Q and 10-K filings, with calculated missing quarters based on annual data.

#### Yearly Financials
A table of yearly financial metrics from 10-K filings only, offering a clean annual view of financial data.

Both tables, and the normalization tables they are built from, are derived by
the refresh pipeline in [filings/refresh/](filings/refresh/README.md):
`make refresh COMPANY_IDS=1,2` recomputes them after new filings or override
changes. [AGENTS.md](AGENTS.md) describes every stage.

### Usage Examples

```python
from filings.db import FilingsDatabase

# Initialize database
db = FilingsDatabase("postgresql://user:pass@localhost/filings")

# Get yearly financials for a company (company_id is mandatory)
yearly_metrics = db.yearly_financials.get_metrics_by_company(company_id=1)

# Get quarterly financials for a specific year
quarterly_metrics = db.quarterly_financials.get_metrics_by_company_and_year(
    company_id=1, fiscal_year=2023
)

# Get metrics by label for a specific company
revenue_metrics = db.yearly_financials.get_metrics_by_label(company_id=1, label="Revenues")

# Use range queries for fiscal years
filter_params = YearlyFinancialsFilter(
    company_id=1,
    fiscal_year_start=2020,
    fiscal_year_end=2023,
    statement="IncomeStatement"
)
range_metrics = db.yearly_financials.get_yearly_financials(filter_params)

# Recompute derived financials after new data is loaded (runs filings.refresh)
await db.refresh_financials_for_companies([1])
```

### API Endpoints

The system provides REST API endpoints for accessing financial data:

#### Get Financial Metrics
```
GET /financials?ticker=AAPL&granularity=quarterly
```

**Parameters:**
- `ticker` (required): Company ticker symbol
- `granularity` (required): Data granularity - `quarterly` or `yearly`
- `fiscal_year_start` (optional): Start fiscal year for range queries
- `fiscal_year_end` (optional): End fiscal year for range queries
- `fiscal_quarter_start` (optional): Start fiscal quarter (1-4, quarterly only)
- `fiscal_quarter_end` (optional): End fiscal quarter (1-4, quarterly only)
- `label` (optional): Filter by metric label
- `normalized_label` (optional): Filter by normalized label
- `statement` (optional): Filter by financial statement
- `breakdowns` (optional): Include each series' breakdowns. Defaults to false
- `basis` (optional): `restated` (default) returns each period as the tables
  show it, restated where it moved onto the next year's filings; `original`
  returns each period as its own filings gave it

Each value carries `original_value` (the period's own filing), `restated_value`
(a later filing's figure for the period, when it differs) and `basis`, which
says which of the two `value` is.

**Example Responses:**

Quarterly Data:
```json
[
  {
    "company_id": 1,
    "ticker": "AAPL",
    "company_name": "Apple Inc.",
    "fiscal_year": 2023,
    "fiscal_quarter": 1,
    "label": "Revenue",
    "normalized_label": "Revenue",
    "value": 1000000.0,
    "unit": "USD",
    "statement": "IncomeStatement",
    "period_end": "2023-03-31",
    "source_type": "10-Q"
  }
]
```

Yearly Data:
```json
[
  {
    "company_id": 1,
    "ticker": "AAPL",
    "company_name": "Apple Inc.",
    "fiscal_year": 2023,
    "fiscal_quarter": null,
    "label": "Revenue",
    "normalized_label": "Revenue",
    "value": 4000000.0,
    "unit": "USD",
    "statement": "IncomeStatement",
    "period_end": "2023-09-30",
    "source_type": "10-K"
  }
]
```

Pass `axis` to get the member series of one axis. With `breakdowns=true`, the
series carries `breakdowns`: the sets of members
that split it in the current presentation. An earlier set that does not share
a year with the latest one is left out, and so is a set whose members are not
reported at the requested granularity. The sets that remain are alternatives,
so show one at a time. For a
period, sum the members that have a value. The difference from the series
value is unallocated; a sum past the value means the split does not apply in
that period. Members reprinted coarser than the total, such as millions beside
an exact dollar total, may overshoot by half a rounding unit each, up to 0.1%.
That split still applies and the bars stay at the filed values. To drill down, request that axis and use a member's own
`breakdowns`. A member in no breakdown is not additive.

```json
{"normalized_label": "Revenue", "breakdowns": [
  {"axis": "Geographical", "members": ["China", "Other countries", "U.S."]},
  {"axis": "Product", "members": ["Products", "Services"]}
], "values": [
  {"value": 416161000000, "period_end": "2025-09-27"}
]}
```

#### Get Normalized Labels
```
GET /financials/normalized-labels?granularity=quarterly
```

**Parameters:**
- `granularity` (required): Data granularity - `quarterly` or `yearly`
- `statement` (optional): Filter by financial statement

**Example Response:**
```json
[
  {
    "normalized_label": "Revenue",
    "statement": "IncomeStatement",
    "count": 150
  },
  {
    "normalized_label": "Net Income",
    "statement": "IncomeStatement",
    "count": 120
  }
]
```

### Key Features

- **Derived Tables**: Pre-computed quarterly and yearly tables for fast querying of financial metrics
- **Concept Normalization**: Standardized financial concept names across different filings
- **Flexible Filtering**: Query by company, year, statement type, concept, or label
- **Latest Metrics**: Easy access to the most recent financial data
- **Refresh Pipeline**: `make refresh` rebuilds the derived tables from raw facts and override CSVs
- **REST API**: Easy access to financial data via HTTP endpoints

## Example Usage

### Using curl

1. **Upload a document:**
```bash
curl -X POST "http://localhost:8000/upload" \
  -H "accept: application/json" \
  -H "Content-Type: multipart/form-data" \
  -F "file=@your_document.txt"
```

2. **Query the RAG system:**
```bash
curl -X POST "http://localhost:8000/query" \
  -H "accept: application/json" \
  -H "Content-Type: application/json" \
  -d '{
    "query": "What is the main topic of the document?",
    "top_k": 3
  }'
```

3. **Check document count:**
```bash
curl -X GET "http://localhost:8000/documents/count"
```

### Using Python requests

```python
import requests

# Upload a document
with open('document.txt', 'rb') as f:
    files = {'file': f}
    response = requests.post('http://localhost:8000/upload', files=files)
    print(response.json())

# Query the RAG system
query_data = {
    "query": "What is the main topic of the document?",
    "top_k": 3
}
response = requests.post('http://localhost:8000/query', json=query_data)
result = response.json()
print(f"Answer: {result['answer']}")
print(f"Sources: {result['sources']}")

# Get financial metrics
response = requests.get('http://localhost:8000/financials', params={
    'ticker': 'AAPL',
    'granularity': 'quarterly',
    'fiscal_year_start': 2023,
    'fiscal_year_end': 2024
})
financials = response.json()
print(f"Found {len(financials)} quarterly metrics for AAPL")

# Get normalized labels
response = requests.get('http://localhost:8000/financials/normalized-labels', params={
    'granularity': 'quarterly',
    'statement': 'IncomeStatement'
})
labels = response.json()
print(f"Found {len(labels)} normalized labels for quarterly income statements")
```

## Configuration

### Environment Variables

- `OPENAI_API_KEY`: Your OpenAI API key (required)
- `OPENAI_MODEL`: OpenAI model to use (default: gpt-4o-mini)
- `DATABASE_URL`: PostgreSQL connection string (required for financial data endpoints)

### RAG System Configuration

The RAG system can be configured in `rag_system.py`:

- **Chunk Size**: Default 1024 characters
- **Chunk Overlap**: Default 20 characters
- **Temperature**: Default 0.1 for more focused responses
- **Embedding Model**: Uses OpenAI's text-embedding-3-small
- **Vector Dimension**: 1536 (for text-embedding-3-small)

## Project Structure

```
stonks-ai-py/
├── app.py              # FastAPI application
├── rag_system.py       # Core RAG system implementation
├── requirements.txt     # Python dependencies
├── env.example         # Environment variables template
├── docker-compose.yml  # Docker Compose configuration
├── Dockerfile          # Docker image definition
├── init.sql           # PostgreSQL initialization script
├── README.md          # This file
└── data/              # Persistent storage for documents
```

## Technical Details

### Components

1. **LlamaIndex**: Handles document processing, chunking, and retrieval
2. **PostgreSQL + pgvector**: Vector store for efficient similarity search
3. **OpenAI GPT-4o mini**: Large language model for generating responses
4. **OpenAI Embeddings**: For creating document embeddings
5. **FastAPI**: Web framework for the REST API
6. **Docker Compose**: Container orchestration

### Data Flow

1. Documents are uploaded and processed by LlamaIndex
2. Text is chunked and embedded using OpenAI's embedding model
3. Embeddings are stored in PostgreSQL with pgvector
4. Queries are embedded and used to find similar chunks
5. Relevant chunks are sent to GPT-4o mini for answer generation

## Docker Commands

### Start services
```bash
docker-compose up -d
```

### View logs
```bash
docker-compose logs -f
```

### Stop services
```bash
docker-compose down
```

### Rebuild and restart
```bash
docker-compose down
docker-compose up --build -d
```

### Access PostgreSQL
```bash
docker-compose exec postgres psql -U rag_user -d rag_db
```

## Troubleshooting

### Common Issues

1. **Missing OpenAI API Key**: Ensure `OPENAI_API_KEY` is set in your `.env` file
2. **Database Connection Issues**: Check if PostgreSQL container is running and healthy
3. **Import Errors**: Make sure all dependencies are installed with `pip install -r requirements.txt`
4. **Port Already in Use**: Change the port in `
