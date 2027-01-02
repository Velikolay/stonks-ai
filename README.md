# Stonks AI: SEC filings data

A pipeline that ingests companies' 10-K, 10-Q and 20-F filings from EDGAR,
normalizes their statements until `yearly_financials` and
`quarterly_financials` are clean, continuous and comparable, extracts
operating KPIs and guidance from their earnings releases and other
documents, stores each company's daily share prices, and serves all of it
through a FastAPI API.

- **How the pipeline works** (stages, rules, override files, diagnostics):
  [AGENTS.md](AGENTS.md)
- **How to work on the data** (onboarding a company, reviewing and fixing
  it): the skills in [.claude/skills/](.claude/skills/), indexed in AGENTS.md
- **KPI design notes**: [docs/kpi-pipeline.md](docs/kpi-pipeline.md),
  [docs/restatements.md](docs/restatements.md)
- **Daily prices** (provider, storage, adjustments, schedule, API):
  [docs/market-data.md](docs/market-data.md)
- **Analyst consensus** (forward estimates kept day by day, for forward
  ratios): [docs/estimates.md](docs/estimates.md)

## Setup

Prerequisites: Python 3.13, PostgreSQL 16 or 17 (or Docker), Node.js for
`make chart-audit`.

```bash
cp env.example .env          # set DATABASE_URL and EDGAR_IDENTITY
make install
make docker-up               # or: make db-start (Homebrew postgresql@17)
make db-init                 # migrations, then the override CSVs
```

`EDGAR_IDENTITY` ("Name email") is required: SEC fair-access rules reject
unidentified traffic.

Load and normalize companies (always the full history the first time):

```bash
make ingest TICKERS=AAPL,MSFT     # ingests, then refreshes those companies
make diagnose COMPANY_IDS=1,4     # data-quality checks for them
```

Store their daily prices, and keep them up to date (each company's first
ticker in `migrations/data/company-ids.csv` is priced, from Yahoo's chart
endpoint; personal use only):

```bash
make prices-ingest                # every priced listing: whole history first, then what is new
make prices-schedule              # prints the crontab lines; add them with crontab -e
```

Keep their analyst consensus day by day (Yahoo's EPS and revenue
estimates; a past day cannot be fetched again, so schedule it and back it
up):

```bash
make estimates-ingest             # today's consensus of every priced listing
make estimates-schedule           # prints the crontab line; add it with crontab -e
make estimates-backup DEST=backups
```

Keep the raw consensus of about 1,000 more listings the same way, as files
outside the database, so a company onboarded later starts with its history
(docs/estimates.md, section 18; no database needed):

```bash
make estimates-capture            # tonight's responses for estimates-universe.csv
make estimates-capture-schedule   # prints the launchd agent: three runs a night
make estimates-capture-verify     # the files against their manifests, and the coverage
make estimates-universe-update    # Sundays: new listings in, delistings out
make estimates-capture-sync       # the files to the bucket (estimates-capture-pull: back)
make estimates-import TICKERS=AAPL   # a company's captured days into the database, once onboarded
```

A server runs both from systemd timers, and syncs to an S3-style bucket:
[deploy/capture/README.md](deploy/capture/README.md).

Start the API on `http://localhost:8000` (interactive docs at `/docs`):

```bash
make run
```

## Commands

`make help` lists every target. The ones used most:

| Target | Does |
| --- | --- |
| `make ingest TICKERS=` | Load filings from EDGAR, then refresh |
| `make refresh COMPANY_IDS= STAGES=` | Rebuild the derived tables from raw facts and the override CSVs |
| `make overrides-check`, `make overrides-load` | Show, then apply, what the override CSVs change |
| `make diagnose COMPANY_IDS= FILES=` | Run the data-quality queries in `sql/diagnostics/` |
| `make refresh-snapshot OUT=`, `make refresh-compare BASE= NEW=` | Diff every derived table before and after a change |
| `make documents-ingest`, `make documents-extract`, `make kpi-propose` | The KPI pipeline (see AGENTS.md) |
| `make prices-ingest TICKERS= COMPANY_IDS= PROBE=1 FULL=1`, `make prices-schedule` | Daily prices: store new bars, the schedule's cheap run, whole histories again, the crontab lines |
| `make estimates-ingest TICKERS= COMPANY_IDS= BACKFILL=1 WEEKS=`, `make estimates-schedule` | Analyst consensus: today's snapshot placed on fiscal periods; with `BACKFILL=1` Yahoo's quarterly record and the Internet Archive's copies of its page; the daily crontab line |
| `make estimates-capture SYMBOLS= SYNC=`, `make estimates-capture-verify DAYS= REMOTE=`, `make estimates-universe FORCE=1`, `make estimates-universe-update`, `make estimates-capture-sync`, `make estimates-capture-pull` | The capture: Yahoo's raw responses for the universe's listings each night, as files under `ESTIMATES_CAPTURE_DIR`; their check; the universe built from the SEC's listings and Yahoo's quotes, and its weekly update; the copy in the bucket |
| `make estimates-due COMPANY_IDS=`, `make estimates-pages TICKERS= WRITE=1` | The agent tier: the listings due a reading, and WallStreetZen's and Finviz's figures past the provider's years, checked against it, as `manual-estimates.csv` rows |
| `make review-backup DEST=`, `make estimates-backup DEST=` | Dump what nothing rebuilds: the review decisions and reported issues; the consensus snapshots |
| `make test`, `make lint`, `make format`, `make typecheck` | Development checks |

The database tests create and use their own database, `rag_db_test`
(`TEST_DATABASE_NAME=` names another, so two checkouts can run their tests
at once); they never touch `rag_db`.

## API

| Prefix | Serves |
| --- | --- |
| `GET /financials/` | Statement lines by period, with breakdowns and both bases (below) |
| `GET /financials/normalized-labels`, `GET /financials/filings` | The lines a company reports, its filings |
| `GET /companies?ticker=`, `GET /companies/search` | One company by ticker, and a search by name or ticker |
| `GET /kpis/`, `GET /kpis/guidance` | KPI series and guidance, each value with its source |
| `GET /splits/` | Stock splits, placed in the fiscal calendar |
| `GET /prices/`, `GET /prices/latest` | Daily prices for a chart over any range, and the last close of several tickers (below) |
| `GET /prices/periods`, `GET /prices/events` | Prices per fiscal quarter or year, and the dates a price chart marks (releases, filings, splits, dividends) |
| `GET /ratios/catalog`, `GET /ratios/periods` | The ratios computed (margins, returns, leverage, liquidity, efficiency, cash flow, growth, payout, valuation) and their series per fiscal quarter, trailing twelve months or year, on both bases (below) |
| `GET /ratios/`, `GET /ratios/latest` | The market ratios (P/E, EV/EBITDA, dividend yield, forward P/E, PEG and the rest) by day for a chart over any range, and the latest of several tickers (below) |
| `GET /estimates/`, `GET /estimates/history`, `GET /estimates/surprises` | The analysts' consensus as known on a day, per fiscal quarter and year, how one period's consensus moved, and each quarter's consensus against its actual (below) |
| `GET /graph/` | A company's entity graph: its segments, product lines, regions and KPI series, the competitors, peers and activities its documents name, every name each goes by, and the edges between them with their years, basis and evidence (`incoming=true` adds the edges other companies point at it; [docs/entity-graph.md](docs/entity-graph.md)) |
| `/admin/...` | Companies, overrides (with CSV export and import), refresh, KPI review, the entity graph's review of relationship mentions (`/admin/graph-review`), data issues, price status (`/admin/prices/status`), estimates status (`/admin/estimates/status`) |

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
- `labels` (optional): Filter by metric labels, comma-separated
- `normalized_labels` (optional): Filter by normalized labels, comma-separated
- `statement` (optional): Filter by financial statement
- `axis` (optional): The member series of one axis
- `breakdowns` (optional): Include each series' breakdowns. Defaults to false
- `short` (optional): A minimal response
- `currency` (optional): `usd` translates a foreign filer's amounts at period-end rates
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
GET /financials/normalized-labels?ticker=AAPL&granularity=quarterly
```

**Parameters:**
- `ticker` (required): Company ticker symbol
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

#### Get Prices
```
GET /prices/?ticker=AAPL&range=1y
```

**Parameters:**
- `ticker` (required): a ticker; one with no prices of its own is served its
  company's first priced listing, and `ticker` in the response says which
- `range` (optional): `1w`, `1m`, `3m`, `6m`, `ytd`, `1y` (default), `5y` or
  `all`, back from the listing's last bar
- `start`, `end` (optional): ISO dates; either replaces `range`
- `interval` (optional): `auto` (default), `1d`, `1w`, `1mo`, `3mo` or `1y`;
  `auto` picks the finest that keeps the range within `max_points`
- `max_points` (optional): 50 to 5,000, default 750
- `adjustment` (optional): `split` (default, on today's share count),
  `total` (dividends reinvested too) or `none` (as traded)
- `fields` (optional): `ohlcv` (default) or `close`

Bars are rows under `columns`, each dated by its last trading day.
`previous_close` is the close before `start`, on the same basis. Apple
across its 4-for-1 split, as traded:

```json
{
  "ticker": "AAPL", "requested": "AAPL", "company_id": 1, "exchange": "Nasdaq",
  "currency": "USD", "source": "yahoo", "range": null,
  "start": "2020-08-27", "end": "2020-09-01", "interval": "1d",
  "adjustment": "none", "previous_close": 506.09, "final_through": "2026-12-24",
  "columns": ["date", "open", "high", "low", "close", "volume"],
  "bars": [
    ["2020-08-27", 508.57, 509.94, 495.33, 500.04, 38888100],
    ["2020-08-28", 504.05, 505.77, 498.31, 499.23, 46907500],
    ["2020-08-31", 127.58, 131.0, 126.0, 129.04, 225702700],
    ["2020-09-01", 132.76, 134.8, 130.53, 134.18, 151948100]
  ]
}
```

With the default `adjustment=split`, August 28 closes at 124.8075 on 187,630,000
shares. Every response carries an `ETag`; a repeat request that sends it back
in `If-None-Match` gets a 304.

#### Get Latest Prices
```
GET /prices/latest?tickers=AAPL,MSFT
```

Up to 100 tickers. Each one's last close, the close before it on the same
share count, and the change:

```json
[
  {"ticker": "AAPL", "requested": "AAPL", "company_id": 1, "currency": "USD",
   "date": "2026-12-24", "close": 345.67, "previous_date": "2026-12-23",
   "previous_close": 342.43, "change": 3.24, "change_percent": 0.9462,
   "provisional": false}
]
```

#### Get Prices per Fiscal Period
```
GET /prices/periods?ticker=AAPL&granularity=quarterly
```

`granularity` is `quarterly` (default) or `yearly`; `adjustment` as above.
One row per closed fiscal quarter or year, on the period ends `/kpis/` and
`/financials/` use, so price lines up with their charts:

```json
{"fiscal_year": 2020, "fiscal_quarter": 4, "period_start": "2020-06-28",
 "period_end": "2020-09-26", "close_date": "2020-09-25", "close": 112.28,
 "average_close": 108.25663, "high": 137.98, "low": 87.82,
 "volume": 10866728800, "trading_days": 63}
```

#### Get Price Events
```
GET /prices/events?ticker=AAPL&start=2020-08-01&end=2020-09-30
```

`kinds` (optional, comma-separated) narrows to `earnings`, `filing`, `split`
and `dividend`. Each event has its date, fiscal period, a label and, where
it has one, a URL:

```json
{"date": "2020-08-31", "kind": "split", "fiscal_year": 2020, "fiscal_quarter": 4,
 "label": "4-for-1 split", "new_shares": 4.0, "old_shares": 1.0}
```

#### Get Ratios per Fiscal Period
```
GET /ratios/periods?ticker=AAPL&granularity=yearly&ratios=roe,gross_margin
```

`granularity` is `quarterly`, `ttm` (trailing twelve months, keyed by its
last quarter) or `yearly`, and every ratio of it is returned when `ratios`
is left out; `GET /ratios/catalog` lists them with their formulas, inputs
and granularities. `basis=original` computes every period from the inputs
as first printed. `components=true` adds the two figures each value
divides and every input row it read, with its source:

```json
{"ratio": "roe", "label": "Return on equity", "category": "returns",
 "unit": "percent", "granularity": "yearly", "basis": "restated",
 "values": [{"fiscal_year": 2024, "fiscal_quarter": 0,
             "period_end": "2024-09-28", "value": 157.41,
             "original_value": 157.41, "currency": null}]}
```

#### Get Market Ratios by Day
```
GET /ratios/?ticker=AAPL&ratios=pe,ev_ebitda&range=5y&stats=true
```

Each trading day's close over the figures known that day: the trailing
twelve months as the filings published by then give them, from the day
after each earnings release, on today's share count. `basis=restated`
reads every period as the statement tables show it now, as most
providers' charts do. `range`, `start`, `end`, `interval` and
`max_points` sample as `/prices` does (the bucket's last bar), rows are
arrays under `columns`, a null is a day with no base or a denominator at
or below zero, and `bases` lists the days in the window on which a base
changed (a period taking effect, a dividend going ex):

```json
{"ticker": "AAPL", "currency": "USD", "basis": "as_known", "interval": "1mo",
 "columns": ["date", "pe", "ev_ebitda"],
 "rows": [["2021-12-31", 31.6524, 24.7537], ["2022-01-31", 28.9851, 22.7051]],
 "bases": [{"effective_date": "2026-11-12", "fiscal_year": 2026, "fiscal_quarter": 4, "approximate": false}],
 "stats": {"pe": {"min": 20.4615, "max": 42.602, "mean": 31.6957, "median": 31.7886, "p25": 28.0066, "p75": 35.5915, "percentile": 90.0398}}}
```

The forward ratios divide the same close by the analysts' consensus as
known that day, on the same share count (docs/estimates.md, section 12):
`forward_pe` by the next twelve months' EPS, a blend of the first two
fiscal years whose results are not out, `forward_pe_fy1` and
`forward_pe_fy2` by each year alone, `peg` by the expected yearly EPS
growth as well (to the furthest fiscal year the consensus names, else
the five-year rate), `forward_ps` and `forward_ev_sales` by the twelve
months' revenue, and the `expected_*` growth rates are the consensus
itself. A day whose newest consensus was last seen more than 120 days
before has none, so the archive's gaps (2017 for every company) stay
gaps. The consensus is mostly on the analysts' adjusted basis, where
`pe` divides by GAAP EPS: `GET /estimates/surprises` says which basis a
company's actuals follow.

`GET /ratios/latest?tickers=AAPL,MSFT` gives each ticker's market ratios
on its last bar beside its trailing-twelve-month ratios at their latest
quarter. Both send an `ETag`, and values keep six significant digits.

`GET /admin/prices/status` lists every priced listing with its last bar,
how far it is behind its exchange, and the error of a run that failed or was
refused: the place to see whether the schedule is running.

### Analyst estimates

The consensus a ticker's analysts held on a day (by default the last day
stored), per fiscal quarter and year whose results were not out yet. EPS
is on today's share count; `period_end` is the company's own, and
`provider_period_end` the month end the provider dated it by:

```
GET /estimates/?ticker=AAPL
GET /estimates/?ticker=AAPL&as_of=2026-11-26
```

```json
{"ticker": "AAPL", "requested": "AAPL", "as_of": "2026-12-26",
 "next_earnings": "2027-01-28", "next_earnings_estimated": true,
 "estimates": [{"metric": "eps", "period": "year", "fiscal_year": 2027,
                "fiscal_quarter": 0, "period_end": "2027-09-26",
                "provider_period_end": "2027-09-30", "mean": 9.43394,
                "low": 8.16, "high": 10.28, "analysts": 40, "currency": "USD",
                "as_of": "2026-12-26", "origin": "provider", "source": "yahoo"}]}
```

`GET /estimates/history?ticker=AAPL&metric=eps&fiscal_year=2027&fiscal_quarter=0`
lists every snapshot of one period by day, and for a quarter its actual;
`fiscal_quarter=0` is the year, and `metric=eps_growth_long_term` takes no
period. `GET /estimates/surprises?ticker=AAPL` lists each quarter's final
consensus against the provider's actual, both on today's share count,
beside the company's own GAAP and non-GAAP diluted EPS, and `basis`, the
one the actual follows. `GET
/admin/estimates/status` lists every series as the last
`make estimates-ingest` left it, `missing` for a priced listing never
stored, and `due`, the listings whose pages the agent tier should read.
A fiscal year past the provider's two, and the long-term growth rate,
come with `origin` `manual`: read from a public page on the day in
`as_of`, with its `source_url` and `quote` (docs/estimates.md, section 11).
