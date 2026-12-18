# KPI ingestion and normalization pipeline: design

> **Status.** This is the design the KPI pipeline was built from; AGENTS.md
> ("KPIs from untagged documents") describes what runs today. Some pieces
> below were designed and never built: `make ir-discover`, `make
> documents-audit`, `make extract-snapshot` / `extract-compare`, the
> `ir-documents.csv` manifest and the Playwright fallback. IR documents are
> read by `make documents-ingest SOURCES=ir` from
> each company's `ir-sources.csv` (`migrations/data/companies/<ticker>/`), whose kinds (`q4`, `links`, `template`,
> `page`) are listed in AGENTS.md; parser regressions are checked with the
> golden fixtures in `tests/filings/parsers/doc_tables/`.

## Context

The existing pipeline covers what XBRL tags: the face statements and segment notes of 10-K and 10-Q filings. It misses four kinds of data that are not tagged:

- operating KPIs in MD&A (ARR, net revenue retention, DAUs, subscribers, same-store sales, RevPAR, backlog, unit volumes);
- non-GAAP measures (adjusted EBITDA, free cash flow, adjusted EPS);
- earnings releases, where only the 8-K cover is tagged and Exhibit 99.1 is plain HTML;
- guidance, and what IR decks and supplements add.

The goal is clean, normalized quarterly and yearly series with no gaps, for the 21 companies in `migrations/data/company-ids.csv`, over their full history. The pipeline must run on the Mac and on a Linux server, each with its own Postgres.

Decisions:

| Question | Decision |
| --- | --- |
| Sources | EDGAR first; IR sites where EDGAR falls short |
| Language model | Local, no hosted API. Mac has 32 GB; the server has a GPU with 24 GB or more |
| Coverage | Current 21 companies, full history |
| Machines | The Mac with its Postgres; a GPU server as model compute it calls (revised 2026-12-01, see [kpi-at-scale.md](kpi-at-scale.md#decided)) |
| Guidance given only on calls | Transcripts are in scope, from public data only: company IR sites, web archives, and local transcription of webcasts. No paid provider |
| Storage | Separate KPI tables, same series shape as `/financials` |

## Implementation status

The first pass is on the `feature/kpi-pipeline` branch. [AGENTS.md](../AGENTS.md#kpis-from-untagged-documents) has the commands and the operating loop. [kpi-at-scale.md](kpi-at-scale.md) describes how extraction keeps improving in production and what changes for a thousand companies.

| Piece | State |
| --- | --- |
| Document store, EDGAR discovery and fetch | Built. 8-K earnings exhibits (Item 2.02, legacy Item 12, Regulation FD filings beside them) and results 6-Ks |
| MD&A sections | Built for 10-Qs and 10-Ks (not 20-F): the section of each filing the XBRL ingest attached, stored as HTML and read by the same table parser. Ingested for Alphabet only so far: 72 filings from 2009 |
| Tagged facts outside the statements | Built: EDGAR's company-facts API, one document per filing, matched by concept. Gives revenue backlog (remaining performance obligations) for every filer that tags it. Ingested for Alphabet only so far |
| IR fetch | Built for Q4 Inc sites through their public feed, with an honest User-Agent. Tried on Netflix only: 209 documents, including 67 transcripts and 44 workbooks |
| Table parser (HTML and XLSX) | Built. 1,129 of 1,143 period columns resolved on 36 sampled exhibits from 15 companies |
| KPI catalog, mappings, refresh stages | Built: `kpi_facts_normalized`, `quarterly_kpis`, `half_yearly_kpis`, `yearly_kpis`, `kpi_guidance` |
| Churn and engagement | Built as their own categories, global for every company. From tables: Netflix churn 2003 to 2011, SoFi members and products. From prose through the model: Netflix hours viewed (half-yearly, three halves), Meta daily active people (one quarter). Palantir's customer count and retention were not found in its release text |
| Source of every value | Built: `source_url` and `source_quote` on every row; `source_link` with a text fragment in the API |
| Diagnostics `17`, `/kpis` API | Built |
| Local model tier (`make kpi-propose`) | Built, then reworked after measuring it (2026-11-28). The model (Qwen3 14B on `llama-server`) is shown candidate sentences, not documents, and deterministic checks decide what is kept. On the golden set (`make kpi-eval`: 29 documents, 63 required facts) it finds 62, 98% recall, and 66 of the 78 proposals it keeps are right, 85% precision; 10 of the 12 wrong ones are one pattern, a sequential change reported beside the year-over-year one in Alphabet's 2007-2014 boilerplate, which is read by pattern instead; a worked example in those two KPIs' descriptions cuts that pattern from 10 wrong to 2 at the cost of two right facts, for 94% precision and 95% recall overall. The first design (whole passages in, quotes out) scored 84% precision and 59% recall on the same set (37 facts found, 30 of its 75 raw proposals dropped by grounding), at 84 seconds a passage where the new one takes 17 seconds a request. On an M1 Pro the model reads about 100 tokens a second and writes about 10: full history for the 21 companies is an estimated 26 hours, down from 71, and about 54 minutes for the median company. A GPU server should be several times faster; not measured |
| Guidance | Stage built. Ten NVIDIA revenue-outlook rows entered by hand with verified quotes, and five Netflix rows from the model, reviewed |
| Company mappings | Netflix, NVIDIA, Uber and Alphabet tuned. The other companies run on the global mappings, plus one row for Walmart. Alphabet: TAC from 2008 with its split to 2019, TAC rate to 2019, paid clicks and cost-per-click growth from 2015, impressions and cost-per-impression growth from 2017, employees from 2014, capital expenditures from 2003, revenue backlog from 2019 |
| UI | Built in `stonks-ui` on `feature/kpi-view`: `/<ticker>/kpis` draws each KPI with its source quote and link, and guidance beside its result |
| Playwright, Wayback lookup, Whisper, PDF tables, slide images | Not built |

First results, on a copy of the database:

- **Anchors.** Release revenue, operating income and net income match the XBRL quarter within 0.5% in 2,681 of 2,765 comparisons (97.0%) across 18 companies. Of the 84 misses, 40 are Moody's net income and 15 are S&P Global; both need company mappings.
- **Series.** 58 KPI series with 2,095 quarterly values outside the anchors. Netflix: paid memberships, net additions and ARM by region, free cash flow from 2002. NVIDIA: non-GAAP gross margin, operating expenses, operating income, net income and EPS, the earliest from 2007. Uber: MAPCs, trips, gross bookings by segment, adjusted EBITDA from 2018.
- **SoFi, ASML and TSMC.** SoFi matches XBRL in all 50 comparisons. ASML has 291 documents back to 2002 but no quarterly XBRL to check against. TSMC has only 18 readable exhibits, from 2023 on, and its presentations are slide images: its older results sit inside the main 6-K document, which discovery does not read, so its IR management report is the source to add.
- **Cross-checks it surfaced.** Uber's Q4 2020 revenue is $3,165 million in the release and $2,226 million in `quarterly_financials`; Netflix's Q4 2011 release and 10-K differ by $9 million of operating income. Both are open.

Where the build differs from the design below:

- **No separate `document_columns` stage.** Periods are placed inside `kpi_facts_normalized`, from the header and the fiscal calendar. The XBRL anchors are used for one thing only: reading a table that states no scale. Which print is the value needs no check, since the statement tables' figure takes its slot (`statements.py`).
- **`kpi-mappings.csv`**, not `kpi-mapping-overrides.csv`. A mapping to the KPI `ignore` drops what it matches, and a bounded mapping falls through outside its bounds.
- **A cell whose period had not ended at publication is dropped.** Forecast columns in tables are therefore not read as guidance yet.
- **IR documents are listed from the feed directly**; there is no `ir-documents.csv` manifest. `source_documents` with the blob store is the record.
- **`document_cells` carries no indent, total flag or continuation link.** A continued table inherits its headers in the parser instead.
- **The model reads candidate sentences, not documents.** Section 4 below describes the first design: whole passages in, verbatim quotes out. Measured on the Mac it cost half a minute per passage before any answer and produced most of the false positives. Now code selects the sentences that name a KPI (`quote_pattern` on its definition) and print a number, the model answers by sentence number, and four deterministic checks decide what is kept. [AGENTS.md](../AGENTS.md#kpis-from-untagged-documents) describes it and `make kpi-eval` scores it against a hand-checked golden set.
- **Boilerplate sentences are read by pattern.** A sentence a company repeats every quarter is matched with a regular expression and checked by the same grounding (`method` `pattern`): Alphabet's paid clicks, cost-per-click and headcount for 2004 to 2014, 106 values, kept in `kpi-manual-facts.csv` since no run regenerates them.

## Can EDGAR supply everything?

No. It supplies most of it, and it is the only source with full history. [kpi-source-audit.md](kpi-source-audit.md) has the per-company findings this section rests on.

| Data | On EDGAR | Gap |
| --- | --- | --- |
| MD&A KPIs | 10-K Item 7, 10-Q Part I Item 2, 20-F Item 5 | None |
| Earnings releases, non-GAAP reconciliations | 8-K Item 2.02, Exhibit 99.x; 6-K for TSMC and ASML | None since about 2003 |
| Written guidance | In the release, shareholder letter or CFO commentary | Guidance given only on the call |
| Decks and supplements | Only when furnished, often as slide images | Many are never furnished |

So the design has two sources: EDGAR, and company IR sites for transcripts, decks and supplements. IR sites usually keep only a few recent years, so they add recent extras and cannot give full history; the Wayback Machine recovers some of what they removed. Phase 0 measures the real gaps per company before any IR work starts.

## Design principles

These carry the existing pipeline's rules over to documents.

1. **Deterministic first.** HTML tables are parsed by code. The model only reads what code cannot: prose, transcripts and slide images.
2. **The model proposes, git decides.** Local model output is not bit-identical between a Mac and a GPU server. So a model result never goes straight into the database: accepted results are rows in a CSV in git, and the refresh reads only that CSV. Both machines rebuild the same state from sources plus CSVs, as today.
3. **Raw stays raw.** Document bytes and extracted cells are never edited. Every correction is a row in a CSV, applied by the refresh.
4. **A series is one definition.** A KPI whose definition changed is two series with a marked break, never one spliced series. "No gaps" means no missing period between a KPI's first and last reported period.

## Architecture

```mermaid
flowchart TD
    edgar[EDGAR: 8-K exhibits, MD&A, 6-K] --> docs
    ir[IR sites: transcripts, decks, supplements] --> docs
    docs["source_documents + blob store"] --> tables[Table extractor, deterministic]
    docs --> llm[Local model, proposes]
    tables --> facts[document_cells]
    llm --> accepted["raw.kpi_prose_facts + review.kpi_fact_decisions"]
    facts --> cols[document_columns: periods confirmed against XBRL]
    xbrl[financial_facts_normalized] --> cols
    cols --> norm[kpi_facts_normalized]
    accepted --> norm
    csv["kpi-definitions.csv, kpi-mapping-overrides.csv"] --> norm
    norm --> q[quarterly_kpis]
    norm --> y[yearly_kpis]
    norm --> g[kpi_guidance]
```

### 1. Document store

New package `filings/documents/` (`discover.py`, `fetch.py`, `store.py`).

- **`source_documents`** (raw table): company, source (`edgar`, `ir`), accession and exhibit type or URL, form type, 8-K items, document type (release, letter, commentary, deck, supplement, mdna, transcript), filing date, sha256, content type, image-only flag.
- **Blob store**: bytes on disk under `DOCUMENT_STORE` (default `~/.edgar/_documents`), at a path derived from the sha256. Not in Postgres, and no machine path in the database.
- **Not in `filings`.** 8-Ks stay out of that table: every diagnostic and `corrected_periods` in [fiscal_periods.py](../filings/fiscal_periods.py) read it, and each row votes on the company's fiscal-year naming.
- **EDGAR discovery** uses edgartools APIs already installed and unused: `Filing.attachments`, `Attachments.exhibits`, `find_earnings_exhibits` in `edgar/earnings.py`. Fetch exhibits one by one (a full submission embeds every slide image). Store every 8-K's items and classify later; the items metadata is unreliable before 2011.
- **MD&A** comes from `TenK`/`TenQ`/`TwentyF` `sections`, stored as one document per filing section.
- EDGAR documents can be refetched on either machine. IR documents cannot be relied on (URLs rot), so their blobs are the primary copy and need a backup: `make documents-backup`, and rsync between the machines.

### 2. Table extraction

New package `filings/parsers/doc_tables/` (`grid.py`, `headers.py`, `periods.py`, `values.py`).

It builds on edgartools' generic `parse_html` and `TableNode` cells (with colspan and rowspan). It does not use `EarningsRelease.to_facts_dataframe`: that reads period headers in a few fixed phrasings only, guesses units from the label (subscriber counts come out as USD), keeps one scale per table and reads a "(1)" footnote as -1.

Each cell becomes a row of **`document_cells`**: document, table index and title, row index, row label, row path (section headers above it), indent, total flag, column index, column header, column kind, printed span, printed period end, raw cell text, value, unit hint, scale, footnote mark.

Rules the parser must hold:

- Scale and unit are per row ("in millions, except per share, percentages and subscribers in thousands").
- Columns are classified: a period, or a non-period column such as "% change", "constant currency" or basis points, which is kept apart.
- The span is stored as printed. Costco prints 12, 16 and 36 weeks; trailing-twelve-month and prior-quarter columns exist.
- A table continued in the next `<table>` is linked to its first part.
- Row ids are a hash of sha256, table, row and column, so a parser change reproduces the same ids where nothing moved. `document_cells` is a parser product, rebuilt from the blob store with no network (`make documents-extract`).

### 3. Period resolution

A refresh stage, `document_columns`, not part of extraction. Extraction then stays a pure function of the bytes, and a period never goes stale when an XBRL override changes.

1. The column header gives period end and span. A new pure function `period_of(period_end, span, year_ends, offset)` in [fiscal_periods.py](../filings/fiscal_periods.py) gives fiscal year and quarter. The existing `_position` cannot be used as is, since it rejects Q4 for non-annual forms.
2. GAAP rows in the same document (revenue, net income) are tied to `financial_facts_normalized`, duplicates included, to confirm the column's period and scale. A column is `confirmed`, `header_only` or `unresolved`.
3. A KPI-only table with no GAAP row inherits its columns from a sibling table of the same document with the same headers.
4. A release is filed before its 10-Q, so its columns start as `header_only` and confirm themselves on a later refresh.

Headers must work alone where no anchor exists: documents before 2009, and the quarters of TSMC and ASML, which file no 10-Q.

### 4. Local model extraction

Used for MD&A prose, shareholder letters, guidance paragraphs, transcripts, PDF pages and image-only slides.

- **Runtime**: llama.cpp's `llama-server` on both machines (Metal on the Mac, CUDA on the server). It serves an OpenAI-compatible endpoint, so the existing `openai` package calls it with a `base_url`. Settings: `KPI_LLM_BASE_URL`, `KPI_LLM_MODEL`. Output is constrained to a JSON schema.
- **Why not Ollama**: its default context window is small and a longer prompt is cut without an error, which would silently drop KPIs from a long MD&A section; `llama-server` takes the context size as a start-up flag. It also loads a named model file, so both machines check the same file by hash. Reported speed differences are modest and inconsistent. The pipeline only knows the `base_url`, so Ollama still works for trials, and vLLM can replace `llama-server` on the server if the backfill proves slow.
- **Prompt length is checked in code**: a document longer than the configured context is split by section before it is sent, and a request that would not fit fails loudly.
- **Model**: chosen by score on our own golden set, not by name. Candidates that fit 24 GB today: Qwen3-VL 32B, a 27B to 31B general model with vision (Gemma 4, Qwen 3.x), and NuExtract3, a 4B extraction specialist that leaves the Mac plenty of headroom. The exact model files need checking at build time; the guides I found disagree on names and versions.
- **Each candidate carries** KPI, period, value, unit, kind (actual or guidance) and a verbatim quote.
- **Grounding, in code**: the quote must be in the document and the number in the quote. That does not catch a wrong period or metric ("added 18.9M" against "reached 301.6M"), so a candidate is also checked against a second print of the same KPI and period, in a table or another document.
- **Acceptance**: `make kpi-propose` inserts candidates into `raw.kpi_prose_facts`; `make kpi-accept` and the review page (`/<ticker>/kpis?review=1`) decide them in `review.kpi_fact_decisions`. The database is their only copy (`make review-backup`). Grounded and corroborated candidates are accepted automatically. Single-source ones are listed by a diagnostic and decided in review. Slide-image candidates have no quote to check, so they always need corroboration or review.
- A cache keyed by document sha256, prompt version and model only saves time. Nothing depends on it.

### 5. Catalog and mapping

Three new CSVs in `migrations/data/`, loaded by [seed_overrides.py](../filings/scripts/seed_overrides.py) (one `parse_*` function and `TABLE_CHOICES` entry each):

- **`kpi-definitions.csv`**: company (0 for global), KPI key, normalized label, category (operating, non-GAAP), unit, aggregation, first and last reported period, definition note. A redefined KPI gets a new key.
- **`kpi-mapping-overrides.csv`**: company, document type, table title, row path and row label to match; KPI, axis, member, scale, unit and sign to set; bounded by period and by document period, like fact overrides.
- **`kpi-manual-facts.csv`**: figures entered by hand or read by a one-off pattern. The model results from section 4 are not a CSV: they live in `raw.kpi_prose_facts`, decided in `review.kpi_fact_decisions`.

Aggregation decides how periods are derived:

| Aggregation | Examples | Q4 when not printed | Year |
| --- | --- | --- | --- |
| `flow` | adjusted EBITDA, FCF, unit volumes, bookings | Year minus nine months | As printed, else four quarters |
| `stock` | subscribers, ARR, backlog, store count | The year-end value | The year-end value |
| `rate` | net revenue retention, same-store sales growth, margins | Never derived | Only as printed |
| `average` | DAUs, RevPAR, ARPU | Never derived | Only as printed |

Mapping is the agent loop the XBRL overrides already use: a diagnostic lists unmapped row labels by frequency, and the rows are written to the CSV and reviewed in git. The model may suggest rows; it never writes them.

### 6. Refresh stages

Declared in the `KPIS` record of [filings/kpis/stages/](../filings/kpis/stages/__init__.py) with the config tables they read, registered in [schemas.py](../filings/core/schemas.py) (`TABLES`, `OVERRIDE_TABLES`, `DERIVED_TABLES`, `PRIMARY_KEYS`), code in `filings/kpis/stages/`. They form a `kpi` group that is written in its own transaction, so a KPI failure cannot block the financial statements.

| Stage | Does |
| --- | --- |
| `document_columns` | Resolves and confirms each table column's period (section 3) |
| `kpi_facts_normalized` | Applies mappings, canonical units and scale, merges accepted model facts, deduplicates across prints |
| `quarterly_kpis` | Year-to-date to quarters and Q4 by aggregation kind; reuses `reduce_series` in [ytd.py](../filings/refresh/stages/quarterly/ytd.py) for flows |
| `yearly_kpis` | Annual layer |
| `kpi_guidance` | Section 7 |

Dedup follows the existing rule: the period's own document wins, then the later one. A later print fills a period the own document left out, which is what closes gaps: each quarter is printed in its release, its 10-Q, the next quarter's release and the release a year later. A later print at another value is a restatement, kept as a duplicate and listed by a diagnostic.

A KPI computed from XBRL (FCF as operating cash flow less capital spending) is its own key with `source_type = 'derived'`. It never fills a company-reported series, since company definitions differ.

Non-GAAP reconciliation tables give two checks for free: the adjustments must add up to the measure, and the GAAP starting row must equal the XBRL value.

### 7. Guidance

`kpi_guidance`: company, KPI (or the financial line's normalized label), target fiscal period, issued date, low, high, point, basis (GAAP or non-GAAP), source document and quote. Every issue is kept, so a target period has a revision history, and the latest one before the period's results is the one to compare with the actual.

Sources, in order: tables in releases (deterministic), prose in releases, letters and commentary (model), then call transcripts (model).

**Transcripts** come from company IR sites (section 8), with no paid provider. They are needed only where guidance is given on the call and nowhere in writing, which is a minority of the 21 companies: most put their outlook in the release, letter or CFO commentary that EDGAR already carries. Phase 0 lists, per company, whether guidance is written, and whether the IR site posts a transcript.

A call is collected from public data only, trying each of these in turn:

1. The transcript the company posts on its IR site.
2. The same page in the Wayback Machine, when the site has removed it.
3. The webcast replay, transcribed locally with Whisper (`whisper.cpp` or `faster-whisper`, both run on macOS and Linux). Replays expire within weeks to a year, so this mostly works going forward: the server's cron captures each new call's audio while it is up. Audio capture is per webcast platform, and a transcript made this way has no speaker names.
4. Otherwise the call is a named gap for that company and quarter.

A Whisper transcript can mishear a number, so guidance taken from one is never accepted on its own: it needs a second source or review, like a slide image.

Not used: paid transcript APIs, and third-party transcript sites (Seeking Alpha, Motley Fool), whose terms forbid scraping.

### 8. IR sites

Two CSVs in `migrations/data/` split discovery from the record:

- **`ir-sources.csv`**: company, index page URL, link pattern, document type. One row per page worth watching (the events page, the quarterly results page).
- **`ir-documents.csv`**: company, URL, document type, fiscal period, published date, sha256. This manifest is the reproducible record; the refresh and the fetcher read only this.

`make ir-discover` reads each index page with `requests` and the HTML parser edgartools already ships, and proposes new manifest rows; they are reviewed in git like any override. For older documents a site has removed, it queries the Wayback Machine's index for the same URL patterns. The fetcher then downloads each manifest URL once and checks the hash.

This is a link harvester over configured pages, not a general crawler. Most of the 21 IR sites run on Q4 Inc, whose public `/feed/FinancialReport.svc/GetFinancialReportList` JSON lists every document with its type, so one adapter covers them. Several sites reject plain HTTP clients behind Cloudflare or Akamai (Costco, TSMC, Broadcom, ASML, Tesla); for those, `ir-discover` uses a headless browser (Playwright, which runs on both machines), with the Wayback Machine's raw copies as the fallback. `ir-sources.csv` marks which pages need it. The fetcher identifies itself and keeps to one request at a time per site, as the EDGAR fetcher does.

PDF text comes from `pypdf`, already installed through LlamaIndex and promoted to a direct dependency. A PDF page and a transcript are both prose for the model, so no PDF table parser is needed. Rows are added only for a company and KPI, or a company's guidance, that phase 0 shows EDGAR lacks.

### 9. Diagnostics and the stop condition

New files from `sql/diagnostics/17_*.sql`, run by the existing `make diagnose COMPANY_IDS=...`:

- quarters with no release or MD&A document;
- unmapped row labels by frequency;
- columns left `unresolved` or `header_only` after the 10-Q arrived;
- missing periods inside a KPI's reported window;
- prints that disagree;
- four quarters against the year for flows;
- reconciliations that do not add up or do not tie to XBRL;
- one period off beside its neighbours (the analog of `16`);
- model candidates that failed grounding or have a single source;
- guidance with no actual.

Stop when, for a company, every query is empty or each remaining row is explained by naming the document. A new section in [AGENTS.md](../AGENTS.md) describes this loop.

### 10. API

`api/kpis.py`: `GET /kpis` returns the `FinancialMetricResponse` series shape with a `source_document` in place of the filing. `GET /kpis/guidance` returns targets with their revisions. The UI work in `stonks-ui` (a KPI view, units other than currency) is the last phase.

### 11. Running on both machines

- New commands: `make documents-audit`, `documents-ingest`, `documents-extract`, `ir-discover`, `kpi-propose`, `extract-snapshot`, `extract-compare`, `documents-backup`. Refresh and diagnose are the existing targets.
- Server packaging fixes found on the way: `.dockerignore` excluded the CSVs the loader needs and compose passed no `EDGAR_IDENTITY` (both fixed since), `~/.edgar` has no volume, and `make db-start` uses Homebrew. Add a `llama-server` service with the GPU to compose.
- Scheduling is cron on the server calling the make targets. No job queue.
- Either machine can run the model. Results reach a database only through the CSV in git, so the two never diverge.

## New technology

| Added | Why |
| --- | --- |
| llama.cpp `llama-server` and one open-weight model | The local model you chose; one runtime for macOS and Linux |
| `pypdf` as a direct dependency | IR PDFs; already installed |
| `openpyxl` as a direct dependency | IR workbooks, the best machine-readable KPI source for six companies |
| Playwright, only for pages marked in `ir-sources.csv` | IR sites that block plain HTTP or render lists in JavaScript |
| Whisper, local | Calls with no posted transcript |

Everything else is reused: edgartools and its HTTP cache, polars and the refresh framework, the override loader, hashed ids ([ids.py](../filings/core/ids.py)), unit and rounding rules, snapshot and compare, the diagnostics runner, Alembic (migration `0009`), FastAPI, and the `openai` client.

Not added: a paid data provider, a general crawler, a PDF table parser, a job queue, a vector store. Playwright and Whisper are built only for the companies phase 0 shows need them. The RAG code is not involved.

## Build order

The first milestone is 8-K release tables through to `quarterly_kpis` for Netflix, NVIDIA and Uber, with no model. That covers a calendar year, a 52/53-week year, non-GAAP measures and operating KPIs.

| # | Step | Size |
| --- | --- | --- |
| 0 | `documents-audit`: per company and quarter, which exhibits exist, HTML or images; per company, whether guidance is written, whether the IR site posts transcripts and how far back, and whether it answers a plain HTTP client; score candidate models on a small golden set | S |
| 1 | Migration `0009`, schemas, `source_documents`, blob store, EDGAR discovery and fetch | M |
| 2 | `doc_tables` parser with golden fixtures, `extract-snapshot`/`extract-compare` | L, the main risk |
| 3 | `period_of`, `document_columns` | M |
| 4 | KPI CSVs and loader, `kpi_facts_normalized`, `quarterly_kpis`, `yearly_kpis` | M |
| 5 | Diagnostics, AGENTS.md section; first milestone done | M |
| 6 | All 21 companies; MD&A sections; 6-K and 20-F | M |
| 7 | Local model tier, `kpi-propose`, accepted-facts CSV | L |
| 8 | Guidance from releases and letters | M |
| 9 | IR sources and manifest, `ir-discover` with Wayback lookup and the Playwright fallback; posted transcripts, PDFs, slide images | L |
| 9b | Webcast capture and Whisper transcription, for the companies with call-only guidance and no posted transcript | M |
| 10 | `/kpis` API, UI, server packaging and cron | M |

## Verification

- **Unit tests, no Postgres** (`pytest tests/filings`): trimmed HTML fixtures for merged headers, split date rows, "except per share", a % column, a "(1)" footnote and dashes; `period_of` on Costco's and NVIDIA's calendars; each stage through `tests/filings/refresh/builders.py`; the grounding function.
- **Extraction regression**: `make extract-snapshot` before a parser change and `extract-compare` after, on the first, middle and latest release per company, modelled on [parser_parity.py](../filings/scripts/parser_parity.py). About ten hand-checked golden cell sets.
- **End to end**: `make documents-ingest TICKERS=NFLX,NVDA,UBER`, `make documents-extract`, `make refresh COMPANY_IDS=6,7,8` (no `STAGES=`: the statements read the 10-Ks' tagged Q4 EPS from the documents), `make diagnose COMPANY_IDS=6,7,8 FILES=17`, then compare a handful of series against the releases by hand.
- **Two machines**: run the same commit on the Mac and the server and diff `make refresh-snapshot` outputs; they must match.
- **Model**: precision and recall of `kpi-propose` on the golden set, per candidate model, before any result is accepted.

## Known limits

- Past calls of a company that posts no transcript cannot be recovered from public data once the replay is gone. Those quarters, and decks no longer hosted or archived anywhere, stay gaps and are listed per company.
- Transcripts: 9 of 21 companies post them over a long history, three only recently (NVIDIA, AMD, ASML), three partially (Amazon, Moody's, S&P Global), and six never (Apple, Mastercard, Tesla, Broadcom, Costco, Palantir); see [kpi-source-audit.md](kpi-source-audit.md). Apple's call-only guidance since 2020 cannot be recovered from public data.
- Slide-image extraction is the least reliable path and always needs a second source or review.
- 8-K item numbers changed in August 2004 (earnings were under Item 12 before), and earnings releases were not furnished at all before 2003.
- The 21-company curation does not scale to hundreds as is; that would need sector templates for the catalog.

## Sources

- [Best earnings transcript APIs in 2026 (FMP)](https://site.financialmodelingprep.com/market-news/best-earnings-transcripts-and-earnings-calendar-apis-in)
- [The 10 best earnings call transcript tools in 2026 (Dombey Capital)](https://www.dombey.capital/blog/the-10-best-earnings-call-transcript-tools)
- [earningscalls.dev](https://earningscalls.dev/)
- [Alphabet 2025 Q4 earnings call page, with transcript PDF](https://abc.xyz/investor/events/event-details/2026/2025-Q4-Earnings-Call-2026-Dr_C033hS6/default.aspx)
- [NuExtract3 overview](https://www.buildmvpfast.com/blog/nuextract3-open-weight-vlm-structured-extraction-self-hosted-2026)
- [Best local vision models by GPU tier](https://insiderllm.com/guides/vision-models-locally/)
- [Best Ollama models by task and GPU memory](https://cohorte.co/blog/best-ollama-models)
- [Ollama vs llama.cpp benchmarks on Apple Silicon (ModelPiper)](https://modelpiper.com/blog/ollama-vs-llamacpp-benchmark-mac)
- [MLX vs llama.cpp on Apple Silicon, and Ollama's MLX backend](https://yage.ai/share/mlx-apple-silicon-en-20260331.html)
- [Local LLM benchmark, July 2026: Ollama vs vLLM vs llama.cpp](https://plugsky.com/local-inference-benchmark)
- [Ollama vs vLLM vs llama.cpp (DEV Community)](https://dev.to/amareswer/ollama-vs-vllm-vs-llamacpp-which-local-llm-engine-58h6)
