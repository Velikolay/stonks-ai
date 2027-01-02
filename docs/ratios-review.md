# Ratios pipeline: design review and action items

Reviewed 2027-01-02, at `main` b4ed19e, against the live `rag_db` (21
companies). The design is in [ratios.md](ratios.md); this file answers nine
questions the owner asked about it, says what will not hold at thousands of
companies, and lists what to do, in order.

The review was read-only. It read all of
[filings/ratios/](../filings/ratios/),
[filings/db/ratios.py](../filings/db/ratios.py),
[api/ratios.py](../api/ratios.py), the config CSVs, diagnostic `21`, the
docs and the skills; ran `21`, `18` and `22` and every ratios endpoint
against the live database; and spot-checked stored values. Four sub-reviews
covered tests, docs, refresh triggers and the schema, and their main claims
were checked again on live data before they were used here. Nothing in the
repo or the database was changed.

## Verdict

The design is sound and the stored numbers hold up. For 21 companies it is
clean and consistent with the rest of the codebase. It is not ready for
thousands of companies, and the reasons are operational, not mathematical:

1. **Config.** A company's rows replace the global rows, so 357 of the 560
   company rows (64%) only repeat a global row, and the copies drift.
2. **Diagnostics.** `21` prints about 19 standing rows per company and has
   no way to mark a row as explained, so it can never be cleared.
3. **Freshness.** Nothing records what a company's ratios were built from.
   A catalog change, a global config load or a documents ingest leaves
   ratios stale with no marker, and no schedule ingests new filings.
4. **Sectors.** Banks, insurers and REITs get ratios that mean nothing
   (SoFi's free cash flow yield reads -64%). The only tool is hand-written
   `none` rows.

The review found one wrong stored figure (Visa's year-end share count, 1.4%
high) and one real inconsistency (trailing EPS at a fiscal year end is
defined two ways). Both are under question 8.

| # | Question | Rating | Main gap |
| --- | --- | --- | --- |
| 1 | Integration and contracts | Good design, weak at scale | Replace-only config, no sector layer |
| 2 | Database model, implementation | Consistent | Basis modelled three ways; heavy loads |
| 3 | Refresh on input changes | Partly automatic | No freshness record; four events trigger nothing |
| 4 | Onboarding and updates | Manual | 19 of 21 companies needed a file; no filing watcher |
| 5 | Data quality, diagnostics | Good checks, no triage | No acknowledgements, no outside reference |
| 6 | API | Good | No cross-company read; unbounded payloads |
| 7 | Docs and skills | Accurate rules, poor reference | Design history, 14 errors, no ratios skill |
| 8 | Bugs | Two that change values, four smaller | See below |
| 9 | Tests | Good unit tests, thin above them | 31 of 70 ratios untested; no end-to-end test |

## Findings by question

### 1. Integration with statements, KPIs, prices, estimates

**Works.** The ratios read the statements only through two published
frames (`statement_lines`, `year_to_date_lines`), and the architecture test
holds it (`ALLOWED` is empty). Which line feeds which input is config, read
by concept, with alternatives, conditions and year bounds. One split list
(`valuation_splits`) serves closes, per-share figures and estimates. Global
rows alone resolve 87.6% of the configured inputs.

**Does not scale.**

- **Company rows replace global rows.** Apple's file repeats four global
  `dividends_paid` rows to add one `aapl:` concept. Tesla's is 110 rows, 72
  of them repeats. 19 of 21 companies needed a file.
- **Copies drift.** A concept added to the global list later does not
  reach a company that restated the input. 17 company copies lack global
  rows today (six lack the IFRS depreciation concepts). Some are
  deliberate; nothing tells a deliberate omission from drift, and `18`
  skips restated rows by design.
- **No sector layer.** What does not apply is written by hand: 32 `none`
  rows at 15 companies. A 1,000-company universe is about a fifth
  financials and real estate.
- **KPI currency is assumed.** A KPI amount is taken to be in the
  statements' reporting currency (`_kpi_figure` in `inputs.py`), while the
  KPI tables say `usd` for every amount, TSMC's and ASML's included.
  Today's values are right (checked). A KPI mapped from a dollar table for
  a foreign filer would be stored as TWD or EUR with no warning.
- **Each market ratio is defined twice**, as a Python expression for
  period ends and a SQL string for the daily query (`Ratio.daily`), and
  the base's composition in `valuation.py` is a third place. No test
  compares them.
- **The priced listing is implicit**: the lowest ticker id with period
  prices (`first_listing` in `market.py`).

### 2. Database model and implementation

**Consistent.** Layering is clean, every `Stage.reads` is a source or
published table, and `follows` covers all five upstream pipelines. The
write path is house style (company lock, delete plus COPY, one transaction
per group). Migration `0012` follows the edit-in-place convention and the
live schema matches it. Every endpoint query but one is bound by primary
key, so its cost does not grow with the number of companies.

**Inconsistent or costly.**

- **Basis is modelled three ways**: two columns in `ratio_inputs` and
  `period_ratios` (`value`, `original_value`), rows in `valuation_bases`
  (`as_known`, `restated`), and `restated_value` means something else in
  the statement tables.
- **`valuation_bases` is wide**: its 15 figure columns are listed in four
  places (migration, `core/schemas.py`, `db/ratios.py`, `valuation.py`),
  and `approximate_fields` names them as free text.
- **The stage loads far more than it reads.** `ratio_inputs` loads
  `document_cells` (142k rows per company on average) only to date
  releases. Loading is about 65% of the group's time.
- **Keys are unchecked in the database.** `input` and `ratio` have no
  constraint, rows of a key removed from the catalog stay until each
  company's next refresh, and `ratio_input_sources.concept` holds a
  concept, a line key, a KPI key or an input key depending on `source`.
- **A reverse read.** `make prices-ingest` scans `derived.ratio_inputs`
  twice per run for currencies (`ratio_reads` in `db/prices.py`), though
  `RATIOS` publishes nothing.
- **`latest_period_ratios` reads every TTM row** to return the last one
  (34,681 rows for 543).
- **A row's source link belongs to one basis.** Where value and first
  print come from two sources (329 rows), the row carries the first
  print's URL and the API serves it for both.

**Size.** About 5,000 input rows, 5,600 ratio rows and 260 bases per
company: 96 MB, 42 MB and 3 MB today. At 5,000 companies that is about 25
million and 28 million rows and 35 GB, an upper bound since today's
companies have long histories. Each refresh rewrites a company's whole
history.

### 3. Refresh on input changes

| Event | Ratios rebuilt? |
| --- | --- |
| `make ingest`, `make refresh` (any stage of the five upstream groups) | Yes |
| Daily prices ingest | Yes, only companies whose `ratio_reads` hash moved (81 of 84 logged runs refreshed none). A revised exchange rate is in the hash |
| Daily estimates ingest | Yes, only where the base at a closed period's close moved |
| `price-splits.csv` edit | Yes, at the next prices run |
| Documents ingest or extract | **No.** `published_on` and KPI inputs stay stale until a manual refresh |
| `make overrides-load` | **No.** A global load prints `make refresh COMPANY_IDS=0`, which refreshes no company |
| Change to `catalog.py` or a formula | **No.** Daily ratios change at once (SQL at query time); stored period ratios stay old |
| Admin API override edits | **No**, and no flag |

- **No freshness record.** The three tables carry no build time, catalog
  hash or config hash. `config.override_loads.loaded_at` exists and nothing
  compares it. `21` detects a missing quarter, not a stale value.
- **A failed ratios refresh is not retried.** The price and estimate
  hashes are recomputed each run, not stored, so a company whose refresh
  failed waits until its hash moves again (from reading the code; the logs
  show no such failure).
- **Two checkouts can write ratios.** As the schedules are set up, the
  estimates job runs from `~/Git/stonks-ai-estimates` and the prices job
  from the working checkout, each with its own catalog, and rows carry no
  version. The installed agents were not inspected.
- **Cost.** About 2 seconds per company for the ratios group, read-only
  and in memory. `--jobs 4` gives 1.24 times, since stages run in threads.
  5,000 companies would take 2 to 3 hours before writes.

### 4. Onboarding and updates

- **Onboarding is manual and long.** The skill's ratio phase is five steps
  with no worked row. Company rows average 29 per company that has a file.
- **No exit code.** `make diagnose` fails only on a SQL error, so "the
  ratios are done" is a judgment against prose in [ratios.md](ratios.md).
- **Nothing watches for new filings.** Schedules exist for prices,
  estimates and the capture, none for `make ingest` or the documents.
  Broadcom shows the result: its KPI revenue runs to the quarter ended
  2026-11-01 (from the release) while its statements stop at 2026-08-02,
  so its year-end balance ratios are missing. EDGAR was not checked for its
  10-K.
- **Foreign annual filers lag.** TSMC's and ASML's balance sheets stop at
  2025-12-31 while revenue runs to 2026-09-30, so every balance ratio is up
  to a year old. Known, but nothing lists it.
- **A missing `ordinary_per_unit`** (an ADS) is caught by no diagnostic;
  the skill says so.

### 5. Data quality and diagnostics

**Works.** `21` has 23 sections and they are good checks: debt against the
maturity table and the cash flow roll-forward, shares against the weighted
count, EPS against net income over shares, ratios against the KPI of the
same key. It runs in 2 seconds for all 21 companies with no failed section.
`22` already lists Broadcom's missing forward P/E. A scan of the stored
ratios for one-period spikes found only real events (Meta's 2022 enterprise
value, Tesla's 2012 gross margin, Costco's special dividends, Netflix's Q4
2019 tax benefit).

**Does not scale.**

- **No way to acknowledge a row.** `21` prints about 400 standing rows for
  21 companies. All are explained in [ratios.md](ratios.md), but `21` never
  reads `review.data_issues` as `19` does, so they print forever and a new
  row hides among them. At 1,000 companies that is about 19,000 rows.
- **Explanations live in prose**, in a 53k-token file. Rows it marks
  "still to read" have no issue filed: ASML's 2010-2014 long-term debt,
  Moody's 2010, Amazon's 2013, SoFi's 2024, Visa's 2013-2015 interest
  expense. Issues cannot name a ratio at all (`Area` in `api/issues.py`).
- **No outside reference.** Every check compares our data with our data.
  The estimates capture already stores Yahoo's `summaryDetail` nightly
  (market cap, trailing and forward P/E, dividend yield), which would catch
  a wrong split, share count or currency at any scale.
- **No view across companies.** The coverage section prints 200+ rows on
  every run and cannot answer "which ratios are missing for which sector".
- **Blind spots.** A company with no input rows is not listed, and a ratio
  no company has is invisible (`21` takes both lists from the derived
  tables). `21` hardcodes about 40 catalog keys with no test.
- **No "not meaningful" rule.** Moody's return on equity reads 17,255% for
  the TTM to Q1 2015, on equity near zero.
- Two checks [ratios.md](ratios.md) promises are not built (a threefold
  move between neighbours, approximate values per company).

### 6. API

**Works.** Four endpoints with response models, consistent with `/prices`
(ETag, ranges, rows under columns) and `/financials` (`basis`). Catalog 2
ms, Apple's quarterly ratios 35 ms, its whole daily history with three
ratios and stats 229 ms, `/ratios/latest` for all 21 tickers 64 ms. Errors
are right. Every value traces to its inputs and documents with
`components=true`.

**To fix.**

- **No cross-company read.** There is no screen or peer endpoint and
  `period_ratios` has only its primary key. Comp sets are the stated
  purpose of the entity graph.
- **Unbounded payloads.** Apple's quarterly ratios with `components=true`
  are 4.45 MB, with no limit or single-period filter, though the UI asks
  for one period's components.
- **`basis` means two things.** `/ratios/periods` takes `restated` or
  `original`, `/ratios/` takes `as_known` or `restated`, and
  `/ratios/latest` applies `basis` to its market block only.
- **Ticker case.** `/ratios/?ticker=aapl` answers 200 and
  `/ratios/periods?ticker=aapl` 404.
- `ratio_input_sources` has no admin export, unlike the other override
  tables.

### 7. Documentation and skills

**Works.** AGENTS.md is accurate on the rules: counts, thresholds,
endpoints and make targets match the code. `reading-ratios.md` covers all
23 sections of `21`.

**To fix.**

- [ratios.md](ratios.md) is a design history, not a reference. "The plan
  had" and "when it was written" sit beside current rules, with
  measurements from 2026-12-26 (46 inputs and 91,622 rows; now 55 and
  105,327).
- 14 statements contradict the code. The worst: the CSV header omits
  `approximate`, the source list omits `divide`, section 3 says the cash
  conversion cycle has no value without inventory (decision 11 reversed
  it), and the "Known values" tests it lists do not exist.
- 63 of the 70 ratio keys appear nowhere in the docs.
- No procedure to add a ratio or an input, no triage for a daily valuation
  question ("TSMC's P/E looks too high"), and no ratios skill.
- One eval covers ratios (`visa-interest-coverage`); the onboarding eval
  grades no ratio step.

### 8. Bugs

**Change a value.**

1. **Visa's year-end share count is the year's average.**
   `shares_outstanding` falls back to a weighted count before that count's
   fourth quarter is backed out (the resolve loop before
   `fourth_quarter_counts` in `inputs.py`). Fiscal 2026 Q4 reads 1,907.0
   million, the year's figure, where the quarter's own is 1,881.1 million.
   Visa's market cap, enterprise value, P/S and P/B are 1.4% high at each
   fiscal year end and on the daily series after each Q4 release. 22
   fourth-quarter rows, nearly all Visa's, all already marked approximate.
2. **Trailing EPS at a fiscal year end has two definitions.** Period
   ratios sum four quarters; the daily base takes the year's EPS. They
   differ by more than 0.5% in 102 of 402 company-years, and the TTM P/E at
   Q4 differs from the yearly P/E by more than 5% in 11 (AMD's 2017: 342.7
   against 257.0). Only 2 of the 11 are after 2014. The same company can
   show two P/Es for one day.

**Smaller.**

3. **Daily forward ratios are never marked approximate.** 2,618 of 11,049
   forward bases are approximate (archived pages with no stated currency).
   Period forward P/E marks 451 of its 1,523 rows; `/ratios/` and
   `/ratios/latest` read only `valuation_bases.approximate_fields`.
4. **Ticker case** (question 6).
5. **The global-load hint** names company 0 (question 3).
6. **A deleted ticker** leaves its `valuation_bases` and price inputs
   until a refresh that nothing triggers. No orphans today.

Suspected, not reproduced: `ratio_reads` omits `first_bar_date`, which
`valuation_bases` trims by.

### 9. Tests

**Works.** 155 tests. The input rules are well covered: every source kind,
`agrees_with`, `approximate`, year bounds, TTM, split steps, the Q4
back-out, a 53-week year, mixed currencies. The daily SQL runs against
Postgres in CI. The CSV loader is validated in CI.

**Gaps, by risk.**

- **31 of 70 ratios are named in no test**, among them net margin, ROA,
  current ratio, enterprise value, P/S, every EV multiple and every yield.
  All 70 do evaluate on synthetic inputs.
- **No parity test** between a market ratio's expression and its SQL. A
  sign error in either enterprise value definition would pass everything.
- **No end-to-end test.** `run_valuation_bases` is called by no test, and
  nothing asserts on the derived tables after a refresh. The endpoint
  tests mock the database.
- **`21` has no behavioural test** (the graph's diagnostic has one).
- **No pinned real values**, though [ratios.md](ratios.md) lists them. The
  snapshot compare covers the ratio tables but is manual and not in CI.

## Action items

Each is one PR unless noted. "Snapshot" means `make refresh-snapshot`
before, `make refresh-compare` after, equal except the rows named. None is
started.

### P0: before adding companies in bulk

| # | Action | Where | Done when |
| --- | --- | --- | --- |
| 1 | **Additive company rows.** A `mode` column on `ratio-input-sources.csv`: blank replaces (today), `add` joins the global alternatives, `drop` removes one global row. Rewrite the 19 company files, promote the standard concepts they repeat to global, and list in `18` a company copy that lacks a global row | `sources_of` in `filings/ratios/inputs.py`, `filings/scripts/seed_overrides.py`, `migrations/versions/0012_add_ratios.py`, `sql/diagnostics/18_override_coverage.sql`, AGENTS.md | Snapshot equal; company rows fall by about 350 |
| 2 | **Acknowledge `21` rows.** Add area `ratio` to `review.data_issues`; each section of `21` drops a row a dismissed issue names, as `19` does; `make diagnose STRICT=1` exits non-zero on any row left. Move the explained rows out of `docs/ratios.md` into dismissed issues and file the "still to read" ones as open | `api/issues.py`, `sql/diagnostics/21_ratios.sql`, `filings/refresh/parity/diagnose.py`, review-company skill | `21` prints only open rows; onboarding has an exit code |
| 3 | **Record each build.** `derived.ratio_builds`: company, built at, catalog hash, config hash, the prices and estimates `ratio_reads` hashes. A `21` section lists companies older than their catalog, config or documents; `make refresh STALE=1 STAGES=ratios` rebuilds only those; the ingests retry a company whose stored hash lags; fix the load hint | `filings/ratios/stages.py`, `filings/refresh/pipeline.py`, `0012`, `filings/scripts/{prices,estimates,seed_overrides}.py` | Editing a formula lists all 21 companies as stale; a refresh clears it |
| 4 | **Watch for filings.** A daily job reads each company's EDGAR submissions file (already read by `filings/entities/`) and runs ingest, documents and a plain refresh for those with a new 10-K, 10-Q, 20-F, 8-K or 6-K. A `01` row where KPI quarters run past the last statement quarter | `filings/scripts/ingest.py`, Makefile (`ingest-schedule`) | Broadcom's row appears, then clears after its ingest |
| 5 | **Sector profiles.** A profile per company (from the SIC code in `core.registrants`, overridable), with template rows between global and company, and ratios that declare the profiles they do not apply to. Start with bank, insurer and REIT, SoFi as the test case. Sector ratios come later | `filings/ratios/catalog.py`, `inputs.py`, the loader, a new `global/ratio-input-profiles.csv` | SoFi needs no `none` row of its own and shows no FCF yield |

### P1: correctness and confidence

| # | Action | Where | Done when |
| --- | --- | --- | --- |
| 6 | **Fix the year-end share count fallback**: back out the weighted counts' fourth quarters before another input reads them | the resolve loop in `filings/ratios/inputs.py`, `tests/filings/ratios/test_ratio_inputs.py` | Visa's fiscal 2026 Q4 reads 1,881.1 million; snapshot moves those 22 rows and their ratios only |
| 7 | **One trailing figure at a year end.** Needs the owner's decision. Recommended: the TTM at Q4 is the year's figure, as the daily base already is. Add a `21` section comparing each period's market ratios with the daily SQL on that period's own base | `trailing_twelve_months` in `inputs.py`, `21_ratios.sql` | TTM P/E at Q4 equals the yearly P/E |
| 8 | **One definition per market ratio.** A parametrized test that evaluates each expression and its `daily` SQL on one fixture; better, generate the SQL from the expression | `filings/ratios/catalog.py`, `tests/filings/db/test_ratios_daily.py` | All 28 market ratios agree |
| 9 | **Mark daily forward ratios approximate** from `forward_bases.approximate` | `filings/db/ratios.py`, `approximate_of` in `api/ratios.py` | A 2009 forward P/E carries the flag |
| 10 | **An outside reference.** Compare the last bar's market cap, trailing and forward P/E and dividend yield with the provider's `summaryDetail` from the stored payloads, as a section of `22` | `sql/diagnostics/22_estimates.sql`, `filings/market/estimates/` | A listing more than a set tolerance off the provider is listed, and each of the 21 is explained or fixed |
| 11 | **Tests.** Every ratio evaluated on full synthetic inputs; one stage-to-database-to-query test covering all three tables; a behavioural test of `21` and a test that its hardcoded keys exist; one company's frames pinned with expected values; shared builders | `tests/filings/ratios/`, `tests/filings/db/` | 70 of 70 ratios named; `run_valuation_bases` covered |
| 12 | **KPI currency.** Have the KPI tables state a currency, or refuse a KPI-sourced amount whose print is not in the reporting currency | `filings/kpis/stages/`, `_kpi_figure` in `inputs.py` | A USD cell mapped for TSMC is refused, not stored as TWD |
| 13 | **Docs and skill.** Split `docs/ratios.md` into a reference and a dated history; generate the catalog reference from `catalog.py` and check it in CI; fix the 14 errors; a `fix-ratios` skill holding `reading-ratios.md`, a casebook, a daily-valuation triage and add-a-ratio and add-an-input procedures; evals for an onboarding ratio phase and a daily P/E question | `docs/`, `.claude/skills/` | Every ratio key is in the docs |

### P2: scale and polish

| # | Action | Where |
| --- | --- | --- |
| 14 | Stop loading `document_cells` in the ratios stage: publish release days per period, or load through `prints_sql` (`filings/core/releases.py`). About 65% of the group's time | `filings/ratios/stages.py`, `inputs.py` |
| 15 | Skip the write when a company's frames are unchanged; a partial index for the prices ingest's currency scan; `latest_period_ratios` as a lateral top-1; one ticker resolver on `lower(ticker)` | `filings/core/db.py`, `filings/db/{prices,ratios,companies}.py` |
| 16 | Cross-company reads: an index on `(ratio, granularity, period_end)` or a `latest_ratios` table, a `GET /ratios/screen`, and a calendar-quarter key for companies with different fiscal years | `0012`, `api/ratios.py` |
| 17 | API: a `period=` filter for `components`; `basis` documented per endpoint and returned per block by `/ratios/latest`; an admin export for ratio sources | `api/ratios.py`, `api/admin.py` |
| 18 | Schema tidy: a CHECK on `original_source`, delete rows of keys the catalog dropped, an explicit primary listing in `price-listings.csv`, a refresh after a ticker delete | `0012`, `filings/ratios/market.py`, `api/admin.py` |
| 19 | A "not meaningful" rule for returns on equity near zero; build or delete the two checks section 10 of `docs/ratios.md` promises | `catalog.py`, `21_ratios.sql` |
| 20 | Run the ratios group in processes once companies pass a few hundred | `filings/refresh/pipeline.py` |

### Suggested order

6 and 9 first (small, and 6 corrects stored values). Then 2 and 3, which
make every later change checkable. Then 1 and 5 together, since both
change `sources_of`. 4 and 10 can run in parallel with those. 7 waits on
the owner's decision.

## Decisions for the owner

1. **Item 7:** should the TTM at a fiscal year end be the year's figure?
2. **Item 1:** a `mode` column as described, or another shape for additive
   rows?
3. **Item 5:** which profiles first, and is SIC the right key?
4. **Item 4:** a daily filing watcher sends EDGAR requests on a schedule.
   Launchd on the Mac, or the capture server?

## How the figures were measured

- `make diagnose COMPANY_IDS=<all> FILES=21`: 16 sections with rows, 0
  failed, 2.0 s. `FILES=18`: no ratio rows.
- Period against daily on the same close: forward P/E equal to four digits
  for AAPL, TSM, ASML and SPGI.
- Visa: `derived.ratio_inputs`, fiscal 2026, `shares_outstanding` Q4
  1,907.0 against `diluted_shares` Q4 1,881.1 and the year's 1,907.0.
- TTM at Q4 against the year: `eps_diluted` 102 of 402 off by more than
  0.5%; `pe` 76 of 362, 11 by more than 5%.
- Config: a script over the CSVs counted 357 exact repeats of 560 company
  rows and 17 copies lacking global rows.
- Endpoint timings and sizes by `curl` against the local API.
- The ratios group's cost: a read-only, in-memory run of the group for all
  21 companies, with no writes.
