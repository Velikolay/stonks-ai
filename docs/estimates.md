# Analyst consensus estimates: design and implementation plan

Status (2026-12-29): phases 1 to 7 are built. Phase 1 is the raw store, Yahoo's consensus behind an `EstimatesProvider` interface, the payloads in the blob store, `make estimates-ingest`, `make estimates-backup` and `estimates-restore`, and the schedule lines: from its first run every priced listing's consensus is kept day by day, which is the part nothing can make up later. Phase 2 is the `estimates` refresh group, which places each snapshot on the company's fiscal quarter or year on today's share count, the `/estimates` endpoints and diagnostic `22`. Phase 3 is the history: Yahoo's quarterly record of each quarter's final consensus and actual, the Internet Archive's copies of Yahoo's page from 2003 (`BACKFILL=1`), and each quarter's surprise against the company's own EPS. Phase 4 is the agent tier: `manual-estimates.csv` per company, the page reader behind `make estimates-pages` and `make estimates-due`, and the skill `source-consensus-estimates` that reads the third fiscal year and a five-year growth rate from public pages (section 11). Phase 5 is the forward ratios: `forward_bases`, what each listing's forward P/E, PEG, forward P/S and expected growth divide by on each day, the eleven ratios in the ratios catalog, daily and at each fiscal period's close (section 12). Phase 6 is the docs, written with each phase: AGENTS.md, the README and the skills. Phase 7 is the UI in stonks-ui: a page per company of its consensus by period, how each period's consensus moved and each quarter's surprise, and forward P/E beside P/E on the ratios page's valuation chart. Phase 8 (2027-01-01) is the capture: Yahoo's raw responses kept every night as files for about 1,000 US-listed companies beyond the priced ones, so a company onboarded later has its history from the capture's first day (section 18); its universe, nightly run and check, the weekly membership update, the sync to a bucket, the server's units and the import into the raw tables (`make estimates-import`) are built; the server itself is the owner's to create. Section 14 lists the build order, and section 15 the owner's decisions.

## 1. Context

[docs/ratios.md](ratios.md) leaves forward P/E and PEG out because no estimates are stored (section 6, gap 7): only the company's own guidance (`kpi_guidance`) looks forward. This adds a sixth pipeline, `estimates`, that stores the analyst consensus for EPS, revenue and long-term growth as it stood on each day. The forward ratios can then be computed "as known that day", like the other daily ratios (ratios.md decision 2).

The owner asked for:
- a free, personal-use source;
- Yahoo as the only provider, behind an internal interface so it can be replaced;
- the ingest wired into onboarding and the schedule;
- an agent (Claude) sourcing by hand what the provider cannot, but only through a skill, so every onboarding and update repeats it the same way;
- history as far back as it goes;
- estimates three to five years ahead.

Decisions taken by the owner (2026-12-26):
- Fiscal years +2 to +5 come from an **agent skill**. After each earnings release an agent reads public pages, checks them against Yahoo's consensus and records each figure with its URL, the day read and the printed row.
- History is backfilled from the **Internet Archive's captures of Yahoo's own estimates page, plus Yahoo's per-quarter record** of consensus against actual. The gaps stay honest: a day with no recent snapshot has no forward figure, and nothing is filled with hindsight.

## 2. The design in one page

| Question | Decision |
| --- | --- |
| What is stored | Consensus **snapshots**. One row per listing, metric and period for each run of days on which the consensus stood at the same values: `as_of` is the first day seen, `seen_through` the last. "As known on day D" is the latest row with `as_of <= D`. Rows are only added or extended, never rewritten, except a row first seen today. Only the ingest writes them |
| Why snapshots | A consensus cannot be fetched again for a past day. Yahoo serves today's values and the EPS mean 7, 30, 60 and 90 days ago, nothing older. So the store is the record, and each daily run adds to it |
| Raw payloads | Every response goes into the blob store ([documents/store.py](../filings/documents/store.py), content-addressed by SHA-256), named by `raw.estimate_payloads` per listing and day. A parser fix re-reads them, and the fields not parsed yet (price targets, ratings, revision counts) stay recoverable |
| Provider | An `EstimatesProvider` protocol, chosen by `ESTIMATES_PROVIDER` (default `yahoo`), as [prices/provider.py](../filings/market/prices/provider.py) is. Phase 3 adds two optional protocols beside it, for Yahoo's quarterly record and the archive of Yahoo's page (section 5) |
| Agent tier | `manual-estimates.csv` in the company's folder, in git, each row with its URL, as-of day and quote. The config table `config.manual_estimates`, loaded by `make overrides-load`, as `kpi-manual-facts.csv` is. Written by the skill `source-consensus-estimates` through `make estimates-pages` (phase 4) |
| Origins | `provider` (the live response), `trend` (Yahoo's EPS mean 7, 30, 60 and 90 days ago, which seeds the 90 days before the first run and fills missed runs), `history` (Yahoo's per-quarter record), `archive` (the Internet Archive's captures), `archive_trend` (the EPS mean 7, 30, 60 and 90 days before each capture, as the capture's own trend table prints it: section 10), and `manual` (the CSV). Where two give one period and day, the first in that order wins |
| Derived | Pipeline `estimates`, after `prices` and before `ratios`. It places each snapshot on its fiscal period and today's share count, pairs each quarter's final consensus with its actual, and builds the forward bases a daily ratio divides by |
| Refresh | `make estimates-ingest`, run daily from the schedule, refreshes the `estimates` group of the companies it changed. From phase 5 `RATIOS.follows` brings the ratios after it |
| Durability | `make estimates-backup` and `estimates-restore` keep the raw tables keyed by ticker, not by `ticker_id`. `make db-reset` dumps them first. Deleting a ticker that has estimates is refused, never cascaded |

```mermaid
flowchart TD
    yahoo["EstimatesProvider: Yahoo quoteSummary"] --> ing["estimates-ingest (daily)"]
    archive["Internet Archive: Yahoo's estimates page"] -->|phase 3| ing
    ing --> series["raw.estimate_series"]
    ing --> snaps["raw.estimate_snapshots"]
    ing --> acts["raw.estimate_actuals"]
    ing --> pay["raw.estimate_payloads + blob store"]
    csv["companies/&lt;ticker&gt;/manual-estimates.csv (agent skill)"] -->|phase 4| cfg["config.manual_estimates"]
    snaps --> cons["derived.consensus_estimates"]
    cfg --> cons
    acts --> surp["derived.estimate_surprises"]
    cons --> fwd["derived.forward_bases"]
    fwd --> ratios["ratios: forward P/E, PEG, forward P/S"]
```

## 3. What the sources give

Checked by request on 2026-12-26.

| Source | Gives | Limits |
| --- | --- | --- |
| Yahoo `v10/finance/quoteSummary`, modules `earningsTrend`, `earningsHistory`, `earnings`, `calendarEvents` (and `financialData`, `defaultKeyStatistics`, `recommendationTrend`, `price`, kept in the payload) | For four periods (`0q`, `+1q`, `0y`, `+1y`): EPS and revenue mean, low and high, analyst count, the year-ago figure and the currency. The EPS mean 7, 30, 60 and 90 days ago. The last four quarters' final consensus against the actual, with the day each was reported. The next earnings date, and whether it is estimated. About 17 KB a ticker | Needs a cookie (from `fc.yahoo.com`, which answers 404 and sets it) and a crumb (`/v1/test/getcrumb`). **Two fiscal years only, and the "+5y" growth rate the page used to show is gone.** No history of forward estimates |
| Yahoo `v1/finance/visualization` (earnings), a POST with the crumb | Each quarter's reported day, EPS consensus, actual and surprise: 126 of Apple's quarters from 1993, 107 of TSMC's, 104 of ASML's (2026-12-27) | Stopped updating in May 2025. EPS rounded to cents on today's share count (0.01 for Apple's 2000 quarters), and no currency |
| The Internet Archive's captures of Yahoo's estimates page | The same four periods as they stood on the capture day, with analyst counts and the five-year growth rate. `finance.yahoo.com/q/ae?s=` from 2003 to 2016 (HTML tables), `/quote/<T>/analysis` from 2018 (JSON in the page to 2022, tables from late 2022 into 2024, JSON again from 2024; section 10). Both parsed in a probe: Apple's June 2007 capture gives FY07 3.54 and FY08 4.07 (25 analysts) and 21.1% a year; June 2019 gives 11.43, 12.62 and 12% | Density follows the ticker: 1,176 capture days for Apple, 45 for Moody's |
| Free pages for years +2 on | WallStreetZen shows three years of EPS and revenue (phase 4), MarketScreener three years, Finviz a five-year EPS growth rate | stockanalysis.com paywalls them. MarketScreener (403) and Zacks refuse scripts. Nasdaq's API timed out. Hence the agent, in a browser |

What shapes the rules:

- **Period ends.** Yahoo dates a period by its month end: Apple's quarter ending 2026-12-26 is "2026-12-31", Costco's ending 2026-11-23 is "2026-11-30". The raw rows keep Yahoo's date, and the refresh places it on the company's fiscal calendar (section 9).
- **Currency per metric.** TSM's EPS is in USD per ADR and its revenue in TWD. ASML's are both EUR.
- **Yahoo's periods roll late and skip.** Costco's `0q` still names the quarter it reported on 2026-12-10, at the final consensus of 4.94 against the 5.66 reported, and its `+1q` is the third quarter (2027-05-31), skipping the second. The raw rows keep what was served; the refresh dates each period's results, and a read on a day leaves out a period already reported by then (section 9).
- **The street's basis.** Consensus EPS is on the analysts' basis, often non-GAAP. The statements' EPS is GAAP. Yahoo's `earnings.defaultMethodology` names a default per company ("gaap" for Apple); phase 3 checks each quarter's actual against both of our EPS series.
- **Fiscal years ahead.** `FiscalCalendar` reaches two years past the last annual report (`EXTRAPOLATED_YEARS`). Years +3 to +5 are placed on `FiscalCalendar.extended` (section 9).

## 4. Code layout

| Module | Layer | Holds | Phase |
| --- | --- | --- | --- |
| [filings/models/estimates.py](../filings/models/estimates.py) | core | `Estimate`, `TrendPoint`, `Actual`, `Consensus` | 1 |
| [filings/market/estimates/provider.py](../filings/market/estimates/provider.py), [\_\_init\_\_.py](../filings/market/estimates/__init__.py) | sources | The protocol and the registry (`ESTIMATES_PROVIDER`) | 1 |
| [filings/market/estimates/yahoo.py](../filings/market/estimates/yahoo.py) | sources | quoteSummary with the crumb, parsed into the models | 1 |
| [filings/market/estimates/snapshots.py](../filings/market/estimates/snapshots.py) | sources | The merge rules of section 7, pure | 1 |
| [filings/market/estimates/ingest.py](../filings/market/estimates/ingest.py) | sources | One listing's update, and many at once; a listing's backfill (`backfill_record`, `backfill_archive`, phase 3) | 1, 3 |
| [filings/market/http.py](../filings/market/http.py) | sources | Extended: query parameters, text, a visit for cookies, `Unauthorized`; bytes and a JSON POST (phase 3) | 1, 3 |
| [filings/db/estimates.py](../filings/db/estimates.py) | storage | The store, the run lock, backup and restore | 1 |
| [filings/scripts/estimates.py](../filings/scripts/estimates.py) | composition | `make estimates-ingest`, `-backup`, `-restore` | 1 |
| [filings/market/estimates/placement.py](../filings/market/estimates/placement.py) | sources | Placing a period, the years ahead, the day a period's results came out, the split switch, pure | 2 |
| [filings/splits/counts.py](../filings/splits/counts.py) | sources | `per_share_factor`: a per-share figure onto today's count across the splits after its day, for any pipeline | 2 |
| [filings/market/estimates/stages.py](../filings/market/estimates/stages.py) | pipelines, layer `estimates` | The `ESTIMATES` record: `consensus_estimates`; `estimate_surprises` (3), `forward_bases` (5) | 2, 3, 5 |
| `filings/market/estimates/forward.py` | sources | Staleness and the NTM blend of the forward bases | 5 |
| [filings/market/estimates/yahoo.py](../filings/market/estimates/yahoo.py) | sources | Also Yahoo's quarterly record (`record`, `parse_record`) | 3 |
| [filings/market/estimates/yahoo_archive.py](../filings/market/estimates/yahoo_archive.py) | sources | The archive's copies of Yahoo's page: the CDX listing, the three layouts' readers, `YahooArchive` | 3 |
| [filings/market/estimates/symbols.py](../filings/market/estimates/symbols.py) | sources | `archive-symbols.csv`: the symbols a listing traded under before its own, and which one a day reads | 4 |
| [filings/market/estimates/surprises.py](../filings/market/estimates/surprises.py) | sources | The quarter a report is of, and which EPS series an actual follows, pure | 3 |
| [api/estimates.py](../api/estimates.py) | composition | `/estimates` endpoints; the due list on the status (4) | 2, 3, 4 |
| [filings/market/estimates/pages.py](../filings/market/estimates/pages.py) | sources | The public pages' readers (WallStreetZen, Finviz) and the anchor check that places their figures, pure | 4 |
| [filings/scripts/estimate_pages.py](../filings/scripts/estimate_pages.py) | composition | `make estimates-pages` and `make estimates-due`: fetch, report, append to the CSV | 4 |
| [filings/scripts/seed_overrides.py](../filings/scripts/seed_overrides.py) | composition | Also `manual-estimates.csv`'s checks and load (`parse_manual_estimate_rows`); `estimates-universe.csv`'s checks (8) | 4, 8 |
| [filings/market/estimates/capture.py](../filings/market/estimates/capture.py) | sources | The capture's files: lines, sealed parts and manifests, the reader, what a night owes | 8 |
| [filings/market/estimates/universe.py](../filings/market/estimates/universe.py) | sources | `estimates-universe.csv`: its rows and checks, the listings asked on a day, the first build's tiers | 8 |
| [filings/market/estimates/listings.py](../filings/market/estimates/listings.py) | sources | The SEC's tickers file and submissions, with the EDGAR identity | 8 |
| [filings/scripts/estimate_capture.py](../filings/scripts/estimate_capture.py) | composition | `make estimates-capture`, `-capture-verify`, `estimates-universe`; no database | 8 |

Reused as they are: `Client` and `Throttle`, `priced_tickers()` and `resolve_listings` of the prices, `calendar_of` with `FiscalCalendar.period_of` and `period_end_of`, the own filing days of the ratios, the run-lock pattern of [db/prices.py](../filings/db/prices.py), `refresh_companies`, `Pipeline.follows`, and (phase 5) the release rule of [prices/periods.py](../filings/market/prices/periods.py).

## 5. The provider interface

```python
class EstimatesProvider(Protocol):
    name: str                                        # stored with every row: "yahoo"
    def symbol_for(self, ticker: str) -> str: ...    # BRK.B -> BRK-B, as the prices
    def consensus(self, symbol: str) -> Consensus: ...
```

`Consensus` holds the symbol, `as_of` (the day in New York when the response was read), the estimates, the trend points, the actuals, the next earnings date, the payload as received and its URL without the crumb. An unknown symbol raises `UnknownSymbol`. A network or provider error raises, and the caller keeps it to the one listing.

Phase 3 adds two more protocols in [ingest.py](../filings/market/estimates/ingest.py), each optional:

```python
class RecordProvider(EstimatesProvider, Protocol):   # a provider that keeps a record of past quarters
    def record(self, symbol: str, currency: Optional[str] = None) -> Record: ...

class ArchiveProvider(Protocol):                     # dated copies of a provider's page
    name: str                                        # the source its rows are stored under: "yahoo"
    per_week: int                                    # copies tried a week
    def captures(self, symbol: str) -> list[Capture]: ...
    def day_of(self, capture: Capture) -> date: ...
    def page(self, capture: Capture, symbol: str, year_end_month: Optional[int]) -> tuple[bytes, Optional[ArchivedPage]]: ...
    def unread(self, capture: Capture, body: bytes) -> bytes: ...
```

The backfill reads the record where the provider has one, and the archive registered under the provider's name (`ARCHIVES` in [\_\_init\_\_.py](../filings/market/estimates/__init__.py)). A provider with neither has no history to read, and its series starts on its first run.

Yahoo's adapter ([yahoo.py](../filings/market/estimates/yahoo.py)):

- Reads `earningsTrend.trend`. `0q` and `+1q` become `period='quarter'`, `0y` and `+1y` `period='year'`. A `+5y` entry, which Yahoo no longer sends, would become `eps_growth_long_term` with no period end. `-5y` is skipped.
- Each period gives an `eps` estimate (`earningsEstimate`) and a `revenue` estimate (`revenueEstimate`), each with its own currency. An estimate with no mean or no analysts is no consensus and is left out. On 2026-12-26 Broadcom's `0y` EPS, for the fiscal 2026 it reported on 2026-12-09, came with 0 analysts, a mean of 19.75 (the year's actual, which `+1y` gives as its year-ago figure) and a range of 11.35 to 12.38, the range left from before.
- `epsTrend` gives four trend points per period, dated 7, 30, 60 and 90 days before `as_of`, on the period's own end.
- `earningsHistory.history` gives each of the last four quarters' actual and final consensus. `earnings.earningsChart.quarterly` gives the day each was reported.
- The crumb is fetched once per thread with its own session, and fetched again once on a 401 or 403.
- Numbers keep the digits Yahoo sends (`Decimal(repr(raw))`). 2.91853 stays 2.91853.

## 6. Data model

Migration [0013_add_estimates.py](../migrations/versions/0013_add_estimates.py), a new domain. Phase 1 creates the raw tables, phase 2 the first derived one; phases 3 and 5 add the other derived ones, and phase 4 the config table.

```
raw.estimate_series     PK (ticker_id, source)
    symbol, first_as_of, last_as_of, next_earnings, next_earnings_estimated,
    fetched_at (the last fetch that changed a row), checked_at, status ('ok', 'failed'), error

raw.estimate_snapshots  id; unique NULLS NOT DISTINCT (ticker_id, source, origin, metric, period, period_end, as_of)
    origin ('provider', 'trend', 'history', 'archive', 'archive_trend', 'other_site'), metric ('eps', 'revenue', 'eps_growth_long_term'),
    period ('quarter', 'year', 'long_term'), period_end (the provider's; null for long_term),
    as_of, seen_through, mean, low, high, analysts, year_ago, currency,
    source_url, quote (an archive capture's), payload_sha256

raw.estimate_actuals    id; unique (ticker_id, source, origin, metric, period_end, as_of)
    the provider's own reported figure (the street's basis) and its final consensus:
    reported_on, actual, estimate, currency, as_of, seen_through, payload_sha256

raw.estimate_reports    id; unique (ticker_id, source, origin, metric, reported_on, as_of)   phase 3
    a reported quarter as the provider's record keeps it, dated by its reported day:
    origin ('history'), metric ('eps'), actual, estimate, currency, as_of, seen_through, payload_sha256

raw.estimate_payloads   PK (ticker_id, source, kind, observed_on)
    kind ('quote_summary'; phase 3: 'history', 'archive', 'archive_unread'), fetched_at, url, sha256
```

Config, loaded from each company's `manual-estimates.csv` by `make overrides-load` (phase 4, section 11):

```
config.manual_estimates  PK id (from the company's block, company_id × 100,000)
    company_id, ticker, as_of (the day the page was read), metric,
    fiscal_year, fiscal_quarter (0: the year; both null for a growth rate),
    mean, low, high, analysts, currency, source (the site), source_url, quote, note
    checks: a known metric; a growth rate with no fiscal period; low <= mean <= high; analysts > 0
```

Derived, rebuilt by the `estimates` refresh group:

```
derived.consensus_estimates  PK snapshot_id (the raw snapshot's id)   phase 2
    company_id, ticker_id, source, origin, metric, period,
    fiscal_year, fiscal_quarter (0: the year; null for long_term),
    period_end (the calendar's), provider_period_end (the provider's month end),
    as_of, seen_through, mean, low, high, analysts, year_ago, currency (per-share figures on today's count),
    split_factor (what they were multiplied by), reported_on (the day the period's results came out),
    source_url, quote
derived.estimate_surprises   PK (ticker_id, source, metric, fiscal_year, fiscal_quarter)   phase 3
    company_id, origin ('provider' or 'history'), period_end, reported_on,
    estimate, actual, surprise, surprise_pct (the provider's, on today's count), currency, split_factor,
    eps_diluted, non_gaap_eps_diluted (the company's, as first printed, on today's count),
    basis ('gaap', 'adjusted', 'unknown': which of the two the actual follows; null: not compared), as_of
derived.forward_bases        PK (ticker_id, effective_date)   phase 5
    company_id, fiscal_year (fy1), fy1_start, fy1_end, split_factor (what a close of the row's days
    is multiplied by to stand on today's count, by the price provider's splits),
    eps_currency, eps_fy1, eps_fy2, eps_year_ago, far_year, eps_far, eps_growth_far (the far
    year's yearly rate from fy1), eps_growth_long_term, revenue_currency, revenue_fy1,
    revenue_fy2, revenue_year_ago, as_of (the latest snapshot read), origin (fy1's), approximate
```

The series row refers to `core.tickers` **on delete restrict**, and the other raw tables to the series. The price tables cascade, because the provider gives the bars again. A day's consensus it does not give again, so deleting a ticker with estimates is refused (the admin API answers 409) until they are backed up and deleted on purpose.

## 7. Snapshots: the merge rules

[snapshots.py](../filings/market/estimates/snapshots.py), pure functions over the stored rows of one listing and one observation. A group is one `(metric, period, period_end)`. The values compared are mean, low, high, analysts, year-ago and currency, exact as Decimals.

**A provider observation** on day D (today):

1. The group's latest provider row was first seen on D (a second run today): the values replace that row's, if they differ.
2. Its values are the same, and its `seen_through` is at most `MAX_GAP` (7) days before D: `seen_through` moves to D.
3. Otherwise a new row from D through D. That includes the same values seen again after a gap of more than 7 days: a row's span means the consensus was seen, at most a week apart.

**A trend point** (Yahoo's EPS mean N days ago, for the same period end). One dated on or after its period's reported day, by the provider's actual of the same month end, is not read: Yahoo keeps serving a reported quarter, or a year reported with its fourth quarter, for a while, and its trend then is no consensus of the day (Broadcom's fiscal 2026 read 19.7541 on 2026-12-19, ten days after it reported, where 19.39576 had stood through 2026-11-26). Of the others:

1. A day some provider row of the group covers (`as_of <= day <= seen_through`) is skipped: the day was seen whole.
2. The row in effect on the day, the latest by `as_of` of any origin, with the provider's first on a tie, has the same mean and currency: nothing is written, except that a trend row of an earlier day extends to the day.
3. Otherwise a new trend row for that one day.

Each run brings the points of four lags. Over a listing's first 90 days they fill every day of the 90 before its first run. After that they fill a run missed for up to a week.

**An actual** follows the provider rules, its values being the reported day, the actual, the final consensus and the currency. Yahoo restates per-share actuals at a split, which then shows as a new row.

**No refusal.** The prices refuse a response that moves a stored close, since it would overwrite good history. A consensus overwrites nothing: a jump is one more row. It is kept, the run warns where a per-share mean moves more than 40% in a day (`JUMP`), and diagnostic `22` lists a placed mean that moves more than 25%, on today's share count, away from a release. Refusing would lose the day for good. So unlike the prices there is no `conflict` status and no `FORCE`.

## 8. Ingest, schedule and durability

`make estimates-ingest` ([scripts/estimates.py](../filings/scripts/estimates.py), [ingest.py](../filings/market/estimates/ingest.py)):

1. The listings are the priced ones (`priced_tickers()`: each company's first ticker, and `price-listings.csv`), narrowed by `TICKERS=` or `COMPANY_IDS=`.
2. Each listing's consensus is fetched, four at a time, with requests paced 0.5 seconds apart. 21 listings take about 15 seconds.
3. The payload goes into the blob store (gzipped canonical JSON) and its hash into `raw.estimate_payloads` for the day.
4. The merge of section 7 is written in one transaction per listing, with the series row. A failure marks the series `failed` with its error and keeps the rows stored.
5. One run at a time: the run holds `ESTIMATES_LOCK`. A run that finds it held stops, with exit status 0, since the next run catches up.

Exit status: 0 when every listing was stored and every company whose estimates changed refreshed, 1 when one failed or did not refresh, 2 for wrong arguments or environment.

The schedule: `make estimates-schedule` prints the line that runs the ingest once a day, at 06:15 local time. Any fixed hour works, since a run is dated by the day in New York when it runs: at UTC+2, 06:15 is 23:15 in New York the day before, after the close and that day's revisions. It goes in crontab or a launchd agent, as the prices' does. A missed day loses nothing where the consensus did not change, since the next run extends the rows over it (up to `MAX_GAP`). A change on the missed day is dated at the next run, unless an EPS trend point (7, 30, 60 or 90 days back) falls on it.

`make estimates-backup DEST=` writes every raw row to a gzipped JSON-lines file, each with its ticker and company id in place of `ticker_id`, read in one transaction on one snapshot: the backup takes no lock, and a run storing a listing's first series between two reads would otherwise leave snapshots whose series row the file lacks, which no restore can load. `make estimates-restore SRC=` loads one back, after the companies are ingested, in one transaction:
- a row already stored keeps its values and takes the later `seen_through` where the values agree;
- a series row already stored stays;
- a ticker not in `core.tickers` fails the restore whole.

The restore then refreshes the `estimates` group of every company the backup names, so `derived.consensus_estimates` and `/estimates` read the rows restored; it exits 1 where one did not refresh.

`make db-reset` runs the backup to `backups/` before it drops anything.

## 9. Placement and the derived tables (phase 2)

The `estimates` pipeline ([stages.py](../filings/market/estimates/stages.py), the `ESTIMATES` record) runs after the prices and before the ratios. Its one stage so far, `consensus_estimates`, reads `raw.estimate_snapshots`, `raw.estimate_actuals`, the provider's split list in `raw.price_actions`, the filings' splits in `derived.stock_splits` and `core.filings`, and writes one row per snapshot a fiscal period takes. `make estimates-ingest` refreshes the group for every company whose estimates it changed, and a plain `make refresh` runs it after the prices, so a new filing that moves a quarter's end moves its estimates with it. `make refresh COMPANY_IDS= STAGES=estimates` rebuilds it alone. The rules are pure, in [placement.py](../filings/market/estimates/placement.py):

- **Placing a period.** The provider's month end is placed by the company's fiscal calendar (`calendar_of`, from its filings), on the quarter grid an untagged document's column is placed by (`FiscalCalendar.period_of`), and kept where the period it names ends within 31 days of the provider's date (`PLACE_DAYS`): Costco's third quarter ends about May 10 and Yahoo dates it May 31, 21 days later. A year must land on a fourth quarter. The row keeps both ends: `period_end`, the calendar's (Apple's fiscal 2027 ends 2027-09-26), and `provider_period_end` (2027-09-30). A row no period takes is left out and listed by `22`, never guessed. On the first run all 485 snapshots of the 21 listings were placed.
- **Before the listing.** A snapshot first seen before its listing's first trading day (`raw.price_series.first_bar_date`) is another issuer's under the same ticker, and is left out (`_listed` in [stages.py](../filings/market/estimates/stages.py), decision X): Visa listed on 2008-03-19, and the archive's pages for V from 2003 to 2006 are Vivendi Universal's, on December years, 48 rows, 16 of them growth rates that had been placed. The raw rows stay as stored, and `22` does not list them as dates no period takes. A listing with no price series keeps every row. On 2026-12-27 no other listing had a snapshot before its first trading day.
- **Years ahead.** A forecast may name a fiscal year past the calendar's reach, which ends two years after the last annual report. `FiscalCalendar.extended(6)` adds six year ends after its last, each that one shifted by whole years to the same date, so fiscal years +3 to +5 have ends; a 52- or 53-week year end drifts a day a year from its true date, well within the 31 days. An unfiled quarter's end is the calendar's estimate, which for a 52- or 53-week filer can be a few days off (`period_end_of`): Apple's first quarter of fiscal 2027 reads 2026-12-28, thirteen weeks after the candidate year end 2026-09-28 (fiscal 2024's shifted two years), where it ends 2026-12-26. Only the displayed end and, from phase 5, the share of a year still ahead read it.
- **One row per period and day.** Two snapshots of one listing, metric and fiscal period first seen on one day keep one: the first origin (`provider`, `trend`, then phase 3's `history`, `archive` and `archive_trend`, then `other_site`, which keeps a source of its own per site and so never meets the others here), then the provider date nearest the period's end, then the first stored. A trend point on a day a provider row of its provider date covers is left out, as the merge leaves it out (section 7, rule 1): a restore merges a backup's rows without the merge rules, beside the trend points a fresh ingest wrote over the same days, and a trend row there would win the reads by its later `as_of` and drop the range and the analyst count. An archived page's trend point is left out on a day a provider or archive row covers the same way, and on and after the day its period's results came out (`reported_on`, below): a page's text prints no reported day, and Yahoo serves a period's trend for a while after it reports (section 10).
- **Reported.** `reported_on` is the day the period's results came out: the provider's actual's reported day, else the day the period's own 10-Q, or for a year or a fourth quarter its 10-K or 20-F, was first filed (the ratios' rule). A snapshot before that day is a forecast; one from it on is the period's final consensus, which Yahoo keeps serving for a while (Costco's first quarter of fiscal 2027, reported on 2026-12-10). The rows stay in the table; a read on a day leaves out the periods already reported by then.
- **Share count.** A per-share figure (EPS, its range and year-ago figure) stands on the count of its day and is put on today's by every split after it (`per_share_factor` in [splits/counts.py](../filings/splits/counts.py), ratios.md section 5, rule 1), with the factor kept in `split_factor`. The splits are those the ratios put a close on today's count by (decision E, changed by the owner on 2026-12-29): the splits of `derived.stock_splits`, each on the provider's ex-date where the provider lists it, at the filings' ratio, and a split only the provider lists where no filing could show one, before the company's first fiscal period or after its last report (`valuation_splits` in [splits/listing.py](../filings/splits/listing.py), ratios.md section 5). A split only the provider lists between them is none: S&P Global's 2026 spin-off of Mobility, 1,057-for-1,000 to the provider, had put every earlier consensus, actual and EPS of S&P Global 5.4% below the figures printed, so the estimates page showed Q1 2024's adjusted EPS as 3.79 where it reported 4.01, and Alphabet's 2014 Class C dividend, 1,998-for-1,000 to the provider, is the filings' 2-for-1. The pipeline therefore follows the splits as well as the KPIs. Yahoo moves its estimates onto a split's new count some days around the ex-date, and not every period on the same day, so each period's switch is read from its own means (`switch_day`): within 30 days of the ex-date a snapshot is on the count whose level it is nearer, the last mean before the window being on the old count and the first after it on the new (one side missing is the other moved by the ratio); the switch is the first snapshot in the window from which every later one is on the new count. With none in the window it is the ex-date, with none moved the window's end. An archived page's trend point takes no part in finding the switch: Yahoo printed some on the count of the copy's day and some on that of their own (section 10), so each is placed on its own rule (`_recalled_factor` in [stages.py](../filings/market/estimates/stages.py)).
- **Staleness.** A read on day D takes, per period, the latest snapshot first seen by D and seen within the 120 days before it (`STALE_DAYS`): the archive's gaps stay gaps, and a period the provider stopped serving drops out. Another site's snapshot (origin `other_site`, section 10) is read only where no other snapshot of the period is known on D that way, later or not, so the provider's figures stand wherever they reach: `/estimates/?as_of=` and the forward bases (section 12) read by the same rule.

## 10. History (phase 3)

Built in phase 3. `make estimates-ingest BACKFILL=1` reads two kinds of history after the day's run, one listing at a time, and refreshes the `estimates` group of the companies it changed. Both are written beside the live rows and never over them.

**Yahoo's quarterly record** ([yahoo.py](../filings/market/estimates/yahoo.py), `YahooEstimates.record`). A POST to `v1/finance/visualization` with the crumb, 100 rows a page, up to ten pages: each quarter's reported day, EPS consensus and actual, 126 of Apple's quarters from 1993 to May 2025, 107 of TSMC's, 104 of ASML's. Only earnings rows count (`eventtype` 2); a row of another event, or a day Yahoo only expects, is left out. A row is dated by its time in New York, since Yahoo stamps an evening release at the next day's UTC. The figures are rounded to cents and stand on the share count of the day they are read, and the record names no currency, so they take the currency of the listing's live EPS.

They go to `raw.estimate_reports` (origin `history`), keyed by the reported day, because the record names no period end. They are merged like the live rows (section 7), so a second backfill extends what it read before and adds what changed. The record is stored as a `history` payload. It is not a consensus snapshot, as the plan had it (decision H): its consensus is the quarter's final one, on another share count and rounding than the snapshots, and nothing reads a quarter as known the day before its results.

**`derived.estimate_surprises`** ([surprises.py](../filings/market/estimates/surprises.py), the `estimate_surprises` stage). One row per listing and fiscal quarter, from the live actuals where they name the quarter, else from the record. A record's reported day is of the latest quarter the company's calendar ends 5 to 100 days before it. A live actual is put on today's share count by the splits after the day it was read (decision E). The record is read whole on one day, and Yahoo has put most of it on that day's count but not all: the quarters before the 2024 splits of NVIDIA and Broadcom (10-for-1) and Walmart (3-for-1), every Netflix quarter before its 2025 10-for-1 split, and every S&P Global quarter before the 1,057-for-1,000 the provider lists for the Mobility spin-off of 2026 stand on the count of their own day, while every older split the company's EPS can check is applied. So the record's count is read split by split (`record_switches`): a split is not applied where at least three of the record's actuals between it and the split before, and more than half of those the company's EPS on today's count can be set against, follow that EPS only once divided by the split's ratio. A split not applied takes over at its switch, the step in the record's consensus by reported day (`switch_day`), so a quarter reported days before the split that Yahoo already holds on the new count stays there: Walmart's fourth quarter of fiscal 2024 (0.60, reported on February 20, six days before), NVIDIA's first of fiscal 2025 (0.61, May 22, 19 days before), while Broadcom's second of fiscal 2024 (10.96, June 12, 33 days before) is on the old count. Every other split stands as served, also where the company prints no EPS to set against: the record's level is not read alone, since a year's growth can look like a split of two-for-one or less. The record is judged on the provider's own list, the one Yahoo adjusts by, with the company's EPS put on that list's count for the comparison; its factor is then the switches' factor on the provider's list, times the estimates' list's, over the provider's, so it ends on the filings' count. ASML's record applied its 2007 and 2012 capital repayments, 8-for-9 and 77-for-100 to the provider, which no filing shows: read on the estimates' list alone it stood 1.46 times its EPS as printed, and now its actuals and EPS move together and its surprises are unchanged. Before, the record was read as on today's count throughout, and those five companies' 468 quarters before their splits stood 10, 3 or 1.057 times too high (`22` listed 169 of them as following neither series). Beside them stand the company's own diluted EPS as first printed, GAAP (`eps_diluted`) and non-GAAP (`non_gaap_eps_diluted`), from `quarterly_kpis`, each put on today's count by the splits after the day its results came out. `basis` says which one the provider's actual follows, within half a cent of the provider's rounding, half a cent of the company's on its own count, and 0.5%:

- `gaap` where it follows the GAAP figure alone, or both where those agree with each other;
- `adjusted` where it follows the non-GAAP figure alone;
- the nearer where it follows both and they disagree;
- `unknown` where it follows neither;
- none where the company prints neither in the actual's currency.

The company's EPS is in the currency its statements report in: the KPI tables print a company's figures in it, while the catalog gives every company the unit `usd_per_share`. So the stage reads that currency from the published `statement_lines` (`reporting_currency`): the one most of the year's lines name, else the one most of all its lines name, for a year before the statements reach (decision AG). Before, it took the KPI unit's word for it: TSMC's EPS in New Taiwan dollars per share stood beside Yahoo's actual in US dollars per ADR in 98 quarters, all read as following neither (29.43 beside 4.60 for the third quarter of 2026), and ASML's euro EPS was never compared. ASML's 93 quarters now carry it: 14 follow it, the first of 2003 and every quarter from 2023, and 79 follow neither, since Yahoo's record gives ASML's quarters before 2023 in US dollars (the actual over the euro EPS is the EUR/USD rate of its day: 1.21 in 2004, 1.58 in 2008, 1.07 in 2022) and names no currency, so they take the live one, euros. Which currency the record is in, quarter by quarter, is not read yet.

The report days also date the results of quarters the live actuals do not name, for the consensus rows' `reported_on`. The pipeline reads `quarterly_kpis`, so it now follows `kpi`: `STAGES=kpi` rebuilds it after the KPIs (decision K). Since 2026-12-29 it reads `derived.stock_splits` as well (decision E), and follows `splits` too.

**The archive** ([yahoo_archive.py](../filings/market/estimates/yahoo_archive.py)). Its CDX API lists the copies of both of Yahoo's pages, `finance.yahoo.com/q/ae?s=<T>` and `/quote/<T>/analysis`, made with status 200 and served as HTML. It keeps the listing's own symbol only (Apple's `AAPL.MX` and TSMC's `TSMA.TO` pages are other listings) and one copy a day in New York, oldest first. The client paces requests 4 seconds apart and retries a 429, a 5xx or a timeout four times, 30 seconds apart, since CDX often answers 503 or takes a minute. The backfill:

- reads only days before the listing's first live day, which the archive's later copies only repeat (decision I);
- takes the weeks no copy was read in before, in order of their days, and with `WEEKS=n` only the latest *n* of them;
- tries up to three copies a week and stops at the first that reads. A copy that fails to download is tried again by the next backfill;
- stores every copy it downloads as a payload, kind `archive` or, where it gave no consensus, `archive_unread`. Either way the week counts as read and is not downloaded again (decision J), so a backfill can be stopped and run again.
- reads a company that changed its ticker under each symbol it traded under (decision Z). `archive-symbols.csv` in the company's folder (`company_id,ticker,symbol,from_date,to_date,note`) gives each former symbol's dates, both included: inside them the archive's copies of that symbol's page are the listing's, and the copies of the listing's own symbol are not read, since a symbol before its company took it was someone else's (META was an ETF's until June 2022). Meta's pages to 2022-06-08 are under FB, Alphabet's to 2014-04-02 under GOOG (after that GOOG is the class C shares), S&P Global's under MHP to 2013-05-01 and MHFI to 2016-04-27; on 2026-12-28 they gave Meta 212 weeks from 2012 (54 of `q/ae?s=FB`, 158 of `/quote/FB/analysis`), Alphabet 83 from 2004 and S&P Global 32 from 2003 (24 of MHP, 8 of MHFI). A symbol the archive does not list, the listing's own or a former one, marks the listing failed after the other symbols' weeks are read, so the next backfill asks again; where it lists none of them, the archive step fails as for a listing with one symbol. `make overrides-check` checks the file: a ticker `company-ids.csv` lists for the company, another symbol, a `to_date`, dates in order, a note, and no two spans of one ticker overlapping. `make estimates-reread` reads a stored copy of such a day as that symbol's page.

A copy is in one of three layouts, each read in a probe and in the tests (the years are those of Apple's and Moody's copies read):

| Layout | Pages | Read from |
| --- | --- | --- |
| `table` | `q/ae` 2003-2016, `/analysis` late 2022 into 2024 | The text of its "Earnings Est" and "Revenue Est" tables: a column per period, a row per figure ("Avg. Estimate", "No. of Analysts", "Low Estimate", "High Estimate", "Year Ago EPS"), and the "Next 5 Years (per annum)" growth rate |
| `app_main` | `/analysis` 2018-2022 | The `QuoteSummaryStore` in `root.App.main`, read as a quoteSummary response (section 5). From late 2022 Yahoo encrypted it, and those pages print tables instead |
| `sveltekit` | `/analysis` 2024 on | The quoteSummary response embedded with `data-sveltekit-fetched` |

A table names its periods by month ("Current Qtr Mar-05", "Current Year Sep-05"), by year alone ("Current Year (2023)"), or, in 2003, not at all:

- **By month.** The period end is that month's end.
- **By year alone.** The year end is the listing's year-end month from its stored live rows. A backfill with no live rows reads no such year until a page dated by month gives the month.
- **Not at all.** A quarter is then three or six months after the last quarter the page's "Earnings History" names. The current year is the one the current quarter falls in, ending in the listing's year-end month, and the next year a year later: Apple's October 2003 page gives fiscal 2003 (0.19) and 2004 (0.35) beside its September and December quarters, and Walmart's the years ending January 2004 and 2005. Its periods are kept only where the current quarter's year-ago EPS is that history's first actual, which says the quarters line up (decision Y). Until 2026-12-28 those years were left out, so the daily history of the 11 listings with such pages began in mid 2004.
- **The year check.** The current year must end between three months before the current quarter and a year after it, and the next year a year later; else the page's years are left out and its quarters kept.

A figure in parentheses is negative, "N/A" and "NaN" none, a scale letter (K, M, B, T) whole units, and a percent a fraction (`figure` in [yahoo_archive.py](../filings/market/estimates/yahoo_archive.py)). Tesla's 2010 pages print "Year Ago Sales NaN" for the quarters before its first public one, which Python's `Decimal` reads as a number. Six of them were stored with a year-ago figure of NaN before the parser read it as none, and raw rows are never edited, so the refresh's loader reads a numeric NaN or infinity as null in every table (`load` in [core/db.py](../filings/core/db.py); decision W): a Polars decimal cannot hold one, and Tesla's estimates had failed to refresh.

**Currency.** The estimate's own where the page gives it, else the page's ("Currency in USD" from about 2010; `price.currency` in the JSON layouts), else none. TSMC's archived revenue is in US dollars, its live revenue in New Taiwan dollars. Both are kept as given, and `22` lists the archived figures in another currency than the live ones (decision L). The pages before about 2010 name no currency, so their rows have none (Apple's and Moody's to April and May 2010): which currency a forward ratio reads them in is for phase 5 to decide, where a listing whose live figures share one currency could read them in it and TSMC could not.

**Merging an archived page** (`merge_dated` in [snapshots.py](../filings/market/estimates/snapshots.py)). A page's figures are a snapshot of their own day, origin `archive`, with the copy's address as `source_url` and, for the `table` layout, the row's text as `quote`. The day may fall before rows already stored, so the rules are:

- a day a provider row spans adds nothing, and nor does a day read before;
- a page unchanged within seven days of the archive's row before it extends that row;
- any other page starts a new row.

Placement treats archive rows as any other (section 9); a day takes the provider's row first, then the trend's, the record's, the archive's.

**The page's EPS trend** (origin `archive_trend`, decision AH; `read_trend` in [yahoo_archive.py](../filings/market/estimates/yahoo_archive.py), `merge_recalled` in [snapshots.py](../filings/market/estimates/snapshots.py)). Every layout prints, beside its estimates, each period's EPS mean 7, 30, 60 and 90 days before the copy: the table pages under "EPS Trends" (to 2016) or "EPS Trend" (late 2022 to 2024), the JSON layouts as the live response's `epsTrend`. They are kept as snapshots of those days, so one copy dates its consensus up to 90 days back, and a stretch with no copy in it, or the weeks after a fourth quarter's release before the next copy names the year after, takes the next copy's recall of it. The table's column is read only where its current estimate is the EPS table's mean of the same period, so a trend that does not line up with the estimates adds nothing. The rules:

- a point on or after the copy's own day, or on a day a provider or archive row spans, adds nothing: the page of that day is the better copy;
- a point with the mean of the row in effect on its day adds nothing, and extends that row where it is one of this origin's;
- a point on a day that already has a row of this listing and period adds nothing (the first sighting stays);
- any other point is a row of its own day, with the copy's address as `source_url` and, for the table layout, the row's text as `quote` ("EPS Trend | Next Year 2024: 90 Days Ago 6.89").

Three rules keep the recall to what Yahoo meant:

- **A misprint** (`without_misprints`). A period's mean 7, 30 or 60 days back that is more than 1.5 times from both its neighbours in the copy's own trend, where those two agree within it, is left out: Moody's page of 2023-06-27 prints its 2023 EPS 60 days back as 66.67, between 9.85 thirty days back and 9.29 ninety, where the pages of those days printed 9.3 to 9.9. The farthest figure has one neighbour, and stands as a move does.
- **After the results** (`_recalled_after_results` in [stages.py](../filings/market/estimates/stages.py)). A point dated on or after its period's `reported_on` is no forecast and is left out at placement; the raw row stays.
- **The share count** (`_recalled_factor`). Yahoo restated the recall across a split on some pages and not on others: its pages of June 2014, after Apple's 7-for-1 split, recall March's EPS at a seventh of what March's own pages printed, while its pages of September 2020, after the 4-for-1 split, recall June's on June's count, and Broadcom's page of July 27, 2024 recalls July 20, five days after its 10-for-1 split, on the count before it. So a point stands on the count of its own day, of its copy's day (read from its address), or of either side of a split within 90 days of it, whichever puts it nearest, on today's count, the period's other snapshot nearest its day; its own day's on a tie. With no other snapshot of its period, or a sign that tells nothing, it is left out. Before this rule Apple's 2014 and 2020 periods alternated between two counts on the days the copies recalled, 582 times a figure moving more than 1.5 times from the row before.

**Measured** (2026-12-30, read again in memory from the stored copies of the 21 listings, nothing written). How far Yahoo's recall can be trusted is measured where it can be checked, on the days an archived page of the same period covers, which the merge leaves out: of 2,866 recalled year figures from 2018 to 2022, 99.1% are within 5% of the page of their day (98.4 to 99.4% by how far back they reach), of 216 from 2010 to 2017 96.3%, of 120 from 2003 to 2009 89.2%, and of 224 from 2023 87.9%, most of the rest within 15%; the quarters alike (98.7%, 96.4%, 91.3% and 88.3%). The re-read adds 21,752 rows, of which 21,675 are placed. Over the five years to 2026-12-29, the trading days with a forward P/E go from 15,632 to 19,193 of 26,334 (59.4% to 72.9%): Amazon's from 79.5% to 90.4% (2023, 220 to 250 of 250; 2024, 231 to 247), NVIDIA's from 77.5% to 93.1%, TSMC's from 52.3% to 74.8%. Next to an archived trend point, 45 placed EPS figures of those five years move more than 1.5 times from the row before; each read was a move of the consensus (Amazon's and Uber's 2022 years with their equity stakes, NVIDIA's quarters after its May 2023 guidance, Netflix's fourth quarter of 2022 after its guide), a figure of a few cents (SoFi, Palantir), or the year with no copy between June 2025 and August 2026. SoFi's 2023 loses five days, where the recall shows its twelve months' EPS at or below zero and a stale -0.20 had stood for -0.39. What stays empty: 2017, which has no copy, and mid 2025 to September 2026, where no copy was made. The re-read on the live database the same day wrote the same 21,752 rows and gave the same coverage.

**What the rules do not see.** A copy whose whole trend stands on another basis than the copies around it agrees with itself, so no rule of the copy finds it. Uber's page of 2022-06-27 prints its 2022 EPS as -3.08, and 7 to 90 days back as -0.70, -0.66, -0.66 and -0.72, the consensus from before its first-quarter loss on its equity stakes, where its pages of July 11 and August 3 recall those weeks at -3.19: June 20 reads -0.70, between -3.19 on June 11 and -3.08 on June 27. AMD's copies of 2007, Tesla's of 2019 and Amazon's of 2018 alternate the same way, two copies recalling one week on two levels. A rule across copies (a recalled point more than 1.5 times from the rows on both sides of it within 30 days, where those two agree) would leave out 28 placed points that move more than five cents, one of them in the five years to 2026-12-29: Uber's, whose days have no forward P/E either way, since the blend of its 2022 and 2023 EPS is below zero. Where two copies alternate, it could not say which is right. The owner left it as it is (2026-12-30); `22`'s jump section lists such a point where the rows beside it are at most 14 days apart.

**Other sites' archived pages** (origin `other_site`, decision AI; [site_archive.py](../filings/market/estimates/site_archive.py)). From June 2025 the archive's visits to Yahoo's estimates page got its consent redirect, its "Content is currently unavailable" page, or the copy of 5 June replayed, and from December 2025 to 19 June 2026 it made none, while it kept the quote page on 86 days of that time. So no Yahoo copy covers mid-2025 to the listings' first live day, and no other Yahoo host or page carries the consensus (the regional hosts have no copy of the page in that time, the quote, history and analyst pages none of the figures). Three other sites print a consensus the archive kept through it, and `BACKFILL=1` reads them after the provider's archive, each under a source of its own (`stockanalysis`, `marketwatch`, `barrons`, with a series row no daily run asks), copies from 2024 only and only before the listing's first live day, at most one a week, as the Yahoo archive is read:

- **stockanalysis.com**'s forecast page embeds its annual table as data: each year's date, EPS and revenue, the analysts counted and `lastDate`, the last year reported. The years after it are read, one free year from about 2025 (its later years print `[PRO]`). A reported year's date is its fiscal year's end, a forecast year's not always: the pages to mid-2025 date the first three at the end of the calendar quarter holding it (NVIDIA's fiscal 2025, to January 26, as "2025-03-31"), so a forecast year ends where the last reported one did, whole years later. From July 2026 the table prints `eps`, a consensus on GAAP, beside `adjustedEps`, the analysts' basis, which is Yahoo's (AMD's fiscal 2026 on 2026-07-21: 5.40 and 7.43322, Yahoo 7.43322), and `adjustedEps` is read where the year has one. The quote is the items read, with the date printed.
- **MarketWatch** and **Barron's** print FactSet's "Estimate Trends" per fiscal year, `Current`, `1 Month Ago` and `3 Months Ago`. Only the last two are read, as snapshots of the day a month and three months before the copy, like Yahoo's trend: `Current`, and the yearly averages beside it, are often weeks old. A year is the company's fiscal year ending in that year's year-end month, which the provider's rows give; a page whose "will report FY X earnings on" day is not within 150 days after year X ends stands on another calendar and is not read (about 20 copies of January and February 2024).
- A copy the archive serves from another capture than the one listed is not read (`SiteArchive.page`, by the address the answer came from): Alphabet's Barron's copy listed on 2025-01-21 is the page of 2025-12-31 ("will report FY 2025 earnings on 02/03/2026"), Costco's MarketWatch copy of September 2024 that of March 2025, 29 of the 800 measured. The Yahoo archive's reader does not check this yet.
- Every `$` on these pages is a dollar, so a listing whose provider consensus is in another currency is not read (TSMC's revenue in New Taiwan dollars, ASML's EPS in euros; `other_sites_refused` in [ingest.py](../filings/market/estimates/ingest.py)), nor one the provider has served nothing for yet.
- A month-back figure is placed like a trend point (section 9): after its period's results it is left out, as Costco's Barron's pages of late 2024 recall fiscal 2023 and 2024. FactSet mostly restates a page's earlier figures onto the share count of its day (Netflix's copies after its November 2025 10-for-1 split recall August's 2026 EPS at 3.23, the copies before it 32.3 for September), but not always at once (Walmart's Barron's copy of 2024-02-27, the day after its 3-for-1 split, prints the current 2.36 beside 7.06 a month back). So where a split lies between a figure's day and its copy's, it stands on whichever of the two counts puts it nearest the period's figure of any source nearest its day, the copy's on a tie, and is left out with none (`_site_recalled_factor` in [stages.py](../filings/market/estimates/stages.py)).
- A site's figure is read only where no other figure of its period is known (section 9, Staleness): each site is its own panel of analysts, so a forward P/E steps by about 2% where it moves from the provider's to a site's. Each year is read on its own, so in the weeks after a fourth quarter's release a site's second year can stand beside the provider's first. A manual row stands beside a site's figure of its day, since its check is against the provider.

Not read: Zacks (68% to 76% within 5% of Yahoo, and few copies in the gap), WallStreetZen (43% to 70%), MarketBeat (its figures repeat Yahoo's of months before), Seeking Alpha (the years past the first behind its paywall), Finviz (next year alone), TipRanks, Nasdaq and Morningstar (quarters only, loaded by script, or walled).

**Measured** (2027-01-01). The 800 copies the archive lists for the 21 listings on the five sites from 2024, fetched one at a time (797 answered) and read against Yahoo's figure of the same period and day: stockanalysis.com's EPS within 5% 87% (first year) to 93% (second), its revenue within 3% 90% to 92%, a median 2% apart; FactSet's month and three months back 73% to 96%, a median 0.4% to 0.9%, where `Current` and the yearly averages were within 5% only 46% to 58% of the time. Then in memory through this code, with each company's stored rows, nothing written: 1,827 rows from the copies of 19 listings, 59 fewer than before the served-capture check, all placed; against the provider's figure of the period within the 14 days before, Barron's 88.9% within 5% (81 pairs, median 0.55%), MarketWatch 81.0% (279, 0.62%), stockanalysis.com 88.4% for EPS (233, 2.0%) and 88.8% within 3% for revenue (125, 2.0%). Over the five years to 2026-12-29 the trading days with a forward P/E go from 19,163 to 22,192 of 26,292 (72.9% to 84.4%), and with a forward P/S from 15,496 to 18,343 (58.9% to 69.8%): Amazon's from 1,132 to 1,246 of 1,252, Visa's from 739 to 1,083, Mastercard's from 413 to 753, Uber's from 557 to 904, S&P Global's from 684 to 809 (its revenue unchanged: no site prints it), Moody's 687 to 721; SoFi's stay at 565, where its few copies add days its own rows already cover, and TSMC's and ASML's are not read. What stays empty: the listings' stretches of 2025 and 2026 no site's copy reaches within 120 days, and 2017 and the years before 2024, which no site was read for. `22` sets each listing and site against the provider's figures of the same days.

**A saved listing** (`LISTINGS=`). On 2027-01-01 the archive's index refused this machine all day and the next (HTTP 429, "suspected abusive bot traffic", code N3, no time to retry after), while it still served its copies: the research's listings, some 80 prefix queries, and its 800 fetches had flagged it. `make estimates-ingest BACKFILL=1 LISTINGS=<file>` reads a listing of the other sites' copies saved before, `{site: {symbol: [[timestamp, original, ...]]}}` as the CDX API lists them (`site_archive.load_listings`), and asks the index nothing: each site reads the copies the file names for the symbol, and none where it names none, by the same rules as a listing the index gives. The provider's record and its archived pages are left for a run without it, since both list through the index. A copy the archive made after the file was saved is not read until a run lists the index again.

**The lock** (decision N). The day's run waits up to 15 minutes for the estimates lock (`LOCK_WAIT`), and a backfill takes it for each page's write only, so a backfill of hours never makes the scheduled run skip its day.

**What is kept** (decision M). The payload of a copy is what the parser read, the quoteSummary JSON or the page's text, not the HTML: the 2023-2024 pages are 660 to 960 KB gzipped. A copy read as nothing keeps its text, for a parser that reads it later.

**Reading again** (`make estimates-reread`, `reread_archive` in [ingest.py](../filings/market/estimates/ingest.py)). After a change to the parser, the copies a listing stored as read (`archive`) are read again from their payloads, oldest first, and merged as above, the copy's EPS trend after its figures (`with_recalled`), so a re-read adds the trend of the copies stored before it was read: a period that already has a row of the copy's day keeps it, since raw rows are never changed, so only the periods the parser now reads for the first time are added, each naming the stored payload (decision Y). Nothing is downloaded, and the estimates group of each company it added rows for is refreshed. Copies read as nothing (`archive_unread`) are not read again yet.

**Coverage**, measured on the live store on 2026-12-27 after `make estimates-ingest TICKERS=AAPL,MCO BACKFILL=1`, which took 48 minutes (about six seconds a page):

| | Apple | Moody's |
| --- | --- | --- |
| The record | 126 quarters, January 1993 to May 2025 | 98 quarters, February 2001 to April 2025 |
| Weeks with a copy, copies read | 414, 413 (one of November 2019 read as nothing) | 54, 54 |
| Archived snapshots | 2,975: 1,315 EPS, 1,422 revenue, 238 long-term growth | 446: 198, 198, 50 |
| Days first seen, and range | 380, 2003-10-08 to 2026-12-09 | 48, 2004-01-11 to 2025-03-04 |
| Days a year | 2 to 44; none in 2017 | 1 to 6; none in 2008, 2017, 2018 or after March 2025 |
| Surprises | 114 quarters: 93 follow GAAP, 19 before fiscal 2002 not compared, 2 neither | 102: 39 GAAP (2000-2016), 53 adjusted (2006-2026), 10 neither (2003-2012) |

- **Every archived row was placed**, its EPS on today's share count: Apple's June 2007 page gives fiscal 2007 3.54 and fiscal 2008 4.07 (2007-06-14), 0.1264 and 0.1454 on today's count, as the probe read them; its June 2019 pages give 11.44 and 12.65 (2019-06-17) and 11.43 and 12.61 (2019-07-01).
- **2017 has no copy** for either company. For Apple the archive lists no copy of `/analysis` that year with status 200, and its `q/ae` copies end in 2016. The long-term growth rate ends in 2024, as Yahoo's pages from 2025 print none.
- **A copy can be listed and not served**: one of Apple's in January 2025 answered 404, and its week was read from another copy.
- **Quarters that follow neither series** are what `22` lists: Apple's fiscal 2005 fourth quarter, where the record prints 0.01 and the 0.50 Apple reported is 0.018 on today's count, and its fiscal 2024 fourth, 1.64 against 0.97 GAAP, which the EU State Aid tax charge lowered and the street left out (Apple prints no non-GAAP EPS, so `22` counts it and does not list it); Moody's 2010 third quarter, 0.51 against 0.58 on both its series.
- **The archive's listing is unreliable**: on 2026-12-27 its CDX API answered 503 to most first requests. One run failed on both pages' prefixes, the next listed `q/ae` only, and this one listed both after six 503s a minute or more apart. A run that lists neither fails the listing's archive step and keeps its record; a run that lists one reads that one's weeks, and the next backfill reads the rest.

## 11. The agent tier (phase 4)

Built 2026-12-27. Yahoo serves two fiscal years and two quarters. The
years past them and a long-term growth rate come from public pages, read
by the skill `source-consensus-estimates` into each company's
`migrations/data/companies/<ticker>/manual-estimates.csv`:

`id,company_id,ticker,as_of,metric,fiscal_year,fiscal_quarter,mean,low,high,analysts,currency,source,source_url,quote,note`

`make overrides-load` loads it into `config.manual_estimates` (section 6),
as the KPI manual facts are. The loader checks every row, `make
overrides-check` and CI with it (`parse_manual_estimate_rows` in
[seed_overrides.py](../filings/scripts/seed_overrides.py)):

- an id from the company's block, and a ticker `company-ids.csv` lists for the company;
- an `as_of` no later than today, and a known metric;
- a growth rate with no fiscal period and an absolute value under 1 (a fraction: 0.0856 for 8.56%);
- any other row with a fiscal year from the year before `as_of` to six after it, a quarter from 0 to 4, an ISO currency, and revenue above zero;
- `low <= mean <= high`, at least one analyst where a count is given;
- a lower-case site name in `source`, an `http(s)` URL and a quote.

A row records what one page printed on one day. A new reading is new
rows, so the file is the history of the far years as the pages showed
them; a deleted line is gone at the next load.

**Placement.** The `consensus_estimates` stage reads the table as its
pipeline's config and places each row as origin `manual`: its period end
from the company's calendar (`ahead`, six years out), its EPS on today's
share count by the provider's splits after `as_of` (decision E), `seen_through`
its own day, and a `snapshot_id` of the config id negated. A row whose
period a stored provider, trend, history or archive row covers on its day
is left out: the provider's own figure wins, and such a row is the
page's anchor, kept for the check below. So a reading's rows for the
provider's two years show only where the provider has no figure that day,
which is the fallback when it fails.

**The page reader** ([pages.py](../filings/market/estimates/pages.py),
[estimate_pages.py](../filings/scripts/estimate_pages.py)):

```bash
make estimates-due                      # the listings to read, and why
make estimates-pages TICKERS=AAPL       # read the pages, print the report and the rows
make estimates-pages TICKERS=AAPL WRITE=1   # append the rows to the company's CSV
```

It fetches two pages a listing, once a day (cached under
`logs/estimate-pages/<day>/`), five seconds apart:

- **WallStreetZen**'s forecast page prints EPS for three fiscal years in
  sentences, with the low and high, and revenue for three years in
  numbered boxes. Its revenue sentences print figures thousands of times
  too large and are not read.
- **Finviz**'s quote page prints EPS for the next quarter and the next
  year, and EPS growth for the next five years. Its next year is the
  provider's second; its next quarter the one after the latest the
  provider's actuals report (`last_reported_quarter`, from
  `derived.estimate_surprises`): Yahoo names Costco's third quarter right
  after its first was reported, and none for the second.

**The anchor check.** A page's figures are placed by the provider's
consensus of the same day (the API's read, section 13). A metric is read
from WallStreetZen only where its figures for both of the provider's
years agree with the provider's within 5% (EPS) or 3% (revenue), on the
same years or a year shifted (WallStreetZen's labels are calendar years,
a year early for Microsoft's and Visa's fiscal years); a page in another
currency than the provider's is not compared at all. Then its third year
is a far year. Finviz's figures are anchors alone, and its rate is read
where every one of them set against the provider's agrees. The report
prints each figure beside the provider's, the far years and the rate, and
why each figure left out was. `WRITE=1` appends the anchors too, each
note naming its percentages, so `22` can check them later.

Measured on the 21 listings on 2026-12-27:

| | Listings |
| --- | --- |
| WallStreetZen's EPS agrees | 16: all but Tesla and Uber (5.5% to 5.6% over), Broadcom (Yahoo named one year), TSMC and ASML (no forecast) |
| WallStreetZen's revenue agrees | 16: all but Visa and Mastercard (3.0% to 3.2% off), Broadcom, TSMC and ASML |
| A third fiscal year | 16: fiscal 2028 for the calendar-year filers, fiscal 2029 for Apple, NVIDIA, Walmart and Costco; none for Microsoft and Visa, whose three years end at the provider's second, nor for Broadcom, TSMC and ASML |
| Finviz's five-year rate | 18: all but Tesla (its EPS 7% to 9% under Yahoo's), Broadcom and ASML (Finviz in USD, Yahoo in EUR) |

No free page found prints fiscal years 4 and 5 (stockanalysis.com
paywalls them, MarketScreener and Zacks refuse scripts, Seeking Alpha
shows its later years to subscribers), so the far years reach the third,
and PEG reads the five-year rate. The skill's `references/sources.md` is
the casebook per listing and site.

**What is due** (the last sections of `22`, `make estimates-due`, and
`due` on `GET /admin/estimates/status`): a listing never read, read before
the company's last results (the provider's day for its latest actual, else
its latest 10-Q, 10-K or 20-F), read over 100 days ago, or whose provider
has failed for three days. "Manual estimates off the provider consensus of
their day" lists each manual row whose covering provider row it misses by
the tolerance, or in another currency.

**The skill** ([SKILL.md](../.claude/skills/source-consensus-estimates/SKILL.md)):
what is due; the dry run; the report judged against the casebook; `WRITE=1`;
`make overrides-check` and `overrides-load COMPANY_IDS=`, `make refresh
STAGES=estimates`, `22`; the report to the user. Rows by hand only for a
page the reader does not read that prints more, with the same anchor
check, and for the fallback below. Never a year no page prints, never a
figure the reader left out. Its evals: a plan for Apple, Tesla and ASML,
and a page off its anchors.

**The fallback.** Where the provider fails, the reader anchors against
the last consensus stored within 120 days, and the rows it writes for the
provider's two years stand as the consensus on the days the provider has
none. Past 120 days the skill records Yahoo's own page by hand, where a
second page prints the same two years within the tolerance.

Wired in: onboard-company phase 1 step 7 (the ingest with `BACKFILL=1`,
`22`, the skill) and phase 4 (`22`'s basis after the KPIs); review-company's
triage and stop condition read `22`; AGENTS.md and update-pipeline-skills
list the skill.

## 12. Forward ratios (phase 5)

Built 2026-12-28. The estimates group's third stage, `forward_bases` ([forward.py](../filings/market/estimates/forward.py), `run_forward_bases` in [stages.py](../filings/market/estimates/stages.py)), writes per priced listing, from each day its figures change, what the forward ratios divide by. The ratios pipeline reads it, published like the other two tables, and follows the estimates.

**The rules of a base.**

- **The years ahead.** `fy1` is the first fiscal year whose results were not out on the day: out from the day the provider's actual says, else the day the year's 10-K or 20-F was filed, else, for a year neither dates, 100 days after its end, the release rule's window. `fy2` is the next year, and the far year the furthest of `fy1` + 4, + 3 and + 2 the consensus holds at a positive mean, in `fy1`'s currency (an agent's reading, section 11).
- **As known.** Each year's figure is its latest placed snapshot from the day or before, seen within 120 days of it (`STALE_DAYS` in [models/estimates.py](../filings/models/estimates.py), the rule `/estimates/?as_of=` reads by), of a period not yet reported that day; another site's snapshot only where no other is known that way (section 10). A year with no such snapshot has no figure: the archive's gaps stay gaps.
- **Effect.** A base known on a day takes effect the next, as a release does. Its row's `effective_date` is that day, and a bar takes the latest row on or before its own day. A row is written only where the figures change: a snapshot's first day and the day after its stale days, the day after a year's results, a split's ex-date. A run of days with nothing ends with one empty row.
- **Twelve months ahead.** Not stored: the daily query and the period inputs blend `fy1` and `fy2` by the share of `fy1` still ahead on the bar's own day, `(fy1_end - day) / (fy1_end - fy1_start)`, held between 0 and 1 (365 days where the calendar gives no start), which moves every day. Where all the weight is on one year the other need not be held.
- **Growth.** The far year's yearly rate from `fy1`, `(far / fy1)^(1 / years) - 1`, where `fy1` is positive, else the long-term rate the provider's archived pages or an agent's page gave. The year before `fy1` is the provider's own figure beside it (`year_ago`, on the analysts' basis), from the latest snapshot that gives one, since Yahoo's trend points give a mean alone.
- **Share count.** The estimates are placed on today's share count by the ratios' split list (decision E). `split_factor` puts a close of the row's days on it by the same list, so a forward P/E divides two figures on one count, and a split's ex-date starts a row.
- **Currency.** Each metric keeps its own: TSMC's EPS per ADS in dollars, its revenue in New Taiwan dollars. An estimate that names none is in the listing's (Yahoo's pages before about 2010), and the base is `approximate`. A year in another currency than `fy1`'s is not read beside it.

**The ratios** (eleven in [catalog.py](../filings/ratios/catalog.py), family `market` for the multiples and `growth` for the expected rates, all daily and at each quarter's, trailing year's and year's close):

| Ratio | Daily | At a period's close |
| --- | --- | --- |
| Forward P/E (`forward_pe`) | the close on the provider's count over the twelve months' EPS; none at or below zero | `price / forward_eps` |
| On `fy1`, `fy2` (`forward_pe_fy1`, `forward_pe_fy2`) | over that year's EPS | `price / forward_eps_fy1`, `_fy2` |
| PEG (`peg`) | the forward P/E over the growth in percent, where both are positive | `forward_pe / forward_eps_growth` |
| Forward P/S, forward EV/Sales | market cap or EV over the twelve months' revenue | `market_cap / forward_revenue`, `EV / forward_revenue` |
| Expected EPS and revenue growth (`expected_eps_growth`, `expected_revenue_growth`) | `fy1` over the year before, in percent, where that is positive | the same, `forward_eps_fy1 / eps_year_ago` |
| Next year's (`expected_eps_growth_next`, `expected_revenue_growth_next`) | `fy2` over `fy1` | the same |
| Long-term EPS growth (`expected_eps_growth_long_term`) | the rate PEG divides by, in percent | `forward_eps_growth` |

**At a period's close.** Nine forward inputs ([ratios/forward.py](../filings/ratios/forward.py), source `estimates`) are read from the base in effect on the day of the period's `period_prices` close, on the market inputs' conventions: per share the statements count (TSMC's ADS over its five shares), on the close's share count (each figure times the close's split factor over the base's, which is 1 where the two split lists agree and 1.057 in S&P Global's 2026 spin-off, which the provider lists as a split), and in the period's reporting currency at the rates of that day. So a forward P/E at a period's end is the daily one on its close: Apple's third quarter of fiscal 2019, 16.03 both ways.

**The refresh.** `RATIOS.follows` gains `estimates`, so `STAGES=estimates` and `STAGES=kpi` run the ratios after them. `make estimates-ingest` (and a backfill, re-read or restore) runs the ratios only for a company whose forward bases in effect on its closed periods' close days moved (`ratio_reads` in [db/estimates.py](../filings/db/estimates.py)): a day's new consensus takes effect the next day, after every closed period, and moves no ratio input, while the daily query reads it at once.

**Known values** (2026-12-28). On 2019-06-18 Apple closed at 198.45, 49.61 on today's count; the archived page of 2019-06-17 gave fiscal 2019 11.44 and fiscal 2020 12.65, 2.86 and 3.1625 after the 2020 split, with 28% of fiscal 2019 ahead, so the forward P/E is 16.12. Across the 2020 4-for-1 split it moves with the price, 32.55 on 2020-08-28 and 33.61 on the 31st. Apple's last bar, 2026-12-24, gives 35.7 against a trailing 38.0.

**Coverage** (2026-12-28, the share of trading days from each listing's first base on which it has `fy1` and `fy2`, and for PEG a growth rate, from `22`):

| Listing | From | Forward P/E | PEG | Forward P/S |
| --- | --- | --- | --- | --- |
| AAPL | 2003-10 | 77% | 74% | 77% |
| META | 2012-05 | 78% | 71% | 78% |
| GOOGL, AMZN, MSFT, TSLA, AMD, WMT, PLTR | 2003-2020 | 70-73% | 53-67% | 68-72% |
| NFLX, NVDA, UBER, V, SOFI, COST | 2003-2021 | 62-66% | 40-63% | 58-65% |
| AVGO | 2011-04 | 54% | 48% | 55% |
| MA | 2007-01 | 47% | 46% | 46% |
| TSM, SPGI, MCO | 2003-2004 | 41-42% | 38-39% | 38-42% |
| ASML | 2004-05 | 28% | 25% | 28% |

These are before the archived pages' EPS trend (section 10), which on the five years to 2026-12-29 takes the days with a forward P/E from 59.4% to 72.9% of the 21 listings' trading days, and other sites' archived pages, which take them to 84.4% (measured in memory, 2027-01-01). 2017 has none for any listing (the archive kept no copy of Yahoo's page that year), mid 2025 to September 2026 little, and PEG on the archive's rate ends in November 2024, when Yahoo stopped printing it; since 2026-12-27 the agent's far years and Finviz's rate give it again. `22` lists each listing's last bar that lacks a figure (Broadcom's second year, until Yahoo rolls it) and the coverage by year.

## 13. API and diagnostics (phase 2 on)

Built in phase 2 ([api/estimates.py](../api/estimates.py)):

- `GET /estimates/?ticker=&as_of=`: the consensus as known on a day, by default the series' last day: per fiscal quarter, year and the long-term rate, the latest snapshot seen within 120 days whose results were not out, each with its range, analysts, year-ago figure, currency, `as_of`, `seen_through`, origin, source, both period ends and `split_factor`, and the next earnings date. A ticker resolves to its own series, else its company's first listing that has one (GOOG reads GOOGL's).
- `GET /estimates/history?ticker=&metric=&fiscal_year=&fiscal_quarter=`: every snapshot of one period, by day, with the day its results came out, and for a quarter its row of `/estimates/surprises` (phase 3). The long-term rate takes no fiscal period; every other metric needs both.
- `GET /estimates/surprises?ticker=` (phase 3): each quarter's final consensus, the provider's actual and the surprise on today's share count, the company's own GAAP and non-GAAP diluted EPS beside them, and the `basis`, oldest first.
- `GET /admin/estimates/status`: every priced listing's series as the last run left it, `missing` for one never stored, the days each is behind the newest, and the counts by status.

Diagnostic `22` ([22_estimates.sql](../sql/diagnostics/22_estimates.sql)), every section with `company_id`:

- priced listings with no series;
- series whose last run failed, or that no run checked for three days;
- provider dates no fiscal period takes;
- listings whose last day lacks a quarter ahead or two fiscal years ahead, for EPS or revenue (on 2026-12-26, Broadcom: Yahoo still served fiscal 2026, reported on 2026-12-09, and fiscal 2027 alone);
- a consensus that moves more than 25% from one snapshot to the next, on today's share count, with no release in the ten days before;
- coverage by company, origin and year.

Phase 3 adds:

- quarters whose actual follows neither of the company's EPS series, where it prints both;
- the basis of the provider's actuals by company, a count, not a defect;
- archived pages read as nothing, by year, with the first one's address;
- archived figures in another currency than the live ones (TSMC's revenue);
- in the jump section, only snapshots at most 14 days apart, and the record's report days as releases.

Other sites' archived pages (section 10) add a section that sets each listing and site against the provider's figure of the same period within the 14 days before, listing those whose median is past 5% (EPS) or 3% (revenue) on five pairs or more; the sections on the provider's runs, its last day and the due listings leave the sites' series out (`site_archive.SITES`, which a test holds against the file), and `GET /admin/estimates/status` gives them no `behind_days`.

Phase 4 adds the due list on the status (`due`, the rows of `make estimates-due`), manual rows off the provider consensus of their day, and the listings due a reading (section 11).

Phase 5 adds each listing's last bar with no forward P/E, PEG or forward P/S to divide by, and the share of each year's trading days with a forward base (section 12). The forward ratios are served by the ratios API, `GET /ratios/`, `/ratios/latest` and `/ratios/periods` (docs/ratios.md, section 9); the daily response's `ETag` digests the listing's forward bases too, and its rates cover their currencies.

## 14. Implementation phases

Each is one PR, green on `make all`.

0. **Design doc** (built, 2026-12-26): this document. Ratios.md's gap 7 points here.
1. **Store and live ingest** (built, 2026-12-26), shipped with phase 0: migration 0013's raw tables, the models, the protocol, the Yahoo adapter with its crumb, payloads in the blob store, the merge rules, the lock, `make estimates-ingest`, backup and restore, the schedule line.
2. **Placement and API** (built, 2026-12-26). The `ESTIMATES` record with `consensus_estimates`, the fiscal years ahead, the split step, the `/estimates` endpoints, diagnostic `22`, and the refresh after each ingest.
3. **History** (built, 2026-12-27). Yahoo's quarterly record and `estimate_surprises`; the archive and `BACKFILL=1`; `/estimates/surprises`; four sections of `22`; coverage measured per company (section 10).
4. **Agent tier** (built, 2026-12-27). `manual-estimates.csv` and its checks, the page reader, `make estimates-due` and `make estimates-pages`, two sections of `22`, the skill with its references and evals, the onboarding and review edits (section 11). The skill's first run for the 21 companies waits for the owner.
5. **Forward ratios** (built, 2026-12-28). `forward_bases`, the nine forward inputs and eleven ratios of the catalog, the forward columns of the daily and latest queries, `follows`, two sections of `22` (section 12).
6. **Docs** (built, 2026-12-28), written with each phase: AGENTS.md (the pipeline, the tables, the Analyst estimates section, the guardrails on `raw.estimate_*` and `manual-estimates.csv`), the README (the commands, the `/estimates` endpoints, the forward ratios), and the skills (`source-consensus-estimates`, the estimates steps of `onboard-company`, `22` in `review-company`).
7. **UI** in `~/Git/stonks-ui` (built, 2026-12-29), from the `/estimates` endpoints alone. An estimates page per company (`/<ticker>/estimates`): the consensus as known on a day (by default the last stored, `as_of=` in the URL), each quarter and year ahead with its EPS and revenue, the analysts' range and count, the change over the provider's figure a year before, the long-term rate, and each figure's origin, linked to the page where it names one; how one period's consensus moved, a step line of the consensus as known on each day (the latest snapshot seen within 120 days, the rule `/estimates/?as_of=` reads by, so a break is a run of days none reached: the archive's 2017 and mid 2025 to September 2026), the analysts' lowest and highest as dashed lines, each snapshot's first day marked by its origin, the day the results came out with a quarter's actual, and a click on a day naming its snapshot's source (the archived copy, the page and its quote); and each quarter's EPS as the provider reports it against the final consensus before it, a click on a quarter drawing its revisions. On the ratios page the valuation chart draws P/E beside forward P/E, P/S beside forward P/S and EV/Sales beside forward EV/Sales (`compare=0` in the URL turns it off). Checked against the API: on 1,126 sampled days across the 21 companies the page's consensus as known is the one `/estimates/?as_of=` returns. Found while building it: Yahoo's quarterly record is on the share count before the 2024 splits of NVIDIA and Broadcom (10-for-1) and Walmart (3-for-1) for the quarters before them, which `estimate_surprises` read as on today's count, so their bars before the split stood ten and three times too high; fixed in the surprises stage (section 10, `record_switches`), with Netflix's 2025 split and S&P Global's 2026 spin-off, found the same way.
8. **The capture** (section 18), in three PRs: the universe, the nightly run and its check, with the Mac's launchd agent (built, 2027-01-01); the weekly membership update, the server and the bucket; the import into `raw.estimate_*` and the onboarding's use of it.

## 15. Decisions

Taken by the owner (2026-12-26): the agent skill for years +2 to +5, and history from the archive and Yahoo's quarterly record with honest gaps (section 1).

Taken while building phases 1 to 3, and open to the owner's change:

| # | Decision | Taken | Why |
| --- | --- | --- | --- |
| A | A per-share mean that jumps | Stored, with a warning; no refusal and no `FORCE` | A refused day is lost for good, and a new row overwrites nothing (section 7) |
| B | Deleting a ticker with estimates | Refused (`ON DELETE RESTRICT`) | The provider cannot give them back |
| C | Where the agent's rows live | A config table loaded from the CSV, not `raw` | The raw tables hold what the ingest observed. The CSV is in git and reproducible, as the KPI manual facts are |
| D | How long a gap a row spans | Seven days (`MAX_GAP`) | The EPS trend can confirm a week; a longer outage starts a new row, so a span means seen |
| E | The splits the estimates are put on today's count by | **Changed by the owner (2026-12-29): the ratios' list** (`valuation_splits`: `derived.stock_splits` on the provider's ex-dates, the provider's own split only where no filing could show one), and the provider's own list only to judge Yahoo's record | First the provider's own list (`raw.price_actions`), which needed nothing rebuilt first; it put S&P Global's figures before its 2026 spin-off 5.4% low, a split the filings never show. The pipeline now follows the splits, so `STAGES=splits` runs it |
| F | How far a placed period's end may sit from the provider's date | 31 days, not the plan's 20 | Costco's third quarter ends 21 days before the month end Yahoo gives it; the calendar's quarter grid allows 30 |
| G | The day a period's results came out | The provider's reported day, else the period's own 10-Q, 10-K or 20-F filing day | Both are stored inputs of the pipeline; the earnings release date the prices read is decision 10's rule, used from phase 5 for the day a forward base takes effect |
| H | Where Yahoo's quarterly record goes | Its own table, `raw.estimate_reports`, keyed by the reported day; no one-day snapshot of the quarter, as the plan had it | The record names no period end, rounds to cents on today's count, and gives the final consensus only, which no forward ratio reads |
| I | Which archived days are read | Only those before the listing's first live day | From then the live rows are the better copy of the same figures |
| J | A copy that gives no consensus | Kept as an `archive_unread` payload, with its text, and its week counted as read | A consent page or an unread layout would otherwise be downloaded again by every backfill; `22` lists them by year |
| K | The surprises read the KPI EPS | The pipeline follows `kpi`, so `STAGES=kpi` rebuilds the estimates group after the KPIs | A pipeline reads another's tables only where it follows it (the architecture test); the estimates group takes seconds |
| L | The archive's currency | As the page gives it, else none; never the live one's | TSMC's archived revenue is in US dollars and its live revenue in New Taiwan dollars, so filling one from the other would be wrong |
| M | What an archived copy's payload holds | What the parser read (the quoteSummary JSON or the page's text), not the HTML | The 2023-2024 pages are 660 to 960 KB gzipped; the figures and the text a quote is read from are kept |
| N | The lock between a backfill and the day's run | The day's run waits up to 15 minutes for it; a backfill takes it per page | A backfill of hours then never makes the scheduled run lose a day |
| O | The agent's file and table | `manual-estimates.csv` and `config.manual_estimates`, not the plan's `consensus-estimates.csv` | `derived.consensus_estimates` already holds the placed consensus; one name for two tables would be read for the other |
| P | The anchor tolerance | 5% for EPS and 3% for revenue, not the plan's 3% and 2% | Measured on the 21 listings: WallStreetZen runs 1% to 3% over Yahoo for most, the same way for both metrics, and the plan's bounds would have left out 3 of the 16 listings whose EPS passes (Alphabet, Mastercard, SoFi) and 9 of the 16 whose revenue does; a page on another basis (Tesla's and Uber's EPS, 5.5% over) still misses |
| Q | Which pages | WallStreetZen and Finviz, read by code (`make estimates-pages`); the browser only by hand | The plan's first choice, MarketScreener, refuses scripts; the two read by code give the third year and the rate for most listings, the same way on every run |
| R | The anchors | Recorded as rows beside the far years, and left out of the placed table where the provider's row of the day covers them | They say which consensus the page was on, so `22` checks a reading after the fact; and where the provider fails they are the consensus of the day |
| S | Ids | From the company's block, as every config file with ids | Two runs on two companies never take one id (AGENTS.md, Ids per company) |
| T | When a listing is due | Never read, read before its last results, read over 100 days ago, or its provider failing for three days | A release rolls the years; the plan's "a far year that became `fy2`" is that same day |
| U | Finviz's next quarter | The quarter after the latest the provider's actuals report, compared only where the provider has it | Yahoo skips a quarter right after a release (Costco), and setting Finviz's figure against the wrong quarter threw its rate away |
| V | How far out | The third fiscal year and a five-year growth rate | No free page found prints years 4 and 5 (section 11); the owner asked for 3 to 5 years |
| W | A stored NaN | The loader reads a numeric NaN or infinity as null, in every table; the archive parser reads "NaN" as no figure | Six of Tesla's archived 2010 rows hold a year-ago NaN, raw rows are never edited, and a Polars decimal cannot hold one. All 92 decimal columns of the registry are numeric in Postgres, and on 2026-12-27 no other table held a non-finite figure |
| X | Estimates dated before the listing | Left out at placement; the raw rows stay | A ticker can name another issuer before a listing (Visa's V was Vivendi Universal's to 2006), and the archive reads pages by symbol; the listing's first trading day is the one date every priced listing stores |
| Y | Undated years on the 2003-2004 pages, and reading stored copies again | The year the current quarter falls in, by the listing's year-end month, and the next; `make estimates-reread` adds only the periods a day's copy gives and its rows lack | The page prints "Current Year" and "Next Year" with no date, and the year-end month is the one every later page and the live rows give. A stored row is never changed, so a parser fix can add what it missed and cannot rewrite what it read |
| Z | A company that changed its ticker | Its former symbols' archived pages, inside the dates `archive-symbols.csv` gives, and not the listing's own symbol's there | The archive keeps a page under the symbol of its day, so Meta's 2018-2022 copies are under FB; a symbol before its company took it named another issuer, as decision X found for Visa |
| AA | When a year's results are out | The provider's actual, else the year's own 10-K or 20-F, else 100 days after its end | The release rule's window (core/releases.py); Costco's fiscal 2005 and Visa's fiscal 2026 have no snapshot or actual that dates them, and reading `fy1` from the snapshots alone had taken a reported year for the next |
| AB | An estimate that names no currency | The listing's, marked `approximate` | Yahoo's pages before about 2010 print none; for the 19 US filers they are dollars, and TSMC's and ASML's 2004-2008 rows are left to read |
| AC | The year before `fy1` | The latest snapshot of `fy1` that gives it | Yahoo's trend points carry a mean alone, and on most days the latest snapshot is one |
| AD | The forward ratios' share count | The ratios' split list for the daily ratios; at a period's close the market inputs' count, the estimate times the close's factor over the base's | Since decision E changed (2026-12-29) the estimates and a period's market inputs are on one list (ratios.md section 5), so the two give the same ratio |
| AE | When the ratios follow the estimates | Every refresh that names them, and after `make estimates-ingest` only where a closed period's base moved | A day's consensus takes effect after every closed period; rebuilding 21 companies' ratios each morning would move nothing |
| AF | A forward input's source | `estimates`, a value 0012's check on `ratio_inputs.source` now allows | Its quote names the consensus and the day it was known; no filing or document stands behind it |
| AG | The currency of the company's EPS beside an actual | Its statements' reporting currency, the year's else the most named (`statement_lines`); the KPI unit only for a company with no statement lines | The catalog's unit is `usd_per_share` for every company, and the KPI tables print TSMC's EPS in New Taiwan dollars and ASML's in euros under it |
| AI | The forward P/E's gap from mid-2025 to the first live day | Other sites' archived pages, origin `other_site`, a source per site: stockanalysis.com's table, and FactSet's month and three months back on MarketWatch and Barron's; read only where no other figure of the period is known, dollars only, from 2024 | The owner asked for the gap filled from public data (2027-01-01) and chose a separate origin; Yahoo's archive holds no copy of the page there, and these sites agree with Yahoo within tolerance 81% to 89% of the time, a median 0.6% to 2% apart |
| AH | An archived page's EPS trend | Kept as snapshots of the days it recalls, origin `archive_trend`, ranked after `archive`; left out on a day a provider or archive row covers, after its period's results, where its own trend contradicts it, and where no count places it beside its period | The owner asked for the forward P/E's gaps of the last five years filled from public data (2026-12-30), and chose a separate origin so a recalled figure stays apart from a page's own; the recall agrees with the page of its day within 5% in 99.1% of the year figures of 2018-2022 and 87.9% from 2023 |

Taken for the capture (phase 8, 2027-01-01), the first four and AN with the owner, AP to AS with the membership update:

| # | Decision | Taken | Why |
| --- | --- | --- | --- |
| AJ | Which companies the capture keeps | About 1,000 US-listed, by tier (section 18.1), each tier filled by three months' dollar volume, one listing a company, every company of `company-ids.csv` beside them; a listing leaves on a delisting only | The owner chose the size and the tiers (2027-01-01). Dollar volume is the one free measure of how widely a listing is followed that every listing has; a series cut where a company shrank would leave the survivors alone in the history |
| AK | How often | Every night, every listing; the rating history, profile and quote type once a month a listing, and the record once, then monthly | A week between captures loses the revenue consensus and the week before a release, when it moves most; 1,000 listings are 20 minutes a night at the live pace |
| AL | Where the capture lives | Files outside the database, one line a fetch in sealed, gzipped parts with manifests, the body in the live ingest's canonical JSON | Most of the companies have no `core.tickers` row for `raw.estimate_*` to name, a file is copied off the machine as it is, and the same bytes make the same payload hash when a company is imported |
| AM | Who runs it | A server (a DigitalOcean droplet in New York), tested on the Mac first, the Mac the fallback | The owner's choice (2027-01-01): a laptop asleep or away loses the night for good |
| AN | The off-site copy | An S3-style bucket, synced append-only | The owner's choice (2027-01-01); until then the database, the blob store and the backups sit on one disk |
| AO | A new company between two membership updates | Waits for the next update, at most a week; a new listing of $1 billion or more is admitted then whatever its volume or analysts | Analysts start after the quiet period, about 25 days after a listing, and those first estimates are the history worth having |
| AP | How often the companies outside the list are checked | Every week, all of them | Yahoo's batch quote of every listed ticker is 72 requests; a quarter a week, as planned, saved little and left a company that cleared its floors a month late |
| AQ | What removes a member | Yahoo not knowing its symbol ten nights in a row, or the SEC's tickers file listing the company on no exchange for 30 days; a delisting or deregistration filing is evidence only | Sysco's Form 15-12G and Criteo's Form 25 of December 2026 are for companies still listed (a class of notes, a move between exchanges); the provider ceasing to answer is what ends the history worth keeping |
| AR | A ticker change | The old row ends the day before, a row of the new symbol begins, one CIK | The import joins a company's symbols by CIK, and two rows keep each symbol's days |
| AS | The live list's files | A new file for each list that changed, named by the run's start and its host, under the capture's root; the git file's word on top | A file is never written again, so the bucket's copy stays append-only and every earlier list is kept; two hosts never take one name |
| AT | The git file's rows and the live list | **The owner's choice (2027-01-02): kept apart.** Pins, exclusions and hand-added rows are put on top each time the list is read and never written into the live list | The other way, the git file's tier overriding a live copy of its row, was offered. Written into the live list, a pin outlived its removal from the git file: asked every night, and no rule could remove it |
| AU | How a captured day joins the stored rows | A day after the listing's last provider day by the live merge; one on or before it dated beside the stored rows, changing none; a day with a payload stored skipped; the record as a whole view | The import gives the rows a live run of those days would have, and a listing onboarded after months of capture, or a day the live ingest missed, never moves what the live ingest stored |

Left to the owner, with the plan's defaults:

| # | Decision | Default |
| --- | --- | --- |
| 1 | The forward EPS a forward P/E divides by | The NTM blend, with `fy1` and `fy2` served beside it |
| 2 | PEG's growth | The far years' yearly rate, else the stored long-term rate |
| 3 | How long a snapshot stays usable | 120 days |
| 4 | Archive density | At most one capture a week per listing |
| 5 | Who starts the agent pass | By hand, from `make estimates-due`; a weekly scheduled Claude task is the alternative |
| 6 | When forward P/E ships | With ratios phase 5 |
| 7 | The extras in the same Yahoo response (price targets, ratings, revision counts) | Kept in the payloads, parsed later |

## 16. Tests and verification

Phase 1, no network:
- the Yahoo adapter on recorded responses (`tests/filings/market/fixtures/yahoo_estimates_{aapl,tsm,cost}.json`, 2026-12-26): Apple's four periods and their trend, TSM's two currencies, Costco's stale `0q`;
- the crumb fetched once a thread, and again on a 401;
- an unknown symbol;
- the merge rules: same-day replace, extend, a gap of 7 and 8 days, trend skipped under a provider span, trend that extends a trend row, the provider's row winning a tie;
- the ingest with a fake store and provider: a failure kept to its listing, a second run that writes nothing;
- the store against Postgres: one transaction, `seen_through`, the restrict on delete, backup and restore round-trip with a merge;
- the scripts' exit codes;
- the architecture test.

End to end, phase 1: `make estimates-ingest TICKERS=AAPL,TSM,COST` twice (the second writes no row and moves `seen_through` only); `psql` shows Apple's `0y` EPS mean equal to Yahoo's page that day; the 21 listings in one run.

Phase 3, no network:
- the quarterly record on a recorded page (`yahoo_record_aapl.json`): an expected date of another event left out, a midnight in New York read as its own day;
- the archive's listing: the symbol's own pages only, one copy a day, a day in New York, a week by ISO week;
- the three layouts on copies cut from real ones (`yahoo_archive_{aapl_2003,aapl_2005,tsm_2014,aapl_2023,aapl_2020,aapl_2025}.html`): periods by month, by year alone, and none at all (2003, whose quarters follow its history only where the year-ago figure says so), TSMC's US-dollar revenue, the JSON layouts' currency from the price, a page of no consensus;
- the year check, and the printed figures (parentheses, scale letters, percents, "N/A");
- the dated merge: a page's day with its address and text, a week unchanged extending the row before, a day the provider saw;
- the page's EPS trend: the table's four columns with the text they were read from (`aapl_2023`), "EPS Trends" to 2016 (`aapl_2003`), the JSON layouts in the price's currency, a column whose current estimate is not the EPS table's left out, a misprint its neighbours contradict, a payload recalling what its page did, and a copy's address read back;
- the recalled merge: a row of its day with the copy and its row, a day a page or the provider saw, a run of one mean as one row, an earlier copy's row extended, a day that has a row and the copy's own day, the rows pending once a page's figures are written;
- the backfill and the re-read storing a copy's trend beside its figures, a re-read adding only the trend and nothing on a second run;
- placement of the trend: a day a page covers, the rank after the other origins, the days on and after the period's results, and the count each point is placed on across Tesla's 2022 split (a copy after the split recalling the days before it on the new count, one before it on its own, the days after it on the old, and a point with no page of its period);
- the backfill with a fake store and archive: a copy that fails and the next one of its week, a week read once, `WEEKS=1` taking the latest, a page of no consensus kept as `archive_unread`, a second backfill fetching nothing;
- the surprises on Tesla's 2022 across its 3-for-1 split: a live actual before the split on today's count, the record's quarter where no live actual names it, GAAP, adjusted and unknown, a KPI in another currency not compared, a KPI in its statements' currency whatever its unit says (TSMC's shape not compared, ASML's compared), a record left on the old count put on today's; the record's switches on NVIDIA's 2024 shape, a split the record applies, and too little evidence (figures of a cent, two quarters, no company EPS);
- the store against Postgres: the record and the archive stored beside the live rows, the series' state kept, the refresh placing both and the API reading them, a backup that keeps the record, a backup written before the record existed;
- the endpoints, the scripts' flags and a backfill failure kept to its listing;
- other sites' pages (`tests/filings/market/test_estimates_site_archive.py`): a site's listing (the symbol's own page, one copy a day, from 2024, MarketWatch's other exchanges left out), stockanalysis.com's years after its last reported one, dated from it, with the analysts' basis where it prints two EPS and the currency it names, FactSet's month and three months back and never `Current`, a report day on another calendar, a copy served from another day, the backfill and re-read under the site's source, the listings refused; their placement (their source kept, a recalled day after the results, the count across a split, a manual row beside them), the forward bases' rule, the API's against Postgres, and `22`'s list of sites.

Phase 5, no network:
- the rules of a base (`tests/filings/market/test_estimates_forward.py`): the share of `fy1` ahead and the twelve months' blend at a year's start and end; `fy1` rolling on its results day; a base in effect the day after it is known; staleness at days 120 and 121, one empty row ending the figures; a year its snapshot says is reported; the year before from an earlier snapshot than a trend point; the far year's yearly rate, none from a loss; a year in another currency than `fy1`'s; a figure that names no currency; Apple's 4-for-1 split of 2020; a day that changes nothing;
- the stage on placed frames, empty inputs, and inputs shuffled;
- the inputs at a period's close (`tests/filings/ratios/test_forward.py`): the base in effect on the close, none before it, the far rate before the long-term one, a split the provider lists alone, TSMC's per-share EPS in New Taiwan dollars, a day the rates do not reach;
- the period ratios of the eleven keys, a loss and a negative growth giving none;
- against Postgres: the daily query's forward columns across a split, a stale base, `/ratios/latest`, and the estimates' `ratio_reads` hash moving only with a base in effect on a close;
- the endpoints' `ETag` moving with the forward bases, and the ratios refreshed only where that hash moved.

End to end, phase 5 (2026-12-28): the 21 companies refreshed; the known values of section 12.

Phase 8, no network (`tests/filings/market/test_estimates_capture.py`, `test_estimates_universe.py`):
- a line's body the live ingest's payload, byte for byte; a failure kept as a line; parts sealed every hundred lines with manifests, each day apart, never written twice, a `.partial` file no data, a changed part found by `verify`; the last `ok` line of a day counting, the prefix picking a listing; a batch answering for each of its symbols;
- what a night owes: only what today lacks, the monthly extras on a listing's day or after it, the record's sweep at its cap then monthly;
- the run: every answer kept, the S&P 500's trend once, a second run asking only the unknown listing, an answer with no result kept as an error, the breaker after failures in a row and the next run resuming, a refused crumb stopping at once with exit 3, a held lock, and a run with no `DATABASE_URL`;
- the universe file's checks, a listing's first and last day, pins and exclusions over the live list; the first build's tiers by dollar volume, the analysts of a small company, one listing a company and the onboarded one first, no preferreds, warrants, funds or blank checks; the SEC's tickers file and a filer by its annual report, a registration, or an older page;
- the Yahoo adapter's summary with other modules, the batch quote and the record's pages as received.
- the weekly update (`test_estimates_membership.py`): a new listing of $1 billion admitted at once and a smaller one left to the floors, a company that clears its floors admitted whatever the list's size, blank checks, warrants, trusts and funds left out, a small company's analysts, an exclusion never admitted; a filing alone removing nothing, ten unknown nights and no admission back, thirty days off the exchanges, a pin held while the git file pins its company and removable once it does not, a git row reported and never written, a member below every floor kept, a rename and an exchange move; the form index, the baseline copy and the nights served; the git file over the live list, the first live list without its pins and exclusions, a pin taken out of the git file no longer asked, and the fold back into it; a whole update on a fake SEC and Yahoo, its files and what it read;
- the bucket: the sync's arguments (by size, never deleting, no locks or partial files), a damaged part never sent, the sync after a run only where a bucket is named, the backups alone, the bucket's listing against this copy.
- the import (`test_estimates_import.py`, and against a database in `tests/filings/db/test_estimates.py`): the captured days of Apple's, TSMC's and Costco's recorded responses, with the consensus moving and a day missed, give the rows, payloads and bytes the live ingest gives; days before the first live day dated beside its rows, changing none, and a day the live ingest saw skipped; a dry run writing nothing and counting what the import writes; a second import writing nothing; the record adding a row only where a figure changed; a company found by its CIKs under each symbol it had, and not by a symbol another company held; a part that names none of the symbols not opened.

Later:
- the CSV's checks;
- `make refresh-snapshot` and `refresh-compare` leaving every existing table equal;
- the skill's evals, then one company sourced start to finish by an agent that has only the skill.

## 17. Risks

- **Yahoo is unofficial.** It has already dropped the five-year rate and frozen one history endpoint. The payloads, the interface and the manual tier bound the damage, and stored history is never lost.
- **The crumb.** A change to Yahoo's cookie flow (a consent page in some regions) stops every fetch at once. The run fails loudly, the series say `failed`, and the agent tier's fallback covers `fy1` and `fy2` until the adapter is fixed.
- **The agent tier is the least reproducible part.** The anchor check, the quote and URL on every row, and `22`'s off-anchor section make an error visible. Two runs can still read different pages.
- **Sparse history for small caps.** Moody's has 45 capture days in 22 years, so its forward P/E before the first live run is mostly gaps, by the owner's choice.
- **Street against GAAP.** A forward P/E on adjusted EPS beside a trailing P/E on GAAP EPS is the convention. The API labels the basis.
- **Terms.** The sites' terms allow personal use at most, which is the owner's stated use.
- **The capture's host.** Yahoo may refuse a datacenter's address where it answers a home one; the probe from the server decides, the command is the same on either, and the breaker and the health check make a refused night loud. A night nobody captured is lost for every company not priced.

## 18. The capture (phase 8)

The live ingest keeps the consensus of the priced listings only, and a company onboarded later has no history before its first day: Yahoo recalls its EPS mean 7, 30, 60 and 90 days back, no revenue and no range, and the archive's copies of its page are thin (none in 2017, few from mid 2025 to September 2026), while the archive's listing has refused this machine since 2026-12-31. The capture keeps Yahoo's raw responses every night for about 1,000 widely followed US-listed companies, as files outside the database, so a company onboarded later takes its days from the capture's first ([capture.py](../filings/market/estimates/capture.py), [universe.py](../filings/market/estimates/universe.py), [listings.py](../filings/market/estimates/listings.py), [scripts/estimate_capture.py](../filings/scripts/estimate_capture.py)). It reads no database: most of its companies have no `core.tickers` row, and the host that runs it (a server) has none.

### 18.1 The universe

[migrations/data/estimates-universe.csv](../migrations/data/estimates-universe.csv) lists the listings asked for, one a company, in git: `symbol,cik,name,exchange,filer,tier,added_on,removed_on,note`.

- `filer` is the annual report the company files: `10-K`, `20-F` or `40-F`.
- `tier` is `large` ($10 billion or more), `mid` ($2 to 10 billion), `small` ($300 million to $2 billion, with at least three analysts), `foreign` (a 20-F or 40-F filer of $1 billion or more), `onboarded` (a company of `company-ids.csv` no tier took), `pinned` (always asked) or `excluded` (never asked). A pin and an exclusion say why in `note`.
- `removed_on` is the last day a listing is asked for. A listing leaves on a delisting only, never for falling in rank, so a series once begun is not cut where the company shrank.

`make estimates-universe` builds it (`EDGAR_IDENTITY`, no database): the SEC's tickers file, narrowed to NYSE, Nasdaq and Cboe and to common stock by ticker (no preferreds, warrants, units or rights); Yahoo's batch quote of every one, whose quote type must be `EQUITY`; each company's submissions for its filer and SIC (a blank check's 6770 is left out), the older pages where the recent filings name no annual report (a bank's recent filings are months of prospectus supplements); the analyst count of the small companies, most traded first, until the tier is full. Each tier is filled by three months' average dollar volume (the price times the average daily volume), the best free measure of how widely a listing is followed, one listing a company (the one `company-ids.csv` names, else the most traded class), and its last member's dollar volume is its floor. The responses are cached under `logs/estimates-universe/<day>/`, with every candidate ranked in `candidates.csv`. `make overrides-check` and CI check the file (`estimates_universe_errors` in [seed_overrides.py](../filings/scripts/seed_overrides.py)): the header, one listing asked a company and a symbol, known exchanges, filers and tiers, dates in order, a note on every pin and exclusion, and every company's first ticker of `company-ids.csv`; a run on some companies checks only their tickers.

The first build (2027-01-01) read the SEC's 9,390 tickers, 7,111 of them listed and common by ticker, 7,105 quoted by Yahoo in 72 batch requests, the submissions of the 3,518 companies of $300 million or more, and the analyst count of 158 small companies; it took 17 minutes, most of them the SEC's. It took 1,000 listings: 450 large, 250 mid, 150 small and 150 foreign (115 20-F and 35 40-F filers), every company of `company-ids.csv` among them, 572 on NYSE, 427 on Nasdaq and one on Cboe. The floors, the last member's dollar volume a day, are $227.0 million for large, $83.4 million for mid, $23.9 million for small and $60.1 million for foreign (`FLOORS` in universe.py). A listing also needs a forward EPS in Yahoo's batch quote, which Yahoo gives only where it has a consensus: without that rule the build took Sprott's physical gold and silver trusts.

### 18.2 What a night asks

| Kind | Endpoint | Holds | When |
| --- | --- | --- | --- |
| `quote_summary` | `v10/finance/quoteSummary` | The live ingest's eight modules (`MODULES`) and `summaryDetail` | Every listing, every night |
| the same | | Also `upgradeDowngradeHistory` (each rating and price target change, dated), `assetProfile` and `quoteType`, tagged `extras` | Once a month a listing, on its own day of the month (`monthly_day`: crc32 of the symbol, 1 to 28), or the first run after it, so a twenty-eighth of the listings a night |
| the same | | Also `indexTrend` (the S&P 500's P/E and growth), tagged `index` | Once a night, with the first answer |
| `quote_batch` | `v7/finance/quote`, 100 listings a request | Yahoo's forward and current-year EPS, forward P/E, shares, market cap, volume, first trade day and 80-odd fields more | Every listing, every night |
| `record` | `v1/finance/visualization` | Each quarter's final consensus and actual since 1993 (section 10), frozen since May 2025 | Every listing once, at most `--record-cap` (300) a run, then once a month on its day |

Measured on 2027-01-01 from this machine: 200 listings at one request every 1.2 seconds, none refused, 240 seconds in all; a response is 4.5 KB gzipped on average (Apple's 4.7 KB, with the monthly extras 21 KB, whose rating history holds 971 rows), and a batch quote of 100 took 0.8 seconds and 40 KB. A night of about 1,000 listings is about 1,010 requests, 20 minutes and 5 MB, under 2 GB a year. The first night (2027-01-01) answered 1,000 of 1,000 listings in 14 parts of 3.5 MB, and took 50 minutes: 20 for the batch quotes and the summaries, 30 for 300 records, about 6 seconds each, since a record is two pages or more and the endpoint reset the connection four times. So the record's sweep takes the first night's three runs and a fourth, and a record a month per listing after it adds about 3 minutes a night.

### 18.3 The files

Under `ESTIMATES_CAPTURE_DIR` (default `~/.edgar/_capture`):

```
README.md                                                      the format, for a reader without this code
universe/members/<stamp>-<host>.csv                            the live list, after each update that changed it
universe/changes/<stamp>-<host>.json                           what an update changed, with its evidence and what it read
universe/sec-tickers/<stamp>-<host>.json.gz                    the SEC's tickers file each update and the first build read
universe/asked/<stamp>-<host>.csv                              the listings a capture asked, each time they changed
yahoo/<kind>/<yyyy>/<yyyy-mm-dd>/<run>-<host>-<nnn>.jsonl.gz   a part's lines
yahoo/<kind>/<yyyy>/<yyyy-mm-dd>/<run>-<host>-<nnn>.json       its manifest
```

- `<stamp>` is a run's start in UTC (`20270103T020000Z`), so the names sort by time, and two hosts never take one name. Every file but the README is written once: the latest `members` file is the list, and the README is rewritten where its text changed. The first night's list, `universe/2027-01-01.csv`, stays where it was written.

- One line a fetch, the symbol first, so a reader picks a listing's lines by their first bytes: `symbol`, `as_of` (the day in New York when it was fetched, the live rule), `fetched_at` (UTC), `kind`, `status` (`ok`, `unknown_symbol`, `error`), `url` (without the crumb), `cik`, `host`, `modules`, `symbols` (a batch's), `tags`, `error`, and `body`, the response in the live ingest's canonical JSON, so its gzipped bytes are the payload the live ingest would have stored, hash and all. A failure is a line too, so a day records what was asked; a quoteSummary that answers with no result is an `error` line with its body.
- A part is sealed every 100 lines, and at the end of a run or on SIGTERM: written to `.partial`, flushed, renamed, then its manifest (the format, kind, day, run, host, commit, the file's SHA-256 and size, and each line's symbol, status, body SHA-256, symbols and tags). A sealed file is never written again; a later run writes parts of its own, and a reader ignores `.partial` files. Per listing and day the last `ok` line counts, as a second live run on a day replaces the first.
- The run's start and the host are in each part's name, so two hosts capturing one night never take one name.
- The weekly update's batch quotes are `quote_batch` parts too, tagged `universe`; a night does not count them as its own batch.

### 18.4 The run

`make estimates-capture` takes `<root>/.lock` (a run that finds it held stops with 0), reads the universe (the latest `universe/members/` file, with the git file's word on top, section 18.5; before the first update, the git file), writes the README and the universe's snapshot where they changed, and asks in order the batch quote of the listings no batch answered today, the quoteSummary of each listing not answered today, and the records due. After 20 failures in a row past the client's own retries (`--max-failures`), or a refused crumb, it seals what it has and exits 3: Yahoo is throttling, and the next run resumes where it stopped. A listing Yahoo does not know is asked again by each run, which costs one request. Exit status: 0 where every listing was answered today or is unknown, 1 where some were not, 3 throttled, 2 for wrong arguments. `CAPTURE_HEALTHCHECK_URL`, where set, is pinged when at least 95% were answered, and at `/fail` when throttled. `SYNC=1` then sends the files to the bucket, where `.env` names one (section 18.6); a failed sync after a complete night exits with the sync's status.

Three runs a night, each asking what the ones before it that day left. `make estimates-capture-schedule` prints the Mac's launchd agent (04:30, 05:15 and 06:00 local time, 21:30 to 23:00 in New York from Europe, after the day's revisions); `sudo pmset repeat wake MTWRFSU 04:25:00` wakes the laptop for the first. On the server, `stonks-capture.timer` runs at the same hours in New York (section 18.6).

`make estimates-capture-verify DAYS=30` reads every sealed part of those days against its manifest (the SHA-256 and size, every line's symbol, status and body hash, the day of its folder, the format), lists `.partial` files older than an hour, and prints each day's listings asked, answered, unknown, failed and not asked, the latest day by tier, and the listings not answered on each of the last three days (a delisting or a new symbol). It also checks the live list it read as the git file is checked, and prints the last week's changes. `REMOTE=1` lists the bucket against this copy: a file of another size there is a problem, and files only there are another host's, to pull. It exits 1 on a file that does not match its manifest.

### 18.5 The weekly update

`make estimates-universe-update` keeps the list ([membership.py](../filings/market/estimates/membership.py)). It runs on Sundays, needs `EDGAR_IDENTITY` and no database, and reads:
- the SEC's tickers file, kept in `universe/sec-tickers/`;
- Yahoo's batch quote of every listed common ticker, about 72 requests, kept as `quote_batch` parts tagged `universe`;
- the submissions of the companies outside the list near a floor, or new, and the analyst count of the small ones;
- EDGAR's daily form index of the days since the last update;
- the capture's own quoteSummary lines of the last 60 days, for how long Yahoo has not known a member or a listing it would admit.

Rules:
- **Admitted**, with no cap on the total:
  - A company is *new* for eight weeks after the first copy of the tickers file that lists it on NYSE, Nasdaq or Cboe: an IPO, a spin-off, a direct listing or an uplisting. The baseline is the latest copy at least eight weeks old, else the first. A new company of $1 billion or more is admitted with no volume or analyst test (decision AO).
  - Every other listed company is checked every week (decision AP), and is admitted where it clears its tier's floors: market cap and dollar volume, plus three analysts for a small company. A de-SPAC that kept its CIK joins once its SIC leaves 6770.
  - Either kind needs a common ticker (no preferred, warrant, unit or right), quote type `EQUITY`, a filer of 10-K, 20-F or 40-F, and no blank check. The ordinary rule also needs Yahoo's forward EPS. A symbol Yahoo has not known for 10 capture nights in a row is not admitted, so a member the rule below removes does not come back the same week.
- **Removed**, only on evidence, never for size or rank (decision AQ):
  - Yahoo has not known the symbol for 10 capture nights in a row. A night of errors neither counts nor breaks the run.
  - Or the SEC's tickers file has not listed the company on NYSE, Nasdaq or Cboe for 30 days, as its copies show.
  - `removed_on` is the last day Yahoo answered, never before the row's first. A removed member's files stay, and import like any other.
  - A Form 25, 25-NSE, 15-12B or 15-12G for a member's CIK is kept in the changes file as `evidence` and removes nothing by itself.
  - An onboarded member, a company of `company-ids.csv` and a company the git file pins are never removed by a rule: their evidence is reported as `held`. A live row is safe only while the git file pins its company, so a pin taken out lets the rules remove it again.
- **Renamed** (decision AR): a member's symbol is no longer in the tickers file for its CIK, and the CIK lists another common ticker Yahoo quotes as `EQUITY` with a market cap. The old row ends the day before (`renamed to META`), and a row of the new symbol begins that day (`renamed from FB`).
- **Moved**: a member listed on another exchange than its row says. The row is rewritten.

The git file's word is on top each time the list is read (`with_seed` in universe.py): an exclusion is never asked, a pin always is, and the rows added by hand for a company the live list lacks are taken, a rename's old and new symbol alike (decision AT). Those rows are never written into the live list, which holds only the rows the rules made: the first update starts it from the git file's rows but its pins and exclusions (`first_list`), and the rules read a git row but only report on it, so its rename, move or evidence is `held` for a person to edit the file. A pin taken out of the git file is asked no more from the next night. An update writes a new `members` file where the list changed, and a `changes` file with each change, its rule and evidence, and what it read (decision AS). A week with no changes writes only the tickers copy and the batch parts. The update pings `CAPTURE_UNIVERSE_HEALTHCHECK_URL` when it finishes, and stops with 3 where Yahoo throttles, leaving the list as it was. `SYNC=1` sends the files to the bucket after it. `make estimates-universe FOLD=1` writes the live list back into the git file, for a reviewed commit (monthly, after a pull), and keeps the git file's pins and exclusions.

A physical bullion trust, a 10-K filer with no forward EPS (Sprott's), would pass the new-listing rule at $1 billion. Exclude it by hand with an `excluded` row. Closed-end funds file no annual report and stay out.

The first update (2027-01-01, on a copy of the capture's root) took 5 minutes. It read 5,993 listed companies and quoted 7,105 tickers, then read the submissions of 892 companies and the analyst count of 7. It admitted none: the companies nearest the small tier's floor (Wolfspeed, Hycroft Mining, Orchid Island) have two analysts or fewer. EDGAR's form indexes of 2026-12-28 to 12-31 held 28, 17, 12 and 6 delisting and deregistration filings. Sysco's 15-12G and Criteo's Form 25 among them are for companies still listed.

### 18.6 The server and the bucket

- **The server** is a DigitalOcean droplet in NYC3 (decision AM), set up step by step in [deploy/capture/README.md](../deploy/capture/README.md):
  - Ubuntu 24.04, with Python 3.13 from the deadsnakes PPA;
  - a `capture` user, and a checkout of main at `/opt/stonks-ai` with the venv of `deploy/capture/requirements.txt`. The capture needs no database, pandas or polars: the capture, the check and the sync ran from a fresh venv of that file;
  - the root at `/var/lib/stonks-capture`;
  - two systemd timers: `stonks-capture.timer` (21:30, 22:15 and 23:00 New York, `Persistent=true`) and `stonks-universe.timer` (Sundays 21:00).
- **The bucket** is DigitalOcean Spaces, over the S3 API (decision AN), with versioning and a key per host limited to it.
  - `make estimates-capture-sync` sends this copy with `aws s3 sync --size-only`, never `--delete`, and leaves out `.partial` files and locks. It first checks the last two days' parts against their manifests, so a damaged part never goes over a good copy. A sealed file never changes, so a file of the same size is the same file.
  - `make estimates-capture-pull` is the reverse, into this copy.
  - The capture goes under `estimates-capture/`. `make estimates-capture-backup` sends the database's `make estimates-backup` dumps to `backups/estimates/`, which had been on this laptop alone.
  - The variables are `CAPTURE_S3_BUCKET`, `CAPTURE_S3_ENDPOINT`, `CAPTURE_S3_PREFIX` and `CAPTURE_S3_BACKUPS`; the keys are the aws CLI's own. The newer aws CLI adds checksums to every request, and the sync sends them only where required (`AWS_REQUEST_CHECKSUM_CALCULATION`), as Spaces asks.
- **Two hosts** may capture one night: part names carry the host, and a reader takes a listing's last `ok` line of a day. Only one host runs the weekly update, since two would fork the list.
  - The Mac pulls every Sunday at 09:00 (`local.stonks-ai.estimates-capture-pull`), then backs the database up to the bucket.
  - The Mac keeps its capture agent for the first two weeks, so the two hosts' coverage can be compared, and stays the fallback.
- **Measured** on a local S3 server (moto), with the Mac's aws CLI 2.1.13 and the 1.46 the server installs:
  - the first night's 30 files were sent, then pulled into an empty root byte for byte;
  - a second sync sent nothing;
  - `verify REMOTE=1` found 30 of 30 files and no problem.

  The droplet, the bucket, and the probe from a datacenter address are the owner's to do.

### 18.7 The import

`make estimates-import` ([capture_import.py](../filings/market/estimates/capture_import.py)) stores a listing's captured days in `raw.estimate_*` as the live ingest would have stored them, had it run on each of them, and then refreshes the `estimates` group of the companies it changed, and the ratios where their forward bases moved, as an ingest does (decision AU). It reads the Mac's copy, so pull the bucket first (`make estimates-capture-pull`). `TICKERS=` or `COMPANY_IDS=` narrow it (by default every priced listing), `FROM=` and `TO=` bound the days, and `DRY_RUN=1` counts what it would write and writes nothing.

- **Which lines.** A company's symbols are those every row of the universe's lists (`members/`, `asked/`, the first night's) and of the git file gives one of its CIKs in `core.filing_entities`, and of their lines only those the capture stamped with one of those CIKs: a symbol another company held before is not read, and a rename's old and new symbol are one series. A part whose manifest names none of the symbols is not opened. Per symbol and day the last `ok` line counts.
- **A day after the listing's last provider day** is merged as the live ingest merges it (section 7), its trend points and actuals included, in day order, each day in a transaction of its own. The newest such day is written as a live observation, which sets the next earnings date.
- **A day on or before it** (before the live ingest began, or a day it missed) is dated (`merge_dated`, origin `provider`): skipped for a group a provider row covers, extending the row in effect where the values are the same, else a row of its own day beside the rows stored. No stored row changes its values. A series of days before the first live day so ends the day before it, and the live row keeps its own start.
- **A day the store holds a payload of** is skipped: the live ingest saw it, or an import did. A second import writes nothing.
- **The record**, which the capture reads whole once a month, is merged as a whole view (`merge_whole`): a quarter whose row in effect has the same figures extends to the day however long since, so the frozen record adds no rows month after month, and a changed figure is a row of its day, origin `history`.
- **The batch quote and the monthly extras** stay in the files: no table reads them yet (decision 7).

Each listing is imported under the estimates lock, and the daily ingest waits for it as for a backfill. Measured on 2027-01-02, with the capture's first night (2027-01-01) and the live ingest through 2026-12-31: a dry run of the 21 priced listings took 3 seconds and would have written 37 snapshots and extended 388; Apple's import wrote 3 snapshots, extended 14, extended its record's 126 quarters and added none, and refreshed its estimates; a second import wrote nothing; `22` listed nothing new.

### 18.8 What comes after

- The daily ingest reading the night's capture for the priced listings, instead of asking Yahoo again.
- Tables for the batch quote and the monthly extras (ratings and price-target changes, analyst counts), once a ratio or a page reads them.
- An archive backfill for the universe once the Internet Archive's index answers this machine again.
