# Analyst consensus estimates: design and implementation plan

Status (2026-12-26): phases 1 and 2 are built. Phase 1 is the raw store, Yahoo's consensus behind an `EstimatesProvider` interface, the payloads in the blob store, `make estimates-ingest`, `make estimates-backup` and `estimates-restore`, and the schedule lines: from its first run every priced listing's consensus is kept day by day, which is the part nothing can make up later. Phase 2 is the `estimates` refresh group, which places each snapshot on the company's fiscal quarter or year on today's share count, the `/estimates` endpoints and diagnostic `22`. Phases 3 to 7 are the design below: history from the Internet Archive and Yahoo's quarterly record, the agent tier for fiscal years three to five, the forward ratios, the docs and the UI. Section 14 lists the build order, and section 15 the owner's decisions.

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
| Provider | An `EstimatesProvider` protocol, chosen by `ESTIMATES_PROVIDER` (default `yahoo`), as [prices/provider.py](../filings/market/prices/provider.py) is. Phase 3 adds a second implementation of the same history contract: the archive of Yahoo's page |
| Agent tier | `consensus-estimates.csv` in the company's folder, in git, each row with its URL, as-of day and quote. A config table loaded by `make overrides-load`, as `kpi-manual-facts.csv` is. Written only by the skill `source-consensus-estimates` (phase 4) |
| Origins | `provider` (the live response), `trend` (Yahoo's EPS mean 7, 30, 60 and 90 days ago, which seeds the 90 days before the first run and fills missed runs), `history` (Yahoo's per-quarter record), `archive` (the Internet Archive's captures), and `manual` (the CSV). Where two give one period and day, the first in that order wins |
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
    csv["companies/&lt;ticker&gt;/consensus-estimates.csv (agent skill)"] -->|phase 4| cfg["config.consensus_estimates"]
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
| Yahoo `v1/finance/visualization` (earnings) | Each quarter's EPS consensus, actual and surprise: 127 of Apple's quarters from 1993 | Stopped updating in mid 2025. EPS rounded to cents on today's share count (0.01 for Apple's 2000 quarters) |
| The Internet Archive's captures of Yahoo's estimates page | The same four periods as they stood on the capture day, with analyst counts and the five-year growth rate. `finance.yahoo.com/q/ae?s=` from 2003 to 2016 (HTML tables), `/quote/<T>/analysis` from 2018 (JSON in the page). Both parsed in a probe: Apple's June 2007 capture gives FY07 3.54 and FY08 4.07 (25 analysts) and 21.1% a year; June 2019 gives 11.43, 12.62 and 12% | Density follows the ticker: 1,176 capture days for Apple, 45 for Moody's |
| Free pages for years +2 on | MarketScreener shows three years, Finviz a five-year EPS growth rate | stockanalysis.com paywalls them. MarketScreener (403) and Zacks refuse scripts. Nasdaq's API timed out. Hence the agent, in a browser |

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
| [filings/market/estimates/ingest.py](../filings/market/estimates/ingest.py) | sources | One listing's update, and many at once | 1 |
| [filings/market/http.py](../filings/market/http.py) | sources | Extended: query parameters, text, a visit for cookies, `Unauthorized` | 1 |
| [filings/db/estimates.py](../filings/db/estimates.py) | storage | The store, the run lock, backup and restore | 1 |
| [filings/scripts/estimates.py](../filings/scripts/estimates.py) | composition | `make estimates-ingest`, `-backup`, `-restore` | 1 |
| [filings/market/estimates/placement.py](../filings/market/estimates/placement.py) | sources | Placing a period, the years ahead, the day a period's results came out, the split switch, pure | 2 |
| [filings/splits/counts.py](../filings/splits/counts.py) | sources | `per_share_factor`: a per-share figure onto today's count across the splits after its day, for any pipeline | 2 |
| [filings/market/estimates/stages.py](../filings/market/estimates/stages.py) | pipelines, layer `estimates` | The `ESTIMATES` record: `consensus_estimates`; `estimate_surprises` (3), `forward_bases` (5) | 2, 3, 5 |
| `filings/market/estimates/forward.py` | sources | Staleness and the NTM blend of the forward bases | 5 |
| `filings/market/estimates/yahoo_history.py`, `yahoo_archive.py` | sources | Yahoo's quarterly record; the archive's captures (CDX listing paced and retried as [documents/ir.py](../filings/documents/ir.py) does, at most one capture a week) | 3 |
| [api/estimates.py](../api/estimates.py) | composition | `/estimates` endpoints | 2 |

Reused as they are: `Client` and `Throttle`, `priced_tickers()` and `resolve_listings` of the prices, `calendar_of` with `FiscalCalendar.period_of` and `period_end_of`, the own filing days of the ratios, the run-lock pattern of [db/prices.py](../filings/db/prices.py), `refresh_companies`, `Pipeline.follows`, and (phase 5) the release rule of [prices/periods.py](../filings/market/prices/periods.py).

## 5. The provider interface

```python
class EstimatesProvider(Protocol):
    name: str                                        # stored with every row: "yahoo"
    def symbol_for(self, ticker: str) -> str: ...    # BRK.B -> BRK-B, as the prices
    def consensus(self, symbol: str) -> Consensus: ...
```

`Consensus` holds the symbol, `as_of` (the day in New York when the response was read), the estimates, the trend points, the actuals, the next earnings date, the payload as received and its URL without the crumb. An unknown symbol raises `UnknownSymbol`. A network or provider error raises, and the caller keeps it to the one listing. Phase 3 adds `history(symbol, since)` for the sources that serve past days.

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
    origin ('provider', 'trend', 'history', 'archive'), metric ('eps', 'revenue', 'eps_growth_long_term'),
    period ('quarter', 'year', 'long_term'), period_end (the provider's; null for long_term),
    as_of, seen_through, mean, low, high, analysts, year_ago, currency,
    source_url, quote (an archive capture's), payload_sha256

raw.estimate_actuals    id; unique (ticker_id, source, origin, metric, period_end, as_of)
    the provider's own reported figure (the street's basis) and its final consensus:
    reported_on, actual, estimate, currency, as_of, seen_through, payload_sha256

raw.estimate_payloads   PK (ticker_id, source, kind, observed_on)
    kind ('quote_summary'; phase 3: 'history', 'archive'), fetched_at, url, sha256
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
derived.estimate_surprises   per fiscal quarter: final consensus, provider actual, surprise, and   phase 3
    basis ('gaap', 'adjusted', 'unknown': which of our EPS series the actual follows)
derived.forward_bases        per listing and effective_date: eps_fy1, eps_fy2, eps_ntm, revenue_fy1,   phase 5
    revenue_fy2, revenue_ntm, eps_growth_long_term, as_of, origin, approximate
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

The `estimates` pipeline ([stages.py](../filings/market/estimates/stages.py), the `ESTIMATES` record) runs after the prices and before the ratios. Its one stage so far, `consensus_estimates`, reads `raw.estimate_snapshots`, `raw.estimate_actuals`, the provider's split list in `raw.price_actions` and `core.filings`, and writes one row per snapshot a fiscal period takes. `make estimates-ingest` refreshes the group for every company whose estimates it changed, and a plain `make refresh` runs it after the prices, so a new filing that moves a quarter's end moves its estimates with it. `make refresh COMPANY_IDS= STAGES=estimates` rebuilds it alone. The rules are pure, in [placement.py](../filings/market/estimates/placement.py):

- **Placing a period.** The provider's month end is placed by the company's fiscal calendar (`calendar_of`, from its filings), on the quarter grid an untagged document's column is placed by (`FiscalCalendar.period_of`), and kept where the period it names ends within 31 days of the provider's date (`PLACE_DAYS`): Costco's third quarter ends about May 10 and Yahoo dates it May 31, 21 days later. A year must land on a fourth quarter. The row keeps both ends: `period_end`, the calendar's (Apple's fiscal 2027 ends 2027-09-26), and `provider_period_end` (2027-09-30). A row no period takes is left out and listed by `22`, never guessed. On the first run all 485 snapshots of the 21 listings were placed.
- **Years ahead.** A forecast may name a fiscal year past the calendar's reach, which ends two years after the last annual report. `FiscalCalendar.extended(6)` adds six year ends after its last, each that one shifted by whole years to the same date, so fiscal years +3 to +5 have ends; a 52- or 53-week year end drifts a day a year from its true date, well within the 31 days. An unfiled quarter's end is the calendar's estimate, which for a 52- or 53-week filer can be a few days off (`period_end_of`): Apple's first quarter of fiscal 2027 reads 2026-12-28, thirteen weeks after the candidate year end 2026-09-28 (fiscal 2024's shifted two years), where it ends 2026-12-26. Only the displayed end and, from phase 5, the share of a year still ahead read it.
- **One row per period and day.** Two snapshots of one listing, metric and fiscal period first seen on one day keep one: the first origin (`provider`, `trend`, then phase 3's `history` and `archive`; phase 4 puts `manual` first), then the provider date nearest the period's end, then the first stored. A trend point on a day a provider row of its provider date covers is left out, as the merge leaves it out (section 7, rule 1): a restore merges a backup's rows without the merge rules, beside the trend points a fresh ingest wrote over the same days, and a trend row there would win the reads by its later `as_of` and drop the range and the analyst count.
- **Reported.** `reported_on` is the day the period's results came out: the provider's actual's reported day, else the day the period's own 10-Q, or for a year or a fourth quarter its 10-K or 20-F, was first filed (the ratios' rule). A snapshot before that day is a forecast; one from it on is the period's final consensus, which Yahoo keeps serving for a while (Costco's first quarter of fiscal 2027, reported on 2026-12-10). The rows stay in the table; a read on a day leaves out the periods already reported by then.
- **Share count.** A per-share figure (EPS, its range and year-ago figure) stands on the count of its day and is put on today's by every split after it (`per_share_factor` in [splits/counts.py](../filings/splits/counts.py), ratios.md section 5, rule 1), with the factor kept in `split_factor`. The splits are the provider's own list, `raw.price_actions` (decision E). Yahoo moves its estimates onto a split's new count some days around the ex-date, and not every period on the same day, so each period's switch is read from its own means (`switch_day`): within 30 days of the ex-date a snapshot is on the count whose level it is nearer, the last mean before the window being on the old count and the first after it on the new (one side missing is the other moved by the ratio); the switch is the first snapshot in the window from which every later one is on the new count. With none in the window it is the ex-date, with none moved the window's end.
- **Staleness.** A read on day D takes, per period, the latest snapshot first seen by D and seen within the 120 days before it (`STALE_DAYS`): the archive's gaps stay gaps, and a period the provider stopped serving drops out.

## 10. History (phase 3)

- **Yahoo's quarterly record** (`visualization`, from 1993 to mid 2025) as `history` actuals, and their final consensus as a one-day snapshot of the quarter on the day before it was reported. `estimate_surprises` pairs each quarter's consensus with the provider's actual, and says which of our EPS series the actual follows: GAAP `eps_diluted`, the non-GAAP EPS KPI, or neither within a cent.
- **The archive** (`yahoo_archive.py`): CDX lists the captures of both page layouts per ticker, at most one a week is fetched, each capture is stored as a payload and parsed into `archive` snapshots on its capture day, with the five-year growth rate. A backfill is a one-time run of hours (about 4 seconds a capture) and can be resumed, since a capture already stored is not fetched again. `make estimates-ingest BACKFILL=1` runs it.
- Coverage is measured per company and written here.

## 11. The agent tier (phase 4)

`migrations/data/companies/<ticker>/consensus-estimates.csv`:
`company_id,ticker,as_of,metric,fiscal_year,fiscal_quarter,mean,low,high,analysts,currency,source,source_url,quote,note`

It is loaded into `config.consensus_estimates` by `make overrides-load`, as the KPI manual facts are, and checked by `make overrides-check` and CI:
- a pinned company in its own folder, and a listed ticker;
- an `as_of` in the past, and a known metric;
- `low <= mean <= high`;
- a URL and a quote;
- a fiscal year no more than six ahead.

The CSV is the whole truth for these rows, so a deleted line is gone at the next load.

The skill `.claude/skills/source-consensus-estimates/` (SKILL.md, `references/sources.md`, `evals/`):

1. `make estimates-due` lists the work:
   - companies with no far-year rows;
   - rows older than the company's last earnings release, or 100 days;
   - a far year that became `fy2`;
   - a listing the provider has failed for three days.
2. For each company, read the ranked sources of `references/sources.md`: MarketScreener, then Seeking Alpha or Koyfin where reachable, and Finviz for the five-year rate. Fetch first, and use the browser where a site refuses scripts.
3. **Check the anchor before recording.** The page's `fy1` and `fy2` must agree with the stored Yahoo consensus within 3% (EPS) and 2% (revenue). A page that does not is on another basis, currency or date, and is not recorded.
4. Use two sources where two exist; the note names the second and its figures.
5. Append the rows with the URL, the day read and the printed row as the quote. A year no page prints stays empty: never extrapolate.
6. `make overrides-check`, `make overrides-load COMPANY_IDS=`, `make refresh COMPANY_IDS= STAGES=estimates`, `make diagnose COMPANY_IDS= FILES=22`, then report.

The same skill is the fallback where Yahoo fails for a listing: the agent records `fy1`, `fy2` and the quarters from Yahoo's page. `sources.md` is the casebook of which site works for which kind of company, kept current through update-pipeline-skills.

Wired in:
- onboard-company gains a step after pricing (`make estimates-ingest COMPANY_IDS=<id> BACKFILL=1`, then `22`) and one after the KPIs (the skill, since the basis check reads the KPI EPS);
- review-company gets `22` in its triage and stop condition;
- AGENTS.md's skill index and update-pipeline-skills' table list the skill.

## 12. Forward ratios (phase 5)

Read from `forward_bases`, which the estimates pipeline publishes, with one more lookup by date in the daily query of ratios.md phase 5:

| Ratio | Formula |
| --- | --- |
| Forward P/E, and on `fy1` and `fy2` | `P / eps_ntm`; none at or below zero |
| PEG | Forward P/E over the expected long-term EPS growth in percent: the yearly rate from `fy1` to the furthest year held (at least `fy3`), else the stored long-term rate, else none |
| Forward P/S, forward EV/Sales | Market cap or EV over `revenue_ntm` |
| Expected growth | Revenue and EPS: `fy1` over the last reported year, `fy2` over `fy1`, and the three- to five-year yearly rate |

- `fy1` is the first fiscal year not yet reported on the day, and `fy2` the next.
- `eps_ntm` blends them by the share of `fy1` still ahead.
- A base takes effect on the first bar after its `as_of`, as a release does.
- Growth is taken against the provider's own actuals, never across bases.
- A forward P/E divides the price by an EPS in the price's currency where the provider gives one (TSM's EPS is in USD per ADR, so it needs no rate and no ADR ratio). Otherwise it waits for the daily rates of ratios phase 6.

`RATIOS.follows` gains `estimates`.

## 13. API and diagnostics (phase 2 on)

Built in phase 2 ([api/estimates.py](../api/estimates.py)):

- `GET /estimates/?ticker=&as_of=`: the consensus as known on a day, by default the series' last day: per fiscal quarter, year and the long-term rate, the latest snapshot seen within 120 days whose results were not out, each with its range, analysts, year-ago figure, currency, `as_of`, `seen_through`, origin, source, both period ends and `split_factor`, and the next earnings date. A ticker resolves to its own series, else its company's first listing that has one (GOOG reads GOOGL's).
- `GET /estimates/history?ticker=&metric=&fiscal_year=&fiscal_quarter=`: every snapshot of one period, by day, with the day its results came out. The long-term rate takes no fiscal period; every other metric needs both. Phase 3 adds the actual at its end.
- `GET /admin/estimates/status`: every priced listing's series as the last run left it, `missing` for one never stored, the days each is behind the newest, and the counts by status.

Diagnostic `22` ([22_estimates.sql](../sql/diagnostics/22_estimates.sql)), every section with `company_id`:

- priced listings with no series;
- series whose last run failed, or that no run checked for three days;
- provider dates no fiscal period takes;
- listings whose last day lacks a quarter ahead or two fiscal years ahead, for EPS or revenue (on 2026-12-26, Broadcom: Yahoo still served fiscal 2026, reported on 2026-12-09, and fiscal 2027 alone);
- a consensus that moves more than 25% from one snapshot to the next, on today's share count, with no release in the ten days before;
- coverage by company, origin and year.

Phase 3 adds `GET /estimates/surprises?ticker=` (consensus against actual per quarter, with the basis) and the section of quarters whose actual follows neither EPS series; phase 4 the due list on the status, far years due and manual rows off their anchor.

## 14. Implementation phases

Each is one PR, green on `make all`.

0. **Design doc** (built, 2026-12-26): this document. Ratios.md's gap 7 points here.
1. **Store and live ingest** (built, 2026-12-26), shipped with phase 0: migration 0013's raw tables, the models, the protocol, the Yahoo adapter with its crumb, payloads in the blob store, the merge rules, the lock, `make estimates-ingest`, backup and restore, the schedule line.
2. **Placement and API** (built, 2026-12-26). The `ESTIMATES` record with `consensus_estimates`, the fiscal years ahead, the split step, the `/estimates` endpoints, diagnostic `22`, and the refresh after each ingest.
3. **History.** Yahoo's quarterly record and `estimate_surprises`; the archive and `BACKFILL=1`; coverage measured per company.
4. **Agent tier.** The CSV and its checks, `make estimates-due`, the skill with its references and evals, the onboarding and review edits. Then the skill is run for the 21 companies, once the owner agrees.
5. **Forward ratios.** `forward_bases`, the catalog's ratios, `follows`, sequenced with ratios phase 5.
6. **Docs.** AGENTS.md (the pipeline, the tables, an Estimates section, the guardrail on `raw.estimate_*`), README, the skills.
7. **UI** in `~/Git/stonks-ui`: consensus by period, the revisions chart, forward P/E on the valuation chart.

## 15. Decisions

Taken by the owner (2026-12-26): the agent skill for years +2 to +5, and history from the archive and Yahoo's quarterly record with honest gaps (section 1).

Taken while building phases 1 and 2, and open to the owner's change:

| # | Decision | Taken | Why |
| --- | --- | --- | --- |
| A | A per-share mean that jumps | Stored, with a warning; no refusal and no `FORCE` | A refused day is lost for good, and a new row overwrites nothing (section 7) |
| B | Deleting a ticker with estimates | Refused (`ON DELETE RESTRICT`) | The provider cannot give them back |
| C | Where the agent's rows live | A config table loaded from the CSV, not `raw` | The raw tables hold what the ingest observed. The CSV is in git and reproducible, as the KPI manual facts are |
| D | How long a gap a row spans | Seven days (`MAX_GAP`) | The EPS trend can confirm a week; a longer outage starts a new row, so a span means seen |
| E | The splits the estimates are put on today's count by | The provider's own list (`raw.price_actions`), not `derived.stock_splits` | Yahoo moves its estimates on the splits it lists, and the price charts apply the same list, so a forward P/E divides a price and an EPS on one count. The pipeline then follows no other, and a refresh of the estimates alone needs nothing rebuilt first |
| F | How far a placed period's end may sit from the provider's date | 31 days, not the plan's 20 | Costco's third quarter ends 21 days before the month end Yahoo gives it; the calendar's quarter grid allows 30 |
| G | The day a period's results came out | The provider's reported day, else the period's own 10-Q, 10-K or 20-F filing day | Both are stored inputs of the pipeline; the earnings release date the prices read is decision 10's rule, used from phase 5 for the day a forward base takes effect |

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

Later phases:
- placement on Apple's 52- and 53-week years and a year five ahead;
- the split switch on Tesla's 2022 split;
- staleness at days 120 and 121;
- the NTM blend at a year's start and end;
- the archive layouts on recorded captures (June 2007's 3.54 and 4.07, June 2019's 11.43 and 12.62);
- the CSV's checks;
- `make refresh-snapshot` and `refresh-compare` leaving every existing table equal;
- Apple's forward P/E on a 2019 capture day equal to that day's close over the blend of 11.43 and 12.62 on today's share count, continuous across the 2020 split;
- the skill's evals, then one company sourced start to finish by an agent that has only the skill.

## 17. Risks

- **Yahoo is unofficial.** It has already dropped the five-year rate and frozen one history endpoint. The payloads, the interface and the manual tier bound the damage, and stored history is never lost.
- **The crumb.** A change to Yahoo's cookie flow (a consent page in some regions) stops every fetch at once. The run fails loudly, the series say `failed`, and the agent tier's fallback covers `fy1` and `fy2` until the adapter is fixed.
- **The agent tier is the least reproducible part.** The anchor check, the quote and URL on every row, and `22`'s off-anchor section make an error visible. Two runs can still read different pages.
- **Sparse history for small caps.** Moody's has 45 capture days in 22 years, so its forward P/E before the first live run is mostly gaps, by the owner's choice.
- **Street against GAAP.** A forward P/E on adjusted EPS beside a trailing P/E on GAAP EPS is the convention. The API labels the basis.
- **Terms.** The sites' terms allow personal use at most, which is the owner's stated use.
