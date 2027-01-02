# Estimates pipeline: design review and action items

Reviewed 2027-01-02, at `main` 3160510 (unchanged for estimates through
359aa12), against the live `rag_db` (21 priced listings), the scheduled jobs
on the Mac and the capture's files. The design is in
[estimates.md](estimates.md); this file says what holds, what will not hold
at thousands of companies or with a second provider, and what to do, in
order. Nothing was changed by the review.

## 1. Verdict

The core is sound and worth keeping as it is: an append-only store of what
the consensus was on each day, merge rules that are pure functions, derived
tables rebuilt from the store, one pipeline record, and one table
(`forward_bases`) as the whole contract with the ratios. It works today:
every series is `ok` and current, the scheduled run takes 35 seconds, diagnostic
`22` runs clean, and 320 tests pass with 94% line coverage of the package.

Two bugs need fixing first:

- **Look-ahead in the ratios.** Eleven archived Yahoo pages are stored under
  days weeks to months before the page was made. The forward ratios on those
  days divide by a later consensus, which the owner ruled out (P0-1).
- **The capture can lose nights and report them green.** A night on which
  the provider answers "unknown" for every listing exits 0 with a success
  ping, and ten such nights remove every unprotected listing from the
  universe (P0-2). A daytime run fills the day, and that evening's scheduled
  passes ask nothing: the capture's only day so far was taken at 08:59 New
  York (P1-3).

Five things stand between this and thousands of companies:

1. **Durability and monitoring are one laptop and checks that pass on lost
   data.** The capture's files, the raw tables, their hand-taken dumps and
   the payloads are all on this Mac's one disk. No alarm is configured. `verify` passes with a day's
   part deleted, and the ping goes out before the sync.
2. **The model is generic in shape and Yahoo-shaped in vocabulary.** No read
   ranks one source over another, so a second live provider would be mixed
   with the first by date.
3. **The capture and the database ingest are two paths** to the same
   provider, joined only by a manual import.
4. **Throughput and memory.** Several paths read everything: every series
   per API request, a listing's whole history per day, the whole store per
   backup, every captured body per import. The capture asks one listing at a
   time, 1.2 seconds each, and stops fitting its evening window at about
   5,000 listings. The archive backfill runs one page at a time, so a
   thousand companies take weeks.
5. **Diagnostics find, and nothing triages.** `22` lists 106 jumps today,
   none of them actionable and none dismissable.

## 2. Action items

Size: S is a few lines, M one pull request, L several. Evidence for each is
in section 3.

### P0: figures that are wrong, and what cannot be fetched again

| Id | Action | Size |
| --- | --- | --- |
| P0-1 | Stop the look-ahead from archived Yahoo pages (3.8). The reader takes whatever copy the archive serves and dates it by the capture it asked for ([yahoo_archive.py:768](../filings/market/estimates/yahoo_archive.py#L768)); the other sites' reader checks the served address and Yahoo's does not. (a) Use `get_served` as `SiteArchive.page` does, and refuse a copy whose own content dates it elsewhere: its quote time outside about 6 days before to 1 day after the capture, or, in the old table layout, a current quarter ending more than about 100 days from it. (b) The copies already stored cannot be edited, so the owner decides how to veto them: the placement dating each archived payload by its own content at refresh, or a refusal list. (c) A `22` section listing archived copies whose content day is not their stored day | M (decision) |
| P0-2 | Guard the capture against a provider that stops answering. A night where every listing answers "unknown" exits 0 and pings success, since unknowns are not counted as missing ([estimate_capture.py:383](../filings/scripts/estimate_capture.py#L383)). Ten such nights and the Sunday update removes every unprotected member, with no cap ([membership.py:534](../filings/market/estimates/membership.py#L534)). A Yahoo path change, or a block on the server's addresses, would empty the universe in under two weeks, and each night lost is lost for good. Fail a night whose unknowns pass a small share of those asked. Cap the removals and admissions of one update. Refuse an update whose SEC tickers file shrank or changed its exchanges beyond a bound, since one truncated copy admitted 200 "new listings" in the agent's check. Rename a member only on two copies: one copy renamed the protected GOOGL | M |
| P0-3 | Create the bucket and set `CAPTURE_S3_*` in the capture runner's `.env`. The runner already passes `SYNC=1`, and every run logs "no bucket configured: nothing sent". Then `make estimates-capture-verify REMOTE=1` | S (owner) |
| P0-4 | Schedule `make estimates-capture-backup` weekly, so `raw.estimate_*` has a copy off the machine. The six dumps in `backups/` (the latest 2027-01-02 09:21) were taken by hand before risky runs, and they sit on the same disk as the database. Until the bucket exists, schedule `make estimates-backup DEST=` to another disk | S |
| P0-5 | Alarms that mean something. (a) Set `CAPTURE_HEALTHCHECK_URL` and `CAPTURE_UNIVERSE_HEALTHCHECK_URL` (neither is set), and give `estimates-ingest` the same ping. (b) Ping after the sync, on the two steps' combined status, and fail `SYNC=1` with no bucket: today the ping goes out first, and a missing bucket or an expired key stays green. (c) Count the batch quote and the record in a night's status (a batch quote failing on every request exits 0 today), and fail on a listing with no `ok` line for three nights: up to 5% may be missing on a green night, 250 listings at 5,000. (d) Make `verify` walk the manifests as well as the parts, and fail on a day with no `quote_summary` part and on coverage below a floor: with a day's only part deleted it reports no problem ([capture.py:295](../filings/market/estimates/capture.py#L295)). Schedule it weekly over the whole root and the bucket | M |
| P0-6 | Make "another run held the lock for 15 minutes" a failure: `ingest` returns 0 there ([estimates.py:290](../filings/scripts/estimates.py#L290)), so a hung run makes every later run skip, each exiting clean | S |

### P1: wrong rows the agent tier can write, and operations left to memory

| Id | Action | Size |
| --- | --- | --- |
| P1-1 | Stop the page reader placing a far year a year early. `_place_years` takes whichever of the shifts 0, +1 and −1 puts the page nearest the provider's two years within 5% (3% for revenue) ([pages.py:285](../filings/market/estimates/pages.py#L285)). For a company growing by less than that, two shifts pass. Where the page has dropped the year the provider still holds (Broadcom today), only the wrong one does. Either way a far year is written one year early and nothing is reported. Fix each site's label convention from the company's year-end month, and refuse where a second shift also passes | M |
| P1-2 | Make `make estimates-pages` safe to run. (a) Refuse `WRITE=1` without `TICKERS=` or `COMPANY_IDS=`. Today it appends to every due company's CSV ([estimate_pages.py:311](../filings/scripts/estimate_pages.py#L311)), and the skill allows only the companies asked about. (b) Catch `NotFound` per page. Only `RequestException` is caught ([estimate_pages.py:155](../filings/scripts/estimate_pages.py#L155)), so one ticker a site does not know ends the run after earlier listings were written. (c) Run the loader's checks on the file before writing: a Finviz "EPS next 5Y 120.50%" is appended, and then the load fails. (d) Date the rows by the provider's New York day, not the local one | M |
| P1-3 | One night per capture run. A line is dated by the New York day when it is fetched, and a listing counts as done once any line of that day is `ok`, whatever the hour. So a daytime run fills the day (a test, a catch-up after a reboot, a laptop waking), and that evening's passes ask nothing. The capture's only day, 2027-01-01, was taken by a run at 08:59 New York, and the three scheduled passes found it done. A run that crosses New York midnight stamps its tail with the next day, and that tail then gets a line every other night. The Mac's 06:00 and 06:15 runs land at or after New York midnight on 21 days of 2027 (March 15 to 28, November 1 to 7). Pin the night when a run starts (the New York date of the start, less about 4 hours), count a listing as answered only by a line fetched after the close, and schedule the Mac by New York time as the server's timers are | M |
| P1-4 | Keep the runner checkouts current by rule. The ingest runs from `~/Git/stonks-ai-estimates` (at #174) and the capture from `~/Git/stonks-ai-capture-run` (at #167), each moved by hand, and the server will be as old as its last `git pull`. Fetch and check out `origin/main` at the start of each scheduled command, or add a `make` target that does. Log the commit in the ingest's summary, as the capture's manifests do | S |
| P1-5 | Recover a missed day from the capture without being asked: at its start, the ingest imports the capture's days after each listing's `last_as_of`. Until then, name `make estimates-import` in `22`'s "no run checked for 3 days" text and in `review-company`. And let the import leave a series' status alone: it marks the series `ok` and checked now ([capture_import.py:260](../filings/market/estimates/capture_import.py#L260)), which hides a failing live ingest from `22` and `estimates-due` | M |
| P1-6 | Keep one broken file from stopping every night. An unreadable manifest from any earlier night raises before the first fetch ([capture.py:314](../filings/market/estimates/capture.py#L314)), and the crash sends no failure ping. Report such a file and go on, and keep the records asked in a small state file rather than reading every record manifest ever written on every run | S |
| P1-7 | Give `22` a triage loop. Split the jump section into live (provider rows of the last 30 days) and history. Let a row be dismissed with a reason, as `19`'s gaps are (`review.data_issues`). Leave `eps_growth_long_term` out of the 25% rule, or give it its own | M |
| P1-8 | Print a health summary at the end of every ingest (failed, stale, unplaced dates, listings short of periods, new jumps) and send it with the ping, so a finding reaches someone without `make diagnose` | S |
| P1-9 | Give a series an end. A listing no longer priced (delisted, acquired) has no state but `ok` or `failed`, and `22` would list it as unchecked every day for good. Add an `ended` status the ingest sets when the listing is unpriced | M |
| P1-10 | Write the runbook for an onboarded company that changes its ticker. Rename the `core.tickers` row in place, so the series keeps its `ticker_id`, and add the `archive-symbols.csv` row. A backup taken before is keyed by the old ticker and will not restore onto the new one. A company that moves to a new CIK under the same symbol (a holding-company reorganization) is removed by the weekly update where it is below the floors, and asked twice where it is above them | S |
| P1-11 | Fix the order of the onboarding skill. The universe row (`onboarded`) belongs in step 1, with an example row. From the moment a company outside the universe is pinned, `overrides-check`, `overrides-load` and CI's `--validate-only` fail on "is not asked for; add it as onboarded" ([universe.py:220](../filings/market/estimates/universe.py#L220)), and the skill adds the row only in step 7. The `archive-symbols.csv` check belongs above the `BACKFILL=1` command: a backfill run first marks the weeks done under the current symbol | S |
| P1-12 | Let one host alone run the weekly update, by code. Each host continues from whichever members file sorts last, so a second host drops the other's changes, and only the README prevents it. The Mac's update agent is installed and ran today. Refuse an update when the latest members file is another host's, unless forced | S |
| P1-13 | Source AVGO and ASML with `source-consensus-estimates`: both are "never read" in `make estimates-due`, and AVGO has no forward P/E today. Do it after P1-1, since Broadcom is a case the page reader misplaces | S |

### P2: before a second provider or thousands of listings

| Id | Action | Size |
| --- | --- | --- |
| P2-1 | Add source precedence: one ranked list of sources (a config row, or a column on `raw.estimate_series`), read by `consensus()`, `forward.bases` and `22`. Today they order by origin and day alone | M |
| P2-2 | Keep the vocabulary in one place. Origins, metrics, periods and payload kinds are `CHECK` constraints in migration 0013 and constants in `models/estimates.py`. The live database was altered by hand for `archive_trend` and `other_site`. Add a test that the two agree, and a documented step for the live database | S |
| P2-3 | Put the provider's particulars behind the interface. Today they sit outside it: `stages.py` imports `yahoo_archive.day_of`; `models.Capture` holds `web.archive.org`; `site_archive` borrows Yahoo's day, text and archive helpers; `api/estimates.py` imports `site_archive.SITES`; `22` names the three sites in SQL; `other_sites_refused` assumes dollars; and `provider_lists` reads the price provider's splits as the estimates provider's own | M |
| P2-4 | One fetch path: the ingest reads the night's capture for the priced listings (section 18.8 of the design already lists it). That halves the requests and makes the import the only parser path | M |
| P2-5 | Bound the reads that grow with the store. `GET /estimates/` loads every series to find one ([api/estimates.py:251](../api/estimates.py#L251)). `update_listing` loads a listing's whole history to merge one day. `dump` holds the store in memory, and `load` inserts row by row. The import parses every manifest in its range twice and holds every wanted body before it merges: about 3.8 GB for 500 listings over a year. Stream per day and listing, with an index by symbol | M |
| P2-6 | Rebuild less each day. A run that only extends `seen_through` counts as a change ([db/estimates.py:263](../filings/db/estimates.py#L263)), so every listing's whole history is rebuilt every day: 5.4 seconds a company. Of that, 3.7 seconds is `estimate_surprises`, which changes only when an actual, a record row or a KPI EPS does. Skip that stage otherwise, and refresh nothing for a listing whose figures did not move | M |
| P2-7 | Scale the capture. It asks one listing at a time, 1.2 seconds each. At 5,000 listings the 21:30 pass ends near 23:35, so the 22:15 and 23:00 passes find it running and no pass is left to retry a failure. At about 7,400 the summaries cross midnight (P1-3). The first record sweep of 5,000 takes 17 nights. Start after the close, shard across workers with a throttle per host, shorten the 60-second timeout, and keep the last pass for retries. Count an empty 200 answer toward the breaker, which today resets on it, and give each listing a time budget: 20 timeouts in a row take 2 hours 45 minutes to trip it | M |
| P2-8 | Make the archive backfill a resumable queue. It reads one copy at a time at one request per 4 seconds, about 150 copies a listing (Apple's 414 took 48 minutes), so a thousand listings is two to five weeks of running. Only the first copies of a week are ever tried (3 for Yahoo, 2 for the sites), so a week whose first copies fail is asked again on every backfill, and nothing stops after a run of failures. Rotate past failed copies, stop after N failures in a row, and decide the default for the long tail (the quarterly record plus the latest `WEEKS=`) | M (decision) |
| P2-9 | Let a copy read as nothing be read again. It closes its week for good ([ingest.py:546](../filings/market/estimates/ingest.py#L546)), and it is kept as text without its scripts, so a page in a JSON layout cannot be read after a parser fix. Today that is 44 of 452 other-site copies and 10 of about 3,200 Yahoo copies. Keep the body, read unread copies in `estimates-reread`, and mark a week done per parser version | M |
| P2-10 | Harden the archive readers. (a) Refuse a MarketWatch or Barron's copy without its "will report FY X earnings on" sentence, the only check of which year "current year" means ([site_archive.py:338](../filings/market/estimates/site_archive.py#L338)). (b) Read the old table layout only where each row's four cells are figures or N/A and the next token is a known label: today a missing cell shifts the row and is accepted. (c) Read the other sites under former symbols, as the Yahoo path does ([estimates.py:381](../filings/scripts/estimates.py#L381)). (d) Cap how far `merge_recalled` extends a row, as `merge` caps a provider row: one `other_site` row runs from January to September 2024 on one figure | M |
| P2-11 | An API for many tickers: a `GET /estimates/latest?tickers=` as the ratios have, an `ETag` as `/ratios` sends, `period=` on `/estimates/history`, and the provider's series kept apart from the backfill-only ones in `/admin/estimates/status` | M |
| P2-12 | Prove the interface with a second adapter before it is needed. Yahoo's endpoint is unofficial and for personal use. A licensed feed behind `EstimatesProvider`, run on a few listings, would show what P2-1 to P2-3 miss | L (decision) |

### P3: documentation, tests and small fixes

| Id | Action | Size |
| --- | --- | --- |
| P3-1 | Split [estimates.md](estimates.md) into the design and decisions, an operations runbook, and the measured history. The runbook is what is missing most: a provider failing for one listing or for all (where the error is, what to run again, when the capture's import recovers the days), a missed day, a restore, a ticker change, the bucket. Correct the stale lines listed in 3.7 in the same pass | M |
| P3-2 | Write `review-company/references/reading-estimates.md`: `22`'s 15 sections, each with its cause, its fix and the rows already explained. Link it from AGENTS.md's "How to read each file's rows" (`22` is the one diagnostic from `20` to `23` with no pointer there), from `review-company` and from `update-pipeline-skills`. Today the fixes are SQL comments | M |
| P3-3 | Settle `source-consensus-estimates`' stop condition for a failing provider. The due query lists such a listing every day, while the skill says to read it weekly and to stop when the list is empty. Add the fix for a page off its anchors (delete that page's rows of the day), which only `22`'s SQL comment states | S |
| P3-4 | A canary on the provider's payload: parse each night's capture with today's parser, and fail the run's health check when a field the adapter reads is gone. The fixtures are three responses from one day | M |
| P3-5 | Test `22` by what it returns, on a seeded database. Today its sections are only prepared | M |
| P3-6 | Tests at the edges. Ingest and archive: the day boundary (a run at 00:15 New York, a run that crosses midnight); the scripts, at 57% to 79%; an archived copy served from, or holding, another day; a table row with a missing cell; a page year shift that is ambiguous two ways; a week whose first copies all fail; a re-read whose parser changed the values; real copies of the three other sites, whose tests are synthetic. Capture: a daytime run and then the evening; an all-unknown night's status and ping; a deleted part and an orphan manifest under `verify`; a truncated tickers file and a rename from one copy in the update; a dotted symbol from capture to import | M |
| P3-7 | Small fixes. (a) `provider_reported` keeps the earliest day a quarter was ever said to be reported, where the surprises take the latest row. (b) `consensus_estimates.split_factor` is a float, where `forward_bases.split_factor` is numeric. (c) The API's `origin` comment lists four of seven origins. (d) `make estimates-due` and the status endpoint cut their query out of `22` by its section title ([db/estimates.py:72](../filings/db/estimates.py#L72)), so renaming that title breaks both, and neither file says so | S |
| P3-8 | Small reader fixes. (a) An undated 2003-2004 page is trusted where "Year Ago EPS" and the record's actual are both N/A, since None equals None ([yahoo_archive.py:423](../filings/market/estimates/yahoo_archive.py#L423)). (b) A two-digit year reads any number ("Dec 31, 2022" as 2031). (c) `figure` accepts "1,5" as 15, and "1e5". (d) stockanalysis falls back from adjusted to GAAP EPS without saying so. (e) A re-read after a parser change adds an overlapping row beside the old one instead of correcting it. (f) The HTTP client ignores `Retry-After` | S |
| P3-9 | Small capture fixes. (a) The S&P index tag is spent on a request that fails. (b) `write_new` checks and then replaces, where it should create exclusively: the capture and the update hold different locks and can name a part alike. (c) Up to 99 lines wait in memory before a seal, and SIGTERM is honoured only between fetches, while systemd stops after 90 seconds. (d) A fetch catches three kinds of exception, so an odd 200 body ends the pass. (e) A dotted symbol (`BRK.B`) is captured under its dot and imported under a dash, so it is never imported: latent, since the universe holds none. (f) EDGAR's 403 reads as a holiday | S |

## 3. Findings by question

### 3.1 Integration with statements, KPIs, market data and ratios

What holds:

- The pipeline declares itself in one record (`ESTIMATES` in
  [stages.py](../filings/market/estimates/stages.py)): it follows the KPIs and
  the splits, publishes three tables, and the architecture test holds its
  reads.
- The ratios touch the estimates through `forward_bases` alone, which
  carries its own `split_factor` and currency, at a period's close
  ([ratios/forward.py](../filings/ratios/forward.py)) and each day
  ([db/ratios.py](../filings/db/ratios.py)).
- The estimates and the ratios stand on one split list (`valuation_splits`),
  so a consensus and a close are on the same share count by construction.
- A listing needs only its ticker and the company's fiscal calendar, and a
  provider's month end is placed on a fiscal period within 31 days.

What limits scale:

- **Three identities.** The store is keyed by `ticker_id`, a backup by the
  ticker's text, and the capture by CIK. A ticker change touches all three
  by hand (P1-10).
- **Placement needs an onboarded company**: its calendar and its splits
  come from `filings`, and the basis of the actuals from the KPI tables. So
  the capture's 1,000 listings give no forward ratio until each is onboarded.
  That is by design. If forward ratios for companies not yet onboarded
  become a goal, the calendar would have to come from the provider's own
  period ends and the SEC's fiscal year end. That is a decision to make, not
  an action yet.
- **The same-provider assumption.** `provider_lists` judges the estimates
  provider's record by the price provider's split list (P2-3).
- The next twelve months are computed twice, in SQL and in Python
  (`_forward`, `twelve_months`), held together by one database test.

### 3.2 Database model and implementation

What holds:

- raw, config and derived tables, each in its schema;
- foreign keys that refuse a ticker's deletion;
- one row per listing, source, origin, metric, period and day;
- every response kept with its hash;
- the store written one listing per transaction;
- the same shape as the prices store.

Is it generic enough for any provider? In shape, yes: `source` is on every
row, the adapter is a small protocol, and the payloads let a new metric be
read from days already stored. In practice, not yet:

- **P2-1.** `consensus()` orders by `origin = 'other_site'`, then `as_of`
  ([db/estimates.py](../filings/db/estimates.py)), and `forward.bases` the
  same way. Two live providers would alternate by whichever was seen last.
- **P2-2.** The vocabulary is fixed in `CHECK` constraints, and each new
  origin has meant altering the live database by hand. `estimate_reports`
  allows `eps` only, and `estimate_actuals` quarters only.
- **P2-3.** The origins themselves (`trend`, `archive_trend`, `other_site`)
  and the rules that read them (`is_recalled`, `_recalled_factor`) describe
  what Yahoo and the Internet Archive give, inside the stage. The archive
  protocol is generic; its helpers are Yahoo's.
- Price targets, ratings and revision counts stay unparsed in the payloads.
  That is a sound choice: the payloads are kept, so a table can come later.

### 3.3 The refresh, and how the capture blends with the ingest

Measured on 2027-01-02:

| Check | Result |
| --- | --- |
| `raw.estimate_series` | 21 provider series, all `ok`, last day 2027-01-02; 49 backfill-only site series |
| Scheduled ingest (06:15) | 21 listings, 0 failed; refresh of 20 companies in 35 seconds at 4 jobs |
| Capture | One day so far, 2027-01-01: 1,000 of 1,000 listings, taken by a run at 08:59 New York. The three scheduled passes that evening asked no summary (P1-3). `verify`: 0 problems |
| Store | 47,715 snapshots (21 MB), 3,847 payloads, 11,049 forward bases |

The capture's lines are byte for byte the live payloads. Its parts are
sealed atomically, and its import is idempotent. Where the ingest and the
capture meet, they blend correctly: an imported day after the last provider
day merges as a live run, and an earlier one changes nothing. But they meet
only when someone runs the import:

- **P0-3, P0-4.** One machine holds everything. Provider rows exist from
  2026-12-26 and the capture from 2027-01-01. The six days between, and the
  trend rows back to September, are in Postgres and in the hand-taken dumps
  beside it, on one disk.
- **P0-2, P0-5, P0-6, P1-6.** Silent stops and green nights. The ingest has
  no health check, and the capture's is not configured. A skipped run exits
  0. An all-unknown night and a failing batch quote exit 0. An unreadable
  old manifest stops every later night without a failure ping.
- **P1-3.** The day is New York's, the plan counts a day as done at any
  hour, and the Mac's schedule is in local time.
- **P1-4.** The runners drift. The 06:15 run rebuilds derived tables with
  whatever commit its checkout is on, and a company pinned on `main` is not
  in the capture's git file until that checkout moves.
- **P1-5, P2-4.** Both jobs ask Yahoo for the same priced listings each
  night, from one address. A missed ingest day can be recovered from the
  capture, and nothing says so where the gap is reported.
- **A period the provider stops serving lingers** for up to 120 days. Nothing
  records a withdrawal, and the adapter drops a period with no analysts
  ([yahoo.py:192](../filings/market/estimates/yahoo.py#L192)). The opposite
  case shows today: Yahoo has not rolled Broadcom's year since its results
  of 2026-12-09, so `fy2` is missing and there is no forward P/E.

### 3.4 Onboarding and updates

What holds:

- a company is asked by the first run after it is priced;
- the onboarding skill's step 7 orders the import, the backfill and `22`;
- the backfill can be stopped and run again;
- the weekly update holds the protected rows, removes only on evidence, and
  changes nothing when run twice.

What does not hold:

- The onboarding order fails the override load until the universe row
  exists (P1-11).
- The weekly update trusts one copy of the SEC's file and has no cap on
  what one run adds or removes (P0-2).
- Two hosts would fork the list (P1-12).

What does not scale:

- The universe row is added by hand, and so is the runner checkout moved.
- `archive-symbols.csv` is written by hand.
- A backfill takes most of an hour per company (P2-8).
- There is no end state for a series (P1-9), and no runbook for a ticker
  change (P1-10).

A thousand companies need one command that does the first three, and a
worklist for the rest.

### 3.5 Data quality and diagnostics

`make diagnose FILES=22` for all 21 companies: 12 sections with rows, none
failing, 9 seconds. It covers:

- freshness and placement;
- periods ahead;
- jumps;
- the basis of the actuals;
- archived pages read as nothing;
- currencies;
- the manual rows' anchors;
- the due list;
- forward coverage by year.

The checks at the source are good too: the anchor rule for pages, the
measured tolerance for other sites, the warning on a 40% move, and the
served-day check on other sites' copies.

What is missing:

- **P0-1.** No check dates an archived copy by its own content, and `22` has
  no section that would have shown the eleven look-ahead copies.
- **P1-7.** The jump section has 106 rows: long-term growth rates flapping
  between archived pages (2015 to 2024), and archived trend points (2007,
  2019, 2022). None is a live figure, and none can be marked as read. At a
  thousand companies the section is unreadable.
- **P1-8.** Nothing runs `22` unasked. The ingest's own warnings go to a log.
- Rows a reader has explained stay listed the same way as new ones: 34
  quarters whose actual follows neither EPS series, TSMC's and ASML's
  archived currency, SoFi on MarketWatch.
- **P1-13.** Open today: AVGO and ASML never read by the agent tier, and
  TSLA, AVGO and ASML with no PEG or forward P/E on their last bar.

### 3.6 API

What holds: three read endpoints and a status endpoint, each row with its
source, origin, URL and quote; `as_of` for any past day; fast (5 to 40 ms).

To fix (P2-5, P2-11):

- every `GET /estimates/` reads all series;
- the status counts 70 `ok` series for 21 listings, since the sites'
  backfill series are counted with the provider's;
- no endpoint takes several tickers;
- there is no `ETag`;
- `/estimates/history` wants `fiscal_quarter=0` for a year, where every row
  says `period: "year"`.

### 3.7 Documentation and skills

The docs were checked line by line against the code. Every `estimates-*`
target and variable is documented correctly, and so is every constant (gaps,
tolerances, floors, waits), the four endpoints, the schedules and the
environment variables. The problems are in procedure and in one file's age:

- **The onboarding order** blocks its own later steps (P1-11).
- **`22` has no reading guide** (P3-2), and there is **no runbook** for a
  failing provider or a missed day (P3-1). The skills defer to AGENTS.md,
  which says only that the listing is marked `failed`.
- **The agent tier's skill** has a stop condition that cannot hold while the
  provider is down, and its page writer is wider than the skill allows
  (P3-3, P1-2).
- **[estimates.md](estimates.md) is design, decisions, history and
  operations in 836 lines**, with no table of contents. It is stale in these
  places:

| Line | It says | The code says |
| --- | --- | --- |
| 3 | Status of 2026-12-29, phases 1 to 7 | The same paragraph describes phase 8 |
| 30 | Six origins | `other_site` is missing; `history` is no snapshot origin |
| 191, 390 | EPS on today's count by the provider's splits (decision E) | The ratios' split list, as line 491 and AGENTS.md say; the migration's comment is stale the same way |
| 247 | "Its one stage so far" | Three stages |
| 466 | The skill's evals: two cases | Five other cases |
| 81, 97 | Three targets per script | Eight more targets and three modules are missing |
| 230 | A run that finds the lock held stops | It waits 15 minutes first |
| 157 | `estimate_reports` origin is `history` | `history` or `archive` |

- **AGENTS.md** names the writers of `raw.estimate_*` in two ways. The schema
  table says the ingest alone; the guardrail adds restore and import; neither
  names `estimates-reread`. Its diagram also lacks the edges from the splits,
  the overrides and the published frames to the estimates.

### 3.8 Bugs

**Look-ahead from archived Yahoo pages (P0-1).** The reader asks the archive
for one capture and stores whatever it serves under that capture's day,
checking neither the address served nor the page's own dates. The design
notes the missing check as a known gap (section 10), and the store shows it
happening. Of the 1,710 stored copies in Yahoo's JSON layouts, 20 have a
quote time more than 6 days before, or more than a day after, the day they
are stored under. Eleven of them are later pages, which is look-ahead:

| Listing | Stored as | Page from |
| --- | --- | --- |
| SPGI | 2024-06-18 | 2024-10-07 |
| NFLX | 2019-09-15 | 2020-01-03 |
| ASML | 2024-09-13 | 2024-11-27 |
| AMZN | 2024-05-26 | 2024-08-02 |
| TSLA | 2019-07-12 | 2019-08-30 |
| MSFT | 2024-12-12, 2025-01-14 | 2025-01-22 |
| AVGO | 2024-12-09 | 2024-12-13 |
| AAPL | 2025-03-17 | 2025-03-20 |
| MA | 2019-07-02 | 2019-07-05 |
| MSFT | 2021-10-26 | 2021-10-28 |

- **The contents confirm the dates.** SPGI's "2024-06-18" page reports the
  quarter ended 2024-06-30, and NFLX's "2019-09-15" page the quarter ended
  2019-09-30.
- **The other nine are older pages**, among them AVGO's "2020-03-20", which
  is its 2019-07-17 page.
- **Reach.** The eleven give 238 placed rows at 9 listings: 93 `archive`, and
  145 `archive_trend` whose trend points hang off the wrong day.
- **Effect.** SPGI's forward P/E from 2024-06-12 to 2024-07-10 divides by a
  fiscal 2024 EPS of 14.67 and 14.72 from its October page, where the July
  page gives 14.21.
- **Not checked:** the review's agent also reported a misdated SPGI page in
  the old table layout, stored as 2011-03-15 but printing the quarters of
  late 2011.

**Nights lost or emptied while the checks stay green (P0-2, P0-5).** These
were reproduced by the review's agent with a fake provider:

- 30 listings that all answered "unknown" gave exit 0 and a success ping;
  after ten such nights the update removed 30 of 30.
- A batch quote failing on every request gave exit 0.
- `verify` reported no problem with a day's only part deleted, or the whole
  kind's folder.
- A corrupt record manifest from an earlier night stopped a later run
  before its first fetch, with no failure ping.

**Evening passes that ask nothing (P1-3).** This is on disk: the capture's
only day was taken at 08:59 New York, and the evening's three passes asked
no summary.

**A far year a year early from the page reader (P1-1).** The reader picks
the nearest year shift within tolerance, with no margin. Reproduced with a
provider at 2.00 and 2.06 and a page that no longer prints the first year:
the page's 2029 figure is written as fiscal 2028, and nothing is reported.

**The agent tier's writer (P1-2).** One 404 ends the run. A written file can
fail the loader. Without a scope, it writes every due company's file.

**Operational:**

- the clean exit on a held lock (P0-6);
- the unbounded series read per request (P2-5);
- weeks closed for good by an unread copy (P2-9);
- the import marking a series `ok` (P1-5).

Smaller ones are in P3-7 to P3-9.

No bug was found that changes a raw row. None was found in the merge rules,
the placement, the split factors or the forward blend, where the tests and
the database agree.

### 3.9 Tests

- 320 tests, run in 17 seconds.
- Coverage: 94% of `filings/market/estimates`, 93% of the store, 99% of the
  API.
- The database tests run against a migrated Postgres in CI.

Coverage is not the gap. The bugs above sit in paths whose inputs the tests
never vary: a copy from another day, a page that dropped a year, a 404, a
row with a missing cell, a daytime run, a night of unknowns, a deleted part.
The gaps are the provider's payload shape (P3-4), the diagnostic's results
(P3-5), the edges listed in P3-6, and the migration against the constants
(P2-2).

## 4. Left as decided

Not reopened:

- the PEG rule;
- no backfill from reported figures;
- no look-ahead in the forward bases (P0-1 enforces it);
- the cross-copy spike rule;
- no per-ADR EPS series for TSMC.
