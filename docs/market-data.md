# Market prices (daily OHLCV): design and implementation plan

Status (2026-12-26): phases 1 to 3 are built and merged: store and ingest, adjustments and the chart API, the fiscal link. Phase 4, operations, is built: the probe a schedule runs, the run lock, `make prices-schedule` and `GET /admin/prices/status`. All 21 listings are stored (147,945 bars to 2026-12-24, 1,215 ex-dates, 2,363 fiscal periods), and `GET /prices`, `/prices/latest`, `/prices/periods` and `/prices/events` serve them. Phase 5 documents how to run and review it: AGENTS.md (Daily prices, two guardrails), README.md (setup, commands, endpoints) and the onboard-company and review-company skills. Phase 6, the UI, is the design below; the second provider is a follow-up. Section 13 lists the build order, and section 14 the tests.

## 1. Context

The database holds fundamentals (statements, segments) and KPIs per company, and no market prices. The only market data today is the USD exchange rates `make ingest` stores for foreign filers ([filings/market/rates.py](filings/market/rates.py), `core.usd_exchange_rates`). This adds daily price bars (open, high, low, close, volume) from a free provider, so that:

- stonks-ui can draw a price chart for any period, with presets 1w, 1m, 6m, ytd, 1y, 5y and all;
- prices can be joined to the fiscal periods the statements and KPIs use (the base for market cap and valuation ratios later);
- the provider can be replaced without touching storage, the refresh or the API.

The code base already expects this: [core/pipelines.py](filings/core/pipelines.py) says "a new one (market data, ratios) is one more record", and [filings/market/\_\_init\_\_.py](filings/market/__init__.py) says "Prices and other market series join here".

Decisions taken by the owner (2026-12-25): personal or internal use only; daily bars only; the primary ticker of each company is priced, other listings opt-in; cron or launchd runs a make target.

## 2. The design in one page

| Question | Decision |
| --- | --- |
| What is stored | Daily bars **as traded** (the prices and volume printed on the day, never adjusted) plus the corporate actions (splits, cash dividends) the provider lists. Both in `raw`, full history. |
| Adjusted prices | Derived, never downloaded. One small table of cumulative factors per ex-date gives split-adjusted and total-return-adjusted prices for any bar. All three bases are served. |
| Why not store the provider's adjusted series | A provider rewrites its whole adjusted history at every split and dividend. A stored copy is stale after the next dividend unless all history is downloaded again. As-traded bars never change, so a daily update appends one row. |
| Provider | An interface with one method. Default implementation: Yahoo's chart endpoint called directly (as `rates.py` already does for FX). A second implementation, Tiingo (free key), also the cross-check, is a follow-up (section 13). |
| Security model | `core.tickers` is the security, unchanged. Price tables key on `ticker_id`, and `tickers.company_id` links to everything else. |
| Sampling | At query time in SQL: daily bars bucketed to week, month, quarter or year, the interval chosen from the range so a chart gets at most `max_points` bars. No rollup tables, so nothing to re-sample after an ingest. |
| Refresh | `make prices-ingest`, idempotent. Cron runs it every 30 minutes (`make prices-schedule`); a run costs one request per exchange until the provider has a new final bar. |
| Link to fundamentals | A derived table of price per fiscal quarter and year, on the keys `/kpis` and `/financials` use, plus an events endpoint (earnings, filings, splits, dividends) for the daily chart. |

```mermaid
flowchart TD
    prov["PriceProvider: Yahoo chart"] --> ing["prices-ingest"]
    csv["company-ids.csv first ticker + price-listings.csv"] --> ing
    ing --> series["raw.price_series"]
    ing --> bars["raw.price_bars (as traded)"]
    ing --> actions["raw.price_actions (splits, dividends)"]
    bars --> adj["derived.price_adjustments"]
    actions --> adj
    bars --> per["derived.period_prices"]
    filings["core.filings (fiscal calendar)"] --> per
    adj --> per
    bars --> api["GET /prices: range, interval, adjustment"]
    adj --> api
    per --> apip["GET /prices/periods"]
    actions --> apie["GET /prices/events"]
    api --> ui["stonks-ui price chart (ECharts)"]
    apip --> ui
```

## 3. Provider analysis

Rows marked "checked" were tested by request on 2026-12-25. The rest comes from the providers' documentation and third-party comparisons, so confirm it on each provider's pricing page before relying on it.

| Provider | Free access | History | Gives | Verdict |
| --- | --- | --- | --- | --- |
| **Yahoo chart endpoint** (`query1.finance.yahoo.com/v8/finance/chart`) | No key. Checked: answers a plain `requests` call. Unofficial, no published limit; bursts get HTTP 429, more often from cloud IPs | Checked: AAPL from 1980-12-12, 11,602 daily bars, 93 dividends and 5 splits in one 1.3 MB response in 1.7 s | OHLCV adjusted for splits, `adjclose` adjusted for dividends too, dividends and splits with ex-dates, currency, exchange time zone, the session's open and close times | **Default.** One request per ticker for all history, and the repo already depends on this endpoint for FX |
| yfinance (library over the same endpoint) | Same service. 0.2.66 is installed in `./venv` but not in `requirements.txt`; current releases require `curl_cffi` 0.15+ | Same | pandas frames; `auto_adjust` defaults to adjusted prices and has changed default across versions | Not a dependency. Keep as the fallback implementation if Yahoo starts demanding cookies or a browser TLS fingerprint, which the library works around |
| **Tiingo** EOD | Free key. About 50 requests an hour, 1,000 a day, 500 symbols a month. Checked: refuses without a token | US equities and ETFs back to the 1960s | As-traded OHLCV, adjusted OHLCV, `divCash` and `splitFactor` per day: exactly this design's model | **Second implementation** and the cross-check, a follow-up (section 13). Enough for about 40 tickers per run on the free tier |
| Alpaca market data | Free account and key, about 200 requests a minute | From 2016 only | Bars with `adjustment=raw/split/dividend/all`; free real-time feed is IEX only | No: "all" would start in 2016 |
| Massive (formerly Polygon.io) | Free key, 5 calls a minute | About 2 years on the free plan | As-traded or adjusted bars, splits and dividends endpoints | No: history too short |
| Twelve Data | Free key, about 800 credits a day, 8 a minute | Long | OHLCV, adjusted on request | Possible third option; no advantage over Tiingo |
| Alpha Vantage | Free key, 25 requests a day | Adjusted series and full history are premium | | No |
| EODHD / FMP / Marketstack | 20 calls a day and 1 year / 250 calls a day and about 5 years / 100 calls a month | Short | | No |
| Stooq CSV | Checked: the download URL now returns a JavaScript proof-of-work page | | | No: not scriptable |

Three facts about Yahoo's data shape the design, all checked on AAPL around its 4-for-1 split of 2020-08-31:

1. Its "unadjusted" prices are split-adjusted: the close of 2020-08-28 comes back as 124.8075, and the stock traded at 499.23. Volume is adjusted the other way, and dividends too (0.205 for the 0.82 paid in August 2020).
2. Values are 32-bit floats (192.89999389648438), so they need rounding.
3. The response's `meta` gives the session window (`currentTradingPeriod.regular`) and `regularMarketTime`, including half days (2026-12-24 closed at 13:00), so the provider itself says whether the last bar is final. No trading calendar dependency is needed.

Two more, found on the 21 full histories while building phase 1:

4. A split can be applied to the prices without being listed. Yahoo applies ASML's 77-for-100 consolidation of November 2012 to every Nasdaq bar before 29 November 2012 and lists no split; it lists the capital repayment paid with it as a dividend of 11.87 on that day. Un-adjusted with the listed splits alone, the close of 2012-11-28 reads 45.62; it traded at 59.25, and 62.46 the next day. Such a split is a row of the company's `price-splits.csv`, with the release that states it, and the adapter applies it with the listed ones (section 6).
5. A bar with no close is not final. Each of the 21 listings had one null close: the half day of 2026-12-24, still empty on the 25th. The adapter leaves such a bar out, and the final day before it stands.

Yahoo's terms allow personal use only. That fits the decision above; a public or commercial product swaps the implementation (Tiingo's paid tier or another licensed feed) behind the same interface.

## 4. Code layout

New code follows the existing layers ([tests/test_architecture.py](tests/test_architecture.py)):

| Module | Layer | Holds |
| --- | --- | --- |
| `filings/models/prices.py` | core | `PriceBar`, `PriceAction`: what the adapters return and the store writes |
| `filings/market/prices/provider.py` | sources | `PriceProvider` protocol, `History`, `ProviderError`, `UnknownSymbol` |
| `filings/market/prices/__init__.py` | sources | `provider(name)`: the registry, by name or `PRICE_PROVIDER` |
| `filings/market/prices/yahoo.py`, `tiingo.py` | sources | The two implementations (Tiingo a follow-up, section 13) |
| `filings/market/http.py` | sources | The session, pacing, retry and host fallback `rates.py` had to itself, shared |
| `filings/market/prices/adjust.py` | sources | Pure rules: the later splits' factor that un-adjusts a split-adjusted series, the split rows a provider now lists itself; each ex-date's step and the cumulative factors, and where a provider's adjusted closes step otherwise |
| `filings/market/prices/listings.py` | sources | Which tickers are priced, and the `price-splits.csv` rows |
| `filings/market/prices/sampling.py` | sources | Pure rules: preset to dates, window to interval |
| `filings/market/prices/periods.py` | sources | Pure rules: a fiscal calendar's quarters and years as runs of days, the quarter a day falls in, each quarter's earnings release |
| `filings/market/prices/ingest.py` | sources | The update of one listing and of many, and the schedule's probe (the counterpart of [market/store.py](filings/market/store.py)) |
| `filings/market/prices/stages.py` | pipelines, new layer `prices` | The `PRICES` pipeline record: `price_adjustments`, then `period_prices` |
| `filings/db/prices.py` | storage | `PriceOperationsAsync`: bulk upsert, series state, the run lock, the read queries |
| `filings/scripts/prices.py` | composition | CLI behind `make prices-ingest` (and `PROBE=1`), which then refreshes the `prices` group of the companies it changed; `make prices-verify` with the second provider (section 13) |
| `api/prices.py` | composition | The `/prices` router, wired in [app.py](app.py) like `api/splits.py`: `/prices/`, `/prices/latest`, `/prices/periods`, `/prices/events`, and `admin_router` for `/admin/prices/status` |

Registrations: tables in [pg_schemas.py](filings/pg_schemas.py) and [core/schemas.py](filings/core/schemas.py) (`TABLES`; the raw tables with `company_filter`, `price_adjustments` and `period_prices` in `DERIVED_TABLES`), `PRICES` appended to `PIPELINES` in [refresh/pipeline.py](filings/refresh/pipeline.py) after `SPLITS`, `filings.market.prices.stages` in `LAYERS`, `PIPELINES` and `PUBLISHED` (nothing yet) of the architecture test, the operations class in [filings/db/\_\_init\_\_.py](filings/db/__init__.py).

## 5. The provider interface

```python
@dataclass(frozen=True)
class PriceBar:            # one trading day, as traded (filings/models/prices.py)
    day: date
    open: Decimal; high: Decimal; low: Decimal; close: Decimal
    volume: int

@dataclass(frozen=True)
class PriceAction:         # effective from the open of its ex-date
    ex_date: date
    kind: Literal["split", "dividend"]
    new_shares: Decimal | None = None   # split: 4 new for
    old_shares: Decimal | None = None   #        1 old
    amount: Decimal | None = None       # dividend per share, as paid
    origin: Literal["provider", "override"] = "provider"

@dataclass(frozen=True)
class History:
    symbol: str                    # what the provider was asked for
    currency: str | None
    bars: tuple[PriceBar, ...]     # ascending, one per day
    actions: tuple[PriceAction, ...]   # the provider's, start <= ex_date <= end
    final_through: date | None     # last day whose bar is final
    adjusted_closes: Mapping[date, float] = {}   # the provider's own, for the check only

class PriceProvider(Protocol):
    name: str
    def symbol_for(self, ticker: str) -> str: ...
    def history(self, symbol: str, start: date | None, end: date,
                unlisted: Sequence[PriceAction] = ()) -> History: ...
```

`unlisted` are the company's `price-splits.csv` rows: splits the provider applies to its prices without listing them. A provider whose prices are as traded has no use for them, and they are never among the returned actions. `adjusted_closes` is the provider's own dividend-adjusted close of each bar returned, where it gives one, for the check of section 7; nothing stores it.

The contract every implementation must meet, held by one parametrised test suite:

- Bars are **as traded**. A provider that serves split-adjusted prices un-adjusts them inside its adapter with the splits of the same response and `unlisted` (`adjust.later_split_factors`): price times the product of the ratios (new shares per old) of the splits after its day, volume divided by it, dividends likewise. For any window `[start, today]` every split after a bar of the window is inside the window, so the response is self-contained. An `unlisted` split on a day the provider lists one is left out (`adjust.with_unlisted`), so a split the provider starts listing is not applied twice.
- Dates are the exchange's local dates (from the provider's time zone, not UTC).
- `start=None` means the whole history.
- A network or provider error raises; the caller retries and isolates it per ticker.

Yahoo adapter specifics ([yahoo.py](filings/market/prices/yahoo.py)):

- `period1/period2` with `interval=1d&events=div,splits`; `period1` of the whole history is 1900-01-01 (zero stops at 1970); hosts `query1` then `query2`.
- Precision. Yahoo rounds its adjusted prices to six decimals and sends them as 32-bit floats, and un-adjusting multiplies both errors by the factor. A bar keeps the decimals its error allows, `floor(-log10(2 x factor x (5e-7 + |price| x 2^-24)))`, at most six, computed once per bar from its highest price so the rounded low and high still bracket the open and close: 124.8075 x 4 keeps four, 499.2300. On all 21 histories every close of a dollar or more since US decimal trading then lands on a whole cent, but for SoFi's and Palantir's genuine half cents (5.925, 155.745).
- `final_through`: the last bar before the current session's day; the session's own bar once `regularMarketTime` has reached the session's end and 30 minutes have passed (the closing print settles); else the bar before. A bar with a null open, high, low or close is left out.
- Bars are dated by the exchange's local date (`exchangeTimezoneName`). Two dividends of one day are summed into one action.
- `symbol_for` maps `BRK.B` to `BRK-B`. A 404 is `UnknownSymbol`.

The provider is chosen by `PRICE_PROVIDER` (default `yahoo`, in `env.example`); Tiingo will read `TIINGO_API_KEY`.

## 6. Data model

Migration `0011_add_market_prices.py` (a new domain gets its own revision). No change to `core.companies` or `core.tickers`.

```
raw.price_series            one row per priced listing: what is stored and how fresh
  ticker_id       int   PK, FK core.tickers.id ON DELETE CASCADE
  source          text  not null          -- 'yahoo', 'tiingo': one series, one source
  symbol          text  not null          -- as asked of the provider
  currency        text                    -- null until a fetch says
  first_bar_date  date
  last_bar_date   date
  final_through   date                    -- the last final day; none later is stored
  fetched_at      timestamptz             -- the last fetch that changed what a reader sees
  checked_at      timestamptz not null    -- the last attempt
  status          text  not null          -- 'ok', 'failed', 'conflict'
  error           text

raw.price_bars              as traded, append-mostly
  ticker_id   int   FK raw.price_series ON DELETE CASCADE
  trade_date  date
  open, high, low, close  numeric(18,6) not null
  volume      bigint not null
  PRIMARY KEY (ticker_id, trade_date)
  CHECK (low > 0 AND low <= open AND low <= close AND high >= open AND high >= close
         AND volume >= 0)

raw.price_actions           splits and cash dividends, effective from the open of ex_date
  ticker_id   int   FK raw.price_series ON DELETE CASCADE
  ex_date     date
  kind        text                             -- 'split' or 'dividend'
  new_shares  numeric, old_shares numeric      -- split, both > 0
  amount      numeric(18,6)                    -- dividend, as paid
  origin      text                             -- 'provider', or 'override' for a
                                               -- price-splits.csv row (splits only)
  PRIMARY KEY (ticker_id, ex_date, kind)

derived.price_adjustments   factors for bars dated before ex_date (and on or after the row before)
  company_id    int
  ticker_id     int
  ex_date       date
  split_factor  double precision   -- as traded x factor = on today's share count
  total_factor  double precision   -- splits and reinvested dividends
  PRIMARY KEY (ticker_id, ex_date)

derived.period_prices       price per closed fiscal quarter and year (section 10)
  company_id, ticker_id, fiscal_year, fiscal_quarter (0 = the year),
  period_start, period_end, close_date, close, average_close, high, low,
  volume, trading_days, split_factor, total_factor
  PRIMARY KEY (ticker_id, fiscal_year, fiscal_quarter)
```

Notes:

- **Size.** About 12,000 rows for AAPL since 1980; roughly 250,000 for today's 21 listings, about 25 MB. Four million rows at 500 companies still needs no partitioning. The primary key is the only index: every read is one ticker and a date range.
- **Types.** Prices are exact `numeric` like the rest of the repo, so an as-traded close divides an as-printed EPS without float noise. Factors are ratios and are floats. Both column types were timed, and they aggregate equally fast.
- **`raw` means written by the ingest only.** A bar is replaced while provisional, and when the provider corrects it within the re-fetch window. A final bar whose close would move by more than 0.5% is refused (section 8).
- **`fetched_at` versions the listing.** It moves only when a store changed a bar, an action, or the series' source, symbol, currency or final day (`Stored.changed`); `checked_at` moves at every attempt. The API's `ETag` is built from it (section 11), so an update that finds nothing new leaves every cached response valid.
- **Company scope.** The raw tables have no `company_id`; their `Table` records use `company_filter` (`ticker_id IN (SELECT id FROM core.tickers WHERE company_id = $1)`), which [core/db.py](filings/core/db.py) `load` already supports. The derived tables carry `company_id`, which `replace_company_rows` needs.
- **Deleting a ticker** (`DELETE /admin/companies/{id}/tickers/{ticker_id}`) takes its prices with it: the provider gives them again in one request.
- **Which listings are priced.** The first ticker `company-ids.csv` lists per company (`company_ids.first_tickers()`, the convention that already names the override folders). Exceptions live in an optional `migrations/data/companies/<ticker>/price-listings.csv`, header `company_id,ticker,priced,ordinary_per_unit,note`: `true` adds a listing (GOOG), `false` drops the primary, and `ordinary_per_unit` is how many of the company's shares one traded unit stands for, blank for 1 (TSMC's ADS, five; its row quotes the release that says so). The ingest copies it to `raw.price_series` on every run, and the ratios divide a close by it. A new company is priced by the next scheduled run with no extra step; a priced ticker that `core.tickers` does not hold yet is passed over with a warning.
- **Splits the provider leaves out.** An optional `price-splits.csv` beside it, header `company_id,ticker,ex_date,new_shares,old_shares,source_url,quote,note`, one row per split the provider applies to its prices without listing it, with the document that states it. ASML's file holds the 2012 consolidation. A row is stored as an action with origin `override`; when its rows change, the next run fetches the history again, since they move every price before them. A row the provider now lists itself is dropped with a warning to delete it. These are the price store's own: `stock-split-overrides.csv` speaks for the statements, which read no price.
- Both files are read where they are used ([listings.py](filings/market/prices/listings.py)) and checked by `make overrides-check` and CI (`price_listing_errors`, `price_split_errors` in [seed_overrides.py](filings/scripts/seed_overrides.py)), as `ir-sources.csv` is: a pinned company in its own folder, a ticker `company-ids.csv` lists for it, `priced` true or false; a date, two positive share counts that differ, a source URL and a quote.

## 7. Adjustment rules (`adjust.py`, pure functions)

For a bar on day `t`, with actions sorted by ex-date:

- `split_factor(t)` = product of `old_shares / new_shares` over splits with `ex_date > t`.
- `total_factor(t)` = `split_factor(t)` times the product of `1 - amount / previous_close` over dividends with `ex_date > t`, where `previous_close` is the as-traded close of the last bar before the ex-date. Amount and close are on the same share count, so no split enters the ratio.
- Adjusted price = as-traded price x factor. Adjusted volume = volume / `split_factor`.

`derived.price_adjustments` stores one row per distinct ex-date, about 100 rows for AAPL. A bar on or after the last ex-date has factor 1, so **a new bar needs no derived write**; only a new split or dividend rewrites that listing's rows.

A dividend with no bar before it, or at least as large as the close before it, changes nothing. A dividend is paid per share of the day before its ex-date, so it is set against that day's close **with no split between them, also where a split takes effect the same day**. Six ex-dates of the 21 histories hold both: ASML's capital repayments of 2007 and 2012, paid with the consolidations beside them (11.87 dollars in 2012, EUR 9.18 a share before the 77-for-100 consolidation), and four of TSMC's cash dividends of 2004 to 2009, paid with a stock dividend. Yahoo sets such a dividend against the close on the new count: its `adjclose` puts ASML's history before 2012 6.4% lower than these rules, and TSM's before 2009 up to 0.47%. Every other bar of the 21 listings agrees with Yahoo within 0.1%.

The stage (`run_price_adjustments` in [stages.py](filings/market/prices/stages.py)) writes the rows for each listing of the company that has actions, from its bars and actions; a listing with none (UBER, PLTR, SOFI) has no rows and factor 1 throughout. On the 21 histories it writes 1,215 rows in 0.3 seconds, and a shuffled refresh compares equal to a plain one.

Check at every whole-history fetch (`adjust.disagreements`): at each ex-date, the provider's step (its adjusted close over the close as traded, on the last bar before the ex-date against the first on or after it) must equal ours within 0.2%, plus what the provider's six decimals weigh on a small adjusted close. A step that holds a split and a dividend is not compared, for the reason above. A difference is a warning in the run's summary, not a failure: the factors are ours, and the warning says where the provider's actions and its own prices part. On the 21 histories no step differs.

Which basis is for what:

| Basis | Use |
| --- | --- |
| As traded (`none`) | Joining to per-share figures, which this pipeline keeps "as first printed"; market cap at a date |
| Split-adjusted (`split`) | The default price chart: comparable across splits, equals the traded price since the last split |
| Total return (`total`) | Performance comparisons |

## 8. Ingest and refresh

```bash
make prices-ingest                       # every priced listing: backfill or update
make prices-ingest TICKERS=AAPL,NVDA     # some (or COMPANY_IDS=1,8)
make prices-ingest PROBE=1               # one request per exchange; the rest only for a new final day
make prices-ingest FULL=1                # download all history again, report what differs
make prices-verify TICKERS=AAPL AGAINST=tiingo   # follow-up (section 13): compare stored closes with another provider, store nothing
make refresh COMPANY_IDS=1 STAGES=prices # rebuild the derived price tables from raw
make prices-schedule                     # print the crontab lines for this checkout
```

One listing's update (`ingest.update_listing`):

1. The whole history in one request (`history(symbol, None, today, unlisted)`) when no bar is stored, with `FULL=1`, when the series' provider or symbol differs from the one asked, or when the company's `price-splits.csv` rows differ from those stored. Otherwise from `last_bar_date - 10 days`, so the provider's late corrections of recent bars are picked up.
2. Only bars up to `final_through` are kept; a bar whose high and low do not bracket its open and close is left out with a warning.
3. Guard: a stored close that the response moves by more than 0.5% means the provider's basis and its split list disagree (a split applied to prices before it is listed, or the reverse), or it rewrote history. Nothing is written, the series is marked `conflict`, and the run exits non-zero. `FORCE=1` accepts the provider's version; changed `price-splits.csv` rows do so too, since moving those prices is their purpose.
4. In one transaction ([db/prices.py](filings/db/prices.py)): the series row first, bars copied to a temporary table with asyncpg `COPY`, then `INSERT ... ON CONFLICT (ticker_id, trade_date) DO UPDATE ... WHERE` the row differs, so a bar that did not change is not rewritten; then the actions: a whole history replaces every action, a window the provider's from its first day on (and a `price-splits.csv` row on the day of a split the provider now lists). The same path serves one new bar and 12,000.
5. Warnings, not failures: closes since US decimal trading, of a dollar or more, off the half-cent grid (the sign of a split applied without being listed, or the reverse), stored days a whole history no longer has (they stay), redundant `price-splits.csv` rows, and ex-dates where the provider's adjusted closes step otherwise than its actions (section 7).
6. After the summary, the `prices` pipeline group runs for the companies whose store changed something (`refresh_companies(ids, stages=["prices"])`, under the per-company advisory lock the refresh already takes), and the run prints how many it refreshed. A failed refresh makes the exit code non-zero; the bars stay written. A plain `make refresh` runs the group too, after the statements, KPIs and splits, so a database whose bars were stored before phase 2 needs `make refresh STAGES=prices` once.

A run fetches four listings at a time with a shared limit of two requests a second, and retries a 429, a 5xx or a timeout with backoff. A failed listing is logged, the others continue, the summary lists every listing with rows written, and the exit code is non-zero if any failed, as `make ingest` does.

**The probe** (`PROBE=1`, `--probe`; `probe_listings` in [ingest.py](filings/market/prices/ingest.py)). Per exchange, the run updates one listing whose stored `final_through` is the exchange's newest, as any update does (the 10-day window): of those, the one asked longest ago (`checked_at`), so a listing that is halted, stops trading or lags its exchange holds the others back for one run at most, where always asking the first would have held them until the Saturday run. Only where the provider's final day for it is newer, or that update failed and cannot tell, does it update the exchange's other listings on that day; otherwise it leaves them alone. A listing behind its exchange, never fetched, failed or in conflict is updated whatever the probe finds, so one bad run is caught up by the next, and a conflict is reported on every run until it is settled. So is one whose update fetches the whole history again, its provider, symbol or `price-splits.csv` rows not the ones stored: a changed `price-splits.csv` takes effect on the next scheduled run, not on the next trading day. The run prints a line per exchange before the summary:

```
probe Nasdaq: AAPL is final through 2026-12-24, stored 2026-12-23; its 14 other listings asked
probe NYSE: UBER has no final day after 2026-12-24; 5 listings not asked
```

`--probe` and `--full` together are refused (exit 2).

**One run at a time.** A run holds the session advisory lock `PRICES_LOCK` ([core/locks.py](filings/core/locks.py)) from start to end (`run_lock` in [db/prices.py](filings/db/prices.py)). A run that finds it held stops at once: with exit status 0 under `--probe`, since the next scheduled run catches up, and 1 otherwise, so a run by hand says it did nothing. Two runs writing one listing at once could otherwise collide on its actions, which a whole fetch deletes and inserts again.

**Schedule.** `make prices-schedule` prints the two crontab lines for this checkout, to add with `crontab -e`:

```
*/30 * * * * cd <checkout> && mkdir -p logs && PATH=<checkout>/venv/bin:/usr/bin:/bin make -s prices-ingest PROBE=1 >> logs/prices.log 2>&1
15 9 * * 6 cd <checkout> && mkdir -p logs && PATH=<checkout>/venv/bin:/usr/bin:/bin make -s prices-ingest FULL=1 >> logs/prices.log 2>&1
```

No time zone or holiday logic: the provider says which day is final (section 5). cron runs with a bare `PATH`, so the venv's `python` goes first, and the script reads `DATABASE_URL` from the checkout's `.env`. A day's bar lands within 30 minutes of the close, on half days too, and a weekend or holiday costs one request per exchange per run, about 100 a day. Volume a provider corrects in the evening arrives with the next day's run through the 10-day window; the Saturday run downloads every history again at 09:15, off the probe's half hours, and refuses a stored close that moved (the guard), so anything older shows as a `conflict`. A launchd agent with `StartInterval` 1800 running the same command is the macOS alternative. `logs/` is not in git; the log grows by about a kilobyte a quiet run. Storing a session's bar before it closes (`--provisional`) is not built: every bar stored is final, and `provisional` in the API stays false.

**Cost, measured on 2026-12-25.** Backfill of the 21 listings: 21 requests and 147,924 bars (14 MB with the key), 11 seconds. An update that finds nothing new: 21 requests, nothing written, 11 seconds, the half second the client spaces requests by. At 500 listings an update is about 4 minutes at two requests a second. A probe that finds nothing new, measured 2026-12-26: 2 requests, nothing written, 3 seconds. A probe that finds a new day: 21 requests, 21 bars and the 21 companies' `prices` group, 14 seconds. `prices-verify` comes with the second provider (section 13).

## 9. Sampling and the read path

`sampling.py` turns a request into dates and an interval:

- A preset is anchored at the listing's last bar, not at today: `1w` = 7 days, `1m`, `3m`, `6m`, `1y`, `5y` calendar spans, `ytd` from January 1 of the last bar's year, `all` from the first bar. `start` and `end` replace a preset, so any period works.
- `interval=auto` picks the finest of `1d`, `1w`, `1mo`, `3mo`, `1y` whose estimated bar count is at most `max_points` (default 750). The presets up to `1y` come out daily (at most about 252 points), `5y` weekly (about 261), `all` monthly for AAPL (553). The UI can pass its pixel width as `max_points`.
- A bucket's bar is the standard OHLCV roll-up: first open, highest high, lowest low, last close, summed volume, dated by its last trading day so a partial current week or month is honest.

One SQL statement does it (`PriceOperationsAsync.bars` in [db/prices.py](filings/db/prices.py)); each bar's factor is looked up once, by binary search over the listing's ex-dates:

```sql
WITH f AS MATERIALIZED (
  SELECT array_agg(ex_date ORDER BY ex_date) AS bounds,
         array_agg(split_factor ORDER BY ex_date) AS s,
         array_agg(total_factor ORDER BY ex_date) AS k     -- split_factor on that basis
  FROM derived.price_adjustments WHERE ticker_id = :id),
b AS MATERIALIZED (
  SELECT b.trade_date, date_trunc(:unit, b.trade_date::timestamp)::date AS bucket,
         b.open::float8 AS open, ..., b.volume,
         coalesce(f.k[width_bucket(b.trade_date, f.bounds) + 1], 1) AS k,
         coalesce(f.s[width_bucket(b.trade_date, f.bounds) + 1], 1) AS s
  FROM raw.price_bars b, f
  WHERE b.ticker_id = :id AND b.trade_date BETWEEN :start AND :end)
SELECT max(trade_date),
       (array_agg(open * k ORDER BY trade_date))[1], max(high * k), min(low * k),
       (array_agg(close * k ORDER BY trade_date DESC))[1],
       round(sum(volume / s))::bigint            -- volume on today's share count
FROM b GROUP BY bucket ORDER BY bucket;
```

As traded (`none`) the factors are 1; by day the bars are not grouped. `width_bucket` gives the number of ex-dates on or before the bar's day, so the factor is that of the first ex-date after it, as section 7 defines. `previous_close` takes the factor of the first ex-date after its bar, and `latest` puts the close before the last on the last bar's share count, so a split between them is no change.

Timed on 2026-12-25 on the 21 stored listings, warm, through the API: AAPL's `range=all` by month (553 bars) 18 ms end to end, 15.6 ms of it the query; `5y` by week 5 ms; `1y` by day 4.6 ms; all 11,601 days at `interval=1d` about 100 ms, most of it JSON. On 12,009 generated rows the same query took about 45 ms without `MATERIALIZED`, which repeats the factor lookup per aggregate, so the keyword matters. Budget to hold: any request under 25 ms in the database.

Because sampling is a query, a bar is on the chart the moment its transaction commits, and a bulk backfill needs no second pass. Rollup tables would only pay off for requests across many listings at once; that is left out until such an endpoint exists.

## 10. Linking prices to fundamentals and KPIs

| Link | How |
| --- | --- |
| Price to company | `raw.price_bars.ticker_id` to `core.tickers.company_id`. The API takes `ticker` like every other endpoint; a ticker with no series of its own (GOOGM) is served the company's primary listing, and the response says which |
| Price to fiscal period | `derived.period_prices`, built by the `period_prices` stage from the company's fiscal calendar (`calendar_of` in [core/periods.py](filings/core/periods.py), the calendar the KPI periods use, so 52/53-week years and quarters before the first XBRL filing are placed the same way) |
| Fundamental events to the price timeline | `GET /prices/events`: 10-K and 10-Q filing dates (`core.filings`), earnings release dates (the first EDGAR 8-K after a period end, as [db/splits.py](filings/db/splits.py) dates them), splits and dividends (`raw.price_actions`) |

`period_prices` has one row per listing and closed fiscal quarter, and one per year (`fiscal_quarter` 0), built by the `period_prices` stage from the bars, the factors and the company's `filings` ([periods.py](filings/market/prices/periods.py), [stages.py](filings/market/prices/stages.py)):

- **Periods.** Each quarter the calendar names ends where `FiscalCalendar.period_end_of` puts it: the end its filing declared, else an estimate from the year ends, before the first filing and after the latest. These are the ends the KPI tables give the quarters they place, so the keys `(fiscal_year, fiscal_quarter)` and `period_end` are those of `quarterly_kpis` and `quarterly_financials`, and the UI draws price on a KPI or statement chart with no date logic of its own. A quarter runs from the day after the quarter before it ends, so every day the calendar spans is in one quarter, whatever a 53-week year (Apple's fiscal 2023, 371 days, its first quarter 14 weeks) or a 12-12-12-16-week calendar (Costco) makes of their lengths. The first quarter runs back three months, and one after a gap (a filing that declares the quarter before's end) at most four. A year is its quarters, where the calendar names its fourth.
- **Closed.** A period is written once the listing has a bar on or after its end, so a quarter ending on a Saturday waits for Monday's bar; a quarter in progress has no row. The calendar reaches back 12 years before the first annual report and at least to 2000, so Apple's prices are placed from fiscal 1997, TSMC's from 2000.
- **Values.** `close` is the as-traded close of `close_date`, the last bar on or before the period end. `average_close`, `high`, `low` and `volume` cover the period's bars on the share count of `close_date`, each bar put on it by its split factor over the last bar's, so a split inside the period moves none of them: Apple's fourth quarter of fiscal 2020, which holds the 4-for-1 split, reads a high of 137.98 and a volume of 10.9 billion on the new count. `split_factor` and `total_factor` are `close_date`'s, and put all of them on today's basis with one multiplication. `trading_days` counts the bars.
- **Estimates.** A quarter no filing declared takes the calendar's estimate, as a KPI's does: Apple's fiscal 2008, before its first XBRL 10-K, ends on Thursday 2008-09-25 where Apple's year ended on Saturday 2008-09-27, so Friday 2008-09-26 sits in fiscal 2009. The stage keeps the calendar's ends rather than its own, so price and KPI agree on every period.
- **A SPAC's bars.** A filing whose cover declares a shell is no period of the calendar (`NOT is_shell`), but the provider serves a de-SPAC's bars under the operating company's ticker: SOFI's history starts on 2021-01-04 with IPOE's closes, and SoFi began trading as SOFI on 2021-06-01. Those bars stay, and the quarters that hold them (SoFi's first quarter of 2021 and its 2021 year) are priced; diagnostic `20` lists them. Dropping them would be a cut of the series per company, which no rule decides yet.

The events the price chart marks (`GET /prices/events`) are placed the same way:

- **Earnings:** a quarter's release is the first day within 100 days after its end, and no later than the end of the quarter after it, on which an EDGAR 8-K or 6-K document's own tables print a three-month column of the quarter (its date within a week of the quarter's end, or its fiscal label, "Q3 2027"; a fourth quarter of 16 weeks counts as four months) on a revenue, sales, income or per-share row (`release_of` in [core/releases.py](../filings/core/releases.py), docs/ratios.md decision 10). Where no day prints such a row, it is the first day whose documents print nothing of the quarter, which passes over a deliveries release that prints the quarter's units (Tesla's letters of 2021 to April 2023 are slide images), else the first 8-K or 6-K, as before. The document ingest, the stock splits' fiscal places and the ratios' `published_on` read the same rule. Of 1,757 quarters measured against the first day a document printed the quarter's revenue, net income or EPS, the old rule dated 109 early and this one 26, mostly quarters whose reference is itself a misdated IR document; it moved 99 quarters, all later (Tesla's 49 off its deliveries releases, Apple's January 2019 and NVIDIA's January 2019 preliminary releases, Walmart's and Costco's sales releases, TSMC's monthly revenue reports). A quarter whose release is not stored does not take the next quarter's (NVIDIA's fourth quarter of fiscal 2003 had read the first quarter's release of May 8, 2003). A day's release or letter is its URL before the day's other exhibits. The 8-Ks stored are the earnings exhibits (see AGENTS.md, Sources on EDGAR), so a company with no documents ingested has no earnings events.
- **Filings:** every 10-K, 10-Q and 20-F and their amendments in `core.filings`, a shell's left out, with the filing's index URL. A 10-Q is in the quarter it reports on; an annual report in its year, with no quarter.
- **Splits and dividends:** `raw.price_actions`, in the quarter of their ex-date: Apple's 2020 split in the fourth quarter of fiscal 2020, a dividend going ex in October in the first of the next year.

The ratios pipeline ([docs/ratios.md](ratios.md), built through phase 5) reads `period_prices`, which the prices pipeline publishes, and the raw actions and bars, and runs none of its stages:

- A market ratio puts the close and the per-share figures on today's share count by the same splits, those of `derived.stock_splits`, each on the provider's ex-date where the provider lists it (docs/ratios.md, section 5), so a P/E is as traded on every day. It does not read `price_adjustments`, whose factors are for returns and can hold what is no share count: the provider lists S&P Global's 2026 spin-off of Mobility as a 1057:1000 split. Per-share figures on the statement and KPI pages stay as first printed, and `GET /splits` says from which fiscal period they are on the new share count.
- TSM and ASML trade in USD while their statements are in TWD and EUR, and one TSM ADS is five ordinary shares. `make prices-ingest` stores the daily USD rates of each currency a priced listing needs in `core.usd_exchange_rates` (the ECB's for the euro, the Federal Reserve's H.10 for the Taiwan dollar, with Yahoo's closes for the week H.10 has not published; a `PROBE=1` run asks these sources only when it stored a bar, so a quiet probe stays at one request per exchange), and copies each listing's `ordinary_per_unit` from `price-listings.csv` to `raw.price_series`; the ratios put each close on one share in the reporting currency by them (docs/ratios.md, section 5). Diagnostic `20` lists trading days a foreign listing has no rate for.
- The provider's split list is a fourth, independent witness for `derived.stock_splits`. Diagnostic `20` compares them, and the ratios take the provider's dates; `splits/resolve.py` still reads no other source's data.

## 11. API (`api/prices.py`)

`GET /prices/?ticker=AAPL&range=1y`

| Parameter | Values | Default |
| --- | --- | --- |
| `ticker` | required | |
| `range` | `1w`, `1m`, `3m`, `6m`, `ytd`, `1y`, `5y`, `all` | `1y` |
| `start`, `end` | ISO dates; either replaces `range` | |
| `interval` | `auto`, `1d`, `1w`, `1mo`, `3mo`, `1y` | `auto` |
| `max_points` | 50 to 5000 | 750 |
| `adjustment` | `split`, `total`, `none` | `split` |
| `fields` | `ohlcv`, `close` | `ohlcv` |

```json
{
  "ticker": "AAPL", "requested": "AAPL", "company_id": 1, "exchange": "Nasdaq",
  "currency": "USD", "source": "yahoo",
  "range": "1y", "start": "2025-12-25", "end": "2026-12-24",
  "interval": "1d", "adjustment": "split",
  "previous_close": 0.0, "final_through": "2026-12-24",
  "columns": ["date", "open", "high", "low", "close", "volume"],
  "bars": [["2025-12-26", 0.0, 0.0, 0.0, 0.0, 0]]
}
```

(Values shown as zeros are placeholders.) Rows are arrays under a `columns` header (`date` and `close` alone with `fields=close`): about a third the size of objects, and ECharts takes it as a `dataset` directly. `ticker` is the listing served and `requested` the ticker asked, which differ where a ticker has no bars of its own. `range` is null where `start` or `end` replaced it, and `start` and `end` are the window clipped to the listing's bars. `previous_close` is the close of the last bar before `start` on the same basis, so the UI can show the change over the range; null from the first bar on. A last bar after `final_through` is provisional. Prices keep eight significant digits and at least two decimals.

| Endpoint | Returns |
| --- | --- |
| `GET /prices/latest?tickers=AAPL,MSFT` | Per ticker, in the order asked: date, close, previous close (on the last bar's share count), change, percent, currency, provisional. Up to 100 tickers; one with no prices is left out. One query for a watchlist or a page header |
| `GET /prices/periods?ticker=&granularity=quarterly\|yearly&adjustment=split\|total\|none` | `derived.period_prices` rows on the fiscal keys of `/kpis` and `/financials`, oldest first: `fiscal_year`, `fiscal_quarter` (null for a year), `period_start`, `period_end`, `close_date`, `close`, `average_close`, `high`, `low`, `volume`, `trading_days`. Prices on the basis asked (the default is split-adjusted), volume on today's share count except as traded. Defaults: `quarterly`, `split` |
| `GET /prices/events?ticker=&start=&end=&kinds=earnings,filing,split,dividend` | Typed markers by date: each with `date`, `kind`, `fiscal_year`, `fiscal_quarter`, `label` ("Q3 FY2020 results", "10-K FY2020", "4-for-1 split", "Dividend 0.82 USD"), and where it has one `form_type`, `new_shares` and `old_shares`, `amount` (as paid) and `url`. One day's events come earnings, filing, split, dividend. Every kind by default; `start` and `end` bound the dates |
| `GET /admin/prices/status` | Every priced listing as the last run left it: `ticker`, `company_id`, `exchange`, `status` (`ok`, `failed`, `conflict`, or `missing` where never fetched), `source`, `symbol`, `currency`, first and last bar, `final_through`, `behind_days` (behind the newest of its exchange), `fetched_at` (the last fetch that changed something), `checked_at` (the last time it was asked) and `error`; beside them `checked_at` of the whole store (when a run last went), `counts` by status, each exchange's newest `final_through`, and `problems` (a priced ticker `core.tickers` lacks). No cache headers. About 6 ms |

Errors follow the existing routers: 404 for an unknown ticker or a company with no series; 422 for a bad range, interval, basis or `max_points`, `start` after `end`, a window that holds none of the listing's days, and for `/latest` no ticker or more than 100. Responses carry an `ETag` and `Cache-Control: max-age=60`; a request whose `If-None-Match` names the tag (weak or not, or `*`) gets a 304 with no body before any bar is read. The tag is built from the listing's version (its ticker id, `fetched_at`, last bar, `final_through` and a digest of its factors, so a refresh that rewrites them changes it) and the request's resolved window, interval, basis and fields. `/periods` and `/events` also move with the company's filings and documents, which the version does not see, so their tag is a digest of the response itself: they are read in full (3 to 5 ms and 12 to 17 ms for Apple, warm), and a 304 saves the transfer. `/events` refuses a kind it does not know with a 422.

stonks-ui (separate repo and PR): `src/lib/services/prices.ts`, a `PriceChart` component on ECharts (line by default, candlesticks optional, volume bars, range buttons, event markers), fed by `/prices`; price as an optional line on KPI and statement charts from `/prices/periods`.

## 12. Diagnostics and monitoring

[sql/diagnostics/20_prices.sql](sql/diagnostics/20_prices.sql), every section with `company_id` (the existing test holds that). On the 21 stored listings, 2026-12-25, it runs in 0.7 s and prints three sections:

| Section | Lists | On 2026-12-25 |
| --- | --- | --- |
| Companies with filings and no priced listing | A company added since the last run, a first ticker the provider does not know, one a `price-listings.csv` row turned off | none |
| Series whose last run failed or was refused | `status` `failed` or `conflict`, with its error | none |
| Series behind the other listings of their exchange | Last bar more than 3 days behind the exchange's newest, or not checked for 3 days | none |
| Trading days a listing lacks that most listings of its exchange have | Per listing: the days inside its span on which more than half of the exchange's other listings that traded have a bar, with the first ten | none; two Apple bars hidden from the query were found |
| Closes that move more than 40% in a day on the same share count | The as-traded close against the bar before, every split dated after that bar and up to this one taken out: a move that happened, or a split of 2-for-1 or more that the provider neither lists nor applies | six, all moves that happened: Apple 2000-09-29 (−51.9%), Netflix 2004-10-15 and 2013-01-24, NVIDIA 2000-03-07, AMD 2016-04-22, SoFi 2021-01-07 (IPOE's merger news). At 25% it would list 45, all real |
| Splits the price provider and `derived.stock_splits` disagree on | From the company's first period end its filings report on, a split of one source that no split of the same ratio in the other matches, by its window or within 30 days | four rows, below |
| Prices in a period the company filed as a shell | Bars on or before the last shell filing's period end, and the periods that hold them | SOFI: 61 bars through 2021-03-31, its first quarter of 2021 and its 2021 year |
| Trading days a listing in another currency has no exchange rate for | A listing whose company reports in another currency: per year since the currency's first stored rate, its bars no rate reaches within 14 days, and a currency with no rate at all | none (2026-12-27); with no lookback, H.10's US holidays |

The split rows of 2026-12-25 are three findings and one known case:

- **S&P Global 2026-07-01, 1057:1000, provider only.** Yahoo lists the spin-off of Mobility as a split, by the value it took out of the share. That adjusts the prices rightly; the filings show no split, rightly.
- **ASML 2012-11-29, 77:100, provider only, origin `override`.** The `price-splits.csv` row. ASML's capital repayment came with a share consolidation, after its first 20-F (fiscal 2009), and `stock_splits` holds no split of ASML's at all. Whether its filings or releases show the consolidation, and whether the statements should apply it (a pin in `stock-split-overrides.csv`), is a question for the splits pipeline, open. The ratios read a consolidation on a cash dividend's ex-date as a repayment of capital, no share count (docs/ratios.md, section 5, rule 3), so it moves no close there.
- **Alphabet 2014, filings only at 2:1 on 2014-04-02 and provider only at 1998:1000 on 2014-04-03.** One event, the Class C dividend: the filings count shares, the provider adjusts GOOGL by the price its two classes traded at. Not a defect.

A split the provider applies to its prices without listing it leaves no move in the stored bars, since the provider's prices are smooth across it; only the split section shows it, against the filings. A provider can date a split on a day with no bar: NVIDIA's of September 2001 on the 12th, when the market was closed. The factors hold for every bar before an ex-date, so that changes nothing; the move section takes every split after the bar before out, for that reason.

## 13. Implementation phases

Each phase is one PR, green on `make all` (format, lint, mypy, tests).

1. **Store and ingest.** Done (2026-12-25). Migration 0011, the tables in `pg_schemas.py`, `provider.py`, `http.py` (moved out of `rates.py`), `yahoo.py`, `adjust.py`, `listings.py`, the `db/prices.py` write path, `ingest.py`, `scripts/prices.py`, `make prices-ingest`, `price-listings.csv` and `price-splits.csv` validation. All 21 listings backfilled. The raw tables get `Table` records in `core/schemas.py` with the first stage that reads them (phase 2).
2. **Adjustments and the chart API.** Done (2026-12-25). `adjust.steps`, `factors` and `disagreements`, the provider's adjusted closes in `History` and the check at a whole fetch, `derived.price_adjustments` (added to migration 0011, which is not on main yet; the live `rag_db` was given the table from `alembic upgrade 0010:0011 --sql`), the `price_adjustments` stage and the `PRICES` record, the ingest's refresh of changed companies with `fetched_at` moving only on a change, `sampling.py`, the read queries in `db/prices.py`, `GET /prices/` and `/prices/latest` with the ETag.
3. **Fiscal link.** Done (2026-12-25). `periods.py`, `derived.period_prices` (added to migration 0011; the live `rag_db` was given the table from `alembic upgrade 0010:0011 --sql`), the `period_prices` stage, the period, calendar, filing and release reads in `db/prices.py`, `GET /prices/periods` and `/prices/events`, diagnostic `20`. 2,363 rows for the 21 listings in under a second.
4. **Operations.** Done (2026-12-26). `probe_listings` and `PROBE=1`, the run lock `PRICES_LOCK`, `make prices-schedule`, `all_series` and `GET /admin/prices/status`. Whole histories again (`--full`, `FULL=1`) came with phase 1. The second provider planned here is a follow-up (below).
5. **Docs.** Done (2026-12-26). This design kept current; in `AGENTS.md` the pipeline, layers, tables and diagnostic `20` (with phases 1 to 3), and a Daily prices section on running it (commands, what `failed` and `conflict` mean and what to do, the two CSVs, the status endpoint) with two guardrails (no edits in `raw.price_*`, `FORCE=1` only once a conflict's cause is known); in `README.md` the setup step, the make targets and the four endpoints with real responses; in the onboard-company skill a price step at the end of phase 1, with each row of `20` and its fix; in review-company `20` in the triage and the stop condition.
6. **UI** in `~/Git/stonks-ui`.

**Follow-up: a second provider.** Skipped for now, by the owner's decision of 2026-12-26. Planned: `tiingo.py` behind the same `PriceProvider` interface, the provider contract suite run on both (section 14), and `make prices-verify TICKERS= AGAINST=tiingo`, which compares the stored as-traded closes with an independent source day by day and stores nothing. What it would give:

- Switching providers is one setting (`PRICE_PROVIDER=tiingo`): the next run sees the new source and fetches each listing's history again, 21 requests.
- An independent check of Yahoo's data. Yahoo has applied a split without listing it (ASML's 77-for-100 of November 2012, found by hand in phase 1), dated a split on a day with no trading (NVIDIA's, 2001-09-12) and listed a spin-off as a split (S&P Global's Mobility, 2026-07-01). The ingest's check against Yahoo's own adjusted closes (section 7) only shows that Yahoo agrees with itself.

It needs a free Tiingo key (`TIINGO_API_KEY`). Until then a Yahoo outage stops the updates, never the stored history, and yfinance, which reads the same Yahoo data, is a fallback for access only.

Guardrails that apply: the refresh snapshot of every company must compare equal before and after for all existing tables (`make refresh-snapshot`, `make refresh-compare`), and a `SHUFFLE=` refresh must equal a plain one for the two new tables. Phase 2: a full refresh of Apple, every group, left all 17 derived tables equal, and a shuffled prices refresh of every company equals a plain one. Phase 3: the same for the 18 tables with `period_prices`, and a shuffled prices refresh equal to a plain one on both price tables. Per the repo's migration practice, the live `rag_db` is brought to 0011 with `alembic upgrade head`; nothing in existing revisions changes.

## 14. Test plan

No test touches the network; providers are tested on recorded responses in `tests/filings/market/fixtures/`.

| Level | File | What it holds |
| --- | --- | --- |
| Provider contract | `tests/filings/market/test_providers.py` (with the second provider, section 13) | One suite parametrised over Yahoo and Tiingo fixtures: bars ascending and unique, `low <= open, close <= high`, exchange-local dates, actions inside the window, currency set |
| Yahoo adapter | same | AAPL August 2020: the close of 2020-08-28 is 499.23 and of 2020-08-31 is 129.04; volume un-adjusted; the August 2020 dividend is 0.82; a 4:1 split on 2020-08-31; `final_through` before, at and after the session end, and on a half day; 429 then success; `query2` after `query1` fails |
| Adjustment rules | `test_price_adjust.py` | No actions; one split; a reverse split; a dividend; split and dividend on one day; an action before the first bar. Round trips on the fixture: as-traded x `split_factor` equals Yahoo's split-adjusted close to 4 decimals, x `total_factor` equals its `adjclose` within 0.2% |
| Sampling rules | `test_price_sampling.py` | Every preset anchored at the last bar; `ytd` on January 2; `1m` back from March 31; February 29; `start` after `end` rejected; the interval at each `max_points` boundary |
| Ingest | `test_price_ingest.py` | Fake provider and fake database, in the style of [test_market_store.py](tests/filings/test_market_store.py): backfill when no series; the 10-day window; a second run writes nothing; the 0.5% guard refuses and marks `conflict`, `force` accepts; one failing listing leaves the others written and the exit code non-zero; the probe stops after one request when nothing is new; the listing universe from first tickers plus the CSV |
| Stages | `tests/filings/market/test_price_stages.py` | `price_adjustments` and `period_prices` on small frames: a period end on a weekend, a split inside a quarter, a 53-week year, a quarter before the first filing, an open period left out; shuffled inputs give the same output |
| Database | `tests/filings/db/test_prices.py` | Against the migrated test database: 0011 up and down; the registry test covers the new tables; the upsert is idempotent and updates a changed bar; weekly and monthly buckets (first open, max high, min low, last close, summed volume) on each adjustment; a bucket that spans a split; `previous_close`; `EXPLAIN` shows the primary key, not a sequential scan |
| API | `tests/test_prices_endpoints.py` | Mocked operations as in [test_splits_endpoints.py](tests/test_splits_endpoints.py): defaults; `start`/`end` over `range`; 422 and 404 cases; fallback to the primary listing; the column layout; `ETag` and 304; `/latest` with several tickers; `/periods` keys; `/events` kinds |
| Architecture | existing tests | The new modules have layers, the stages read only declared tables, diagnostic `20` has `company_id` |
| Live smoke | `tests/filings/market/test_yahoo_live.py`, skipped unless `PRICES_LIVE=1` | AAPL around its 2020 split is as traded and final; run by hand and after a provider failure |

Built with phase 1 (all passing, no network):

| File | Holds |
| --- | --- |
| `tests/filings/market/test_yahoo.py` | The recorded AAPL response of August 2020 (499.23 on 2020-08-28, 129.04 on 2020-08-31, volume un-adjusted, the 0.82 dividend, the 4:1 split) and ASML's of November 2012 with and without its `price-splits.csv` row (59.25 and 62.46); a row on a day Yahoo lists a split applied once; two dividends of one day summed; the precision rule; the request URL; `final_through` after the close and before it settles, with the close not yet published, on a half day, with a null close, before the session, with no session; the window; error answers, granularity, 404 |
| `tests/filings/market/test_http.py` | A 429 falls back to the next host at once; a failed round backs off; the last failure raised; a 404 not retried; the throttle's spacing |
| `tests/filings/market/test_price_adjust.py` | Later-split factors: none, one, several with a reverse split, one before the first day; redundant rows |
| `tests/filings/market/test_price_listings.py` | First tickers, rows that add and drop listings, comments; the repository's ASML row |
| `tests/filings/market/test_price_ingest.py` | Backfill, the 10-day window, a second run writing nothing, provisional bars waiting, the guard and `force`, a correction inside the guard, changed split rows fetching the whole history once, a redundant row, another provider, broken bars, the off-cent warning (dollars only), a failing listing kept to itself, the listing universe |
| `tests/filings/db/test_prices.py` | The write path on the migrated test database: idempotent upsert and a changed bar, `closes`, the series row; actions by window, a provider split replacing the company's row, a whole history replacing all; `mark` keeping bars; the CHECK constraint; a deleted ticker cascading |
| `tests/filings/scripts/test_prices.py`, `test_seed_overrides.py` | The summary and exit codes; the two CSVs' checks |

Migration 0011 was run down to 0010 and up again on the test database by hand.

Built with phase 2 (all passing, no network):

| File | Holds |
| --- | --- |
| `tests/filings/market/test_price_adjust.py` | Steps and factors: no actions, a split (the ex-date's own bar already on the new count), a reverse split, a dividend against the close before it, a split and a dividend on one day, a dividend with no bar before it or as large as the close; `factor_on`; on the AAPL fixture, the factors give Yahoo's adjusted closes back and `disagreements` finds nothing, and a tampered dividend is found; ASML's 2012 step of a split and a dividend is not compared |
| `tests/filings/market/test_yahoo.py` | The adjusted closes beside the bars |
| `tests/filings/market/test_price_ingest.py` | The check's warning at a whole fetch; `changed` after a first store and not after a repeat |
| `tests/filings/market/test_price_stages.py` | The stage on small frames: a row per listing and ex-date, a company with no actions, rows in any order giving the same output; the record reads the two raw tables and no config |
| `tests/filings/market/test_price_sampling.py` | Every preset anchored at the last bar; `ytd`; `1m` back from March 31; February 29; `start`/`end` replacing the preset and clipped; errors; bucket counts; the interval at each `max_points` boundary |
| `tests/filings/db/test_prices.py` | `fetched_at` moving only on a change; day, week, month and year bars on each basis, a week and a month across a split, the window; `previous_close`; `latest` across a split, a lone bar, a ticker with none; `listings` by own series, the company's, case and blanks, unknown tickers; the version following bars and factors |
| `tests/test_prices_endpoints.py` | Defaults; `start`/`end` over `range`; the interval for each window and `max_points`; 422 and 404 cases; the company's listing for a ticker with none; `fields=close`; `ETag`, weak and `*` tags, 304 before any read, a tag per parameter and per version; rounding; `/latest` order, missing tickers, change and percent, provisional, limits |
| `tests/filings/scripts/test_prices.py` | Only companies whose prices changed are refreshed, a failure reported; nothing changed refreshes nothing |
| `tests/filings/db/test_table_registry.py` | `price_adjustments` against its migrated columns (floats as `double precision`) |

Built with phase 3 (all passing, no network):

| File | Holds |
| --- | --- |
| `tests/filings/market/test_price_periods.py` | A calendar-year filer and Apple's 52/53-week years: quarters cover every day once; a 53-week year and its 14-week quarter; estimates back to 2000; a quarter that ends before the one before left out, and the four-month cap after the gap; `quarter_of` on the boundaries; a release as the first document within 100 days, the 100th day in and the 101st out |
| `tests/filings/market/test_price_stages.py` | `period_prices` on Apple's fiscal 2020: a quarter ending on a Saturday closes on Friday's bar; the split inside the fourth quarter on its last day's count; the quarter before on its own count and factors; the year; a quarter before the first filing on the calendar's estimate, a prior filing closing nothing; a period left out until a bar on or after its end; two listings; rows in any order; no calendar, no bars, no factors; the record's reads |
| `tests/filings/db/test_prices.py` | `periods` by quarters or years in order; `calendar` and `filings` leaving a shell's report and other forms out; `release_documents` taking a day's release over its deck and leaving IR and MD&A documents out |
| `tests/test_prices_endpoints.py` | `/periods` on each basis, volume on today's count, years with no quarter, 404 and 422, the content tag and 304; `/events` by date and kind with labels, fiscal places and an annual report's year, the window, the kinds asked (no filing or release read), no calendar, 404 and 422, the tag |

Built with phase 4 (all passing, no network):

| File | Holds |
| --- | --- |
| `tests/filings/market/test_price_ingest.py` | The probe: one listing per exchange asked when nothing is new; a new final day asking every listing of its exchange and none of another's; a listing behind, failed or never fetched asked anyway; a failed probe asking the rest; an exchange with nothing stored fetched whole; a halted probe holding its exchange back one run only, the next run asking the listing asked longest ago; a listing on another provider or with changed `price-splits.csv` rows fetched whole on a quiet run; the status's problems naming every priced ticker `core.tickers` lacks |
| `tests/filings/scripts/test_prices.py` | `--probe` with `--full` refused; each probe's line; a run that finds the lock held stopping with 0 under `--probe` and 1 otherwise |
| `tests/filings/db/test_prices.py` | `all_series`; one run at a time holding the lock, and the lock free again after |
| `tests/test_prices_endpoints.py` | `/admin/prices/status`: every priced listing in order, `behind_days`, a failed series' error, a missing one, the counts, the exchanges, the problems; an empty store |

Checked by hand on the live database (2026-12-26): the schedule's probe line run with cron's bare environment (`env -i`) found December 24's half-day bar and updated all 21 listings; the next probe made 2 requests and wrote nothing; with the lock held from `psql`, a probe stopped with 0 and a plain run with 1.

The two-listing test found a bug the live data could not: the stage joined bars sorted by listing to the periods, which an as-of join needs sorted by date, so a company with two priced listings (GOOGL and an opt-in GOOG) would have failed the whole `prices` group. Migration 0011 was run up, down to 0010 and up again on a scratch database.

The `EXPLAIN` check of the plan is not a test: on the test database's few rows Postgres scans whole tables whatever the index. The timings above were measured on the stored listings instead.

## 15. Verification, end to end

```bash
alembic upgrade head
make prices-ingest TICKERS=AAPL,NVDA,TSM          # backfill three; summary lists rows per listing
make prices-ingest TICKERS=AAPL,NVDA,TSM          # again: 0 rows written
psql "$DATABASE_URL" -c "SELECT close FROM raw.price_bars b JOIN core.tickers t ON t.id = b.ticker_id
  WHERE t.ticker = 'AAPL' AND trade_date = '2020-08-28'"   # 499.23
make prices-ingest                                 # all 21
make prices-ingest PROBE=1                         # one request per exchange; nothing written until a new day is final
make prices-verify TICKERS=AAPL,NVDA AGAINST=tiingo   # with the second provider (section 13): needs TIINGO_API_KEY; expects no differences
make refresh COMPANY_IDS=1 STAGES=prices && make diagnose COMPANY_IDS=1 FILES=20
make refresh-snapshot OUT=after && make refresh-compare BASE=before NEW=after   # existing tables equal
make run
curl 'localhost:8000/prices/?ticker=AAPL&range=all'            # monthly bars, split-adjusted
curl 'localhost:8000/prices/?ticker=AAPL&start=2020-08-24&end=2020-09-04&adjustment=none'  # 499.23 then 129.04
curl 'localhost:8000/prices/periods?ticker=AAPL&granularity=quarterly'     # FY2020 Q4: 112.28 on 2020-09-25
curl 'localhost:8000/prices/events?ticker=AAPL&start=2020-07-01&end=2020-12-31'   # release, 10-Q, dividend, split, release, 10-K
curl 'localhost:8000/admin/prices/status'                  # every series ok, behind_days 0
```

Then compare three charts by eye with the provider's own site (AAPL across its 2020 split, NVDA across its 2024 split, a `5y` and an `all`), and time `GET /prices?range=all` (target under 50 ms end to end locally).

## 16. Risks and what is left out

- **Yahoo is unofficial.** It can change or throttle without notice. Mitigations: the 0.5% guard, the weekly full comparison, and the yfinance fallback for access; the second provider, Tiingo, is a follow-up (section 13). Stored history is not lost when a provider is.
- **32-bit floats** limit Yahoo to about seven significant digits: exact to the cent below about 100,000 a share, which covers every listing here.
- **Dividend adjustment methods differ** between providers; the check of section 7 shows it. Yahoo's differs from ours only where a dividend and a split share an ex-date (ASML, TSM). As-traded bars and split factors do not depend on it.
- **Left out of version one:** intraday bars (a second table keyed by timestamp, same provider interface with an interval argument), benchmarks and indices (they have no company, so `core.tickers.company_id` would become nullable), valuation ratios, per-bar manual overrides, daily FX for foreign filers.
