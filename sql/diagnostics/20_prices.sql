-- Daily prices (docs/market-data.md): what make prices-ingest stored in
-- raw.price_series, raw.price_bars and raw.price_actions, and what the
-- prices refresh group derived from them. A listing is priced when it is
-- its company's first ticker in company-ids.csv or a price-listings.csv
-- row adds it; the bars are as traded, on each day's own share count.

\echo '--- Companies with filings and no priced listing ---'
-- The next make prices-ingest prices a company's first ticker by itself,
-- so a row here is a company added since the last run, a first ticker the
-- provider does not know (the run logged it as failed and stored nothing),
-- or one a price-listings.csv row turned off.
SELECT c.id AS company_id,
       c.name,
       string_agg(t.ticker, ', ' ORDER BY t.id) AS tickers
FROM core.companies c
JOIN core.tickers t ON t.company_id = c.id
WHERE EXISTS (SELECT 1 FROM core.filings f WHERE f.company_id = c.id AND NOT f.is_shell)
  AND NOT EXISTS (
      SELECT 1 FROM raw.price_series s
      JOIN core.tickers p ON p.id = s.ticker_id
      WHERE p.company_id = c.id
  )
GROUP BY c.id, c.name
ORDER BY c.id;

\echo '--- Series whose last run failed or was refused ---'
-- failed: the provider answered with an error, or not at all; the bars
-- stored before stay. conflict: a stored final bar would have moved by more
-- than 0.5%, so the provider's prices and its split list disagree, and
-- nothing was written. Read error, then make prices-ingest TICKERS=<ticker>
-- (FORCE=1 accepts the provider's history after checking it).
SELECT t.company_id,
       t.ticker,
       s.source,
       s.status,
       s.error,
       s.last_bar_date,
       s.fetched_at,
       s.checked_at
FROM raw.price_series s
JOIN core.tickers t ON t.id = s.ticker_id
WHERE s.status <> 'ok'
ORDER BY t.company_id, t.ticker;

\echo '--- Series behind the other listings of their exchange ---'
-- A listing whose last bar is more than 3 days older than the newest bar of
-- its exchange, or that no run has checked for 3 days: the scheduled run
-- stopped, or the provider stopped serving it (a delisting, a new symbol).
WITH newest AS (
    SELECT t.exchange, max(s.last_bar_date) AS last_bar_date
    FROM raw.price_series s
    JOIN core.tickers t ON t.id = s.ticker_id
    GROUP BY t.exchange
)
SELECT t.company_id,
       t.ticker,
       t.exchange,
       s.last_bar_date,
       n.last_bar_date AS exchange_last_bar_date,
       n.last_bar_date - s.last_bar_date AS days_behind,
       s.checked_at
FROM raw.price_series s
JOIN core.tickers t ON t.id = s.ticker_id
JOIN newest n ON n.exchange = t.exchange
WHERE n.last_bar_date - s.last_bar_date > 3
   OR s.checked_at < now() - interval '3 days'
ORDER BY t.company_id, t.ticker;

\echo '--- Trading days a listing lacks that most listings of its exchange have ---'
-- Inside the listing's own span, a day on which more than half of the
-- exchange's other listings that traded then have a bar. A provider gap,
-- which a FULL=1 run fills where the provider has the day since. A trading
-- halt shows here too.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py): its filter outside the query
    -- never reaches a materialized CTE. NULL under plain psql: every company.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
listings AS (
    SELECT s.ticker_id, t.company_id, t.ticker, t.exchange,
           s.first_bar_date, s.last_bar_date
    FROM raw.price_series s
    JOIN core.tickers t ON t.id = s.ticker_id
),
days AS MATERIALIZED (
    SELECT l.exchange, b.trade_date, count(*) AS listings
    FROM raw.price_bars b
    JOIN listings l ON l.ticker_id = b.ticker_id
    GROUP BY l.exchange, b.trade_date
),
open AS (
    -- The exchange's listings whose span covers the day.
    SELECT d.exchange, d.trade_date, d.listings, count(l.ticker_id) AS trading
    FROM days d
    JOIN listings l ON l.exchange = d.exchange
     AND d.trade_date BETWEEN l.first_bar_date AND l.last_bar_date
    GROUP BY d.exchange, d.trade_date, d.listings
),
missing AS (
    SELECT l.company_id, l.ticker, o.trade_date
    FROM listings l
    CROSS JOIN scope
    JOIN open o ON o.exchange = l.exchange
     AND o.trade_date BETWEEN l.first_bar_date AND l.last_bar_date
    WHERE (scope.companies IS NULL OR l.company_id = ANY(scope.companies))
      AND o.trading > 2
      AND o.listings * 2 > o.trading - 1
      AND NOT EXISTS (
          SELECT 1 FROM raw.price_bars b
          WHERE b.ticker_id = l.ticker_id AND b.trade_date = o.trade_date
      )
)
SELECT company_id,
       ticker,
       count(*) AS days_missing,
       min(trade_date) AS first_missing,
       max(trade_date) AS last_missing,
       (array_agg(trade_date ORDER BY trade_date))[1:10] AS first_ten
FROM missing
GROUP BY company_id, ticker
ORDER BY company_id, ticker;

\echo '--- Closes that move more than 40% in a day on the same share count ---'
-- The as-traded close against the bar before, with every split listed
-- after that bar and up to this one taken out (a 4-for-1 split quarters the
-- close and is no move; the provider can date a split on a day with no bar,
-- NVIDIA's of September 2001 on the 12th, when the market was closed). What
-- is left is a move that happened, or a split of 2-for-1 or more that the
-- provider neither lists nor applies to its prices, which reads as a fall
-- to its ratio (a rise, for a reverse split). These six are moves that
-- happened: Apple on 2000-09-29, Netflix on 2004-10-15 and 2013-01-24,
-- NVIDIA on 2000-03-07, AMD on 2016-04-22, and SoFi on 2021-01-07, its
-- merger's announcement (see the shell section). A split the provider
-- applies without listing leaves no move, since its prices are smooth
-- across it; the next section shows it, against the filings.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py): its filter outside the query
    -- never reaches a materialized CTE. NULL under plain psql: every company.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
moves AS (
    SELECT t.company_id,
           t.ticker,
           b.ticker_id,
           b.trade_date,
           lag(b.trade_date) OVER w AS previous_date,
           lag(b.close) OVER w AS previous_close,
           b.close
    FROM raw.price_bars b
    JOIN core.tickers t ON t.id = b.ticker_id, scope
    WHERE scope.companies IS NULL OR t.company_id = ANY(scope.companies)
    WINDOW w AS (PARTITION BY b.ticker_id ORDER BY b.trade_date)
),
adjusted AS (
    SELECT m.*,
           m.close * coalesce(
               (SELECT exp(sum(ln(a.new_shares / a.old_shares)))
                FROM raw.price_actions a
                WHERE a.ticker_id = m.ticker_id AND a.kind = 'split'
                  AND a.ex_date > m.previous_date AND a.ex_date <= m.trade_date),
               1
           ) / m.previous_close - 1 AS move
    FROM moves m
    WHERE m.previous_close IS NOT NULL
)
SELECT company_id,
       ticker,
       previous_date,
       trade_date,
       previous_close,
       close,
       round(move * 100, 1) AS move_pct
FROM adjusted
WHERE abs(move) > 0.4
ORDER BY company_id, ticker, trade_date;

\echo '--- Splits the price provider and derived.stock_splits disagree on ---'
-- Each is a source of its own: the provider's split list (and
-- price-splits.csv), and the splits the filings and releases show. From the
-- company's first period end its filings report on, where the filings
-- should show every split. A split matches one of the same ratio in the
-- other source whose window (after_date, by_date] holds its date, or that
-- sits within 30 days of it. A row is one of:
--   provider only: a spin-off the provider lists as a split, by the value
--     it took out of the share (S&P Global's Mobility in 2026, 1057:1000),
--     which adjusts the prices rightly; a price-splits.csv row (origin
--     override) for a split the provider applied without listing it, which
--     the filings never reprinted (ASML's 77-for-100 consolidation of 2012,
--     a capital repayment); or a split the filings missed;
--   filings only: a split the provider does not list. Its prices before it
--     are then wrong as traded, unless the provider applied it unlisted:
--     compare a close before it with the day's print, and record it in
--     price-splits.csv;
--   both, at two ratios: one split the provider adjusts by its price and
--     the filings count by its shares (Alphabet's 2014 Class C dividend,
--     2:1 in the filings, 1998:1000 for GOOGL, whose two classes traded
--     apart that day).
WITH firsts AS (
    SELECT company_id, min(fiscal_period_end) AS first_period_end
    FROM core.filings
    WHERE NOT is_shell
    GROUP BY company_id
),
provider AS (
    SELECT t.company_id, t.ticker, a.ex_date, a.new_shares, a.old_shares, a.origin
    FROM raw.price_actions a
    JOIN core.tickers t ON t.id = a.ticker_id
    JOIN firsts f ON f.company_id = t.company_id
    WHERE a.kind = 'split' AND a.ex_date > f.first_period_end
),
filed AS (
    SELECT s.*
    FROM derived.stock_splits s
    JOIN firsts f ON f.company_id = s.company_id
    WHERE s.is_applied AND s.effective_date > f.first_period_end
      AND EXISTS (
          SELECT 1 FROM raw.price_series p
          JOIN core.tickers t ON t.id = p.ticker_id
          WHERE t.company_id = s.company_id
      )
)
SELECT p.company_id,
       'provider only' AS side,
       p.ex_date AS split_date,
       p.new_shares::text || ':' || p.old_shares::text AS ratio,
       p.ticker,
       p.origin,
       NULL::text AS sources
FROM provider p
WHERE NOT EXISTS (
    SELECT 1 FROM filed s
    WHERE s.company_id = p.company_id
      AND s.new_shares * p.old_shares = s.old_shares * p.new_shares
      AND ((p.ex_date > s.after_date AND p.ex_date <= s.by_date)
           OR abs(p.ex_date - s.effective_date) <= 30)
)
UNION ALL
SELECT s.company_id,
       'filings only',
       s.effective_date,
       s.new_shares || ':' || s.old_shares,
       NULL,
       NULL,
       s.sources
FROM filed s
WHERE NOT EXISTS (
    SELECT 1 FROM provider p
    WHERE p.company_id = s.company_id
      AND s.new_shares * p.old_shares = s.old_shares * p.new_shares
      AND ((p.ex_date > s.after_date AND p.ex_date <= s.by_date)
           OR abs(p.ex_date - s.effective_date) <= 30)
)
ORDER BY 1, 3;

\echo '--- Prices in a period the company filed as a shell ---'
-- A SPAC trades under its own name until the merger, and the provider
-- serves those bars under the operating company's ticker: SoFi's SOFI
-- history starts on 2021-01-04 with IPOE's closes, though SoFi began trading
-- as SOFI on 2021-06-01. The filings skip the shell's reports, and these
-- bars stay, so the fiscal quarters that hold them are the SPAC's price.
WITH shells AS (
    SELECT company_id, max(fiscal_period_end) AS shell_through
    FROM core.filings
    WHERE is_shell
    GROUP BY company_id
)
SELECT t.company_id,
       t.ticker,
       sh.shell_through,
       s.first_bar_date,
       (SELECT count(*) FROM raw.price_bars b
        WHERE b.ticker_id = s.ticker_id AND b.trade_date <= sh.shell_through) AS bars,
       (SELECT string_agg(p.fiscal_year || CASE WHEN p.fiscal_quarter = 0 THEN ''
                                                ELSE ' Q' || p.fiscal_quarter END,
                          ', ' ORDER BY p.fiscal_year, p.fiscal_quarter)
        FROM derived.period_prices p
        WHERE p.ticker_id = s.ticker_id AND p.period_start <= sh.shell_through) AS periods
FROM raw.price_series s
JOIN core.tickers t ON t.id = s.ticker_id
JOIN shells sh ON sh.company_id = t.company_id
WHERE s.first_bar_date <= sh.shell_through
ORDER BY t.company_id, t.ticker;

\echo '--- Trading days a listing in another currency has no exchange rate for ---'
-- A listing that trades in another currency than its company's statements
-- (TSMC's and ASML's US listings) has each close converted by the USD rates
-- make prices-ingest stores daily (docs/ratios.md, section 5): the latest
-- on or before the day, within 14 days. A day none reaches has no daily
-- ratio and no period close. Rows are the years since the currency's first
-- rate that hold such days, and a currency with no rate at all
-- (first_rate null): a source that failed, which the run logged, or a
-- currency H.10 and the ECB do not publish. Expected: none.
WITH foreign_listing AS (
    SELECT DISTINCT t.company_id,
           t.id AS ticker_id,
           t.ticker,
           upper(coalesce(s.currency, 'USD')) AS listed,
           i.currency AS reported
    FROM raw.price_series s
    JOIN core.tickers t ON t.id = s.ticker_id
    JOIN derived.ratio_inputs i ON i.company_id = t.company_id
    WHERE i.currency IS NOT NULL
      AND i.input NOT IN ('price', 'market_cap', 'dividends_per_share')
      AND i.currency <> upper(coalesce(s.currency, 'USD'))
),
needed AS (
    SELECT DISTINCT f.company_id, f.ticker_id, f.ticker, c.currency
    FROM foreign_listing f
    CROSS JOIN LATERAL (VALUES (f.reported), (f.listed)) AS c(currency)
    WHERE c.currency <> 'USD'
),
first_rate AS (
    SELECT currency, min(rate_date) AS first_day
    FROM core.usd_exchange_rates
    GROUP BY currency
)
SELECT n.company_id,
       n.ticker,
       n.currency,
       r.first_day AS first_rate,
       extract(year FROM b.trade_date)::int AS year,
       count(*) AS bars,
       count(*) FILTER (WHERE x.rate_date IS NULL) AS bars_without_rate,
       min(b.trade_date) FILTER (WHERE x.rate_date IS NULL) AS first_day_without
FROM needed n
LEFT JOIN first_rate r ON r.currency = n.currency
JOIN raw.price_bars b
  ON b.ticker_id = n.ticker_id
 AND (r.first_day IS NULL OR b.trade_date >= r.first_day)
LEFT JOIN LATERAL (
    SELECT x.rate_date FROM core.usd_exchange_rates x
    WHERE x.currency = n.currency AND x.rate_date <= b.trade_date
      AND x.rate_date >= b.trade_date - 14
    ORDER BY x.rate_date DESC LIMIT 1
) x ON true
GROUP BY n.company_id, n.ticker, n.currency, r.first_day,
         extract(year FROM b.trade_date)
HAVING count(*) FILTER (WHERE x.rate_date IS NULL) > 0
ORDER BY n.company_id, n.ticker, n.currency, year;
