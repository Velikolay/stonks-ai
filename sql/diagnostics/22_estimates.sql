-- Analyst consensus estimates (docs/estimates.md): what make
-- estimates-ingest stored in raw.estimate_series, raw.estimate_snapshots and
-- raw.estimate_reports, and how the estimates refresh group placed it on the
-- company's fiscal periods in derived.consensus_estimates, set each
-- quarter's consensus against its actual in derived.estimate_surprises,
-- and kept what the forward ratios divide by in derived.forward_bases. A
-- consensus cannot be fetched
-- again for a past day, so a listing that stops being asked loses days for
-- good: the first two sections are the ones to clear at once.
--
-- Another site's archived pages (origin other_site, section 10) are stored
-- under a series of their own per site, source ('stockanalysis', 'marketwatch', 'barrons')
-- (site_archive.SITES). No daily run asks those, so the sections on the
-- provider's runs and its last day leave them out.

\echo '--- Priced listings with no estimates series ---'
-- make estimates-ingest asks for every listing make prices-ingest prices,
-- so a row here is a listing priced since the last estimates run, or one
-- the provider has never answered for (the run logged it as failed and
-- stored no series).
SELECT t.company_id,
       t.ticker,
       p.source AS price_source,
       p.first_bar_date,
       p.last_bar_date
FROM raw.price_series p
JOIN core.tickers t ON t.id = p.ticker_id
WHERE NOT EXISTS (
    SELECT 1 FROM raw.estimate_series e WHERE e.ticker_id = p.ticker_id
)
ORDER BY t.company_id, t.ticker;

\echo '--- Series whose last run failed, or that no run checked for 3 days ---'
-- failed: the provider answered with an error or with nothing; the days
-- stored before stay, and every day it keeps failing is lost. A series no
-- run checked for 3 days means the scheduled run stopped: read
-- logs/estimates.log and GET /admin/estimates/status.
SELECT t.company_id,
       t.ticker,
       s.source,
       s.symbol,
       s.status,
       s.error,
       s.last_as_of,
       s.fetched_at,
       s.checked_at
FROM raw.estimate_series s
JOIN core.tickers t ON t.id = s.ticker_id
WHERE (s.status <> 'ok' OR s.checked_at < now() - interval '3 days')
  AND s.source NOT IN ('stockanalysis', 'marketwatch', 'barrons')
ORDER BY t.company_id, t.ticker;

\echo '--- Provider dates no fiscal period takes ---'
-- A snapshot's period end as the provider dates it (a month end) that no
-- quarter or year of the company's calendar ends within 31 days of, so the
-- refresh left it out (placement.py, section 9 of docs/estimates.md). The
-- company's fiscal calendar moved (a new year end), or the provider dates
-- the period on another calendar. Run make refresh STAGES=estimates first:
-- a snapshot stored since the last refresh shows here too. A snapshot
-- dated before its listing's first trading day is another issuer's under
-- the same ticker (Vivendi Universal's V, 2003-2006, before Visa listed),
-- which the refresh leaves out by design, and is not listed.
SELECT t.company_id,
       t.ticker,
       r.source,
       r.metric,
       r.period,
       r.period_end AS provider_period_end,
       count(*) AS snapshots,
       min(r.as_of) AS first_as_of,
       max(r.seen_through) AS last_seen
FROM raw.estimate_snapshots r
JOIN core.tickers t ON t.id = r.ticker_id
WHERE r.period <> 'long_term'
  AND NOT EXISTS (
      SELECT 1 FROM derived.consensus_estimates c WHERE c.snapshot_id = r.id
  )
  AND NOT EXISTS (
      SELECT 1 FROM raw.price_series s
      WHERE s.ticker_id = r.ticker_id
      GROUP BY s.ticker_id
      HAVING r.as_of < min(s.first_bar_date)
  )
  -- the same day's snapshot of the same provider date from an origin that
  -- ranks first was placed instead: a duplicate, not a date left out
  AND NOT EXISTS (
      SELECT 1 FROM derived.consensus_estimates c
      WHERE c.ticker_id = r.ticker_id
        AND c.source = r.source
        AND c.metric = r.metric
        AND c.period = r.period
        AND c.provider_period_end = r.period_end
        AND c.as_of = r.as_of
  )
  -- a trend point on a day a provider row of the same provider date
  -- covers (an archived page's trend point, a day an archived page's own
  -- row covers too), which the refresh leaves out as the merge does (a
  -- restore merges a backup beside what a fresh ingest wrote)
  AND NOT (
      r.origin IN ('trend', 'archive_trend')
      AND EXISTS (
          SELECT 1 FROM raw.estimate_snapshots p
          WHERE p.ticker_id = r.ticker_id
            AND p.source = r.source
            AND p.metric = r.metric
            AND p.period = r.period
            AND p.period_end = r.period_end
            AND (p.origin = 'provider'
                 OR (r.origin = 'archive_trend' AND p.origin = 'archive'))
            AND r.as_of BETWEEN p.as_of AND p.seen_through
      )
  )
  -- an archived page's trend point dated on or after its period's
  -- results, which the refresh leaves out: the period placed, its
  -- results day known from its other rows
  AND NOT (
      r.origin = 'archive_trend'
      AND EXISTS (
          SELECT 1 FROM derived.consensus_estimates c
          WHERE c.ticker_id = r.ticker_id
            AND c.source = r.source
            AND c.metric = r.metric
            AND c.period = r.period
            AND c.provider_period_end = r.period_end
            AND c.reported_on <= r.as_of
      )
  )
GROUP BY t.company_id, t.ticker, r.source, r.metric, r.period, r.period_end
ORDER BY t.company_id, t.ticker, r.metric, r.period, r.period_end;

\echo '--- Listings whose last day lacks the next quarter or the next two years ---'
-- On the series' last day, read as GET /estimates/ reads it: the latest
-- snapshot of each period, seen within 120 days, whose results were not
-- out yet. A listing should have at least one quarter and two fiscal years
-- ahead for EPS and for revenue. A row here is a provider that serves
-- fewer periods for the company (a recent listing, few analysts), a stale
-- period the provider has not rolled (its results are out), or a placement
-- that put two provider dates on one period.
WITH latest AS (
    SELECT DISTINCT ON (c.ticker_id, c.metric, c.period, c.fiscal_year, c.fiscal_quarter)
           c.company_id, c.ticker_id, c.metric, c.period, c.fiscal_year,
           c.fiscal_quarter, s.last_as_of
    FROM derived.consensus_estimates c
    JOIN raw.estimate_series s
      ON s.ticker_id = c.ticker_id AND s.source = c.source
    WHERE c.period IN ('quarter', 'year')
      AND c.metric IN ('eps', 'revenue')
      AND s.source NOT IN ('stockanalysis', 'marketwatch', 'barrons')
      AND c.as_of <= s.last_as_of
      AND c.seen_through >= s.last_as_of - 120
      AND (c.reported_on IS NULL OR c.reported_on > s.last_as_of)
    ORDER BY c.ticker_id, c.metric, c.period, c.fiscal_year, c.fiscal_quarter,
             c.as_of DESC, c.snapshot_id DESC
),
listings AS (
    SELECT t.company_id, s.ticker_id, t.ticker, s.last_as_of, m.metric
    FROM raw.estimate_series s
    JOIN core.tickers t ON t.id = s.ticker_id
    CROSS JOIN (VALUES ('eps'), ('revenue')) AS m(metric)
    WHERE s.last_as_of IS NOT NULL
      AND s.source NOT IN ('stockanalysis', 'marketwatch', 'barrons')
)
SELECT l.company_id,
       l.ticker,
       l.metric,
       l.last_as_of,
       count(*) FILTER (WHERE a.period = 'quarter') AS quarters_ahead,
       count(*) FILTER (WHERE a.period = 'year') AS years_ahead,
       string_agg(
           a.fiscal_year || CASE WHEN a.period = 'quarter' THEN ' Q' || a.fiscal_quarter ELSE '' END,
           ', ' ORDER BY a.fiscal_year, a.fiscal_quarter
       ) AS periods
FROM listings l
LEFT JOIN latest a ON a.ticker_id = l.ticker_id AND a.metric = l.metric
GROUP BY l.company_id, l.ticker, l.metric, l.last_as_of
HAVING count(*) FILTER (WHERE a.period = 'quarter') < 1
    OR count(*) FILTER (WHERE a.period = 'year') < 2
ORDER BY l.company_id, l.ticker, l.metric;

\echo '--- Consensus that moves more than 25% from one snapshot to the next ---'
-- One period's mean against its snapshot before, both on today's share
-- count, where no quarter of the company was reported in the 10 days
-- before (a release moves estimates on its own). Per-share figures that
-- move by less than 5 cents are left out. A split's ratio here means the
-- refresh put the switch to the new count on the wrong day
-- (placement.switch_day); another jump is a period the provider re-dated,
-- or a revision worth reading in the payload. Only snapshots at most 14
-- days apart are compared: an archived page months after the one before
-- (section 10 of docs/estimates.md) is no jump.
WITH ordered AS (
    SELECT c.company_id, c.ticker_id, c.source, c.metric, c.period,
           c.fiscal_year, c.fiscal_quarter, c.as_of, c.origin, c.mean,
           c.split_factor,
           lag(c.mean) OVER w AS previous_mean,
           lag(c.as_of) OVER w AS previous_as_of,
           lag(c.origin) OVER w AS previous_origin
    FROM derived.consensus_estimates c
    WINDOW w AS (
        PARTITION BY c.ticker_id, c.source, c.metric, c.period,
                     c.fiscal_year, c.fiscal_quarter
        ORDER BY c.as_of, c.snapshot_id
    )
),
releases AS (
    SELECT DISTINCT ticker_id, reported_on
    FROM derived.consensus_estimates
    WHERE period = 'quarter' AND reported_on IS NOT NULL
    UNION
    SELECT DISTINCT ticker_id, reported_on
    FROM derived.estimate_surprises
    WHERE reported_on IS NOT NULL
)
SELECT o.company_id,
       t.ticker,
       o.metric,
       o.period,
       o.fiscal_year,
       o.fiscal_quarter,
       o.previous_as_of,
       o.previous_mean,
       o.previous_origin,
       o.as_of,
       o.mean,
       o.origin,
       round((o.mean / o.previous_mean - 1) * 100, 1) AS change_pct,
       o.split_factor
FROM ordered o
JOIN core.tickers t ON t.id = o.ticker_id
WHERE o.previous_mean IS NOT NULL
  AND o.previous_mean <> 0
  AND o.as_of - o.previous_as_of <= 14
  AND abs(o.mean - o.previous_mean) > 0.25 * greatest(abs(o.mean), abs(o.previous_mean))
  AND (o.metric <> 'eps' OR abs(o.mean - o.previous_mean) >= 0.05)
  AND NOT EXISTS (
      SELECT 1 FROM releases r
      WHERE r.ticker_id = o.ticker_id
        AND r.reported_on > o.as_of - 10
        AND r.reported_on <= o.as_of
  )
ORDER BY o.company_id, t.ticker, o.metric, o.period, o.fiscal_year,
         o.fiscal_quarter, o.as_of;

\echo '--- Quarters whose actual follows neither EPS series of the company ---'
-- The provider's actual (the street's figure) against the company's diluted
-- EPS as first printed, GAAP and non-GAAP, all on today's share count
-- (surprises.py): where the company prints both and the actual is neither,
-- within their rounding. A one-off the street adjusts that the company's
-- non-GAAP figure keeps (or the reverse), a KPI EPS read wrong, or a split
-- the provider applied on another day than it lists. A split the record
-- left on the old count is read as such where most of its quarters follow
-- the company's EPS once divided by its ratio (record_switches); a run of
-- quarters ending at a split, each off by its ratio, is one it missed
-- (fewer than three quarters to read it by). Quarters where the
-- company prints only one series are in the next section, as unknown.
SELECT s.company_id,
       t.ticker,
       s.fiscal_year,
       s.fiscal_quarter,
       s.reported_on,
       s.origin,
       s.actual,
       s.estimate,
       s.eps_diluted,
       s.non_gaap_eps_diluted,
       s.split_factor,
       s.currency
FROM derived.estimate_surprises s
JOIN core.tickers t ON t.id = s.ticker_id
WHERE s.basis = 'unknown'
  AND s.eps_diluted IS NOT NULL
  AND s.non_gaap_eps_diluted IS NOT NULL
ORDER BY s.company_id, t.ticker, s.fiscal_year, s.fiscal_quarter;

\echo '--- The basis of the provider actuals, by company ---'
-- How many quarters' actuals follow the company's GAAP diluted EPS, its
-- non-GAAP one, neither (unknown), or could not be compared (no KPI EPS in
-- the actual's currency). Not a defect: it says which EPS a forward P/E on
-- this company's consensus stands beside (docs/estimates.md, section 10).
SELECT s.company_id,
       t.ticker,
       coalesce(s.basis, 'not compared') AS basis,
       count(*) AS quarters,
       min(s.fiscal_year) AS first_year,
       max(s.fiscal_year) AS last_year
FROM derived.estimate_surprises s
JOIN core.tickers t ON t.id = s.ticker_id
GROUP BY s.company_id, t.ticker, coalesce(s.basis, 'not compared')
ORDER BY s.company_id, t.ticker, basis;

\echo '--- Archived pages read as nothing, by year ---'
-- make estimates-ingest BACKFILL=1 keeps the text of every archived copy of
-- the provider's page it fetched; one that gave no consensus is stored as
-- archive_unread, so its week is not fetched again. A year whose copies
-- mostly read as nothing is a layout yahoo_archive.py does not read (or a
-- consent page the archive captured): open one by its URL. A copy from
-- before the listing's first trading day is another issuer's page, or none
-- (Visa's V in 2006 and 2007), which the refresh never reads, and is left
-- out.
SELECT t.company_id,
       t.ticker,
       extract(year FROM p.observed_on)::int AS year,
       count(*) FILTER (WHERE p.kind = 'archive_unread') AS unread,
       count(*) FILTER (WHERE p.kind = 'archive') AS read,
       min(p.url) FILTER (WHERE p.kind = 'archive_unread') AS first_unread_url
FROM raw.estimate_payloads p
JOIN core.tickers t ON t.id = p.ticker_id
WHERE p.kind IN ('archive', 'archive_unread')
  AND NOT EXISTS (
      SELECT 1 FROM raw.price_series s
      WHERE s.ticker_id = p.ticker_id
      GROUP BY s.ticker_id
      HAVING p.observed_on < min(s.first_bar_date)
  )
GROUP BY t.company_id, t.ticker, extract(year FROM p.observed_on)
HAVING count(*) FILTER (WHERE p.kind = 'archive_unread') > 0
ORDER BY t.company_id, t.ticker, year;

\echo '--- Archived figures in another currency than the live ones ---'
-- The currency an archived page printed against the one the live responses
-- give the same metric. TSMC's archived revenue is in US dollars and its
-- live revenue in New Taiwan dollars: both are as the provider gave them,
-- and nothing that divides by a consensus may set one beside the other
-- without converting (section 10). Pages before about 2010 print no
-- currency, so their rows have none; they are left out here, since every
-- listing has them.
WITH live AS (
    SELECT ticker_id, source, metric,
           mode() WITHIN GROUP (ORDER BY currency) AS currency
    FROM raw.estimate_snapshots
    WHERE origin = 'provider' AND currency IS NOT NULL
    GROUP BY ticker_id, source, metric
)
SELECT t.company_id,
       t.ticker,
       a.metric,
       a.currency AS archived_currency,
       l.currency AS live_currency,
       count(*) AS snapshots,
       min(a.as_of) AS first_as_of,
       max(a.as_of) AS last_as_of
FROM raw.estimate_snapshots a
JOIN live l ON l.ticker_id = a.ticker_id AND l.source = a.source
           AND l.metric = a.metric
JOIN core.tickers t ON t.id = a.ticker_id
WHERE a.origin IN ('archive', 'archive_trend')
  AND a.currency IS NOT NULL
  AND a.currency <> l.currency
GROUP BY t.company_id, t.ticker, a.metric, a.currency, l.currency
ORDER BY t.company_id, t.ticker, a.metric, a.currency;

\echo '--- Manual estimates off the provider consensus of their day ---'
-- A figure an agent read from a public page (config.manual_estimates, the
-- source-consensus-estimates skill) for a period the provider's own rows
-- cover on the same day: the page's anchors, which the refresh leaves out
-- beside the provider's figure. Off by more than 5% for EPS or 3% for
-- revenue, or in another currency, the page is on another basis, fiscal
-- year or currency than the provider, and every far year read from it with
-- the same day is suspect: delete those rows from the company's
-- manual-estimates.csv (docs/estimates.md, section 11).
WITH covering AS (
    SELECT DISTINCT ON (m.id)
           m.id, t.id AS ticker_id, c.mean / c.split_factor::numeric AS provider_mean,
           c.currency AS provider_currency, c.origin AS provider_origin
    FROM config.manual_estimates m
    JOIN core.tickers t ON t.company_id = m.company_id AND upper(t.ticker) = upper(m.ticker)
    JOIN derived.consensus_estimates c
      ON c.ticker_id = t.id AND c.metric = m.metric
     AND c.fiscal_year = m.fiscal_year AND c.fiscal_quarter = m.fiscal_quarter
     AND c.origin <> 'manual'
     AND m.as_of BETWEEN c.as_of AND c.seen_through
    WHERE m.metric IN ('eps', 'revenue')
    ORDER BY m.id,
             CASE c.origin WHEN 'provider' THEN 0 WHEN 'trend' THEN 1
                           WHEN 'history' THEN 2 WHEN 'archive' THEN 3
                           ELSE 4 END,
             c.as_of DESC
)
SELECT m.company_id,
       m.ticker,
       m.id,
       m.as_of,
       m.source,
       m.metric,
       m.fiscal_year,
       m.fiscal_quarter,
       m.mean,
       m.currency,
       round(v.provider_mean, 4) AS provider_mean,
       v.provider_currency,
       v.provider_origin,
       round(100 * (m.mean / v.provider_mean - 1), 2) AS off_pct
FROM config.manual_estimates m
JOIN covering v ON v.id = m.id
WHERE v.provider_mean <> 0
  AND (abs(m.mean / v.provider_mean - 1)
         > CASE m.metric WHEN 'eps' THEN 0.05 ELSE 0.03 END
       OR m.currency IS DISTINCT FROM v.provider_currency)
ORDER BY m.company_id, m.ticker, m.as_of, m.metric, m.fiscal_year, m.fiscal_quarter;

\echo '--- Other sites off the provider consensus of their day ---'
-- Another site's archived page (origin other_site) set against the
-- provider's figure of the same period known that day: its latest snapshot
-- from the 14 days before, the provider's own pages or their trend
-- (origins provider, trend, archive, archive_trend). A site's figures are
-- read only on days no provider figure is known (section 10), so this is
-- measured where both exist, 2024 to the listing's first live day. Each
-- site reads its own panel of analysts: on the copies measured (section
-- 10) a site's figure sat within 5% (EPS) or 3% (revenue) of the
-- provider's 81% to 89% of the time, a median 0.6% to 2% apart, and a
-- listing's share within falls where its consensus moves fast (Tesla's,
-- AMD's) or its EPS is a few cents. A row here is a listing and site whose
-- median is past that tolerance on five pairs or more: a site on another
-- basis for the company (GAAP for adjusted, a year on an ADS, another
-- currency), or an EPS of a few cents (SoFi's). Read its pages before its
-- figures fill a gap.
WITH site AS (
    SELECT c.company_id, c.ticker_id, c.source, c.metric, c.period,
           c.fiscal_year, c.fiscal_quarter, c.as_of, c.mean
    FROM derived.consensus_estimates c
    WHERE c.origin = 'other_site'
      AND c.metric IN ('eps', 'revenue')
      AND c.period = 'year'
      AND c.mean IS NOT NULL
),
pairs AS (
    SELECT s.company_id, s.ticker_id, s.source, s.metric, s.mean AS site_mean,
           (SELECT p.mean
              FROM derived.consensus_estimates p
             WHERE p.ticker_id = s.ticker_id
               AND p.metric = s.metric
               AND p.period = s.period
               AND p.fiscal_year = s.fiscal_year
               AND p.fiscal_quarter IS NOT DISTINCT FROM s.fiscal_quarter
               AND p.origin IN ('provider', 'trend', 'archive', 'archive_trend')
               AND p.as_of BETWEEN s.as_of - 14 AND s.as_of
               AND p.mean IS NOT NULL
             ORDER BY p.as_of DESC, p.snapshot_id DESC
             LIMIT 1) AS provider_mean
    FROM site s
),
measured AS (
    SELECT company_id, ticker_id, source, metric,
           abs(site_mean - provider_mean) / nullif(abs(provider_mean), 0) AS off
    FROM pairs
    WHERE provider_mean IS NOT NULL
)
SELECT t.company_id,
       t.ticker,
       m.source,
       m.metric,
       count(*) AS pairs,
       round(100 * percentile_cont(0.5) WITHIN GROUP (ORDER BY m.off)::numeric, 1)
           AS median_off_pct,
       round(100.0 * count(*) FILTER (
           WHERE m.off <= CASE WHEN m.metric = 'eps' THEN 0.05 ELSE 0.03 END
       ) / count(*), 1) AS within_pct
FROM measured m
JOIN core.tickers t ON t.id = m.ticker_id
GROUP BY t.company_id, t.ticker, m.source, m.metric
HAVING count(*) >= 5
   AND percentile_cont(0.5) WITHIN GROUP (ORDER BY m.off)
       > CASE WHEN m.metric = 'eps' THEN 0.05 ELSE 0.03 END
ORDER BY t.company_id, t.ticker, m.source, m.metric;

\echo '--- Listings the agent should source (make estimates-due) ---'
-- The provider serves two fiscal years; years past them and a long-term
-- growth rate come from the source-consensus-estimates skill, read from
-- public pages into the company's manual-estimates.csv. A listing is due
-- when no page was ever read for it, when its latest page was read before
-- the company's last results (the provider's day for its latest actual,
-- else the company's latest 10-Q, 10-K or 20-F) or more than 100 days ago, or when the provider has failed for it for 3 days
-- (the agent then records Yahoo's own page). provider_years are the fiscal
-- years the provider's consensus names on the series' last day, far_years
-- those the pages add past them. A listing no free page covers stays here;
-- the skill's sources.md says which, and reading it again after each
-- release (rows that record what the pages print) clears it.
WITH series AS (
    SELECT t.company_id, s.ticker_id, t.ticker, s.status, s.last_as_of
    FROM raw.estimate_series s
    JOIN core.tickers t ON t.id = s.ticker_id
    WHERE s.source NOT IN ('stockanalysis', 'marketwatch', 'barrons')
),
provider_years AS (
    SELECT c.ticker_id,
           string_agg(DISTINCT c.fiscal_year::text, ', ') AS years,
           max(c.fiscal_year) AS last_year
    FROM derived.consensus_estimates c
    JOIN series s ON s.ticker_id = c.ticker_id
    WHERE c.origin NOT IN ('manual', 'other_site')
      AND c.period = 'year'
      AND c.metric = 'eps'
      AND c.as_of <= s.last_as_of
      AND c.seen_through >= s.last_as_of - 120
      AND (c.reported_on IS NULL OR c.reported_on > s.last_as_of)
    GROUP BY c.ticker_id
),
released AS (
    -- The provider's own day for its latest actual, else the company's
    -- latest periodic report.
    SELECT s.ticker_id,
           coalesce(
               (SELECT max(a.reported_on) FROM raw.estimate_actuals a
                 WHERE a.ticker_id = s.ticker_id AND a.reported_on <= current_date),
               (SELECT max(f.filing_date) FROM core.filings f
                 WHERE f.company_id = s.company_id AND NOT f.is_shell
                   AND f.form_type ~ '^(10-Q|10-K|20-F|40-F)')
           ) AS last_release
    FROM series s
),
read AS (
    SELECT s.ticker_id,
           max(m.as_of) AS last_read,
           string_agg(DISTINCT m.fiscal_year::text, ', ')
               FILTER (WHERE m.fiscal_quarter = 0 AND m.fiscal_year > p.last_year)
               AS far_years,
           bool_or(m.metric = 'eps_growth_long_term') AS has_rate
    FROM series s
    JOIN config.manual_estimates m
      ON m.company_id = s.company_id AND upper(m.ticker) = upper(s.ticker)
    LEFT JOIN provider_years p ON p.ticker_id = s.ticker_id
    GROUP BY s.ticker_id
),
due AS (
    SELECT s.company_id,
           s.ticker,
           concat_ws('; ',
               CASE WHEN r.last_read IS NULL THEN 'never read' END,
               CASE WHEN r.last_read < d.last_release
                    THEN 'read before the last results' END,
               CASE WHEN r.last_read < current_date - 100
                    THEN 'read over 100 days ago' END,
               CASE WHEN s.status = 'failed'
                     AND (s.last_as_of IS NULL OR s.last_as_of < current_date - 3)
                    THEN 'provider failing for 3 days' END
           ) AS reasons,
           p.years AS provider_years,
           r.far_years,
           coalesce(r.has_rate, false) AS has_long_term_rate,
           r.last_read,
           d.last_release,
           s.status AS provider_status,
           s.last_as_of AS provider_last_day
    FROM series s
    LEFT JOIN provider_years p ON p.ticker_id = s.ticker_id
    LEFT JOIN released d ON d.ticker_id = s.ticker_id
    LEFT JOIN read r ON r.ticker_id = s.ticker_id
)
SELECT *
FROM due
WHERE reasons <> ''
ORDER BY company_id, ticker;

\echo '--- Listings whose last bar has no forward P/E or PEG to divide by ---'
-- derived.forward_bases on each priced listing's last trading day: the
-- consensus the forward ratios divide its close by (docs/estimates.md,
-- section 12). A forward P/E needs the next fiscal year's EPS and, once
-- part of that year is behind, the year after's; PEG also a growth rate,
-- the far year's (an agent's reading) or the long-term one. A row here is
-- a listing the provider serves one year for (Broadcom's until it rolls),
-- no growth rate read (make estimates-due lists it), or a base gone stale
-- because the ingest stopped (the second section).
WITH last_bar AS (
    SELECT ticker_id, max(trade_date) AS trade_date
    FROM raw.price_bars GROUP BY ticker_id
)
SELECT t.company_id,
       t.ticker,
       l.trade_date AS last_bar,
       f.effective_date,
       f.fiscal_year AS fy1,
       f.as_of,
       f.eps_fy1,
       f.eps_fy2,
       f.far_year,
       f.eps_growth_far,
       f.eps_growth_long_term,
       f.revenue_fy1,
       f.revenue_fy2
FROM last_bar l
JOIN core.tickers t ON t.id = l.ticker_id
LEFT JOIN LATERAL (
    SELECT * FROM derived.forward_bases f
    WHERE f.ticker_id = l.ticker_id AND f.effective_date <= l.trade_date
    ORDER BY f.effective_date DESC LIMIT 1
) f ON true
WHERE f.eps_fy1 IS NULL OR f.eps_fy2 IS NULL
   OR coalesce(f.eps_growth_far, f.eps_growth_long_term) IS NULL
   OR f.revenue_fy1 IS NULL OR f.revenue_fy2 IS NULL
ORDER BY t.company_id, t.ticker;

\echo '--- Trading days with a forward base, by company and year ---'
-- The share of each year's trading days, from the listing's first forward
-- base, on which the forward ratios have something to divide by: the next
-- two years' EPS (forward P/E), with a growth rate (PEG), and the next two
-- years' revenue (forward P/S). A snapshot is read for 120 days after it
-- was last seen, so a year the Internet Archive kept few copies of the
-- provider's page for has gaps (2017, which it kept none of); none is
-- filled from later figures. Not a defect: read it for the years a forward
-- ratio can be charted on.
WITH days AS (
    SELECT t.company_id, t.ticker, b.ticker_id, b.trade_date
    FROM raw.price_bars b
    JOIN core.tickers t ON t.id = b.ticker_id
    JOIN (SELECT ticker_id, min(effective_date) AS first_base
          FROM derived.forward_bases GROUP BY ticker_id) s
      ON s.ticker_id = b.ticker_id AND b.trade_date >= s.first_base
)
SELECT d.company_id,
       d.ticker,
       extract(year FROM d.trade_date)::int AS year,
       count(*) AS trading_days,
       round(100.0 * count(*) FILTER (
           WHERE f.eps_fy1 IS NOT NULL AND f.eps_fy2 IS NOT NULL) / count(*), 1)
           AS pct_forward_pe,
       round(100.0 * count(*) FILTER (
           WHERE f.eps_fy1 IS NOT NULL AND f.eps_fy2 IS NOT NULL
             AND coalesce(f.eps_growth_far, f.eps_growth_long_term) IS NOT NULL)
           / count(*), 1) AS pct_peg,
       round(100.0 * count(*) FILTER (
           WHERE f.revenue_fy1 IS NOT NULL AND f.revenue_fy2 IS NOT NULL)
           / count(*), 1) AS pct_forward_ps,
       round(100.0 * count(*) FILTER (WHERE f.approximate) / count(*), 1)
           AS pct_approximate
FROM days d
LEFT JOIN LATERAL (
    SELECT * FROM derived.forward_bases f
    WHERE f.ticker_id = d.ticker_id AND f.effective_date <= d.trade_date
    ORDER BY f.effective_date DESC LIMIT 1
) f ON true
GROUP BY d.company_id, d.ticker, extract(year FROM d.trade_date)
ORDER BY d.company_id, d.ticker, year;

\echo '--- Coverage by company, origin and year ---'
-- Every listing's placed snapshots by the year of their first day: how many
-- periods they cover and on how many days a consensus was seen. provider
-- is a day the ingest asked for; trend the provider's own EPS means 7 to 90
-- days back, which seed a new series and heal a missed run; archive a copy
-- of the provider's page the Internet Archive kept, at most one a week;
-- manual a figure an agent read from a public page (section 11 of
-- docs/estimates.md), placed where none of the others covers its day.
-- Not a defect: read it for the years a forward ratio can be computed on.
SELECT c.company_id,
       t.ticker,
       c.origin,
       extract(year FROM c.as_of)::int AS year,
       count(*) AS snapshots,
       count(DISTINCT (c.metric, c.period, c.fiscal_year, c.fiscal_quarter)) AS periods,
       min(c.as_of) AS first_as_of,
       max(c.seen_through) AS last_seen,
       count(DISTINCT c.as_of) AS days_first_seen
FROM derived.consensus_estimates c
JOIN core.tickers t ON t.id = c.ticker_id
GROUP BY c.company_id, t.ticker, c.origin, extract(year FROM c.as_of)
ORDER BY c.company_id, t.ticker, c.origin, year;
