-- Analyst consensus estimates (docs/estimates.md): what make
-- estimates-ingest stored in raw.estimate_series and raw.estimate_snapshots,
-- and how the estimates refresh group placed it on the company's fiscal
-- periods in derived.consensus_estimates. A consensus cannot be fetched
-- again for a past day, so a listing that stops being asked loses days for
-- good: the first two sections are the ones to clear at once.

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
WHERE s.status <> 'ok'
   OR s.checked_at < now() - interval '3 days'
ORDER BY t.company_id, t.ticker;

\echo '--- Provider dates no fiscal period takes ---'
-- A snapshot's period end as the provider dates it (a month end) that no
-- quarter or year of the company's calendar ends within 31 days of, so the
-- refresh left it out (placement.py, section 9 of docs/estimates.md). The
-- company's fiscal calendar moved (a new year end), or the provider dates
-- the period on another calendar. Run make refresh STAGES=estimates first:
-- a snapshot stored since the last refresh shows here too.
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
  -- covers, which the refresh leaves out as the merge does (a restore
  -- merges a backup beside what a fresh ingest wrote)
  AND NOT (
      r.origin = 'trend'
      AND EXISTS (
          SELECT 1 FROM raw.estimate_snapshots p
          WHERE p.ticker_id = r.ticker_id
            AND p.source = r.source
            AND p.metric = r.metric
            AND p.period = r.period
            AND p.period_end = r.period_end
            AND p.origin = 'provider'
            AND r.as_of BETWEEN p.as_of AND p.seen_through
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
-- or a revision worth reading in the payload.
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

\echo '--- Coverage by company, origin and year ---'
-- Every listing's placed snapshots by the year of their first day: how many
-- periods they cover and on how many days a consensus was seen. provider
-- is a day the ingest asked for; trend the provider's own EPS means 7 to 90
-- days back, which seed a new series and heal a missed run. Not a defect:
-- read it for the years a forward ratio can be computed on.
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
