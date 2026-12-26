-- KPI completeness: what a reader of the KPI page sees as missing, before
-- they have to say so. 17 checks that what was read is right; this file
-- checks that everything printed was read. Each section is evidence that a
-- KPI's series is short (a late start, an early stop, a gap, a missing
-- segment, a missing year) or that the documents print what a series lacks.
--
-- A row is fixed (a mapping, a document, a manual fact, an extractor fix)
-- or explained by naming the documents that do not print the figure. An
-- explained series is recorded once, as a `gap` issue on its KPI, axis and
-- member with no period, dismissed with cause `not_a_defect` and the
-- documents in its resolution: every series section below then leaves that
-- series out. `00` lists open issues only, so read the reasons with
-- `GET /admin/issues/?ticker=<T>&status=dismissed&area=kpi`, and reopen an
-- issue to see its series here again. A KPI bounded by from_year and
-- to_year (Netflix's subscribers to 2011, its paid memberships from then)
-- is looked for in its own years only, in every section.
-- The KPIs of category input (the debt figures the notes tag, read from
-- the tagged facts for the ratios: docs/ratios.md) are on no KPI page and
-- are left out of every section; diagnostic 21 checks them as inputs.
-- Procedure: the fix-kpis skill, "Completeness pass".

\echo '--- KPI series short of their span ---'
-- One row per quarterly series that is short anywhere: quarters missing
-- inside it, quarters after its last one up to the end of its window,
-- quarters before its first one back to the window's start, and quarters
-- in the window the KPI has for the company or for a sibling segment (same
-- KPI and axis) where this series has none. A company series' window is
-- the company's: the earliest and latest quarter any company series holds.
-- A segment's is its own: the quarters any KPI holds for that member, so a
-- segment is not short of the years before it was reported (Microsoft's
-- fiscal 2016 segments beside releases back to 2003), and a later
-- presentation's segment is not short of an earlier one's quarters.
-- Walmart's comparable sales by segment started in FY2023 with releases
-- back to FY2003 and segment sales beside them, its non-GAAP operating
-- income stopped three quarters early, and its segment operating income
-- held 12 of 70 quarters beside a company series with all of them: all
-- three are rows here.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py): its filter outside the query
    -- never reaches a materialized CTE. NULL under plain psql: every company.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
q AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, source,
           fiscal_year * 4 + fiscal_quarter - 1 AS n
    FROM derived.quarterly_kpis, scope
    WHERE category <> 'input' AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
-- The company's latest KPI quarter, and the earliest: how far back its
-- documents give KPIs at all (Walmart's releases, to FY2003). Company
-- series only, so a segment series never stretches it; a company with
-- segment series alone takes theirs.
span AS (
    SELECT company_id,
           coalesce(MIN(n) FILTER (WHERE member = ''), MIN(n)) AS first_q,
           coalesce(MAX(n) FILTER (WHERE member = ''), MAX(n)) AS last_q
    FROM q GROUP BY company_id
),
-- A segment's own window: the quarters any KPI holds for its member.
member_span AS (
    SELECT company_id, axis, member, MIN(n) AS first_q, MAX(n) AS last_q
    FROM q WHERE member <> ''
    GROUP BY company_id, axis, member
),
windows AS MATERIALIZED (
    SELECT s.company_id, s.kpi, s.axis, s.member,
           coalesce(m.first_q, p.first_q) AS first_q,
           coalesce(m.last_q, p.last_q) AS last_q
    FROM (SELECT DISTINCT company_id, kpi, axis, member FROM q) s
    JOIN span p ON p.company_id = s.company_id
    LEFT JOIN member_span m
      ON m.company_id = s.company_id AND m.axis = s.axis AND m.member = s.member
),
series AS (
    SELECT company_id, kpi, axis, member,
           MIN(n) AS first_q, MAX(n) AS last_q, COUNT(*) AS quarters,
           string_agg(DISTINCT source, ',') AS sources
    FROM q
    GROUP BY company_id, kpi, axis, member
),
-- Quarters in its window another series of the same KPI has and this
-- one lacks.
elsewhere AS (
    SELECT s.company_id, s.kpi, s.axis, s.member,
           COUNT(DISTINCT o.n) FILTER (WHERE o.member = '') AS company_has,
           COUNT(DISTINCT o.n) FILTER (WHERE o.member <> '' AND o.axis = s.axis) AS segment_has
    FROM series s
    JOIN windows w
      ON w.company_id = s.company_id AND w.kpi = s.kpi
     AND w.axis = s.axis AND w.member = s.member
    JOIN q o
      ON o.company_id = s.company_id AND o.kpi = s.kpi
     AND NOT (o.axis = s.axis AND o.member = s.member)
     AND o.n BETWEEN w.first_q AND w.last_q
    WHERE NOT EXISTS (
        SELECT 1 FROM q x
        WHERE x.company_id = s.company_id AND x.kpi = s.kpi
          AND x.axis = s.axis AND x.member = s.member AND x.n = o.n
    )
    GROUP BY s.company_id, s.kpi, s.axis, s.member
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
),
-- The series' window clipped to the years the KPI stands for: the
-- company's definition, else the global one.
measured AS (
    SELECT
        s.company_id, s.kpi, s.axis, s.member, s.sources,
        s.first_q, s.last_q, s.quarters,
        s.last_q - s.first_q + 1 - s.quarters AS missing_inside,
        greatest(0, least(p.last_q, coalesce(b.to_year * 4 + 3, p.last_q)) - s.last_q)
            AS missing_after,
        greatest(0, s.first_q - greatest(p.first_q, coalesce(b.from_year * 4, p.first_q)))
            AS missing_before,
        coalesce(e.company_has, 0) AS company_has_not_this,
        coalesce(e.segment_has, 0) AS segment_has_not_this
    FROM series s
    JOIN windows p
      ON p.company_id = s.company_id AND p.kpi = s.kpi
     AND p.axis = s.axis AND p.member = s.member
    LEFT JOIN LATERAL (
        SELECT d.from_year, d.to_year
        FROM config.kpi_definitions d
        WHERE d.kpi = s.kpi AND d.company_id IN (0, s.company_id)
        ORDER BY d.company_id DESC
        LIMIT 1
    ) b ON true
    LEFT JOIN elsewhere e
      ON e.company_id = s.company_id AND e.kpi = s.kpi
     AND e.axis = s.axis AND e.member = s.member
    WHERE NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = s.company_id AND x.metric = s.kpi
          AND x.member = s.member AND x.axis IN ('', s.axis)
    )
)
SELECT
    company_id, kpi, axis, member, sources,
    first_q / 4 || ' Q' || (first_q % 4 + 1) AS first_quarter,
    last_q / 4 || ' Q' || (last_q % 4 + 1) AS last_quarter,
    quarters,
    missing_inside,
    missing_after,
    missing_before,
    company_has_not_this,
    segment_has_not_this
FROM measured
WHERE missing_inside > 0
   OR missing_after > 0
   OR missing_before >= 4
   OR company_has_not_this > 0
   OR segment_has_not_this > 0
ORDER BY company_id,
         missing_inside + missing_after + company_has_not_this + segment_has_not_this DESC,
         kpi, axis, member
LIMIT 200;

\echo '--- Splits that stop while the company series goes on ---'
-- A KPI's split whose every member stops a year or more before the
-- company's series of that KPI does. The series section measures a
-- segment against the quarters any KPI holds for its member, so a split
-- that ends whole leaves no member short of its own window. Tesla's
-- production and deliveries by model (Model 3/Y, Other Models) ended in Q2
-- 2019, read from the 2019 key metrics tables only, while the company
-- series ran on and its production and deliveries releases printed the
-- split every quarter to 2026. A split the company stopped printing is
-- explained like a series: a dismissed gap issue on the KPI and axis with
-- no member, or one on every member.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py). NULL under plain psql.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
q AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, fiscal_year * 4 + fiscal_quarter - 1 AS n
    FROM derived.quarterly_kpis, scope
    WHERE category <> 'input' AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
splits AS (
    SELECT company_id, kpi, axis,
           string_agg(DISTINCT member, '; ' ORDER BY member) AS members,
           COUNT(DISTINCT member) AS member_count,
           MAX(n) AS split_last
    FROM q WHERE member <> ''
    GROUP BY company_id, kpi, axis
),
company AS (
    SELECT company_id, kpi, MAX(n) AS company_last
    FROM q WHERE member = ''
    GROUP BY company_id, kpi
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
)
SELECT s.company_id, s.kpi, s.axis, s.members,
       s.split_last / 4 || ' Q' || (s.split_last % 4 + 1) AS split_last_quarter,
       c.company_last / 4 || ' Q' || (c.company_last % 4 + 1) AS company_last_quarter,
       c.company_last - s.split_last AS quarters_after
FROM splits s
JOIN company c ON c.company_id = s.company_id AND c.kpi = s.kpi
WHERE c.company_last - s.split_last >= 4
  AND NOT EXISTS (
      SELECT 1 FROM explained x
      WHERE x.company_id = s.company_id AND x.metric = s.kpi
        AND x.axis = s.axis AND x.member = ''
  )
  AND (
      SELECT COUNT(DISTINCT x.member) FROM explained x
      WHERE x.company_id = s.company_id AND x.metric = s.kpi
        AND x.axis IN ('', s.axis) AND x.member <> ''
        AND x.member = ANY(string_to_array(s.members, '; '))
  ) < s.member_count
ORDER BY s.company_id, quarters_after DESC, s.kpi, s.axis
LIMIT 200;

\echo '--- Table rows naming a KPI in periods it lacks ---'
-- Table cells nothing read whose row label the KPI's own quote_pattern
-- names, in fiscal quarters or years the company's series of that KPI
-- lacks: a table prints the KPI and nothing reads it. Walmart's MD&A prints
-- "Gross profit margin as a percentage of net sales" in 44 quarters
-- gross_margin lacks. The unit must fit the KPI's (percent cells for a
-- percent KPI, currency for usd). A cell is read when the KPI tables hold
-- it, and taken out when an `ignore` mapping matches it with every
-- condition (row, path, document type, column, column kind, period
-- bounds): a label one mapping reads in some tables or years is listed for
-- the others. A label for another measure that the words happen to fit
-- (Walmart's ROI "Adjusted operating income", which adds back depreciation
-- and rent) is explained by an `ignore` mapping. A three-month figure, a
-- balance (a stock KPI's only) or a column with no span stands for its quarter, and twelve
-- months closing a fiscal year for the year (checked against yearly_kpis),
-- whether the column prints a date or a fiscal label;
-- a trailing twelve months (Walmart's ROI numerator) or a year to date
-- stands for neither. Labels a table series of the same KPI reads are the
-- next section's, and a label a table series of another KPI reads (not its
-- non_gaap_ or organic_ twin) is that KPI's: Netflix's "Net additions" are
-- its total net additions, which the paid net additions' words name too,
-- and its "Paid net membership additions" the paid ones. A change column
-- on a KPI's own line ("Total revenues | Change") is listed for the line's
-- growth KPI (see definitions below). A series explained by a dismissed
-- gap issue is left out, as in the sections above.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py). NULL under plain psql.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
-- The words that put a column on another basis, once: constant currency,
-- the organic_ twin's, worded as the global organic_revenue_growth pattern
-- words it; adjusted or non-GAAP, the non_gaap_ twin's.
bases AS (
    SELECT '(organic|constant[- ]?(currency|dollars?)|currency[- ]neutral|excluding.{0,80}(currency|foreign exchange|exchange rates?)|f/?x[- ]neutral|foreign exchange (\(f/?x\) )?neutral|adjust(ed|ing) for (currency|foreign exchange|f/?x)|\yex[- ]?f/?x\y|\(cc\)|\ycc\y)'::text AS organic,
           '(adjusted|non-?gaap|non gaap)'::text AS adjusted
),
-- The fiscal quarter each day closes, as the KPI stage places a column
-- (FiscalCalendar in filings/fiscal_periods.py): a period end a 10-K, 10-Q
-- or 20-F of the company declared, within a week; else a whole number of
-- quarters before a year end, within 30 days, where the year ends before
-- the first annual report are the earliest one shifted by whole years, up
-- to twelve. So a 20-F filer's 6-K quarters (TSMC, ASML) and the releases
-- before the first XBRL filing (Walmart's, to FY2003) are placed too.
known AS (
    SELECT DISTINCT ON (company_id, fiscal_year, fiscal_quarter)
           company_id, fiscal_year, fiscal_quarter, fiscal_period_end AS period_end
    FROM core.filings, scope
    WHERE form_type IN ('10-K', '10-K/A', '10-Q', '10-Q/A', '20-F', '20-F/A')
      AND NOT is_shell
      AND fiscal_quarter BETWEEN 1 AND 4
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    ORDER BY company_id, fiscal_year, fiscal_quarter, fiscal_period_end, id
),
year_ends AS (
    SELECT company_id, fiscal_year, period_end FROM known WHERE fiscal_quarter = 4
    UNION
    SELECT e.company_id, e.fiscal_year - k, (e.period_end - make_interval(years => k))::date
    FROM (
        SELECT DISTINCT ON (company_id) company_id, fiscal_year, period_end
        FROM known WHERE fiscal_quarter = 4
        ORDER BY company_id, period_end
    ) e, generate_series(1, 12) AS k
),
-- A month's last day maps to the earlier month's last day, as in
-- _months_before: Walmart's January 31 year end closes October 31.
estimated AS (
    SELECT y.company_id, y.fiscal_year, q AS fiscal_quarter,
           CASE WHEN y.period_end + 1 = date_trunc('month', y.period_end + 1)::date
                THEN (date_trunc('month', y.period_end::timestamp
                                          - make_interval(months => 3 * (4 - q)))
                      + INTERVAL '1 month - 1 day')::date
                ELSE (y.period_end - make_interval(months => 3 * (4 - q)))::date
           END AS period_end
    FROM year_ends y, generate_series(1, 4) AS q
),
quarter_ends AS (
    SELECT company_id, fiscal_year * 4 + fiscal_quarter - 1 AS n, period_end, 7 AS days
    FROM known
    UNION ALL
    SELECT e.company_id, e.fiscal_year * 4 + e.fiscal_quarter - 1, e.period_end, 30
    FROM estimated e
    WHERE NOT EXISTS (
        SELECT 1 FROM known k
        WHERE k.company_id = e.company_id AND k.fiscal_year = e.fiscal_year
          AND k.fiscal_quarter = e.fiscal_quarter
    )
),
-- Every such day with its quarter, so a cell joins on its date, not on a
-- range; a declared period end wins over an estimate.
calendar AS MATERIALIZED (
    SELECT DISTINCT ON (company_id, day) company_id, day::date AS day, n
    FROM quarter_ends,
         generate_series(period_end - days, period_end + days, INTERVAL '1 day') AS day
    ORDER BY company_id, day, days, n
),
-- One row per label and document first, as in 17's unmapped labels.
printed AS (
    SELECT f.company_id, btrim(f.row_label) AS row_label, f.unit, f.document_id, f.column_kind
    FROM docs.document_cells f
    JOIN docs.source_documents d ON d.id = f.document_id, scope
    WHERE f.column_kind IN ('period', 'yoy')
      AND f.value IS NOT NULL
      AND d.document_type <> 'xbrl'
      AND length(f.row_label) BETWEEN 3 AND 120
      AND (scope.companies IS NULL OR f.company_id = ANY(scope.companies))
    GROUP BY 1, 2, 3, 4, 5
),
labels AS MATERIALIZED (
    SELECT company_id, row_label, unit, column_kind, COUNT(*) AS documents
    FROM printed
    GROUP BY company_id, row_label, unit, column_kind
    HAVING COUNT(*) >= 2
),
-- The company's definition, else the global one. Its words are its
-- quote_pattern, else the global row's (a company row may leave it blank
-- to keep a KPI out of the model's prompts), else its label without a
-- parenthesis, so a KPI with no pattern is still looked for.
catalog AS MATERIALIZED (
    SELECT DISTINCT ON (c.company_id, d.kpi)
           c.company_id, d.kpi, d.unit, d.category, d.aggregation, d.from_year, d.to_year,
           regexp_replace(
               regexp_replace(
                   coalesce(nullif(d.quote_pattern, ''), nullif(g.quote_pattern, ''),
                            regexp_replace(
                                regexp_replace(d.label, '\s*\(.*\)\s*$', ''),
                                '([.^$*+?()\[\]{}|\\])', '\\\1', 'g')),
                   '\\b', '\\y', 'g'),
               ',[0-9]{3,}\}', ',255}', 'g') AS words
    FROM (SELECT DISTINCT company_id FROM labels) c
    JOIN config.kpi_definitions d ON d.company_id IN (0, c.company_id)
    LEFT JOIN config.kpi_definitions g ON g.company_id = 0 AND g.kpi = d.kpi
    WHERE d.category <> 'input'
    ORDER BY c.company_id, d.kpi, d.company_id DESC
),
-- A change column ("% Change" beside the line, column kind yoy) on a
-- KPI's own line is its growth KPI's print: a growth key is its line's key
-- with _growth after it (revenue_growth, paid_clicks_growth), and organic_
-- before it on the constant-currency basis. Its line's words are the
-- line's KPI's, else the key's words, so a growth KPI whose line has no
-- KPI of its own is looked for too. Tesla's MD&A prints "Total revenues |
-- Change" every quarter; the label never says growth. The words must name
-- the whole label, but for "Total" and the like before it and a
-- parenthesis after: a change on "Cost of revenue", "Total automotive
-- revenues" or "As a percent of revenue" is no revenue growth.
definitions AS MATERIALIZED (
    SELECT company_id, kpi, unit, category, aggregation, from_year, to_year, words,
           'period' AS column_kind, NULL::boolean AS organic, NULL::text AS line
    FROM catalog
    UNION ALL
    SELECT g.company_id, g.kpi, g.unit, g.category, g.aggregation, g.from_year, g.to_year,
           '^\W*((total|net|consolidated|gaap|reported)\s+)*(' || coalesce(b.words, replace(k.line, '_', ' ')) || ')(\s*\([^)]*\))?\W*$',
           'yoy', g.kpi ~ '^organic_', k.line
    FROM catalog g
    CROSS JOIN LATERAL (SELECT regexp_replace(g.kpi, '^(organic_)?(.+)_growth$', '\2') AS line) k
    LEFT JOIN catalog b ON b.company_id = g.company_id AND b.kpi = k.line
    WHERE g.kpi ~ '_growth$' AND g.unit = 'percent'
),
-- As in 17: patterns are Python's, \b is \y here, and each pattern is
-- compiled once against every label (OFFSET 0 keeps the lateral). A
-- quote_pattern may repeat up to 700 times (.{0,700}); Postgres allows
-- 255, and a label is at most 120 characters, so the bound is capped.
named AS MATERIALIZED (
    SELECT l.company_id, l.row_label, l.unit, l.column_kind, l.documents, d.kpi,
           d.category, d.aggregation, d.from_year, d.to_year, d.organic, d.line
    FROM definitions d
    CROSS JOIN LATERAL (
        SELECT l.*
        FROM labels l
        -- The CASE makes the company and kind match first: as two ANDed
        -- conditions the planner tested the pattern first, every KPI's
        -- against every company's labels (15 million matches, 107 s).
        WHERE CASE WHEN l.company_id = d.company_id AND l.column_kind = d.column_kind
                   THEN l.row_label ~* d.words ELSE false END
        OFFSET 0
    ) l
    -- An adjusted or non-GAAP row is the twin's, as an Adjusted or
    -- Non-GAAP column is in the KPI refresh: a GAAP KPI skips it.
    WHERE (d.category = 'non_gaap' OR l.row_label !~* '(adjusted|non-?gaap|non gaap)')
      AND CASE d.unit
              WHEN 'percent' THEN l.unit = 'percent'
              WHEN 'usd' THEN l.unit = 'currency'
              WHEN 'usd_per_share' THEN l.unit = 'per_share'
              ELSE l.unit NOT IN ('percent', 'currency', 'per_share')
          END
),
-- Every member a KPI print carries: a change column in a table named for
-- one, by its title or its title's or row path's last part (Microsoft's
-- fiscal 2005-2009 "Client" and "Server and Tools" tables, each with its
-- own "Revenue" row; its 10-Q segment results under a row path of the
-- segment), is that member's, not the company's.
members AS MATERIALIZED (
    SELECT DISTINCT company_id, member
    FROM derived.kpi_facts_normalized, scope
    WHERE category <> 'input' AND member <> ''
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
-- The line's own figures, to check a change column against: a company's
-- "Revenue | % Change" in a table named for a segment, or in a non-GAAP
-- column, is no growth of the company's revenue.
levels AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, 'quarter' AS slot,
           fiscal_year * 4 + fiscal_quarter - 1 AS n, value
    FROM derived.quarterly_kpis, scope
    WHERE category <> 'input' AND value IS NOT NULL AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    UNION ALL
    SELECT company_id, kpi, axis, member, 'year', fiscal_year * 4 + 3, value
    FROM derived.yearly_kpis, scope
    WHERE category <> 'input' AND value IS NOT NULL AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
-- The line's own growth where it has the year before, a year back being
-- four on the index: a window, not a self-join per cell.
growth AS MATERIALIZED (
    SELECT company_id, kpi, slot, n, (value / last_year - 1) * 100 AS rate
    FROM (
        SELECT company_id, kpi, slot, n, value,
               first_value(value) OVER (
                   PARTITION BY company_id, kpi, slot ORDER BY n
                   RANGE BETWEEN 4 PRECEDING AND 4 PRECEDING) AS last_year
        FROM levels
        WHERE axis = '' AND member = ''
    ) l
    WHERE last_year <> 0
),
-- What the KPI tables read, and the labels each table series reads.
read AS MATERIALIZED (
    SELECT k.company_id, k.kpi, k.source, k.document_cell_id
    FROM derived.kpi_facts_normalized k, scope
    WHERE k.category <> 'input' AND k.document_cell_id IS NOT NULL
      AND (scope.companies IS NULL OR k.company_id = ANY(scope.companies))
),
own AS MATERIALIZED (
    SELECT DISTINCT r.company_id, r.kpi, btrim(c.row_label) AS row_label,
           c.unit, c.column_kind,
           regexp_replace(r.kpi, '^(non_gaap_|organic_)', '') AS base
    FROM read r JOIN docs.document_cells c ON c.id = r.document_cell_id
    WHERE r.source = 'table'
),
candidates AS MATERIALIZED (
    SELECT n.* FROM named n
    WHERE (n.company_id, n.kpi, n.row_label) NOT IN (
        SELECT company_id, kpi, row_label FROM own
    )
      AND NOT EXISTS (
        SELECT 1 FROM own o
        WHERE o.company_id = n.company_id AND o.row_label = n.row_label
          AND o.unit = n.unit AND o.column_kind = n.column_kind
          AND o.base <> regexp_replace(n.kpi, '^(non_gaap_|organic_)', '')
    )
),
-- The cells to place, picked by label first: placing every cell of every
-- company before the label filter took minutes.
picked AS MATERIALIZED (
    SELECT f.*
    FROM docs.document_cells f
    WHERE f.column_kind IN ('period', 'yoy')
      AND f.value IS NOT NULL
      AND (f.company_id, btrim(f.row_label), f.unit, f.column_kind) IN
          (SELECT company_id, row_label, unit, column_kind FROM candidates)
      AND f.id NOT IN (SELECT document_cell_id FROM read)
),
cells AS MATERIALIZED (
    SELECT f.id, f.company_id, btrim(f.row_label) AS row_label, f.unit, f.value, p.n,
           d.url, d.document_type, f.column_kind, f.column_header, f.period_end,
           p.slot, f.row_path || ' > ' || coalesce(f.table_title, '') AS path,
           btrim(coalesce(f.table_title, '')) AS title,
           btrim(regexp_replace(coalesce(f.table_title, ''), '^.*>', '')) AS title_tail,
           btrim(regexp_replace(coalesce(f.row_path, ''), '^.*>', '')) AS path_tail,
           f.period_end IS NOT NULL AND coalesce(f.period_months, 0) = 0 AS balance
    FROM picked f
    JOIN docs.source_documents d ON d.id = f.document_id
    LEFT JOIN calendar c ON c.company_id = f.company_id AND c.day = f.period_end
    -- A column is placed by its date, else by its fiscal label ("Q3 2025",
    -- "FY 2025"), as the KPI stage does (filings/kpis/stages/calendar.py):
    -- TSMC's releases head their columns "4Q25" and print no date.
    CROSS JOIN LATERAL (
        SELECT
            CASE WHEN f.period_end IS NOT NULL THEN c.n
                 WHEN f.fiscal_label ~ '^Q[1-4] [0-9]{4}$'
                 THEN substr(f.fiscal_label, 4)::int * 4 + substr(f.fiscal_label, 2, 1)::int - 1
                 WHEN f.fiscal_label ~ '^FY [0-9]{4}$'
                 THEN substr(f.fiscal_label, 4)::int * 4 + 3
            END AS n,
            CASE WHEN f.period_end IS NOT NULL THEN
                      CASE WHEN coalesce(f.period_months, 0) IN (0, 3) THEN 'quarter'
                           WHEN f.period_months = 12 AND c.n % 4 = 3 THEN 'year' END
                 WHEN f.fiscal_label ~ '^Q[1-4] [0-9]{4}$'
                  AND coalesce(f.period_months, 3) IN (0, 3) THEN 'quarter'
                 WHEN f.fiscal_label ~ '^FY [0-9]{4}$'
                  AND coalesce(f.period_months, 12) = 12 THEN 'year'
            END AS slot
    ) p
    WHERE f.column_kind IN ('period', 'yoy')
      AND f.value IS NOT NULL
      AND d.document_type <> 'xbrl'
      AND p.n IS NOT NULL AND p.slot IS NOT NULL
      -- A period that had not ended at publication is a forecast.
      AND (f.period_end IS NULL OR f.period_end <= d.published_date)
      AND (f.company_id, btrim(f.row_label), f.unit, f.column_kind) IN
          (SELECT company_id, row_label, unit, column_kind FROM candidates)
      AND f.id NOT IN (SELECT document_cell_id FROM read)
),
ignored AS MATERIALIZED (
    SELECT DISTINCT c.id
    FROM cells c
    JOIN config.kpi_mappings m
      ON m.kpi = 'ignore' AND m.company_id IN (0, c.company_id)
     AND m.column_kind = c.column_kind
    WHERE c.row_label ~* ('^(' || regexp_replace(m.row_pattern, '\\b', '\\y', 'g') || ')$')
      AND (m.path_pattern IS NULL
           OR c.path ~* regexp_replace(m.path_pattern, '\\b', '\\y', 'g'))
      AND (m.document_type IS NULL OR m.document_type = c.document_type)
      AND (m.column_pattern IS NULL
           OR coalesce(c.column_header, '') ~* regexp_replace(m.column_pattern, '\\b', '\\y', 'g'))
      AND (m.from_period IS NULL OR c.period_end >= m.from_period)
      AND (m.to_period IS NULL OR c.period_end <= m.to_period)
),
-- A change column off its line's growth, by more than a point or 3%.
contradicted AS MATERIALIZED (
    SELECT c.id, g.kpi
    FROM cells c
    JOIN growth g ON g.company_id = c.company_id AND g.slot = c.slot AND g.n = c.n
    WHERE c.column_kind = 'yoy'
      AND abs(g.rate - c.value) > greatest(1, 0.03 * abs(g.rate))
),
-- The quarters and years each company series holds, once; a year sits on
-- its fourth quarter's index.
held AS MATERIALIZED (
    SELECT company_id, kpi, 'quarter' AS slot, fiscal_year * 4 + fiscal_quarter - 1 AS n
    FROM derived.quarterly_kpis, scope
    WHERE category <> 'input' AND member = '' AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    UNION ALL
    SELECT company_id, kpi, 'year', fiscal_year * 4 + 3
    FROM derived.yearly_kpis, scope
    WHERE category <> 'input' AND member = '' AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
)
SELECT
    n.company_id,
    n.kpi,
    n.row_label,
    n.documents,
    COUNT(DISTINCT c.n) FILTER (WHERE c.slot = 'quarter') AS quarters_lacked,
    COUNT(DISTINCT c.n) FILTER (WHERE c.slot = 'year') AS years_lacked,
    MIN(c.n) / 4 || ' Q' || (MIN(c.n) % 4 + 1) AS first_lacking,
    MAX(c.n) / 4 || ' Q' || (MAX(c.n) % 4 + 1) AS last_lacking,
    MIN(c.path) AS sample_path,
    MAX(c.url) AS sample_url
FROM candidates n
JOIN cells c
  ON c.company_id = n.company_id AND c.row_label = n.row_label AND c.unit = n.unit
 AND c.column_kind = n.column_kind
-- NOT IN on a materialized set is one hashed lookup; the planner, which
-- reckons a handful of cells here, ran NOT EXISTS as a nested loop.
WHERE (n.company_id, n.kpi, c.slot, c.n) NOT IN (SELECT company_id, kpi, slot, n FROM held)
  AND c.id NOT IN (SELECT id FROM ignored)
  -- A column that says adjusted or non-GAAP is the twin's, as in the KPI
  -- refresh: a GAAP KPI skips it.
  AND (n.category = 'non_gaap' OR coalesce(c.column_header, '') !~* (SELECT adjusted FROM bases))
  -- A change column's basis is in its header ("% Change (Constant
  -- Currency)"): it is the organic twin's, and only its.
  AND (n.organic IS NULL
       OR (coalesce(c.column_header, '') ~* (SELECT organic FROM bases)) = n.organic)
  -- A change column in a table named for a member is the member's.
  AND (c.column_kind <> 'yoy'
       OR ((c.company_id, c.title) NOT IN (SELECT company_id, member FROM members)
           AND (c.company_id, c.title_tail) NOT IN (SELECT company_id, member FROM members)
           AND (c.company_id, c.path_tail) NOT IN (SELECT company_id, member FROM members)))
  -- And it agrees with the line's own growth where the line has both
  -- years; a constant-currency rate need not.
  AND (c.column_kind <> 'yoy' OR n.organic
       OR (c.id, n.line) NOT IN (SELECT id, kpi FROM contradicted))
  -- A dated column with no span is a balance, which only a stock KPI
  -- reads, as in the KPI refresh: unearned revenue is no revenue.
  AND (n.aggregation = 'stock' OR NOT c.balance)
  AND c.n / 4 BETWEEN coalesce(n.from_year, 0) AND coalesce(n.to_year, 9999)
  -- The company's series, explained as not printed.
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = n.company_id AND x.metric = n.kpi
          AND x.member = '' AND x.axis = ''
    )
GROUP BY n.company_id, n.kpi, n.row_label, n.documents
ORDER BY n.company_id, COUNT(DISTINCT (c.slot, c.n)) DESC, n.kpi
LIMIT 200;

\echo '--- Cells under a series label left unread in periods it lacks ---'
-- A series read from tables takes its values from some row labels. The
-- same label elsewhere (another table, another column, another document
-- type) whose cells nothing read, in a quarter the series lacks, is
-- usually the same KPI under a path_pattern or column_pattern that left it
-- out: Walmart's comparable sales in the FY2016-2022 "Segment results"
-- tables, named only in their corner cell; its segment operating expenses
-- and gross profit beside the consolidated rows; the segment columns of its
-- adjusted operating income reconciliation. A cell whose value the KPI
-- already holds for that quarter, under any member, is a copy and is left
-- out, and so is a cell an `ignore` mapping matches with every condition;
-- a cell stands for a quarter or a year as in the section above. The label
-- is not the member: read the path to see whose cell it is. A label that
-- does not name the KPI (a segment's name, "Y/Y % Growth") is read from
-- its table, so its cell is listed only in a table whose title or path
-- names the KPI, or under a path (sections and title) the series reads
-- that label under: the Mobility row of Uber's take rates is no revenue
-- growth, nor the "Y/Y % Growth" of the ARPU block in Netflix's regional
-- breakdown, whose revenue block the series reads. A label a series reads
-- in change columns is looked for in change columns only, on the series'
-- basis, and a growth KPI's label is named by its line's words. A segment
-- series takes no cell whose path names another member of its axis and
-- not its own: Netflix's 2011 10-Qs print "Net additions" under
-- "International streaming only" beside "Domestic streaming only", and
-- the International cells were listed for Domestic Streaming.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py). NULL under plain psql.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
-- The words that put a column on another basis, once: constant currency,
-- the organic_ twin's, worded as the global organic_revenue_growth pattern
-- words it; adjusted or non-GAAP, the non_gaap_ twin's.
bases AS (
    SELECT '(organic|constant[- ]?(currency|dollars?)|currency[- ]neutral|excluding.{0,80}(currency|foreign exchange|exchange rates?)|f/?x[- ]neutral|foreign exchange (\(f/?x\) )?neutral|adjust(ed|ing) for (currency|foreign exchange|f/?x)|\yex[- ]?f/?x\y|\(cc\)|\ycc\y)'::text AS organic,
           '(adjusted|non-?gaap|non gaap)'::text AS adjusted
),
-- The fiscal quarter each day closes, as the KPI stage places a column
-- (FiscalCalendar in filings/fiscal_periods.py): a period end a 10-K, 10-Q
-- or 20-F of the company declared, within a week; else a whole number of
-- quarters before a year end, within 30 days, where the year ends before
-- the first annual report are the earliest one shifted by whole years, up
-- to twelve. So a 20-F filer's 6-K quarters (TSMC, ASML) and the releases
-- before the first XBRL filing (Walmart's, to FY2003) are placed too.
known AS (
    SELECT DISTINCT ON (company_id, fiscal_year, fiscal_quarter)
           company_id, fiscal_year, fiscal_quarter, fiscal_period_end AS period_end
    FROM core.filings, scope
    WHERE form_type IN ('10-K', '10-K/A', '10-Q', '10-Q/A', '20-F', '20-F/A')
      AND NOT is_shell
      AND fiscal_quarter BETWEEN 1 AND 4
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    ORDER BY company_id, fiscal_year, fiscal_quarter, fiscal_period_end, id
),
year_ends AS (
    SELECT company_id, fiscal_year, period_end FROM known WHERE fiscal_quarter = 4
    UNION
    SELECT e.company_id, e.fiscal_year - k, (e.period_end - make_interval(years => k))::date
    FROM (
        SELECT DISTINCT ON (company_id) company_id, fiscal_year, period_end
        FROM known WHERE fiscal_quarter = 4
        ORDER BY company_id, period_end
    ) e, generate_series(1, 12) AS k
),
-- A month's last day maps to the earlier month's last day, as in
-- _months_before: Walmart's January 31 year end closes October 31.
estimated AS (
    SELECT y.company_id, y.fiscal_year, q AS fiscal_quarter,
           CASE WHEN y.period_end + 1 = date_trunc('month', y.period_end + 1)::date
                THEN (date_trunc('month', y.period_end::timestamp
                                          - make_interval(months => 3 * (4 - q)))
                      + INTERVAL '1 month - 1 day')::date
                ELSE (y.period_end - make_interval(months => 3 * (4 - q)))::date
           END AS period_end
    FROM year_ends y, generate_series(1, 4) AS q
),
quarter_ends AS (
    SELECT company_id, fiscal_year * 4 + fiscal_quarter - 1 AS n, period_end, 7 AS days
    FROM known
    UNION ALL
    SELECT e.company_id, e.fiscal_year * 4 + e.fiscal_quarter - 1, e.period_end, 30
    FROM estimated e
    WHERE NOT EXISTS (
        SELECT 1 FROM known k
        WHERE k.company_id = e.company_id AND k.fiscal_year = e.fiscal_year
          AND k.fiscal_quarter = e.fiscal_quarter
    )
),
-- Every such day with its quarter, so a cell joins on its date, not on a
-- range; a declared period end wins over an estimate.
calendar AS MATERIALIZED (
    SELECT DISTINCT ON (company_id, day) company_id, day::date AS day, n
    FROM quarter_ends,
         generate_series(period_end - days, period_end + days, INTERVAL '1 day') AS day
    ORDER BY company_id, day, days, n
),
-- Every member a KPI print carries: a change column in a table named for
-- one, by its title or its title's or row path's last part (Microsoft's
-- fiscal 2005-2009 "Client" and "Server and Tools" tables, each with its
-- own "Revenue" row; its 10-Q segment results under a row path of the
-- segment), is that member's, not the company's.
members AS MATERIALIZED (
    SELECT DISTINCT company_id, member
    FROM derived.kpi_facts_normalized, scope
    WHERE category <> 'input' AND member <> ''
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
-- The line's own figures, to check a change column against: a company's
-- "Revenue | % Change" in a table named for a segment, or in a non-GAAP
-- column, is no growth of the company's revenue.
levels AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, 'quarter' AS slot,
           fiscal_year * 4 + fiscal_quarter - 1 AS n, value
    FROM derived.quarterly_kpis, scope
    WHERE category <> 'input' AND value IS NOT NULL AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    UNION ALL
    SELECT company_id, kpi, axis, member, 'year', fiscal_year * 4 + 3, value
    FROM derived.yearly_kpis, scope
    WHERE category <> 'input' AND value IS NOT NULL AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
read AS MATERIALIZED (
    SELECT k.company_id, k.kpi, k.axis, k.member, k.source, k.document_cell_id
    FROM derived.kpi_facts_normalized k, scope
    WHERE k.category <> 'input' AND k.document_cell_id IS NOT NULL
      AND (scope.companies IS NULL OR k.company_id = ANY(scope.companies))
),
own_cells AS MATERIALIZED (
    SELECT DISTINCT r.company_id, r.kpi, r.axis, r.member,
           btrim(c.row_label) AS row_label, c.unit, c.column_kind,
           c.row_path || ' > ' || coalesce(c.table_title, '') AS path
    FROM read r
    JOIN docs.document_cells c ON c.id = r.document_cell_id
    WHERE r.source = 'table'
),
-- The KPI's words as in the sections above: its quote_pattern, else the
-- global row's, else its label.
own AS MATERIALIZED (
    SELECT o.company_id, o.kpi, o.axis, o.member, o.row_label, o.unit, o.column_kind,
           b.category, b.aggregation, b.from_year, b.to_year, b.words,
           regexp_replace(o.kpi, '^(organic_)?(.+)_growth$', '\2') AS line,
           -- A growth KPI read from change columns is named by its line's
           -- words, as in the section above.
           CASE WHEN o.column_kind = 'yoy' AND o.kpi ~ '_growth$'
                THEN o.row_label ~* ('^\W*((total|net|consolidated|gaap|reported)\s+)*(' || coalesce(
                         l.words,
                         replace(regexp_replace(o.kpi, '^(organic_)?(.+)_growth$', '\2'), '_', ' '))
                         || ')(\s*\([^)]*\))?\W*$')
                ELSE o.row_label ~* b.words
           END AS label_names_kpi
    FROM (SELECT DISTINCT company_id, kpi, axis, member, row_label, unit, column_kind
          FROM own_cells) o
    LEFT JOIN LATERAL (
        SELECT d.category, d.aggregation, d.from_year, d.to_year,
               regexp_replace(
                   regexp_replace(
                       coalesce(nullif(d.quote_pattern, ''), nullif(g.quote_pattern, ''),
                                regexp_replace(
                                    regexp_replace(d.label, '\s*\(.*\)\s*$', ''),
                                    '([.^$*+?()\[\]{}|\\])', '\\\1', 'g')),
                       '\\b', '\\y', 'g'),
                   ',[0-9]{3,}\}', ',255}', 'g') AS words
        FROM config.kpi_definitions d
        LEFT JOIN config.kpi_definitions g ON g.company_id = 0 AND g.kpi = d.kpi
        WHERE d.kpi = o.kpi AND d.company_id IN (0, o.company_id)
        ORDER BY d.company_id DESC
        LIMIT 1
    ) b ON true
    LEFT JOIN LATERAL (
        SELECT
               regexp_replace(
                   regexp_replace(
                       coalesce(nullif(d.quote_pattern, ''), nullif(g.quote_pattern, ''),
                                regexp_replace(
                                    regexp_replace(d.label, '\s*\(.*\)\s*$', ''),
                                    '([.^$*+?()\[\]{}|\\])', '\\\1', 'g')),
                       '\\b', '\\y', 'g'),
                   ',[0-9]{3,}\}', ',255}', 'g') AS words
        FROM config.kpi_definitions d
        LEFT JOIN config.kpi_definitions g ON g.company_id = 0 AND g.kpi = d.kpi
        WHERE d.kpi = regexp_replace(o.kpi, '^(organic_)?(.+)_growth$', '\2')
          AND d.company_id IN (0, o.company_id)
        ORDER BY d.company_id DESC
        LIMIT 1
    ) l ON o.kpi ~ '_growth$'
),
-- The cells to place, picked by label first: placing every cell of every
-- company before the label filter took minutes.
picked AS MATERIALIZED (
    SELECT f.*
    FROM docs.document_cells f
    WHERE f.column_kind IN ('period', 'yoy')
      AND f.value IS NOT NULL
      AND (f.company_id, btrim(f.row_label)) IN (SELECT company_id, row_label FROM own)
      AND f.id NOT IN (SELECT document_cell_id FROM read)
),
unread AS MATERIALIZED (
    SELECT f.id, f.company_id, btrim(f.row_label) AS row_label, f.unit, f.document_id,
           f.row_path || ' > ' || coalesce(f.table_title, '') AS path,
           btrim(coalesce(f.table_title, '')) AS title,
           btrim(regexp_replace(coalesce(f.table_title, ''), '^.*>', '')) AS title_tail,
           btrim(regexp_replace(coalesce(f.row_path, ''), '^.*>', '')) AS path_tail,
           f.column_header, f.column_kind, f.period_end, d.document_type, p.n, f.value,
           p.slot, f.value * coalesce(f.scale, 1) AS scaled, d.url,
           f.period_end IS NOT NULL AND coalesce(f.period_months, 0) = 0 AS balance
    FROM scope, picked f
    JOIN docs.source_documents d ON d.id = f.document_id
    LEFT JOIN calendar c ON c.company_id = f.company_id AND c.day = f.period_end
    -- A column is placed by its date, else by its fiscal label ("Q3 2025",
    -- "FY 2025"), as the KPI stage does (filings/kpis/stages/calendar.py):
    -- TSMC's releases head their columns "4Q25" and print no date.
    CROSS JOIN LATERAL (
        SELECT
            CASE WHEN f.period_end IS NOT NULL THEN c.n
                 WHEN f.fiscal_label ~ '^Q[1-4] [0-9]{4}$'
                 THEN substr(f.fiscal_label, 4)::int * 4 + substr(f.fiscal_label, 2, 1)::int - 1
                 WHEN f.fiscal_label ~ '^FY [0-9]{4}$'
                 THEN substr(f.fiscal_label, 4)::int * 4 + 3
            END AS n,
            CASE WHEN f.period_end IS NOT NULL THEN
                      CASE WHEN coalesce(f.period_months, 0) IN (0, 3) THEN 'quarter'
                           WHEN f.period_months = 12 AND c.n % 4 = 3 THEN 'year' END
                 WHEN f.fiscal_label ~ '^Q[1-4] [0-9]{4}$'
                  AND coalesce(f.period_months, 3) IN (0, 3) THEN 'quarter'
                 WHEN f.fiscal_label ~ '^FY [0-9]{4}$'
                  AND coalesce(f.period_months, 12) = 12 THEN 'year'
            END AS slot
    ) p
    WHERE f.column_kind IN ('period', 'yoy')
      AND f.value IS NOT NULL
      AND p.n IS NOT NULL AND p.slot IS NOT NULL
      AND (f.period_end IS NULL OR f.period_end <= d.published_date)
      AND (scope.companies IS NULL OR f.company_id = ANY(scope.companies))
),
ignored AS MATERIALIZED (
    SELECT DISTINCT u.id
    FROM unread u
    JOIN config.kpi_mappings m
      ON m.kpi = 'ignore' AND m.company_id IN (0, u.company_id)
     AND m.column_kind = u.column_kind
    WHERE u.row_label ~* ('^(' || regexp_replace(m.row_pattern, '\\b', '\\y', 'g') || ')$')
      AND (m.path_pattern IS NULL
           OR u.path ~* regexp_replace(m.path_pattern, '\\b', '\\y', 'g'))
      AND (m.document_type IS NULL OR m.document_type = u.document_type)
      AND (m.column_pattern IS NULL
           OR coalesce(u.column_header, '') ~* regexp_replace(m.column_pattern, '\\b', '\\y', 'g'))
      AND (m.from_period IS NULL OR u.period_end >= m.from_period)
      AND (m.to_period IS NULL OR u.period_end <= m.to_period)
),
held AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, value, 'quarter' AS slot,
           fiscal_year * 4 + fiscal_quarter - 1 AS n
    FROM derived.quarterly_kpis, scope
    WHERE category <> 'input' AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    UNION ALL
    SELECT company_id, kpi, axis, member, value, 'year', fiscal_year * 4 + 3
    FROM derived.yearly_kpis, scope
    WHERE category <> 'input' AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
-- The line's own growth where it has the year before, a year back being
-- four on the index: a window, not a self-join per cell.
growth AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, slot, n, (value / last_year - 1) * 100 AS rate
    FROM (
        SELECT company_id, kpi, axis, member, slot, n, value,
               first_value(value) OVER (
                   PARTITION BY company_id, kpi, axis, member, slot ORDER BY n
                   RANGE BETWEEN 4 PRECEDING AND 4 PRECEDING) AS last_year
        FROM levels
    ) l
    WHERE last_year <> 0
),
-- A change column off its line's growth, by more than a point or 3%, per
-- series of the line.
contradicted AS MATERIALIZED (
    SELECT u.id, g.kpi, g.axis, g.member
    FROM unread u
    JOIN growth g ON g.company_id = u.company_id AND g.slot = u.slot AND g.n = u.n
    WHERE u.column_kind = 'yoy'
      AND abs(g.rate - u.value) > greatest(1, 0.03 * abs(g.rate))
),
-- A cell whose value, within 0.5%, a series of some KPI holds in its slot,
-- on any member.
near AS MATERIALIZED (
    SELECT DISTINCT u.id, k.kpi
    FROM unread u
    JOIN held k ON k.company_id = u.company_id AND k.slot = u.slot AND k.n = u.n
    WHERE abs(k.value - u.scaled) <= 0.005 * abs(k.value)
       OR abs(k.value - u.value) <= 0.005 * abs(k.value)
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
),
-- Each member of an axis with its name as a pattern: whole words, any
-- case, the name's own characters escaped ("Sam's Club U.S.").
axis_members AS MATERIALIZED (
    SELECT DISTINCT company_id, axis, member,
           '(^|\W)' || regexp_replace(member, '([.^$*+?()\[\]{}|\\])', '\\\1', 'g')
               || '(\W|$)' AS pattern
    FROM derived.kpi_facts_normalized, scope
    WHERE category <> 'input' AND member <> ''
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
-- A cell under a path that names another member of a segment series'
-- axis and not its own is that member's.
elsewhere AS MATERIALIZED (
    SELECT DISTINCT u.id, m.company_id, m.axis, m.member
    FROM unread u
    JOIN axis_members m ON m.company_id = u.company_id
    WHERE u.path ~* m.pattern
)
SELECT
    o.company_id,
    o.kpi,
    o.axis,
    o.member,
    o.row_label,
    COUNT(DISTINCT u.n) FILTER (WHERE u.slot = 'quarter') AS quarters_lacked,
    COUNT(DISTINCT u.n) FILTER (WHERE u.slot = 'year') AS years_lacked,
    COUNT(DISTINCT u.document_id) AS documents,
    MIN(u.n) / 4 || ' Q' || (MIN(u.n) % 4 + 1) AS first_lacking,
    MAX(u.n) / 4 || ' Q' || (MAX(u.n) % 4 + 1) AS last_lacking,
    MIN(u.path) AS sample_path,
    MIN(u.column_header) AS sample_column,
    MAX(u.url) AS sample_url
FROM own o
JOIN unread u
  ON u.company_id = o.company_id AND u.row_label = o.row_label AND u.unit = o.unit
 AND u.column_kind = o.column_kind
WHERE u.id NOT IN (SELECT id FROM ignored)
  -- A column that says adjusted or non-GAAP is the twin's.
  AND (o.category = 'non_gaap' OR coalesce(u.column_header, '') !~* (SELECT adjusted FROM bases))
  -- A growth KPI's change column is on its basis, in no table named for
  -- another member, and agrees with its line's growth where the line has
  -- both years, as in the section above.
  AND (o.kpi !~ '_growth$' OR u.column_kind <> 'yoy'
       OR ((coalesce(u.column_header, '') ~* (SELECT organic FROM bases)) = (o.kpi ~ '^organic_')
           AND (o.member <> ''
                OR ((u.company_id, u.title) NOT IN (SELECT company_id, member FROM members)
                    AND (u.company_id, u.title_tail) NOT IN (SELECT company_id, member FROM members)
                    AND (u.company_id, u.path_tail) NOT IN (SELECT company_id, member FROM members)))
           AND (o.kpi ~ '^organic_'
                OR (u.id, o.line, o.axis, o.member) NOT IN (
                    SELECT id, kpi, axis, member FROM contradicted))))
  AND (o.aggregation = 'stock' OR NOT u.balance)
  AND u.n / 4 BETWEEN coalesce(o.from_year, 0) AND coalesce(o.to_year, 9999)
  AND (o.label_names_kpi
       OR u.path ~* o.words
       OR EXISTS (
            SELECT 1 FROM own_cells t
            WHERE t.company_id = o.company_id AND t.kpi = o.kpi AND t.axis = o.axis
              AND t.member = o.member AND t.row_label = o.row_label
              AND t.column_kind = u.column_kind AND t.path = u.path
       ))
  -- NOT IN on a materialized set is one hashed lookup per row. The planner
  -- reckons a handful of rows here where there are tens of thousands, and
  -- ran NOT EXISTS on held as a nested loop: a billion comparisons, from
  -- two minutes to half an hour a run.
  AND (o.company_id, o.kpi, o.axis, o.member, u.slot, u.n) NOT IN (
        SELECT company_id, kpi, axis, member, slot, n FROM held)
  AND (u.id, o.kpi) NOT IN (SELECT id, kpi FROM near)
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = o.company_id AND x.metric = o.kpi
          AND x.member = o.member AND x.axis IN ('', o.axis)
    )
  -- A cell elsewhere names no member of the axis, or names this one.
  -- Two hashed lookups: as NOT EXISTS for another member, the planner ran
  -- a scan of elsewhere's 188,000 rows per row, three minutes a run.
  AND (o.member = ''
       OR (u.id, o.company_id, o.axis, o.member) IN (
            SELECT id, company_id, axis, member FROM elsewhere)
       OR (u.id, o.company_id, o.axis) NOT IN (
            SELECT id, company_id, axis FROM elsewhere
            WHERE id IS NOT NULL AND company_id IS NOT NULL AND axis IS NOT NULL))
GROUP BY o.company_id, o.kpi, o.axis, o.member, o.row_label
ORDER BY o.company_id, COUNT(DISTINCT (u.slot, u.n)) DESC, o.kpi, o.axis, o.member
LIMIT 200;

\echo '--- Segment rows in tables naming a KPI in periods it lacks ---'
-- A segment table puts the measure in its title or section and the
-- segment in the row: Uber's "Revenue" table prints Mobility, Delivery and
-- Freight, Walmart's "Segment results" print each segment's comparable
-- sales. A row named exactly for a member the company's KPI tables carry
-- (any KPI, any axis), in a table whose title or section path the KPI's
-- words name, with cells nothing read in quarters or years that member's
-- series of the KPI lacks, is listed. The unit must fit the KPI's, an
-- `ignore` mapping that matches the cell takes it out, and a cell is
-- placed as in the sections above. A change column on a segment's row, in
-- a table the line's words name, is that segment's growth KPI's: Apple's
-- 10-Q "Net Sales by Operating Segment" prints each region's change. A
-- segment's other names (an older name, the label as filed) are not
-- members here: the KPI tables carry the statements' names.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py). NULL under plain psql.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
-- The words that put a column on another basis, once: constant currency,
-- the organic_ twin's, worded as the global organic_revenue_growth pattern
-- words it; adjusted or non-GAAP, the non_gaap_ twin's.
bases AS (
    SELECT '(organic|constant[- ]?(currency|dollars?)|currency[- ]neutral|excluding.{0,80}(currency|foreign exchange|exchange rates?)|f/?x[- ]neutral|foreign exchange (\(f/?x\) )?neutral|adjust(ed|ing) for (currency|foreign exchange|f/?x)|\yex[- ]?f/?x\y|\(cc\)|\ycc\y)'::text AS organic,
           '(adjusted|non-?gaap|non gaap)'::text AS adjusted
),
-- The fiscal quarter each day closes, as the KPI stage places a column
-- (FiscalCalendar in filings/fiscal_periods.py): a period end a 10-K, 10-Q
-- or 20-F of the company declared, within a week; else a whole number of
-- quarters before a year end, within 30 days, where the year ends before
-- the first annual report are the earliest one shifted by whole years, up
-- to twelve. So a 20-F filer's 6-K quarters (TSMC, ASML) and the releases
-- before the first XBRL filing (Walmart's, to FY2003) are placed too.
known AS (
    SELECT DISTINCT ON (company_id, fiscal_year, fiscal_quarter)
           company_id, fiscal_year, fiscal_quarter, fiscal_period_end AS period_end
    FROM core.filings, scope
    WHERE form_type IN ('10-K', '10-K/A', '10-Q', '10-Q/A', '20-F', '20-F/A')
      AND NOT is_shell
      AND fiscal_quarter BETWEEN 1 AND 4
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    ORDER BY company_id, fiscal_year, fiscal_quarter, fiscal_period_end, id
),
year_ends AS (
    SELECT company_id, fiscal_year, period_end FROM known WHERE fiscal_quarter = 4
    UNION
    SELECT e.company_id, e.fiscal_year - k, (e.period_end - make_interval(years => k))::date
    FROM (
        SELECT DISTINCT ON (company_id) company_id, fiscal_year, period_end
        FROM known WHERE fiscal_quarter = 4
        ORDER BY company_id, period_end
    ) e, generate_series(1, 12) AS k
),
-- A month's last day maps to the earlier month's last day, as in
-- _months_before: Walmart's January 31 year end closes October 31.
estimated AS (
    SELECT y.company_id, y.fiscal_year, q AS fiscal_quarter,
           CASE WHEN y.period_end + 1 = date_trunc('month', y.period_end + 1)::date
                THEN (date_trunc('month', y.period_end::timestamp
                                          - make_interval(months => 3 * (4 - q)))
                      + INTERVAL '1 month - 1 day')::date
                ELSE (y.period_end - make_interval(months => 3 * (4 - q)))::date
           END AS period_end
    FROM year_ends y, generate_series(1, 4) AS q
),
quarter_ends AS (
    SELECT company_id, fiscal_year * 4 + fiscal_quarter - 1 AS n, period_end, 7 AS days
    FROM known
    UNION ALL
    SELECT e.company_id, e.fiscal_year * 4 + e.fiscal_quarter - 1, e.period_end, 30
    FROM estimated e
    WHERE NOT EXISTS (
        SELECT 1 FROM known k
        WHERE k.company_id = e.company_id AND k.fiscal_year = e.fiscal_year
          AND k.fiscal_quarter = e.fiscal_quarter
    )
),
-- Every such day with its quarter, so a cell joins on its date, not on a
-- range; a declared period end wins over an estimate.
calendar AS MATERIALIZED (
    SELECT DISTINCT ON (company_id, day) company_id, day::date AS day, n
    FROM quarter_ends,
         generate_series(period_end - days, period_end + days, INTERVAL '1 day') AS day
    ORDER BY company_id, day, days, n
),
members AS MATERIALIZED (
    SELECT DISTINCT company_id, member
    FROM derived.quarterly_kpis, scope
    WHERE category <> 'input' AND member <> ''
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
-- A growth KPI is split by reporting segments only: the members another
-- statement line's KPI carries, as segments carry operating income, and
-- the members the growth KPI already holds. Walmart's revenue splits into
-- net sales and membership income, whose growth is no segment's.
segments AS MATERIALIZED (
    SELECT DISTINCT k.company_id, g.kpi, k.member
    FROM derived.kpi_facts_normalized k
    JOIN config.kpi_definitions d
      ON d.kpi = k.kpi AND d.company_id IN (0, k.company_id) AND coalesce(d.statement, '') <> ''
    JOIN config.kpi_definitions g
      ON g.company_id IN (0, k.company_id) AND g.kpi ~ '_growth$'
     AND regexp_replace(g.kpi, '^(organic_)?(.+)_growth$', '\2') <> k.kpi, scope
    WHERE k.member <> ''
      AND (scope.companies IS NULL OR k.company_id = ANY(scope.companies))
    UNION
    SELECT DISTINCT company_id, kpi, member
    FROM derived.kpi_facts_normalized, scope
    WHERE category <> 'input' AND member <> '' AND kpi ~ '_growth$'
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
-- The company's definition, else the global one. Its words are its
-- quote_pattern, else the global row's (a company row may leave it blank
-- to keep a KPI out of the model's prompts), else its label without a
-- parenthesis, so a KPI with no pattern is still looked for.
catalog AS MATERIALIZED (
    SELECT DISTINCT ON (c.company_id, d.kpi)
           c.company_id, d.kpi, d.unit, d.category, d.aggregation, d.from_year, d.to_year,
           regexp_replace(
               regexp_replace(
                   coalesce(nullif(d.quote_pattern, ''), nullif(g.quote_pattern, ''),
                            regexp_replace(
                                regexp_replace(d.label, '\s*\(.*\)\s*$', ''),
                                '([.^$*+?()\[\]{}|\\])', '\\\1', 'g')),
                   '\\b', '\\y', 'g'),
               ',[0-9]{3,}\}', ',255}', 'g') AS words
    FROM (SELECT DISTINCT company_id FROM members) c
    JOIN config.kpi_definitions d ON d.company_id IN (0, c.company_id)
    LEFT JOIN config.kpi_definitions g ON g.company_id = 0 AND g.kpi = d.kpi
    WHERE d.category <> 'input'
    ORDER BY c.company_id, d.kpi, d.company_id DESC
),
-- A change column ("% Change" beside the line, column kind yoy) on a
-- KPI's own line is its growth KPI's print: a growth key is its line's key
-- with _growth after it (revenue_growth, paid_clicks_growth), and organic_
-- before it on the constant-currency basis. Its line's words are the
-- line's KPI's, else the key's words, so a growth KPI whose line has no
-- KPI of its own is looked for too. Tesla's MD&A prints "Total revenues |
-- Change" every quarter; the label never says growth.
definitions AS MATERIALIZED (
    SELECT company_id, kpi, unit, category, aggregation, from_year, to_year, words,
           'period' AS column_kind, NULL::boolean AS organic, NULL::text AS line,
           NULL::text AS label_words
    FROM catalog
    UNION ALL
    SELECT g.company_id, g.kpi, g.unit, g.category, g.aggregation, g.from_year, g.to_year,
           coalesce(b.words, '\y' || replace(k.line, '_', ' ') || '\y'),
           'yoy', g.kpi ~ '^organic_', k.line,
           '^\W*((total|net|consolidated|gaap|reported)\s+)*(' || coalesce(b.words, replace(k.line, '_', ' ')) || ')(\s+by\s+[^>]*)?(\s*\([^)]*\))?\W*$'
    FROM catalog g
    CROSS JOIN LATERAL (SELECT regexp_replace(g.kpi, '^(organic_)?(.+)_growth$', '\2') AS line) k
    LEFT JOIN catalog b ON b.company_id = g.company_id AND b.kpi = k.line
    WHERE g.kpi ~ '_growth$' AND g.unit = 'percent'
),
read AS MATERIALIZED (
    SELECT k.document_cell_id
    FROM derived.kpi_facts_normalized k, scope
    WHERE k.category <> 'input' AND k.document_cell_id IS NOT NULL
      AND (scope.companies IS NULL OR k.company_id = ANY(scope.companies))
),
-- One row per member, unit and table path first, matched once per KPI.
rows AS MATERIALIZED (
    SELECT DISTINCT f.company_id, m.member, btrim(f.row_label) AS row_label, f.unit,
           f.column_kind, f.row_path || ' > ' || coalesce(f.table_title, '') AS path
    FROM docs.document_cells f
    JOIN docs.source_documents d ON d.id = f.document_id
    -- A change column on the line's row in a table named for a segment
    -- (its title or the last part of its title or row path) is that
    -- segment's: Microsoft's "Client" table and "Revenue" row.
    CROSS JOIN LATERAL (
        SELECT btrim(f.row_label) AS member
        UNION
        SELECT x FROM unnest(ARRAY[
            btrim(coalesce(f.table_title, '')),
            btrim(regexp_replace(coalesce(f.table_title, ''), '^.*>', '')),
            btrim(regexp_replace(coalesce(f.row_path, ''), '^.*>', ''))]) x
        WHERE f.column_kind = 'yoy'
    ) m, scope
    WHERE f.column_kind IN ('period', 'yoy')
      AND f.value IS NOT NULL
      AND d.document_type <> 'xbrl'
      AND (scope.companies IS NULL OR f.company_id = ANY(scope.companies))
      AND (f.company_id, m.member) IN (SELECT company_id, member FROM members)
),
named AS MATERIALIZED (
    SELECT r.company_id, r.member, r.row_label, r.unit, r.column_kind, r.path, d.kpi,
           d.category, d.aggregation, d.from_year, d.to_year, d.organic
    FROM definitions d
    CROSS JOIN LATERAL (
        SELECT r.*
        FROM rows r
        WHERE r.company_id = d.company_id AND r.column_kind = d.column_kind
          AND CASE
                  WHEN d.column_kind = 'period' THEN r.row_label = r.member AND r.path ~* d.words
                  -- A change column: the line's words name the whole row
                  -- label, under a member's title or row path, or a whole
                  -- part of the path over a member's row, "by" what it
                  -- splits by allowed ("Revenue > SEGMENT RESULTS", Apple's
                  -- "Net sales by reportable segment"); "Revenue and
                  -- operating income by segment" names no one line.
                  WHEN r.row_label <> r.member THEN r.row_label ~* d.label_words
                  ELSE EXISTS (
                      SELECT 1 FROM regexp_split_to_table(r.path, '\s*>\s*') part
                      WHERE part ~* d.label_words)
              END
        OFFSET 0
    ) r
    -- A table that says adjusted or non-GAAP is the twin's: Uber's
    -- "Adjusted Net Revenue" by segment is not its revenue.
    WHERE (d.category = 'non_gaap' OR r.path !~* (SELECT adjusted FROM bases))
      AND CASE d.unit
              WHEN 'percent' THEN r.unit = 'percent'
              WHEN 'usd' THEN r.unit = 'currency'
              WHEN 'usd_per_share' THEN r.unit = 'per_share'
              ELSE r.unit NOT IN ('percent', 'currency', 'per_share')
          END
      AND (d.column_kind = 'period'
           OR (r.company_id, d.kpi, r.member) IN (SELECT company_id, kpi, member FROM segments))
),
-- The cells to place, picked by label first: placing every cell of every
-- company before the label filter took minutes.
picked AS MATERIALIZED (
    SELECT f.*
    FROM docs.document_cells f
    WHERE f.column_kind IN ('period', 'yoy')
      AND f.value IS NOT NULL
      AND (f.company_id, btrim(f.row_label), f.unit, f.column_kind,
           f.row_path || ' > ' || coalesce(f.table_title, ''))
          IN (SELECT DISTINCT company_id, row_label, unit, column_kind, path FROM named)
      AND f.id NOT IN (SELECT document_cell_id FROM read)
),
cells AS MATERIALIZED (
    SELECT f.id, f.company_id, btrim(f.row_label) AS row_label, f.unit, f.document_id,
           f.row_path || ' > ' || coalesce(f.table_title, '') AS path,
           f.column_header, f.column_kind, f.period_end, d.document_type, p.n, p.slot, d.url,
           f.period_end IS NOT NULL AND coalesce(f.period_months, 0) = 0 AS balance
    FROM picked f
    JOIN docs.source_documents d ON d.id = f.document_id
    LEFT JOIN calendar c ON c.company_id = f.company_id AND c.day = f.period_end
    -- A column is placed by its date, else by its fiscal label ("Q3 2025",
    -- "FY 2025"), as the KPI stage does (filings/kpis/stages/calendar.py):
    -- TSMC's releases head their columns "4Q25" and print no date.
    CROSS JOIN LATERAL (
        SELECT
            CASE WHEN f.period_end IS NOT NULL THEN c.n
                 WHEN f.fiscal_label ~ '^Q[1-4] [0-9]{4}$'
                 THEN substr(f.fiscal_label, 4)::int * 4 + substr(f.fiscal_label, 2, 1)::int - 1
                 WHEN f.fiscal_label ~ '^FY [0-9]{4}$'
                 THEN substr(f.fiscal_label, 4)::int * 4 + 3
            END AS n,
            CASE WHEN f.period_end IS NOT NULL THEN
                      CASE WHEN coalesce(f.period_months, 0) IN (0, 3) THEN 'quarter'
                           WHEN f.period_months = 12 AND c.n % 4 = 3 THEN 'year' END
                 WHEN f.fiscal_label ~ '^Q[1-4] [0-9]{4}$'
                  AND coalesce(f.period_months, 3) IN (0, 3) THEN 'quarter'
                 WHEN f.fiscal_label ~ '^FY [0-9]{4}$'
                  AND coalesce(f.period_months, 12) = 12 THEN 'year'
            END AS slot
    ) p
    WHERE f.column_kind IN ('period', 'yoy')
      AND f.value IS NOT NULL
      AND d.document_type <> 'xbrl'
      AND p.n IS NOT NULL AND p.slot IS NOT NULL
      AND (f.period_end IS NULL OR f.period_end <= d.published_date)
      AND (f.company_id, btrim(f.row_label), f.unit, f.column_kind,
           f.row_path || ' > ' || coalesce(f.table_title, ''))
          IN (SELECT DISTINCT company_id, row_label, unit, column_kind, path FROM named)
      AND f.id NOT IN (SELECT document_cell_id FROM read)
),
ignored AS MATERIALIZED (
    SELECT DISTINCT c.id
    FROM cells c
    JOIN config.kpi_mappings m
      ON m.kpi = 'ignore' AND m.company_id IN (0, c.company_id)
     AND m.column_kind = c.column_kind
    WHERE c.row_label ~* ('^(' || regexp_replace(m.row_pattern, '\\b', '\\y', 'g') || ')$')
      AND (m.path_pattern IS NULL
           OR c.path ~* regexp_replace(m.path_pattern, '\\b', '\\y', 'g'))
      AND (m.document_type IS NULL OR m.document_type = c.document_type)
      AND (m.column_pattern IS NULL
           OR coalesce(c.column_header, '') ~* regexp_replace(m.column_pattern, '\\b', '\\y', 'g'))
      AND (m.from_period IS NULL OR c.period_end >= m.from_period)
      AND (m.to_period IS NULL OR c.period_end <= m.to_period)
),
held AS MATERIALIZED (
    SELECT company_id, kpi, member, 'quarter' AS slot, fiscal_year * 4 + fiscal_quarter - 1 AS n
    FROM derived.quarterly_kpis, scope
    WHERE category <> 'input' AND member <> '' AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    UNION ALL
    SELECT company_id, kpi, member, 'year', fiscal_year * 4 + 3
    FROM derived.yearly_kpis, scope
    WHERE category <> 'input' AND member <> '' AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
explained AS (
    SELECT company_id, metric, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
)
SELECT
    n.company_id,
    n.kpi,
    n.member,
    COUNT(DISTINCT c.n) FILTER (WHERE c.slot = 'quarter') AS quarters_lacked,
    COUNT(DISTINCT c.n) FILTER (WHERE c.slot = 'year') AS years_lacked,
    COUNT(DISTINCT c.document_id) AS documents,
    MIN(c.n) / 4 || ' Q' || (MIN(c.n) % 4 + 1) AS first_lacking,
    MAX(c.n) / 4 || ' Q' || (MAX(c.n) % 4 + 1) AS last_lacking,
    MIN(c.path) AS sample_path,
    MAX(c.url) AS sample_url
FROM named n
JOIN cells c
  ON c.company_id = n.company_id AND c.row_label = n.row_label
 AND c.unit = n.unit AND c.path = n.path AND c.column_kind = n.column_kind
WHERE c.id NOT IN (SELECT id FROM ignored)
  -- A column that says adjusted or non-GAAP is the twin's.
  AND (n.category = 'non_gaap' OR coalesce(c.column_header, '') !~* (SELECT adjusted FROM bases))
  -- A change column's basis is in its header: the organic twin's, and
  -- only its.
  AND (n.organic IS NULL
       OR (coalesce(c.column_header, '') ~* (SELECT organic FROM bases)) = n.organic)
  AND (n.aggregation = 'stock' OR NOT c.balance)
  AND c.n / 4 BETWEEN coalesce(n.from_year, 0) AND coalesce(n.to_year, 9999)
  AND (n.company_id, n.kpi, n.member, c.slot, c.n) NOT IN (
        SELECT company_id, kpi, member, slot, n FROM held
    )
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = n.company_id AND x.metric = n.kpi AND x.member = n.member
    )
GROUP BY n.company_id, n.kpi, n.member
ORDER BY n.company_id, COUNT(DISTINCT (c.slot, c.n)) DESC, n.kpi, n.member
LIMIT 200;

\echo '--- Rejected facts in slots the KPI lacks ---'
-- Prose facts a reviewer rejected for a quarter or a year that the series
-- the figure belongs to still lacks: the document says something about
-- that slot, and the rejection only said it was not this series' figure.
-- A prose fact for a quarter carries its fiscal quarter, one for a year
-- none. Which series is checked depends on the reason:
-- `part` on the company is a segment's or product's figure, so each of
-- the company's segments current then (a member three KPIs or more carry
-- for four quarters or more) that the KPI lacks in that slot is listed in
-- `lacking` (Walmart's 161 eCommerce bullets, its Sam's Club membership
-- growth); a company with no segments lists no part, and a KPI never
-- split lists its parts only where four slots or more have one. `other basis` is the
-- twin key's figure (a growth rate's `organic_` key, else the `non_gaap_`
-- one, or the reverse), so the twin's series is checked, where the
-- catalog has the twin: Tesla's energy storage deployed and TSMC's wafer
-- shipments have none, and their `non_gaap_` keys were listed as lacking. `member` is another member's figure on the same axis
-- (a segment name a later presentation reuses), so it is met where any
-- other member of the axis holds the slot. Every other reason checks the
-- series it was filed on:
-- `another kpi` may be a KPI the catalog lacks (Walmart's capex as a share
-- of net sales), `period` a figure for a period next to it. Each wants the
-- right figure from somewhere: an accepted fact on the right key or
-- member, a mapping, a manual fact, or an extractor fix. A slot outside
-- the years of the KPI the fact was filed on or of the one checked
-- (from_year, to_year) is left out.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py). NULL under plain psql.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
decided AS MATERIALIZED (
    SELECT d.fact_key, d.company_id, d.kpi, d.axis, d.member, d.reason,
           d.fiscal_year, d.source_url,
           CASE WHEN d.fiscal_quarter IS NULL THEN 'year' ELSE 'quarter' END AS slot,
           CASE WHEN d.fiscal_quarter IS NULL THEN d.fiscal_year * 4 + 3
                ELSE d.fiscal_year * 4 + d.fiscal_quarter - 1 END AS n,
           CASE WHEN d.reason <> 'other basis' THEN d.kpi ELSE t.kpi END AS checked_kpi
    FROM scope, review.kpi_fact_decisions d
    -- The twin of a KPI on another basis, the first the catalog has: a
    -- growth rate's organic_ twin (Netflix's ARM growth in constant
    -- currency), else its non_gaap_ one.
    LEFT JOIN LATERAL (
        SELECT c.kpi
        FROM (VALUES
                (1, CASE WHEN d.kpi LIKE 'non\_gaap\_%' THEN substr(d.kpi, 10)
                         WHEN d.kpi LIKE 'organic\_%' THEN substr(d.kpi, 9)
                         WHEN d.kpi LIKE '%\_growth' THEN 'organic_' || d.kpi END),
                (2, CASE WHEN d.kpi NOT LIKE 'non\_gaap\_%' AND d.kpi NOT LIKE 'organic\_%'
                         THEN 'non_gaap_' || d.kpi END)
             ) AS c(rank, kpi)
        WHERE EXISTS (
            SELECT 1 FROM config.kpi_definitions k
            WHERE k.kpi = c.kpi AND k.company_id IN (0, d.company_id)
        )
        ORDER BY c.rank
        LIMIT 1
    ) t ON d.reason = 'other basis'
    WHERE d.status = 'rejected'
      AND d.kind = 'actual'
      AND ((d.fiscal_quarter IS NOT NULL AND coalesce(d.period_months, 3) = 3)
           OR (d.fiscal_quarter IS NULL AND coalesce(d.period_months, 12) = 12))
      AND (scope.companies IS NULL OR d.company_id = ANY(scope.companies))
      -- No twin in the catalog: nothing to check.
      AND (d.reason <> 'other basis' OR t.kpi IS NOT NULL)
),
held AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, 'quarter' AS slot,
           fiscal_year * 4 + fiscal_quarter - 1 AS n
    FROM derived.quarterly_kpis, scope
    WHERE category <> 'input' AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    UNION ALL
    SELECT company_id, kpi, axis, member, 'year', fiscal_year * 4 + 3
    FROM derived.yearly_kpis, scope
    WHERE category <> 'input' AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
),
-- The company's segments, as in "Segments a split KPI lacks" below.
s AS (
    SELECT company_id, kpi, axis, member, COUNT(*) AS quarters,
           MIN(n) AS first_q, MAX(n) AS last_q
    FROM held
    WHERE member <> '' AND slot = 'quarter'
    GROUP BY company_id, kpi, axis, member
),
segments AS MATERIALIZED (
    SELECT company_id, axis, member, MIN(first_q) AS first_q, MAX(last_q) AS last_q
    FROM s
    WHERE quarters >= 4
    GROUP BY company_id, axis, member
    HAVING COUNT(*) >= 3
),
-- A KPI with no segment series takes parts only where four slots or more
-- have one: a few parts of a KPI never split are a product's or a
-- program's figure (Walmart+ members beside daily active users).
parts AS (
    SELECT company_id, kpi, COUNT(DISTINCT n) AS slots
    FROM decided
    WHERE reason = 'part' AND member = ''
    GROUP BY company_id, kpi
),
lacking AS (
    -- A part: each segment current in the slot whose series lacks it.
    SELECT d.*, d.kpi || ' / ' || g.member AS lacking
    FROM decided d
    JOIN parts p ON p.company_id = d.company_id AND p.kpi = d.kpi
    JOIN segments g
      ON g.company_id = d.company_id AND d.n BETWEEN g.first_q AND g.last_q
    WHERE d.reason = 'part' AND d.member = ''
      AND (p.slots >= 4
           OR EXISTS (SELECT 1 FROM s WHERE s.company_id = d.company_id AND s.kpi = d.kpi))
      AND NOT EXISTS (
          SELECT 1 FROM held k
          WHERE k.company_id = d.company_id AND k.kpi = d.kpi AND k.axis = g.axis
            AND k.member = g.member AND k.slot = d.slot AND k.n = d.n
      )
    UNION ALL
    -- Any other: the series it was filed on, or the twin's; for `member`,
    -- any other member of its axis.
    SELECT d.*, d.checked_kpi || CASE
               WHEN d.reason = 'member' THEN ' / a member other than ' || d.member
               WHEN d.member <> '' THEN ' / ' || d.member ELSE '' END
    FROM decided d
    WHERE NOT (d.reason = 'part' AND d.member = '')
      AND NOT EXISTS (
          SELECT 1 FROM held k
          WHERE k.company_id = d.company_id AND k.kpi = d.checked_kpi AND k.axis = d.axis
            AND CASE WHEN d.reason = 'member' THEN k.member NOT IN ('', d.member)
                     ELSE k.member = d.member END
            AND k.slot = d.slot AND k.n = d.n
      )
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
)
SELECT
    l.company_id,
    l.kpi,
    l.axis,
    l.member,
    l.reason,
    l.slot,
    string_agg(DISTINCT l.lacking, '; ') AS lacking,
    COUNT(DISTINCT l.fact_key) AS facts,
    COUNT(DISTINCT l.n) AS slots,
    MIN(l.fiscal_year) AS first_year,
    MAX(l.fiscal_year) AS last_year,
    MAX(l.source_url) AS sample_url
FROM lacking l
LEFT JOIN LATERAL (
    SELECT d.from_year, d.to_year
    FROM config.kpi_definitions d
    WHERE d.kpi = l.checked_kpi AND d.company_id IN (0, l.company_id)
    ORDER BY d.company_id DESC
    LIMIT 1
) b ON true
LEFT JOIN LATERAL (
    SELECT d.from_year, d.to_year
    FROM config.kpi_definitions d
    WHERE d.kpi = l.kpi AND d.company_id IN (0, l.company_id)
    ORDER BY d.company_id DESC
    LIMIT 1
) f ON true
WHERE l.fiscal_year BETWEEN coalesce(b.from_year, 0) AND coalesce(b.to_year, 9999)
  AND l.fiscal_year BETWEEN coalesce(f.from_year, 0) AND coalesce(f.to_year, 9999)
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = l.company_id AND x.metric = l.checked_kpi
          AND x.member = l.member AND x.axis IN ('', l.axis)
    )
GROUP BY l.company_id, l.kpi, l.axis, l.member, l.reason, l.slot
ORDER BY l.company_id, facts DESC, l.kpi
LIMIT 200;

\echo '--- Segments a split KPI lacks ---'
-- A KPI split by segment that leaves out a segment the company's other KPIs
-- carry on that axis, in years the split covers: Walmart's membership fee
-- growth had Sam's Club alone. A company segment is a member three KPIs or
-- more carry for four quarters or more; it counts only where its own
-- quarters overlap the split's, within the KPI's years, by four or more,
-- so a segment of an older presentation (Microsoft's divisions before
-- 2016) is not one.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py). NULL under plain psql.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
s AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, COUNT(*) AS quarters,
           MIN(fiscal_year * 4 + fiscal_quarter - 1) AS first_q,
           MAX(fiscal_year * 4 + fiscal_quarter - 1) AS last_q
    FROM derived.quarterly_kpis, scope
    WHERE category <> 'input' AND member <> ''
      AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    GROUP BY company_id, kpi, axis, member
),
segments AS (
    SELECT company_id, axis, member, COUNT(*) AS kpis,
           MIN(first_q) AS first_q, MAX(last_q) AS last_q
    FROM s
    WHERE quarters >= 4
    GROUP BY company_id, axis, member
    HAVING COUNT(*) >= 3
),
split AS (
    SELECT company_id, kpi, axis, MIN(first_q) AS first_q, MAX(last_q) AS last_q,
           string_agg(member || ' ' || quarters, '; ' ORDER BY member) AS members_present
    FROM s
    GROUP BY company_id, kpi, axis
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
),
overlapping AS (
    SELECT sp.company_id, sp.kpi, sp.axis, g.member, g.kpis, sp.members_present,
           least(sp.last_q, g.last_q, coalesce(b.to_year * 4 + 3, g.last_q))
           - greatest(sp.first_q, g.first_q, coalesce(b.from_year * 4, g.first_q))
           + 1 AS overlap_quarters
    FROM split sp
    JOIN segments g ON g.company_id = sp.company_id AND g.axis = sp.axis
    LEFT JOIN LATERAL (
        SELECT d.from_year, d.to_year
        FROM config.kpi_definitions d
        WHERE d.kpi = sp.kpi AND d.company_id IN (0, sp.company_id)
        ORDER BY d.company_id DESC
        LIMIT 1
    ) b ON true
)
SELECT
    o.company_id,
    o.kpi,
    o.axis,
    o.member AS missing_member,
    o.kpis AS kpis_on_member,
    o.overlap_quarters,
    o.members_present
FROM overlapping o
WHERE o.overlap_quarters >= 4
  AND NOT EXISTS (
        SELECT 1 FROM s
        WHERE s.company_id = o.company_id AND s.kpi = o.kpi
          AND s.axis = o.axis AND s.member = o.member
    )
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = o.company_id AND x.metric = o.kpi
          AND x.member = o.member AND x.axis IN ('', o.axis)
    )
ORDER BY o.company_id, o.kpi, o.axis, o.member
LIMIT 200;

\echo '--- Years missing beside four quarters ---'
-- A fiscal year whose four quarters a series holds and whose year it does
-- not. A flow's year is the sum of its quarters, so one missing here means
-- a quarter is missing from the sum's inputs or a rule refused it; a rate's
-- or an average's year is never derived, so it must be printed, usually in
-- the fourth-quarter release or the 10-K: Walmart's revenue growth had no
-- year until its income statement's "Percent Change" column was read. A
-- company that states no full-year figure is explained (Walmart's
-- membership fee growth, an owner decision).
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py). NULL under plain psql.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
q AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, fiscal_year, COUNT(*) AS quarters
    FROM derived.quarterly_kpis, scope
    WHERE category <> 'input' AND (scope.companies IS NULL OR company_id = ANY(scope.companies))
    GROUP BY company_id, kpi, axis, member, fiscal_year
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND coalesce(kind, 'actual') = 'actual'
)
SELECT
    q.company_id,
    q.kpi,
    q.axis,
    q.member,
    COUNT(*) AS years,
    MIN(q.fiscal_year) AS first_year,
    MAX(q.fiscal_year) AS last_year,
    string_agg(q.fiscal_year::text, ',' ORDER BY q.fiscal_year) AS fiscal_years
FROM q
LEFT JOIN LATERAL (
    SELECT d.from_year, d.to_year
    FROM config.kpi_definitions d
    WHERE d.kpi = q.kpi AND d.company_id IN (0, q.company_id)
    ORDER BY d.company_id DESC
    LIMIT 1
) b ON true
WHERE q.quarters = 4
  AND q.fiscal_year BETWEEN coalesce(b.from_year, 0) AND coalesce(b.to_year, 9999)
  AND NOT EXISTS (
        SELECT 1 FROM derived.yearly_kpis y
        WHERE y.company_id = q.company_id AND y.kpi = q.kpi AND y.axis = q.axis
          AND y.member = q.member AND y.fiscal_year = q.fiscal_year
    )
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = q.company_id AND x.metric = q.kpi
          AND x.member = q.member AND x.axis IN ('', q.axis)
    )
GROUP BY q.company_id, q.kpi, q.axis, q.member
ORDER BY q.company_id, years DESC, q.kpi, q.axis, q.member
LIMIT 200;

\echo '--- Guidance that stopped ---'
-- A KPI guided three times or more whose last issue is more than 400 days
-- before the company's latest guidance of any KPI. The company stopped
-- guiding it, or moved it to another basis or unit that no key holds:
-- Walmart's capex guidance became a share of net sales in FY2023, which
-- the dollar key could not take, until capex_percent_of_net_sales; its
-- EPS guidance moved to adjusted EPS in FY2020. Open the release after
-- the last issue and read its outlook before calling it stopped. A KPI
-- whose years ended (to_year) before the company's latest guidance is not
-- listed.
WITH scope AS (
    -- make diagnose's companies, which the runner sets
    -- (filings/refresh/parity/diagnose.py). NULL under plain psql.
    SELECT nullif(current_setting('diagnose.companies', true), '')::int[] AS companies
),
guided AS MATERIALIZED (
    SELECT company_id, kpi, axis, member, issued_date, fiscal_year
    FROM derived.kpi_guidance, scope
    WHERE scope.companies IS NULL OR company_id = ANY(scope.companies)
),
g AS (
    SELECT company_id, kpi, axis, member, COUNT(*) AS issues,
           MIN(issued_date) AS first_issued, MAX(issued_date) AS last_issued
    FROM guided
    GROUP BY company_id, kpi, axis, member
),
latest AS (
    SELECT company_id, MAX(issued_date) AS company_last_issued,
           MAX(fiscal_year) AS company_last_year
    FROM guided
    GROUP BY company_id
),
explained AS (
    SELECT company_id, metric, axis, member
    FROM review.data_issues
    WHERE area = 'kpi' AND issue_type = 'gap' AND status = 'dismissed'
      AND cause = 'not_a_defect' AND fiscal_year IS NULL
      AND kind = 'guidance'
)
SELECT
    g.company_id,
    g.kpi,
    g.axis,
    g.member,
    g.issues,
    g.first_issued,
    g.last_issued,
    l.company_last_issued,
    l.company_last_issued - g.last_issued AS days_before_latest
FROM g
JOIN latest l ON l.company_id = g.company_id
LEFT JOIN LATERAL (
    SELECT d.to_year
    FROM config.kpi_definitions d
    WHERE d.kpi = g.kpi AND d.company_id IN (0, g.company_id)
    ORDER BY d.company_id DESC
    LIMIT 1
) b ON true
WHERE g.issues >= 3
  AND g.last_issued < l.company_last_issued - 400
  AND (b.to_year IS NULL OR b.to_year >= l.company_last_year)
  AND NOT EXISTS (
        SELECT 1 FROM explained x
        WHERE x.company_id = g.company_id AND x.metric = g.kpi
          AND x.member = g.member AND x.axis IN ('', g.axis)
    )
ORDER BY g.company_id, days_before_latest DESC, g.kpi
LIMIT 200;
